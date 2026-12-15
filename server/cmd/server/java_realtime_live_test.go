package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/multica-ai/multica/server/internal/analytics"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/collab"
	"github.com/multica-ai/multica/server/internal/daemon"
	"github.com/multica-ai/multica/server/internal/daemonws"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/realtime"
	"github.com/multica-ai/multica/server/internal/testutil"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
	"github.com/oklog/ulid/v2"
	"github.com/redis/go-redis/v9"
)

// TestJavaRealtimeLive uses the original Gorilla client against both routers.
// Set MULTICA_TEST_REALTIME_PEER_PORT for two primary Java nodes sharing a
// disposable single-shard Redis with the Go relay.
func TestJavaRealtimeLive(t *testing.T) {
	port := os.Getenv("MULTICA_TEST_REALTIME_JAVA_PORT")
	if port == "" {
		port = os.Getenv("MULTICA_TEST_JAVA_PORT")
	}
	if port == "" {
		t.Skip("requires the Java backend")
	}
	endpoint := liveSocketURL(t, port)
	hub := realtime.NewHub()
	hub.SetAuthorizer(newScopeAuthorizer(db.New(testPool)))
	bus := events.New()
	router, _ := NewRouterWithOptions(testPool, hub, bus, analytics.NoopClient{}, nil, RouterOptions{})
	go hub.Run()
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	native := "ws" + strings.TrimPrefix(server.URL, "http")
	for _, target := range []struct{ name, url string }{{"Go", native}, {"Java", endpoint}} {
		t.Run(target.name, func(t *testing.T) {
			checkRealtimeHandshake(t, target.url)
		})
	}
	if peer := os.Getenv("MULTICA_TEST_REALTIME_PEER_PORT"); peer != "" {
		t.Run("ShardedRelay", func(t *testing.T) {
			checkRealtimeRelay(t, hub, native, port, peer)
		})
		t.Run("DaemonRelay", func(t *testing.T) {
			checkDaemonRelay(t, hub, port, peer)
		})
	}
	if legacy := os.Getenv("MULTICA_TEST_REALTIME_LEGACY_PORT"); legacy != "" {
		t.Run("LegacyRelay", func(t *testing.T) {
			checkLegacyRelay(t, hub, native, legacy, os.Getenv("MULTICA_TEST_REALTIME_PEER_PORT"))
		})
	}
	if model := os.Getenv("MULTICA_TEST_REALTIME_MODEL_PORT"); model != "" {
		registerListeners(bus, hub, newPrivateProjectAudience(db.New(testPool)))
		t.Run("ChatSuggestions", func(t *testing.T) {
			checkChatSuggestions(t, model, native, endpoint)
		})
	}
	if upstream := os.Getenv("MULTICA_TEST_REALTIME_COLLAB_PORT"); upstream != "" {
		t.Run("Collab", func(t *testing.T) {
			checkRealtimeCollab(t, endpoint, upstream)
		})
	}
}

func liveSocketURL(t *testing.T, port string) string {
	t.Helper()
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		t.Fatal("expected local test port")
	}
	return "ws://" + net.JoinHostPort("127.0.0.1", port)
}

func liveSocket(t *testing.T, url string, headers http.Header, want int) *websocket.Conn {
	t.Helper()
	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, headers)
	if resp == nil {
		t.Fatalf("websocket handshake failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		if conn != nil {
			conn.Close()
		}
		t.Fatalf("handshake returned %d, want %d", resp.StatusCode, want)
	}
	if want != http.StatusSwitchingProtocols {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func liveRead(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()
	var msg map[string]any
	conn.SetReadDeadline(time.Now().Add(time.Minute))
	if err := conn.ReadJSON(&msg); err != nil {
		t.Fatalf("read frame from %s: %v", conn.RemoteAddr(), err)
	}
	return msg
}

func liveExchange(t *testing.T, conn *websocket.Conn, kind int, request, expected map[string]any) {
	t.Helper()
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(kind, raw); err != nil {
		t.Fatal(err)
	}
	if got := liveRead(t, conn); !reflect.DeepEqual(expected, got) {
		t.Fatalf("request %v returned type=%v error=%v, want %v", request["type"], got["type"], got["error"], expected)
	}
}

func liveAuth(token any) map[string]any {
	return map[string]any{"type": "auth", "payload": map[string]any{"token": token}}
}

func liveCookie(token string) http.Header {
	return http.Header{"Cookie": {auth.AuthCookieName + "=" + token}}
}

func livePing(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	liveExchange(t, conn, websocket.TextMessage, map[string]any{"type": "ping"}, map[string]any{"type": "pong"})
}

func checkRealtimeHandshake(t *testing.T, endpoint string) {
	fx := workspaceFixture(t)
	other := fx.Workspace(t, "Second", "other-"+uuid.NewString())
	fx.Member(t, other, testUserID, "member")
	guest := fx.User(t, "Guest", uuid.NewString()+"@example.test")
	fx.Member(t, testWorkspaceID, guest, "guest")
	guestToken, err := generateTestJWT(guest, "guest@example.test", "Guest")
	if err != nil {
		t.Fatal(err)
	}
	pat := func(scope, workspace string) string {
		raw := "mul_" + uuid.NewString()
		fx.Insert(t, "personal_access_token", testutil.Cols{
			"user_id": testUserID, "workspace_id": workspace, "name": "Socket fixture",
			"token_prefix": raw[:12], "token_hash": auth.HashToken(raw), "scopes": []string{scope},
		})
		return raw
	}
	url := endpoint + "/ws?workspace_id=" + testWorkspaceID
	liveSocket(t, endpoint+"/ws", nil, 400)
	liveSocket(t, endpoint+"/ws?workspace_slug="+uuid.NewString(), nil, 404)
	liveSocket(t, url, liveCookie("invalid"), 401)
	liveSocket(t, url, liveCookie(guestToken), 403)
	liveSocket(t, url, http.Header{"Origin": {"https://untrusted.invalid"}}, 403)
	liveSocket(t, url, liveCookie(pat("mcp:read", testWorkspaceID)), 401)
	liveSocket(t, url, liveCookie(pat("api", testWorkspaceID)), 401)
	liveSocket(t, url, liveCookie(pat("full", other)), 401)
	livePing(t, liveSocket(t, url, liveCookie(pat("full", testWorkspaceID)), 101))
	livePing(t, liveSocket(t, endpoint+"/ws?workspace_slug="+integrationTestWorkspaceSlug, liveCookie(testToken), 101))
	for _, invalid := range []struct {
		frame  map[string]any
		reason string
	}{
		{map[string]any{"type": "ping"}, "expected auth message as first frame"},
		{liveAuth(123), "expected auth message as first frame"},
		{liveAuth("invalid"), "invalid token"},
		{liveAuth(guestToken), "not a member of this workspace"},
	} {
		conn := liveSocket(t, url, nil, 101)
		liveExchange(t, conn, websocket.TextMessage, invalid.frame, map[string]any{"error": invalid.reason})
	}
	conn := liveSocket(t, url, http.Header{"Authorization": {"Bearer " + testToken}, "Sec-WebSocket-Protocol": {"bearer, fixture"}}, 101)
	if conn.Subprotocol() != "" {
		t.Fatal("unexpected subprotocol negotiation")
	}
	liveExchange(t, conn, websocket.BinaryMessage, liveAuth(testToken), map[string]any{"type": "auth_ack"})
	livePing(t, conn)
	runtime := fx.Runtime(t, "Realtime")
	agent := fx.Agent(t, "Realtime", runtime)
	chat := fx.ChatSession(t, agent)
	foreign := fx.ChatSession(t, agent, testutil.Cols{"creator_id": guest})
	task := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "chat_session_id": chat})
	privateTask := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "chat_session_id": foreign})
	for _, tc := range []struct{ op, scope, id, reason string }{
		{"subscribe", "workspace", testWorkspaceID, ""},
		{"subscribe", "workspace", other, "forbidden"},
		{"subscribe", "user", testUserID, ""},
		{"subscribe", "user", guest, "forbidden"},
		{"subscribe", "workspace_member", realtime.WorkspaceMemberScopeID(testWorkspaceID, testUserID), "unknown_scope"},
		{"subscribe", "chat", chat, ""},
		{"subscribe", "chat", foreign, "forbidden"},
		{"subscribe", "task", task, ""},
		{"subscribe", "task", privateTask, "forbidden"},
		{"subscribe", "task", "", "invalid payload"},
		{"unsubscribe", "task", task, ""},
		{"unsubscribe", "task", task, ""},
	} {
		request := map[string]any{"type": tc.op, "payload": map[string]any{"scope": tc.scope, "id": tc.id}}
		kind := tc.op + "_ack"
		payload := map[string]any{"scope": tc.scope, "id": tc.id}
		if tc.reason != "" {
			kind = tc.op + "_error"
			payload["error"] = tc.reason
		}
		liveExchange(t, conn, websocket.TextMessage, request, map[string]any{"type": kind, "payload": payload})
	}
	conn.Close()
	reconnect := liveSocket(t, url, nil, 101)
	liveExchange(t, reconnect, websocket.TextMessage, liveAuth(testToken), map[string]any{"type": "auth_ack"})
	livePing(t, reconnect)
}

func liveRedis(t *testing.T) *redis.Client {
	t.Helper()
	opts, err := redis.ParseURL(os.Getenv("REDIS_TEST_URL"))
	if err != nil {
		t.Fatal("expected REDIS_TEST_URL")
	}
	host, _, err := net.SplitHostPort(opts.Addr)
	if err != nil || opts.DB == 0 || (host != "localhost" && host != "127.0.0.1" && host != "::1") {
		t.Fatal("use an isolated nonzero loopback Redis database")
	}
	client := redis.NewClient(opts)
	t.Cleanup(func() { client.Close() })
	return client
}

func checkRealtimeRelay(t *testing.T, hub *realtime.Hub, native, port, peer string) {
	if port == peer {
		t.Fatal("expected distinct primary and peer ports")
	}
	client := liveRedis(t)
	ctx, cancel := context.WithCancel(t.Context())
	relay := realtime.NewShardedStreamRelay(hub, client, nil, realtime.ShardedStreamRelayConfig{Shards: 1, ReadBlock: 150 * time.Millisecond})
	relay.Start(ctx)
	t.Cleanup(func() {
		cancel()
		relay.Stop()
		relay.Wait()
		if err := client.Del(context.Background(), realtime.HeartbeatKey(relay.NodeID())).Err(); err != nil {
			t.Error(err)
		}
	})

	fx := workspaceFixture(t)
	user := fx.User(t, "Reader", uuid.NewString()+"@example.test")
	observer := fx.User(t, "Observer", uuid.NewString()+"@example.test")
	other := fx.Workspace(t, "Other", "other-"+uuid.NewString())
	fx.Member(t, testWorkspaceID, user, "member")
	fx.Member(t, testWorkspaceID, observer, "member")
	fx.Member(t, other, user, "member")
	issue := fx.Issue(t, "Realtime")
	fx.Cleanup(t, "DELETE FROM issue_view_preference WHERE workspace_id=$1 AND user_id=$2", testWorkspaceID, user)
	fx.Cleanup(t, "DELETE FROM issue_unread WHERE workspace_id=$1 AND user_id=$2", testWorkspaceID, user)
	token := func(id string) string {
		raw, err := generateTestJWT(id, "reader@example.test", "Reader")
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	reader, watcher := token(user), token(observer)
	open := func(addr, workspace, auth string) *websocket.Conn {
		t.Helper()
		conn := liveSocket(t, addr+"/ws?workspace_id="+workspace, liveCookie(auth), 101)
		livePing(t, conn)
		return conn
	}
	primary, secondary := liveSocketURL(t, port), liveSocketURL(t, peer)
	same := []*websocket.Conn{open(native, testWorkspaceID, reader), open(primary, testWorkspaceID, reader), open(secondary, testWorkspaceID, reader)}
	outside := open(primary, other, reader)
	bystander := open(secondary, testWorkspaceID, watcher)
	broadcast := func(scope, id, exclude, body, eventID string) {
		t.Helper()
		if err := relay.PublishWithID(scope, id, exclude, []byte(body), eventID); err != nil {
			t.Fatal(err)
		}
	}
	// One shard gives all producers a common barrier, so a second publication,
	// a leaked private frame or a dedup failure cannot pass via timing.
	mark := func() func() {
		t.Helper()
		marker := ulid.Make().String()
		for _, room := range []string{
			realtime.WorkspaceMemberScopeID(testWorkspaceID, user),
			realtime.WorkspaceMemberScopeID(other, user),
			realtime.WorkspaceMemberScopeID(testWorkspaceID, observer),
		} {
			broadcast(realtime.ScopeWorkspaceMember, room, "", `{"type":"test:barrier"}`, marker)
		}
		return func() {
			t.Helper()
			for _, conn := range append([]*websocket.Conn{outside, bystander}, same...) {
				msg := liveRead(t, conn)
				if msg["type"] != "test:barrier" || msg["event_id"] != marker {
					t.Fatalf("unexpected %v before barrier on %s", msg["type"], conn.RemoteAddr())
				}
			}
		}
	}
	barrier := func() { t.Helper(); mark()() }
	expect := func(kind string, payload map[string]any, account bool) {
		t.Helper()
		check := mark()
		first := liveRead(t, same[0])
		id, _ := first["event_id"].(string)
		if _, err := ulid.ParseStrict(id); err != nil || !reflect.DeepEqual(first, map[string]any{"type": kind, "event_id": id, "actor_id": user, "actor_type": "member", "payload": payload}) {
			t.Fatalf("Go relay received unexpected envelope for %s", kind)
		}
		recipients := same[1:]
		if account {
			recipients = append([]*websocket.Conn{outside}, recipients...)
		}
		for _, conn := range recipients {
			if !reflect.DeepEqual(liveRead(t, conn), first) {
				t.Fatalf("Java reader disagrees with Go for %s", kind)
			}
		}
		check()
	}
	barrier()
	for i, writerPort := range []string{port, peer} {
		t.Setenv("MULTICA_TEST_JAVA_PORT", writerPort)
		writer := nativeJava(t)
		body := `{"scope_type":"my","prefs":{"sort":"` + uuid.NewString() + `"}}`
		if status := authenticatedRequest(writer, "PUT", "/api/issue-view-preferences", reader, body).Code; status != 200 {
			t.Fatalf("preferences returned %d", status)
		}
		expect(protocol.EventIssueViewPreferenceChanged, map[string]any{"scope_type": "my", "scope_id": user}, false)
		action := []string{"unread", "read"}[i]
		if status := authenticatedRequest(writer, "POST", "/api/issues/"+issue+"/"+action, reader, "{}").Code; status != 200 {
			t.Fatalf("mark %s returned %d", action, status)
		}
		expect(protocol.EventIssueUnreadChanged, map[string]any{"workspace_id": testWorkspaceID, "recipient_id": user, "issue_id": issue, "unread": i == 0}, true)
	}
	task := reportRealtimeChat(t, port, user)
	check := mark()
	for seq := 1; seq <= 2; seq++ {
		var original map[string]any
		for _, conn := range same {
			msg := liveRead(t, conn)
			payload, _ := msg["payload"].(map[string]any)
			if msg["type"] != protocol.EventTaskMessage || msg["actor_type"] != "system" || msg["actor_id"] != "" ||
				payload["task_id"] != task || payload["seq"] != float64(seq) || payload["id"] != nil || payload["chat_session_id"] != nil {
				t.Fatalf("unexpected chat message envelope on %s, type=%v sequence=%v", conn.RemoteAddr(), msg["type"], payload["seq"])
			}
			if seq == 1 && (payload["type"] != "text" || payload["content"] != "private reply") {
				t.Fatal("chat creator did not receive the reply")
			}
			if seq == 2 && (payload["type"] != "tool_result" || payload["details_hidden"] != true ||
				payload["output"] != nil || payload["content"] != nil || payload["output_truncated"] != nil || payload["input"] != nil) {
				t.Fatal("tool details must be hidden even from the chat creator")
			}
			if original == nil {
				original = msg
			} else if !reflect.DeepEqual(original, msg) {
				t.Fatal("chat message differed across subscribers")
			}
		}
	}
	check()
	// Redis replay may deliver the same event twice. The top-level id remains
	// authoritative even when the application payload itself contains an id.
	id := ulid.Make().String()
	for range 2 {
		broadcast(realtime.ScopeUser, user, testWorkspaceID, `{"type":"test:outside","payload":{"event_id":"inner"}}`, id)
	}
	if !reflect.DeepEqual(liveRead(t, outside), map[string]any{"type": "test:outside", "event_id": id, "payload": map[string]any{"event_id": "inner"}}) {
		t.Fatal("bad user-scope envelope")
	}
	barrier()
	same[1].Close()
	same[1] = open(primary, testWorkspaceID, reader)
	barrier()
	if _, err := testPool.Exec(t.Context(), "DELETE FROM member WHERE workspace_id=$1 AND user_id=$2", testWorkspaceID, observer); err != nil {
		t.Fatal(err)
	}
	broadcast(realtime.ScopeWorkspaceMember, realtime.WorkspaceMemberScopeID(testWorkspaceID, observer), "", `{"type":"test:revoked"}`, ulid.Make().String())
	bystander.SetReadDeadline(time.Now().Add(time.Minute))
	_, _, err := bystander.ReadMessage()
	var closed *websocket.CloseError
	if !errors.As(err, &closed) {
		t.Fatalf("revoked client should close before content delivery, err=%v", err)
	}
	liveSocket(t, secondary+"/ws?workspace_id="+testWorkspaceID, liveCookie(watcher), 403)

	// Unsubscribing from account events cannot opt a socket out of revocation.
	subscription := map[string]any{"scope": "user", "id": user}
	liveExchange(t, same[1], websocket.TextMessage,
		map[string]any{"type": "unsubscribe", "payload": subscription},
		map[string]any{"type": "unsubscribe_ack", "payload": subscription})
	deleted := ulid.Make().String()
	broadcast(realtime.ScopeUser, user, "", string(realtime.AccountDeletedFrame(user)), deleted)
	for _, conn := range append([]*websocket.Conn{outside}, same...) {
		msg := liveRead(t, conn)
		if msg["type"] != "account:deleted" || msg["event_id"] != deleted {
			t.Fatal("lost final account notice")
		}
		if _, _, err := conn.ReadMessage(); !errors.As(err, &closed) {
			t.Fatalf("expected account closure, err=%v", err)
		}
	}
}

func reportRealtimeChat(t *testing.T, port, creator string) string {
	t.Helper()
	fx := workspaceFixture(t)
	host := "fixture-" + uuid.NewString()
	raw, err := auth.GenerateDaemonToken()
	if err != nil {
		t.Fatal(err)
	}
	fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": testWorkspaceID, "owner_id": testUserID,
		"daemon_id": host, "token_hash": auth.HashToken(raw), "expires_at": time.Now().Add(time.Hour)})
	runtime := fx.Runtime(t, "Realtime worker", testutil.Cols{"daemon_id": host, "runtime_mode": "local", "provider": "codex"})
	agent := fx.Agent(t, "Realtime agent", runtime, testutil.Cols{"runtime_mode": "local", "tool_details_visibility": "restricted"})
	session := fx.ChatSession(t, agent, testutil.Cols{"creator_id": creator})
	task := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "chat_session_id": session, "status": "running",
		"originator_user_id": creator, "accountable_user_id": creator, "originator_source": "direct_human"})
	fx.Cleanup(t, "DELETE FROM task_message WHERE task_id=$1", task)
	client := daemon.NewClient("http://127.0.0.1:" + port)
	defer client.CloseIdleConnections()
	client.SetToken(raw)
	client.SetVersion("1.0.0")
	truncated := false
	if err := client.ReportTaskMessages(t.Context(), task, []daemon.TaskMessageData{
		{Seq: 1, Type: "text", Content: "private reply", CreatedAt: time.Now()},
		{Seq: 2, Type: "tool_result", CallID: "call", Tool: "fixture", Output: "restricted output", OutputTruncated: &truncated, CreatedAt: time.Now()},
	}); err != nil {
		t.Fatalf("daemon report: %v", err)
	}
	return task
}

// The Java test process uses COLLAB_INTERNAL_URL=http://127.0.0.1:<upstream>
// and a disposable COLLAB_SECRET. Neither value is needed by the browser.
func checkRealtimeCollab(t *testing.T, endpoint, upstream string) {
	address := strings.TrimPrefix(liveSocketURL(t, upstream), "ws://")
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	upgrade := websocket.Upgrader{Subprotocols: []string{"editor"}, CheckOrigin: func(r *http.Request) bool {
		return r.Header.Get("Origin") == "http://localhost:3000"
	}}
	echo := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" || r.URL.RawQuery != "room=doc%3Aexample" || r.Header.Get("Cookie") != "" ||
			r.Header.Get("Authorization") != "" || r.Header.Get("X-Collab-Secret") != "" {
			w.WriteHeader(400)
			return
		}
		ws, err := upgrade.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		for range 2 {
			ws.SetReadDeadline(time.Now().Add(time.Minute))
			kind, payload, err := ws.ReadMessage()
			if err != nil || ws.WriteMessage(kind, payload) != nil {
				return
			}
		}
		_ = ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(4001, "fixture done"))
	})}
	go echo.Serve(listener)
	t.Cleanup(func() { echo.Close() })
	client, err := collab.NewClient("http://"+address, "disposable")
	if err != nil {
		t.Fatal(err)
	}
	reference := httptest.NewServer(client.Proxy(1, func(r *http.Request) string { return "local" }))
	t.Cleanup(reference.Close)
	for _, addr := range []string{"ws" + strings.TrimPrefix(reference.URL, "http"), endpoint} {
		conn := liveSocket(t, addr+"/collab?room=doc%3Aexample", http.Header{
			"Cookie": {"browser=fixture"}, "Authorization": {"Bearer fixture"},
			"Sec-WebSocket-Protocol": {"editor"}, "Origin": {"http://localhost:3000"},
		}, 101)
		if conn.Subprotocol() != "editor" {
			t.Fatal("lost editor subprotocol")
		}
		conn.SetReadDeadline(time.Now().Add(time.Minute))
		for _, frame := range []struct {
			kind int
			body []byte
		}{
			{websocket.TextMessage, []byte("editor ticket")},
			{websocket.BinaryMessage, bytes.Repeat([]byte{0, 255, 1, 254}, 32768)},
		} {
			if err := conn.WriteMessage(frame.kind, frame.body); err != nil {
				t.Fatal(err)
			}
			kind, body, err := conn.ReadMessage()
			if err != nil || kind != frame.kind || !bytes.Equal(body, frame.body) {
				t.Fatalf("collab frame mismatch on %s: kind=%d bytes=%d err=%v", addr, kind, len(body), err)
			}
		}
		_, _, err := conn.ReadMessage()
		var closed *websocket.CloseError
		if !errors.As(err, &closed) || closed.Code != 4001 || closed.Text != "fixture done" {
			t.Fatalf("lost application close status on %s: %v", addr, err)
		}
	}
}

// A dual-mode Java writer publishes a single id on both streams. Legacy-only
// writers must still reach it via its per-room Redis consumer group.
func checkLegacyRelay(t *testing.T, hub *realtime.Hub, native, legacy, dual string) {
	if dual == "" || dual == legacy {
		t.Fatal("expected a dual-mode peer and a separate legacy port")
	}
	client := liveRedis(t)
	fx := workspaceFixture(t)
	user := fx.User(t, "Legacy", uuid.NewString()+"@example.test")
	fx.Member(t, testWorkspaceID, user, "member")
	fx.Cleanup(t, "DELETE FROM issue_view_preference WHERE workspace_id=$1 AND user_id=$2", testWorkspaceID, user)
	token, err := generateTestJWT(user, "reader@example.test", "Reader")
	if err != nil {
		t.Fatal(err)
	}
	room := realtime.WorkspaceMemberScopeID(testWorkspaceID, user)
	scope := realtime.ScopeWorkspaceMember
	stream, nodes := realtime.StreamKey(scope, room), realtime.NodesKey(scope, room)
	ctx, cancel := context.WithCancel(t.Context())
	relay := realtime.NewRedisRelay(hub, client)
	relay.Start(ctx)
	t.Cleanup(func() {
		cancel()
		relay.Stop()
		relay.Wait()
		// Only the fresh reader's two private rooms belong to this test.
		if err := client.Del(context.Background(), stream, nodes, realtime.HeartbeatKey(relay.NodeID()),
			realtime.StreamKey(realtime.ScopeUser, user), realtime.NodesKey(realtime.ScopeUser, user)).Err(); err != nil {
			t.Error(err)
		}
	})
	var readers []*websocket.Conn
	for _, addr := range []string{native, liveSocketURL(t, legacy), liveSocketURL(t, dual)} {
		conn := liveSocket(t, addr+"/ws?workspace_id="+testWorkspaceID, liveCookie(token), 101)
		livePing(t, conn)
		readers = append(readers, conn)
	}
	wait := func(label string, ready func() bool) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for !ready() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	wait("legacy readers did not register", func() bool {
		n, err := client.ZCard(ctx, nodes).Result()
		if err != nil {
			t.Fatal(err)
		}
		return n == 3
	})
	marker := func() {
		t.Helper()
		id := ulid.Make().String()
		if err := relay.PublishWithID(scope, room, "", []byte(`{"type":"test:legacy"}`), id); err != nil {
			t.Fatal(err)
		}
		for _, conn := range readers {
			msg := liveRead(t, conn)
			if msg["type"] != "test:legacy" || msg["event_id"] != id {
				t.Fatalf("unexpected %v on %s before legacy marker", msg["type"], conn.RemoteAddr())
			}
		}
		wait("legacy consumers did not acknowledge delivery", func() bool {
			groups, err := client.XInfoGroups(ctx, stream).Result()
			if err != nil {
				t.Fatal(err)
			}
			for _, group := range groups {
				if group.Pending != 0 {
					return false
				}
			}
			return len(groups) == 3
		})
	}
	marker()
	for _, writer := range []string{legacy, dual} {
		t.Setenv("MULTICA_TEST_JAVA_PORT", writer)
		body := `{"scope_type":"my","prefs":{"sort":"` + uuid.NewString() + `"}}`
		if status := authenticatedRequest(nativeJava(t), "PUT", "/api/issue-view-preferences", token, body).Code; status != 200 {
			t.Fatalf("legacy preferences returned %d", status)
		}
		var received map[string]any
		for _, conn := range readers {
			frame := liveRead(t, conn)
			if frame["type"] != protocol.EventIssueViewPreferenceChanged || frame["actor_id"] != user ||
				(received != nil && !reflect.DeepEqual(received, frame)) {
				t.Fatalf("legacy event differed on %s", conn.RemoteAddr())
			}
			received = frame
		}
		shards, err := client.XRevRangeN(ctx, realtime.ShardedStreamKey(0), "+", "-", 2000).Result()
		if err != nil {
			t.Fatal(err)
		}
		matches := 0
		for _, record := range shards {
			if record.Values["event_id"] == received["event_id"] {
				matches++
			}
		}
		if (writer == legacy && matches != 0) || (writer == dual && matches != 1) {
			t.Fatalf("writer at %s published %d matching sharded records", writer, matches)
		}
		marker()
	}
}

// Exercise a real Go daemon producer and the reference daemon hub alongside
// two Java control sockets. The same hint may arrive via local and Redis paths.
func checkDaemonRelay(t *testing.T, hub *realtime.Hub, port, peer string) {
	redisClient := liveRedis(t)
	// A fresh identity keeps replays from earlier relay generations observable
	// without delivering those generations to a new test's sockets.
	setup := workspaceFixture(t)
	email := uuid.NewString() + "@example.test"
	owner := setup.User(t, "Control owner", email)
	userToken, err := generateTestJWT(owner, email, "Control owner")
	if err != nil {
		t.Fatal(err)
	}
	workspace := setup.Workspace(t, "Control", "control-"+uuid.NewString())
	fx := testutil.New(testPool, workspace, owner)
	fx.Member(t, workspace, owner, "owner")
	host := "control-" + uuid.NewString()
	raw, err := auth.GenerateDaemonToken()
	if err != nil {
		t.Fatal(err)
	}
	fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": workspace, "owner_id": owner,
		"daemon_id": host, "token_hash": auth.HashToken(raw), "expires_at": time.Now().Add(time.Hour)})
	runtime := fx.Runtime(t, "Control worker", testutil.Cols{"daemon_id": host, "runtime_mode": "local", "provider": "codex"})
	agent := fx.Agent(t, "Control agent", runtime, testutil.Cols{"runtime_mode": "local"})
	issue := fx.Issue(t, "Control fixture")
	task := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "issue_id": issue, "status": "running",
		"started_at": testutil.Raw("now()"), "originator_user_id": owner, "accountable_user_id": owner, "originator_source": "direct_human"})
	fx.Cleanup(t, "DELETE FROM task_supplement_capability WHERE task_id=$1", task)
	fx.Cleanup(t, "DELETE FROM task_token WHERE task_id=$1", task)
	fx.Cleanup(t, "DELETE FROM comment WHERE issue_id=$1", issue)
	fx.Cleanup(t, "DELETE FROM activity_log WHERE issue_id=$1", issue)
	fx.Cleanup(t, "DELETE FROM task_supplement WHERE task_id=$1", task)
	fx.Exec(t, "INSERT INTO task_supplement_capability(task_id,workspace_id,issue_id,capability) VALUES($1,$2,$3,'task-supplement-v1')", task, workspace, issue)
	control := daemonws.NewHub()
	ctx, cancel := context.WithCancel(t.Context())
	relay := realtime.NewShardedStreamRelay(hub, redisClient, nil, realtime.ShardedStreamRelayConfig{Shards: 1, ReadBlock: 150 * time.Millisecond})
	relay.SetDaemonRuntimeDeliverer(control)
	relay.Start(ctx)
	t.Cleanup(func() {
		cancel()
		relay.Stop()
		relay.Wait()
		if err := redisClient.Del(context.Background(), realtime.HeartbeatKey(relay.NodeID())).Err(); err != nil {
			t.Error(err)
		}
	})
	reference := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		control.HandleWebSocket(w, r, daemonws.ClientIdentity{WorkspaceID: workspace, RuntimeIDs: []string{runtime}, UserID: owner})
	}))
	t.Cleanup(reference.Close)
	original := liveSocket(t, "ws"+strings.TrimPrefix(reference.URL, "http"), nil, 101)
	open := func(port, token, query string) *websocket.Conn {
		t.Helper()
		addr := liveSocketURL(t, port) + "/api/daemon/ws" + query
		conn := liveSocket(t, addr, http.Header{"Authorization": {"Bearer " + token}, "X-Client-Version": {"1.0.0"}}, 101)
		if err := conn.WriteJSON(map[string]any{"type": protocol.EventDaemonRPCRequest, "payload": map[string]any{"request_id": "ready", "method": "fixture"}}); err != nil {
			t.Fatal(err)
		}
		if frame := liveRead(t, conn); frame["type"] != protocol.EventDaemonRPCResponse {
			t.Fatal("daemon RPC handshake failed")
		}
		return conn
	}
	local, remote := open(port, raw, "?runtime_id="+runtime), open(peer, raw, "?runtime_id="+runtime)
	expectFor := func(local, remote *websocket.Conn, kind string, expected map[string]any, localFirst bool) {
		t.Helper()
		ref := liveRead(t, original)
		id, _ := ref["event_id"].(string)
		if _, err := ulid.ParseStrict(id); err != nil || ref["type"] != kind || !reflect.DeepEqual(ref["payload"], expected) {
			t.Fatalf("Go daemon hub received %v, want %s", ref["type"], kind)
		}
		if got := liveRead(t, remote); !reflect.DeepEqual(got, ref) {
			t.Fatalf("Java remote daemon disagrees with Go for %s, got %v", kind, got["type"])
		}
		if localFirst {
			delete(ref, "event_id")
		}
		if got := liveRead(t, local); !reflect.DeepEqual(got, ref) {
			t.Fatalf("Java local daemon disagrees with Go for %s, got %v", kind, got["type"])
		}
	}
	expect := func(kind string, expected map[string]any, localFirst bool) {
		t.Helper()
		expectFor(local, remote, kind, expected, localFirst)
	}
	notifier := daemonws.NewRelayNotifier(nil, relay)
	notifier.NotifyTaskAvailable(uuid.NewString(), task)
	notifier.NotifyTaskSupplementAvailable(runtime, task)
	expect(protocol.EventDaemonTaskSupplementAvailable, map[string]any{"runtime_id": runtime, "task_id": task}, false)

	t.Setenv("MULTICA_TEST_JAVA_PORT", port)
	writer := nativeJava(t)
	write := func(method, path, body string, status int) map[string]any {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+userToken)
		req.Header.Set("X-Workspace-ID", workspace)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		writer.ServeHTTP(rec, req)
		var value map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &value); err != nil || rec.Code != status {
			t.Fatalf("%s %s returned %d (%v), want %d", method, path, rec.Code, value["error"], status)
		}
		return value
	}
	// Workspace hints follow a user's identity, including daemons which
	// have not yet bound any runtime. Runtime-only sockets stay silent.
	userLocal, userRemote := open(port, userToken, ""), open(peer, userToken, "")
	notifier.NotifyWorkspacesChanged(uuid.NewString())
	write("PATCH", "/api/workspaces/"+workspace+"/", `{"name":"Control renamed"}`, 200)
	expectFor(userLocal, userRemote, protocol.EventDaemonWorkspacesChanged, map[string]any{}, true)
	notifier.NotifyWorkspacesChanged(owner)
	expectFor(userLocal, userRemote, protocol.EventDaemonWorkspacesChanged, map[string]any{}, false)

	browser := liveSocket(t, liveSocketURL(t, port)+"/ws?workspace_id="+workspace, liveCookie(userToken), 101)
	livePing(t, browser)
	receipt := func(comment any, status string) {
		t.Helper()
		for range 48 {
			frame := liveRead(t, browser)
			if frame["type"] != protocol.EventCommentUpdated {
				continue
			}
			payload, _ := frame["payload"].(map[string]any)
			record, _ := payload["comment"].(map[string]any)
			delivery, _ := record["supplements"].([]any)
			if frame["actor_type"] != "system" || record["id"] != comment || record["issue_id"] != issue ||
				record["supplement_task_id"] != task || record["supplement_status"] != status || len(delivery) != 1 {
				t.Fatalf("missing %s comment receipt on the browser connection", status)
			}
			first, _ := delivery[0].(map[string]any)
			if first["agent_id"] != agent || first["task_id"] != task || first["status"] != status {
				t.Fatalf("expected the %s receipt to identify its task and agent", status)
			}
			return
		}
		t.Fatalf("missing comment update for %s", status)
	}

	client := daemon.NewClient("http://127.0.0.1:" + port)
	defer client.CloseIdleConnections()
	client.SetToken(raw)
	client.SetVersion("1.0.0")
	poller := daemon.NewClient("http://127.0.0.1:" + peer)
	defer poller.CloseIdleConnections()
	poller.SetToken(raw)
	poller.SetVersion("1.0.0")
	idle := func(id string) {
		t.Helper()
		if got, err := poller.ClaimTaskSupplement(ctx, id); err != nil || got != nil {
			t.Fatalf("expected an empty poll for %s, err=%v", id, err)
		}
	}
	hint := func(id string) {
		t.Helper()
		expect(protocol.EventDaemonTaskSupplementAvailable, map[string]any{"runtime_id": runtime, "task_id": id}, true)
	}
	claim := func(id string, comment any, acknowledge bool) {
		t.Helper()
		got, err := poller.ClaimTaskSupplement(ctx, id)
		if err != nil || got == nil || got.CommentID != comment || got.AuthorType != "member" {
			t.Fatalf("failed to claim the signaled supplement for %s: %v", id, err)
		}
		if err := poller.AckTaskSupplement(ctx, id, got.CommentID, acknowledge, "fixture"); err != nil {
			t.Fatal(err)
		}
		idle(id)
	}
	gate := handler.NewRedisTaskSupplementClaimGate(redisClient)
	cleanGate := func(id string) {
		t.Cleanup(func() {
			prefix := "mul:task_supplement_gate:{" + id + "}:"
			if err := redisClient.Del(context.Background(), prefix+"version", prefix+"idle").Err(); err != nil {
				t.Error(err)
			}
		})
	}
	cleanGate(task)
	if err := gate.Signal(ctx, task); err != nil {
		t.Fatal(err)
	}
	idle(task)
	before, oldIdle, err := gate.Load(ctx, task)
	if err != nil || before == "" || oldIdle == nil || oldIdle.Version != before || !oldIdle.IncludeAgentAuthored ||
		oldIdle.WorkspaceID != workspace || oldIdle.RuntimeOwnerID != owner || oldIdle.RuntimeDaemonID != host {
		t.Fatalf("Go could not read the Java poll marker: %v", err)
	}
	path := "/api/issues/" + issue + "/tasks/" + task + "/supplements"
	body := `{"content":"additional context","client_request_id":"` + uuid.NewString() + `"}`
	created := write("POST", path, body, 201)
	hint(task)
	if version, _, err := gate.Load(ctx, task); err != nil || version == before || version == "" {
		t.Fatalf("Java did not replace the Go poll version: %v", err)
	}
	if replay := write("POST", path, body, 200); replay["id"] != created["id"] {
		t.Fatal("replayed supplement created a second comment")
	}
	hint(task)
	// A poll which started before the insert may finish after it. Its empty
	// result must never hide this committed supplement, even on a different node.
	if err := gate.MarkIdle(ctx, task, *oldIdle); err != nil {
		t.Fatal(err)
	}
	claim(task, created["id"], false)
	receipt(created["id"], "failed")
	retried := write("POST", path+"/"+created["id"].(string)+"/retry", "{}", 200)
	if !reflect.DeepEqual(retried, map[string]any{"supplement_task_id": task, "supplement_status": "pending"}) {
		t.Fatal("unexpected retry receipt")
	}
	hint(task)
	receipt(created["id"], "pending")
	version, _, err := gate.Load(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	oldIdle.Version, oldIdle.IncludeAgentAuthored = version, false
	if err := gate.MarkIdle(ctx, task, *oldIdle); err != nil {
		t.Fatal(err)
	}
	claim(task, created["id"], true)
	receipt(created["id"], "delivered")
	steered := write("POST", "/api/issues/"+issue+"/comments", `{"content":"[Control agent](mention://agent/`+agent+`) check retries","steer":true}`, 201)
	hint(task)
	receipt(steered["id"], "pending")
	version, _, err = gate.Load(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	oldIdle.Version, oldIdle.IncludeAgentAuthored, oldIdle.RuntimeDaemonID = version, true, "previous-owner"
	if err := gate.MarkIdle(ctx, task, *oldIdle); err != nil {
		t.Fatal(err)
	}
	claim(task, steered["id"], true)
	receipt(steered["id"], "delivered")

	// Completing over the daemon's own HTTP client emits both a task-specific
	// terminal hint and a runtime-level follow-up without a task id.
	if err := client.CompleteTask(ctx, task, "", "", "", "", false, "", ""); err != nil {
		t.Fatalf("control fixture completion: %v", err)
	}
	expect(protocol.EventDaemonTaskTerminal, map[string]any{"runtime_id": runtime, "task_id": task}, true)
	expect(protocol.EventDaemonTaskAvailable, map[string]any{"runtime_id": runtime}, true)
	chat := fx.ChatSession(t, agent, testutil.Cols{"title": "Control", "runtime_id": runtime, "explicitly_created_at": testutil.Raw("now()")})
	chatTask := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "chat_session_id": chat, "status": "running",
		"started_at": testutil.Raw("now()"), "originator_user_id": owner, "accountable_user_id": owner, "originator_source": "direct_human"})
	fx.InsertNoID(t, "task_supplement_capability", testutil.Cols{"task_id": chatTask, "workspace_id": workspace,
		"issue_id": uuid.NewString(), "capability": "task-supplement-v1"}, "task_id=$1", chatTask)
	fx.Cleanup(t, "DELETE FROM chat_message WHERE chat_session_id=$1", chat)
	fx.Cleanup(t, "DELETE FROM chat_task_supplement WHERE task_id=$1", chatTask)
	cleanGate(chatTask)
	idle(chatTask)
	message := write("POST", "/api/chat/sessions/"+chat+"/messages", `{"content":"check the queue","steer":true}`, 201)
	if message["steered"] != true || message["task_id"] != chatTask {
		t.Fatal("chat did not steer the existing task")
	}
	hint(chatTask)
	claim(chatTask, message["message_id"], true)

	profile := uuid.NewString()
	notifier.NotifyRuntimeProfilesChanged(workspace, profile)
	expect(protocol.EventDaemonRuntimeProfilesChanged, map[string]any{"workspace_id": workspace, "runtime_profile_id": profile}, false)
	notifier.NotifyPendingWork(runtime, "model_list")
	expect(protocol.EventDaemonPendingWork, map[string]any{"runtime_id": runtime, "kind": "model_list"}, false)
	notifier.NotifyRuntimeGone(runtime)
	expect(protocol.EventDaemonHeartbeatAck, map[string]any{"runtime_id": runtime, "status": "runtime_gone", "runtime_gone": true}, false)
	notifier.NotifyTaskAvailable(runtime, task)
	notifier.NotifyRuntimeProfilesChanged(workspace, "")
	expect(protocol.EventDaemonRuntimeProfilesChanged, map[string]any{"workspace_id": workspace}, false)
}
