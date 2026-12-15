package main

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/daemon"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// Both backends must send the same conversation and keep supplements private,
// including when a manual refresh fails or the provider returns no suggestions.
func checkChatSuggestions(t *testing.T, port, original, direct string) {
	t.Helper()
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 {
		t.Fatal("invalid loopback model port")
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(number)))
	if os.Getenv("MULTICA_LLM_BASE_URL") != "http://"+addr+"/v1" {
		t.Fatal("chat suggestion tests require the loopback provider")
	}
	var calls atomic.Int32
	requests := make(chan map[string]any, 12)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || json.NewDecoder(r.Body).Decode(&body) != nil {
			t.Error("unexpected model request")
			http.Error(w, "invalid model request", 400)
			return
		}
		requests <- body
		w.Header().Set("Content-Type", "application/json")
		var content string
		switch calls.Add(1) {
		case 1:
			content = `{"actions":[{"label":"  Continue    now  "},{"label":"continue now"},{"label":"Review","prompt":"Read changes","primary":true}]}`
		case 2:
			content = `{"actions":[]}`
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"failure fixture","code":"invalid_value"}}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{
			"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": content},
		}}})
	}))
	server.Listener.Close()
	server.Listener, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	defer server.Close()
	var goRequests []map[string]any
	for _, target := range []struct{ name, endpoint string }{{"Go", original}, {"Java", direct}} {
		t.Run(target.name, func(t *testing.T) {
			calls.Store(0)
			exerciseChatSuggestions(t, target.endpoint)
			if calls.Load() != 3 {
				t.Fatalf("model calls = %d, want 3", calls.Load())
			}
			for i := range 3 {
				req := <-requests
				messages, ok := req["messages"].([]any)
				if !ok || len(messages) != 2 || req["model"] != "fixture" || req["max_completion_tokens"] != float64(2048) {
					t.Fatal("missing suggestion context or model settings")
				}
				text := messages[1].(map[string]any)["content"].(string)
				if !strings.Contains(text, "[user]: Check the report\n[agent]: Results are ready") ||
					strings.Contains(text, "queue for later") || (i > 0) != strings.Contains(text, "- Continue now\n- Review") {
					t.Fatal("suggestion context lost the answered input or included the wrong turn")
				}
				if target.name == "Go" {
					goRequests = append(goRequests, req)
				} else if len(goRequests) != 3 || !reflect.DeepEqual(req, goRequests[i]) {
					t.Fatalf("model request %d differs between servers", i+1)
				}
			}
		})
	}
}

func exerciseChatSuggestions(t *testing.T, endpoint string) {
	t.Helper()
	fx := workspaceFixture(t)
	ctx := t.Context()
	httpBase := "http" + strings.TrimPrefix(endpoint, "ws")
	host := "quick-actions-" + uuid.NewString()
	key, err := auth.GenerateDaemonToken()
	if err != nil {
		t.Fatal(err)
	}
	fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": testWorkspaceID, "owner_id": testUserID,
		"daemon_id": host, "token_hash": auth.HashToken(key), "expires_at": time.Now().Add(time.Hour)})
	runtime := fx.Runtime(t, "Chat suggestions", testutil.Cols{"daemon_id": host, "runtime_mode": "local", "provider": "codex"})
	agent := fx.Agent(t, "Reports", runtime, testutil.Cols{"runtime_mode": "local"})
	session := fx.ChatSession(t, agent, testutil.Cols{"title": "Reports"})
	task := uuid.NewString()
	fx.Task(t, agent, testutil.Cols{"id": task, "runtime_id": runtime, "chat_session_id": session, "chat_input_task_id": task,
		"status": "running", "originator_user_id": testUserID, "accountable_user_id": testUserID,
		"initiator_user_id": testUserID, "originator_source": "direct_human"})
	fx.Cleanup(t, "DELETE FROM chat_message WHERE chat_session_id=$1", session)
	fx.Insert(t, "chat_message", testutil.Cols{"chat_session_id": session, "task_id": task,
		"role": "user", "content": "Check the report", "created_at": testutil.Raw("now()-interval '2 minutes'")})
	fx.Insert(t, "chat_message", testutil.Cols{"chat_session_id": session, "task_id": uuid.NewString(),
		"role": "user", "content": "queue for later", "created_at": testutil.Raw("now()-interval '1 minute'")})
	email := uuid.NewString() + "@example.test"
	watcher := fx.User(t, "Spectator", email)
	fx.Member(t, testWorkspaceID, watcher, "member")
	token, err := generateTestJWT(watcher, email, "Spectator")
	if err != nil {
		t.Fatal(err)
	}
	url := endpoint + "/ws?workspace_id=" + testWorkspaceID
	owner := liveSocket(t, url, liveCookie(testToken), 101)
	bystander := liveSocket(t, url, liveCookie(token), 101)
	livePing(t, owner)
	livePing(t, bystander)
	client := daemon.NewClient(httpBase)
	client.SetVersion("1.0.0")
	client.SetToken(key)
	defer client.CloseIdleConnections()
	if err := client.CompleteTask(ctx, task, "Results are ready", "", "worker-session", "", false, "", ""); err != nil {
		t.Fatalf("complete chat task: %v", err)
	}
	read := func(want string) map[string]any {
		t.Helper()
		for {
			event := liveRead(t, owner)
			if event["type"] != "chat:done" && event["type"] != "chat:quick_actions" {
				continue
			}
			payload, ok := event["payload"].(map[string]any)
			if !ok || event["type"] != want || payload["chat_session_id"] != session || payload["task_id"] != task {
				t.Fatalf("unexpected chat event while waiting for %s: %v", want, event["type"])
			}
			return payload
		}
	}
	done := read("chat:done")
	message, ok := done["message_id"].(string)
	if !ok || message == "" || done["content"] != "Results are ready" || done["quick_actions_pending"] != true {
		t.Fatalf("missing pending indication in chat:done (keys %d)", len(done))
	}
	expected := []any{map[string]any{"label": "Continue now", "prompt": "Continue now"},
		map[string]any{"label": "Review", "prompt": "Read changes", "primary": true}}
	for i := range 3 {
		if i > 0 {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, httpBase+"/api/chat/sessions/"+session+"/quick-actions/regenerate",
				strings.NewReader(`{"message_id":"`+message+`"}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+testToken)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Workspace-ID", testWorkspaceID)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			var result map[string]any
			err = json.NewDecoder(resp.Body).Decode(&result)
			resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusAccepted || result["message_id"] != message {
				t.Fatalf("refresh %d returned %d, want accepted on the same message", i, resp.StatusCode)
			}
		}
		payload := read("chat:quick_actions")
		_, hasFailed := payload["failed"]
		if payload["message_id"] != message || !reflect.DeepEqual(payload["quick_actions"], expected) ||
			(i == 2) != hasFailed || (i == 2 && payload["failed"] != true) {
			t.Fatalf("wrong suggestion payload at step %d (failed=%v)", i, payload["failed"])
		}
		var stored []any
		if err := testPool.QueryRow(ctx, "SELECT quick_actions FROM chat_message WHERE id=$1 AND task_id=$2", message, task).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(stored, expected) {
			t.Fatalf("wrong persisted suggestions at step %d", i)
		}
	}
	for _, tc := range []struct {
		name, output, kind string
		channel            bool
	}{
		{"channel", "Delivered to channel", "message", true},
		{"empty", "", "no_response", false},
	} {
		task = uuid.NewString()
		fx.Task(t, agent, testutil.Cols{"id": task, "runtime_id": runtime, "chat_session_id": session, "chat_input_task_id": task,
			"status": "running", "originator_user_id": testUserID, "accountable_user_id": testUserID,
			"initiator_user_id": testUserID, "originator_source": "direct_human"})
		fx.Insert(t, "chat_message", testutil.Cols{"chat_session_id": session, "task_id": task, "role": "user",
			"content": "Follow up", "channel_ingested": tc.channel})
		if err := client.CompleteTask(ctx, task, tc.output, "", "worker-session", "", false, "", ""); err != nil {
			t.Fatalf("complete %s turn: %v", tc.name, err)
		}
		done = read("chat:done")
		if done["quick_actions_pending"] != nil || done["message_kind"] != tc.kind {
			t.Fatalf("%s turn must resolve without starting suggestions", tc.name)
		}
	}
	if err := bystander.WriteJSON(map[string]any{"type": "ping"}); err != nil {
		t.Fatal(err)
	}
	for {
		msg := liveRead(t, bystander)
		if msg["type"] == "pong" {
			break
		}
		if kind, _ := msg["type"].(string); strings.HasPrefix(kind, "chat:") {
			t.Fatalf("private %s delivered to another member", kind)
		}
	}
}
