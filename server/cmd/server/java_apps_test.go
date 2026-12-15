package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/connectedapps"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func TestJavaAppsParity(t *testing.T) {
	direct := nativeJava(t)
	original := readRouter(t, "", "")
	compare := func(method, path, token, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		want := authenticatedRequest(original, method, path, token, body)
		got := authenticatedRequest(direct, method, path, token, body)
		if want.Code != status || got.Code != status {
			t.Fatalf("%s %s: expected %d, Go %d, Java %d", method, path, status, want.Code, got.Code)
		}
		var left, right any
		if json.Unmarshal(want.Body.Bytes(), &left) == nil && json.Unmarshal(got.Body.Bytes(), &right) == nil {
			if !reflect.DeepEqual(left, right) {
				t.Fatalf("%s %s: JSON differs, Go %s Java %s", method, path, want.Body.String(), got.Body.String())
			}
		} else if got.Body.String() != want.Body.String() {
			t.Fatalf("%s %s: body differs", method, path)
		}
		return got
	}
	compare("GET", "/api/workspaces/"+testWorkspaceID+"/app-call-usage", testToken, "", 200)
	enabled := authenticatedRead(original, "/api/apps", testToken).Code == 200
	if !enabled {
		for _, path := range []string{"/api/apps", "/api/apps/catalog", "/api/apps/oauth/callback", "/api/app-requests", "/api/app-calls", "/api/apps/lark/domains", "/api/integrations/composio/connections", "/api/integrations/composio/callback"} {
			compare("GET", path, testToken, "", 403)
		}
		for _, path := range []string{"/api/apps/mcp", "/api/apps/mcp/mobbin", "/api/apps/lark/proxy"} {
			compare("POST", path, testToken, "{}", 503)
		}
		return
	}
	fx := workspaceFixture(t)
	runtime := fx.Runtime(t, "Apps fixture")
	agent := fx.Agent(t, "Apps fixture agent", runtime)
	issue := fx.Issue(t, "Apps parity")
	task := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "issue_id": issue, "status": "running", "originator_user_id": testUserID, "accountable_user_id": testUserID, "originator_source": "direct_human"})
	for _, table := range []string{"workspace_app_setting", "app_action_rule", "app_tool_class_override", "app_action_request", "app_tool_call", "agent_app", "lark_app_connection", "remote_app_connection", "workspace_composio_connection", "user_composio_connection"} {
		fx.Cleanup(t, "DELETE FROM "+table+" WHERE workspace_id=$1", testWorkspaceID)
	}
	fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1 AND type LIKE 'app_%'", testWorkspaceID)
	fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND trigger_evidence_kind='app_action_request'", issue, agent)
	email := uuid.NewString() + "@example.test"
	member := fx.User(t, "Apps member", email)
	fx.Member(t, testWorkspaceID, member, "member")
	memberToken, err := generateTestJWT(member, email, "Apps member")
	if err != nil {
		t.Fatal(err)
	}
	compare("PUT", "/api/apps/settings", memberToken, "{}", 403)
	compare("GET", "/api/apps/activity?scope=team", memberToken, "", 403)
	compare("POST", "/api/apps/team/connect", memberToken, "{}", 403)
	compare("PUT", "/api/apps/rules?scope=team&toolkit_slug=gmail", memberToken, "{}", 403)
	for _, path := range []string{"/api/apps", "/api/apps/", "/api/apps/rules?scope=personal&toolkit_slug=gmail", "/api/apps/activity?scope=team", "/api/apps/team/impact?toolkit_slug=gmail", "/api/app-calls?issue_id=" + issue, "/api/app-requests", "/api/app-requests/", "/api/app-requests?issue_id=" + issue, "/api/integrations/composio/connections"} {
		compare("GET", path, testToken, "", 200)
	}
	for _, path := range []string{"/api/apps/rules", "/api/apps/activity", "/api/app-requests?before=oops", "/api/app-requests?chat_session_id=oops", "/api/apps/tools", "/api/integrations/composio/connections/invalid/impact"} {
		compare("GET", path, testToken, "", 400)
	}
	compare("POST", "/api/app-requests/"+uuid.NewString()+"/approve", testToken, "{}", 404)
	compare("POST", "/api/app-requests/"+uuid.NewString()+"/reject", testToken, "{}", 404)
	compare("DELETE", "/api/apps/team/connections/"+uuid.NewString(), testToken, "", 404)
	compare("DELETE", "/api/integrations/composio/connections/"+uuid.NewString(), testToken, "", 404)
	compare("POST", "/api/apps/team/connect", testToken, "{}", 400)
	compare("POST", "/api/apps/personal/connect", testToken, "{}", 400)
	compare("POST", "/api/integrations/composio/connect/init", testToken, "{}", 400)
	compare("PUT", "/api/apps/settings", testToken, `{"catalog_mode":"custom","allowed_toolkits":[" GMail ","gmail","feishu","mobbin"]}`, 200)
	compare("POST", "/api/apps/personal/connect", testToken, `{"toolkit_slug":"slack"}`, 403)
	compare("PUT", "/api/apps/rules?scope=personal&toolkit_slug=gmail", testToken, `{"rules":[{"action_class":"delete","policy":"block"}]}`, 200)
	compare("PUT", "/api/apps/tools/class", testToken, `{"toolkit_slug":"gmail","tool_slug":"gmail_list","action_class":"read"}`, 204)
	compare("POST", "/api/apps/team/requests", testToken, `{"toolkit_slug":"gmail"}`, 204)
	compare("GET", "/api/apps", testToken, "", 200)
	compare("GET", "/api/app-requests", testToken, "", 200)
	if rec := authenticatedRequest(direct, "DELETE", "/api/apps/team/requests?toolkit_slug=gmail", testToken, ""); rec.Code != 204 {
		t.Fatalf("dismiss returned %d", rec.Code)
	}
	compare("GET", "/api/app-requests", testToken, "", 200)
	secret := connectedapps.DeriveTokenSecret(composioStateSecret())
	mint := func(expiry time.Time) string {
		token, err := connectedapps.SignTaskToken(secret, task, expiry)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	token := mint(time.Now().Add(time.Hour))
	expired := mint(time.Now().Add(-time.Hour))
	ping := `{"jsonrpc":"2.0","id":1,"method":"ping"}`
	paths := []string{"/api/apps/mcp"}
	if os.Getenv("MULTICA_APPS_SECRET_KEY") != "" {
		paths = append(paths, "/api/apps/mcp/mobbin", "/api/apps/lark/proxy")
		compare("GET", "/api/apps/lark/domains", testToken, "", 200)
		for _, path := range []string{"register/poll", "auth/poll"} {
			compare("POST", "/api/apps/lark/"+path, testToken, `{"session_token":"bad"}`, 400)
		}
		compare("POST", "/api/apps/lark/register/begin", testToken, `{"scope":"team"}`, 400)
		compare("POST", "/api/apps/lark/auth/begin", testToken, `{}`, 412)
		compare("POST", "/api/apps/lark/manual-app", testToken, `{"brand":"intl","app_id":"cli_fixture","app_secret":"local-only"}`, 200)
		compare("GET", "/api/apps/lark/domains", testToken, "", 200)
		compare("POST", "/api/apps/lark/proxy", token, ping, 403)
		compare("POST", "/api/apps/mcp/mobbin", token, ping, 200)
	}
	for _, path := range paths {
		for _, bad := range []string{"", testToken, token + "x", expired} {
			compare("POST", path, bad, ping, 401)
		}
	}
	compare("POST", "/api/apps/mcp", token, ping, 200)
	compare("POST", "/api/apps/mcp", token, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`, 200)
	compare("POST", "/api/apps/mcp", token, `[{"method":"notifications/initialized"},{"method":"ping","id":3}]`, 200)
	compare("POST", "/api/apps/mcp", token, `{"method":"notifications/initialized"}`, 202)
	compare("POST", "/api/apps/mcp", token, `{`, 200)
	fx.Exec(t, "UPDATE agent_task_queue SET originator_user_id=$2, accountable_user_id=$2 WHERE id=$1", task, member)
	for _, path := range paths {
		compare("POST", path, token, ping, 401)
	}
	fx.Exec(t, "UPDATE agent_task_queue SET originator_user_id=$2, accountable_user_id=$2 WHERE id=$1", task, testUserID)
	for _, path := range []string{"/api/apps/oauth/callback?state=bad", "/api/integrations/composio/callback?state=bad"} {
		a, b := authenticatedRead(original, path, ""), authenticatedRead(direct, path, "")
		if a.Code != 302 || b.Code != 302 || a.Header().Get("Location") != b.Header().Get("Location") {
			t.Fatalf("invalid state redirect differs at %s", path)
		}
	}
	provider, err := url.Parse(os.Getenv("COMPOSIO_BASE_URL"))
	if err == nil && provider.Scheme == "http" && provider.Hostname() == "127.0.0.1" && provider.Port() != "" {
		for range 2 {
			rec := authenticatedRequest(direct, "POST", "/api/apps/mcp", token, `{"id":1,"method":"tools/call","params":{"name":"apps_request_connection","arguments":{"app":"gmail","summary":"Read mail"}}}`)
			if rec.Code != 200 || !strings.Contains(rec.Body.String(), "requested:") {
				t.Fatalf("request failed: %d %s", rec.Code, rec.Body.String())
			}
		}
		var request string
		fx.QueryRow(t, "SELECT id FROM app_action_request WHERE task_id=$1 AND status='pending'", task).Scan(&request)
		if fx.Count(t, "SELECT count(*) FROM inbox_item WHERE workspace_id=$1 AND details->>'request_id'=$2 AND type='app_connect_requested'", testWorkspaceID, request) != 1 {
			t.Fatal("expected one notification after duplicate requests")
		}
		compare("GET", "/api/app-requests?issue_id="+issue, testToken, "", 200)
		redacted := compare("GET", "/api/app-requests?issue_id="+issue, memberToken, "", 200)
		if strings.Contains(redacted.Body.String(), `"arguments"`) || !strings.Contains(redacted.Body.String(), `"redacted":true`) {
			t.Fatal("private arguments visible to another member")
		}
		compare("POST", "/api/app-requests/"+request+"/approve", memberToken, "{}", 403)
		compare("POST", "/api/app-requests/"+request+"/approve", testToken, "{}", 409)
		t.Run("LoopbackProvider", func(t *testing.T) {
			testJavaAppsProvider(t, fx, direct, original, agent, token, request, provider.Port())
		})
		compare("POST", "/api/app-requests/"+request+"/reject", testToken, "{}", 409)
		compare("GET", "/api/app-calls?issue_id="+issue, memberToken, "", 200)
		compare("GET", "/api/app-requests?issue_id="+issue, testToken, "", 200)
		compare("GET", "/api/apps/activity?scope=personal&toolkit_slug=gmail", testToken, "", 200)
	}
	fx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE id=$1", task)
	for _, path := range paths {
		compare("POST", path, token, ping, 401)
	}
}

func testJavaAppsProvider(t *testing.T, fx *testutil.Fixture, direct, original http.Handler, agent, token, request, port string) {
	t.Helper()
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var callback string
	var executions atomic.Int32
	stub := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/auth_configs":
			fmt.Fprint(w, `{"items":[{"id":"cfg","toolkit":{"slug":"gmail"},"auth_scheme":"OAUTH2"}]}`)
		case "/toolkits":
			fmt.Fprint(w, `{"items":[{"name":"Gmail","slug":"gmail"}]}`)
		case "/tools":
			fmt.Fprint(w, `{"items":[{"slug":"GMAIL_LIST","name":"List","toolkit":{"slug":"gmail"}},{"slug":"GMAIL_DELETE","name":"Delete","toolkit":{"slug":"gmail"}}]}`)
		case "/connected_accounts/link":
			var link map[string]string
			if json.NewDecoder(r.Body).Decode(&link) != nil || link["user_id"] != testUserID {
				http.Error(w, "bad request", 400)
				return
			}
			mu.Lock()
			callback = link["callback_url"]
			mu.Unlock()
			fmt.Fprint(w, `{"redirect_url":"https://example.test/connect"}`)
		case "/connected_accounts":
			fmt.Fprintf(w, `{"items":[{"id":"acct","user_id":%q,"auth_config":{"id":"cfg"}}]}`, testUserID)
		case "/tools/execute/GMAIL_LIST":
			executions.Add(1)
			fmt.Fprint(w, `{"successful":true,"data":{"ok":true}}`)
		default:
			http.NotFound(w, r)
		}
	})}
	go func() { _ = stub.Serve(listener) }()
	t.Cleanup(func() { _ = stub.Shutdown(context.Background()) })
	for _, path := range []string{"/api/apps/catalog", "/api/apps/tools?toolkit_slug=gmail", "/api/integrations/composio/toolkits"} {
		a := authenticatedRead(original, path, testToken)
		b := authenticatedRead(direct, path, testToken)
		var av, bv any
		if a.Code != 200 || b.Code != 200 || json.Unmarshal(a.Body.Bytes(), &av) != nil || json.Unmarshal(b.Body.Bytes(), &bv) != nil || !reflect.DeepEqual(av, bv) {
			t.Fatalf("%s differs: %d %s %d %s", path, a.Code, a.Body.String(), b.Code, b.Body.String())
		}
	}
	for _, pair := range [][2]http.Handler{{original, direct}, {direct, original}} {
		rec := authenticatedRequest(pair[0], "POST", "/api/apps/personal/connect", testToken, `{"toolkit_slug":"gmail","return_to":"/settings?test=1"}`)
		if rec.Code != 200 {
			t.Fatalf("begin failed: %d", rec.Code)
		}
		mu.Lock()
		u, err := url.Parse(callback)
		mu.Unlock()
		if err != nil || u.Query().Get("state") == "" {
			t.Fatal("missing callback state")
		}
		finish := authenticatedRead(pair[1], u.RequestURI()+"&status=success&connected_account_id=acct", "")
		if finish.Code != 302 || !strings.Contains(finish.Header().Get("Location"), "app_connected=gmail") {
			t.Fatal("callback failed")
		}
	}
	if fx.Count(t, `SELECT count(*) FROM agent_app WHERE agent_id=$1 AND toolkit_slug='gmail' AND account_scope='personal'`, agent) != 1 {
		t.Fatal("approved connection did not attach the app")
	}
	if fx.Count(t, `SELECT count(*) FROM agent_task_queue WHERE trigger_evidence_kind='app_action_request' AND trigger_evidence_ref_id=$1 AND runtime_mcp_overlay IS NOT NULL AND runtime_mcp_overlay::text NOT LIKE '%mca_%'`, request) != 1 {
		t.Fatal("expected one resumed task with a credential-free overlay")
	}
	for _, router := range []http.Handler{original, direct} {
		for _, tool := range []string{"GMAIL_LIST", "GMAIL_DELETE"} {
			body := fmt.Sprintf(`{"id":1,"method":"tools/call","params":{"name":"apps_run_tool","arguments":{"tool":%q,"arguments":{}}}}`, tool)
			rec := authenticatedRequest(router, "POST", "/api/apps/mcp", token, body)
			var rpc struct {
				Result struct {
					IsError bool `json:"isError"`
				}
			}
			if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &rpc) != nil || rpc.Result.IsError != (tool == "GMAIL_DELETE") {
				t.Fatalf("app call %s: %d %s", tool, rec.Code, rec.Body.String())
			}
		}
	}
	if executions.Load() != 2 {
		t.Fatalf("executed %d calls, expected two permitted calls", executions.Load())
	}
}
