package main

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareJavaAgentSettings(t *testing.T, original, direct http.Handler) {
	t.Helper()
	fx := workspaceFixture(t)
	source := fx.Runtime(t, uuid.NewString(), testutil.Cols{"runtime_mode": "local", "provider": "codex"})
	target := fx.Runtime(t, uuid.NewString(), testutil.Cols{"runtime_mode": "local", "provider": "claude"})
	agent := fx.Agent(t, uuid.NewString(), source, testutil.Cols{"runtime_mode": "local"})
	task := fx.Task(t, agent, testutil.Cols{
		"runtime_id": source, "status": "running", "originator_user_id": testUserID,
		"accountable_user_id": testUserID, "originator_source": "direct_human",
	})
	machine := mintAgentTaskToken(t, agent, task, testUserID)
	call := func(handler http.Handler, token, method, path, body string, status int) any {
		t.Helper()
		rec := authenticatedRequest(handler, method, path, token, body)
		if rec.Code != status {
			t.Fatalf("%s %s got %d, want %d", method, path, rec.Code, status)
		}
		if status == 204 {
			if rec.Body.Len() != 0 {
				t.Fatalf("%s %s unexpected response body", method, path)
			}
			return nil
		}
		var value any
		if json.Unmarshal(rec.Body.Bytes(), &value) != nil {
			t.Fatalf("%s %s expected JSON", method, path)
		}
		return value
	}
	check := func(token, method, path, body string, status int) any {
		t.Helper()
		want := call(original, token, method, path, body, status)
		got := call(direct, token, method, path, body, status)
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("agent settings mismatch for %s %s", method, path)
		}
		return got
	}
	workspace := "/api/workspaces/" + testWorkspaceID + "/mcp-servers"
	assignments := "/api/agents/" + agent + "/mcp-servers"
	builder := "/api/agent-builder/sessions"
	check(machine, "GET", workspace, "", 200)
	check(machine, "POST", workspace, "{}", 403)
	check(machine, "GET", builder, "", 200)
	for _, invalid := range []string{
		`{}`, `{"name":"bad name"}`, `{"name":"Example","config":null}`,
		`{"name":"Example","config":{}}`, `{"name":"Example","config":"test-only"}`,
	} {
		check(testToken, "POST", workspace, invalid, 400)
	}
	check(testToken, "POST", builder, `{"runtime_id":"bad"}`, 400)
	check(testToken, "PUT", builder+"/"+uuid.NewString()+"/draft", `{"draft":{}}`, 404)
	var instructions string
	for _, pair := range []struct{ first, second http.Handler }{{original, direct}, {direct, original}} {
		name := uuid.NewString()
		body := `{"name":" ` + name + ` ","config":{"type":"sse","url":"https://example.test/sample"}}`
		created := call(pair.first, testToken, "POST", workspace, body, 201).(map[string]any)
		id := created["id"].(string)
		t.Cleanup(func() {
			if _, err := testPool.Exec(context.Background(), "DELETE FROM agent_mcp_server WHERE server_id=$1", id); err != nil {
				t.Error("could not clean up the MCP server bindings")
			}
			if _, err := testPool.Exec(context.Background(), "DELETE FROM workspace_mcp_server WHERE workspace_id=$1 AND id=$2", testWorkspaceID, id); err != nil {
				t.Error("could not clean up the MCP server")
			}
		})
		if created["name"] != name || created["transport"] != "sse" || len(created) != 6 {
			t.Fatal("unexpected MCP inventory projection")
		}
		check(testToken, "POST", workspace, body, 409)
		check(testToken, "GET", workspace, "", 200)
		call(pair.second, testToken, "POST", assignments, `{"server_id":"`+id+`"}`, 200)
		check(testToken, "GET", workspace, "", 200)
		path := workspace + "/" + id
		renamed := call(pair.second, testToken, "PUT", path, `{"name":"`+name+`-renamed"}`, 200).(map[string]any)
		if renamed["transport"] != "sse" || len(renamed) != 6 {
			t.Fatal("MCP rename lost the transport")
		}
		check(testToken, "GET", assignments, "", 200)
		call(pair.first, testToken, "PUT", path, `{"config":{"command":"example"}}`, 200)
		check(testToken, "GET", assignments, "", 200)
		call(pair.second, testToken, "DELETE", path, "", 204)
		check(testToken, "DELETE", path, "", 404)
		if len(check(testToken, "GET", assignments, "", 200).([]any)) != 0 {
			t.Fatal("orphaned assignment after server deletion")
		}

		session := call(pair.first, testToken, "POST", builder, `{"runtime_id":"`+source+`","model":"sample"}`, 201).(map[string]any)
		sessionID := session["session_id"].(string)
		carrier := session["builder_agent_id"].(string)
		t.Cleanup(func() {
			for _, row := range []struct{ query, id string }{
				{"DELETE FROM agent_builder_draft WHERE workspace_id=$1 AND chat_session_id=$2", sessionID},
				{"DELETE FROM chat_session WHERE workspace_id=$1 AND id=$2", sessionID},
				{"DELETE FROM agent WHERE workspace_id=$1 AND id=$2 AND kind='system'", carrier},
			} {
				if _, err := testPool.Exec(context.Background(), row.query, testWorkspaceID, row.id); err != nil {
					t.Error("could not clean up the agent builder fixture")
				}
			}
		})
		var prompt string
		if err := testPool.QueryRow(t.Context(),
			"SELECT instructions FROM agent WHERE id=$1 AND workspace_id=$2 AND kind='system' AND system_key LIKE 'agent_builder:%'",
			carrier, testWorkspaceID).Scan(&prompt); err != nil || prompt == "" || (instructions != "" && instructions != prompt) {
			t.Fatal("agent builder carrier instructions differ")
		}
		instructions = prompt
		check(testToken, "GET", builder, "", 200)
		chat := builder + "/" + sessionID
		call(pair.second, testToken, "PUT", chat+"/draft", `{"draft":{"name":"Example","version":1}}`, 204)
		check(testToken, "GET", builder+"/", "", 200)
		call(pair.first, testToken, "PATCH", chat+"/runtime", `{"runtime_id":"`+target+`"}`, 200)
		call(pair.first, testToken, "PUT", chat+"/draft", `{"draft":{"name":"Updated","version":2}}`, 204)
		sessions := check(machine, "GET", builder, "", 200).(map[string]any)["sessions"].([]any)
		found := false
		for _, value := range sessions {
			row := value.(map[string]any)
			if row["session_id"] == sessionID {
				found = row["runtime_id"] == target && row["draft"].(map[string]any)["version"] == float64(2)
			}
		}
		if !found {
			t.Fatal("builder did not retain the updated draft and runtime")
		}
	}
}
