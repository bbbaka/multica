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

// Use only a disposable agent, with no inherited environment. Do not print
// bodies even when the requests disagree or the audit check fails.
func compareJavaAgentConfiguration(t *testing.T, original, direct http.Handler) {
	t.Helper()
	fx := workspaceFixture(t)
	runtime := fx.Runtime(t, uuid.NewString(), testutil.Cols{"runtime_mode": "local", "provider": "codex"})
	agent := fx.Agent(t, uuid.NewString(), runtime, testutil.Cols{"runtime_mode": "local"})
	server := fx.Insert(t, "workspace_mcp_server", testutil.Cols{
		"workspace_id": testWorkspaceID, "created_by": testUserID, "name": uuid.NewString(),
		"config": `{"type":"streamable-http","url":"https://example.test"}`,
	})
	task := fx.Task(t, agent, testutil.Cols{
		"runtime_id": runtime, "status": "running", "originator_user_id": testUserID,
		"accountable_user_id": testUserID, "originator_source": "direct_human",
	})
	machine := mintAgentTaskToken(t, agent, task, testUserID)
	t.Cleanup(func() {
		if _, err := testPool.Exec(context.Background(),
			"DELETE FROM agent_mcp_server WHERE agent_id=$1 AND server_id=$2", agent, server); err != nil {
			t.Error("could not remove MCP assignment fixture")
		}
		if _, err := testPool.Exec(context.Background(),
			"DELETE FROM activity_log WHERE workspace_id=$1 AND details->>'agent_id'=$2 AND action IN ('agent_env_revealed','agent_env_updated')",
			testWorkspaceID, agent); err != nil {
			t.Error("could not remove agent environment audit fixture")
		}
	})
	call := func(h http.Handler, token, method, path, body string, status int) any {
		t.Helper()
		rec := authenticatedRequest(h, method, path, token, body)
		if rec.Code != status {
			t.Fatalf("%s %s status %d, want %d", method, path, rec.Code, status)
		}
		var result any
		if json.Unmarshal(rec.Body.Bytes(), &result) != nil {
			t.Fatalf("%s %s expected JSON", method, path)
		}
		return result
	}
	compare := func(token, method, path, body string, status int) any {
		t.Helper()
		want := call(original, token, method, path, body, status)
		got := call(direct, token, method, path, body, status)
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("agent configuration mismatch for %s %s", method, path)
		}
		return got
	}
	path := "/api/agents/" + agent
	mcp := path + "/mcp-servers"
	batch := "/api/agents/env/batch"
	env := path + "/env"
	compare(testToken, "GET", path+"/dingtalk/groups", "", 200)
	// An unconfigured integration returns a typed denial before the agent lookup.
	status := authenticatedRead(original, path+"/apps", testToken).Code
	if status != 403 && status != 200 {
		t.Fatalf("unexpected connected app status %d", status)
	}
	compare(testToken, "GET", path+"/apps", "", status)
	compare(testToken, "GET", mcp, "", 200)
	compare(testToken, "DELETE", mcp+"/"+server, "", 404)
	compare(testToken, "POST", mcp, `{"server_id":"invalid"}`, 400)
	compare(testToken, "POST", mcp, `{"server_id":"`+uuid.NewString()+`"}`, 404)
	compare(testToken, "POST", path+"/restore", "", 409)
	compare(machine, "GET", env, "", 403)
	compare(machine, "PUT", env, "{}", 403)
	compare(machine, "POST", batch, "{}", 403)
	compare(machine, "POST", mcp, "{}", 403)
	compare(testToken, "PUT", env, `{"custom_env":{"ONE":false}}`, 400)
	compare(testToken, "POST", batch, `{"agent_ids":["`+agent+`"],"set":{"ONE":"****"}}`, 400)
	compare(testToken, "POST", batch, `{"agent_ids":["`+agent+`"],"set":{"ONE":"value"},"unset":["ONE"]}`, 400)

	for _, pair := range []struct{ first, second http.Handler }{{original, direct}, {direct, original}} {
		add := `{"server_id":" ` + server + ` "}`
		assigned := call(pair.first, testToken, "POST", mcp, add, 200)
		if !reflect.DeepEqual(assigned, compare(machine, "GET", mcp, "", 200)) {
			t.Fatal("MCP server missing after handler switch")
		}
		disabled := call(pair.second, testToken, "PUT", mcp+"/"+server+"/enabled", `{"enabled":false}`, 200)
		if !reflect.DeepEqual(disabled, call(pair.first, testToken, "POST", mcp, add, 200)) {
			t.Fatal("re-adding a disabled server changed the binding")
		}
		call(pair.second, testToken, "DELETE", mcp+"/"+server, "", 200)
		compare(testToken, "GET", mcp, "", 200)

		base := `{"custom_env":{"ONE":"fixture-value","TWO":"other-fixture"}}`
		result := call(pair.first, testToken, "PUT", env, base, 200)
		if !reflect.DeepEqual(result, call(pair.second, testToken, "GET", env, "", 200)) {
			t.Fatal("agent environment did not persist across handlers")
		}
		changes := `{"agent_ids":["` + agent + `","` + agent + `"],"set":{"ONE":"fixture-value","THREE":"fixture-update"},"unset":["TWO"],"dry_run":`
		preview := compare(testToken, "POST", batch, changes+"true}", 200).(map[string]any)
		applied := call(pair.second, testToken, "POST", batch, changes+"false}", 200).(map[string]any)
		if !reflect.DeepEqual(preview["results"], applied["results"]) {
			t.Fatal("agent batch preview disagreed with the committed result")
		}
		compare(testToken, "GET", env, "", 200)
		replace := `{"custom_env":{"ONE":"****","MISSING":"****"}}`
		updated := call(pair.first, testToken, "PUT", env, replace, 200)
		if !reflect.DeepEqual(updated, call(pair.second, testToken, "GET", env, "", 200)) {
			t.Fatal("agent environment placeholder did not survive handler switch")
		}
		if _, err := testPool.Exec(t.Context(), "UPDATE agent SET archived_at=now(), archived_by=$2 WHERE id=$1", agent, testUserID); err != nil {
			t.Fatal("could not archive test agent")
		}
		restored := call(pair.second, testToken, "POST", path+"/restore", "", 200)
		if !reflect.DeepEqual(restored, call(pair.first, testToken, "GET", path, "", 200)) {
			t.Fatal("restored agent disagreed with catalog view")
		}
	}
	var reads, writes, leaked int
	err := testPool.QueryRow(t.Context(), `SELECT
		count(*) FILTER (WHERE action='agent_env_revealed'),
		count(*) FILTER (WHERE action='agent_env_updated'),
		count(*) FILTER (WHERE details::text LIKE '%fixture-value%' OR details::text LIKE '%fixture-update%')
		FROM activity_log WHERE workspace_id=$1 AND details->>'agent_id'=$2`, testWorkspaceID, agent).Scan(&reads, &writes, &leaked)
	if err != nil || reads != 8 || writes != 6 || leaked != 0 {
		t.Fatal("agent environment audit did not match committed operations")
	}
}
