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

// Compare the same fixture across handlers. Never include catalog bodies in
// failure messages because the owner view can contain launch configuration.
func compareJavaAgentCatalog(t *testing.T, original, direct http.Handler) {
	t.Helper()
	fx := workspaceFixture(t)
	runtime := fx.Runtime(t, uuid.NewString(), testutil.Cols{"runtime_mode": "local", "provider": "codex"})
	agent := fx.Agent(t, uuid.NewString(), runtime, testutil.Cols{
		"runtime_mode": "local", "permission_mode": "public_to", "instructions": "Test <catalog> & skills",
		"runtime_config":        `{"gateway":{"token":"fixture-placeholder"}}`,
		"custom_args":           `["--token=fixture-placeholder","--profile","sample"]`,
		"custom_env":            `{"EXAMPLE":"fixture-placeholder"}`,
		"mcp_config":            `{"example":"fixture-placeholder"}`,
		"conversation_starters": `[{"label":"Start","prompt":"Hello"}]`,
	})
	fx.Insert(t, "agent_invocation_target", testutil.Cols{
		"agent_id": agent, "target_type": "workspace", "target_id": testWorkspaceID,
	})
	issue := fx.Issue(t, "Agent activity")
	task := fx.Task(t, agent, testutil.Cols{
		"runtime_id": runtime, "issue_id": issue, "status": "running", "originator_user_id": testUserID,
		"accountable_user_id": testUserID, "originator_source": "direct_human",
	})
	machine := mintAgentTaskToken(t, agent, task, testUserID)
	label := fx.Insert(t, "issue_label", testutil.Cols{
		"workspace_id": testWorkspaceID, "resource_type": "agent", "color": "#112233", "name": uuid.NewString(),
	})
	skill := fx.Insert(t, "skill", testutil.Cols{
		"workspace_id": testWorkspaceID, "name": uuid.NewString(), "created_by": testUserID,
		"content": "Agent skill body", "config": `{"sample":true}`,
	})
	t.Cleanup(func() {
		for _, table := range []string{"agent_skill", "agent_to_label"} {
			if _, err := testPool.Exec(context.Background(), "DELETE FROM "+table+" WHERE agent_id=$1", agent); err != nil {
				t.Errorf("failed to clean agent fixture from %s", table)
			}
		}
	})

	call := func(handler http.Handler, token, method, path, body string, status int) any {
		t.Helper()
		rec := authenticatedRequest(handler, method, path, token, body)
		if rec.Code != status {
			t.Fatalf("%s %s status %d, want %d", method, path, rec.Code, status)
		}
		if status == http.StatusNoContent {
			if rec.Body.Len() != 0 {
				t.Fatalf("%s %s unexpected response body", method, path)
			}
			return nil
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
			t.Fatalf("agent catalog parity mismatch for %s %s", method, path)
		}
		return got
	}
	path := "/api/agents/" + agent
	for _, token := range []string{testToken, machine} {
		for _, route := range []string{
			"/api/agents", "/api/agents/?include_archived=true", path, path + "/", path + "/labels", path + "/skills",
			"/api/working-agents", "/api/working-agents?type=issue&scope=mine&relation=created",
		} {
			compare(token, "GET", route, "", 200)
		}
	}
	masked := compare(machine, "GET", path, "", 200).(map[string]any)
	if masked["mcp_config"] != nil || masked["mcp_config_redacted"] != true || masked["custom_args_redacted"] != true {
		t.Fatal("task catalog view did not redact configuration")
	}
	compare(testToken, "GET", "/api/agents/invalid", "", 400)
	compare(testToken, "GET", "/api/agents/"+uuid.NewString(), "", 404)
	compare(testToken, "GET", "/api/working-agents?relation=created", "", 400)
	compare(testToken, "POST", path+"/labels", `{"label_id":"invalid"}`, 400)
	compare(testToken, "PUT", path+"/skills", `{"skill_ids":["invalid"]}`, 400)
	compare(testToken, "PUT", path+"/skills/"+skill+"/enabled", `{"enabled":true}`, 404)
	compare(testToken, "PUT", path+"/runtime-skills/enabled",
		`{"runtime_id":"`+uuid.NewString()+`","root":"provider","key":"item","enabled":false}`, 409)
	for _, pair := range []struct{ first, second http.Handler }{{original, direct}, {direct, original}} {
		bind := `{"skill_ids":["` + skill + `","` + skill + `"]}`
		labels := call(pair.first, testToken, "POST", path+"/labels", `{"label_id":"`+label+`"}`, 200)
		skills := call(pair.first, testToken, "PUT", path+"/skills", bind, 200)
		if !reflect.DeepEqual(labels, compare(testToken, "GET", path+"/labels", "", 200)) ||
			!reflect.DeepEqual(skills, compare(testToken, "GET", path+"/skills", "", 200)) {
			t.Fatal("agent assignments did not survive a handler switch")
		}
		disabled := call(pair.second, testToken, "PUT", path+"/skills/"+skill+"/enabled", `{"enabled":false}`, 200)
		if !reflect.DeepEqual(disabled, call(pair.first, testToken, "POST", path+"/skills/add", bind, 200)) {
			t.Fatal("idempotent skill assignment changed the enabled state")
		}
		compare(testToken, "GET", path+"/skills", "", 200)
		compare(testToken, "GET", "/api/agents", "", 200)
		toggle := `{"runtime_id":"` + runtime + `","root":"provider","key":"folder/../item","name":"Example","enabled":`
		call(pair.first, testToken, "PUT", path+"/runtime-skills/enabled", toggle+"false}", 204)
		row := compare(testToken, "GET", path, "", 200).(map[string]any)
		overrides := row["disabled_runtime_skills"].([]any)
		if len(overrides) != 1 || overrides[0].(map[string]any)["key"] != "item" {
			t.Fatal("missing normalized runtime override")
		}
		call(pair.second, testToken, "PUT", path+"/runtime-skills/enabled", toggle+"true}", 204)
		call(pair.second, testToken, "DELETE", path+"/labels/"+label, "", 200)
		call(pair.second, testToken, "DELETE", path+"/skills/"+skill, "", 200)
		row = compare(testToken, "GET", path, "", 200).(map[string]any)
		if len(row["disabled_runtime_skills"].([]any)) != 0 || len(row["skills"].([]any)) != 0 {
			t.Fatal("removed skills remained in the catalog")
		}
		compare(testToken, "GET", path+"/labels", "", 200)
	}
}
