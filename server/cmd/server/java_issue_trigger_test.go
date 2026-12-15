package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareJavaIssueTrigger(t *testing.T, original, direct http.Handler) {
	workspace := workspaceFixture(t).Workspace(t, "Issue triggers", "issues-"+uuid.NewString())
	fx := testutil.New(testPool, workspace, testUserID)
	fx.Member(t, workspace, testUserID, "owner")
	rt := fx.Runtime(t, "Assignee runtime")
	agent := fx.Agent(t, "Assignee", rt)
	squad := fx.Squad(t, "Team", agent)
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", workspace)
	fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", workspace)
	fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id IN (SELECT id FROM issue WHERE workspace_id=$1)", workspace)
	fx.Cleanup(t, "DELETE FROM activity_log WHERE workspace_id=$1", workspace)
	fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE agent_id=$1", agent)
	backlog := func(name string) string {
		return fx.Issue(t, name, testutil.Cols{"status": "backlog", "assignee_type": "agent", "assignee_id": agent})
	}
	first, second, covered, blocked := backlog("First"), backlog("Second"), backlog("Already queued"), backlog("Still blocked")
	active := fx.Issue(t, "Active", testutil.Cols{"status": "in_progress", "assignee_type": "agent", "assignee_id": agent})
	triage := fx.Issue(t, "Triage", testutil.Cols{"triage_state": "pending"})
	fx.Task(t, agent, testutil.Cols{"issue_id": covered, "runtime_id": rt})
	fx.InsertNoID(t, "issue_blocker", testutil.Cols{"workspace_id": workspace, "issue_id": blocked, "blocker_issue_id": active,
		"created_by_type": "member", "created_by_id": testUserID}, "issue_id=$1", blocked)
	preview := func(name string, fields map[string]any) {
		t.Run(name, func(t *testing.T) {
			compareTriggerPreview(t, original, direct, workspace, "/api/issues/preview-trigger", fields)
		})
	}
	for _, status := range []string{"todo", "backlog", "in_review", "done", "cancelled"} {
		preview("create-"+status, map[string]any{"is_create": true, "status": status, "assignee_type": "agent", "assignee_id": agent})
	}
	preview("empty", map[string]any{})
	preview("invalid-assignee", map[string]any{"is_create": true, "assignee_type": "agent", "assignee_id": "invalid"})
	preview("member", map[string]any{"is_create": true, "assignee_type": "member", "assignee_id": testUserID})
	preview("squad", map[string]any{"is_create": true, "assignee_type": "squad", "assignee_id": squad})
	preview("bulk", map[string]any{"issue_ids": []string{second, covered, active, blocked, "invalid", uuid.NewString(), first}, "status": "todo"})
	preview("same", map[string]any{"issue_ids": []string{active, triage}, "assignee_type": "agent", "assignee_id": agent})
	preview("too-many", map[string]any{"issue_ids": make([]string, 501)})
	fx.Exec(t, "UPDATE agent_runtime SET status='offline' WHERE id=$1", rt)
	preview("offline-squad", map[string]any{"is_create": true, "assignee_type": "squad", "assignee_id": squad})
	preview("offline-agent", map[string]any{"is_create": true, "assignee_type": "agent", "assignee_id": agent})
	fx.Exec(t, "UPDATE agent_runtime SET status='online' WHERE id=$1", rt)

	for _, backend := range []struct {
		name   string
		router http.Handler
	}{{"Go", original}, {"Java", direct}} {
		t.Run(backend.name, func(t *testing.T) {
			scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Header.Set("X-Workspace-ID", workspace)
				backend.router.ServeHTTP(w, r)
			})
			perform := func(scenario, issue string, body map[string]any, status, reason string, count int) {
				t.Helper()
				fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id=$1", issue)
				payload, err := json.Marshal(body)
				if err != nil {
					t.Fatal(err)
				}
				out := authenticatedRequest(scope, http.MethodPut, "/api/issues/"+issue, testToken, string(payload))
				var result struct {
					Outcome map[string]any `json:"run_outcome"`
				}
				if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &result) != nil {
					t.Fatalf("%s returned HTTP %d", scenario, out.Code)
				}
				var expected map[string]any
				if status != "" {
					expected = map[string]any{"target_type": "agent", "target_id": agent, "status": status, "reason_code": reason}
				}
				if !reflect.DeepEqual(result.Outcome, expected) {
					t.Errorf("%s got %v, want %v", scenario, result.Outcome, expected)
				}
				if got := fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2", issue, agent); got != count {
					t.Errorf("%s queued %d tasks, want %d", scenario, got, count)
				}
			}
			assign := map[string]any{"assignee_type": "agent", "assignee_id": agent}
			suppress := map[string]any{"assignee_type": "agent", "assignee_id": agent, "suppress_run": true}
			perform("assignment", fx.Issue(t, "Assign"), assign, "queued", "queued", 1)
			perform("triage", fx.Issue(t, "Triage", testutil.Cols{"triage_state": "pending"}), assign, "blocked", "issue_in_triage", 0)
			perform("suppressed", fx.Issue(t, "Suppressed"), suppress, "deferred", "run_suppressed", 0)
			perform("parked", fx.Issue(t, "Parked", testutil.Cols{"status": "backlog"}), suppress, "deferred", "deferred", 0)
			promote := map[string]any{"status": "todo"}
			perform("promoted", backlog("Promoted"), promote, "queued", "queued", 1)
			waiting := backlog("Covered")
			fx.Task(t, agent, testutil.Cols{"issue_id": waiting, "runtime_id": rt})
			perform("covered", waiting, promote, "coalesced", "coalesced", 1)
			perform("title-only", backlog("Unchanged"), map[string]any{"title": "Edited"}, "", "", 0)
			ready := fx.Issue(t, "Batch ready")
			parked := fx.Issue(t, "Batch parked", testutil.Cols{"status": "backlog"})
			for _, id := range []string{ready, parked} {
				fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id=$1", id)
			}
			for _, dry := range []bool{true, false} {
				payload, err := json.Marshal(map[string]any{"issue_ids": []string{ready, parked}, "updates": assign, "dry_run": dry})
				if err != nil {
					t.Fatal(err)
				}
				out := authenticatedRequest(scope, http.MethodPost, "/api/issues/batch-update", testToken, string(payload))
				var result struct {
					Results []struct {
						Issue   string         `json:"issue_id"`
						Outcome map[string]any `json:"run_outcome"`
					} `json:"results"`
				}
				if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &result) != nil || len(result.Results) != 2 {
					t.Fatalf("batch dry %v returned %d with %d results", dry, out.Code, len(result.Results))
				}
				for _, row := range result.Results {
					var expected map[string]any
					tasks := 0
					if !dry {
						reason := "deferred"
						if row.Issue == ready {
							reason = "queued"
							tasks = 1
						}
						expected = map[string]any{"target_type": "agent", "target_id": agent, "status": reason, "reason_code": reason}
					}
					if !reflect.DeepEqual(row.Outcome, expected) || fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1", row.Issue) != tasks {
						t.Errorf("batch dry %v got %v, want %v and %d tasks", dry, row.Outcome, expected, tasks)
					}
				}
			}
		})
	}
}
