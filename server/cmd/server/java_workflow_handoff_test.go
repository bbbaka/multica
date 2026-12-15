package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareWorkflowHandoff(t *testing.T, original, direct http.Handler) {
	ws := workspaceFixture(t).Workspace(t, "Workflow", "wf-"+uuid.NewString(), testutil.Cols{"issue_prefix": "WFL"})
	fx := testutil.New(testPool, ws, testUserID)
	fx.Member(t, ws, testUserID, "owner")
	rt := fx.Runtime(t, "Team")
	agent := fx.Agent(t, "Editor", rt)
	reviewer := fx.Agent(t, "Approver", rt)
	former := fx.Agent(t, "Former leader", rt)
	fx.Exec(t, "UPDATE agent SET archived_at=now() WHERE id=$1", former)
	squad := fx.Squad(t, "Team", reviewer)
	retired := fx.Squad(t, "Retired", former)
	fx.SquadMember(t, squad, "agent", reviewer)
	fx.Insert(t, "issue_status", testutil.Cols{"workspace_id": ws, "key": "proof", "name": "Ready to publish", "category": "started", "color": "#abcdef"})
	flow := func(name, steps string, def bool) string {
		return fx.Insert(t, "issue_workflow", testutil.Cols{"workspace_id": ws, "name": name, "owner_id": testUserID, "description": "", "initial_status_key": "todo", "steps": steps, "is_default": def})
	}
	flow("Default", `[{"status_key":"todo"},{"status_key":"in_progress"},{"status_key":"done"}]`, true)
	id := flow("Publish", `[
        {"status_key":"todo"},
        {"status_key":"in_progress","handler":{"type":"agent","id":"`+agent+`"},"instructions":"Edit the draft."},
        {"status_key":"proof","handler":{"type":"project_lead"},"instructions":"Cross check the notes."},
        {"status_key":"in_review","handler":{"type":"squad","id":"`+squad+`"},"instructions":"Review the work."},
        {"status_key":"done","handler":{"type":"creator"}},
        {"status_key":"cancelled","handler":{"type":"squad","id":"`+retired+`"}}
    ]`, false)
	project := fx.Project(t, "Docs", testutil.Cols{"workflow_id": id, "lead_type": "member", "lead_id": testUserID})
	plain := fx.Project(t, "Default")
	cleanIssue := func(t *testing.T, key string) {
		fx.Cleanup(t, "DELETE FROM task_token WHERE task_id IN (SELECT id FROM agent_task_queue WHERE issue_id=$1)", key)
		for _, table := range []string{"inbox_item", "issue_subscriber", "activity_log", "agent_task_queue"} {
			fx.Cleanup(t, "DELETE FROM "+table+" WHERE issue_id=$1", key)
		}
	}
	snapshot := func(t *testing.T, target string) string {
		var state string
		fx.QueryRow(t, `SELECT jsonb_build_object('status',i.status,'type',i.assignee_type,'assignee',i.assignee_id,'project',i.project_id,'tasks',
                    (SELECT jsonb_agg(jsonb_build_array(q.agent_id,q.status,q.workflow_step,q.handoff_note,q.context->>'workflow_handoff_revision',q.is_leader_task,q.squad_id) ORDER BY q.created_at)
                     FROM agent_task_queue q WHERE q.issue_id=i.id))::text FROM issue i WHERE i.id=$1`, target).Scan(&state)
		return state
	}
	issue := func(t *testing.T, title string, p any, status string, other testutil.Cols) string {
		cols := testutil.Cols{"project_id": p, "status": status}
		for k, v := range other {
			cols[k] = v
		}
		key := fx.Issue(t, title, cols)
		cleanIssue(t, key)
		return key
	}
	fx.Cleanup(t, "DELETE FROM task_token WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM activity_log WHERE workspace_id=$1", ws)
	task := func(t *testing.T, key, who, status string, step, team any) string {
		return fx.Task(t, who, testutil.Cols{"issue_id": key, "squad_id": team, "runtime_id": rt, "workflow_step": step, "status": status, "originator_user_id": testUserID, "accountable_user_id": testUserID, "originator_source": "direct_human"})
	}
	token := func(t *testing.T, run string) string {
		raw := "mat_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		fx.InsertNoID(t, "task_token", testutil.Cols{"token_hash": auth.HashToken(raw), "task_id": run, "agent_id": agent, "workspace_id": ws, "user_id": testUserID, "expires_at": time.Now().Add(time.Hour)}, "task_id=$1", run)
		return raw
	}
	call := func(t *testing.T, router http.Handler, method, path, credential string, body map[string]any) (int, map[string]any) {
		t.Helper()
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("X-Workspace-ID", ws)
			router.ServeHTTP(w, r)
		})
		out := authenticatedRequest(scope, method, strings.TrimSuffix("/api/issues/"+path, "/"), credential, string(payload))
		var data map[string]any
		if err := json.Unmarshal(out.Body.Bytes(), &data); err != nil {
			t.Fatalf("HTTP %d for %s: %v", out.Code, path, err)
		}
		return out.Code, data
	}
	base := issue(t, "Main", project, "todo", testutil.Cols{"assignee_type": "squad", "assignee_id": squad})
	task(t, base, reviewer, "running", "todo", squad)
	task(t, base, agent, "deferred", "todo", squad)
	task(t, base, reviewer, "completed", "todo", squad)
	task(t, base, reviewer, "queued", "todo", nil)
	outside := issue(t, "Outside", nil, "blocked", nil)
	hidden := issue(t, "Triage", project, "todo", testutil.Cols{"triage_state": "pending"})
	for _, tc := range []struct {
		name, key, query string
		status           int
		handoff          bool
	}{
		{"agent", base, "status=in_progress", 200, true},
		{"member", base, "status=proof", 200, true},
		{"squad", base, "status=in_review", 200, true},
		{"creator", base, "status=done", 200, true},
		{"inactive-leader", base, "status=cancelled", 200, false},
		{"same", base, "status=todo", 200, false},
		{"triage", hidden, "status=in_progress", 200, false},
		{"unchanged-project", base, "project_id=" + project, 200, false},
		{"outside-move", outside, "project_id=" + project, 200, true},
		{"unknown", base, "status=not_a_step", 400, false},
		{"invalid", base, "status=blocked", 400, false},
		{"outside-invalid", outside, "status=in_review", 400, false},
		{"not-in-default", base, "project_id=" + plain + "&status=in_review", 400, false},
	} {
		t.Run("preview-"+tc.name, func(t *testing.T) {
			path := tc.key + "/workflow-handoff?" + tc.query
			code, want := call(t, original, http.MethodGet, path, testToken, nil)
			if code != tc.status || (code == 200 && want["handoff"] != tc.handoff) {
				t.Fatalf("Go fixture HTTP %d, handoff=%v, error=%v", code, want["handoff"], want["error"])
			}
			if tc.name == "agent" && (len(want["previous_runs"].([]any)) != 2 || want["brief"] == nil) {
				t.Fatal("Go preview omitted active runs or instructions")
			}
			gotCode, got := call(t, direct, http.MethodGet, path, testToken, nil)
			if code != gotCode || !reflect.DeepEqual(got, want) {
				for k, v := range want {
					if !reflect.DeepEqual(got[k], v) {
						t.Errorf("%s: Java HTTP %d %.195v, Go HTTP %d %.195v", k, gotCode, got[k], code, v)
					}
				}
				if len(got) != len(want) {
					t.Errorf("field count = %d, want %d", len(got), len(want))
				}
			}
		})
	}
	if fx.Count(t, "SELECT count(*) FROM issue WHERE id=$1 AND status='todo' AND assignee_id=$2", base, squad) != 1 {
		t.Fatal("preview wrote the issue")
	}
	for _, tc := range []struct {
		name    string
		p       any
		status  string
		extra   testutil.Cols
		body    map[string]any
		machine bool
		step    any
		http    int
	}{
		{"squad", project, "todo", nil, map[string]any{"status": "in_review"}, false, nil, 200},
		{"squad-deferred", project, "todo", nil, map[string]any{"status": "in_review"}, false, nil, 200},
		{"squad-suppress", project, "todo", nil, map[string]any{"status": "in_review", "suppress_run": true}, false, nil, 200},
		{"squad-stop", project, "todo", testutil.Cols{"assignee_id": squad, "assignee_type": "squad"}, map[string]any{"status": "proof", "stop_previous_assignee_runs": true}, false, nil, 200},
		{"squad-stop-self", project, "todo", testutil.Cols{"assignee_id": squad, "assignee_type": "squad"}, map[string]any{"status": "proof", "stop_previous_assignee_runs": true}, true, "todo", 200},
		{"assigned", project, "todo", nil, map[string]any{"status": "in_progress"}, false, nil, 200},
		{"manual", project, "todo", nil, map[string]any{"status": "in_progress", "assignee_type": "member", "assignee_id": testUserID}, false, nil, 200},
		{"assigned-note", project, "todo", nil, map[string]any{"status": "in_progress", "handoff_note": "Please follow up."}, false, nil, 200},
		{"member", project, "todo", nil, map[string]any{"status": "proof"}, false, nil, 200},
		{"retired", project, "todo", nil, map[string]any{"status": "cancelled"}, false, nil, 200},
		{"triage", project, "todo", testutil.Cols{"triage_state": "pending"}, map[string]any{"status": "in_progress"}, false, nil, 200},
		{"untouched", project, "blocked", nil, map[string]any{"title": "Still here"}, false, nil, 200},
		{"outside", nil, "todo", nil, map[string]any{"status": "in_review"}, false, nil, 400},
		{"limited", plain, "todo", nil, map[string]any{"status": "in_review"}, false, nil, 400},
		{"forbidden", project, "todo", nil, map[string]any{"status": "blocked"}, false, nil, 400},
		{"move", nil, "blocked", nil, map[string]any{"project_id": project}, false, nil, 200},
		{"enter", nil, "blocked", nil, map[string]any{"project_id": project, "enter_workflow_step": true}, false, nil, 200},
		{"keep-step", nil, "in_progress", nil, map[string]any{"project_id": project}, false, nil, 200},
		{"same", project, "todo", nil, map[string]any{"project_id": project, "status": "in_progress"}, false, nil, 200},
		{"same-bound", project, "proof", nil, map[string]any{"status": "proof"}, true, "in_progress", 200},
		{"stale", project, "proof", nil, map[string]any{"status": "done"}, true, "in_progress", 409},
		{"bound", project, "in_progress", nil, map[string]any{"status": "proof"}, true, "in_progress", 200},
		{"unbound", project, "in_progress", nil, map[string]any{"status": "proof"}, true, nil, 200},
		{"ignored-default", plain, "in_progress", nil, map[string]any{"status": "done"}, true, "todo", 200},
		{"ignored-outside", nil, "in_progress", nil, map[string]any{"status": "done"}, true, "todo", 200},
	} {
		t.Run("write-"+tc.name, func(t *testing.T) {
			invoke := func(router http.Handler) (int, map[string]any) {
				target := issue(t, tc.name, tc.p, tc.status, tc.extra)
				credential := testToken
				if tc.name == "squad-deferred" {
					task(t, target, reviewer, "queued", "todo", nil)
				}
				var ownTeam any
				if strings.HasPrefix(tc.name, "squad-stop") {
					task(t, target, reviewer, "deferred", "todo", squad)
					task(t, target, reviewer, "queued", "todo", nil)
					ownTeam = squad
					if !tc.machine {
						task(t, target, agent, "queued", "todo", squad)
					}
				}
				if tc.machine {
					run := task(t, target, agent, "running", tc.step, ownTeam)
					credential = token(t, run)
					fx.Insert(t, "activity_log", testutil.Cols{"workspace_id": ws, "issue_id": target, "actor_type": "member", "actor_id": testUserID, "action": "status_changed", "details": "{}"})
				}
				code, data := call(t, router, http.MethodPut, target, credential, tc.body)
				result := map[string]any{}
				if code == 200 {
					for _, k := range []string{"project_id", "status", "assignee_type", "assignee_id", "run_outcome"} {
						result[k] = data[k]
					}
				} else {
					result = data
				}
				if code == 409 && result["code"] == "workflow_step_moved" {
					var identifier string
					fx.QueryRow(t, "SELECT 'WFL-' || number FROM issue WHERE id=$1", target).Scan(&identifier)
					msg, _ := result["error"].(string)
					if !strings.HasPrefix(msg, identifier+" ") {
						t.Errorf("missing identifier %q in %q", identifier, msg)
					}
					result["error"] = strings.TrimPrefix(msg, identifier)
				}
				result["state"] = snapshot(t, target)
				if tc.name == "squad" || tc.name == "squad-deferred" {
					pending := "queued"
					if tc.name == "squad-deferred" {
						pending = "deferred"
					}
					if fx.Count(t, `SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND is_leader_task AND squad_id=$2
                        AND status=$3 AND workflow_step='in_review' AND context->>'workflow_handoff_revision'='2' AND handoff_note IS NULL`, target, squad, pending) != 1 {
						t.Errorf("missing %s team handoff: %v", pending, result)
					}
				}
				return code, result
			}
			code, want := invoke(original)
			if code != tc.http {
				t.Fatalf("Go fixture HTTP %d: %v", code, want["error"])
			}
			gotCode, got := invoke(direct)
			if code != gotCode || !reflect.DeepEqual(got, want) {
				t.Errorf("Java HTTP %d vs Go HTTP %d", gotCode, code)
				for k, v := range want {
					if !reflect.DeepEqual(got[k], v) {
						t.Errorf("%s: Java %.360v vs Go %.360v", k, got[k], v)
					}
				}
			}
		})
	}
	for _, tc := range []struct {
		name, initial string
		p             any
		body          map[string]any
		dry           bool
		outcome       string
	}{
		{"outside-invalid", "todo", nil, map[string]any{"status": "in_review"}, false, "skipped"},
		{"invalid", "todo", project, map[string]any{"status": "blocked"}, false, "skipped"},
		{"dry-invalid", "todo", project, map[string]any{"status": "blocked"}, true, "skipped"},
		{"dry-valid", "todo", project, map[string]any{"status": "in_progress"}, true, "would_update"},
		{"assign", "todo", project, map[string]any{"status": "in_progress"}, false, "updated"},
		{"squad", "todo", project, map[string]any{"status": "in_review"}, false, "updated"},
		{"member", "todo", project, map[string]any{"status": "proof"}, false, "updated"},
		{"move", "blocked", nil, map[string]any{"project_id": project}, false, "updated"},
		{"unchanged", "todo", project, map[string]any{"status": "todo"}, false, "unchanged"},
	} {
		t.Run("batch-"+tc.name, func(t *testing.T) {
			invoke := func(router http.Handler) map[string]any {
				target := issue(t, tc.name, tc.p, tc.initial, nil)
				before := snapshot(t, target)
				code, data := call(t, router, http.MethodPost, "batch-update", testToken, map[string]any{"issue_ids": []string{target}, "updates": tc.body, "dry_run": tc.dry})
				if code != 200 {
					t.Fatalf("HTTP %d: %v", code, data)
				}
				results, ok := data["results"].([]any)
				if !ok || len(results) != 1 {
					t.Fatalf("unexpected results: %v", results)
				}
				item := results[0].(map[string]any)
				var identifier string
				fx.QueryRow(t, "SELECT 'WFL-' || number FROM issue WHERE id=$1", target).Scan(&identifier)
				if item["issue_id"] != target || item["identifier"] != identifier {
					t.Errorf("wrong issue: %v", item)
				}
				delete(item, "issue_id")
				delete(item, "identifier")
				if item["outcome"] != tc.outcome {
					t.Errorf("expected %s: %v", tc.outcome, item)
				}
				data["state"] = snapshot(t, target)
				if (tc.dry || tc.outcome == "skipped") && before != data["state"] {
					t.Error("unexpected write or task enqueue")
				}
				return data
			}
			want, got := invoke(original), invoke(direct)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("batch Java %v vs Go %v", got, want)
			}
		})
	}
	fx.Exec(t, "UPDATE workspace SET issue_counter=(SELECT max(number) FROM issue WHERE workspace_id=$1) WHERE id=$1", ws)
	for _, tc := range []struct {
		name, status string
		p            any
		http         int
	}{
		{"agent", "in_progress", project, 201},
		{"manual-agent", "todo", nil, 201},
		{"update-only-options", "todo", nil, 201},
		{"open-blocker", "todo", nil, 201},
		{"squad", "in_review", project, 201},
		{"member", "proof", project, 201},
		{"outside", "in_review", nil, 400},
		{"limited", "in_review", plain, 400},
		{"retired", "cancelled", project, 201},
	} {
		t.Run("create-"+tc.name, func(t *testing.T) {
			invoke := func(router http.Handler) map[string]any {
				title := tc.name + " " + uuid.NewString()
				input := map[string]any{"title": title, "project_id": tc.p, "status": tc.status}
				if tc.name == "manual-agent" || tc.name == "update-only-options" || tc.name == "open-blocker" {
					input["assignee_type"] = "agent"
					input["assignee_id"] = agent
				}
				if tc.name == "update-only-options" {
					input["suppress_run"] = true
					input["handoff_note"] = "For updates only"
				}
				if tc.name == "open-blocker" {
					input["blocked_by"] = []string{base}
				}
				code, data := call(t, router, http.MethodPost, "", testToken, input)
				if code != tc.http {
					t.Errorf("expected %d, received HTTP %d: %v", tc.http, code, data["error"])
				}
				if code != 201 {
					if fx.Count(t, "SELECT count(*) FROM issue WHERE workspace_id=$1 AND title=$2", ws, title) != 0 {
						t.Error("failed creation persisted an issue")
					}
					return data
				}
				key := data["id"].(string)
				fx.Cleanup(t, "DELETE FROM issue WHERE id=$1", key)
				cleanIssue(t, key)
				fx.Cleanup(t, "DELETE FROM issue_blocker WHERE issue_id=$1", key)
				if _, ok := data["run_outcome"]; ok {
					t.Error("create unexpectedly returned a run outcome")
				}
				return map[string]any{"pr_auto_complete_disabled": data["pr_auto_complete_disabled"], "status": data["status"], "assignee_id": data["assignee_id"], "assignee_type": data["assignee_type"], "run_outcome": data["run_outcome"], "state": snapshot(t, key)}
			}
			want, got := invoke(original), invoke(direct)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("create Java %v vs Go %v", got, want)
			}
		})
	}
}
