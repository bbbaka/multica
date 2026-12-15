package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

func compareSquadBriefing(t *testing.T, original, direct http.Handler) {
	ws := workspaceFixture(t).Workspace(t, "Briefing", "brief-"+uuid.NewString(), testutil.Cols{"issue_prefix": "BRF"})
	fx := testutil.New(testPool, ws, testUserID)
	fx.Member(t, ws, testUserID, "owner")
	token, err := auth.GenerateDaemonToken()
	if err != nil {
		t.Fatal(err)
	}
	host := "brief-" + uuid.NewString()
	fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": ws, "owner_id": testUserID, "daemon_id": host, "token_hash": auth.HashToken(token), "expires_at": time.Now().Add(time.Hour)})
	runtime := fx.Runtime(t, "Brief", testutil.Cols{"runtime_mode": "local", "daemon_id": host, "provider": "codex"})
	create := func(name, notes string) string {
		return fx.Agent(t, name, runtime, testutil.Cols{"runtime_mode": "local", "instructions": notes})
	}
	leader := create("Coordinator", "Base instructions")
	worker := create("Worker", "Worker instructions")
	reviewer := create("Reviewer", "")
	outside := create("Observer", "No team role")
	archived := create("Former", "")
	fx.Exec(t, "UPDATE agent SET archived_at=now() WHERE id=$1", archived)
	squad := fx.Squad(t, "Editing", leader, testutil.Cols{"instructions": "  Follow the style guide.  "})
	fx.SquadMember(t, squad, "agent", leader)
	fx.SquadMember(t, squad, "agent", worker, testutil.Cols{"role": "  writer "})
	fx.SquadMember(t, squad, "agent", reviewer)
	fx.SquadMember(t, squad, "agent", archived)
	fx.SquadMember(t, squad, "member", testUserID, testutil.Cols{"role": "approve"})
	for _, name := range []string{"Review", "Apply", "Disabled"} {
		skill := fx.Insert(t, "skill", testutil.Cols{"workspace_id": ws, "name": name, "created_by": testUserID, "content": "Reusable skill"})
		fx.InsertNoID(t, "agent_skill", testutil.Cols{"agent_id": reviewer, "skill_id": skill, "enabled": name != "Disabled"}, "skill_id=$1 AND agent_id=$2", skill, reviewer)
	}
	steps := `[
      {"status_key":"todo"},
      {"status_key":"in_progress","handler":{"type":"squad","id":"` + squad + `"},"instructions":"  Draft a plan.\nAsk for review. ","next_status_key":"in_review","back_status_key":"todo"},
      {"status_key":"blocked"},
      {"status_key":"in_review","handler":{"type":"project_lead"},"instructions":"Approve or send back.\nKeep a record.","back_status_key":"in_progress"},
      {"status_key":"done","instructions":"Complete."},
      {"status_key":"cancelled","handler":{"type":"creator"}}
    ]`
	flow := fx.Insert(t, "issue_workflow", testutil.Cols{"workspace_id": ws, "name": "Edit and review", "owner_id": testUserID, "description": "", "initial_status_key": "todo", "steps": steps})
	project := fx.Project(t, "Writing", testutil.Cols{"workflow_id": flow, "lead_type": "member", "lead_id": testUserID})
	projectIssue := fx.Issue(t, "Assigned flow", testutil.Cols{"assignee_type": "squad", "assignee_id": squad, "status": "in_progress", "project_id": project})
	starting := fx.Issue(t, "Start", testutil.Cols{"assignee_type": "agent", "assignee_id": outside, "status": "todo", "project_id": project})
	terminal := fx.Issue(t, "Terminal", testutil.Cols{"assignee_type": "agent", "assignee_id": outside, "status": "done", "project_id": project})
	fx.Insert(t, "activity_log", testutil.Cols{"workspace_id": ws, "issue_id": projectIssue, "actor_type": "member", "actor_id": testUserID, "action": "status_changed", "details": "{}"})
	fx.Insert(t, "issue_status", testutil.Cols{"workspace_id": ws, "key": "proofed", "name": "Proof read", "description": "  Ready\n to publish  ", "category": "started", "color": "#ab1132"})
	fx.Insert(t, "issue_status", testutil.Cols{"workspace_id": ws, "key": "released", "name": "已发布", "category": "done", "color": "#abcdef"})
	manualSteps := `[
        {"status_key":"todo"},
        {"status_key":"in_progress"},
        {"status_key":"proofed"},
        {"status_key":"cancelled"},
        {"status_key":"released","back_status_key":"proofed"},
        {"status_key":"done","handler":{"type":"project_lead"},"instructions":"Review the manuscript."}
    ]`
	manual := fx.Insert(t, "issue_workflow", testutil.Cols{"workspace_id": ws, "name": "Release", "owner_id": testUserID, "description": "", "initial_status_key": "todo", "steps": manualSteps})
	publication := fx.Project(t, "Publication", testutil.Cols{"workflow_id": manual})
	prep := fx.Issue(t, "Prepare", testutil.Cols{"assignee_type": "agent", "assignee_id": outside, "status": "todo", "project_id": publication})
	proof := fx.Issue(t, "Proof", testutil.Cols{"assignee_type": "agent", "assignee_id": outside, "status": "proofed", "project_id": publication})
	released := fx.Issue(t, "Published", testutil.Cols{"assignee_type": "agent", "assignee_id": outside, "status": "released", "project_id": publication})
	watch := fx.Issue(t, "Monitor", testutil.Cols{"status": "todo", "project_id": publication})
	fallback := fx.Project(t, "Default project")
	defaultIssue := fx.Issue(t, "Default", testutil.Cols{"assignee_type": "agent", "assignee_id": outside, "status": "todo", "project_id": fallback})
	defaultFlow := fx.Insert(t, "issue_workflow", testutil.Cols{"workspace_id": ws, "name": "Default", "owner_id": testUserID, "description": "", "is_default": true, "initial_status_key": "todo", "steps": `[{"status_key":"todo"},{"status_key":"done"}]`})
	assigned := fx.Issue(t, "Assigned", testutil.Cols{"assignee_type": "squad", "assignee_id": squad, "status": "in_progress"})
	unassigned := fx.Issue(t, "Mention", testutil.Cols{"status": "in_progress"})
	fx.Cleanup(t, "DELETE FROM task_token WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", ws)
	for _, tc := range []struct {
		name, agent, issue, mode string
		leader, steer            bool
		workflow                 string
	}{
		{"assigned-leader", leader, assigned, "leader", true, false, ""},
		{"mentioned-leader", leader, unassigned, "leader", true, true, ""},
		{"member", worker, assigned, "leader", false, false, ""},
		{"direct-leader", leader, assigned, "direct", true, true, ""},
		{"direct-member", worker, assigned, "direct", false, true, ""},
		{"outsider", outside, assigned, "direct", false, false, ""},
		{"stale-leader", outside, assigned, "leader", true, false, ""},
		{"quick-create", leader, "", "direct", false, true, ""},
		{"stale-quick-create", outside, "", "leader", false, true, ""},
		{"workflow-map", leader, projectIssue, "direct", true, true, "map"},
		{"workflow-commands", leader, projectIssue, "leader", true, true, "commands"},
		{"workflow-legacy", leader, projectIssue, "leader", true, false, "legacy"},
		{"workflow-observer", outside, projectIssue, "leader", false, false, "map"},
		{"workflow-member", worker, projectIssue, "leader", false, false, "commands"},
		{"workflow-moved", leader, projectIssue, "leader", true, true, "moved"},
		{"workflow-moved-legacy", leader, projectIssue, "leader", true, false, "moved-legacy"},
		{"workflow-starting", outside, starting, "leader", false, false, "commands"},
		{"workflow-terminal", outside, terminal, "leader", false, false, "map"},
		{"workflow-terminal-commands", outside, terminal, "leader", false, false, "commands"},
		{"custom-map", outside, prep, "leader", false, false, "map"},
		{"custom-commands", outside, prep, "leader", false, false, "commands"},
		{"custom-legacy", outside, prep, "leader", false, false, "legacy"},
		{"custom-unassigned", outside, watch, "leader", false, false, "commands"},
		{"custom-current", outside, proof, "leader", false, false, "commands"},
		{"custom-moved", outside, proof, "leader", false, false, "moved"},
		{"custom-terminal", outside, released, "leader", false, false, "map"},
		{"custom-terminal-back", outside, released, "leader", false, false, "commands"},
		{"default-no-handler", outside, defaultIssue, "leader", false, false, ""},
		{"default-handler", outside, defaultIssue, "leader", false, false, "map"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "default-handler" {
				fx.Exec(t, "UPDATE issue_workflow SET steps=$2 WHERE id=$1", defaultFlow, steps)
			}
			fx.Exec(t, "UPDATE squad SET handoff_mode=$2 WHERE id=$1", squad, tc.mode)
			type brief struct {
				Instructions, SquadID, SquadName string
				Workflow                         string
				StatusMap                        bool
				Leader, Resolved                 bool
			}
			claim := func(router http.Handler) brief {
				t.Helper()
				opts := testutil.Cols{"runtime_id": runtime, "originator_user_id": testUserID, "accountable_user_id": testUserID, "originator_source": "direct_human", "is_leader_task": tc.leader}
				if tc.issue != "" {
					opts["issue_id"] = tc.issue
				} else {
					ctx, err := json.Marshal(map[string]string{"type": "quick_create", "workspace_id": ws, "squad_id": squad, "prompt": "Plan", "requester_id": testUserID})
					if err != nil {
						t.Fatal(err)
					}
					opts["context"] = string(ctx)
				}
				if tc.leader {
					opts["squad_id"] = squad
				}
				opts["usage_squad_id"] = squad
				if strings.HasPrefix(tc.workflow, "moved") {
					opts["workflow_step"] = "todo"
				}
				task := fx.Task(t, tc.agent, opts)
				rec := authenticatedRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", ws)
					var caps []string
					if tc.steer {
						caps = append(caps, protocol.DaemonCapabilityCLICommentSteerV1)
					}
					switch tc.workflow {
					case "map", "moved":
						caps = append(caps, protocol.DaemonCapabilityWorkflowStatusRulesV1, protocol.DaemonCapabilityWorkflowStatusMapV1)
					case "commands":
						caps = append(caps, protocol.DaemonCapabilityWorkflowStatusRulesV1)
					}
					r.Header.Set("X-Client-Capabilities", strings.Join(caps, ","))
					router.ServeHTTP(w, r)
				}), http.MethodPost, "/api/daemon/runtimes/"+runtime+"/tasks/claim", token, "{}")
				var data struct {
					Task struct {
						ID        string `json:"id"`
						SquadID   string `json:"squad_id"`
						SquadName string `json:"squad_name"`
						Leader    bool   `json:"is_leader_task"`
						Resolved  bool   `json:"leader_role_resolved"`
						Workflow  struct {
							Brief     string `json:"brief"`
							StatusMap bool   `json:"status_map"`
						} `json:"project_workflow"`
						Agent struct {
							Instructions string `json:"instructions"`
						} `json:"agent"`
					} `json:"task"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &data); err != nil || rec.Code != 200 || data.Task.ID != task {
					t.Fatalf("did not claim fixture task (%d)", rec.Code)
				}
				fx.Exec(t, "UPDATE agent_task_queue SET status='completed',completed_at=now() WHERE id=$1", task)
				return brief{data.Task.Agent.Instructions, data.Task.SquadID, data.Task.SquadName, data.Task.Workflow.Brief, data.Task.Workflow.StatusMap, data.Task.Leader, data.Task.Resolved}
			}
			want := claim(original)
			got := claim(direct)
			if tc.agent == leader && (!strings.Contains(want.Instructions, "## Squad Operating Protocol") || !strings.Contains(want.Instructions, "skills: Apply, Review") || strings.Contains(want.Instructions, archived)) {
				t.Error("Go leader fixture did not activate a complete briefing")
			}
			if tc.agent == worker && !strings.Contains(want.Instructions, "## Squad Member Brief") {
				t.Error("Go member fixture did not activate a briefing")
			}
			if tc.workflow == "" && want.Workflow != "" {
				t.Fatal("unexpected workflow for unhandled default or issue outside a project")
			}
			if tc.workflow != "" && want.Workflow == "" {
				t.Fatal("fixture did not return the Go project workflow")
			}
			if got.Workflow != want.Workflow || got.StatusMap != want.StatusMap {
				pos := 0
				for pos < len(got.Workflow) && pos < len(want.Workflow) && got.Workflow[pos] == want.Workflow[pos] {
					pos++
				}
				t.Errorf("workflow at %d: got %q vs Go %q", pos, got.Workflow[pos:min(pos+85, len(got.Workflow))], want.Workflow[pos:min(pos+85, len(want.Workflow))])
			}
			if got != want {
				pos := 0
				for pos < len(want.Instructions) && pos < len(got.Instructions) && want.Instructions[pos] == got.Instructions[pos] {
					pos++
				}
				t.Errorf("claim differs: role %t/%t resolved %t/%t picker %t/%t instructions differ at byte %d (length %d/%d)", got.Leader, want.Leader, got.Resolved, want.Resolved, got.SquadID != "", want.SquadID != "", pos, len(got.Instructions), len(want.Instructions))
			}
		})
	}
}
