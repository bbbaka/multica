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
	assigned := fx.Issue(t, "Assigned", testutil.Cols{"assignee_type": "squad", "assignee_id": squad, "status": "in_progress"})
	unassigned := fx.Issue(t, "Mention", testutil.Cols{"status": "in_progress"})
	fx.Cleanup(t, "DELETE FROM task_token WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", ws)
	for _, tc := range []struct {
		name, agent, issue, mode string
		leader, steer            bool
	}{
		{"assigned-leader", leader, assigned, "leader", true, false},
		{"mentioned-leader", leader, unassigned, "leader", true, true},
		{"member", worker, assigned, "leader", false, false},
		{"direct-leader", leader, assigned, "direct", true, true},
		{"direct-member", worker, assigned, "direct", false, true},
		{"outsider", outside, assigned, "direct", false, false},
		{"stale-leader", outside, assigned, "leader", true, false},
		{"quick-create", leader, "", "direct", false, true},
		{"stale-quick-create", outside, "", "leader", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx.Exec(t, "UPDATE squad SET handoff_mode=$2 WHERE id=$1", squad, tc.mode)
			type brief struct {
				Instructions, SquadID, SquadName string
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
				task := fx.Task(t, tc.agent, opts)
				rec := authenticatedRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", ws)
					if tc.steer {
						r.Header.Set("X-Client-Capabilities", protocol.DaemonCapabilityCLICommentSteerV1)
					}
					router.ServeHTTP(w, r)
				}), http.MethodPost, "/api/daemon/runtimes/"+runtime+"/tasks/claim", token, "{}")
				var data struct {
					Task struct {
						ID        string `json:"id"`
						SquadID   string `json:"squad_id"`
						SquadName string `json:"squad_name"`
						Leader    bool   `json:"is_leader_task"`
						Resolved  bool   `json:"leader_role_resolved"`
						Agent     struct {
							Instructions string `json:"instructions"`
						} `json:"agent"`
					} `json:"task"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &data); err != nil || rec.Code != 200 || data.Task.ID != task {
					t.Fatalf("did not claim fixture task (%d)", rec.Code)
				}
				fx.Exec(t, "UPDATE agent_task_queue SET status='completed',completed_at=now() WHERE id=$1", task)
				return brief{data.Task.Agent.Instructions, data.Task.SquadID, data.Task.SquadName, data.Task.Leader, data.Task.Resolved}
			}
			want := claim(original)
			got := claim(direct)
			if tc.agent == leader && (!strings.Contains(want.Instructions, "## Squad Operating Protocol") || !strings.Contains(want.Instructions, "skills: Apply, Review") || strings.Contains(want.Instructions, archived)) {
				t.Error("Go leader fixture did not activate a complete briefing")
			}
			if tc.agent == worker && !strings.Contains(want.Instructions, "## Squad Member Brief") {
				t.Error("Go member fixture did not activate a briefing")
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
