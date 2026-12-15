package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/daemon"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareQuickCreateOutcome(t *testing.T, original, direct http.Handler) {
	for _, backend := range []struct {
		name   string
		router http.Handler
	}{{"Go", original}, {"Java", direct}} {
		t.Run(backend.name, func(t *testing.T) {
			ws := workspaceFixture(t).Workspace(t, "Quick result", "quick-result-"+uuid.NewString(), testutil.Cols{"issue_prefix": "QCK"})
			fx := testutil.New(testPool, ws, testUserID)
			fx.Member(t, ws, testUserID, "owner")
			daemonToken, err := auth.GenerateDaemonToken()
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(backend.router)
			defer server.Close()
			client := daemon.NewClient(server.URL)
			defer client.CloseIdleConnections()
			client.SetToken(daemonToken)
			client.SetVersion("0.4.3")
			host := "quick-" + uuid.NewString()
			fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": ws, "owner_id": testUserID, "daemon_id": host, "token_hash": auth.HashToken(daemonToken), "expires_at": time.Now().Add(time.Hour)})
			runtime := fx.Runtime(t, "Quick", testutil.Cols{"runtime_mode": "local", "daemon_id": host, "provider": "codex", "metadata": `{"cli_version":"0.4.3","capabilities":["source_context_quick_create_v1"]}`})
			agent := fx.Agent(t, "Writer", runtime, testutil.Cols{"runtime_mode": "local"})
			squad := fx.Squad(t, "Quick", agent)
			parent := fx.Issue(t, "Parent")
			anchor := fx.Comment(t, parent, "Split the research")
			for _, table := range []string{"issue", "issue_source_context", "activity_log", "inbox_item", "search_index_change"} {
				fx.Cleanup(t, "DELETE FROM "+table+" WHERE workspace_id=$1", ws)
			}
			fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id IN (SELECT id FROM issue WHERE workspace_id=$1)", ws)
			fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE agent_id=$1", agent)
			fx.Cleanup(t, "DELETE FROM task_token WHERE workspace_id=$1", ws)
			type fields = map[string]any
			call := func(method, path, token string, data fields, status int) fields {
				t.Helper()
				body, err := json.Marshal(data)
				if err != nil {
					t.Fatal(err)
				}
				out := authenticatedRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", ws)
					backend.router.ServeHTTP(w, r)
				}), method, path, token, string(body))
				var reply fields
				if err := json.Unmarshal(out.Body.Bytes(), &reply); err != nil {
					t.Fatalf("%s response %d: %v", path, out.Code, err)
				}
				if out.Code != status {
					t.Errorf("%s HTTP %d, want %d (%v, %v)", path, out.Code, status, reply["code"], reply["error"])
				}
				return reply
			}
			files := map[string]string{}
			start := func(capture bool) (string, string) {
				t.Helper()
				data := fields{"squad_id": squad, "prompt": "Draft an issue", "priority": "medium", "due_date": "2027-05-12"}
				file := fx.Insert(t, "attachment", testutil.Cols{"workspace_id": ws, "uploader_type": "member", "uploader_id": testUserID,
					"filename": "input.md", "url": "/fixture/" + uuid.NewString(), "content_type": "text/markdown", "size_bytes": 4})
				data["attachment_ids"] = []string{file}
				path := "/api/issues/quick-create"
				if capture {
					preview := call(http.MethodGet, "/api/comments/"+anchor+"/sub-issue-preview", testToken, nil, 200)
					path = "/api/comments/" + anchor + "/sub-issues"
					data = fields{"mode": "agent", "capture_token": preview["capture_token"], "quick_create": data}
				}
				response := call(http.MethodPost, path, testToken, data, 202)
				id, _ := response["task_id"].(string)
				if uuid.Validate(id) != nil {
					t.Fatal("missing task")
				}
				files[id] = file
				task, err := client.ClaimTask(t.Context(), runtime)
				if err != nil || task == nil {
					t.Fatalf("claim did not return a task (error=%v)", err != nil)
				}
				if task.ID != id || task.AgentID != agent || task.SquadID != squad || task.SquadName != "Quick" || task.IsLeaderTask || task.QuickCreatePrompt != "Draft an issue" ||
					task.QuickCreatePriority != "medium" || task.QuickCreateDueDate != "2027-05-12" || len(task.QuickCreateAttachmentIDs) != 1 ||
					task.QuickCreateAttachmentIDs[0] != file || !strings.HasPrefix(task.AuthToken, "mat_") {
					t.Errorf("unexpected quick-create claim (agent=%t squad=%t fields=%t files=%d token=%t)", task.AgentID == agent,
						task.SquadID == squad, task.QuickCreateDueDate == "2027-05-12", len(task.QuickCreateAttachmentIDs), task.AuthToken != "")
				}
				if capture {
					var snapshot fields
					if err := json.Unmarshal(task.QuickCreateSourceContext, &snapshot); err != nil || snapshot["anchor_comment_id"] != anchor || task.ParentIssueID != parent || task.ParentIssueIdentifier != "QCK-1" {
						t.Error("missing captured context in claim")
					}
				} else if len(task.QuickCreateSourceContext) > 0 {
					t.Error("unexpected captured context")
				}
				if _, err = client.StartTask(t.Context(), *task); err != nil {
					t.Fatal("quick-create start failed")
				}
				return id, task.AuthToken
			}
			t.Run("validate-origin", func(t *testing.T) {
				task, token := start(false)
				for _, tc := range []struct {
					actor   string
					body    fields
					status  int
					message string
				}{
					{token, fields{"origin_type": "quick_create"}, 400, "origin_type and origin_id must be provided together"},
					{token, fields{"origin_id": task}, 400, "origin_type and origin_id must be provided together"},
					{token, fields{"origin_type": "agent_create", "origin_id": task}, 400, "unsupported origin_type"},
					{token, fields{"origin_type": "quick_create", "origin_id": "invalid"}, 400, "invalid origin_id"},
					{testToken, fields{"origin_type": "quick_create", "origin_id": task}, 500, "failed to create issue"},
					{token, fields{"origin_type": "quick_create", "origin_id": uuid.NewString()}, 500, "failed to create issue"},
				} {
					tc.body["title"] = "Rejected " + uuid.NewString()
					reply := call(http.MethodPost, "/api/issues", tc.actor, tc.body, tc.status)
					if reply["error"] != tc.message {
						t.Errorf("unexpected validation %v", reply["error"])
					}
				}
				if fx.Count(t, "SELECT count(*) FROM issue WHERE workspace_id=$1 AND title LIKE 'Rejected %'", ws) != 0 {
					t.Error("invalid origin persisted an issue")
				}
				created := call(http.MethodPost, "/api/issues", token, fields{"title": "Agent-created issue"}, 201)
				if fx.Count(t, `SELECT count(*) FROM issue WHERE id=$1 AND creator_type='agent' AND creator_id=$2
     AND origin_type='agent_create' AND origin_id=$3 AND requester_user_id IS NULL`, created["id"], agent, task) != 1 {
					t.Error("missing implicit agent task origin")
				}
				if err := client.CompleteTask(t.Context(), task, "Done", "", "", "", false, "", ""); err != nil {
					t.Error("failed to close validation task")
				}
			})
			for _, tc := range []struct {
				name                  string
				capture, create, fail bool
				output, detail        string
			}{
				{"created", false, true, false, "Created", ""},
				{"captured", true, true, false, "Created", ""},
				{"captured-failure", true, true, true, "Stopped after writing", ""},
				{"no-issue", false, false, false, `  Missing\n\ninputs  `, "Missing\n\ninputs"},
				{"empty", false, false, false, "", "Quick create did not finish successfully"},
				{"long", false, false, false, strings.Repeat("文", 2001), "Quick create failed, but the agent's output was too large to show the reason safely. Check the task's execution log for details."},
				{"failed", false, false, true, "Could not create", "Could not create"},
				{"failed-capture", true, false, true, "Could not create", "Could not create"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					task, token := start(tc.capture)
					title := "Result " + tc.name
					var issue string
					if tc.create {
						body := fields{"title": title, "origin_id": task, "origin_type": "quick_create", "attachment_ids": []string{files[task]}}
						if tc.capture {
							body["parent_issue_id"] = parent
						}
						created := call(http.MethodPost, "/api/issues", token, body, 201)
						issue, _ = created["id"].(string)
						if uuid.Validate(issue) != nil {
							t.Fatal("missing issue")
						}
						if fx.Count(t, `SELECT count(*) FROM issue WHERE id=$1 AND creator_type='agent' AND creator_id=$2
      AND origin_type='quick_create' AND origin_id=$3 AND requester_user_id=$4`, issue, agent, task, testUserID) != 1 {
							t.Error("missing source or requester")
						}
						if fx.Count(t, "SELECT count(*) FROM attachment WHERE id=$1 AND issue_id=$2", files[task], issue) != 1 {
							t.Error("selected requester attachment was not bound")
						}
						if tc.capture && fx.Count(t, `SELECT count(*) FROM issue_source_context WHERE origin_task_id=$1 AND issue_id=$2
       AND state='attached' AND attached_at IS NOT NULL`, task, issue) != 1 {
							t.Error("capture not attached")
						}
					}
					path := "/api/daemon/tasks/" + task + "/complete"
					result := fields{"output": tc.output}
					if tc.fail {
						path = "/api/daemon/tasks/" + task + "/fail"
						result = fields{"error": tc.output}
					}
					call(http.MethodPost, path, daemonToken, result, 200)
					call(http.MethodPost, path, daemonToken, result, 200)
					if fx.Count(t, "SELECT count(*) FROM inbox_item WHERE workspace_id=$1 AND details->>'task_id'=$2 AND type LIKE 'quick_create_%'", ws, task) != 1 {
						t.Error("expected one quick-create notification after duplicate terminal report")
						return
					}
					if tc.create {
						if fx.Count(t, `SELECT count(*) FROM inbox_item i JOIN issue s ON s.id=i.issue_id JOIN agent_task_queue t ON t.issue_id=s.id
        WHERE t.id=$1 AND s.id=$2 AND i.type='quick_create_done' AND i.severity='info' AND i.recipient_id=$3
        AND i.actor_type='agent' AND i.actor_id=$4 AND i.title=s.title AND i.body IS NULL
        AND i.details=jsonb_build_object('agent_id',t.agent_id,'task_id',t.id,'issue_id',s.id,'original_prompt','Draft an issue','identifier','QCK-'||s.number)`, task, issue, testUserID, agent) != 1 {
							t.Error("incorrect success link or inbox payload")
						}
					} else {
						if fx.Count(t, `SELECT count(*) FROM inbox_item i JOIN agent_task_queue t ON i.details->>'task_id'=t.id::text
        WHERE t.id=$1 AND i.type='quick_create_failed' AND i.severity='action_required' AND i.issue_id IS NULL
        AND i.actor_type='agent' AND i.actor_id=$2 AND i.recipient_id=$3 AND i.title='Quick create failed'
        AND i.details->'attachment_ids'=t.context->'attachment_ids'
        AND i.body=$4 AND i.details->>'error'=$4 AND i.details->>'original_prompt'='Draft an issue'
        AND i.details->>'squad_id'=$5 AND i.details->>'priority'='medium' AND i.details->>'due_date'='2027-05-12'
        AND i.details->>'source_context_id'=coalesce(t.context->>'source_context_id','')
        AND i.details->>'parent_issue_id' IS NOT DISTINCT FROM t.context->>'parent_issue_id'`, task, agent, testUserID, tc.detail, squad) != 1 {
							t.Error("incorrect failure or retry details")
						}
					}
				})
			}
		})
	}
}
