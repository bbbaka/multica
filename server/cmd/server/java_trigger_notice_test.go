package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareJavaTriggerNotices(t *testing.T, original, direct http.Handler) {
	ws := workspaceFixture(t).Workspace(t, "Trigger notices", "notices-"+uuid.NewString())
	fx := testutil.New(testPool, ws, testUserID)
	fx.Member(t, ws, testUserID, "owner")
	owner := fx.User(t, "Other", uuid.NewString()+"@example.test")
	fx.Member(t, ws, owner, "member")
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", ws)
	private := fx.Agent(t, "Hidden", fx.Runtime(t, "Shared"), testutil.Cols{"owner_id": owner})
	runtime := fx.Runtime(t, "Unavailable")
	agent := fx.Agent(t, "Auditor", runtime)
	squad := fx.Squad(t, "Reviewers", agent)
	privateMention := "[@A_*](mention://agent/" + private + ")"
	both := "[@Auditor](mention://agent/" + agent + ") [@Reviewers](mention://squad/" + squad + ")"
	for _, scenario := range []struct{ name, content, metadata string }{
		{"promotion", "", ""},
		{"permission", privateMention, ""},
		{"unusable", both, `{"offline_reason":{"code":"not_executable"}}`},
		{"repair", both, `{"offline_reason":{"code":"not_executable","repair":{"command":"example-command","shell":"powershell"}}}`},
		{"profile", both, `{"offline_reason":{"code":"dsh_profile"}}`},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			if scenario.metadata != "" {
				fx.Exec(t, "UPDATE agent_runtime SET status='offline',metadata=$2 WHERE id=$1", runtime, scenario.metadata)
			}
			invoke := func(router http.Handler) string {
				t.Helper()
				issue := fx.Issue(t, "Notice", testutil.Cols{"status": "backlog", "assignee_type": "agent", "assignee_id": private})
				fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id=$1", issue)
				fx.Cleanup(t, "DELETE FROM comment WHERE issue_id=$1", issue)
				fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE issue_id=$1", issue)
				fx.Cleanup(t, "DELETE FROM activity_log WHERE issue_id=$1", issue)
				scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", ws)
					router.ServeHTTP(w, r)
				})
				var parent string
				if scenario.content == "" {
					out := authenticatedRequest(scope, http.MethodPut, "/api/issues/"+issue, testToken, `{"status":"todo"}`)
					var body struct {
						Outcome struct {
							Status string `json:"status"`
							Reason string `json:"reason_code"`
						} `json:"run_outcome"`
					}
					if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &body) != nil || body.Outcome.Status != "blocked" || body.Outcome.Reason != "invocation_not_allowed" {
						t.Fatalf("private assignment returned HTTP %d, expected an invocation refusal", out.Code)
					}
				} else {
					payload, err := json.Marshal(map[string]string{"content": scenario.content})
					if err != nil {
						t.Fatal(err)
					}
					out := authenticatedRequest(scope, http.MethodPost, "/api/issues/"+issue+"/comments", testToken, string(payload))
					var saved struct {
						ID string `json:"id"`
					}
					if out.Code != 201 || json.Unmarshal(out.Body.Bytes(), &saved) != nil || uuid.Validate(saved.ID) != nil {
						t.Fatalf("comment returned HTTP %d", out.Code)
					}
					if scenario.name == "permission" {
						parent = saved.ID
					}
				}
				if fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1", issue) != 0 {
					t.Fatal("blocked invocation queued work")
				}
				if fx.Count(t, "SELECT count(*) FROM comment WHERE issue_id=$1 AND author_type='system'", issue) != 1 {
					t.Fatal("expected exactly one system notice for the blocked agent")
				}
				var message string
				fx.QueryRow(t, `SELECT content FROM comment WHERE issue_id=$1 AND author_type='system'
                    AND type='system' AND coalesce(parent_id::text,'')=$2 AND author_id='00000000-0000-0000-0000-000000000000'`, issue, parent).Scan(&message)
				if parent != "" {
					var updated time.Time
					fx.QueryRow(t, "SELECT updated_at FROM comment WHERE id=$1", parent).Scan(&updated)
					stamp := updated.UTC().Format("Jan 2, 2006 at 15:04:05 MST")
					if !strings.Contains(message, stamp) || !strings.Contains(message, `A\_\*`) {
						t.Fatal("permission notice lost escaped label or timestamp")
					}
					message = strings.ReplaceAll(message, stamp, "<submitted>")
				}
				return message
			}
			want := invoke(original)
			if got := invoke(direct); got != want || got == "" {
				t.Errorf("notice content mismatch, Go %d bytes and Java %d bytes", len(want), len(got))
			}
		})
	}
}
