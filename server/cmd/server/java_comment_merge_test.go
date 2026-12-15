package main

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/testutil"
)

// Each backend must be able to extend the other backend's pending input batch.
func compareJavaCommentMerge(t *testing.T, original, direct http.Handler) {
	for _, pair := range []struct {
		name         string
		start, reply http.Handler
	}{
		{"GoReply", direct, original},
		{"JavaReply", original, direct},
	} {
		t.Run(pair.name, func(t *testing.T) {
			workspace := workspaceFixture(t).Workspace(t, "Comment merge", "comments-"+uuid.NewString())
			fx := testutil.New(testPool, workspace, testUserID)
			fx.Member(t, workspace, testUserID, "owner")
			email := uuid.NewString() + "@example.test"
			member := fx.User(t, "Reviewer", email)
			fx.Member(t, workspace, member, "member")
			token, err := generateTestJWT(member, email, "Reviewer")
			if err != nil {
				t.Fatal(err)
			}
			runtime := fx.Runtime(t, "Comment runtime")
			agent := fx.Agent(t, "Reader", runtime, testutil.Cols{"visibility": "workspace", "permission_mode": "public_to"})
			fx.Exec(t, "INSERT INTO agent_invocation_target(agent_id,target_type,target_id) VALUES ($1,'workspace',$2)", agent, workspace)
			fx.Cleanup(t, "DELETE FROM agent_invocation_target WHERE agent_id=$1", agent)
			issue := fx.Issue(t, "Comment threads")
			fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", workspace)
			fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", workspace)
			fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id=$1", issue)
			fx.Cleanup(t, "DELETE FROM activity_log WHERE issue_id=$1", issue)
			fx.Cleanup(t, "DELETE FROM comment WHERE issue_id=$1", issue)
			fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE issue_id=$1", issue)
			assignment := fx.Task(t, agent, testutil.Cols{"issue_id": issue, "runtime_id": runtime})

			mention := " [@Reader](mention://agent/" + agent + ")"
			post := func(router http.Handler, credential, parent, label, want string) string {
				t.Helper()
				scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", workspace)
					router.ServeHTTP(w, r)
				})
				payload := map[string]string{"content": label + mention}
				if parent != "" {
					payload["parent_id"] = parent
				}
				body, err := json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				out := authenticatedRequest(scope, http.MethodPost, "/api/issues/"+issue+"/comments", credential, string(body))
				var comment struct {
					ID       string `json:"id"`
					Outcomes []struct {
						TargetID string `json:"target_id"`
						Status   string `json:"status"`
						Reason   string `json:"reason_code"`
					} `json:"trigger_outcomes"`
				}
				if out.Code != 201 || json.Unmarshal(out.Body.Bytes(), &comment) != nil || uuid.Validate(comment.ID) != nil || len(comment.Outcomes) != 1 {
					t.Fatalf("%s: got HTTP %d and %d outcomes, want one saved mention", label, out.Code, len(comment.Outcomes))
				}
				result := comment.Outcomes[0]
				reason := want
				if want == "blocked" {
					reason = "internal_error"
				}
				if result.TargetID != agent || result.Status != want || result.Reason != reason {
					t.Errorf("%s: got %+v, want %s/%s", label, result, want, reason)
				}
				return comment.ID
			}
			rootA := post(pair.start, testToken, "", "First topic", "queued")
			rootB := post(pair.start, testToken, "", "Other topic", "queued")
			replyA := post(pair.reply, token, rootA, "New author", "coalesced")
			assertBatch := func(root, latest, author, label, status string) {
				t.Helper()
				if fx.Count(t, `SELECT count(*) FROM agent_task_queue
                    WHERE issue_id=$1 AND agent_id=$2 AND comment_thread_id=$3 AND trigger_comment_id=$4
                    AND originator_user_id=$5 AND accountable_user_id=$5 AND originator_source='direct_human'
                    AND trigger_evidence_kind='comment' AND trigger_evidence_ref_id=$4 AND trigger_summary=$6
                    AND status=$7 AND coalesced_comment_ids=CASE WHEN $3::uuid=$4::uuid THEN '{}'::uuid[] ELSE ARRAY[$3::uuid] END`,
					issue, agent, root, latest, author, label+mention, status) != 1 {
					t.Errorf("incorrect input batch or attribution for %s (%s)", label, status)
				}
			}
			assertBatch(rootA, replyA, member, "New author", "queued")

			// A pending media task accepts more comments without being made runnable.
			fx.Exec(t, `UPDATE agent_task_queue SET status='deferred', fire_at=now()+interval '1 hour',
                context=coalesce(context,'{}')||'{"channel_issue_media_pending":true}'::jsonb
                WHERE issue_id=$1 AND comment_thread_id=$2`, issue, rootB)
			replyB := post(pair.reply, token, rootB, "Waiting for media", "coalesced")
			assertBatch(rootB, replyB, member, "Waiting for media", "deferred")

			// The unique slot is per thread, but coverage is per review head.
			// An old queued run cannot take credit for work on a new revision.
			pr := fx.Insert(t, "github_pull_request", testutil.Cols{
				"workspace_id": workspace, "installation_id": 1, "repo_owner": "example",
				"repo_name": uuid.NewString(), "pr_number": 1, "title": "Revision", "state": "open",
				"html_url": "https://example.test/review", "pr_created_at": testutil.Raw("now()"),
				"pr_updated_at": testutil.Raw("now()"), "head_sha": "next",
			})
			fx.InsertNoID(t, "issue_pull_request", testutil.Cols{"issue_id": issue, "pull_request_id": pr},
				"issue_id=$1 AND pull_request_id=$2", issue, pr)
			fx.Exec(t, `UPDATE agent_task_queue SET context=coalesce(context,'{}')||'{"head_sha":"before"}'::jsonb
                WHERE issue_id=$1 AND comment_thread_id=$2`, issue, rootA)
			post(pair.reply, testToken, rootA, "Review next revision", "blocked")
			assertBatch(rootA, replyA, member, "New author", "queued")
			fx.Exec(t, "UPDATE github_pull_request SET head_sha='before' WHERE id=$1", pr)

			fx.Exec(t, `UPDATE agent_task_queue SET status='dispatched',dispatched_at=now() WHERE issue_id=$1 AND comment_thread_id=$2`, issue, rootA)
			post(pair.reply, testToken, rootA, "After dispatch", "deferred")
			assertBatch(rootA, replyA, member, "New author", "dispatched")
			assertBatch(rootB, replyB, member, "Waiting for media", "deferred")
			if fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1", issue) != 3 ||
				fx.Count(t, `SELECT count(*) FROM agent_task_queue WHERE id=$1 AND trigger_comment_id IS NULL
                    AND comment_thread_id IS NULL AND cardinality(coalesced_comment_ids)=0`, assignment) != 1 {
				t.Fatal("comment dispatch disturbed assignment-level work or created another task")
			}
		})
	}
}
