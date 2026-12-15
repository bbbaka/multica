package main

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareJavaCommentReplay(t *testing.T, original, direct http.Handler) {
	for _, backend := range []struct {
		name   string
		router http.Handler
	}{{"Go", original}, {"Java", direct}} {
		t.Run(backend.name, func(t *testing.T) {
			workspace := workspaceFixture(t).Workspace(t, "Replay", "replay-"+uuid.NewString())
			fx := testutil.New(testPool, workspace, testUserID)
			fx.Member(t, workspace, testUserID, "owner")
			token, err := auth.GenerateDaemonToken()
			if err != nil {
				t.Fatal(err)
			}
			host := "replay-" + uuid.NewString()
			fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": workspace, "owner_id": testUserID,
				"daemon_id": host, "token_hash": auth.HashToken(token), "expires_at": time.Now().Add(time.Hour)})
			rt := fx.Runtime(t, "Replay runtime", testutil.Cols{"runtime_mode": "local", "daemon_id": host, "provider": "codex"})
			agent := fx.Agent(t, "Reader", rt, testutil.Cols{"runtime_mode": "local", "visibility": "workspace", "permission_mode": "public_to"})
			other := fx.Agent(t, "Other", rt, testutil.Cols{"runtime_mode": "local"})
			fx.Exec(t, "INSERT INTO agent_invocation_target(agent_id,target_type,target_id) VALUES ($1,'workspace',$2)", agent, workspace)
			fx.Cleanup(t, "DELETE FROM agent_invocation_target WHERE agent_id=$1", agent)
			issue := fx.Issue(t, "Reconcile inputs", testutil.Cols{"status": "in_progress", "assignee_type": "agent", "assignee_id": agent})
			fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", workspace)
			fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", workspace)
			fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id=$1", issue)
			fx.Cleanup(t, "DELETE FROM activity_log WHERE issue_id=$1", issue)
			fx.Cleanup(t, "DELETE FROM comment WHERE issue_id=$1", issue)
			fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE issue_id=$1", issue)
			fx.Cleanup(t, "DELETE FROM task_supplement WHERE issue_id=$1", issue)

			root := fx.Comment(t, issue, "Main thread")
			reply := func(text string) string {
				return fx.Comment(t, issue, text, testutil.Cols{"parent_id": root})
			}
			workerReply := func(text string) string {
				return fx.Comment(t, issue, text, testutil.Cols{"parent_id": root, "author_type": "agent", "author_id": other})
			}
			planned := reply("Planned before the run but absent from the receipt")
			received := reply("Already handled")
			task := fx.Task(t, agent, testutil.Cols{"runtime_id": rt, "issue_id": issue, "trigger_comment_id": root, "status": "running",
				"originator_user_id": testUserID, "accountable_user_id": testUserID, "originator_source": "direct_human", "started_at": testutil.Raw("now()")})
			fx.Exec(t, `UPDATE agent_task_queue SET coalesced_comment_ids=ARRAY[$2::uuid,$3::uuid],
                delivered_comment_ids=ARRAY[$4::uuid,$3::uuid] WHERE id=$1`, task, planned, received, root)
			cancelled := reply("Cancelled by member")
			fx.Task(t, agent, testutil.Cols{"runtime_id": rt, "issue_id": issue, "trigger_comment_id": cancelled,
				"status": "cancelled", "cancelled_by_type": "member", "cancelled_by_id": testUserID, "completed_at": testutil.Raw("now()")})
			suppressed := reply("Do not start Reader")
			fx.Exec(t, "UPDATE comment SET suppressed_agent_ids=ARRAY[$2::uuid] WHERE id=$1", suppressed, agent)
			mention := " [@Reader](mention://agent/" + agent + ")"
			departed := fx.User(t, "Former member", uuid.NewString()+"@example.test")
			fx.Comment(t, issue, "Membership revoked"+mention, testutil.Cols{"parent_id": root, "author_id": departed})
			reply("/note" + mention)
			reply("Only another agent [@Other](mention://agent/" + other + ")")
			fx.Comment(t, issue, "An unrelated thread"+mention)
			workerReply("Plain worker report")
			alreadyRead := workerReply("Delivered to this run" + mention)
			unread := workerReply("Not delivered" + mention)
			fx.Exec(t, `INSERT INTO task_supplement(task_id,workspace_id,issue_id,comment_id,author_id,client_request_id,status)
                VALUES ($1,$2,$3,$4,$6,$4,'delivered'),($1,$2,$3,$5,$6,$5,'pending')`, task, workspace, issue, alreadyRead, unread, other)
			during := reply("Arrived during execution")
			last := reply("Final request" + mention)

			// Retransmitting the terminal request must not schedule any more work.
			for i := 0; i < 2; i++ {
				out := authenticatedRequest(backend.router, http.MethodPost, "/api/daemon/tasks/"+task+"/complete", token, `{"output":""}`)
				if out.Code != http.StatusOK {
					t.Fatalf("completion %d returned %d", i, out.Code)
				}
				if fx.Count(t, `SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND status='queued'`, issue) != 1 {
					t.Fatal("expected a single follow-up on the finishing agent")
				}
				var previous []string
				fx.QueryRow(t, `SELECT coalesced_comment_ids::text[] FROM agent_task_queue
                    WHERE issue_id=$1 AND agent_id=$2 AND comment_thread_id=$3 AND status='queued'
                    AND trigger_comment_id=$4 AND originator_user_id=$5 AND trigger_evidence_ref_id=$4`,
					issue, agent, root, last, testUserID).Scan(&previous)
				want := []string{planned, unread, during}
				slices.Sort(want)
				slices.Sort(previous)
				if !slices.Equal(previous, want) {
					t.Fatalf("replayed comments %v, want %v", previous, want)
				}
				if fx.Count(t, "SELECT count(*) FROM task_supplement WHERE task_id=$1", task) != 1 ||
					fx.Count(t, "SELECT count(*) FROM task_supplement WHERE task_id=$1 AND comment_id=$2 AND status='delivered'", task, alreadyRead) != 1 {
					t.Fatal("completion must retire only the replayed agent supplement")
				}
			}
		})
	}
}
