package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareSourceCapture(t *testing.T, original, direct http.Handler) {
	ws := workspaceFixture(t).Workspace(t, "Captured context", "capture-"+uuid.NewString())
	fx := testutil.New(testPool, ws, testUserID)
	fx.Member(t, ws, testUserID, "owner")
	email := uuid.NewString() + "@example.test"
	other := fx.User(t, "Other", email)
	fx.Member(t, ws, other, "member")
	otherToken, err := generateTestJWT(other, email, "Other")
	if err != nil {
		t.Fatal(err)
	}
	runtime := fx.Runtime(t, "Capture", testutil.Cols{"status": "online", "metadata": `{"cli_version":"0.4.3","capabilities":["source_context_quick_create_v1"]}`})
	agent := fx.Agent(t, "Capture", runtime)
	squad := fx.Squad(t, "Capture", agent)
	issue := fx.Issue(t, "Capture <plan> & checklist", testutil.Cols{"description": "Capture > one answer"})
	root := fx.Comment(t, issue, "Question")
	comment := fx.Comment(t, issue, "Answer & follow-up", testutil.Cols{"parent_id": root})
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE agent_id=$1", agent)
	fx.Cleanup(t, "DELETE FROM issue_source_context WHERE workspace_id=$1", ws)
	call := func(router http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
		return authenticatedRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("X-Workspace-ID", ws)
			router.ServeHTTP(w, r)
		}), method, path, token, body)
	}
	check := func(rec *httptest.ResponseRecorder, status int) map[string]any {
		t.Helper()
		var reply map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil {
			t.Fatalf("response %d: %v", rec.Code, err)
		}
		if rec.Code != status {
			t.Errorf("HTTP %d, want %d (%v, %v)", rec.Code, status, reply["code"], reply["error"])
		}
		return reply
	}
	preview := func(router http.Handler) map[string]any {
		return check(call(router, http.MethodGet, "/api/comments/"+comment+"/sub-issue-preview", testToken, ""), 200)
	}
	fromGo := preview(original)
	fromJava := preview(direct)
	for _, k := range []string{"source_issue", "comment_thread", "anchor_comment_id", "limits", "capture_token"} {
		if !reflect.DeepEqual(fromGo[k], fromJava[k]) {
			t.Errorf("preview %s: Java %+v, Go %+v", k, fromJava[k], fromGo[k])
		}
	}
	capture := func(router http.Handler, token any) string {
		t.Helper()
		body, err := json.Marshal(map[string]any{"mode": "agent", "capture_token": token,
			"quick_create": map[string]any{"squad_id": squad, "prompt": " Extract ", "priority": "low", "due_date": "2027-02-04"}})
		if err != nil {
			t.Fatal(err)
		}
		accepted := check(call(router, http.MethodPost, "/api/comments/"+comment+"/sub-issues", testToken, string(body)), 202)
		task, _ := accepted["task_id"].(string)
		if uuid.Validate(task) != nil {
			t.Fatalf("missing accepted capture task")
		}
		if fx.Count(t, `SELECT count(*) FROM agent_task_queue q JOIN issue_source_context c ON c.origin_task_id=q.id
  WHERE q.id=$1 AND q.agent_id=$2 AND q.priority=3 AND q.usage_squad_id=$3 AND q.squad_id IS NULL
  AND q.context->>'source_context_id'=c.id::text AND q.context->>'requester_id'=$4
  AND q.context->>'squad_id'=q.usage_squad_id::text AND q.context->>'priority'='low'
  AND q.context->>'parent_issue_id'=c.source_issue_id::text AND q.context->>'due_date'='2027-02-04'
  AND q.initiator_user_id IS NULL AND q.originator_source='direct_human' AND q.trigger_evidence_kind IS NULL`,
			task, agent, squad, testUserID) != 1 {
			t.Error("captured task attribution or context diverged")
		}
		return task
	}
	var reference map[string]any
	retry := func(router http.Handler, id string) {
		t.Helper()
		path := "/api/tasks/" + id + "/retry-source-context"
		rejected := func(token string) {
			t.Helper()
			response := check(call(router, http.MethodPost, path, token, ""), 409)
			if response["code"] != "source_context_retry_unavailable" || response["error"] != "This context can no longer be retried. Start again from the branch point." {
				t.Errorf("unexpected retry refusal %v", response["code"])
			}
		}
		rejected(testToken)
		fx.Exec(t, "UPDATE agent_task_queue SET status='cancelled',completed_at=now() WHERE id=$1", id)
		rejected(testToken)
		fx.Exec(t, "UPDATE agent_task_queue SET status='failed' WHERE id=$1", id)
		rejected(otherToken)
		replies := make(chan *httptest.ResponseRecorder, 2)
		start := make(chan struct{})
		for range 2 {
			go func() { <-start; replies <- call(router, http.MethodPost, path, testToken, "") }()
		}
		close(start)
		first, second := <-replies, <-replies
		if first.Code == 409 {
			first, second = second, first
		}
		success := check(first, 202)
		denied := check(second, 409)
		child, _ := success["id"].(string)
		if uuid.Validate(child) != nil || success["status"] != "queued" || success["agent_id"] != agent || denied["code"] != "source_context_retry_unavailable" {
			t.Errorf("retry did not return one queued task and one refusal (%v, %v)", success["status"], denied["code"])
			return
		}
		if fx.Count(t, `SELECT count(*) FROM agent_task_queue q JOIN agent_task_queue p ON q.rerun_of_task_id=p.id
   JOIN issue_source_context c ON c.origin_task_id=q.id WHERE p.id=$1 AND q.id=$2 AND q.context=p.context
   AND q.retry_of_task_id IS NULL AND q.force_fresh_session AND q.usage_squad_id=p.usage_squad_id
   AND q.originator_user_id=$3 AND q.accountable_user_id=$3 AND q.originator_source='direct_human'`, id, child, testUserID) != 1 {
			t.Error("manual retry lineage, context transfer or attribution mismatch")
		}
		created, _ := success["created_at"].(string)
		if _, err := time.Parse(time.RFC3339Nano, created); err != nil {
			t.Error("invalid creation time")
		}
		attribution, _ := success["attribution"].(map[string]any)
		if attribution["rerun_of_task_id"] != id {
			t.Errorf("missing rerun source: %v", attribution)
		} else {
			attribution["rerun_of_task_id"] = "source"
		}
		delete(success, "id")
		delete(success, "created_at")
		if reference == nil {
			reference = success
		} else if !reflect.DeepEqual(reference, success) {
			t.Errorf("retry response: got %v, Go %v", success, reference)
		}
		rejected(testToken)
	}
	retry(original, capture(original, fromGo["capture_token"]))
	retry(direct, capture(direct, fromJava["capture_token"]))
	retry(direct, capture(original, fromJava["capture_token"]))
	retry(original, capture(direct, fromGo["capture_token"]))
	fx.Exec(t, "UPDATE comment SET content='Updated after preview' WHERE id=$1", root)
	body, _ := json.Marshal(map[string]any{"mode": "agent", "capture_token": fromGo["capture_token"], "quick_create": map[string]any{"agent_id": agent, "prompt": "stale"}})
	for _, router := range []http.Handler{original, direct} {
		stale := check(call(router, http.MethodPost, "/api/comments/"+comment+"/sub-issues", testToken, string(body)), 409)
		if stale["code"] != "source_context_changed" || stale["error"] != "source context changed" {
			t.Error("stale preview was not rejected")
		}
	}
	if fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE agent_id=$1", agent) != 8 {
		t.Error("unexpected tasks after concurrent retries and stale preview")
	}
}
