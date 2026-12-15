package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareTriggerPreview(t *testing.T, original, direct http.Handler, workspace, path string, fields map[string]any) map[string]any {
	t.Helper()
	payload, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	invoke := func(router http.Handler) (int, map[string]any) {
		t.Helper()
		scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("X-Workspace-ID", workspace)
			router.ServeHTTP(w, r)
		})
		out := authenticatedRequest(scope, http.MethodPost, path, testToken, string(payload))
		var result map[string]any
		if err := json.Unmarshal(out.Body.Bytes(), &result); err != nil {
			t.Fatalf("trigger preview returned HTTP %d without a JSON object", out.Code)
		}
		return out.Code, result
	}
	code, want := invoke(original)
	gotCode, got := invoke(direct)
	if code >= 500 || gotCode != code || !reflect.DeepEqual(got, want) {
		t.Errorf("preview returned %d %v, Go returned %d %v", gotCode, got, code, want)
	}
	return want
}

func compareJavaCommentRouting(t *testing.T, original, direct http.Handler) {
	workspace := workspaceFixture(t).Workspace(t, "Routing", "routes-"+uuid.NewString())
	fx := testutil.New(testPool, workspace, testUserID)
	fx.Member(t, workspace, testUserID, "owner")
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", workspace)
	rt := fx.Runtime(t, "Reader runtime")
	reader := fx.Agent(t, "Reader", rt)
	assigned := fx.Agent(t, "Assignee", rt)
	detached := fx.Agent(t, "Detached", "")
	issue := fx.Issue(t, "Choose a target", testutil.Cols{"assignee_id": assigned, "assignee_type": "agent"})
	path := "/api/issues/" + issue + "/comments/trigger-preview"
	root := fx.Comment(t, issue, "A conversation")
	unowned := fx.Comment(t, issue, "A discussion")
	nested := fx.Comment(t, issue, "A reply", testutil.Cols{"parent_id": root})
	fx.Task(t, reader, testutil.Cols{"issue_id": issue, "runtime_id": rt, "trigger_comment_id": root, "status": "completed"})
	fx.Task(t, assigned, testutil.Cols{"issue_id": issue, "runtime_id": rt, "trigger_comment_id": root, "status": "completed", "trigger_evidence_kind": "issue_wakeup"})
	other := fx.Comment(t, fx.Issue(t, "Elsewhere"), "Outside this issue")
	mention := func(id string) string { return "[@Reader](mention://agent/" + id + ")" }
	explicit := fx.Comment(t, issue, mention(reader)+" "+mention(assigned))
	archived := fx.Agent(t, "Archived", rt, testutil.Cols{"archived_at": testutil.Raw("now()")})
	gone := fx.Comment(t, issue, mention(archived))
	silent := fx.Agent(t, "Silent", rt, testutil.Cols{"runtime_config": testutil.Raw(`'{"triggers":{"on_mention":false}}'::jsonb`)})
	preview := func(name string, fields map[string]any) {
		t.Run(name, func(t *testing.T) { compareTriggerPreview(t, original, direct, workspace, path, fields) })
	}
	for _, tc := range []struct{ name, content, parent string }{
		{"empty", "", ""}, {"assignment", "Start", ""}, {"broadcast", "[@all](mention://all/all)", ""},
		{"mixed", "[@all](mention://all/all) " + mention(reader), ""}, {"missing", mention(uuid.NewString()), ""},
		{"archived", mention(archived), ""}, {"detached", mention(detached), ""}, {"explicit", mention(silent), ""},
		{"unowned", "Continue", unowned}, {"previous", "Continue", nested}, {"mentioned-owner", "Continue", explicit},
		{"inactive-owner", "Continue", gone}, {"foreign-parent", "Continue", other}, {"note", "/note " + mention(reader), ""},
	} {
		fields := map[string]any{"content": tc.content}
		if tc.parent != "" {
			fields["parent_id"] = tc.parent
		}
		preview(tc.name, fields)
	}
	preview("edit-parent", map[string]any{"content": "Edited", "editing_comment_id": nested})
	preview("edit-mismatch", map[string]any{"content": "Edited", "editing_comment_id": nested, "parent_id": unowned})
	preview("edit-foreign", map[string]any{"content": "Edited", "editing_comment_id": other})
	for _, tc := range []struct{ name, metadata string }{
		{"waitable", "{}"},
		{"unusable", `{"offline_reason":{"code":"not_executable"}}`},
		{"missing-profile", `{"offline_reason":{"code":"dsh_profile"}}`},
		{"installing", `{"offline_reason":{"code":"dsh_profile","installing":true}}`},
	} {
		fx.Exec(t, "UPDATE agent_runtime SET status='offline',metadata=$2,updated_at=now() WHERE id=$1", rt, tc.metadata)
		preview(tc.name, map[string]any{"content": mention(reader)})
	}
	owner := fx.User(t, "Runtime owner", uuid.NewString()+"@example.test")
	fx.Exec(t, "UPDATE agent_runtime SET status='online',owner_id=$2 WHERE id=$1", rt, owner)
	preview("private-runtime", map[string]any{"content": mention(reader)})
	fx.Exec(t, "UPDATE agent_runtime SET shared_with=ARRAY[$2::uuid] WHERE id=$1", rt, testUserID)
	preview("shared-runtime", map[string]any{"content": mention(reader)})
	if fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1", issue) != 2 {
		t.Fatal("preview scheduled a task")
	}
	for _, entry := range []struct {
		name   string
		router http.Handler
	}{{"Go", original}, {"Java", direct}} {
		t.Run(entry.name, func(t *testing.T) {
			target := fx.Issue(t, "Broadcast", testutil.Cols{"assignee_type": "agent", "assignee_id": assigned})
			fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id=$1", target)
			fx.Cleanup(t, "DELETE FROM comment WHERE issue_id=$1", target)
			fx.Cleanup(t, "DELETE FROM inbox_item WHERE issue_id=$1", target)
			fx.Cleanup(t, "DELETE FROM activity_log WHERE issue_id=$1", target)
			fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE issue_id=$1", target)
			discussion := fx.Comment(t, target, "Discuss without a run")
			send := func(content, parent string) {
				t.Helper()
				fields := map[string]string{"content": content}
				if parent != "" {
					fields["parent_id"] = parent
				}
				payload, err := json.Marshal(fields)
				if err != nil {
					t.Fatal(err)
				}
				scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", workspace)
					entry.router.ServeHTTP(w, r)
				})
				out := authenticatedRequest(scope, http.MethodPost, "/api/issues/"+target+"/comments", testToken, string(payload))
				if out.Code != 201 {
					t.Fatalf("comment returned HTTP %d", out.Code)
				}
			}
			send("[@all](mention://all/all) Heads up", "")
			send("Continue", discussion)
			if fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1", target) != 0 {
				t.Fatal("broadcast or unowned discussion started an agent")
			}
			send("[@all](mention://all/all) Ask "+mention(reader), "")
			if fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1", target) != 1 ||
				fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2", target, reader) != 1 {
				t.Fatal("expected only the explicitly mentioned agent")
			}
		})
	}
}
