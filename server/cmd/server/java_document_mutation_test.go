package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// Alternate writers on one fixture. Verify the stored document, its history and
// the tree through both APIs after each write without replaying any mutation.
func compareJavaDocumentMutations(t *testing.T, original, direct http.Handler) {
	t.Helper()
	call := func(router http.Handler, method, path, body string, status int) map[string]any {
		t.Helper()
		rec := authenticatedRequest(router, method, path, testToken, body)
		if rec.Code != status {
			t.Fatalf("%s %s returned %d, want %d", method, path, rec.Code, status)
		}
		if status == http.StatusNoContent {
			if rec.Body.Len() != 0 {
				t.Fatalf("unexpected body on %s %s", method, path)
			}
			return nil
		}
		var result map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || result == nil {
			t.Fatalf("invalid JSON on %s %s", method, path)
		}
		return result
	}
	compare := func(method, path, body string, status int) map[string]any {
		t.Helper()
		want := call(original, method, path, body, status)
		got := call(direct, method, path, body, status)
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("document mismatch on %s %s", method, path)
		}
		return got
	}
	create := func(router http.Handler, path, body string) string {
		t.Helper()
		item := call(router, "POST", path, body, 201)
		id, ok := item["id"].(string)
		if !ok || uuid.Validate(id) != nil {
			t.Fatal("invalid document or folder id")
		}
		t.Cleanup(func() {
			var err error
			if path == "/api/docs" {
				err = db.New(testPool).DeleteDoc(context.Background(), db.DeleteDocParams{
					ID: parseUUID(id), WorkspaceID: parseUUID(testWorkspaceID),
				})
			} else {
				_, err = testPool.Exec(context.Background(), "DELETE FROM doc_folder WHERE workspace_id=$1 AND id=$2", testWorkspaceID, id)
			}
			if err != nil {
				t.Error(err)
			}
		})
		if item["visibility"] != "private" || item["owner_id"] != testUserID || item["created_by_type"] != "member" {
			t.Fatal("unexpected document ownership")
		}
		return id
	}
	const folders = "/api/doc-folders"
	const docs = "/api/docs"
	compare("POST", folders, `{"title":" "}`, 400)
	compare("POST", docs, `{"visibility":"unknown"}`, 400)
	root := create(direct, folders, `{"title":" Guides ","visibility":"private"}`)
	child := create(original, folders, fmt.Sprintf(`{"title":"Child","parent_id":%q}`, root))
	call(direct, "PATCH", folders+"/"+child, `{"title":" New\u0000 name "}`, 200)
	compare("GET", docs+"?scope=private", "", 200)
	compare("DELETE", folders+"/"+root, "", 409)
	compare("POST", docs+"/reorder", fmt.Sprintf(`{"kind":"folder","parent_id":%q,"ordered_ids":[%q]}`, child, root), 400)
	id := create(direct, docs, fmt.Sprintf(`{"folder_id":%q,"title":" First ","content":"One One"}`, root))
	path := docs + "/" + id
	compare("POST", path+"/collab-ticket", `{"state":true}`, 200)
	compare("PATCH", path, `{"base_revision":2,"content":"stale"}`, 409)
	compare("POST", path+"/edits", `{"edits":[{"old_text":"One","new_text":"Two"}]}`, 409)
	for _, step := range []struct {
		writer http.Handler
		method string
		suffix string
		body   string
		count  int
		text   string
	}{
		{direct, "POST", "/edits", `{"edits":[{"old_text":"One","new_text":"Two","replace_all":true}]}`, 2, "Two Two"},
		{original, "PATCH", "", `{"base_revision":2,"content":"Third"}`, 2, "Third"},
		{direct, "PATCH", "", `{"base_revision":3,"content":"Fourth"}`, 2, "Fourth"},
		{original, "PATCH", "", `{"base_revision":4,"message":"Keep","content":"Saved"}`, 3, "Saved"},
		{direct, "PATCH", "", `{"base_revision":5,"action":"restore","action_ref":1,"title":"Ignore"}`, 4, "One One"},
	} {
		item := call(step.writer, step.method, path+step.suffix, step.body, 200)
		if step.suffix == "/edits" {
			if item["merged"] != false {
				t.Fatal("unexpected merge on local edit")
			}
			delete(item, "merged")
		}
		stored := compare("GET", path, "", 200)
		if !reflect.DeepEqual(item, stored) || stored["content"] != step.text || stored["version_count"] != float64(step.count) {
			t.Fatalf("unexpected content or version after %s %s", step.method, step.suffix)
		}
		compare("GET", path+"/versions", "", 200)
		compare("GET", fmt.Sprintf("%s/versions/%d", path, step.count), "", 200)
	}
	call(direct, "POST", docs+"/reorder", fmt.Sprintf(`{"kind":"doc","parent_id":%q,"ordered_ids":[%q]}`, child, id), 204)
	if compare("GET", path, "", 200)["folder_id"] != child {
		t.Fatal("reordered document has the wrong parent")
	}
	call(original, "POST", docs+"/reorder", fmt.Sprintf(`{"kind":"doc","parent_id":%q,"ordered_ids":[%q]}`, root, id), 204)
	call(direct, "DELETE", folders+"/"+child, "", 204)
	compare("GET", docs+"?scope=private", "", 200)
	thread := uuid.NewString()
	if _, err := testPool.Exec(t.Context(), `INSERT INTO doc_comment (id,workspace_id,doc_id,author_type,author_id,content,anchor_quote)
		VALUES ($1,$2,$3,'member',$4,'Review','One')`, thread, testWorkspaceID, id, testUserID); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"resolve", "reopen"} {
		comment := call(direct, "POST", path+"/comments/"+thread+"/"+action, "", 200)
		if (comment["resolved_by_id"] == testUserID) != (action == "resolve") {
			t.Fatalf("wrong resolution after %s", action)
		}
		compare("GET", path+"/comments", "", 200)
	}
}
