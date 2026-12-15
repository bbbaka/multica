package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// Both backends use PostgreSQL snapshots. They can see different in-progress
// transactions even in the same workspace, so exchange their cursors and
// compare the rows, page boundaries and deletion lists independently.
func compareJavaSearchIndex(t *testing.T, original, direct http.Handler) {
	t.Helper()
	workspace := workspaceFixture(t).Workspace(t, "Search index", "search-"+uuid.NewString(), testutil.Cols{"issue_prefix": "IDX"})
	fx := testutil.New(testPool, workspace, testUserID)
	t.Cleanup(func() {
		for _, query := range []string{
			"DELETE FROM member_search_access WHERE workspace_id=$1",
			"DELETE FROM search_index_change WHERE workspace_id=$1",
		} {
			if _, err := testPool.Exec(context.Background(), query, workspace); err != nil {
				t.Error(err)
			}
		}
	})
	fx.Member(t, workspace, testUserID, "owner")
	email := uuid.NewString() + "@example.test"
	guest := fx.User(t, "Search guest", email)
	fx.Member(t, workspace, guest, "guest")
	token, err := generateTestJWT(guest, email, "Search guest")
	if err != nil {
		t.Fatal(err)
	}
	secret := fx.Project(t, "Private project", testutil.Cols{"visibility": "private"})
	open := fx.Project(t, "Shared project")
	fx.InsertNoID(t, "project_member", testutil.Cols{"workspace_id": workspace, "project_id": open, "user_id": guest},
		"workspace_id=$1 AND project_id=$2 AND user_id=$3", workspace, open, guest)
	hidden := fx.Issue(t, "Private work", testutil.Cols{"project_id": secret})
	fx.Comment(t, hidden, "Private note")
	shared := fx.Issue(t, "Public work", testutil.Cols{"project_id": open, "description": "café"})
	note := fx.Comment(t, shared, "Draft note")
	unassigned := fx.Issue(t, "Unassigned work")

	request := func(backend string, router http.Handler, actor, path, body string, code int) map[string]any {
		t.Helper()
		method := "GET"
		if path == "changes" {
			method = "POST"
		}
		scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("X-Workspace-ID", workspace)
			router.ServeHTTP(w, r)
		})
		out := authenticatedRequest(scope, method, "/api/search-index/"+path, actor, body)
		if out.Code != code {
			t.Fatalf("%s %s search-index/%s got %d, want %d", backend, method, path, out.Code, code)
		}
		var result map[string]any
		if err := json.Unmarshal(out.Body.Bytes(), &result); err != nil {
			t.Fatalf("%s %s search-index/%s: %v", backend, method, path, err)
		}
		return result
	}
	type cursors struct{ goCursor, javaCursor string }
	compare := func(actor, path, body string, code int) (map[string]any, cursors) {
		t.Helper()
		want := request("Go", original, actor, path, body, code)
		got := request("Java", direct, actor, path, body, code)
		var next cursors
		if code == 200 && (path == "manifest" || path == "changes") {
			next.goCursor, _ = want["cursor"].(string)
			next.javaCursor, _ = got["cursor"].(string)
			for _, cursor := range []string{next.goCursor, next.javaCursor} {
				var value struct {
					Version int    `json:"v"`
					Since   string `json:"s"`
					Access  int    `json:"a"`
				}
				raw, err := base64.RawURLEncoding.DecodeString(cursor)
				if err != nil || json.Unmarshal(raw, &value) != nil || value.Version != 1 || value.Access != 1 || value.Since == "" {
					t.Fatal("invalid search index cursor")
				}
			}
			delete(want, "cursor")
			delete(got, "cursor")
		}
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("search index parity mismatch for %s", path)
		}
		return got, next
	}
	changes := func(actor, cursor string, code int) (map[string]any, cursors) {
		t.Helper()
		return compare(actor, "changes", `{"limit":1,"cursor":"`+cursor+`"}`, code)
	}
	compare(testToken, "changes", `{"cursor":"bogus"}`, 400)
	compare(testToken, "snapshot?after_number=-1", "", 400)
	compare(testToken, "snapshot?limit=0", "", 400)
	compare(token, "snapshot?limit=1", "", 200)
	compare(token, "snapshot?after_number=1", "", 200)
	compare(testToken, "snapshot", "", 200)
	total, start := compare(testToken, "manifest", "", 200)
	guestTotal, guestStart := compare(token, "manifest", "", 200)
	if total["issue_count"] != float64(2) || guestTotal["issue_count"] != float64(1) || guestTotal["comment_count"] != float64(1) {
		t.Fatal("manifest included inaccessible content")
	}
	changes(testToken, start.goCursor, 200)
	changes(testToken, start.javaCursor, 200)
	fx.Exec(t, "UPDATE issue SET title='Edited' WHERE id=$1", shared)
	fx.Exec(t, "UPDATE comment SET content='', deleted_at=now() WHERE id=$1", note)
	fx.Exec(t, "UPDATE issue SET title='Updated private work' WHERE id=$1", hidden)
	fx.Exec(t, "UPDATE project SET title='Updated project' WHERE id=$1", open)
	fx.Exec(t, "UPDATE issue SET title='Updated unassigned' WHERE id=$1", unassigned)
	for _, run := range []struct {
		actor  string
		cursor string
	}{{testToken, start.goCursor}, {token, guestStart.javaCursor}} {
		cursor := run.cursor
		for n := 0; ; n++ {
			if n > 10 {
				t.Fatal("change feed did not advance")
			}
			page, next := changes(run.actor, cursor, 200)
			if page["has_more"] == false {
				break
			}
			cursor = next.javaCursor
			if n%2 != 0 {
				cursor = next.goCursor
			}
		}
	}

	// An older writer commits after the first catch-up. Its smaller xid must
	// still be delivered when switching from Java back to the Go endpoint.
	_, base := compare(testToken, "manifest", "", 200)
	slow, err := testPool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Rollback(context.Background())
	var late string
	err = slow.QueryRow(t.Context(), `INSERT INTO comment (workspace_id,issue_id,author_type,author_id,content)
		VALUES ($1,$2,'member',$3,'Late note') RETURNING id`, workspace, shared, testUserID).Scan(&late)
	if err != nil {
		t.Fatal(err)
	}
	fx.Cleanup(t, "DELETE FROM comment WHERE id=$1", late)
	first, pending := changes(testToken, base.goCursor, 200)
	if len(first["comments"].([]any)) != 0 {
		t.Fatal("uncommitted comment was visible")
	}
	if err := slow.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	last, _ := changes(testToken, pending.javaCursor, 200)
	if notes := last["comments"].([]any); len(notes) != 1 || notes[0].(map[string]any)["id"] != late {
		t.Fatal("late commit not delivered")
	}
	fx.Exec(t, `INSERT INTO member_search_access (workspace_id,user_id,changed_xid,changed_at)
		VALUES ($1,$2,pg_current_xact_id(),now()) ON CONFLICT (workspace_id,user_id)
		DO UPDATE SET changed_xid=EXCLUDED.changed_xid`, workspace, guest)
	changes(token, guestStart.goCursor, 410)
	changes(token, guestStart.javaCursor, 410)
}
