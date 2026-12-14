package main

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// Exercise both directions against the same rows. Replaying a content-equivalent
// update through the other server detects differences in the version hash.
func compareJavaSkills(t *testing.T, original, direct http.Handler) {
	fx := workspaceFixture(t)
	label := fx.Insert(t, "issue_label", testutil.Cols{
		"workspace_id": testWorkspaceID, "name": uuid.NewString(), "resource_type": "skill", "color": "#112233",
	})
	for _, tc := range []struct {
		name          string
		first, second http.Handler
	}{
		{"java-first", direct, original},
		{"go-first", original, direct},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write := func(handler http.Handler, method, path, body string, code int) map[string]any {
				t.Helper()
				rec := authenticatedRequest(handler, method, path, testToken, body)
				if rec.Code != code {
					t.Fatalf("%s %s status = %d, want %d", method, path, rec.Code, code)
				}
				if code == 204 {
					return nil
				}
				var result map[string]any
				if json.Unmarshal(rec.Body.Bytes(), &result) != nil {
					t.Fatalf("%s %s returned invalid JSON", method, path)
				}
				return result
			}
			check := func(path string, code int) any {
				t.Helper()
				a := authenticatedRead(original, path, testToken)
				b := authenticatedRead(direct, path, testToken)
				var want, got any
				if a.Code != code || b.Code != code || json.Unmarshal(a.Body.Bytes(), &want) != nil ||
					json.Unmarshal(b.Body.Bytes(), &got) != nil || !reflect.DeepEqual(want, got) {
					t.Fatalf("skill read mismatch for %s (Go %d, Java %d)", path, a.Code, b.Code)
				}
				return got
			}
			body := `{"name":"Fixture-` + uuid.NewString() + `","description":"<web>&","content":"a\u2028b\u000e🚀","files":[{"path":"b","content":"two"},{"path":"a","content":"one"}]}`
			created := write(tc.first, "POST", "/api/skills", body, 201)
			id := created["id"].(string)
			t.Cleanup(func() {
				for _, query := range []string{
					"DELETE FROM skill_to_label WHERE skill_id=$1",
					"DELETE FROM skill_version WHERE skill_id=$1",
					"DELETE FROM skill WHERE id=$1",
				} {
					if _, err := testPool.Exec(context.Background(), query, id); err != nil {
						t.Error(err)
					}
				}
			})
			path := "/api/skills/" + id
			for _, suffix := range []string{"", "/", "?include=content", "?include=metadata", "/files", "/files?include=metadata", "/versions/1"} {
				check(path+suffix, 200)
			}
			check(path+"?include=invalid", 400)
			check(path+"/versions/0", 400)
			check(path+"/versions/9999", 404)
			write(tc.second, "PUT", path, `{"config":{"changed":true},"base_revision":1}`, 200)
			if rows := check(path+"/versions", 200).([]any); len(rows) != 1 {
				t.Fatalf("config-only change produced %d versions", len(rows))
			}
			a := write(tc.first, "PUT", path, `{"base_revision":1}`, 409)
			b := write(tc.second, "PUT", path, `{"base_revision":1}`, 409)
			if !reflect.DeepEqual(a, b) || a["code"] != "revision_conflict" {
				t.Fatal("incompatible skill revision conflicts")
			}
			write(tc.first, "POST", path+"/labels", `{"label_id":"`+label+`"}`, 200)
			check("/api/skills", 200)
			check(path+"/labels", 200)
			write(tc.second, "DELETE", path+"/labels/"+label, "", 200)
			file := write(tc.second, "PUT", path+"/files", `{"path":"notes/example","content":"example","base_revision":2}`, 200)
			check(path+"/versions/2", 200)
			write(tc.first, "DELETE", path+"/files/"+file["id"].(string)+"?base_revision=3", "", 204)
			write(tc.second, "POST", path+"/versions/2/restore", "", 200)
			check(path+"/versions/4", 200)
			if detail := check(path, 200).(map[string]any); detail["revision"] != float64(5) {
				t.Fatalf("restored revision = %v", detail["revision"])
			}
			// Race one Go and one Java writer on the same base revision.
			status := make(chan int, 2)
			for i, server := range []http.Handler{tc.first, tc.second} {
				go func() {
					value := []string{"left", "right"}[i]
					status <- authenticatedRequest(server, "PUT", path, testToken,
						`{"content":"`+value+`","base_revision":5}`).Code
				}()
			}
			codes := []int{<-status, <-status}
			slices.Sort(codes)
			if !slices.Equal(codes, []int{200, 409}) {
				t.Fatalf("concurrent skill edits = %v", codes)
			}
			if rows := check(path+"/versions", 200).([]any); len(rows) != 5 {
				t.Fatalf("concurrent edits produced %d versions", len(rows))
			}
			write(tc.second, "DELETE", path, "", 204)
			check(path, 404)
		})
	}
}
