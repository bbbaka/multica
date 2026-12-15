package main

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// Each writer alternates with the other backend against a private workspace.
// Read both sides after every transition so generated IDs and timestamps stay comparable.
func compareJavaProjectMutations(t *testing.T, original, direct http.Handler) {
	t.Helper()
	for _, pair := range []struct {
		name         string
		create, edit http.Handler
	}{
		{"JavaCreate", direct, original},
		{"GoCreate", original, direct},
	} {
		t.Run(pair.name, func(t *testing.T) {
			workspace := workspaceFixture(t).Workspace(t, "Project mutations", "project-"+uuid.NewString())
			fx := testutil.New(testPool, workspace, testUserID)
			// Project, member and resource writes maintain search and inbox state.
			// Delete only rows from this subtest's workspace, including after a failed request.
			t.Cleanup(func() {
				if _, err := testPool.Exec(context.Background(), "DELETE FROM search_index_change WHERE workspace_id=$1", workspace); err != nil {
					t.Error(err)
				}
			})
			email := uuid.NewString() + "@example.test"
			member := fx.User(t, "Lead", email)
			fx.Member(t, workspace, testUserID, "owner")
			fx.Member(t, workspace, member, "member")
			token, err := generateTestJWT(member, email, "Lead")
			if err != nil {
				t.Fatal(err)
			}
			agent := fx.Agent(t, "Project worker", fx.Runtime(t, "Project runtime"))
			t.Cleanup(func() {
				for _, query := range []string{
					"DELETE FROM inbox_item WHERE workspace_id=$1",
					"DELETE FROM project_resource WHERE workspace_id=$1",
					"DELETE FROM project_member WHERE workspace_id=$1",
					"DELETE FROM project WHERE workspace_id=$1",
				} {
					if _, err := testPool.Exec(context.Background(), query, workspace); err != nil {
						t.Error(err)
					}
				}
			})

			request := func(router http.Handler, actor, method, path, body string, code int) map[string]any {
				t.Helper()
				scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", workspace)
					router.ServeHTTP(w, r)
				})
				out := authenticatedRequest(scope, method, path, actor, body)
				if out.Code != code {
					t.Fatalf("%s %s got %d, want %d", method, path, out.Code, code)
				}
				if code == http.StatusNoContent {
					if out.Body.Len() != 0 {
						t.Fatal("project member removal returned a body")
					}
					return nil
				}
				var result map[string]any
				if err := json.Unmarshal(out.Body.Bytes(), &result); err != nil {
					t.Fatalf("%s %s: %v", method, path, err)
				}
				return result
			}
			compare := func(actor, method, path, body string, code int) map[string]any {
				t.Helper()
				want := request(original, actor, method, path, body, code)
				got := request(direct, actor, method, path, body, code)
				if !reflect.DeepEqual(want, got) {
					t.Fatalf("project mutation parity mismatch for %s %s", method, path)
				}
				return got
			}
			const base = "/api/projects"
			compare(testToken, "POST", base, `{"title":"Invalid","status":"active"}`, 400)
			compare(testToken, "POST", base, `{"title":"Invalid","visibility":"private","member_ids":["`+uuid.NewString()+`"]}`, 400)
			if n := fx.Count(t, "SELECT count(*) FROM project WHERE workspace_id=$1", workspace); n != 0 {
				t.Fatal("an invalid create left a partial project")
			}
			created := request(pair.create, testToken, "POST", base, `{
				"title":"Roadmap 🚀","visibility":"private","description":"draft",
				"start_date":"2026-10-10T00:00:00Z","priority":"high",
				"resources":[{"resource_type":"github_repo","label":" Source ",
					"resource_ref":{"url":"https://example.test/repo.git","ref":" main "}}]
			}`, 201)
			id, ok := created["id"].(string)
			if !ok || uuid.Validate(id) != nil || created["creator_id"] != testUserID || created["workspace_id"] != workspace {
				t.Fatal("project creation lost its authenticated scope")
			}
			path := base + "/" + id
			read := func() map[string]any {
				t.Helper()
				return compare(testToken, "GET", path, "", 200)
			}
			check := func(row map[string]any) {
				t.Helper()
				if !reflect.DeepEqual(row, read()) {
					t.Fatal("project mutation response did not match the other backend's readback")
				}
			}
			if echo := created["resources"]; !reflect.DeepEqual(echo, compare(testToken, "GET", path+"/resources", "", 200)["resources"]) {
				t.Fatal("resource creation echo did not match the stored resources")
			}
			delete(created, "resources")
			check(created)
			compare(token, "GET", path, "", 404)
			compare(token, "PUT", path, `{"title":"Hidden"}`, 404)
			compare(testToken, "POST", path+"/members", `{"user_ids":["`+member+`","`+uuid.NewString()+`"]}`, 400)
			compare(token, "GET", path, "", 404)
			list := request(pair.edit, testToken, "POST", path+"/members", `{"user_ids":["`+member+`","`+member+`"]}`, 200)
			if list["total"] != float64(2) || !reflect.DeepEqual(list, compare(testToken, "GET", path+"/members", "", 200)) {
				t.Fatal("membership add did not match the shared member list")
			}
			compare(token, "GET", path, "", 200)
			compare(token, "DELETE", path+"/members/"+member, "", 403)
			check(request(pair.edit, testToken, "PUT", path, `{"lead_type":"member","lead_id":"`+member+`","description":null,"status":"in_progress"}`, 200))
			compare(testToken, "DELETE", path+"/members/"+member, "", 409)
			request(pair.create, testToken, "DELETE", path+"/members/"+testUserID, "", 204)
			compare(testToken, "GET", path, "", 404)
			compare(token, "POST", path+"/join", "", 403)
			joined := request(pair.edit, testToken, "POST", path+"/join", "", 200)
			if joined["lead_id"] != member || !reflect.DeepEqual(joined, request(pair.create, testToken, "POST", path+"/join", "", 200)) {
				t.Fatal("owner recovery changed the lead or was not idempotent")
			}
			if n := fx.Count(t, `SELECT count(*) FROM inbox_item WHERE workspace_id=$1 AND recipient_id=$2 AND actor_id=$3
				AND type='project_owner_joined' AND details->>'project_id'=$4`, workspace, member, testUserID, id); n != 1 {
				t.Fatalf("owner recovery sent %d notices, want 1", n)
			}
			compare(testToken, "GET", path+"/members", "", 200)
			check(request(pair.create, testToken, "PUT", path, `{"title":"Launch","start_date":"","due_date":"2026-10-11"}`, 200))
			automation := fx.Insert(t, "autopilot", testutil.Cols{
				"workspace_id": workspace, "title": "Daily", "assignee_type": "agent", "assignee_id": agent, "status": "active",
				"execution_mode": "create_issue", "created_by_type": "member", "created_by_id": testUserID, "project_id": id,
			})
			archived := request(pair.edit, testToken, "POST", path+"/archive", "", 200)
			if !reflect.DeepEqual(archived["paused_autopilot_ids"], []any{automation}) || archived["archived_by_id"] != testUserID {
				t.Fatal("archive did not report the paused automation and actor")
			}
			delete(archived, "paused_autopilot_ids")
			check(archived)
			compare(testToken, "POST", path+"/archive", "", 409)
			check(request(pair.create, testToken, "POST", path+"/restore", "", 200))
			compare(testToken, "POST", path+"/restore", "", 409)
			if n := fx.Count(t, `SELECT count(*) FROM autopilot WHERE workspace_id=$1 AND id=$2
				AND status='paused' AND pause_reason='project_archived'`, workspace, automation); n != 1 {
				t.Fatal("restoring a project resumed its automation")
			}
			check(request(pair.edit, testToken, "PUT", path, `{"visibility":"workspace"}`, 200))
		})
	}
}
