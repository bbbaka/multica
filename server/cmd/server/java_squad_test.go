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

func compareJavaSquads(t *testing.T, original, direct http.Handler) {
	t.Helper()
	for _, pair := range []struct {
		name         string
		create, edit http.Handler
	}{
		{"SquadJavaCreate", direct, original},
		{"SquadGoCreate", original, direct},
	} {
		t.Run(pair.name, func(t *testing.T) {
			workspace := workspaceFixture(t).Workspace(t, "Squads", "squads-"+uuid.NewString())
			fx := testutil.New(testPool, workspace, testUserID)
			cleanup := func(queries ...string) {
				t.Cleanup(func() {
					for _, query := range queries {
						if _, err := testPool.Exec(context.Background(), query, workspace); err != nil {
							t.Error(err)
						}
					}
				})
			}
			cleanup("DELETE FROM search_index_change WHERE workspace_id=$1")
			fx.Member(t, workspace, testUserID, "owner")
			user := func(role string) (string, string) {
				t.Helper()
				email := uuid.NewString() + "@example.test"
				id := fx.User(t, role, email)
				fx.Member(t, workspace, id, role)
				token, err := generateTestJWT(id, email, role)
				if err != nil {
					t.Fatal(err)
				}
				return id, token
			}
			member, ordinary := user("member")
			_, guest := user("guest")
			runtime := fx.Runtime(t, "Test runtime")
			leader := fx.Agent(t, "Leader", runtime)
			worker := fx.Agent(t, "Worker", "")
			cleanup("DELETE FROM squad_member USING squad WHERE squad_member.squad_id=squad.id AND squad.workspace_id=$1",
				"DELETE FROM squad WHERE workspace_id=$1")

			request := func(router http.Handler, actor, method, path, body string, code int) any {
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
						t.Fatalf("%s %s returned a body", method, path)
					}
					return nil
				}
				var result any
				if err := json.Unmarshal(out.Body.Bytes(), &result); err != nil {
					t.Fatalf("%s %s: %v", method, path, err)
				}
				return result
			}
			compare := func(actor, method, path, body string, code int) any {
				t.Helper()
				want := request(original, actor, method, path, body, code)
				got := request(direct, actor, method, path, body, code)
				if !reflect.DeepEqual(want, got) {
					t.Fatalf("squad parity mismatch for %s %s", method, path)
				}
				return got
			}
			const base = "/api/squads"
			create := `{"name":"Routing","description":"Handoff","leader_id":"` + leader + `"}`
			compare(ordinary, "POST", base, create, 403)
			compare(testToken, "POST", base, `{"name":"No leader"}`, 400)
			created := request(pair.create, testToken, "POST", base, create, 201).(map[string]any)
			id, ok := created["id"].(string)
			if !ok || uuid.Validate(id) != nil || created["creator_id"] != testUserID || created["workspace_id"] != workspace {
				t.Fatal("squad creation lost authenticated scope")
			}
			path := base + "/" + id
			roster := path + "/members"
			check := func(row any) {
				t.Helper()
				if !reflect.DeepEqual(row, compare(testToken, "GET", path, "", 200)) {
					t.Fatal("squad mutation response disagreed with readback")
				}
			}
			check(created)
			compare(testToken, "GET", base, "", 200)
			compare(guest, "GET", base, "", 200)
			compare(guest, "GET", base+"/involved", "", 200)
			compare(guest, "GET", path, "", 403)
			compare(ordinary, "GET", path, "", 200)
			compare(ordinary, "GET", path+"/briefs", "", 403)
			compare(ordinary, "PUT", path, `{}`, 403)
			compare(ordinary, "DELETE", path, "", 403)
			compare(testToken, "GET", base+"/involved", "", 200)
			compare(testToken, "GET", path+"/briefs", "", 200)
			compare(testToken, "PUT", path, `{"handoff_mode":"other"}`, 400)
			human := `{"member_type":"member","member_id":"` + member + `"}`
			agent := `{"member_type":"agent","member_id":"` + worker + `","role":"  review  "}`
			request(pair.create, testToken, "POST", roster, human, 201)
			request(pair.edit, testToken, "POST", roster, agent, 201)
			compare(testToken, "POST", roster, human, 409)
			role := `{"member_type":"member","member_id":"` + member + `","role":"triage"}`
			changed := request(pair.create, testToken, "PATCH", roster+"/role", role, 200)
			if !reflect.DeepEqual(changed, compare(testToken, "GET", roster, "", 200).([]any)[1]) {
				t.Fatal("squad role update did not persist")
			}
			compare(testToken, "GET", path+"/briefs", "", 200)
			issue := fx.Issue(t, "Waiting", testutil.Cols{"assignee_type": "squad", "assignee_id": id})
			fx.Task(t, leader, testutil.Cols{"runtime_id": runtime, "issue_id": issue, "status": "waiting_local_directory", "dispatched_at": testutil.Raw("now()")})
			compare(ordinary, "GET", roster+"/status", "", 200)
			check(request(pair.edit, testToken, "PUT", path, `{"instructions":"  Review data  ","handoff_mode":"direct","name":"Routing 2"}`, 200))
			compare(testToken, "GET", path+"/briefs", "", 200)
			check(request(pair.create, testToken, "PUT", path, `{"leader_id":"`+worker+`"}`, 200))
			compare(testToken, "DELETE", roster, agent, 400)
			request(pair.edit, testToken, "DELETE", roster, human, 204)
			compare(testToken, "GET", roster, "", 200)
			request(pair.edit, testToken, "DELETE", path, "", 204)
			compare(testToken, "GET", path, "", 200)
			compare(testToken, "GET", base, "", 200)
			compare(testToken, "DELETE", path, "", 400)
			if n := fx.Count(t, "SELECT count(*) FROM issue WHERE workspace_id=$1 AND id=$2 AND assignee_type='agent' AND assignee_id=$3",
				workspace, issue, worker); n != 1 {
				t.Fatal("archive did not transfer the assigned issue to the new leader")
			}
		})
	}
}
