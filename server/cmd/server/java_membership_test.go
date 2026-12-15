package main

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// An accepted invitation can be replayed after a lost response, even when a
// share link settled it. The other backend must reconstruct the same member.
func compareJavaMembership(t *testing.T, original, direct http.Handler) {
	t.Helper()
	for _, pair := range []struct {
		name         string
		join, replay http.Handler
	}{
		{"GoJoin", original, direct},
		{"JavaJoin", direct, original},
	} {
		for _, share := range []bool{false, true} {
			path := "invite"
			if share {
				path = "link"
			}
			t.Run(pair.name+"/"+path, func(t *testing.T) {
				slug := "join-" + uuid.NewString()
				ws := workspaceFixture(t).Workspace(t, "Membership", slug)
				fx := testutil.New(testPool, ws, testUserID)
				fx.Member(t, ws, testUserID, "owner")
				email := uuid.NewString() + "@example.test"
				user := fx.User(t, "Joining user", email)
				token, err := generateTestJWT(user, email, "Joining user")
				if err != nil {
					t.Fatal(err)
				}
				inv := fx.Insert(t, "workspace_invitation", testutil.Cols{
					"workspace_id": ws, "inviter_id": testUserID, "invitee_email": email,
					"invitee_user_id": user, "role": "member", "expires_at": time.Now().Add(time.Hour),
				})
				code := uuid.NewString()
				link := fx.Insert(t, "workspace_share_link", testutil.Cols{
					"workspace_id": ws, "created_by": testUserID, "role": "member", "code": code, "max_uses": 2,
				})
				t.Cleanup(func() {
					if _, err := testPool.Exec(context.Background(), "DELETE FROM member WHERE workspace_id=$1 AND user_id=$2", ws, user); err != nil {
						t.Error(err)
					}
				})
				post := func(router http.Handler, url, body string, want int) map[string]any {
					t.Helper()
					out := authenticatedRequest(router, http.MethodPost, url, token, body)
					if out.Code != want {
						t.Fatalf("%s returned %d, want %d", path, out.Code, want)
					}
					var data map[string]any
					if err := json.Unmarshal(out.Body.Bytes(), &data); err != nil {
						t.Fatal(err)
					}
					return data
				}
				accept := "/api/invitations/" + inv + "/accept"
				join := "/api/share-links/join"
				body := `{"code":"` + code + `"}`
				var member map[string]any
				uses := 0
				if share {
					res := post(pair.join, join, body, http.StatusOK)
					if len(res) != 3 || res["workspace_id"] != ws || res["workspace_slug"] != slug {
						t.Fatal("missing workspace navigation fields in join response")
					}
					member, _ = res["member"].(map[string]any)
					uses++
				} else {
					member = post(pair.join, accept, "", http.StatusOK)
				}
				if member["user_id"] != user || member["email"] != email || member["role"] != "member" {
					t.Fatal("missing joined member identity")
				}
				if replay := post(pair.replay, accept, "", http.StatusOK); !reflect.DeepEqual(member, replay) {
					t.Fatal("invitation replay changed the member response")
				}
				a := post(pair.join, join, body, http.StatusConflict)
				b := post(pair.replay, join, body, http.StatusConflict)
				if !reflect.DeepEqual(a, b) || a["error"] != "you are already a member of this workspace" {
					t.Fatal("duplicate membership error differs")
				}
				if fx.Count(t, "SELECT count(*) FROM workspace_share_link WHERE id=$1 AND use_count=$2", link, uses) != 1 ||
					fx.Count(t, `SELECT count(*) FROM "user" WHERE id=$1 AND onboarded_at IS NOT NULL`, user) != 1 ||
					fx.Count(t, "SELECT count(*) FROM workspace_invitation WHERE id=$1 AND status='accepted'", inv) != 1 {
					t.Fatal("join state changed after replay")
				}
			})
		}
	}
}
