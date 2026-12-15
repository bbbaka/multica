package main

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"
)

func compareJavaQuickActions(t *testing.T, original, direct http.Handler) {
	t.Helper()
	fx := workspaceFixture(t)
	issue := fx.Issue(t, "Action preview")
	agent := fx.Agent(t, "Reviewer", "")
	const path = "/api/quick-actions"
	call := func(router http.Handler, method, url string, body string, status int) map[string]any {
		t.Helper()
		rec := authenticatedRequest(router, method, url, testToken, body)
		if rec.Code != status {
			t.Fatalf("quick action %s %s status %d, expected %d", method, url, rec.Code, status)
		}
		var data map[string]any
		if status != 204 && json.Unmarshal(rec.Body.Bytes(), &data) != nil {
			t.Fatalf("expected quick action JSON on %s", method)
		}
		return data
	}
	compare := func(method, url, body string, status int) {
		t.Helper()
		if !reflect.DeepEqual(call(original, method, url, body, status), call(direct, method, url, body, status)) {
			t.Fatalf("response mismatch for %s %s", method, url)
		}
	}
	for _, body := range []string{
		`{"visibility":"private","name":"Check","prompt":"{{title}}"}`,
		`{"visibility":"private","name":"Check","prompt":"mention://squad/test"}`,
		`{"visibility":"invalid"}`,
	} {
		compare("POST", path, body, 400)
	}
	for _, tc := range []struct {
		name         string
		create, edit http.Handler
	}{
		{"JavaCreate", direct, original},
		{"GoCreate", original, direct},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created := call(tc.create, "POST", path, `{"name":"Review","description":" Go ","visibility":"private","prompt":" Review this "}`, 201)
			id, ok := created["id"].(string)
			if !ok || uuid.Validate(id) != nil {
				t.Fatal("expected a quick action id")
			}
			t.Cleanup(func() {
				if _, err := testPool.Exec(context.Background(), "DELETE FROM quick_action WHERE workspace_id=$1 AND id=$2", testWorkspaceID, id); err != nil {
					t.Error(err)
				}
			})
			detail := path + "/" + id
			render := "/api/issues/" + issue + "/quick-actions/" + id + "/render"
			compare("GET", path, "", 200)
			compare("POST", render, "", 200)
			update := `{"assignee_type":"agent","assignee_id":"` + agent + `","prompt":"Check the issue"}`
			if call(tc.edit, "PATCH", detail, update, 200)["target_name"] != "Reviewer" {
				t.Fatal("agent binding missing")
			}
			compare("GET", path, "", 200)
			compare("POST", render, "", 200)
			call(tc.create, "PATCH", detail, `{"assignee_type":"","assignee_id":"","status":"archived"}`, 200)
			compare("GET", path+"?include_archived=true", "", 200)
			call(tc.edit, "DELETE", detail, "", 204)
			compare("POST", render, "", 404)
		})
	}
}
