package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/featureflags"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/pkg/featureflag"
	"github.com/multica-ai/multica/server/pkg/plugincontract"
)

func compareJavaPlugins(t *testing.T, original, direct http.Handler) {
	t.Helper()
	flags, err := featureflag.NewServiceFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	enabled := featureflags.PluginsV1Enabled(t.Context(), flags)
	root := "/api/workspaces/" + testWorkspaceID + "/plugins"
	const bridge = "/api/plugin-bridge/v1"
	installation := ""
	call := func(router http.Handler, method, path, token, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("X-Request-Id", "synthetic-plugin-request")
		req.Header.Set("X-User-ID", uuid.NewString())
		req.Header.Set("X-Workspace-ID", testWorkspaceID)
		req.Header.Set("Content-Type", "application/json")
		if installation != "" {
			req.Header.Set("X-Multica-Plugin-Installation", installation)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s: status %d, want %d", method, path, rec.Code, status)
		}
		return rec
	}
	decode := func(rec *httptest.ResponseRecorder) map[string]any {
		t.Helper()
		var result map[string]any
		if json.Unmarshal(rec.Body.Bytes(), &result) != nil {
			t.Fatal("expected JSON from plugin route")
		}
		return result
	}
	check := func(method, path, token, body string, status int) {
		t.Helper()
		a := call(original, method, path, token, body, status)
		b := call(direct, method, path, token, body, status)
		for _, header := range []string{"ETag", "Allow"} {
			if a.Header().Get(header) != b.Header().Get(header) {
				t.Errorf("%s %s: mismatched %s", method, path, header)
			}
		}
		if strings.HasPrefix(path, "/v1/") && status >= 400 {
			for _, rec := range []*httptest.ResponseRecorder{a, b} {
				if rec.Header().Get("Content-Type") != "application/problem+json" || rec.Header().Get("X-Request-Id") != "synthetic-plugin-request" {
					t.Fatalf("%s %s: expected a public API problem with the supplied request ID", method, path)
				}
			}
		}
		if !reflect.DeepEqual(decode(a), decode(b)) {
			t.Errorf("%s %s: different plugin payloads", method, path)
		}
	}
	check("GET", "/v1/context", testToken, "", 401)
	check("GET", "/v1/context", "", "", 401)
	check("POST", "/v1/hooks/demo", "mpi_invalid", "{}", 404)
	check("PATCH", "/v1/storage/user/example", "mpc_invalid", "{}", 405)
	check("GET", "/v1/context", "mpi_invalid", "", 403)
	if !enabled {
		check("GET", root, testToken, "", 403)
		check("GET", bridge+"/context", testToken, "", 403)
		check("POST", root+"/preview", testToken, "{", 403)
		return
	}
	check("GET", bridge+"/context", testToken, "", 400)
	check("POST", root+"/preview", testToken, "{", 400)
	check("GET", root+"/packages", testToken, "", 200)
	check("GET", root, testToken, "", 200)
	check("GET", root+"/missing/invocations", testToken, "", 404)

	fx := workspaceFixture(t)
	issue := fx.Issue(t, "Plugin issue")
	runtime := fx.Runtime(t, uuid.NewString())
	agent := fx.Agent(t, uuid.NewString(), runtime)
	task := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "issue_id": issue, "status": "running",
		"originator_user_id": testUserID, "accountable_user_id": testUserID, "originator_source": "direct_human"})
	fx.Insert(t, "task_message", testutil.Cols{"task_id": task, "seq": 1, "type": "text", "content": "Hello"})
	fx.Insert(t, "task_message", testutil.Cols{"task_id": task, "seq": 2, "type": "thinking", "content": "Example"})
	machine := mintAgentTaskToken(t, agent, task, testUserID)
	check("POST", root+"/preview", machine, "{}", 403)
	check("GET", root, machine, "", 200)

	const scopes = `["issues:read","comments:read","storage:user","storage:workspace","tasks:read"]`
	key := "com.example.plugin" + strings.ReplaceAll(uuid.NewString(), "-", "")
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	file, err := writer.CreateFormFile("bundle", "plugin.zip")
	if err != nil {
		t.Fatal(err)
	}
	archive := zip.NewWriter(file)
	for name, data := range map[string]string{
		plugincontract.ManifestFilename: `{"manifest_version":1,"key":"` + key + `","name":"Panel","version":"1.0.0",
         "author":{"name":"Example"},"scopes":` + scopes + `,"contributes":{"surfaces":[
          {"key":"hello","name":"Hello","type":"issue_panel","entry":"main.js"}]}}`,
		"main.js": "console.log('hello');",
	} {
		entry, err := archive.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", root+"/packages", &form)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := httptest.NewRecorder()
	direct.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("Java package upload status %d, want 201", rec.Code)
	}
	pkg := decode(rec)
	packageID := pkg["id"].(string)
	t.Cleanup(func() {
		for _, query := range []string{
			"DELETE FROM plugin_storage WHERE installation_id IN (SELECT id FROM plugin_installation WHERE workspace_id=$1 AND plugin_key=$2)",
			"DELETE FROM plugin_installation WHERE workspace_id=$1 AND plugin_key=$2",
			"DELETE FROM plugin_package_file WHERE version_id IN (SELECT id FROM plugin_package_version WHERE workspace_id=$1 AND package_id=$2)",
			"DELETE FROM plugin_package_version WHERE workspace_id=$1 AND package_id=$2",
			"DELETE FROM plugin_package WHERE workspace_id=$1 AND id=$2",
		} {
			arg := packageID
			if strings.Contains(query, "plugin_key=") {
				arg = key
			}
			if _, err := testPool.Exec(context.Background(), query, testWorkspaceID, arg); err != nil {
				t.Error(err)
			}
		}
	})
	version := pkg["versions"].([]any)[0].(map[string]any)["id"].(string)
	check("POST", root+"/preview", testToken, `{"version_id":"`+version+`"}`, 200)
	installed := decode(call(original, "POST", root, testToken, `{"version_id":"`+version+`","granted_scopes":`+scopes+`}`, 201))
	installation = installed["id"].(string)
	path := root + "/" + installation
	check("GET", root, testToken, "", 200)
	check("GET", root+"/packages", testToken, "", 200)
	check("GET", path+"/invocations", testToken, "", 200)
	check("GET", path+"/mcp/missing/tools", testToken, "", 404)
	check("POST", bridge+"/hooks/demo", testToken, `{"trigger":"event"}`, 400)
	check("GET", bridge+"/context?issue_id="+issue, testToken, "", 200)
	check("GET", bridge+"/issues/"+issue, testToken, "", 200)
	check("GET", bridge+"/issues/"+issue+"/comments", testToken, "", 200)
	check("PATCH", bridge+"/issues/"+issue, testToken, `{"title":"refused"}`, 403)
	check("GET", bridge+"/tasks/"+task+"/messages?include=thinking=false", testToken, "", 200)
	token := decode(call(direct, "POST", path+"/token", testToken, "", 200))["token"].(string)
	check("GET", "/v1/context", token, "", 200)
	check("GET", "/v1/storage/user", token, "", 403)
	check("GET", "/v1/issues/"+issue, token, "", 200)
	call(original, "PUT", "/v1/storage/workspace/item", token, `{"value":"saved"}`, 204)
	check("GET", bridge+"/storage/workspace", testToken, "", 200)
	check("GET", "/v1/storage/workspace/item", token, "", 200)
	call(direct, "DELETE", bridge+"/storage/workspace/item", testToken, "", 204)
	check("GET", "/v1/storage/workspace/item", token, "", 404)
	call(original, "DELETE", path+"/token", testToken, "", 204)
	check("GET", "/v1/context", token, "", 403)
	call(direct, "DELETE", path, testToken, "", 204)
	call(original, "DELETE", root+"/packages/"+packageID, testToken, "", 204)
}
