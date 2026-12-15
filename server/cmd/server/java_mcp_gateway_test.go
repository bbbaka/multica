package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// Compare the public service against native Java, including the generated tool
// schemas. Do not print headers, credentials or returned workspace data.
func compareJavaMcpGateway(t *testing.T, original, direct http.Handler) {
	t.Helper()
	fx := workspaceFixture(t)
	issueToken := func(scopes []string) string {
		raw := "mul_" + uuid.NewString()
		hash := sha256.Sum256([]byte(raw))
		id := fx.Insert(t, "personal_access_token", testutil.Cols{
			"user_id": testUserID, "workspace_id": testWorkspaceID, "name": "Gateway fixture",
			"token_prefix": raw[:12], "token_hash": hex.EncodeToString(hash[:]), "scopes": scopes,
		})
		fx.Cleanup(t, "DELETE FROM mcp_call_log WHERE token_id=$1 AND user_id=$2", id, testUserID)
		return raw
	}
	full := issueToken([]string{"full"})
	read := issueToken([]string{"mcp:read"})
	check := func(label, method, path, token, body string, code int) {
		t.Helper()
		a := authenticatedRequest(original, method, path, token, body)
		b := authenticatedRequest(direct, method, path, token, body)
		if a.Code != code || b.Code != code {
			t.Fatalf("MCP %s %s %s: Go %d Java %d, expected %d", label, method, path, a.Code, b.Code, code)
		}
		for _, key := range []string{"Access-Control-Allow-Origin", "Access-Control-Allow-Methods", "Access-Control-Allow-Headers", "Access-Control-Expose-Headers", "Allow"} {
			if a.Header().Get(key) != b.Header().Get(key) {
				t.Fatalf("MCP %s %s %s: %s differs", label, method, path, key)
			}
		}
		if method == http.MethodHead {
			if b.Body.Len() != 0 {
				t.Fatalf("MCP HEAD %s returned a body", path)
			}
			return
		}
		if bytes.Equal(bytes.TrimSpace(a.Body.Bytes()), bytes.TrimSpace(b.Body.Bytes())) {
			return
		}
		var actual, expected any
		if json.Unmarshal(a.Body.Bytes(), &expected) != nil || json.Unmarshal(b.Body.Bytes(), &actual) != nil || !reflect.DeepEqual(expected, actual) {
			t.Fatalf("MCP %s %s %s: response differs", label, method, path)
		}
	}
	for _, path := range []string{"/mcp", "/api/mcp", "/w/" + integrationTestWorkspaceSlug + "/mcp", "/api/w/" + integrationTestWorkspaceSlug + "/mcp"} {
		check("anonymous", "POST", path, "", "{}", 401)
		check("session", "POST", path, testToken, "{}", 401)
		check("options", "OPTIONS", path, "", "", 204)
		for _, method := range []string{"GET", "HEAD", "DELETE", "PUT", "PATCH", "QUERY"} {
			check("unsupported", method, path, full, "", 405)
		}
		// Embedded Tomcat rejects these before servlet dispatch. Keep TRACE
		// disabled and verify that neither method echoes the bearer token.
		for method, blocked := range map[string]int{"TRACE": 405, "CONNECT": 501} {
			goResult := authenticatedRequest(original, method, path, full, "")
			javaResult := authenticatedRequest(direct, method, path, full, "")
			if goResult.Code != 405 || javaResult.Code != blocked || strings.Contains(javaResult.Body.String(), full) {
				t.Fatalf("unexpected MCP method handling on %s %s: Go %d Java %d", method, path, goResult.Code, javaResult.Code)
			}
		}
		check("ping", "POST", path, full, `{"jsonrpc":"2.0","id":0,"method":"ping"}`, 200)
	}
	for _, tc := range []struct {
		label, body string
		code        int
	}{
		{"empty", "", 200},
		{"batch", `[]`, 200},
		{"malformed", `[{"id":1,"method":"ping"},42]`, 200},
		{"notifications", `[{"method":"notifications/initialized","id":1},{"method":"ping","id":null}]`, 202},
		{"initialize", `[{"id":"hello","method":"initialize","params":{"protocolVersion":"2025-11-25"}},{"method":"notifications/initialized"},{"method":"initialize","id":2},{"method":"ping","id":3}]`, 200},
		{"invalid", `[{"id":0,"method":"unknown"},{"id":1,"method":"tools/call","params":{"name":"search","arguments":false}},{"id":2,"method":"resources/read"}]`, 200},
		{"templates", `{"id":4,"method":"resources/templates/list"}`, 200},
		{"tools", `{"id":5,"method":"tools/list"}`, 200},
		{"resource-error", `{"id":6,"method":"resources/read","params":{"uri":"multica://w/other/docs/x"}}`, 200},
		{"workspaces", `{"id":7,"method":"tools/call","params":{"name":"list_workspaces"}}`, 200},
		{"unknown-tool", `{"id":8,"method":"tools/call","params":{"name":"unknown"}}`, 200},
		{"locked", `{"id":9,"method":"tools/call","params":{"name":"list_issues","arguments":{"workspace":"elsewhere"}}}`, 200},
		{"edits", `{"id":10,"method":"tools/call","params":{"name":"edit_doc","arguments":{"doc_id":"x","edits":[{"old_text":3}]}}}`, 200},
		{"invalid-search", `{"id":11,"method":"tools/call","params":{"name":"search","arguments":{"query":"x","types":["unknown"]}}}`, 200},
		{"agents", `{"id":12,"method":"tools/call","params":{"name":"list_agents_and_squads"}}`, 200},
		{"oversized", strings.Repeat(" ", (1<<20)+1), 413},
	} {
		check(tc.label, "POST", "/api/mcp", full, tc.body, tc.code)
	}
	check("read-only catalog", "POST", "/mcp", read, `{"id":1,"method":"tools/list"}`, 200)
	check("read-only write", "POST", "/mcp", read, `{"id":2,"method":"tools/call","params":{"name":"create_issue","arguments":{"title":"must be denied"}}}`, 200)

	// Use one implementation to create a document and the other to edit
	// that very revision. Then compare both the JSON tool and Markdown resource.
	for _, pair := range []struct{ create, edit http.Handler }{{original, direct}, {direct, original}} {
		write := func(handler http.Handler, tool string, args map[string]any) (string, string) {
			t.Helper()
			body, err := json.Marshal(map[string]any{"id": 1, "method": "tools/call",
				"params": map[string]any{"name": tool, "arguments": args}})
			if err != nil {
				t.Fatal(err)
			}
			rec := authenticatedRequest(handler, "POST", "/mcp", full, string(body))
			var reply struct {
				Result struct {
					IsError bool
					Content []struct{ Text string }
				}
			}
			var payload struct{ Doc struct{ ID, Content string } }
			if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &reply) != nil || reply.Result.IsError ||
				len(reply.Result.Content) != 1 || json.Unmarshal([]byte(reply.Result.Content[0].Text), &payload) != nil ||
				payload.Doc.ID == "" {
				t.Fatalf("MCP %s failed (HTTP %d)", tool, rec.Code)
			}
			return payload.Doc.ID, payload.Doc.Content
		}
		id, content := write(pair.create, "create_doc", map[string]any{"title": "Gateway " + uuid.NewString(), "content": "first <draft>"})
		fx.Cleanup(t, "DELETE FROM doc WHERE id=$1 AND workspace_id=$2", id, testWorkspaceID)
		fx.Cleanup(t, "DELETE FROM doc_version WHERE doc_id=$1 AND workspace_id=$2", id, testWorkspaceID)
		fx.Cleanup(t, "DELETE FROM doc_revision WHERE doc_id=$1", id)
		if content != "first <draft>" {
			t.Fatal("MCP create_doc lost content")
		}
		edited, content := write(pair.edit, "edit_doc", map[string]any{"doc_id": id,
			"edits": []map[string]string{{"old_text": "first", "new_text": "second"}}})
		if edited != id || content != "second <draft>" {
			t.Fatal("MCP edit_doc did not update the original content")
		}
		check("read document", "POST", "/mcp", read,
			`{"id":1,"method":"tools/call","params":{"name":"get_doc","arguments":{"doc_id":"`+id+`"}}}`, 200)
		check("read resource", "POST", "/mcp", read,
			`{"id":1,"method":"resources/read","params":{"uri":"multica://w/`+integrationTestWorkspaceSlug+`/docs/`+id+`"}}`, 200)
	}
}
