package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareJavaMcpLogs(t *testing.T, original, direct http.Handler) {
	fx := workspaceFixture(t)
	comment := uuid.NewString()
	for _, status := range []string{"ok", "denied", "error"} {
		fx.Insert(t, "mcp_call_log", testutil.Cols{
			"id": uuid.NewString(), "workspace_id": testWorkspaceID, "user_id": testUserID,
			"tool_name": "example", "client_name": "local", "action_kind": "write", "status": status,
			"target_type": "comment", "target_id": comment, "summary": "<fixture>", "duration_ms": 11,
		})
	}
	const path = "/api/mcp/logs?"
	check := func(query string, code int) string {
		t.Helper()
		a := authenticatedRead(original, path+query, testToken)
		b := authenticatedRead(direct, path+query, testToken)
		var one, two map[string]any
		if a.Code != code || b.Code != code || json.Unmarshal(a.Body.Bytes(), &one) != nil ||
			json.Unmarshal(b.Body.Bytes(), &two) != nil || !reflect.DeepEqual(one, two) {
			t.Fatalf("MCP log comparison failed on %s, got %d and %d, want %d", query, a.Code, b.Code, code)
		}
		cursor, _ := one["next_cursor"].(string)
		return cursor
	}
	q := "status=failed&action=write&client=local&comment_id=" + comment + "&limit=1"
	cursor := check(q, 200)
	if cursor == "" || check(q+"&before="+url.QueryEscape(cursor), 200) != "" {
		t.Fatal("unexpected MCP log page boundary")
	}
	check("scope=me&status=all", 200)
	check("before=invalid", 400)
	check("comment_id=invalid", 400)
	check("limit=0", 400)
}

// Each implementation issues an authorization code that the other exchanges.
// Never include tokens, codes or callback URLs in failure diagnostics.
func compareJavaMcpOAuth(t *testing.T, original, direct http.Handler) {
	const redirect = "https://example.test/callback?source=local"
	for _, tc := range []struct {
		name         string
		issuer, peer http.Handler
	}{
		{"JavaConsent", direct, original},
		{"GoConsent", original, direct},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := func(handler http.Handler, method, path, token string, input any, expected int) map[string]any {
				t.Helper()
				body, err := json.Marshal(input)
				if err != nil {
					t.Fatal("cannot encode OAuth fixture")
				}
				rec := authenticatedRequest(handler, method, path, token, string(body))
				if rec.Code != expected {
					t.Fatalf("OAuth %s status %d, want %d", method, rec.Code, expected)
				}
				var result map[string]any
				if rec.Body.Len() > 0 && json.Unmarshal(rec.Body.Bytes(), &result) != nil {
					t.Fatal("unexpected OAuth response type")
				}
				return result
			}
			client := call(tc.peer, "POST", "/oauth/register", "", map[string]any{
				"redirect_uris": []string{redirect}, "client_name": "Local OAuth client",
			}, 201)
			id, _ := client["client_id"].(string)
			if !strings.HasPrefix(id, "moc_") {
				t.Fatal("missing client identifier")
			}
			t.Cleanup(func() {
				for _, stmt := range []string{
					"DELETE FROM mcp_oauth_token WHERE grant_id IN (SELECT id FROM mcp_oauth_grant WHERE client_id=$1)",
					"DELETE FROM mcp_oauth_grant WHERE client_id=$1",
					"DELETE FROM mcp_oauth_auth_code WHERE client_id=$1",
					"DELETE FROM mcp_oauth_client WHERE client_id=$1",
				} {
					if _, err := testPool.Exec(context.Background(), stmt, id); err != nil {
						t.Error("OAuth fixture cleanup failed")
					}
				}
			})
			path := "/api/oauth/mcp/client?client_id=" + id + "&redirect_uri=" + url.QueryEscape(redirect) + "&scope=read"
			if !reflect.DeepEqual(call(original, "GET", path, testToken, nil, 200), call(direct, "GET", path, testToken, nil, 200)) {
				t.Fatal("OAuth client metadata differs")
			}
			issue := func() map[string]any {
				t.Helper()
				verifier := uuid.NewString() + uuid.NewString()
				hashed := sha256.Sum256([]byte(verifier))
				consent := call(tc.issuer, "POST", "/api/oauth/mcp/authorize", testToken, map[string]string{
					"client_id": id, "redirect_uri": redirect, "workspace_id": testWorkspaceID,
					"access": "ro", "state": "test&state=1", "code_challenge_method": "S256",
					"code_challenge": base64.RawURLEncoding.EncodeToString(hashed[:]),
				}, 200)
				callback, _ := consent["redirect_to"].(string)
				target, err := url.Parse(callback)
				if err != nil || target.Query().Get("state") != "test&state=1" || target.Query().Get("source") != "local" {
					t.Fatal("unexpected OAuth callback")
				}
				exchange := map[string]string{"client_id": id, "redirect_uri": redirect, "grant_type": "authorization_code",
					"code": target.Query().Get("code"), "code_verifier": verifier}
				pair := call(tc.peer, "POST", "/oauth/token", "", exchange, 200)
				if pair["scope"] != "mcp:read" || pair["token_type"] != "Bearer" || pair["expires_in"] != float64(3600) {
					t.Fatal("unexpected OAuth token metadata")
				}
				if call(tc.issuer, "POST", "/oauth/token", "", exchange, 400)["error"] != "invalid_grant" {
					t.Fatal("used authorization code was not rejected")
				}
				return pair
			}
			pair := issue()
			const grants = "/api/oauth/mcp/grants"
			list := func(handler http.Handler) []map[string]any {
				t.Helper()
				resp := authenticatedRead(handler, grants, testToken)
				var result []map[string]any
				if resp.Code != 200 || json.Unmarshal(resp.Body.Bytes(), &result) != nil {
					t.Fatal("OAuth grant listing failed")
				}
				return result
			}
			active := list(tc.issuer)
			if !reflect.DeepEqual(list(tc.peer), active) {
				t.Fatal("OAuth grant list differs")
			}
			grant := ""
			for _, row := range active {
				if row["client_id"] == id {
					grant, _ = row["id"].(string)
				}
			}
			if grant == "" {
				t.Fatal("grant missing after token exchange")
			}
			raw, _ := pair["refresh_token"].(string)
			form := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {raw}}
			req := httptest.NewRequest("POST", "/oauth/token", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()
			tc.issuer.ServeHTTP(rec, req)
			var refreshed map[string]any
			if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &refreshed) != nil {
				t.Fatalf("form-encoded refresh status %d", rec.Code)
			}
			call(tc.peer, "POST", "/oauth/revoke", "", map[string]any{"token": refreshed["access_token"]}, 200)
			call(tc.issuer, "DELETE", grants+"/"+grant, testToken, nil, 204)
			call(tc.peer, "DELETE", grants+"/"+grant, testToken, nil, 404)
			call(tc.peer, "POST", "/oauth/token", "", map[string]any{
				"grant_type": "refresh_token", "refresh_token": refreshed["refresh_token"],
			}, 400)

			// Concurrent rotation must issue a single pair, then invalidate the family on reuse.
			second := issue()
			body, _ := json.Marshal(map[string]any{"grant_type": "refresh_token", "refresh_token": second["refresh_token"]})
			var wg sync.WaitGroup
			results := make(chan int, 2)
			for _, handler := range []http.Handler{original, direct} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rec := authenticatedRequest(handler, "POST", "/oauth/token", "", string(body))
					results <- rec.Code
				}()
			}
			wg.Wait()
			a, b := <-results, <-results
			if (a != 200 || b != 400) && (a != 400 || b != 200) {
				t.Fatalf("concurrent refresh statuses %d and %d", a, b)
			}
			var revoked bool
			refresh, _ := second["refresh_token"].(string)
			if err := testPool.QueryRow(t.Context(), `SELECT g.revoked_at IS NOT NULL FROM mcp_oauth_token t
				JOIN mcp_oauth_grant g ON g.id=t.grant_id WHERE t.token_hash=$1`, auth.HashToken(refresh)).Scan(&revoked); err != nil || !revoked {
				t.Fatal("refresh replay left a live grant")
			}
		})
	}
}
