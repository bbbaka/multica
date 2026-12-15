package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

// The parity fixture has an unassigned parent, a visible child and duplicate,
// and a second child in a private project. Exercise both servers on that same snapshot.
func compareJavaIssueTable(t *testing.T, original, direct http.Handler, viewID string) {
	t.Helper()
	type request struct {
		path string
		body string
	}
	type response map[string]any
	compare := func(t *testing.T, goRequest, javaRequest request, status int) (response, response) {
		t.Helper()
		read := func(server http.Handler, backend string, req request) response {
			t.Helper()
			method := http.MethodGet
			if req.body != "" {
				method = http.MethodPost
			}
			rec := authenticatedRequest(server, method, req.path, testToken, req.body)
			if rec.Code != status {
				t.Fatalf("%s status %d, want %d", backend, rec.Code, status)
			}
			if strings.Contains(rec.Body.String(), "Private child") {
				t.Fatalf("%s returned a hidden issue", backend)
			}
			var result response
			if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || result == nil {
				t.Fatalf("%s returned an invalid JSON response", backend)
			}
			return result
		}
		a, b := read(original, "Go", goRequest), read(direct, "Java", javaRequest)
		keys := maps.Clone(a)
		maps.Copy(keys, b)
		for key := range keys {
			x, xOK := a[key]
			y, yOK := b[key]
			if xOK != yOK || !reflect.DeepEqual(x, y) {
				t.Errorf("Go and Java disagree on %q", key)
			}
		}
		return a, b
	}

	const table = "/api/issues/table/"
	const query = `"query":{"scope":{"kind":"workspace"},"filters":{"statuses":["todo","cancelled","done","todo"]},"sort":{"field":"title","direction":"asc"}}`
	view := "/api/issue-views/" + viewID + "/issues"
	for _, tc := range []struct {
		name   string
		req    request
		status int
	}{
		{"grouped", request{path: "/api/issues/grouped?group_by=assignee&sort=title&limit=100"}, 200},
		{"groupedOffset", request{path: "/api/issues/grouped?group_assignee_type=none&limit=1&offset=1&sort=title"}, 200},
		{"groupedInvalid", request{path: "/api/issues/grouped?group_by=priority"}, 400},
		{"viewDate", request{path: view + "?today=2026-03-11&tz=%2B08:00"}, 200},
		{"viewInvalidZone", request{path: view + "?tz=Local"}, 400},
		{"hierarchy", request{table + "rows", `{` + query + `,"group":{"kind":"none"},"hierarchy":{"enabled":true}}`}, 200},
		{"groupsByCategory", request{table + "groups", `{` + query + `,"group":{"kind":"status_category","category_format":"lifecycle"}}`}, 200},
		{"facets", request{table + "facets", `{` + query + `,"facets":[{"kind":"status"},{"kind":"assignee"},{"kind":"label"},{"kind":"project"},{"kind":"priority"}]}`}, 200},
		{"duplicateFacet", request{table + "facets", `{` + query + `,"facets":[{"kind":"status"},{"kind":"status"}]}`}, 400},
		{"unknownField", request{table + "rows", `{"unknown":true}`}, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := compare(t, tc.req, tc.req, tc.status)
			if tc.name == "grouped" || tc.name == "viewDate" {
				data, err := json.Marshal(a)
				if err != nil || !strings.Contains(string(data), "Completed child") || !strings.Contains(string(data), "Duplicate") {
					t.Fatal("expected both visible fixture issues")
				}
			}
		})
	}

	for _, kind := range []string{"view", "rows", "groups"} {
		t.Run(kind+"CrossPagination", func(t *testing.T) {
			page := func(cursor string) request {
				if kind == "view" {
					return request{path: view + "?limit=1&cursor=" + url.QueryEscape(cursor)}
				}
				group := "none"
				if kind == "groups" {
					group = "status"
				}
				var extra string
				if cursor != "" {
					extra = fmt.Sprintf(`,"cursor":%q`, cursor)
				}
				body := fmt.Sprintf(`{%s,"group":{"kind":%q},"page":{"limit":1%s}}`, query, group, extra)
				return request{table + kind, body}
			}
			first, directFirst := compare(t, page(""), page(""), 200)
			goCursor, _ := first["next_cursor"].(string)
			javaCursor, _ := directFirst["next_cursor"].(string)
			if goCursor == "" || javaCursor == "" {
				t.Fatal("missing first-page cursor")
			}
			second, _ := compare(t, page(javaCursor), page(goCursor), 200)
			key := kind
			if kind == "view" {
				key = "issues"
				if _, present := second["total"]; present {
					t.Fatal("view repeated the first-page total")
				}
			}
			a, _ := first[key].([]any)
			b, _ := second[key].([]any)
			if len(a) != 1 || len(b) != 1 || reflect.DeepEqual(a, b) {
				t.Fatal("cross-backend cursor did not advance by one item")
			}
			compare(t, page("invalid"), page("invalid"), 400)
		})
	}
}
