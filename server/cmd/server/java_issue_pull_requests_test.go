package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareIssuePullRequests(t *testing.T, original, direct http.Handler) {
	ws := workspaceFixture(t).Workspace(t, "Pull request automation", "changes-"+uuid.NewString(), testutil.Cols{"issue_prefix": "REV"})
	fx := testutil.New(testPool, ws, testUserID)
	fx.Member(t, ws, testUserID, "owner")
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM activity_log WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM issue_pr_automation WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM issue_pull_request_exclusion WHERE workspace_id=$1", ws)
	fx.Insert(t, "issue_status", testutil.Cols{"workspace_id": ws, "key": "shipping", "name": "Prepare to ship", "category": "started", "color": "#48baba"})
	fx.Insert(t, "issue_status", testutil.Cols{"workspace_id": ws, "key": "obsolete", "name": "Old state", "category": "started", "color": "#faccbb", "archived_at": testutil.Raw("now()")})
	flow := fx.Insert(t, "issue_workflow", testutil.Cols{"workspace_id": ws, "name": "Default", "description": "", "is_default": true, "initial_status_key": "todo", "steps": `[{"status_key":"todo"},{"status_key":"in_progress"},{"status_key":"done"}]`})
	project := fx.Project(t, "Limited", testutil.Cols{"workflow_id": flow})
	key := fx.Issue(t, "Review links", testutil.Cols{"status": "in_progress"})
	var identifier string
	fx.QueryRow(t, "SELECT 'REV-' || number FROM issue WHERE id=$1", key).Scan(&identifier)
	read := func(t *testing.T, router http.Handler, path string) map[string]any {
		t.Helper()
		out := authenticatedRead(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("X-Workspace-ID", ws)
			router.ServeHTTP(w, r)
		}), path, testToken)
		var data map[string]any
		if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &data) != nil {
			t.Fatalf("HTTP %d for %s", out.Code, path)
		}
		return data
	}
	compare := func(name, state string) {
		t.Run(name, func(t *testing.T) {
			path := "/api/issues/" + key + "/pull-requests"
			want, got := read(t, original, path), read(t, direct, path)
			if want["auto_complete"].(map[string]any)["state"] != state {
				t.Fatalf("unexpected fixture: %v", want["auto_complete"])
			}
			if !reflect.DeepEqual(want, got) {
				for k, v := range want {
					if !reflect.DeepEqual(v, got[k]) {
						t.Errorf("%s: Java %v vs Go %v", k, got[k], v)
					}
				}
				if len(got) != len(want) {
					t.Errorf("field count Java %d vs Go %d", len(got), len(want))
				}
			}
		})
	}
	settings := func(value string) { fx.Exec(t, "UPDATE workspace SET settings=$2 WHERE id=$1", ws, value) }
	compare("empty", "none")
	fx.Insert(t, "github_installation", testutil.Cols{"workspace_id": ws, "installation_id": 1, "account_login": "example", "connected_by_id": testUserID})
	compare("connected", "none")
	settings(`{"github_auto_link_prs_enabled":false}`)
	compare("auto-link-off", "none")
	settings(`{"github_enabled":false}`)
	compare("github-off", "none")
	settings("{}")
	repo := uuid.NewString()
	add := func(number int, title, branch, state, source string) string {
		pr := fx.Insert(t, "github_pull_request", testutil.Cols{
			"workspace_id": ws, "installation_id": 1, "repo_owner": "example", "repo_name": repo, "pr_number": number, "title": title,
			"state": state, "branch": branch, "html_url": fmt.Sprintf("https://example.test/review/%d", number),
			"pr_created_at": testutil.Raw("now()"), "pr_updated_at": testutil.Raw("now()"), "head_sha": "abcdef",
		})
		fx.InsertNoID(t, "issue_pull_request", testutil.Cols{"issue_id": key, "pull_request_id": pr, "linked_by_type": source}, "issue_id=$1 AND pull_request_id=$2", key, pr)
		return pr
	}
	first := add(10, "Implement "+identifier, "trunk", "merged", "system")
	compare("all-merged", "all_merged")
	for _, tc := range []struct{ name, settings, want string }{
		{"review", `{"pr_merge_status":"in_review"}`, "all_merged"},
		{"at-target", `{"pr_merge_status":"in_progress"}`, "at_target"},
		{"custom", `{"pr_merge_status":"shipping"}`, "all_merged"},
		{"custom-display-name", `{"pr_merge_status":"Prepare to ship"}`, "workspace_disabled"},
		{"archived", `{"pr_merge_status":"obsolete"}`, "workspace_disabled"},
		{"legacy-off", `{"pr_auto_complete_enabled":false}`, "workspace_disabled"},
		{"blocked", `{"pr_merge_status":"blocked"}`, "workspace_disabled"},
		{"cancelled", `{"pr_merge_status":"cancelled"}`, "workspace_disabled"},
		{"todo", `{"pr_merge_status":"todo"}`, "workspace_disabled"},
		{"backlog", `{"pr_merge_status":"backlog"}`, "workspace_disabled"},
	} {
		settings(tc.settings)
		compare(tc.name, tc.want)
	}
	settings(`{"pr_merge_status":"in_review"}`)
	fx.Exec(t, "UPDATE issue SET project_id=$2 WHERE id=$1", key, project)
	compare("stored-default", "not_in_workflow")
	fx.Exec(t, "UPDATE issue SET project_id=NULL,status='in_review' WHERE id=$1", key)
	compare("outside", "at_target")
	settings("{}")
	fx.Exec(t, "UPDATE issue SET status='done' WHERE id=$1", key)
	compare("done", "terminal")
	settings(`{"pr_merge_status":"none"}`)
	fx.InsertNoID(t, "issue_pr_automation", testutil.Cols{"issue_id": key, "workspace_id": ws, "auto_complete_disabled": true}, "issue_id=$1", key)
	compare("terminal-disabled", "terminal")
	fx.Exec(t, "UPDATE issue SET status='todo',triage_state='pending' WHERE id=$1", key)
	compare("triage-disabled", "triage")
	fx.Exec(t, "UPDATE issue SET triage_state=NULL WHERE id=$1", key)
	compare("both-disabled", "workspace_disabled")
	settings("{}")
	compare("issue-disabled", "issue_disabled")
	fx.Exec(t, "UPDATE issue_pr_automation SET auto_complete_disabled=false WHERE issue_id=$1", key)
	add(12, "Manually linked", "", "closed", "member")
	compare("closed", "not_merged")
	add(11, "Follow up", "fix/"+identifier+"-typo", "open", "system")
	compare("open", "waiting")
	fx.Exec(t, "UPDATE github_pull_request SET state='draft' WHERE id=$1", first)
	compare("draft", "waiting")
	conn := fx.Insert(t, "vcs_connection", testutil.Cols{"workspace_id": ws, "account_login": "example", "instance_url": "https://code.example.test", "access_token_encrypted": "", "webhook_secret_encrypted": ""})
	provider := fx.Insert(t, "vcs_pull_request", testutil.Cols{
		"connection_id": conn, "workspace_id": ws, "repo_owner": "example", "repo_name": repo, "pr_number": 13, "title": "Fix _" + identifier + " link",
		"state": "open", "html_url": "https://code.example.test/example/" + repo + "/pulls/13", "branch": "fix/" + identifier + "foo", "head_sha": "current",
		"pr_created_at": testutil.Raw("now()+interval '5 seconds'"), "pr_updated_at": testutil.Raw("now()"),
	})
	fx.InsertNoID(t, "issue_vcs_pull_request", testutil.Cols{"issue_id": key, "pull_request_id": provider, "linked_by_type": "system"}, "issue_id=$1 AND pull_request_id=$2", key, provider)
	for i, state := range []string{"passed", "pending", "failed"} {
		sha := "current"
		if state == "failed" {
			sha = "previous"
		}
		fx.InsertNoID(t, "vcs_commit_status", testutil.Cols{"connection_id": conn, "sha": sha, "context": fmt.Sprint(i), "state": state}, "connection_id=$1 AND sha=$2 AND context=$3", conn, sha, fmt.Sprint(i))
	}
	compare("self-hosted", "waiting")
	t.Run("summaries", func(t *testing.T) {
		path := "/api/issues/pull-requests"
		want, got := read(t, original, path), read(t, direct, path)
		if len(want["pull_requests"].([]any)) != 4 || !reflect.DeepEqual(want, got) {
			t.Errorf("summary Java %v vs Go %v", got, want)
		}
	})
	fx.Exec(t, "UPDATE github_pull_request SET state='merged' WHERE id=$1", first)
	targets := map[string]string{}
	for _, label := range []string{"Go", "Java"} {
		target := fx.Issue(t, "Link "+label, testutil.Cols{"status": "in_progress"})
		targets[label] = target
		fx.Cleanup(t, "DELETE FROM issue_pull_request WHERE issue_id=$1", target)
		fx.Cleanup(t, "DELETE FROM issue_vcs_pull_request WHERE issue_id=$1", target)
		fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id=$1", target)
	}
	link := map[string]any{"pull_request_id": first}
	for _, tc := range []struct {
		name, method, suffix string
		input                any
		http                 int
		status               string
	}{
		{"missing-id", "POST", "pull-requests", map[string]string{}, 400, "in_progress"},
		{"invalid-id", "POST", "pull-requests", map[string]any{"pull_request_id": "invalid"}, 404, "in_progress"},
		{"invalid-url", "POST", "pull-requests", map[string]any{"url": "invalid URL"}, 404, "in_progress"},
		{"invalid-switch", "PUT", "pr-auto-complete", map[string]string{"disabled": "on"}, 400, "in_progress"},
		{"disable", "PUT", "pr-auto-complete", map[string]bool{"disabled": true}, 200, "in_progress"},
		{"manual", "POST", "pull-requests", link, 200, "in_progress"},
		{"repeat", "POST", "pull-requests", link, 200, "in_progress"},
		{"enable", "PUT", "pr-auto-complete", map[string]bool{"disabled": false}, 200, "in_progress"},
		{"self-hosted-link", "POST", "pull-requests", map[string]any{"url": "code.example.test/example/" + repo + "/pulls/13?tab=info"}, 200, "in_progress"},
		{"self-hosted-unlink", "DELETE", "pull-requests/" + provider, nil, 200, "done"},
		{"self-hosted-relink", "POST", "pull-requests", map[string]any{"pull_request_id": provider}, 200, "done"},
		{"unlink", "DELETE", "pull-requests/" + first, nil, 200, "done"},
		{"repeat-unlink", "DELETE", "pull-requests/" + first, nil, 200, "done"},
		{"relink", "POST", "pull-requests", link, 200, "done"},
	} {
		t.Run("action-"+tc.name, func(t *testing.T) {
			execute := func(target string, router http.Handler) map[string]any {
				body, err := json.Marshal(tc.input)
				if err != nil {
					t.Fatal(err)
				}
				rec := authenticatedRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", ws)
					router.ServeHTTP(w, r)
				}), tc.method, "/api/issues/"+target+"/"+tc.suffix, testToken, string(body))
				data := map[string]any{}
				if rec.Code != tc.http || json.Unmarshal(rec.Body.Bytes(), &data) != nil {
					t.Fatalf("%s HTTP %d", tc.name, rec.Code)
				}
				var status, changes, excluded string
				fx.QueryRow(t, "SELECT status FROM issue WHERE id=$1", target).Scan(&status)
				if status != tc.status {
					t.Errorf("%s status %s vs %s", tc.name, status, tc.status)
				}
				fx.QueryRow(t, `SELECT coalesce(jsonb_agg(jsonb_build_array(action, details) ORDER BY created_at),'[]')::text
                    FROM activity_log WHERE issue_id=$1 AND action LIKE 'pr_%'`, target).Scan(&changes)
				fx.QueryRow(t, `SELECT coalesce(jsonb_agg(pull_request_id ORDER BY pull_request_id),'[]')::text FROM issue_pull_request_exclusion WHERE issue_id=$1`, target).Scan(&excluded)
				data["activities"] = changes
				data["exclusions"] = excluded
				return data
			}
			want, got := execute(targets["Go"], original), execute(targets["Java"], direct)
			if !reflect.DeepEqual(want, got) {
				for k, v := range want {
					if !reflect.DeepEqual(v, got[k]) {
						t.Errorf("%s: Java %.330v vs Go %.330v", k, got[k], v)
					}
				}
				if len(got) != len(want) {
					t.Errorf("field count Java %d vs Go %d", len(got), len(want))
				}
			}
		})
	}
	t.Run("claim-automatic-link", func(t *testing.T) {
		linkManually := func(router http.Handler) map[string]any {
			fx.Exec(t, "UPDATE issue_pull_request SET linked_by_type='system',linked_by_id=null WHERE issue_id=$1 AND pull_request_id=$2", key, first)
			body, err := json.Marshal(link)
			if err != nil {
				t.Fatal(err)
			}
			rec := authenticatedRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Header.Set("X-Workspace-ID", ws)
				router.ServeHTTP(w, r)
			}), "POST", "/api/issues/"+key+"/pull-requests", testToken, string(body))
			var data map[string]any
			if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &data) != nil {
				t.Fatalf("HTTP %d", rec.Code)
			}
			if fx.Count(t, "SELECT count(*) FROM issue_pull_request WHERE issue_id=$1 AND pull_request_id=$2 AND linked_by_type='member' AND linked_by_id=$3", key, first, testUserID) != 1 {
				t.Error("link was not converted to a manual link")
			}
			return data
		}
		if !reflect.DeepEqual(linkManually(original), linkManually(direct)) {
			t.Error("manual conversion response differs")
		}
	})
}
