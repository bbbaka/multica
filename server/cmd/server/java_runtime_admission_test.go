package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareRuntimeAdmission(t *testing.T, original, direct http.Handler) {
	ws := workspaceFixture(t).Workspace(t, "Runtime admission", "admission-"+uuid.NewString())
	fx := testutil.New(testPool, ws, testUserID)
	fx.Member(t, ws, testUserID, "owner")
	owner := fx.User(t, "Other owner", uuid.NewString()+"@example.test")
	fx.Member(t, ws, owner, "member")
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	for _, tc := range []struct {
		name, status, metadata string
		chat, quick            int
	}{
		{"offline", "offline", "{}", 201, 422},
		{"broken", "offline", `{"offline_reason":{"code":"not_executable","detail":"cannot execute"}}`, 409, 422},
		{"profile", "offline", `{"offline_reason":{"code":"dsh_profile","detail":"missing profile"}}`, 409, 422},
		{"installing", "offline", `{"offline_reason":{"code":"dsh_profile","installing":true}}`, 201, 422},
		{"expired-install", "offline", `{"offline_reason":{"code":"dsh_profile","installing":true}}`, 409, 422},
		{"private", "online", `{"cli_version":"1.0.0"}`, 409, 422},
		{"shared", "online", `{"cli_version":"1.0.0"}`, 201, 202},
		{"unbound", "online", "{}", 409, 422},
		{"version-missing", "online", "{}", 201, 422},
		{"version-old", "online", `{"cli_version":"0.2.20"}`, 201, 422},
		{"fields-old", "online", `{"cli_version":"0.4.2"}`, 201, 422},
		{"development", "online", `{"cli_version":"v0.4.2-7-gabc1234"}`, 201, 202},
		{"ready", "online", `{"cli_version":"v0.4.3"}`, 201, 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := fx.Runtime(t, "Admission", testutil.Cols{"status": tc.status, "metadata": tc.metadata})
			if tc.name == "private" || tc.name == "shared" {
				fx.Exec(t, "UPDATE agent_runtime SET owner_id=$2 WHERE id=$1", runtime, owner)
				if tc.name == "shared" {
					fx.Exec(t, "UPDATE agent_runtime SET shared_with=ARRAY[$2::uuid] WHERE id=$1", runtime, testUserID)
				}
			}
			if tc.name == "expired-install" {
				fx.Exec(t, "UPDATE agent_runtime SET updated_at=now()-interval '10 minutes' WHERE id=$1", runtime)
			}
			if tc.name == "unbound" {
				runtime = ""
			}
			agent := fx.Agent(t, "Writer", runtime)
			squad := fx.Squad(t, "Editing", agent)
			fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE agent_id=$1", agent)
			type result struct{ Chat, Quick map[string]any }
			invoke := func(router http.Handler) result {
				t.Helper()
				session := fx.ChatSession(t, agent, testutil.Cols{"title": "Admission", "explicitly_created_at": testutil.Raw("now()")})
				fx.Cleanup(t, "DELETE FROM chat_message WHERE chat_session_id=$1", session)
				fx.Cleanup(t, "DELETE FROM chat_submission_receipt WHERE chat_session_id=$1", session)
				send := func(path string, fields map[string]any, code int) map[string]any {
					t.Helper()
					body, err := json.Marshal(fields)
					if err != nil {
						t.Fatal(err)
					}
					scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						r.Header.Set("X-Workspace-ID", ws)
						router.ServeHTTP(w, r)
					})
					out := authenticatedRequest(scope, http.MethodPost, path, testToken, string(body))
					var reply map[string]any
					if err := json.Unmarshal(out.Body.Bytes(), &reply); err != nil {
						t.Fatalf("%s response %d: %v", path, out.Code, err)
					}
					if out.Code != code {
						t.Errorf("%s HTTP %d, want %d (code=%v, reason=%v)", path, out.Code, code, reply["code"], reply["reason_code"])
					}
					if out.Code >= 400 {
						return reply
					}
					id, ok := reply["task_id"].(string)
					if !ok || uuid.Validate(id) != nil {
						t.Fatal("missing accepted task")
					}
					if code == 201 {
						if fx.Count(t, `SELECT count(*) FROM agent_task_queue WHERE id=$1 AND agent_id=$2
                            AND chat_session_id=$3 AND status='queued'
                        AND trigger_evidence_kind='chat' AND trigger_evidence_ref_id=$3`, id, agent, session) != 1 {
							t.Fatal("accepted chat did not leave a queued task with chat evidence")
						}
					} else if code == 202 {
						var row map[string]any
						fx.QueryRow(t, `SELECT jsonb_build_object('context',context,'priority',priority,'status',status,
                            'leader',is_leader_task,'squad',squad_id,'usage',usage_squad_id,'originator',originator_user_id,
                            'accountable',accountable_user_id,'source',originator_source,'initiator',initiator_user_id,
                            'evidence',trigger_evidence_kind) FROM agent_task_queue WHERE id=$1 AND agent_id=$2`, id, agent).Scan(&row)
						return row
					}
					return nil
				}
				chat := send("/api/chat/sessions/"+session+"/messages", map[string]any{"content": "Write a plan", "submission_id": uuid.NewString()}, tc.chat)
				quick := send("/api/issues/quick-create", map[string]any{"prompt": "  Create a plan  ", "squad_id": squad, "priority": " low ", "due_date": "2027-01-12"}, tc.quick)
				if tc.chat != 201 && fx.Count(t, "SELECT count(*) FROM chat_message WHERE chat_session_id=$1", session) != 0 {
					t.Error("blocked chat persisted input")
				}
				return result{chat, quick}
			}
			want := invoke(original)
			if got := invoke(direct); !reflect.DeepEqual(got, want) {
				t.Errorf("runtime decision mismatch: got %+v, Go %+v", got, want)
			}
			if tc.quick != 202 && fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE agent_id=$1 AND chat_session_id IS NULL", agent) != 0 {
				t.Error("refused quick-create left a task")
			}
		})
	}
}

func compareQuickCreate(t *testing.T, original, direct http.Handler) {
	ws := workspaceFixture(t).Workspace(t, "Quick create", "quick-"+uuid.NewString())
	fx := testutil.New(testPool, ws, testUserID)
	fx.Member(t, ws, testUserID, "owner")
	owner := fx.User(t, "Other", uuid.NewString()+"@example.test")
	fx.Member(t, ws, owner, "member")
	runtime := fx.Runtime(t, "Create", testutil.Cols{"metadata": `{"cli_version":"0.2.21"}`})
	cloud := fx.Runtime(t, "Cloud", testutil.Cols{"provider": "qoder_cloud"})
	other := fx.Runtime(t, "Other", testutil.Cols{"owner_id": owner, "metadata": `{"cli_version":"0.4.3"}`})
	agent := fx.Agent(t, "Runner", runtime)
	cloudAgent := fx.Agent(t, "Cloud", cloud)
	privateAgent := fx.Agent(t, "Private", other, testutil.Cols{"owner_id": owner})
	sharedAgent := fx.Agent(t, "Shared", other, testutil.Cols{"owner_id": owner, "visibility": "workspace", "permission_mode": "public_to"})
	fx.InsertNoID(t, "agent_invocation_target", testutil.Cols{"agent_id": sharedAgent, "target_type": "workspace", "target_id": ws}, "agent_id=$1", sharedAgent)
	archived := fx.Agent(t, "Archived", runtime, testutil.Cols{"archived_at": testutil.Raw("now()")})
	squad := fx.Squad(t, "Archived", agent, testutil.Cols{"archived_at": testutil.Raw("now()")})
	closed := fx.Project(t, "Archived", testutil.Cols{"archived_at": testutil.Raw("now()")})
	hidden := fx.Project(t, "Hidden", testutil.Cols{"visibility": "private"})
	restricted := fx.Project(t, "Bounded", testutil.Cols{"visibility": "private"})
	fx.InsertNoID(t, "project_member", testutil.Cols{"workspace_id": ws, "project_id": restricted, "user_id": testUserID}, "project_id=$1 AND user_id=$2", restricted, testUserID)
	hiddenIssue := fx.Issue(t, "Hidden", testutil.Cols{"project_id": hidden})
	parent := fx.Issue(t, "Parent", testutil.Cols{"project_id": restricted})
	attachment := func(id string) string {
		return fx.Insert(t, "attachment", testutil.Cols{"workspace_id": ws, "uploader_type": "member", "uploader_id": testUserID, "filename": "note.txt", "url": "/notes/" + uuid.NewString(), "content_type": "text/plain", "size_bytes": 4, "issue_id": id})
	}
	privateFile := attachment(hiddenIssue)
	visibleFile := attachment(parent)
	fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
	fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE agent_id IN (SELECT id FROM agent WHERE workspace_id=$1)", ws)
	type fields = map[string]any
	for _, tc := range []struct {
		name   string
		data   fields
		status int
	}{
		{"missing", fields{}, 400},
		{"runtime-only", fields{"agent_runtime_id": runtime}, 400},
		{"both", fields{"agent_id": agent, "squad_id": squad}, 400},
		{"blank", fields{"prompt": "   ", "agent_id": agent}, 400},
		{"priority", fields{"priority": "none", "agent_id": agent}, 400},
		{"date", fields{"agent_id": agent, "due_date": "2027-03-08T00:00:01Z"}, 400},
		{"missing-squad", fields{"squad_id": uuid.NewString()}, 404},
		{"archived-squad", fields{"squad_id": squad}, 400},
		{"archived-agent", fields{"agent_id": archived}, 400},
		{"absent-agent", fields{"agent_id": uuid.NewString()}, 400},
		{"private-agent", fields{"agent_id": privateAgent}, 403},
		{"basic-version", fields{"agent_id": agent}, 202},
		{"basic-with-fields", fields{"agent_id": agent, "due_date": "2027-05-20"}, 422},
		{"cloud", fields{"agent_id": cloudAgent, "priority": " HIGH ", "due_date": "2027-03-08T08:00:00+08:00"}, 202},
		{"cloud-attachment", fields{"agent_id": cloudAgent, "attachment_ids": []string{visibleFile}}, 422},
		{"attachment", fields{"agent_id": agent, "attachment_ids": []string{visibleFile, privateFile, visibleFile}}, 202},
		{"invalid-file", fields{"agent_id": agent, "attachment_ids": []string{"bad"}}, 400},
		{"archived-project", fields{"agent_id": agent, "project_id": closed}, 409},
		{"invisible-project", fields{"agent_id": agent, "project_id": hidden}, 400},
		{"invisible-parent", fields{"agent_id": agent, "parent_issue_id": hiddenIssue}, 400},
		{"owner-denied", fields{"agent_id": sharedAgent, "project_id": restricted}, 403},
		{"parent-owner-denied", fields{"agent_id": sharedAgent, "parent_issue_id": parent}, 403},
		{"project", fields{"agent_id": agent, "project_id": restricted, "parent_issue_id": parent}, 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := tc.data["prompt"]; !ok {
				tc.data["prompt"] = " Draft "
			}
			body, err := json.Marshal(tc.data)
			if err != nil {
				t.Fatal(err)
			}
			send := func(router http.Handler) map[string]any {
				t.Helper()
				scope := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-Workspace-ID", ws)
					router.ServeHTTP(w, r)
				})
				out := authenticatedRequest(scope, http.MethodPost, "/api/issues/quick-create", testToken, string(body))
				var response map[string]any
				if err := json.Unmarshal(out.Body.Bytes(), &response); err != nil {
					t.Fatal(err)
				}
				if out.Code != tc.status {
					t.Errorf("HTTP %d want %d (%v, %v)", out.Code, tc.status, response["code"], response["error"])
				}
				if out.Code == 202 {
					id, ok := response["task_id"].(string)
					if !ok || uuid.Validate(id) != nil || len(response) != 1 {
						t.Fatal("missing accepted task")
					}
					var context map[string]any
					fx.QueryRow(t, `SELECT context FROM agent_task_queue WHERE id=$1 AND priority=3 AND originator_user_id=$2
       AND accountable_user_id=$2 AND status='queued' AND originator_source='direct_human'`, id, testUserID).Scan(&context)
					return context
				}
				return response
			}
			count := func() int {
				return fx.Count(t, "SELECT count(*) FROM agent_task_queue q JOIN agent a ON a.id=q.agent_id WHERE a.workspace_id=$1", ws)
			}
			before := count()
			want := send(original)
			if got := send(direct); !reflect.DeepEqual(got, want) {
				t.Errorf("quick-create mismatch: got %v, Go %v", got, want)
			}
			delta := 0
			if tc.status == 202 {
				delta = 2
			}
			if count() != before+delta {
				t.Errorf("task count changed unexpectedly")
			}
		})
	}
}
