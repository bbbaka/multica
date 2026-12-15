package main

import (
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/daemon"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// Exercise the actual daemon codecs and claim generation checks. The test submits
// synthetic progress and messages directly, without invoking a provider or CLI.
func TestJavaDaemonLiveClient(t *testing.T) {
	raw := os.Getenv("MULTICA_TEST_JAVA_PORT")
	if raw == "" {
		t.Skip("requires the Java backend")
	}
	port, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || port == 0 {
		t.Fatal("invalid loopback test port")
	}
	client := daemon.NewClient("http://127.0.0.1:" + strconv.Itoa(int(port)))
	defer client.CloseIdleConnections()
	client.SetVersion("1.0.0")
	ctx := t.Context()
	fx := workspaceFixture(t)
	host := "fixture-" + uuid.NewString()
	token, err := auth.GenerateDaemonToken()
	if err != nil {
		t.Fatal(err)
	}
	fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": testWorkspaceID, "owner_id": testUserID,
		"daemon_id": host, "token_hash": auth.HashToken(token), "expires_at": time.Now().Add(time.Hour)})
	fx.Cleanup(t, "DELETE FROM agent_runtime WHERE workspace_id=$1 AND daemon_id=$2", testWorkspaceID, host)
	client.SetToken(token)
	registration, err := client.Register(ctx, map[string]any{"workspace_id": testWorkspaceID,
		"daemon_id": host, "device_name": "Go daemon fixture", "runtimes": []map[string]any{
			{"name": "Codex fixture", "type": "codex", "status": "online", "version": "1.0.0"},
			{"name": "Claude fixture", "type": "claude", "status": "online", "version": "1.0.0"},
		}})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if len(registration.Runtimes) != 2 {
		t.Fatalf("registered %d runtimes", len(registration.Runtimes))
	}
	byProvider := map[string]string{}
	for _, rt := range registration.Runtimes {
		if _, err := uuid.Parse(rt.ID); err != nil || rt.Status != "online" {
			t.Fatal("invalid runtime registration")
		}
		byProvider[rt.Provider] = rt.ID
		ack, err := client.SendHeartbeat(ctx, rt.ID)
		if err != nil || ack.Status != "ok" || ack.RuntimeGone {
			t.Fatalf("heartbeat: %v", err)
		}
	}
	rt, other := byProvider["codex"], byProvider["claude"]
	if rt == "" || other == "" {
		t.Fatal("missing registered provider")
	}
	ids := []string{rt, other}
	check := func(label string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	}
	status := func(task, want string) {
		t.Helper()
		got, err := client.GetTaskStatus(ctx, task)
		check("status", err)
		if got != want {
			t.Fatalf("task status = %q, want %q", got, want)
		}
	}
	count := func(sql string, args ...any) int {
		t.Helper()
		var got int
		check("query", testPool.QueryRow(ctx, sql, args...).Scan(&got))
		return got
	}
	queue := func(agent, runtime string) (string, string) {
		issue := fx.Issue(t, "Synthetic daemon run", testutil.Cols{"status": "in_progress", "assignee_type": "agent", "assignee_id": agent})
		fx.Cleanup(t, "DELETE FROM comment WHERE issue_id=$1", issue)
		fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE issue_id=$1", issue)
		task := fx.Task(t, agent, testutil.Cols{"runtime_id": runtime, "issue_id": issue,
			"originator_user_id": testUserID, "accountable_user_id": testUserID, "originator_source": "direct_human", "max_attempts": 1})
		fx.Cleanup(t, "DELETE FROM task_message WHERE task_id=$1", task)
		fx.Cleanup(t, "DELETE FROM task_supplement_capability WHERE task_id=$1", task)
		fx.Cleanup(t, "DELETE FROM task_token WHERE task_id=$1", task)
		return task, issue
	}
	a := fx.Agent(t, "First worker", rt, testutil.Cols{"runtime_mode": "local"})
	b := fx.Agent(t, "Second worker", other, testutil.Cols{"runtime_mode": "local"})
	first, issue := queue(a, rt)
	trigger := fx.Comment(t, issue, "Original instructions")
	fx.Exec(t, "UPDATE agent_task_queue SET trigger_comment_id=$1 WHERE id=$2", trigger, first)
	second, _ := queue(b, other)
	tasks, err := client.ClaimTasks(ctx, host, ids, 2)
	check("batch claim", err)
	if len(tasks) != 2 {
		t.Fatalf("claimed %d, expected both runtimes", len(tasks))
	}
	claimed := map[string]*daemon.Task{}
	for _, task := range tasks {
		if task.Agent == nil || task.Agent.ID != task.AgentID || task.WorkspaceID != testWorkspaceID ||
			task.RuntimeID == "" || task.WorkspaceSlug == "" || task.IssueIdentifier == "" || !strings.HasPrefix(task.AuthToken, "mat_") {
			t.Fatal("claim missing agent, workspace, issue, runtime or task authorization")
		}
		if !task.StartClaimSupported || !task.LeaderRoleResolved || !task.DocsEnabled || task.DispatchedAt == "" {
			t.Fatal("missing claim generation or role and docs capabilities")
		}
		claimed[task.ID] = task
	}
	if claimed[first] == nil || claimed[second] == nil {
		t.Fatal("unexpected claimed tasks")
	}
	if claimed[first].TriggerCommentID != trigger || claimed[first].TriggerThreadID != trigger ||
		claimed[first].TriggerAuthorType != "member" || claimed[first].TriggerAuthorName == "" || claimed[first].TriggerCommentContent != "Original instructions" {
		t.Fatal("trigger message or author metadata lost")
	}
	backend := nativeJava(t)
	for _, body := range []string{`{"runtime_id":"` + rt + `"}`, `{"dispatched_at":"` + claimed[first].DispatchedAt + `"}`,
		`{"runtime_id":"` + rt + `","dispatched_at":"2026-01-01T00:00:00.123456789Z"}`} {
		if rec := authenticatedRequest(backend, "POST", "/api/daemon/tasks/"+first+"/start", token, body); rec.Code != 400 {
			t.Fatalf("invalid generation returned %d", rec.Code)
		}
	}
	check("prepare lease", client.ExtendTaskPrepareLease(ctx, rt, first))
	stale := *claimed[first]
	stale.DispatchedAt = time.Unix(1, 0).UTC().Format(time.RFC3339Nano)
	if _, err := client.StartTask(ctx, stale); err == nil {
		t.Fatal("stale dispatch accepted")
	}
	status(first, "dispatched")
	for range 2 {
		ok, err := client.StartTask(ctx, *claimed[first], protocol.DaemonCapabilityTaskSupplementV1)
		check("start or replay", err)
		if !ok {
			t.Fatal("failed to negotiate task supplements")
		}
	}
	status(first, "running")
	comment := fx.Comment(t, issue, "Follow-up input")
	fx.InsertNoID(t, "task_supplement", testutil.Cols{"task_id": first, "workspace_id": testWorkspaceID,
		"issue_id": issue, "comment_id": comment, "author_id": testUserID, "client_request_id": uuid.NewString(),
		"status": "pending"}, "task_id=$1", first)
	supplement, err := client.ClaimTaskSupplement(ctx, first)
	check("supplement claim", err)
	if supplement == nil || supplement.CommentID != comment || supplement.Content != "Follow-up input" ||
		supplement.AuthorName == "" || supplement.AuthorType != "member" {
		t.Fatal("incorrect supplement")
	}
	check("supplement receipt", client.AckTaskSupplement(ctx, first, comment, true, ""))
	if count("SELECT count(*) FROM task_supplement WHERE task_id=$1 AND status='delivered'", first) != 1 {
		t.Fatal("receipt missing")
	}
	check("progress", client.ReportProgress(ctx, first, "Testing", 1, 2))
	check("message", client.ReportTaskMessages(ctx, first, []daemon.TaskMessageData{{Seq: 1, Type: "text", Content: "Completed", CreatedAt: time.Now()}}))
	if count("SELECT count(*) FROM task_message WHERE task_id=$1 AND seq=1", first) != 1 {
		t.Fatal("message missing")
	}
	check("complete", client.CompleteTask(ctx, first, "Completed", "", "", "", false, "", ""))
	status(first, "completed")
	if count("SELECT count(*) FROM task_token WHERE task_id=$1", first) != 0 {
		t.Fatal("task authorization survived completion")
	}
	_, err = client.StartTask(ctx, *claimed[second])
	check("start second", err)
	check("fail", client.FailTask(ctx, second, "Turn failed", "", "", "", "iteration_limit", false, "", ""))
	status(second, "failed")
	if count("SELECT count(*) FROM task_token WHERE task_id=$1", second) != 0 {
		t.Fatal("task authorization survived failure")
	}
	orphan, _ := queue(a, rt)
	next, err := client.ClaimTask(ctx, rt)
	check("single claim", err)
	if next == nil || next.ID != orphan {
		t.Fatal("single claim did not return the orphan fixture")
	}
	_, err = client.StartTask(ctx, *next)
	check("start orphan", err)
	check("recover orphan", client.RecoverOrphans(ctx, rt))
	check("replay recovery", client.RecoverOrphans(ctx, rt))
	status(orphan, "failed")
	if count("SELECT count(*) FROM agent_task_queue WHERE id=$1 AND failure_reason='runtime_recovery'", orphan) != 1 {
		t.Fatal("orphan reason missing")
	}
	// Direct chat input can contain multiple original messages and uploaded files. The
	// daemon only lets verified member-authored text invoke a local skill.
	chat := fx.ChatSession(t, a, testutil.Cols{"title": "Fixture chat"})
	taskWith := func(extra testutil.Cols) string {
		t.Helper()
		extra["runtime_id"] = rt
		extra["originator_user_id"] = testUserID
		extra["accountable_user_id"] = testUserID
		extra["originator_source"] = "direct_human"
		extra["max_attempts"] = 1
		task := fx.Task(t, a, extra)
		fx.Cleanup(t, "DELETE FROM task_token WHERE task_id=$1", task)
		fx.Cleanup(t, "DELETE FROM task_supplement_capability WHERE task_id=$1", task)
		fx.Cleanup(t, "DELETE FROM chat_message WHERE task_id=$1", task)
		return task
	}
	pending := func(task string) {
		t.Helper()
		rec := authenticatedRead(backend, "/api/daemon/runtimes/"+rt+"/tasks/pending", token)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), task) {
			t.Fatalf("pending task unavailable (%d)", rec.Code)
		}
		for _, secret := range []string{"\"agent\":", "\"context\":", "\"auth_token\":", "\"chat_message\":", "private synthetic", "quick_create_prompt", "quick_create_source_context"} {
			if strings.Contains(rec.Body.String(), secret) {
				t.Fatal("pending list exposed claim-only data")
			}
		}
	}
	input := uuid.NewString()
	taskWith(testutil.Cols{"id": input, "chat_session_id": chat, "chat_input_task_id": input,
		"context": `{"chat_input_actor_type":"member"}`})
	msg := fx.Insert(t, "chat_message", testutil.Cols{"chat_session_id": chat, "task_id": input,
		"role": "user", "content": "private synthetic text", "created_at": testutil.Raw("now() - interval '1 minute'")})
	fx.Insert(t, "chat_message", testutil.Cols{"chat_session_id": chat, "task_id": input,
		"role": "user", "content": "external note", "channel_ingested": true})
	attachment := fx.Insert(t, "attachment", testutil.Cols{"workspace_id": testWorkspaceID,
		"chat_session_id": chat, "chat_message_id": msg, "uploader_type": "member", "uploader_id": testUserID,
		"filename": "example.txt", "content_type": "text/plain", "size_bytes": 12, "url": "fixture://attachment"})
	pending(input)
	claim, err := client.ClaimTask(ctx, rt)
	check("chat claim", err)
	if claim == nil || claim.ID != input || claim.ChatMessage != "private synthetic text\n\nexternal note" ||
		claim.ChatSkillMessage == nil || *claim.ChatSkillMessage != "private synthetic text" ||
		len(claim.ChatMessageAttachments) != 1 || claim.ChatMessageAttachments[0].ID != attachment ||
		claim.ChatMessageAttachments[0].Filename != "example.txt" || claim.ChatMessageAttachments[0].ContentType != "text/plain" {
		t.Fatal("chat claim lost messages, origin or attachment metadata")
	}
	_, err = client.StartTask(ctx, *claim)
	check("chat start", err)
	check("chat complete", client.CompleteTask(ctx, input, "Received", "", "provider-session", "fixture", false, "", ""))
	if count("SELECT count(*) FROM chat_message WHERE task_id=$1 AND role='assistant' AND content='Received'", input) != 1 {
		t.Fatal("missing assistant reply")
	}

	project := fx.Project(t, "Fixture project")
	fx.Insert(t, "project_resource", testutil.Cols{"workspace_id": testWorkspaceID, "project_id": project, "resource_type": "github_repo",
		"resource_ref": `{"url":"https://example.test/repo","ref":" main ","sparse_paths":["src","src"]}`})
	source := uuid.NewString()
	context, err := json.Marshal(map[string]any{"type": "quick_create", "workspace_id": testWorkspaceID, "requester_id": testUserID,
		"prompt": "private synthetic prompt", "source_context_id": source, "project_id": project,
		"priority": "high", "due_date": "2027-01-01", "attachment_ids": []string{attachment}})
	check("quick create context", err)
	quick := taskWith(testutil.Cols{"context": string(context)})
	fx.Insert(t, "issue_source_context", testutil.Cols{"id": source, "workspace_id": testWorkspaceID, "origin_task_id": quick,
		"source_issue_id": issue, "anchor_comment_id": trigger, "captured_by_user_id": testUserID, "snapshot_version": 1,
		"snapshot": `{"text":"private synthetic snapshot"}`, "capture_digest": "fixture-digest", "state": "pending"})
	pending(quick)
	claim, err = client.ClaimTask(ctx, rt)
	check("quick create claim", err)
	var snapshot struct{ Text string }
	if claim == nil || claim.ID != quick || claim.QuickCreatePrompt != "private synthetic prompt" ||
		claim.QuickCreatePriority != "high" || claim.QuickCreateDueDate != "2027-01-01" ||
		len(claim.QuickCreateAttachmentIDs) != 1 || claim.QuickCreateAttachmentIDs[0] != attachment ||
		claim.ProjectID != project || len(claim.Repos) != 1 || claim.Repos[0].Ref != "main" || len(claim.Repos[0].SparsePaths) != 1 ||
		json.Unmarshal(claim.QuickCreateSourceContext, &snapshot) != nil || snapshot.Text != "private synthetic snapshot" {
		t.Fatal("quick create did not hydrate the pending capture and project")
	}
	_, err = client.StartTask(ctx, *claim)
	check("quick create start", err)
	check("quick create complete", client.CompleteTask(ctx, quick, "Created", "", "", "", false, "", ""))
	staleCapture := taskWith(testutil.Cols{"context": string(context)})
	claim, _ = client.ClaimTask(ctx, rt)
	if claim != nil || count("SELECT count(*) FROM task_token WHERE task_id=$1", staleCapture) != 0 ||
		count("SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='failed' AND failure_reason='agent_error.unknown'", staleCapture) != 1 {
		t.Fatal("another task was allowed to reuse the original capture")
	}

	// A check-in is an acknowledgement, even when the provider returns text.
	// A subsequent turn must still retain its own input and its file-only reply.
	wakeTask := uuid.NewString()
	taskWith(testutil.Cols{"id": wakeTask, "chat_session_id": chat, "chat_input_task_id": wakeTask,
		"context": `{"chat_input_actor_type":"system"}`})
	wake := fx.Insert(t, "chat_wakeup", testutil.Cols{"id": uuid.NewString(), "workspace_id": testWorkspaceID,
		"chat_session_id": chat, "agent_id": a, "requester_id": testUserID, "title": "Inspect", "instruction": "Check",
		"kind": "check", "status": "active", "interval_seconds": 600, "next_eval_at": time.Now().Add(time.Hour),
		"expires_at": time.Now().Add(2 * time.Hour), "last_task_id": wakeTask})
	fx.Insert(t, "chat_message", testutil.Cols{"chat_session_id": chat, "task_id": wakeTask, "role": "user",
		"content": "private synthetic wakeup", "message_kind": "wakeup", "wakeup_id": wake, "channel_ingested": true})
	pending(wakeTask)
	claim, err = client.ClaimTask(ctx, rt)
	check("wakeup claim", err)
	if claim == nil || claim.ID != wakeTask || claim.ChatMessage != "private synthetic wakeup" ||
		claim.ChatSkillMessage == nil || *claim.ChatSkillMessage != "" || claim.PriorSessionID != "provider-session" {
		t.Fatal("wakeup lost the original input or provider session")
	}
	_, err = client.StartTask(ctx, *claim)
	check("wakeup start", err)
	checkin := authenticatedRequest(backend, "POST", "/api/chat/wakeups/"+wake+"/checkin", claim.AuthToken, `{"note":"Nothing has changed"}`)
	if checkin.Code != 200 {
		t.Fatalf("check-in failed with %d", checkin.Code)
	}
	check("silent wakeup", client.CompleteTask(ctx, wakeTask, "This acknowledgement must stay hidden", "", "", "", false, "", ""))
	if count("SELECT count(*) FROM chat_message WHERE task_id=$1", wakeTask) != 0 ||
		count("SELECT count(*) FROM chat_message WHERE id=$1", msg) != 1 ||
		count("SELECT count(*) FROM chat_wakeup WHERE id=$1 AND last_checkin_task_id=$2", wake, wakeTask) != 1 {
		t.Fatal("check-in left a transcript trace or changed another turn")
	}
	fileTask := uuid.NewString()
	taskWith(testutil.Cols{"id": fileTask, "chat_session_id": chat, "chat_input_task_id": fileTask})
	fx.Insert(t, "chat_message", testutil.Cols{"chat_session_id": chat, "task_id": fileTask, "role": "user", "content": "Return a file"})
	claim, err = client.ClaimTask(ctx, rt)
	check("file claim", err)
	if claim == nil || claim.ID != fileTask || claim.ChatMessage != "Return a file" {
		t.Fatal("file task input missing")
	}
	_, err = client.StartTask(ctx, *claim)
	check("file start", err)
	file := fx.Insert(t, "attachment", testutil.Cols{"workspace_id": testWorkspaceID, "task_id": fileTask,
		"uploader_type": "agent", "uploader_id": a, "filename": "reply.txt", "content_type": "text/plain",
		"size_bytes": 42, "url": "fixture://reply"})
	check("file completion", client.CompleteTask(ctx, fileTask, "", "", "", "", false, "", ""))
	if count("SELECT count(*) FROM attachment a JOIN chat_message m ON a.chat_message_id=m.id WHERE a.id=$1 AND m.role='assistant' AND m.task_id=$2 AND m.message_kind='message' AND m.content=''", file, fileTask) != 1 {
		t.Fatal("file-only reply failed to bind to the turn")
	}
	foreign := fx.Runtime(t, "Another daemon", testutil.Cols{"daemon_id": uuid.NewString()})
	if err := client.Deregister(ctx, []string{rt, "invalid"}, nil); err == nil {
		t.Fatal("accepted malformed deregistration")
	}
	if count("SELECT count(*) FROM agent_runtime WHERE id=$1 AND status='online'", rt) != 1 {
		t.Fatal("partial write on malformed batch")
	}
	check("deregister", client.Deregister(ctx, append(ids, foreign, uuid.NewString()), map[string]daemon.RuntimeOfflineReason{
		rt: {Code: "exec_format", Detail: "Fixture runtime stopped", Installing: true}}))
	if count("SELECT count(*) FROM agent_runtime WHERE id=ANY($1::uuid[]) AND status='offline'", ids) != 2 ||
		count("SELECT count(*) FROM agent_runtime WHERE id=$1 AND metadata->'offline_reason'->>'code'='exec_format'", rt) != 1 ||
		count("SELECT count(*) FROM agent_runtime WHERE id=$1 AND status='online'", foreign) != 1 {
		t.Fatal("batch deregistration lost its reason or crossed daemon scope")
	}
}
