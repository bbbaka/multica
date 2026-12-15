package daemon

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// Connect only the daemon's control transport. The scheduler, CLI discovery and
// provider execution loop must stay stopped for this synthetic workload.
func TestJavaServerWebSocketClient(t *testing.T) {
	raw := os.Getenv("MULTICA_TEST_JAVA_PORT")
	if raw == "" {
		t.Skip("requires a local Java backend and matching DATABASE_URL")
	}
	port, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || port == 0 {
		t.Fatal("invalid loopback test port")
	}
	if os.Getenv("DATABASE_URL") == "" {
		t.Fatal("DATABASE_URL must point to the same test database as the server")
	}
	pool, err := pgxpool.New(t.Context(), os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	t.Cleanup(pool.Close)
	fx := testutil.New(pool, "", "")
	fx.UserID = fx.User(t, "Synthetic worker", uuid.NewString()+"@example.test")
	fx.WorkspaceID = fx.Workspace(t, "Synthetic workspace", "ws-"+uuid.NewString(), testutil.Cols{"issue_prefix": "RT"})
	fx.Member(t, fx.WorkspaceID, fx.UserID, "owner")
	host := "ws-" + uuid.NewString()
	token, err := auth.GenerateDaemonToken()
	if err != nil {
		t.Fatal(err)
	}
	fx.Insert(t, "daemon_token", testutil.Cols{"workspace_id": fx.WorkspaceID, "owner_id": fx.UserID,
		"daemon_id": host, "token_hash": auth.HashToken(token), "expires_at": time.Now().Add(time.Hour)})
	var runtimeIDs []string
	var taskIDs []string
	for _, provider := range []string{"codex", "claude"} {
		rt := fx.Runtime(t, "Synthetic "+provider, testutil.Cols{"runtime_mode": "local", "provider": provider, "daemon_id": host,
			"status": "offline", "last_seen_at": testutil.Raw("now()-interval '5 minutes'")})
		agent := fx.Agent(t, "Synthetic "+provider, rt, testutil.Cols{"runtime_mode": "local", "instructions": strings.Repeat("Only simulated work. ", 4000)})
		issue := fx.Issue(t, "WebSocket compatibility", testutil.Cols{"assignee_type": "agent", "assignee_id": agent})
		task := fx.Task(t, agent, testutil.Cols{"runtime_id": rt, "issue_id": issue, "max_attempts": 1,
			"originator_user_id": fx.UserID, "accountable_user_id": fx.UserID, "originator_source": "direct_human"})
		fx.Cleanup(t, "DELETE FROM task_token WHERE task_id=$1", task)
		fx.Cleanup(t, "DELETE FROM task_supplement_capability WHERE task_id=$1", task)
		fx.Cleanup(t, "DELETE FROM comment WHERE issue_id=$1", issue)
		runtimeIDs = append(runtimeIDs, rt)
		taskIDs = append(taskIDs, task)
	}
	d := New(Config{ServerBaseURL: "http://127.0.0.1:" + strconv.Itoa(int(port)), HeartbeatInterval: time.Second,
		WorkspacesRoot: t.TempDir()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetClientToken(token)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		_, _ = d.runTaskWakeupConnection(ctx, runtimeIDs, make(chan taskWakeup, 8), make(chan struct{}))
	}()
	defer func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(30 * time.Second):
			t.Error("daemon connection did not stop")
		}
		d.client.CloseIdleConnections()
	}()
	ready := func() bool {
		return d.wsRPC.supportsRPCV1() && d.wsRPC.supportsTaskTerminalHints() &&
			d.wsHeartbeatRecentlyAcked(runtimeIDs[0]) && d.wsHeartbeatRecentlyAcked(runtimeIDs[1])
	}
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for !ready() {
		select {
		case <-deadline.C:
			t.Fatal("multi-runtime heartbeat negotiation timed out")
		case <-stopped:
			t.Fatal("control connection closed before heartbeat negotiation")
		case <-poll.C:
		}
	}
	var online int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM agent_runtime WHERE id=ANY($1::uuid[]) AND status='online'", runtimeIDs).Scan(&online); err != nil || online != 2 {
		t.Fatalf("heartbeat restored %d runtimes, want two", online)
	}
	result, err := d.claimTasksWSFirst(ctx, host, runtimeIDs, 2, runtimeIDs...)
	if err != nil {
		t.Fatalf("WebSocket claim failed: %v", err)
	}
	if !result.ClaimedOverWS || len(result.Tasks) != 2 {
		t.Fatalf("expected two WebSocket claims, got %d (over WS: %t)", len(result.Tasks), result.ClaimedOverWS)
	}
	if result.ForceRecheckedRuntimeIDs == nil || len(*result.ForceRecheckedRuntimeIDs) != 2 {
		t.Fatal("batch did not acknowledge both rechecks")
	}
	for _, task := range result.Tasks {
		if task.ID != taskIDs[0] && task.ID != taskIDs[1] {
			t.Fatal("unexpected task")
		}
		if task.Agent == nil || len(task.Agent.Instructions) < 65536 || !task.StartClaimSupported {
			t.Fatal("incomplete task payload")
		}
		if _, err := taskScopedAuthToken(*task); err != nil {
			t.Fatal("invalid task-scoped authorization")
		}
		negotiated, err := d.client.StartTask(ctx, *task, protocol.DaemonCapabilityTaskSupplementV1)
		if err != nil || !negotiated {
			t.Fatalf("HTTP start for WebSocket claim: %v", err)
		}
		terminal, unsub := d.taskTerminalSignals.subscribe(task.ID)
		if err := d.client.FailTask(ctx, task.ID, "Synthetic failure", "", "", "", "iteration_limit", false, "", ""); err != nil {
			unsub()
			t.Fatalf("HTTP terminal report: %v", err)
		}
		select {
		case <-terminal:
		case <-stopped:
			t.Fatal("WebSocket closed before terminal acknowledgement")
		case <-time.After(time.Minute):
			t.Fatal("terminal notification missing")
		}
		unsub()
	}
	foreign := fx.Runtime(t, "Unrelated runtime", testutil.Cols{"daemon_id": uuid.NewString(), "runtime_mode": "local"})
	another := fx.Agent(t, "Other fixture agent", foreign, testutil.Cols{"runtime_mode": "local"})
	chat := fx.ChatSession(t, another)
	private := uuid.NewString()
	fx.Task(t, another, testutil.Cols{"id": private, "runtime_id": foreign, "chat_session_id": chat, "chat_input_task_id": private,
		"originator_user_id": fx.UserID, "accountable_user_id": fx.UserID, "originator_source": "direct_human"})
	fx.Insert(t, "chat_message", testutil.Cols{"role": "user", "task_id": private, "chat_session_id": chat, "content": "Private fixture input"})
	fx.Cleanup(t, "DELETE FROM task_token WHERE task_id=$1", private)
	rejected, _ := d.claimTasksWSFirst(ctx, host, []string{foreign}, 1, foreign)
	var remained bool
	if err := pool.QueryRow(ctx, "SELECT status='queued' AND NOT EXISTS(SELECT FROM task_token WHERE task_id=$1) FROM agent_task_queue WHERE id=$1", private).Scan(&remained); err != nil || !remained || len(rejected.Tasks) > 0 {
		t.Fatal("a different daemon's task was claimed or its message exposed")
	}
	if !ready() {
		t.Fatal("heartbeat negotiation lost while delivering claims")
	}
}
