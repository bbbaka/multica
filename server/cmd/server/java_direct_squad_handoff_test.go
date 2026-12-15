package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func compareDirectSquadHandoff(t *testing.T, original, direct http.Handler) {
	type handoffEntry struct {
		ActorID string            `json:"actor_id"`
		Kind    string            `json:"kind"`
		ToType  string            `json:"to_type"`
		ToID    string            `json:"to_id"`
		Round   string            `json:"round,omitempty"`
		Reason  string            `json:"reason,omitempty"`
		Extra   map[string]string `json:"-"`
	}
	type backendSnapshot struct {
		DispatchOutcomes   []map[string]any
		DispatchHandoffs   []handoffEntry
		RoundPreviewAgents []string
		RoundPreviewBlocks []map[string]any
		RoundOutcomes      []map[string]any
		RoundHandoffs      []handoffEntry
		DailyPreviewAgents []string
		DailyPreviewBlocks []map[string]any
		DailyOutcomes      []map[string]any
		DailyHandoffs      []handoffEntry
		HumanQueued        int
		HumanHandoffs      []handoffEntry
		PlainLeaderQueued  int
		PlainHandoffs      []handoffEntry
		RefusedOutcomes    []map[string]any
		RefusedLeaderQueue int
		RefusedHandoffs    []handoffEntry
		FirstExecutedSet   bool
		FirstExecutedFixed bool
	}

	runAgainst := func(t *testing.T, name string, router http.Handler) backendSnapshot {
		t.Helper()
		ws := workspaceFixture(t).Workspace(t, "Direct Handoff "+name, "direct-handoff-"+uuid.NewString())
		fx := testutil.New(testPool, ws, testUserID)
		fx.Member(t, ws, testUserID, "owner")

		daemonToken, err := auth.GenerateDaemonToken()
		if err != nil {
			t.Fatal(err)
		}
		daemonHost := "direct-daemon-" + uuid.NewString()
		fx.Insert(t, "daemon_token", testutil.Cols{
			"workspace_id": ws,
			"owner_id":     testUserID,
			"daemon_id":    daemonHost,
			"token_hash":   auth.HashToken(daemonToken),
			"expires_at":   time.Now().Add(time.Hour),
		})
		rt := fx.Runtime(t, "Direct runtime", testutil.Cols{
			"runtime_mode": "local",
			"daemon_id":    daemonHost,
			"provider":     "codex",
			"status":       "online",
			"owner_id":     testUserID,
		})
		leader := fx.Agent(t, "Leader", rt, testutil.Cols{"owner_id": testUserID})
		workerA := fx.Agent(t, "WorkerA", rt, testutil.Cols{"owner_id": testUserID})
		workerB := fx.Agent(t, "WorkerB", rt, testutil.Cols{"owner_id": testUserID})

		squad := fx.Squad(t, "Direct Team", leader, testutil.Cols{"handoff_mode": "direct"})
		fx.SquadMember(t, squad, "agent", leader)
		fx.SquadMember(t, squad, "agent", workerA)
		fx.SquadMember(t, squad, "agent", workerB)

		fx.Cleanup(t, "DELETE FROM task_token WHERE workspace_id=$1", ws)
		fx.Cleanup(t, "DELETE FROM search_index_change WHERE workspace_id=$1", ws)
		fx.Cleanup(t, "DELETE FROM inbox_item WHERE workspace_id=$1", ws)
		fx.Cleanup(t, "DELETE FROM issue_notify_cursor WHERE workspace_id=$1", ws)
		fx.Cleanup(t, "DELETE FROM issue_subscriber WHERE issue_id IN (SELECT id FROM issue WHERE workspace_id=$1)", ws)
		fx.Cleanup(t, "DELETE FROM activity_log WHERE workspace_id=$1", ws)
		fx.Cleanup(t, "DELETE FROM comment WHERE workspace_id=$1", ws)
		fx.Cleanup(t, "DELETE FROM agent_task_queue WHERE agent_id IN ($1, $2, $3)", leader, workerA, workerB)

		mintRunningTask := func(issueID, agentID string, isLeader bool) (string, string) {
			cols := testutil.Cols{
				"issue_id":            issueID,
				"runtime_id":          rt,
				"status":              "running",
				"started_at":          time.Now().UTC(),
				"dispatched_at":       time.Now().UTC(),
				"originator_user_id":  testUserID,
				"accountable_user_id": testUserID,
				"originator_source":   "direct_human",
				"is_leader_task":      isLeader,
			}
			if isLeader {
				cols["squad_id"] = squad
			}
			taskID := fx.Task(t, agentID, cols)
			tok, err := auth.GenerateAgentTaskToken()
			if err != nil {
				t.Fatal(err)
			}
			fx.Insert(t, "task_token", testutil.Cols{
				"token_hash":   auth.HashToken(tok),
				"task_id":      taskID,
				"agent_id":     agentID,
				"workspace_id": ws,
				"user_id":      testUserID,
				"expires_at":   time.Now().Add(time.Hour),
			})
			return taskID, tok
		}

		agentCall := func(method, path, taskToken string, body map[string]any) *httptest.ResponseRecorder {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(method, path, strings.NewReader(string(raw)))
			req.Header.Set("Authorization", "Bearer "+taskToken)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Workspace-ID", ws)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			return rec
		}

		daemonCall := func(method, path string, body map[string]any) *httptest.ResponseRecorder {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(method, path, strings.NewReader(string(raw)))
			req.Header.Set("Authorization", "Bearer "+daemonToken)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			return rec
		}

		roleMap := map[string]string{
			leader:     "leader",
			workerA:    "workerA",
			workerB:    "workerB",
			testUserID: "owner",
		}
		normalizeID := func(id string) string {
			if label, ok := roleMap[id]; ok {
				return label
			}
			return "other"
		}
		normalizeOutcomes := func(items []map[string]any) []map[string]any {
			if len(items) == 0 {
				return nil
			}
			out := make([]map[string]any, 0, len(items))
			for _, item := range items {
				cp := map[string]any{}
				for k, v := range item {
					if k == "target_id" {
						if s, ok := v.(string); ok {
							cp[k] = normalizeID(s)
							continue
						}
					}
					cp[k] = v
				}
				out = append(out, cp)
			}
			return out
		}
		readHandoffs := func(issueID string) []handoffEntry {
			rows, err := testPool.Query(t.Context(), `
				SELECT actor_id::text, details
				FROM activity_log
				WHERE issue_id = $1 AND action = 'squad_handoff'
				ORDER BY created_at ASC, id ASC
			`, issueID)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var list []handoffEntry
			for rows.Next() {
				var actorID string
				var raw []byte
				if err := rows.Scan(&actorID, &raw); err != nil {
					t.Fatal(err)
				}
				var d map[string]string
				if err := json.Unmarshal(raw, &d); err != nil {
					t.Fatal(err)
				}
				list = append(list, handoffEntry{
					ActorID: normalizeID(actorID),
					Kind:    d["kind"],
					ToType:  d["to_type"],
					ToID:    normalizeID(d["to_id"]),
					Round:   d["round"],
					Reason:  d["reason"],
				})
			}
			return list
		}
		postComment := func(issueID, tok, content string) []map[string]any {
			res := agentCall(http.MethodPost, "/api/issues/"+issueID+"/comments", tok, map[string]any{"content": content})
			if res.Code != http.StatusCreated {
				t.Fatalf("%s comment failed (%d): %s", name, res.Code, res.Body.String())
			}
			var body struct {
				TriggerOutcomes []map[string]any `json:"trigger_outcomes"`
			}
			if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			return normalizeOutcomes(body.TriggerOutcomes)
		}
		previewComment := func(issueID, tok, content string) ([]string, []map[string]any) {
			res := agentCall(http.MethodPost, "/api/issues/"+issueID+"/comments/trigger-preview", tok, map[string]any{"content": content})
			if res.Code != http.StatusOK {
				t.Fatalf("%s preview failed (%d): %s", name, res.Code, res.Body.String())
			}
			var body struct {
				Agents []struct {
					ID     string `json:"id"`
					Source string `json:"source"`
				} `json:"agents"`
				Blocked []map[string]any `json:"blocked"`
			}
			if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			var agents []string
			for _, a := range body.Agents {
				agents = append(agents, normalizeID(a.ID)+":"+a.Source)
			}
			return agents, normalizeOutcomes(body.Blocked)
		}

		var snap backendSnapshot

		// 1 & 2: Leader dispatch -> 3 rounds of A<->B direct member handoffs -> round 4 guard redirect to leader.
		issueRound := fx.Issue(t, "Direct rounds", testutil.Cols{"status": "in_progress", "assignee_type": "squad", "assignee_id": squad})
		_, leaderTok := mintRunningTask(issueRound, leader, true)
		snap.DispatchOutcomes = postComment(issueRound, leaderTok, fmt.Sprintf("Take step 1 [@WorkerA](mention://agent/%s)", workerA))
		fx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE issue_id=$1", issueRound)
		snap.DispatchHandoffs = readHandoffs(issueRound)

		for r := 1; r <= 3; r++ {
			_, tokA := mintRunningTask(issueRound, workerA, false)
			postComment(issueRound, tokA, fmt.Sprintf("Round %d to B [@WorkerB](mention://agent/%s)", r, workerB))
			if got := fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND status='queued'", issueRound, leader); got != 0 {
				t.Fatalf("%s round %d unexpectedly woke leader (%d)", name, r, got)
			}
			fx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE issue_id=$1", issueRound)

			_, tokB := mintRunningTask(issueRound, workerB, false)
			postComment(issueRound, tokB, fmt.Sprintf("Round %d back to A [@WorkerA](mention://agent/%s)", r, workerA))
			fx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE issue_id=$1", issueRound)
		}

		_, tokA4 := mintRunningTask(issueRound, workerA, false)
		snap.RoundPreviewAgents, snap.RoundPreviewBlocks = previewComment(issueRound, tokA4, fmt.Sprintf("Round 4 [@WorkerB](mention://agent/%s)", workerB))
		snap.RoundOutcomes = postComment(issueRound, tokA4, fmt.Sprintf("Round 4 [@WorkerB](mention://agent/%s)", workerB))
		snap.RoundHandoffs = readHandoffs(issueRound)
		if got := fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND status='queued' AND is_leader_task=TRUE", issueRound, leader); got != 1 {
			t.Fatalf("%s expected 1 queued leader task after round_limit redirect, got %d", name, got)
		}
		if got := fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND status='queued'", issueRound, workerB); got != 0 {
			t.Fatalf("%s expected 0 queued workerB tasks after round_limit redirect, got %d", name, got)
		}

		// 3: Daily limit (>= 20 member handoffs in 24h) redirects to leader with daily_limit.
		issueDaily := fx.Issue(t, "Direct daily limit", testutil.Cols{"status": "in_progress", "assignee_type": "squad", "assignee_id": squad})
		for i := 0; i < 20; i++ {
			details := fmt.Sprintf(`{"squad_id":%q,"comment_id":%q,"kind":"member","to_type":"agent","to_id":%q}`, squad, uuid.NewString(), workerB)
			fx.Insert(t, "activity_log", testutil.Cols{
				"workspace_id": ws,
				"issue_id":     issueDaily,
				"actor_type":   "agent",
				"actor_id":     workerA,
				"action":       "squad_handoff",
				"details":      details,
			})
		}
		// Reset streak at head with a dispatch so round == 1 and daily_limit triggers specifically.
		fx.Insert(t, "activity_log", testutil.Cols{
			"workspace_id": ws,
			"issue_id":     issueDaily,
			"actor_type":   "agent",
			"actor_id":     leader,
			"action":       "squad_handoff",
			"details":      fmt.Sprintf(`{"squad_id":%q,"comment_id":%q,"kind":"dispatch","to_type":"agent","to_id":%q}`, squad, uuid.NewString(), workerA),
		})
		_, tokDaily := mintRunningTask(issueDaily, workerA, false)
		snap.DailyPreviewAgents, snap.DailyPreviewBlocks = previewComment(issueDaily, tokDaily, fmt.Sprintf("Pass [@WorkerB](mention://agent/%s)", workerB))
		snap.DailyOutcomes = postComment(issueDaily, tokDaily, fmt.Sprintf("Pass [@WorkerB](mention://agent/%s)", workerB))
		allDaily := readHandoffs(issueDaily)
		snap.DailyHandoffs = allDaily[len(allDaily)-1:]

		// 4: Member-to-human @mention records kind=human and keeps leader quiet.
		issueHuman := fx.Issue(t, "Direct human handoff", testutil.Cols{"status": "in_progress", "assignee_type": "squad", "assignee_id": squad})
		_, tokHuman := mintRunningTask(issueHuman, workerA, false)
		postComment(issueHuman, tokHuman, fmt.Sprintf("Need product sign-off [@Owner](mention://member/%s)", testUserID))
		snap.HumanQueued = fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND status='queued'", issueHuman)
		snap.HumanHandoffs = readHandoffs(issueHuman)

		// 5: Plain member reply & all-mentions-refused fallback both wake leader and record kind=leader.
		issueFallback := fx.Issue(t, "Direct fallbacks", testutil.Cols{"status": "in_progress", "assignee_type": "squad", "assignee_id": squad})
		_, tokPlain := mintRunningTask(issueFallback, workerA, false)
		postComment(issueFallback, tokPlain, "All subtasks done")
		snap.PlainLeaderQueued = fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND status='queued' AND is_leader_task=TRUE", issueFallback, leader)
		snap.PlainHandoffs = readHandoffs(issueFallback)
		fx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE issue_id=$1", issueFallback)

		missingAgent := uuid.NewString()
		_, tokRefused := mintRunningTask(issueFallback, workerB, false)
		snap.RefusedOutcomes = postComment(issueFallback, tokRefused, fmt.Sprintf("Handing to [@Ghost](mention://agent/%s)", missingAgent))
		snap.RefusedLeaderQueue = fx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND status='queued' AND is_leader_task=TRUE", issueFallback, leader)
		snap.RefusedHandoffs = readHandoffs(issueFallback)

		// 6: Completing the first task on an issue stamps first_executed_at exactly once.
		issueExec := fx.Issue(t, "First execution", testutil.Cols{"status": "in_progress", "assignee_type": "agent", "assignee_id": workerA})
		execTask1, _ := mintRunningTask(issueExec, workerA, false)
		comp1 := daemonCall(http.MethodPost, "/api/daemon/tasks/"+execTask1+"/complete", map[string]any{"output": "Done 1"})
		if comp1.Code != http.StatusOK {
			t.Fatalf("%s completeTask 1 failed (%d): %s", name, comp1.Code, comp1.Body.String())
		}
		var firstAt, secondAt *time.Time
		if err := testPool.QueryRow(t.Context(), "SELECT first_executed_at FROM issue WHERE id=$1", issueExec).Scan(&firstAt); err != nil {
			t.Fatal(err)
		}
		snap.FirstExecutedSet = firstAt != nil
		time.Sleep(10 * time.Millisecond)
		execTask2, _ := mintRunningTask(issueExec, workerA, false)
		comp2 := daemonCall(http.MethodPost, "/api/daemon/tasks/"+execTask2+"/complete", map[string]any{"output": "Done 2"})
		if comp2.Code != http.StatusOK {
			t.Fatalf("%s completeTask 2 failed (%d): %s", name, comp2.Code, comp2.Body.String())
		}
		if err := testPool.QueryRow(t.Context(), "SELECT first_executed_at FROM issue WHERE id=$1", issueExec).Scan(&secondAt); err != nil {
			t.Fatal(err)
		}
		snap.FirstExecutedFixed = firstAt != nil && secondAt != nil && firstAt.Equal(*secondAt)

		return snap
	}

	var goSnap, javaSnap backendSnapshot
	t.Run("Go", func(t *testing.T) {
		goSnap = runAgainst(t, "Go", original)
	})
	t.Run("Java", func(t *testing.T) {
		javaSnap = runAgainst(t, "Java", direct)
	})
	if !reflect.DeepEqual(goSnap, javaSnap) {
		t.Fatalf("direct squad handoff parity mismatch:\nGo:   %+v\nJava: %+v", goSnap, javaSnap)
	}
	if !javaSnap.FirstExecutedSet || !javaSnap.FirstExecutedFixed {
		t.Fatalf("expected first_executed_at to be set once and preserved, got %+v", javaSnap)
	}
	if javaSnap.HumanQueued != 0 || len(javaSnap.HumanHandoffs) != 1 || javaSnap.HumanHandoffs[0].Kind != "human" {
		t.Fatalf("unexpected human handoff result: queued=%d handoffs=%+v", javaSnap.HumanQueued, javaSnap.HumanHandoffs)
	}
}
