package ai.multica.server.issues;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

import ai.multica.server.UuidV7;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
    "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
    "REDIS_URL=",
    "JWT_SECRET=task-access-test-key",
    "ACCESS_ALLOWED_EMAILS="
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class PullRequestsEnvironmentsAndTasksIntegrationTest extends IssuesTestFixtureSupport {

    @Test
    void pullRequestLinkUnlinkAutoCompleteSummariesAndHiddenProjectFiltering() throws Exception {
        UUID ws = createWorkspace("PRX");
        UUID owner = createMember(ws, "owner", "Owner");
        UUID guest = createMember(ws, "guest", "Guest");
        String ownerToken = bearerFor(owner);
        String guestToken = bearerFor(guest);

        UUID publicProject = createProject(ws, "Public", "workspace", owner);
        UUID privateProject = createProject(ws, "Private", "private", owner);
        addProjectMember(ws, publicProject, guest);
        addProjectMember(ws, privateProject, owner);

        JsonNode publicIssue = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Public Issue", "project_id", publicProject.toString(), "status", "in_progress"),
                201);
        String publicIssueId = publicIssue.path("id").asText();

        JsonNode privateIssue = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Secret Issue", "project_id", privateProject.toString(), "status", "in_progress"),
                201);
        String privateIssueId = privateIssue.path("id").asText();

        long installId = Math.abs(UuidV7.next().getLeastSignificantBits() % 1_000_000_000L) + 10_000L;
        jdbc.update(
                """
                INSERT INTO github_installation (workspace_id, installation_id, account_login, account_type, connected_by_id)
                VALUES (?, ?, 'multica-org', 'Organization', ?)
                """,
                ws,
                installId,
                owner);

        UUID pr1 = UuidV7.next();
        String pr1Url = "https://github.com/multica-org/app/pull/101";
        jdbc.update(
                """
                INSERT INTO github_pull_request (
                    id, workspace_id, installation_id, repo_owner, repo_name, pr_number,
                    title, state, html_url, branch, author_login, merged_at,
                    pr_created_at, pr_updated_at, head_sha, additions, deletions, changed_files
                ) VALUES (
                    ?, ?, ?, 'multica-org', 'app', 101,
                    'Ship feature', 'merged', ?, 'feat/ship', 'dev', now(),
                    now(), now(), 'abc1234', 10, 2, 1
                )
                """,
                pr1,
                ws,
                installId,
                pr1Url);

        UUID pr2 = UuidV7.next();
        String pr2Url = "https://github.com/multica-org/app/pull/102";
        jdbc.update(
                """
                INSERT INTO github_pull_request (
                    id, workspace_id, installation_id, repo_owner, repo_name, pr_number,
                    title, state, html_url, branch, author_login,
                    pr_created_at, pr_updated_at, head_sha, additions, deletions, changed_files
                ) VALUES (
                    ?, ?, ?, 'multica-org', 'app', 102,
                    'Private fix', 'open', ?, 'fix/sec', 'dev',
                    now(), now(), 'def5678', 4, 1, 1
                )
                """,
                pr2,
                ws,
                installId,
                pr2Url);

        // 1. Invalid auto-complete switch payload returns 400 "disabled is required".
        JsonNode badSwitch = exchangeJson(
                put("/api/issues/" + publicIssueId + "/pr-auto-complete"),
                ownerToken,
                ws,
                Map.of("disabled", "on"),
                400);
        assertThat(badSwitch.path("error").asText()).isEqualTo("disabled is required");

        // Toggle PR auto-complete disabled first, link merged PR -> does NOT auto-complete while disabled.
        JsonNode disabledEnv = exchangeJson(
                put("/api/issues/" + publicIssueId + "/pr-auto-complete"),
                ownerToken,
                ws,
                Map.of("disabled", true),
                200);
        assertThat(disabledEnv.path("auto_complete").path("issue_disabled").asBoolean()).isTrue();

        JsonNode linked1 = exchangeJson(
                post("/api/issues/" + publicIssueId + "/pull-requests"),
                ownerToken,
                ws,
                Map.of("url", pr1Url),
                200);
        assertThat(linked1.path("pull_requests")).hasSize(1);
        String statusWhileDisabled = jdbc.queryForObject(
                "SELECT status FROM issue WHERE id = ?",
                String.class,
                UUID.fromString(publicIssueId));
        assertThat(statusWhileDisabled).isEqualTo("in_progress");

        // 2. Re-enable PR auto-complete -> stays in_progress until the next PR event!
        JsonNode enabledEnv = exchangeJson(
                put("/api/issues/" + publicIssueId + "/pr-auto-complete"),
                ownerToken,
                ws,
                Map.of("disabled", false),
                200);
        assertThat(enabledEnv.path("auto_complete").path("issue_disabled").asBoolean()).isFalse();
        assertThat(enabledEnv.path("auto_complete").path("state").asText()).isEqualTo("all_merged");
        String statusAfterEnable = jdbc.queryForObject(
                "SELECT status FROM issue WHERE id = ?",
                String.class,
                UUID.fromString(publicIssueId));
        assertThat(statusAfterEnable).isEqualTo("in_progress");

        // Link open PR2 to publicIssueId -> still waiting (in_progress).
        JsonNode linkedOpen = exchangeJson(
                post("/api/issues/" + publicIssueId + "/pull-requests"),
                ownerToken,
                ws,
                Map.of("url", pr2Url),
                200);
        assertThat(linkedOpen.path("auto_complete").path("state").asText()).isEqualTo("waiting");

        // 3. Link PR2 to private issue; verify guest sees only public PRs in workspace summaries & 404 on private issue PRs.
        // Start with an automatic link on privateIssueId, then claim it manually and verify idempotent replay.
        jdbc.update(
                "INSERT INTO issue_pull_request (issue_id, pull_request_id, linked_by_type) VALUES (?, ?, 'system')",
                UUID.fromString(privateIssueId),
                pr2);
        exchangeJson(
                post("/api/issues/" + privateIssueId + "/pull-requests"),
                ownerToken,
                ws,
                Map.of("url", pr2Url),
                200);
        exchangeJson(
                post("/api/issues/" + privateIssueId + "/pull-requests"),
                ownerToken,
                ws,
                Map.of("url", pr2Url),
                200);
        Integer manualLinksAndActivities = jdbc.queryForObject(
                """
                SELECT count(*) FROM activity_log
                WHERE issue_id = ? AND action = 'pr_linked'
                """,
                Integer.class,
                UUID.fromString(privateIssueId));
        assertThat(manualLinksAndActivities).isEqualTo(1);

        JsonNode ownerSummaries = exchangeJson(
                get("/api/issues/pull-requests"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(ownerSummaries.path("pull_requests")).hasSize(3);

        JsonNode guestSummaries = exchangeJson(
                get("/api/issues/pull-requests"),
                guestToken,
                ws,
                null,
                200);
        assertThat(guestSummaries.path("pull_requests")).hasSize(2);
        assertThat(guestSummaries.path("pull_requests").get(0).path("issue_id").asText())
                .isEqualTo(publicIssueId);

        JsonNode guestPublicPrs = exchangeJson(
                get("/api/issues/" + publicIssueId + "/pull-requests"),
                guestToken,
                ws,
                null,
                200);
        assertThat(guestPublicPrs.path("pull_requests")).hasSize(2);

        exchangeJson(
                get("/api/issues/" + privateIssueId + "/pull-requests"),
                guestToken,
                ws,
                null,
                404);

        // 4. Unlink open PR2 from publicIssueId -> records exclusion and completes issue to done because remaining PR1 is merged!
        JsonNode afterUnlinkOpen = exchangeJson(
                delete("/api/issues/" + publicIssueId + "/pull-requests/" + pr2),
                ownerToken,
                ws,
                null,
                200);
        assertThat(afterUnlinkOpen.path("pull_requests")).hasSize(1);
        assertThat(afterUnlinkOpen.path("auto_complete").path("state").asText()).isEqualTo("terminal");
        String statusAfterPrEvent = jdbc.queryForObject(
                "SELECT status FROM issue WHERE id = ?",
                String.class,
                UUID.fromString(publicIssueId));
        assertThat(statusAfterPrEvent).isEqualTo("done");
        Integer exclusionCount = jdbc.queryForObject(
                "SELECT count(*) FROM issue_pull_request_exclusion WHERE issue_id = ? AND pull_request_id = ?",
                Integer.class,
                UUID.fromString(publicIssueId),
                pr2);
        assertThat(exclusionCount).isEqualTo(1);

        // 5. Unlink PR1 -> empty pull_requests
        JsonNode unlinked = exchangeJson(
                delete("/api/issues/" + publicIssueId + "/pull-requests/" + pr1),
                ownerToken,
                ws,
                null,
                200);
        assertThat(unlinked.path("pull_requests")).isEmpty();
    }

    @Test
    void issueEnvironmentsStartLogsRestartStopAndCommandStatus() throws Exception {
        UUID ws = createWorkspace("ENV");
        UUID owner = createMember(ws, "owner", "Owner");
        String token = bearerFor(owner);

        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID agent = createUserAgent(ws, runtime, owner, "EnvAgent");

        JsonNode issue = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                Map.of("title", "Environment Issue"),
                201);
        UUID issueId = UUID.fromString(issue.path("id").asText());
        UUID taskId = insertRunningTask(ws, issueId, agent, runtime, owner, "running");

        // Insert declared environment config ("web" already running + "api" not running)
        jdbc.update(
                """
                INSERT INTO issue_environment_config (
                    workspace_id, issue_id, task_id, runtime_id, environments
                ) VALUES (
                    ?, ?, ?, ?,
                    '[{"repo":"multica/web","name":"web","label":"Web App","start":"pnpm dev"},{"repo":"multica/web","name":"api","label":"API Server","start":"go run ./cmd/server"}]'::jsonb
                )
                """,
                ws,
                issueId,
                taskId,
                runtime);

        UUID envId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO issue_environment (
                    id, workspace_id, issue_id, task_id, runtime_id, agent_id,
                    local_key, source, kind, repo, name, label, url, port, state,
                    detail, started_at, last_seen_at, excerpt, controllable
                ) VALUES (
                    ?, ?, ?, ?, ?, ?,
                    'web-3000', 'config', 'http', 'multica/web', 'web', 'Web App',
                    'http://localhost:3000', 3000, 'running',
                    'Ready', now(), now(), 'listening on 3000', TRUE
                )
                """,
                envId,
                ws,
                issueId,
                taskId,
                runtime,
                agent);

        // 1. GET /environments
        JsonNode listed = exchangeJson(
                get("/api/issues/" + issueId + "/environments"),
                token,
                ws,
                null,
                200);
        assertThat(listed.path("environments")).hasSize(1);
        assertThat(listed.path("configs")).hasSize(1);

        // 2. POST /environments/start -> 409 for already-running "web", 202 for unstarted "api"
        exchangeJson(
                post("/api/issues/" + issueId + "/environments/start"),
                token,
                ws,
                Map.of("task_id", taskId.toString(), "repo", "multica/web", "name", "web"),
                409);

        JsonNode startCmd = exchangeJson(
                post("/api/issues/" + issueId + "/environments/start"),
                token,
                ws,
                Map.of("task_id", taskId.toString(), "repo", "multica/web", "name", "api"),
                202);
        String startCmdId = startCmd.path("id").asText();
        assertThat(startCmd.path("action").asText()).isEqualTo("start");

        // 3. GET /environment-commands/{commandId} -> 200
        JsonNode polledStart = exchangeJson(
                get("/api/issues/" + issueId + "/environment-commands/" + startCmdId),
                token,
                ws,
                null,
                200);
        assertThat(polledStart.path("status").asText()).isEqualTo("pending");

        // 4. POST /environments/{envId}/logs & /restart -> 202, then complete restart so /stop can run
        JsonNode logsCmd = exchangeJson(
                post("/api/issues/" + issueId + "/environments/" + envId + "/logs"),
                token,
                ws,
                null,
                202);
        assertThat(logsCmd.path("action").asText()).isEqualTo("logs");

        JsonNode restartCmd = exchangeJson(
                post("/api/issues/" + issueId + "/environments/" + envId + "/restart"),
                token,
                ws,
                null,
                202);
        assertThat(restartCmd.path("action").asText()).isEqualTo("restart");
        jdbc.update(
                "UPDATE issue_environment_command SET status = 'succeeded', completed_at = now() WHERE id = ?",
                UUID.fromString(restartCmd.path("id").asText()));

        JsonNode stopCmd = exchangeJson(
                post("/api/issues/" + issueId + "/environments/" + envId + "/stop"),
                token,
                ws,
                null,
                202);
        assertThat(stopCmd.path("action").asText()).isEqualTo("stop");
    }

    @Test
    void quickActionsSquadEvaluatedSupplementsCancelReassignRerunAndPurgeTranscript()
            throws Exception {
        UUID ws = createWorkspace("TSK");
        UUID owner = createMember(ws, "owner", "Owner");
        String token = bearerFor(owner);

        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID agent1 = createUserAgent(ws, runtime, owner, "AgentOne");
        UUID agent2 = createUserAgent(ws, runtime, owner, "AgentTwo");
        UUID squad = createSquad(ws, agent2, owner, "BackendSquad");

        // Create issue assigned to agent1 (enqueues direct-assign task)
        JsonNode created = exchangeJson(
                post("/api/issues"), token, ws, Map.of("title", "Task Operations Issue", "status", "todo"), 201);
        assertThat(created.has("run_outcome")).isFalse();
        UUID issueId = UUID.fromString(created.path("id").asText());
        JsonNode issue = exchangeJson(
                put("/api/issues/" + issueId), token, ws,
                Map.of("assignee_type", "agent", "assignee_id", agent1.toString()), 200);
        assertThat(issue.path("run_outcome").path("status").asText()).isEqualTo("queued");
        assertThat(issue.path("run_outcome").path("target_id").asText()).isEqualTo(agent1.toString());
        UUID initialTaskId = jdbc.queryForObject(
                "SELECT id FROM agent_task_queue WHERE issue_id=? AND agent_id=? AND status='queued'",
                UUID.class, issueId, agent1);
        assertThat(initialTaskId).isNotNull();

        // 1. Reassign queued direct-assign task from agent1 to agent2 -> updates issue assignee too
        JsonNode reassigned = exchangeJson(
                post("/api/tasks/" + initialTaskId + "/reassign"),
                token,
                ws,
                Map.of("agent_id", agent2.toString()),
                200);
        assertThat(reassigned.path("assignee_updated").asBoolean()).isTrue();
        UUID secondTaskId = UUID.fromString(reassigned.path("task").path("id").asText());

        // 2. Cancel via issue-scoped endpoint POST /api/issues/{id}/tasks/{taskId}/cancel
        JsonNode cancelledIssueTask = exchangeJson(
                post("/api/issues/" + issueId + "/tasks/" + secondTaskId + "/cancel"),
                token,
                ws,
                null,
                200);
        assertThat(cancelledIssueTask.path("status").asText()).isEqualTo("cancelled");

        // 3. Rerun issue POST /api/issues/{id}/rerun -> 202
        JsonNode issueRerun = exchangeJson(
                post("/api/issues/" + issueId + "/rerun"),
                token,
                ws,
                Map.of("fresh", true),
                202);
        UUID thirdTaskId = UUID.fromString(issueRerun.path("id").asText());

        // 4. Cancel via global POST /api/tasks/{taskId}/cancel -> 200, then POST /api/tasks/{taskId}/rerun -> 202
        JsonNode globalCancel = exchangeJson(
                post("/api/tasks/" + thirdTaskId + "/cancel"),
                token,
                ws,
                null,
                200);
        assertThat(globalCancel.path("status").asText()).isEqualTo("cancelled");

        JsonNode taskRerun = exchangeJson(
                post("/api/tasks/" + thirdTaskId + "/rerun"),
                token,
                ws,
                Map.of("fresh", false),
                202);
        UUID runningTaskId = UUID.fromString(taskRerun.path("id").asText());

        // Transition task to running + register supplement capability so supplements & squad-evaluated can be tested
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'running', squad_id = ?, is_leader_task = TRUE WHERE id = ?",
                squad,
                runningTaskId);
        jdbc.update(
                """
                INSERT INTO task_supplement_capability (task_id, workspace_id, issue_id, capability)
                VALUES (?, ?, ?, 'task-supplement-v1')
                """,
                runningTaskId,
                ws,
                issueId);

        // 5. POST /api/issues/{id}/tasks/{taskId}/supplements (201) + replay (200) + /retry (200)
        String suppReqId = UUID.randomUUID().toString();
        JsonNode suppCreated = exchangeJson(
                post("/api/issues/" + issueId + "/tasks/" + runningTaskId + "/supplements"),
                token,
                ws,
                Map.of("content", "Focus on null pointer edge cases", "client_request_id", suppReqId),
                201);
        UUID suppCommentId = UUID.fromString(suppCreated.path("id").asText());
        assertThat(suppCreated.path("supplement_status").asText()).isEqualTo("pending");

        JsonNode suppReplay = exchangeJson(
                post("/api/issues/" + issueId + "/tasks/" + runningTaskId + "/supplements"),
                token,
                ws,
                Map.of("content", "Focus on null pointer edge cases", "client_request_id", suppReqId),
                200);
        assertThat(suppReplay.path("id").asText()).isEqualTo(suppCommentId.toString());

        jdbc.update(
                "UPDATE task_supplement SET status = 'failed', failure_reason = 'timeout' WHERE task_id = ? AND comment_id = ?",
                runningTaskId,
                suppCommentId);
        JsonNode suppRetried = exchangeJson(
                post("/api/issues/" + issueId + "/tasks/" + runningTaskId + "/supplements/" + suppCommentId + "/retry"),
                token,
                ws,
                null,
                200);
        assertThat(suppRetried.path("supplement_status").asText()).isEqualTo("pending");

        // 6. POST /api/issues/{id}/squad-evaluated with live task token -> 201
        String liveTaskToken = mintLiveTaskToken(ws, owner, agent2, runningTaskId);
        JsonNode squadEval = exchangeJson(
                post("/api/issues/" + issueId + "/squad-evaluated"),
                liveTaskToken,
                ws,
                Map.of("outcome", "action", "reason", "Delegated backend implementation"),
                201);
        assertThat(squadEval.path("action").asText()).isEqualTo("squad_leader_evaluated");

        // 7. Complete running task, insert task_message, then DELETE /api/tasks/{taskId}/messages -> 200
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'completed', completed_at = now() WHERE id = ?",
                runningTaskId);
        jdbc.update(
                """
                INSERT INTO task_message (task_id, seq, type, content)
                VALUES (?, 1, 'text', 'Confidential transcript line')
                """,
                runningTaskId);
        JsonNode purged = exchangeJson(
                delete("/api/tasks/" + runningTaskId + "/messages"),
                token,
                ws,
                null,
                200);
        assertThat(purged.path("transcript_purged_at").asText()).isNotBlank();
        Integer msgCount = jdbc.queryForObject(
                "SELECT count(*) FROM task_message WHERE task_id = ?",
                Integer.class,
                runningTaskId);
        assertThat(msgCount).isZero();

        // 8. POST /api/issues/{id}/quick-actions/{quickActionId}/run -> 201
        UUID quickActionId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO quick_action (
                    id, workspace_id, name, description, prompt, assignee_type, assignee_id,
                    visibility, created_by_type, created_by_id
                ) VALUES (
                    ?, ?, 'Audit Security', 'Security checklist', 'Perform security review', 'agent', ?,
                    'public', 'member', ?
                )
                """,
                quickActionId,
                ws,
                agent1,
                owner);
        JsonNode qaComment = exchangeJson(
                post("/api/issues/" + issueId + "/quick-actions/" + quickActionId + "/run"),
                token,
                ws,
                null,
                201);
        assertThat(qaComment.path("quick_action_id").asText()).isEqualTo(quickActionId.toString());

        // 9. POST /api/tasks/{taskId}/cancel?expected_status=queued&chat_session_id=... CAS guard
        UUID chatSessionId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO chat_session (id, workspace_id, agent_id, creator_id, title, runtime_id, is_agent_intro)
                VALUES (?, ?, ?, ?, 'Chat', ?, FALSE)
                """,
                chatSessionId,
                ws,
                agent1,
                owner,
                runtime);
        UUID chatTaskId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO agent_task_queue (
                    id, agent_id, runtime_id, chat_session_id, status, priority,
                    originator_user_id, accountable_user_id
                ) VALUES (?, ?, ?, ?, 'running', 2, ?, ?)
                """,
                chatTaskId,
                agent1,
                runtime,
                chatSessionId,
                owner,
                owner);
        JsonNode casConflict = exchangeJson(
                post("/api/tasks/" + chatTaskId + "/cancel")
                        .param("expected_status", "queued")
                        .param("chat_session_id", chatSessionId.toString()),
                token,
                ws,
                null,
                409);
        assertThat(casConflict.path("code").asText()).isEqualTo("task_not_queued");
    }
}
