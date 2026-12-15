package ai.multica.server.chat;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=${MULTICA_TEST_REDIS_URL:}",
            "MULTICA_CLOUD_URL=",
            "JWT_SECRET=chat-integration-test-jwt-secret-key-0123456789",
            "ACCESS_ALLOWED_EMAILS="
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class ChatIntegrationTest {

    @LocalServerPort private int port;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private ObjectMapper json;
    @Autowired private SessionTokens sessionTokens;
    @Autowired private RequestMappingHandlerMapping handlerMapping;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    private UUID workspaceId;
    private UUID ownerUserId;
    private UUID peerUserId;
    private UUID guestUserId;
    private UUID runtimeId;
    private UUID agentId;
    private String ownerJwt;
    private String peerJwt;
    private String guestJwt;

    @BeforeEach
    void setUp() {
        workspaceId = UUID.randomUUID();
        ownerUserId = UUID.randomUUID();
        peerUserId = UUID.randomUUID();
        guestUserId = UUID.randomUUID();

        String ownerEmail = ownerUserId + "@chat.test";
        String peerEmail = peerUserId + "@chat.test";
        String guestEmail = guestUserId + "@chat.test";

        jdbc.update(
                "INSERT INTO \"user\" (id, name, email) VALUES (?, 'Chat Owner', ?), (?, 'Chat Peer', ?), (?, 'Chat Guest', ?)",
                ownerUserId, ownerEmail, peerUserId, peerEmail, guestUserId, guestEmail);
        jdbc.update(
                "INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Chat WS', ?, 'CHT')",
                workspaceId, "cht-" + workspaceId);
        jdbc.update(
                "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner'), (?, ?, 'member'), (?, ?, 'guest')",
                workspaceId, ownerUserId, workspaceId, peerUserId, workspaceId, guestUserId);

        runtimeId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent_runtime (
                    id, workspace_id, name, runtime_mode, provider, status, device_info, metadata, owner_id, last_seen_at
                ) VALUES (?, ?, 'Chat Runtime', 'local', 'claude', 'online', 'test', '{"capabilities":["task-supplement-v1"]}'::jsonb, ?, now())
                """, runtimeId, workspaceId, ownerUserId);

        agentId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent (
                    id, workspace_id, owner_id, name, runtime_mode, runtime_id, visibility, permission_mode
                ) VALUES (?, ?, ?, 'Chat Helper', 'local', ?, 'workspace', 'public_to')
                """, agentId, workspaceId, ownerUserId, runtimeId);
        jdbc.update("""
                INSERT INTO agent_invocation_target (agent_id, target_type, target_id)
                VALUES (?, 'workspace', ?)
                """, agentId, workspaceId);

        ownerJwt = sessionTokens.issue(ownerUserId, ownerEmail, "Chat Owner");
        peerJwt = sessionTokens.issue(peerUserId, peerEmail, "Chat Peer");
        guestJwt = sessionTokens.issue(guestUserId, guestEmail, "Chat Guest");
    }

    @AfterEach
    void tearDown() {
        jdbc.update("DELETE FROM task_token WHERE workspace_id = ?", workspaceId);
        jdbc.update("DELETE FROM chat_wakeup WHERE workspace_id = ?", workspaceId);
        jdbc.update("DELETE FROM task_supplement_capability WHERE workspace_id = ?", workspaceId);
        jdbc.update("DELETE FROM chat_task_supplement WHERE workspace_id = ?", workspaceId);
        jdbc.update(
                "DELETE FROM chat_draft_restore WHERE chat_session_id IN (SELECT id FROM chat_session WHERE workspace_id = ?)",
                workspaceId);
        jdbc.update("DELETE FROM chat_submission_receipt WHERE workspace_id = ?", workspaceId);
        jdbc.update("DELETE FROM attachment WHERE workspace_id = ?", workspaceId);
        jdbc.update(
                "DELETE FROM chat_message WHERE chat_session_id IN (SELECT id FROM chat_session WHERE workspace_id = ?)",
                workspaceId);
        jdbc.update(
                "DELETE FROM agent_task_queue WHERE agent_id IN (SELECT id FROM agent WHERE workspace_id = ?)",
                workspaceId);
        jdbc.update("DELETE FROM chat_session WHERE workspace_id = ?", workspaceId);
        jdbc.update(
                "DELETE FROM agent_invocation_target WHERE agent_id IN (SELECT id FROM agent WHERE workspace_id = ?)",
                workspaceId);
        jdbc.update("DELETE FROM agent WHERE workspace_id = ?", workspaceId);
        jdbc.update("DELETE FROM agent_runtime WHERE workspace_id = ?", workspaceId);
        jdbc.update("DELETE FROM member WHERE workspace_id = ?", workspaceId);
        jdbc.update("DELETE FROM workspace WHERE id = ?", workspaceId);
        for (UUID uid : List.of(ownerUserId, peerUserId, guestUserId)) {
            jdbc.update("DELETE FROM \"user\" WHERE id = ?", uid);
        }
    }

    @Test
    void registersAll33ChatRoutesAndEnforcesGuestAndCreatorBoundaries() throws Exception {
        Set<String> mapped = new TreeSet<>();
        for (var entry : handlerMapping.getHandlerMethods().entrySet()) {
            if (!entry.getValue().getBeanType().equals(ChatController.class)) {
                continue;
            }
            var info = entry.getKey();
            Set<String> patterns = info.getPatternValues();
            for (RequestMethod method : info.getMethodsCondition().getMethods()) {
                for (String pattern : patterns) {
                    mapped.add(method.name() + " " + pattern);
                }
            }
        }

        assertThat(mapped).contains(
                "GET /api/chat/history",
                "GET /api/chat/thread",
                "GET /api/chat/my-wakeups",
                "GET /api/chat/pending-tasks",
                "GET /api/chat/pending-tasks/has-any",
                "GET /api/chat/sessions",
                "GET /api/chat/sessions/",
                "POST /api/chat/sessions",
                "POST /api/chat/sessions/",
                "POST /api/chat/sessions/{sessionId}/onboarding",
                "GET /api/chat/sessions/{sessionId}",
                "GET /api/chat/sessions/{sessionId}/",
                "PATCH /api/chat/sessions/{sessionId}",
                "PATCH /api/chat/sessions/{sessionId}/",
                "DELETE /api/chat/sessions/{sessionId}",
                "DELETE /api/chat/sessions/{sessionId}/",
                "PATCH /api/chat/sessions/{sessionId}/archive",
                "PATCH /api/chat/sessions/{sessionId}/pin",
                "POST /api/chat/sessions/{sessionId}/read",
                "POST /api/chat/sessions/{sessionId}/messages",
                "GET /api/chat/sessions/{sessionId}/messages",
                "GET /api/chat/sessions/{sessionId}/messages/page",
                "GET /api/chat/sessions/{sessionId}/pending-task",
                "GET /api/chat/sessions/{sessionId}/draft-restores",
                "DELETE /api/chat/sessions/{sessionId}/draft-restores/{restoreId}",
                "DELETE /api/chat/sessions/{sessionId}/queued-tasks",
                "POST /api/chat/sessions/{sessionId}/queued-tasks/{taskId}/prioritize",
                "POST /api/chat/sessions/{sessionId}/quick-actions/regenerate",
                "GET /api/chat/sessions/{sessionId}/wakeups",
                "PATCH /api/chat/sessions/{sessionId}/wakeups/{wakeupId}",
                "POST /api/chat/sessions/{sessionId}/wakeups/{wakeupId}/cancel",
                "POST /api/chat/sessions/{sessionId}/wakeups/{wakeupId}/retry",
                "GET /api/chat/wakeups",
                "GET /api/chat/wakeups/",
                "POST /api/chat/wakeups",
                "POST /api/chat/wakeups/",
                "PUT /api/chat/wakeups/{wakeupId}",
                "POST /api/chat/wakeups/{wakeupId}/cancel",
                "POST /api/chat/wakeups/{wakeupId}/checkin",
                "POST /api/chat/wakeups/{wakeupId}/finish");

        // Guests get synthetic empty responses on list/pending endpoints and 403 on mutations.
        var guestSessions = send("GET", "/api/chat/sessions/", guestJwt, null);
        assertThat(guestSessions.statusCode()).isEqualTo(200);
        assertThat(json.readTree(guestSessions.body()).isEmpty()).isTrue();

        var guestPending = send("GET", "/api/chat/pending-tasks", guestJwt, null);
        assertThat(guestPending.statusCode()).isEqualTo(200);
        assertThat(json.readTree(guestPending.body()).get("tasks").isEmpty()).isTrue();

        var guestHasAny = send("GET", "/api/chat/pending-tasks/has-any", guestJwt, null);
        assertThat(guestHasAny.statusCode()).isEqualTo(200);
        assertThat(json.readTree(guestHasAny.body()).get("has_pending").asBoolean()).isFalse();

        var guestCreate = send("POST", "/api/chat/sessions/", guestJwt, Map.of("agent_id", agentId.toString()));
        assertThat(guestCreate.statusCode()).isEqualTo(403);

        // Session CRUD + creator isolation.
        var createdResp = send("POST", "/api/chat/sessions/", ownerJwt, Map.of(
                "agent_id", agentId.toString(),
                "title", ""));
        assertThat(createdResp.statusCode()).isEqualTo(201);
        JsonNode session = json.readTree(createdResp.body());
        String sessionId = session.get("id").asText();

        // Peer cannot access owner's chat session.
        var peerGet = send("GET", "/api/chat/sessions/" + sessionId + "/", peerJwt, null);
        assertThat(peerGet.statusCode()).isEqualTo(403);

        // Pin, read, rename, archive, unarchive, delete.
        var pinResp = send("PATCH", "/api/chat/sessions/" + sessionId + "/pin", ownerJwt, Map.of("pinned", true));
        assertThat(pinResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pinResp.body()).get("pinned").asBoolean()).isTrue();

        var renameResp = send("PATCH", "/api/chat/sessions/" + sessionId, ownerJwt, Map.of("title", "Architecture Chat"));
        assertThat(renameResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(renameResp.body()).get("title").asText()).isEqualTo("Architecture Chat");

        var readResp = send("POST", "/api/chat/sessions/" + sessionId + "/read", ownerJwt, Map.of());
        assertThat(readResp.statusCode()).isEqualTo(204);

        var archiveResp = send("PATCH", "/api/chat/sessions/" + sessionId + "/archive", ownerJwt, Map.of("archived", true));
        assertThat(archiveResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(archiveResp.body()).get("status").asText()).isEqualTo("archived");

        var deleteResp = send("DELETE", "/api/chat/sessions/" + sessionId + "/", ownerJwt, null);
        assertThat(deleteResp.statusCode()).isEqualTo(204);

        // Mika onboarding creates localized Mika opening once (201) and is idempotent thereafter (200 started=false).
        UUID mikaAgentId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent (
                    id, workspace_id, owner_id, name, kind, system_key, runtime_mode, runtime_id, visibility, permission_mode
                ) VALUES (?, ?, ?, 'Mika', 'system', 'mika', 'local', ?, 'workspace', 'public_to')
                """, mikaAgentId, workspaceId, ownerUserId, runtimeId);
        jdbc.update("""
                INSERT INTO agent_invocation_target (agent_id, target_type, target_id)
                VALUES (?, 'workspace', ?)
                """, mikaAgentId, workspaceId);
        var mikaSessResp = send("POST", "/api/chat/sessions/", ownerJwt, Map.of("agent_id", mikaAgentId.toString()));
        assertThat(mikaSessResp.statusCode()).isEqualTo(201);
        String mikaSessionId = json.readTree(mikaSessResp.body()).get("id").asText();

        var onboard1 = send("POST", "/api/chat/sessions/" + mikaSessionId + "/onboarding", ownerJwt, Map.of("language", "zh"));
        assertThat(onboard1.statusCode()).isEqualTo(201);
        JsonNode ob1 = json.readTree(onboard1.body());
        assertThat(ob1.get("started").asBoolean()).isTrue();
        assertThat(ob1.get("message_id").asText()).isNotBlank();

        var onboard2 = send("POST", "/api/chat/sessions/" + mikaSessionId + "/onboarding", ownerJwt, Map.of("language", "zh"));
        assertThat(onboard2.statusCode()).isEqualTo(200);
        assertThat(json.readTree(onboard2.body()).get("started").asBoolean()).isFalse();
    }

    @Test
    void messageSubmissionIdempotencySteeringQueuePaginationDraftsAndWakeupsWorkEndToEnd() throws Exception {
        var createdResp = send("POST", "/api/chat/sessions/", ownerJwt, Map.of("agent_id", agentId.toString()));
        assertThat(createdResp.statusCode()).isEqualTo(201);
        UUID sessionId = UUID.fromString(json.readTree(createdResp.body()).get("id").asText());

        // Upload a dummy attachment row belonging to ownerUserId.
        UUID attachmentId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO attachment (
                    id, workspace_id, uploader_type, uploader_id, filename, url, content_type, size_bytes
                ) VALUES (?, ?, 'member', ?, 'spec.txt', 'https://example.test/spec.txt', 'text/plain', 42)
                """, attachmentId, workspaceId, ownerUserId);

        String subId = UUID.randomUUID().toString();
        Map<String, Object> msgReq = Map.of(
                "content", "Explain Multica row lock order in detail",
                "submission_id", subId,
                "attachment_ids", List.of(attachmentId.toString()));

        var send1 = send("POST", "/api/chat/sessions/" + sessionId + "/messages", ownerJwt, msgReq);
        assertThat(send1.statusCode()).isEqualTo(201);
        JsonNode res1 = json.readTree(send1.body());
        UUID task1Id = UUID.fromString(res1.get("task_id").asText());
        String msg1Id = res1.get("message_id").asText();
        assertThat(res1.path("steered").asBoolean(false)).isFalse();

        // Fallback session title initialized from first prompt.
        var sessAfterFirst = send("GET", "/api/chat/sessions/" + sessionId, ownerJwt, null);
        assertThat(json.readTree(sessAfterFirst.body()).get("title").asText())
                .isEqualTo("Explain Multica row lock order in detail");

        // Idempotent replay with identical payload returns 201 with the same message & task IDs.
        var sendReplay = send("POST", "/api/chat/sessions/" + sessionId + "/messages", ownerJwt, msgReq);
        assertThat(sendReplay.statusCode()).isEqualTo(201);
        JsonNode resReplay = json.readTree(sendReplay.body());
        assertThat(resReplay.get("message_id").asText()).isEqualTo(msg1Id);
        assertThat(resReplay.get("task_id").asText()).isEqualTo(task1Id.toString());

        // Reusing submission_id with different content returns 409 Conflict.
        var sendMismatch = send("POST", "/api/chat/sessions/" + sessionId + "/messages", ownerJwt, Map.of(
                "content", "Different payload",
                "submission_id", subId));
        assertThat(sendMismatch.statusCode()).isEqualTo(409);

        // Transition task1 to 'running' with negotiated task-supplement-v1 capability so we can test steering AND queuing.
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'running', dispatched_at = now(), started_at = now() WHERE id = ?",
                task1Id);
        jdbc.update(
                "INSERT INTO task_supplement_capability (task_id, workspace_id, issue_id, capability) VALUES (?, ?, ?, 'task-supplement-v1')",
                task1Id, workspaceId, UUID.randomUUID());

        // Steering path: steer=true while task1 has task-supplement-v1 -> steered: true!
        var steerResp = send("POST", "/api/chat/sessions/" + sessionId + "/messages", ownerJwt, Map.of(
                "content", "Focus specifically on MUL-9501",
                "steer", true));
        assertThat(steerResp.statusCode()).isEqualTo(201);
        JsonNode steerNode = json.readTree(steerResp.body());
        assertThat(steerNode.get("steered").asBoolean()).isTrue();
        assertThat(steerNode.get("task_id").asText()).isEqualTo(task1Id.toString());

        // Default steer=false while task1 is running creates queued follow-up tasks.
        var q1Resp = send("POST", "/api/chat/sessions/" + sessionId + "/messages", ownerJwt, Map.of(
                "content", "Queued follow-up 1"));
        var q2Resp = send("POST", "/api/chat/sessions/" + sessionId + "/messages", ownerJwt, Map.of(
                "content", "Queued follow-up 2"));
        assertThat(q1Resp.statusCode()).isEqualTo(201);
        assertThat(q2Resp.statusCode()).isEqualTo(201);
        String q2TaskId = json.readTree(q2Resp.body()).get("task_id").asText();

        var pendingSession = send("GET", "/api/chat/sessions/" + sessionId + "/pending-task", ownerJwt, null);
        assertThat(pendingSession.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pendingSession.body()).get("queued_tasks").size()).isEqualTo(2);

        var pendingAll = send("GET", "/api/chat/pending-tasks", ownerJwt, null);
        assertThat(pendingAll.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pendingAll.body()).get("tasks")).isNotEmpty();

        var pendingHasAny = send("GET", "/api/chat/pending-tasks/has-any", ownerJwt, null);
        assertThat(json.readTree(pendingHasAny.body()).get("has_pending").asBoolean()).isTrue();

        // Prioritize q2TaskId ahead of q1.
        var prioResp = send(
                "POST",
                "/api/chat/sessions/" + sessionId + "/queued-tasks/" + q2TaskId + "/prioritize",
                ownerJwt,
                Map.of());
        assertThat(prioResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(prioResp.body()).get("active_task_id").asText()).isEqualTo(task1Id.toString());

        // Clear queued tasks.
        var clearResp = send("DELETE", "/api/chat/sessions/" + sessionId + "/queued-tasks", ownerJwt, null);
        assertThat(clearResp.statusCode()).isEqualTo(204);

        // Messages list & keyset page.
        var listMsgs = send("GET", "/api/chat/sessions/" + sessionId + "/messages", ownerJwt, null);
        assertThat(listMsgs.statusCode()).isEqualTo(200);
        JsonNode msgsArr = json.readTree(listMsgs.body());
        assertThat(msgsArr.size()).isGreaterThanOrEqualTo(2);

        var page1 = send("GET", "/api/chat/sessions/" + sessionId + "/messages/page?limit=1", ownerJwt, null);
        assertThat(page1.statusCode()).isEqualTo(200);
        JsonNode pageNode = json.readTree(page1.body());
        assertThat(pageNode.get("messages").size()).isEqualTo(1);
        assertThat(pageNode.get("has_more").asBoolean()).isTrue();

        // Draft restores list & consume.
        UUID restoreId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO chat_draft_restore (id, chat_session_id, task_id, content, attachment_ids)
                VALUES (?, ?, ?, 'Cancelled prompt draft', ARRAY[?]::uuid[])
                """, restoreId, sessionId, task1Id, attachmentId);

        var restoresResp = send("GET", "/api/chat/sessions/" + sessionId + "/draft-restores", ownerJwt, null);
        assertThat(restoresResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(restoresResp.body()).get("restores")).hasSize(1);

        var consumeResp = send(
                "DELETE",
                "/api/chat/sessions/" + sessionId + "/draft-restores/" + restoreId,
                ownerJwt,
                null);
        assertThat(consumeResp.statusCode()).isEqualTo(204);

        // Quick-actions regenerate returns 403 suggestions_not_available when LLM quick actions are disabled.
        var regenResp = send(
                "POST",
                "/api/chat/sessions/" + sessionId + "/quick-actions/regenerate",
                ownerJwt,
                Map.of("message_id", msg1Id));
        assertThat(regenResp.statusCode()).isEqualTo(403);
        assertThat(json.readTree(regenResp.body()).get("code").asText()).isEqualTo("suggestions_not_available");

        // Mint a live mat_ task token for task1Id to exercise agent-turn history, thread, and wakeup endpoints.
        String matToken = "mat_" + UUID.randomUUID();
        jdbc.update("""
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (?, ?, ?, ?, ?, now() + interval '1 hour')
                """, sha256Hex(matToken), task1Id, agentId, workspaceId, ownerUserId);

        var historyResp = sendWithTaskToken("GET", "/api/chat/history", matToken, task1Id, null);
        assertThat(historyResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(historyResp.body()).get("messages")).isNotEmpty();

        var threadResp = sendWithTaskToken("GET", "/api/chat/thread?limit=5", matToken, task1Id, null);
        assertThat(threadResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(threadResp.body()).get("messages").isArray()).isTrue();
        assertThat(json.readTree(threadResp.body()).get("note").asText()).isNotBlank();

        // Create an "at" wakeup and a "check" wakeup from within the agent chat turn.
        String futureAt = Instant.now().plusSeconds(3600).toString();
        var createAtWakeup = sendWithTaskToken("POST", "/api/chat/wakeups/", matToken, task1Id, Map.of(
                "title", "Follow up on deployment",
                "instruction", "Verify canary metrics",
                "at", futureAt));
        assertThat(createAtWakeup.statusCode()).isEqualTo(201);
        String atWakeupId = json.readTree(createAtWakeup.body()).get("id").asText();

        var createCheckWakeup = sendWithTaskToken("POST", "/api/chat/wakeups", matToken, task1Id, Map.of(
                "title", "Periodic CI check",
                "instruction", "Inspect CI workflow status",
                "interval_seconds", 600,
                "expires_in_seconds", 7200));
        assertThat(createCheckWakeup.statusCode()).isEqualTo(201);
        UUID checkWakeupId = UUID.fromString(json.readTree(createCheckWakeup.body()).get("id").asText());

        // Turn list wakeups.
        var turnWakeups = sendWithTaskToken("GET", "/api/chat/wakeups/", matToken, task1Id, null);
        assertThat(turnWakeups.statusCode()).isEqualTo(200);
        assertThat(json.readTree(turnWakeups.body()).size()).isEqualTo(2);

        // Update "at" wakeup from turn.
        String updatedAt = Instant.now().plusSeconds(7200).toString();
        var updateTurnWakeup = sendWithTaskToken("PUT", "/api/chat/wakeups/" + atWakeupId, matToken, task1Id, Map.of(
                "title", "Follow up on deployment v2",
                "instruction", "Verify full rollout",
                "at", updatedAt));
        assertThat(updateTurnWakeup.statusCode()).isEqualTo(200);
        assertThat(json.readTree(updateTurnWakeup.body()).get("title").asText())
                .isEqualTo("Follow up on deployment v2");

        // Link task1Id as checkWakeup's last_task_id to test checkin & finish.
        jdbc.update("UPDATE chat_wakeup SET last_task_id = ? WHERE id = ?", task1Id, checkWakeupId);

        var checkinResp = sendWithTaskToken(
                "POST",
                "/api/chat/wakeups/" + checkWakeupId + "/checkin",
                matToken,
                task1Id,
                Map.of("note", "CI still running stage 2"));
        assertThat(checkinResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(checkinResp.body()).get("last_check_note").asText())
                .isEqualTo("CI still running stage 2");

        var finishResp = sendWithTaskToken(
                "POST", "/api/chat/wakeups/" + checkWakeupId + "/finish", matToken, task1Id, Map.of());
        assertThat(finishResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(finishResp.body()).get("status").asText()).isEqualTo("fired");

        // Human wakeup management: my-wakeups (includes active + fired-with-running-task), session wakeups, reschedule, cancel, retry.
        var myWakeups = send("GET", "/api/chat/my-wakeups", ownerJwt, null);
        assertThat(myWakeups.statusCode()).isEqualTo(200);
        assertThat(json.readTree(myWakeups.body())).hasSize(2);

        var sessWakeups = send("GET", "/api/chat/sessions/" + sessionId + "/wakeups", ownerJwt, null);
        assertThat(sessWakeups.statusCode()).isEqualTo(200);
        assertThat(json.readTree(sessWakeups.body()).size()).isEqualTo(2);

        String rescheduledAt = Instant.now().plusSeconds(10800).toString();
        var reschedResp = send(
                "PATCH",
                "/api/chat/sessions/" + sessionId + "/wakeups/" + atWakeupId,
                ownerJwt,
                Map.of("at", rescheduledAt));
        assertThat(reschedResp.statusCode()).isEqualTo(200);

        var cancelHumanResp = send(
                "POST",
                "/api/chat/sessions/" + sessionId + "/wakeups/" + atWakeupId + "/cancel",
                ownerJwt,
                Map.of());
        assertThat(cancelHumanResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(cancelHumanResp.body()).get("status").asText()).isEqualTo("cancelled");

        // Mark task1Id as failed so checkWakeup (status=fired, last_task_id=task1Id) can be retried by human!
        jdbc.update("UPDATE agent_task_queue SET status = 'failed', completed_at = now() WHERE id = ?", task1Id);
        var retryResp = send(
                "POST",
                "/api/chat/sessions/" + sessionId + "/wakeups/" + checkWakeupId + "/retry",
                ownerJwt,
                Map.of());
        assertThat(retryResp.statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> send(String method, String path, String jwt, Object body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + jwt)
                .header("X-Workspace-ID", workspaceId.toString());
        attachBody(b, method, body);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> sendWithTaskToken(
            String method, String path, String matToken, UUID taskId, Object body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + matToken)
                .header("X-Workspace-ID", workspaceId.toString())
                .header("X-Task-ID", taskId.toString());
        attachBody(b, method, body);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private void attachBody(HttpRequest.Builder b, String method, Object body) throws Exception {
        if (body == null && ("GET".equals(method) || "DELETE".equals(method))) {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            String payload = body == null ? "{}" : json.writeValueAsString(body);
            b.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
        }
    }

    private static String sha256Hex(String raw) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest);
    }
}
