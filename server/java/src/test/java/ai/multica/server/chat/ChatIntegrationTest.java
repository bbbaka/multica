package ai.multica.server.chat;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.ops.BusinessMetricsProbe;
import ai.multica.server.ops.IsolatedServer;
import ai.multica.server.tasks.TaskRecord;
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
import org.springframework.beans.factory.annotation.Qualifier;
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
            "METRICS_ADDR=127.0.0.1:0", "MULTICA_CLOUD_URL=",
            "JWT_SECRET=chat-integration-test-jwt-secret-key-0123456789",
            "ACCESS_ALLOWED_EMAILS="
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class ChatIntegrationTest {
    @Autowired @Qualifier("metricsListener") IsolatedServer metrics;

    @LocalServerPort private int port;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private ChatWakeupDispatcher wakeups;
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

    private long messagesSent() throws Exception {
        return BusinessMetricsProbe.counter(metrics, "chat_message_sent", "platform=\"unknown\"");
    }

    @Test
    void messageSubmissionIdempotencySteeringQueuePaginationDraftsAndWakeupsWorkEndToEnd() throws Exception {
        long before = messagesSent();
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
        assertThat(messagesSent()).isEqualTo(before + 1);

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
        assertThat(messagesSent()).isEqualTo(before + 2);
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
        assertThat(wakeupInput(checkWakeupId)).startsWith("[WAKEUP] ").contains("This turn retries that report");
    }

    private UUID wakeup(UUID requester, String kind, Object condition) throws Exception {
        UUID session = jdbc.queryForObject("""
                INSERT INTO chat_session (workspace_id, agent_id, creator_id)
                VALUES (?, ?, ?) RETURNING id
                """, UUID.class, workspaceId, agentId, ownerUserId);
        UUID message = jdbc.queryForObject("""
                INSERT INTO chat_message (chat_session_id, role, content)
                VALUES (?, 'user', ?) RETURNING id
                """, UUID.class, session, "Please watch this.\nTell me tomorrow.");
        UUID id = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO chat_wakeup (id, workspace_id, chat_session_id, agent_id, requester_id, source_message_id,
                    title, instruction, kind, next_eval_at, expires_at, fire_at, interval_seconds, condition)
                VALUES (?, ?, ?, ?, ?, ?, 'Report back', 'Check the result.', ?, now() - interval '1 minute',
                    now() + interval '1 hour', CASE WHEN ? = 'at' THEN now() END,
                    CASE WHEN ? = 'check' THEN 600 END, ?::jsonb)
                """, id, workspaceId, session, agentId, requester, message, kind, kind, kind,
                condition == null ? null : json.writeValueAsString(condition));
        return id;
    }

    private Map<String, Object> wakeupState(UUID id) {
        return jdbc.queryForMap("SELECT *, next_eval_at > now() AS deferred FROM chat_wakeup WHERE id = ?", id);
    }

    private String wakeupInput(UUID id) {
        return jdbc.queryForObject("""
                SELECT m.content FROM chat_message m
                JOIN agent_task_queue t ON m.task_id=t.id AND t.chat_input_task_id=t.id
                WHERE m.wakeup_id=? AND m.role='user' AND m.message_kind='wakeup'
                """, String.class, id);
    }

    @Test
    void concurrentTicksProduceOneQuotedTurnAndRevalidateAccessAtClaim() throws Exception {
        UUID id = wakeup(peerUserId, "at", null);
        var start = new java.util.concurrent.CountDownLatch(1);
        try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = java.util.stream.IntStream.range(0, 6).mapToObj(i -> pool.submit(() -> {
                start.await();
                wakeups.process(id);
                return true;
            })).toList();
            start.countDown();
            for (var call : calls) assertThat(call.get()).isTrue();
        }
        var result = wakeupState(id);
        assertThat(result).containsEntry("status", "fired").containsEntry("end_reason", "time");
        assertThat(wakeupInput(id)).startsWith("[WAKEUP] ").contains("the time you set has come.",
                "> Please watch this.\n> Tell me tomorrow.", "Your instruction for this moment:\nCheck the result.");
        var task = jdbc.queryForObject("SELECT * FROM agent_task_queue WHERE id=?",
                (rs, i) -> TaskRecord.fromResultSet(rs), result.get("last_task_id"));
        assertThat(wakeups.checkClaim(task, workspaceId)).isTrue();
        jdbc.update("DELETE FROM agent_invocation_target WHERE agent_id=?", agentId);
        assertThat(wakeups.checkClaim(task, workspaceId)).isFalse();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_task_queue WHERE agent_id=?", Integer.class, agentId))
                .isOne();
    }

    @Test
    void failedInputWriteRollsBackEnqueueAndAllowsFreshDispatch() throws Exception {
        UUID id = wakeup(ownerUserId, "at", null);
        String name = "reject_wakeup_" + id.toString().replace("-", "");
        jdbc.execute("CREATE FUNCTION " + name + "() RETURNS trigger LANGUAGE plpgsql AS "
                + "$$ BEGIN RAISE EXCEPTION 'fixture failure'; END $$");
        try {
            jdbc.execute("CREATE TRIGGER " + name + " BEFORE INSERT ON chat_message FOR EACH ROW "
                    + "WHEN (NEW.wakeup_id='" + id + "') EXECUTE FUNCTION " + name + "()");
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> wakeups.process(id))
                    .hasStackTraceContaining("fixture failure");
            assertThat(wakeupState(id)).containsEntry("status", "active").containsEntry("last_task_id", null);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_task_queue WHERE agent_id=?", Integer.class, agentId))
                    .isZero();
        } finally {
            jdbc.execute("DROP TRIGGER IF EXISTS " + name + " ON chat_message");
            jdbc.execute("DROP FUNCTION " + name + "()");
        }
        wakeups.process(id);
        assertThat(wakeupState(id)).containsEntry("status", "fired");
    }

    @Test
    void runningCheckDefersEvenPastExpiryThenReportsOnceAfterCompletion() throws Exception {
        UUID id = wakeup(ownerUserId, "check", null);
        wakeups.process(id);
        var first = wakeupState(id);
        assertThat(first).containsEntry("status", "active").containsEntry("check_count", 1).containsEntry("deferred", true);
        assertThat(wakeupInput(id)).contains("Check: every 10m0s", "multica chat wakeup checkin " + id);
        jdbc.update("UPDATE chat_wakeup SET next_eval_at=now(), expires_at=now() WHERE id=?", id);
        wakeups.process(id);
        assertThat(wakeupState(id)).containsEntry("status", "active").containsEntry("deferred", true)
                .containsEntry("last_task_id", first.get("last_task_id"));
        jdbc.update("UPDATE agent_task_queue SET status='completed' WHERE id=?", first.get("last_task_id"));
        jdbc.update("UPDATE chat_wakeup SET next_eval_at=now() WHERE id=?", id);
        wakeups.process(id);
        var last = wakeupState(id);
        assertThat(last).containsEntry("status", "expired").containsEntry("check_count", 1);
        assertThat(jdbc.queryForObject("SELECT content FROM chat_message WHERE task_id=?", String.class,
                last.get("last_task_id"))).contains("the deadline", "last turn").doesNotContain("wakeup checkin");
    }

    @Test
    void revokedRequesterAndArchivedSessionDoNotEnqueue() throws Exception {
        UUID forbidden = wakeup(guestUserId, "at", null);
        UUID archived = wakeup(ownerUserId, "at", null);
        jdbc.update("UPDATE chat_session SET status='archived' WHERE id=?", wakeupState(archived).get("chat_session_id"));
        wakeups.process(forbidden);
        wakeups.process(archived);
        assertThat(wakeupState(forbidden)).containsEntry("status", "failed").containsEntry("end_reason", "permission_revoked");
        assertThat(wakeupState(archived)).containsEntry("status", "cancelled").containsEntry("end_reason", "session_archived");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_task_queue WHERE agent_id=?", Integer.class, agentId))
                .isZero();
    }

    @Test
    void issueVisibilityIsCheckedBeforeEvaluationAndAgainBeforeDelivery() throws Exception {
        UUID project = jdbc.queryForObject("INSERT INTO project (workspace_id,title) VALUES (?, 'Private') RETURNING id",
                UUID.class, workspaceId);
        UUID issue = jdbc.queryForObject("""
                INSERT INTO issue (workspace_id, title, creator_type, creator_id, status, project_id)
                VALUES (?, 'Watched', 'member', ?, 'done', ?) RETURNING id
                """, UUID.class, workspaceId, ownerUserId, project);
        try {
            var condition = Map.of("type", "issue", "issue_id", issue, "identifier", "CHT-1", "state", "done");
            UUID first = wakeup(peerUserId, "condition", condition);
            UUID second = wakeup(peerUserId, "condition", condition);
            wakeups.process(first);
            assertThat(wakeupInput(first)).contains("CHT-1 is done", "Observed by the platform", "\"status\":\"done\"");
            var task = jdbc.queryForObject("SELECT * FROM agent_task_queue WHERE id=?",
                    (rs, i) -> TaskRecord.fromResultSet(rs), wakeupState(first).get("last_task_id"));
            assertThat(wakeups.checkClaim(task, workspaceId)).isTrue();
            jdbc.update("UPDATE project SET visibility='private' WHERE id=?", project);
            assertThat(wakeups.checkClaim(task, workspaceId)).isFalse();
            wakeups.process(second);
            assertThat(wakeupState(second)).containsEntry("status", "failed").containsEntry("end_reason", "access_lost");
        } finally {
            jdbc.update("DELETE FROM issue WHERE id=?", issue);
            jdbc.update("DELETE FROM project WHERE id=?", project);
        }
    }

    @Test
    void checksRequireANewResultForTheCurrentHead() throws Exception {
        UUID pr = jdbc.queryForObject("""
                INSERT INTO github_pull_request (workspace_id, installation_id, repo_owner, repo_name, pr_number,
                        title, state, html_url, pr_created_at, pr_updated_at, head_sha, snapshot_head_sha, checks_rollup_state)
                VALUES (?, 123, 'Widgets', 'Review', 5, 'Example', 'open', 'https://example.test/5', now(), now(),
                        'first', 'first', 'SUCCESS') RETURNING id
                """, UUID.class, workspaceId);
        try {
            UUID id = wakeup(ownerUserId, "condition", Map.of("type", "pull_request", "event", "checks_finished",
                    "repo", "widgets/review", "number", 5));
            var row = jdbc.queryForObject("SELECT * FROM chat_wakeup WHERE id=?",
                    (rs, i) -> ChatWakeupService.mapWakeupRow(rs, false, false), id);
            wakeups.registered(row, ownerUserId);
            wakeups.process(id);
            assertThat(wakeupState(id)).containsEntry("status", "active")
                    .containsEntry("condition_state", "checks:first:SUCCESS:0");
            jdbc.update("UPDATE github_pull_request SET head_sha='second' WHERE id=?", pr);
            jdbc.update("UPDATE chat_wakeup SET next_eval_at=now() WHERE id=?", id);
            wakeups.process(id);
            assertThat(wakeupState(id)).containsEntry("condition_state", "").containsEntry("status", "active")
                    .containsEntry("last_error", "Waiting for a check snapshot of the pull request's current head");
            jdbc.update("UPDATE github_pull_request SET snapshot_head_sha=head_sha, checks_rollup_state='FAILURE' WHERE id=?", pr);
            jdbc.update("UPDATE chat_wakeup SET next_eval_at=now() WHERE id=?", id);
            wakeups.process(id);
            assertThat(wakeupState(id)).containsEntry("status", "fired").containsEntry("last_error", null);
            assertThat(wakeupInput(id)).contains("\"checks\":\"failure\"", "\"head_sha\":\"second\"");
        } finally {
            jdbc.update("DELETE FROM github_pull_request WHERE id=?", pr);
        }
    }

    @Test
    void repliesMatchTheRequestedMemberAndOnlyCompletedStagesTrigger() throws Exception {
        UUID issue = jdbc.queryForObject("""
                INSERT INTO issue (workspace_id, title, creator_type, creator_id)
                VALUES (?, 'Parent', 'member', ?) RETURNING id
                """, UUID.class, workspaceId, ownerUserId);
        try {
            UUID stage = wakeup(ownerUserId, "condition", Map.of("type", "children_done", "stage", 2,
                    "issue_id", issue, "identifier", "CHT-1"));
            UUID reply = wakeup(ownerUserId, "condition", Map.of("type", "issue_reply", "author_id", peerUserId,
                    "issue_id", issue, "identifier", "CHT-1", "since", "2025-01-01T00:00:00Z"));
            String child = """
                    INSERT INTO issue (workspace_id, title, creator_type, creator_id, parent_issue_id, stage, status, number)
                    VALUES (?, 'Child', 'member', ?, ?, ?, ?, ?)
                    """;
            String comment = """
                    INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content)
                    VALUES (?, ?, 'member', ?, ?)
                    """;
            jdbc.update(child, workspaceId, ownerUserId, issue, 1, "done", 11);
            jdbc.update(comment, workspaceId, issue, ownerUserId, "Wrong author");
            wakeups.process(stage);
            wakeups.process(reply);
            assertThat(wakeupState(stage)).containsEntry("status", "active");
            assertThat(wakeupState(reply)).containsEntry("status", "active");
            jdbc.update(child, workspaceId, ownerUserId, issue, 2, "cancelled", 12);
            jdbc.update(child, workspaceId, ownerUserId, issue, 3, "in_progress", 13);
            jdbc.update(comment, workspaceId, issue, peerUserId, "First match");
            jdbc.update(comment, workspaceId, issue, peerUserId, "Second match");
            jdbc.update("UPDATE chat_wakeup SET next_eval_at=now() WHERE id IN (?,?)", stage, reply);
            wakeups.process(stage);
            wakeups.process(reply);
            assertThat(wakeupInput(stage)).contains("\"finished\":2", "\"total\":2");
            assertThat(wakeupInput(reply)).contains("First match").doesNotContain("Wrong author", "Second match");
        } finally {
            jdbc.update("DELETE FROM comment WHERE issue_id=?", issue);
            jdbc.update("DELETE FROM issue WHERE parent_issue_id=? OR id=?", issue, issue);
        }
    }

    @Test
    void runConditionWaitsForTerminalState() throws Exception {
        UUID first = wakeup(ownerUserId, "at", null);
        wakeups.process(first);
        Object task = wakeupState(first).get("last_task_id");
        UUID watching = wakeup(ownerUserId, "condition", Map.of("type", "run", "task_id", task));
        wakeups.process(watching);
        assertThat(wakeupState(watching)).containsEntry("status", "active");
        jdbc.update("UPDATE agent_task_queue SET status='cancelled' WHERE id=?", task);
        jdbc.update("UPDATE chat_wakeup SET next_eval_at=now() WHERE id=?", watching);
        wakeups.process(watching);
        assertThat(wakeupInput(watching)).contains("run " + task + " ends", "\"status\":\"cancelled\"");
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
