package ai.multica.server.daemon;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.IsolatedTestSchema;
import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.channels.GitHubAndVcsService;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.DaemonWakeupEvent;
import ai.multica.server.tasks.TaskCancellationActor;
import ai.multica.server.tasks.TaskQueueService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationListener;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.PayloadApplicationEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=${MULTICA_TEST_REDIS_URL:}",
            "MULTICA_CLOUD_URL=",
            "GITHUB_APP_SLUG=fixture",
            "GITHUB_APP_BOT_USER_ID=12345",
            "JWT_SECRET=daemon-runtimes-integration-test-jwt-secret-key",
            "ACCESS_ALLOWED_EMAILS=",
            "MULTICA_VCS_SECRET_KEY=0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20",
            "MULTICA_PLUGIN_SECRET_KEY=2122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f40"
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class DaemonAndRuntimesIntegrationTest {
    private static final java.util.concurrent.atomic.AtomicInteger environmentReads = new java.util.concurrent.atomic.AtomicInteger();
    private static HttpServer mockQoderServer;
    private static String mockQoderBaseUrl;

    @LocalServerPort private int port;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private ObjectMapper json;
    @Autowired private SessionTokens sessionTokens;
    @Autowired private RequestMappingHandlerMapping handlerMapping;
    @Autowired private ConfigurableApplicationContext events;
    @Autowired private RuntimeManagementService runtimeManagementService;
    @Autowired private TaskQueueService taskQueue;
    @Autowired private org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails database;
    @Autowired private QoderConnections connections;
    @Autowired private GitHubAndVcsService github;
    @Autowired private VcsSecretBox secretBox;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    private UUID workspaceId;
    private UUID otherWorkspaceId;
    private UUID ownerUserId;
    private UUID memberUserId;
    private String ownerJwt;
    private String memberJwt;
    private String ownerFullPat;
    private String ownerMcpOnlyPat;
    private String daemonToken;
    private String daemonId;

    @BeforeAll
    static void startMockQoderServer() throws Exception {
        mockQoderServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockQoderServer.createContext("/api/v1/cloud/environments/env_demo123", exchange -> {
            environmentReads.incrementAndGet();
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            int status = "Bearer qpat_valid_secret_token".equals(auth) ? 200 : 401;
            byte[] body = (status == 200
                            ? "{\"id\":\"env_demo123\",\"name\":\"Prod Env\"}"
                            : "{\"error\":\"unauthorized\"}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        mockQoderServer.createContext("/api/v1/cloud/environments", exchange -> {
            byte[] body = "{\"data\":[{\"id\":\"env_demo123\",\"name\":\"Prod Env\"}]}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        mockQoderServer.createContext("/api/v1/cloud/agents", exchange -> {
            byte[] body = "{\"data\":[{\"id\":\"agent_cloud1\",\"name\":\"Qoder Reviewer\"}]}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        mockQoderServer.start();
        mockQoderBaseUrl = "http://127.0.0.1:" + mockQoderServer.getAddress().getPort() + "/api/v1/cloud";
    }

    @AfterAll
    static void stopMockQoderServer() {
        if (mockQoderServer != null) {
            mockQoderServer.stop(0);
        }
    }

    @BeforeEach
    void setUp() {
        runtimeManagementService.setExtraAllowedQoderUrlsForTesting(Set.of(mockQoderBaseUrl));

        workspaceId = UUID.randomUUID();
        otherWorkspaceId = UUID.randomUUID();
        ownerUserId = UUID.randomUUID();
        memberUserId = UUID.randomUUID();
        daemonId = "daemon-host-" + workspaceId;

        String ownerEmail = ownerUserId + "@daemon.test";
        String memberEmail = memberUserId + "@daemon.test";

        jdbc.update(
                "INSERT INTO \"user\" (id, name, email) VALUES (?, 'Daemon Owner', ?), (?, 'Workspace Member', ?)",
                ownerUserId, ownerEmail, memberUserId, memberEmail);
        jdbc.update(
                "INSERT INTO workspace (id, name, slug, issue_prefix, repos) VALUES (?, 'Daemon WS', ?, 'DMN', '[{\"url\":\"https://github.com/multica-ai/multica.git\",\"description\":\"Main repo\"}]'::jsonb), (?, 'Other WS', ?, 'OTH', '[]'::jsonb)",
                workspaceId, "dmn-" + workspaceId, otherWorkspaceId, "oth-" + otherWorkspaceId);
        jdbc.update(
                "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner'), (?, ?, 'member')",
                workspaceId, ownerUserId, workspaceId, memberUserId);

        ownerJwt = sessionTokens.issue(ownerUserId, ownerEmail, "Daemon Owner");
        memberJwt = sessionTokens.issue(memberUserId, memberEmail, "Workspace Member");

        ownerFullPat = "mul_" + UUID.randomUUID().toString().replace("-", "");
        ownerMcpOnlyPat = "mul_" + UUID.randomUUID().toString().replace("-", "");
        jdbc.update(
                "INSERT INTO personal_access_token (user_id, name, token_hash, token_prefix, scopes) VALUES (?, 'Full CLI', ?, 'mul_full', ARRAY['full']::text[]), (?, 'MCP Read', ?, 'mul_mcp', ARRAY['mcp:read']::text[])",
                ownerUserId, AccountPolicy.hash(ownerFullPat),
                ownerUserId, AccountPolicy.hash(ownerMcpOnlyPat));

        daemonToken = DaemonRuntimeCatalog.generateDaemonToken();
        jdbc.update(
                "INSERT INTO daemon_token (token_hash, workspace_id, daemon_id, owner_id, expires_at) VALUES (?, ?, ?, ?, now() + interval '1 hour')",
                AccountPolicy.hash(daemonToken), workspaceId, daemonId, ownerUserId);
    }

    @AfterEach
    void tearDown() {
        runtimeManagementService.setExtraAllowedQoderUrlsForTesting(Set.of());
        // Clean up strictly rows belonging to our per-test workspaces and users.
        for (UUID ws : List.of(workspaceId, otherWorkspaceId)) {
            jdbc.update("DELETE FROM task_token WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM chat_wakeup WHERE workspace_id=?", ws);
            jdbc.update("DELETE FROM chat_message WHERE chat_session_id IN (SELECT id FROM chat_session WHERE workspace_id=?)", ws);
            jdbc.update(
                    "DELETE FROM task_message WHERE task_id IN (SELECT q.id FROM agent_task_queue q JOIN agent a ON a.id = q.agent_id WHERE a.workspace_id = ?)",
                    ws);
            jdbc.update(
                    "DELETE FROM task_usage WHERE task_id IN (SELECT q.id FROM agent_task_queue q JOIN agent a ON a.id = q.agent_id WHERE a.workspace_id = ?)",
                    ws);
            jdbc.update(
                    "DELETE FROM task_context_receipt WHERE task_id IN (SELECT q.id FROM agent_task_queue q JOIN agent a ON a.id = q.agent_id WHERE a.workspace_id = ?)",
                    ws);
            jdbc.update("DELETE FROM task_supplement_capability WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM task_supplement WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM issue_environment_command WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM issue_environment WHERE workspace_id = ?", ws);
            jdbc.update(
                    "DELETE FROM agent_task_queue WHERE agent_id IN (SELECT id FROM agent WHERE workspace_id = ?)",
                    ws);
            jdbc.update("DELETE FROM activity_log WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM comment WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM issue WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM issue_status WHERE workspace_id = ?", ws);
            jdbc.update(
                    "DELETE FROM skill_file WHERE skill_id IN (SELECT id FROM skill WHERE workspace_id = ?)",
                    ws);
            jdbc.update("DELETE FROM chat_session WHERE workspace_id=?", ws);
            jdbc.update("DELETE FROM skill WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM agent_invocation_target WHERE agent_id IN (SELECT id FROM agent WHERE workspace_id=?)", ws);
            jdbc.update("DELETE FROM agent WHERE workspace_id = ?", ws);
            jdbc.update(
                    "DELETE FROM runtime_rate_limit WHERE runtime_id IN (SELECT id FROM agent_runtime WHERE workspace_id = ?)",
                    ws);
            jdbc.update("DELETE FROM agent_runtime WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM runtime_profile WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM cloud_agent_connection WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM workspace_mcp_server WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM daemon_token WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM member WHERE workspace_id = ?", ws);
            jdbc.update("DELETE FROM workspace WHERE id = ?", ws);
        }
        for (UUID uid : List.of(ownerUserId, memberUserId)) {
            jdbc.update("DELETE FROM personal_access_token WHERE user_id = ?", uid);
            jdbc.update("DELETE FROM \"user\" WHERE id = ?", uid);
        }
    }

    // =========================================================================
    // 1. Complete 81-Route Inventory & Daemon Auth Boundary
    // =========================================================================

    @Test
    void registersAll81DaemonRuntimeProfileAndQoderRoutesAndEnforcesAuthMatrix() throws Exception {
        Set<String> mapped = new TreeSet<>();
        for (var entry : handlerMapping.getHandlerMethods().entrySet()) {
            Class<?> beanType = entry.getValue().getBeanType();
            if (!beanType.getPackageName().equals("ai.multica.server.daemon")) {
                continue;
            }
            for (var method : entry.getKey().getMethodsCondition().getMethods()) {
                for (String pattern : entry.getKey().getPatternValues()) {
                    mapped.add(method.name() + " " + pattern);
                }
            }
        }

        List<String> expectedTsvRoutes = List.of(
                // 46 /api/daemon/* routes
                "GET /api/daemon/autopilot-runs/{runId}/gc-check",
                "GET /api/daemon/chat-sessions/{sessionId}/gc-check",
                "POST /api/daemon/claim",
                "POST /api/daemon/deregister",
                "POST /api/daemon/heartbeat",
                "GET /api/daemon/issues/{issueId}/gc-check",
                "POST /api/daemon/register",
                "POST /api/daemon/runtimes/{runtimeId}/environment-commands/claim",
                "POST /api/daemon/runtimes/{runtimeId}/environment-commands/{commandId}/result",
                "POST /api/daemon/runtimes/{runtimeId}/local-skills/import/{requestId}/result",
                "POST /api/daemon/runtimes/{runtimeId}/local-skills/{requestId}/result",
                "POST /api/daemon/runtimes/{runtimeId}/models/{requestId}/result",
                "POST /api/daemon/runtimes/{runtimeId}/recover-orphans",
                "POST /api/daemon/runtimes/{runtimeId}/tasks/claim",
                "GET /api/daemon/runtimes/{runtimeId}/tasks/pending",
                "POST /api/daemon/runtimes/{runtimeId}/tasks/{taskId}/prepare-lease",
                "POST /api/daemon/runtimes/{runtimeId}/tasks/{taskId}/skill-bundles/resolve",
                "POST /api/daemon/runtimes/{runtimeId}/update/{updateId}/result",
                "POST /api/daemon/tasks/claim",
                "POST /api/daemon/tasks/{taskId}/cancel-ack",
                "POST /api/daemon/tasks/{taskId}/complete",
                "POST /api/daemon/tasks/{taskId}/context-receipt",
                "POST /api/daemon/tasks/{taskId}/environment-configs",
                "POST /api/daemon/tasks/{taskId}/environments",
                "POST /api/daemon/tasks/{taskId}/fail",
                "GET /api/daemon/tasks/{taskId}/gc-check",
                "POST /api/daemon/tasks/{taskId}/messages",
                "GET /api/daemon/tasks/{taskId}/messages",
                "POST /api/daemon/tasks/{id}/plugin-hooks",
                "GET /api/daemon/tasks/{id}/plugin-mcp/{contributionId}/credential",
                "POST /api/daemon/tasks/{taskId}/progress",
                "POST /api/daemon/tasks/{taskId}/rate-limits",
                "POST /api/daemon/tasks/{taskId}/session",
                "POST /api/daemon/tasks/{taskId}/start",
                "GET /api/daemon/tasks/{taskId}/status",
                "POST /api/daemon/tasks/{taskId}/supplements/claim",
                "POST /api/daemon/tasks/{taskId}/supplements/{commentId}/ack",
                "POST /api/daemon/tasks/{taskId}/usage",
                "POST /api/daemon/tasks/{taskId}/wait-local-directory",
                "GET /api/daemon/workspaces",
                "POST /api/daemon/workspaces/{workspaceId}/gc-check",
                "POST /api/daemon/workspaces/{workspaceId}/github/repo-token",
                "POST /api/daemon/workspaces/{workspaceId}/issues/gc-check",
                "GET /api/daemon/workspaces/{workspaceId}/repos",
                "GET /api/daemon/workspaces/{workspaceId}/runtime-profiles",
                "GET /api/daemon/ws",
                // 21 /api/runtimes/* routes
                "GET /api/runtimes/",
                "PATCH /api/runtimes/{runtimeId}/",
                "DELETE /api/runtimes/{runtimeId}/",
                "GET /api/runtimes/{runtimeId}/activity",
                "POST /api/runtimes/{runtimeId}/archive-agents-and-delete",
                "POST /api/runtimes/{runtimeId}/local-skills",
                "POST /api/runtimes/{runtimeId}/local-skills/import",
                "GET /api/runtimes/{runtimeId}/local-skills/import/{requestId}",
                "GET /api/runtimes/{runtimeId}/local-skills/{requestId}",
                "POST /api/runtimes/{runtimeId}/models",
                "GET /api/runtimes/{runtimeId}/models/{requestId}",
                "GET /api/runtimes/{runtimeId}/rate-limits",
                "POST /api/runtimes/{runtimeId}/revoke-workspace-access",
                "POST /api/runtimes/{runtimeId}/unbind-agents-and-delete",
                "GET /api/runtimes/{runtimeId}/update",
                "POST /api/runtimes/{runtimeId}/update",
                "GET /api/runtimes/{runtimeId}/update/{updateId}",
                "POST /api/runtimes/{runtimeId}/update/{updateId}/cancel",
                "GET /api/runtimes/{runtimeId}/usage",
                "GET /api/runtimes/{runtimeId}/usage/by-agent",
                "GET /api/runtimes/{runtimeId}/usage/by-hour",
                // 6 /api/workspaces/{id}/runtime-profiles* routes
                "GET /api/workspaces/{id}/runtime-profiles",
                "POST /api/workspaces/{id}/runtime-profiles",
                "PATCH /api/workspaces/{id}/runtime-profiles/{profileId}",
                "PUT /api/workspaces/{id}/runtime-profiles/{profileId}",
                "DELETE /api/workspaces/{id}/runtime-profiles/{profileId}",
                "GET /api/workspaces/{id}/runtime-profiles/{profileId}",
                // 8 /api/workspaces/{id}/qoder* routes
                "GET /api/workspaces/{id}/qoder",
                "PUT /api/workspaces/{id}/qoder",
                "DELETE /api/workspaces/{id}/qoder",
                "GET /api/workspaces/{id}/qoder/agents",
                "POST /api/workspaces/{id}/qoder/check",
                "POST /api/workspaces/{id}/qoder/environments",
                "POST /api/workspaces/{id}/qoder/resume",
                "POST /api/workspaces/{id}/qoder/stop");

        assertThat(expectedTsvRoutes).hasSize(81);
        assertThat(mapped).containsAll(expectedTsvRoutes);
        assertThat(mapped).contains(
                "GET /api/runtimes",
                "PATCH /api/runtimes/{runtimeId}",
                "DELETE /api/runtimes/{runtimeId}");

        // Auth checks on /api/daemon/workspaces:
        // 1) No auth -> 401
        assertThat(send("GET", "/api/daemon/workspaces", null, null, Map.of()).statusCode())
                .isEqualTo(401);
        // 2) Cookie auth -> 401 (daemon routes reject browser cookies)
        HttpRequest cookieReq = HttpRequest.newBuilder(uri("/api/daemon/workspaces"))
                .header("Cookie", "multica_auth=" + ownerJwt)
                .GET()
                .build();
        assertThat(http.send(cookieReq, HttpResponse.BodyHandlers.ofString()).statusCode())
                .isEqualTo(401);
        // 3) mat_ task token -> 401
        assertThat(send("GET", "/api/daemon/workspaces", "mat_fake123", null, Map.of()).statusCode())
                .isEqualTo(401);
        // 4) MCP-only PAT -> 403
        assertThat(send("GET", "/api/daemon/workspaces", ownerMcpOnlyPat, null, Map.of()).statusCode())
                .isEqualTo(403);
        // 5) Full PAT -> 200
        assertThat(send("GET", "/api/daemon/workspaces", ownerFullPat, null, Map.of()).statusCode())
                .isEqualTo(200);
        // 6) JWT -> 200
        assertThat(send("GET", "/api/daemon/workspaces", ownerJwt, null, Map.of()).statusCode())
                .isEqualTo(200);
        // 7) mdt_ daemon token -> 200 on its workspace, 403 on otherWorkspaceId
        HttpResponse<String> mdtWs = send("GET", "/api/daemon/workspaces", daemonToken, null, Map.of());
        assertThat(mdtWs.statusCode()).isEqualTo(200);
        JsonNode mdtWsJson = json.readTree(mdtWs.body());
        assertThat(mdtWsJson.isArray()).isTrue();
        assertThat(mdtWsJson.get(0).path("id").asText()).isEqualTo(workspaceId.toString());

        assertThat(send("GET", "/api/daemon/workspaces/" + otherWorkspaceId + "/repos", daemonToken, null, Map.of())
                        .statusCode())
                .isEqualTo(404);
    }

    // =========================================================================
    // 2. Register, Heartbeat, Workspaces ETag/304, GC Checks & Deregister
    // =========================================================================

    @Test
    void daemonLifecycleRegisterHeartbeatWorkspacesEtagGcChecksAndDeregister() throws Exception {
        // Register 2 runtimes (claude + codex)
        Map<String, Object> registerBody = Map.of(
                "workspace_id", workspaceId.toString(),
                "daemon_id", daemonId,
                "device_name", "Mac Studio M2",
                "runtimes", List.of(
                        Map.of("name", "Claude CLI", "type", "claude", "version", "1.0.12", "status", "online"),
                        Map.of("name", "Codex CLI", "type", "codex", "version", "0.42.0", "status", "online")));
        HttpResponse<String> regRes = send("POST", "/api/daemon/register", ownerFullPat, registerBody, Map.of());
        assertThat(regRes.statusCode()).isEqualTo(200);
        JsonNode regJson = json.readTree(regRes.body());
        assertThat(regJson.path("runtimes").size()).isEqualTo(2);
        String claudeRuntimeId = regJson.path("runtimes").get(0).path("id").asText();
        String codexRuntimeId = regJson.path("runtimes").get(1).path("id").asText();

        // Heartbeat with mdt_ daemon token
        HttpResponse<String> hbRes = send(
                "POST",
                "/api/daemon/heartbeat",
                daemonToken,
                Map.of("runtime_id", claudeRuntimeId),
                Map.of());
        assertThat(hbRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(hbRes.body()).path("status").asText()).isEqualTo("ok");

        // Workspaces weak ETag + 304 Not Modified
        HttpResponse<String> wsRes = send("GET", "/api/daemon/workspaces", ownerFullPat, null, Map.of());
        assertThat(wsRes.statusCode()).isEqualTo(200);
        String etag = wsRes.headers().firstValue("ETag").orElse("");
        assertThat(etag).startsWith("W/\"");
        assertThat(wsRes.headers().firstValue("Cache-Control").orElse("")).contains("private");

        HttpResponse<String> ws304 = send(
                "GET", "/api/daemon/workspaces", ownerFullPat, null, Map.of("If-None-Match", etag));
        assertThat(ws304.statusCode()).isEqualTo(304);

        // Workspace repos & GitHub repo-token fallback (managed: false when GitHub App unconfigured)
        HttpResponse<String> reposRes = send(
                "GET", "/api/daemon/workspaces/" + workspaceId + "/repos", daemonToken, null, Map.of());
        assertThat(reposRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(reposRes.body()).path("repos").get(0).path("url").asText())
                .isEqualTo("https://github.com/multica-ai/multica.git");

        HttpResponse<String> ghTokRes = send(
                "POST",
                "/api/daemon/workspaces/" + workspaceId + "/github/repo-token",
                daemonToken,
                Map.of("repo_url", "https://github.com/multica-ai/multica.git"),
                Map.of());
        assertThat(ghTokRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(ghTokRes.body()).path("managed").asBoolean()).isFalse();

        // Create an issue and verify single + batch GC check endpoints
        UUID issueId = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO issue (id, workspace_id, number, title, status, priority, creator_type, creator_id) VALUES (?, ?, 1, 'Fix bug', 'in_progress', 'medium', 'member', ?)",
                issueId, workspaceId, ownerUserId);

        HttpResponse<String> issueGc = send(
                "GET", "/api/daemon/issues/" + issueId + "/gc-check", daemonToken, null, Map.of());
        assertThat(issueGc.statusCode()).isEqualTo(200);
        assertThat(json.readTree(issueGc.body()).path("status").asText()).isEqualTo("in_progress");

        HttpResponse<String> batchIssueGc = send(
                "POST",
                "/api/daemon/workspaces/" + workspaceId + "/issues/gc-check",
                daemonToken,
                Map.of("issue_ids", List.of(issueId.toString(), UUID.randomUUID().toString())),
                Map.of());
        assertThat(batchIssueGc.statusCode()).isEqualTo(200);
        JsonNode batchIssues = json.readTree(batchIssueGc.body()).path("issues");
        assertThat(batchIssues.size()).isEqualTo(2);
        assertThat(batchIssues.get(0).path("found").asBoolean()).isTrue();
        assertThat(batchIssues.get(1).path("found").asBoolean()).isFalse();

        HttpResponse<String> batchWsGc = send(
                "POST",
                "/api/daemon/workspaces/" + workspaceId + "/gc-check",
                daemonToken,
                Map.of("task_ids", List.of(UUID.randomUUID().toString())),
                Map.of());
        assertThat(batchWsGc.statusCode()).isEqualTo(200);
        assertThat(json.readTree(batchWsGc.body()).path("tasks").get(0).path("found").asBoolean())
                .isFalse();

        // Deregister codex runtime
        assertThat(send("POST", "/api/daemon/deregister", daemonToken,
                Map.of("runtime_id", codexRuntimeId), Map.of()).statusCode()).isEqualTo(400);
        HttpResponse<String> deregRes = send(
                "POST",
                "/api/daemon/deregister",
                daemonToken,
                Map.of("runtime_ids", List.of(codexRuntimeId)),
                Map.of());
        assertThat(deregRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(deregRes.body()).path("status").asText()).isEqualTo("ok");
        String codexStatus = jdbc.queryForObject(
                "SELECT status FROM agent_runtime WHERE id = ?",
                String.class,
                UUID.fromString(codexRuntimeId));
        assertThat(codexStatus).isEqualTo("offline");
    }

    // =========================================================================
    // 3. Task Claim (MUL-9501), mat_ Token Issuance & Full Task Lifecycle
    // =========================================================================

    @Test
    void revokedChatWakeupIsHiddenAndFailsBeforeAnyTokenIsMinted() throws Exception {
        UUID runtime = registerSingleRuntime("claude");
        UUID agent = jdbc.queryForObject("""
                INSERT INTO agent (workspace_id,name,runtime_mode,runtime_id,owner_id,permission_mode)
                VALUES (?, 'Private agent', 'local', ?, ?, 'public_to') RETURNING id
                """, UUID.class, workspaceId, runtime, ownerUserId);
        UUID session = jdbc.queryForObject("""
                INSERT INTO chat_session (workspace_id, agent_id, creator_id) VALUES (?, ?, ?) RETURNING id
                """, UUID.class, workspaceId, agent, memberUserId);
        UUID task = UUID.randomUUID();
        UUID root = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, chat_session_id, status, priority,
                    originator_user_id, accountable_user_id, chat_input_task_id)
                VALUES (?, ?, ?, ?, 'queued', 2, ?, ?, ?)
                """, task, agent, runtime, session, memberUserId, memberUserId, root);
        UUID wakeup = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO chat_wakeup (id, workspace_id, chat_session_id, agent_id, requester_id, title, instruction,
                    kind, status, fire_at, next_eval_at, expires_at, last_task_id)
                VALUES (?, ?, ?, ?, ?, 'Recheck', 'Inspect the result', 'at', 'fired', now(), now(), now(), ?)
                """, wakeup, workspaceId, session, agent, memberUserId, root);
        jdbc.update("""
                INSERT INTO chat_message (chat_session_id, role, task_id, content, message_kind, wakeup_id)
                VALUES (?, 'user', ?, 'private-wakeup-input', 'wakeup', ?)
                """, session, root, wakeup);
        jdbc.update("INSERT INTO agent_invocation_target(agent_id, target_type, target_id) VALUES (?, 'workspace', ?)",
                agent, workspaceId);
        var allowed = send("GET", "/api/daemon/runtimes/" + runtime + "/tasks/pending", ownerFullPat, null, Map.of());
        assertThat(allowed.statusCode()).isEqualTo(200);
        assertThat(allowed.body()).contains(task.toString());
        jdbc.update("DELETE FROM agent_invocation_target WHERE agent_id=?", agent);
        var pending = send("GET", "/api/daemon/runtimes/" + runtime + "/tasks/pending", ownerFullPat, null, Map.of());
        assertThat(pending.statusCode()).isEqualTo(200);
        assertThat(pending.body()).doesNotContain("private-wakeup-input");
        var claim = send("POST", "/api/daemon/tasks/claim", ownerFullPat,
                Map.of("daemon_id", daemonId, "runtime_ids", List.of(runtime.toString()), "max_tasks", 1), Map.of());
        assertThat(claim.statusCode()).isEqualTo(200);
        assertThat(claim.body()).doesNotContain("private-wakeup-input", "auth_token");
        assertThat(jdbc.queryForMap("SELECT status, failure_reason FROM agent_task_queue WHERE id=?", task))
                .containsEntry("status", "failed").containsEntry("failure_reason", "invalid_task_identity");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM task_token WHERE task_id=?", Integer.class, task)).isZero();
    }

    private void assertUsageCorrections(UUID taskId, UUID issueId) throws Exception {
        String path = "/api/daemon/tasks/" + taskId + "/usage";
        List<WorkspaceEvent> changes = new java.util.concurrent.CopyOnWriteArrayList<>();
        ApplicationListener<PayloadApplicationEvent<?>> capture = event -> {
            if (event.getPayload() instanceof WorkspaceEvent row && row.workspaceId().equals(workspaceId)
                    && row.type().startsWith("task:usage") && taskId.toString().equals(row.payload().get("task_id"))) {
                changes.add(row);
            }
        };
        events.addApplicationListener(capture);
        try {
            assertThat(send("POST", path, daemonToken, Map.of(), Map.of()).statusCode()).isEqualTo(200);
            assertThat(send("POST", path, daemonToken, Map.of("usage", List.of()), Map.of()).statusCode()).isEqualTo(200);
            assertThat(changes).isEmpty();
            var report = Map.of("snapshot", true, "usage", List.of(
                    Map.of("provider", " QODER_CLOUD ", "model", "", "credits_micros", 375_000),
                    Map.of("model", "Foo", "input_tokens", 45, "cost_usd_ticks", 19),
                    Map.of("provider", " ", "model", "Foo", "input_tokens", 4, "credits_micros", 0, "cost_usd_ticks", 0),
                    Map.of("model", "foo", "input_tokens", 1, "cost_usd_ticks", 7, "credits_micros", -1)));
            HttpResponse<String> result = send("POST", path, daemonToken, report, Map.of());
            assertThat(result.statusCode()).isEqualTo(200);
            assertThat(json.readTree(result.body()).path("status").asText()).isEqualTo("ok");
            assertThat(changes).containsExactly(new WorkspaceEvent(workspaceId, "task:usage", "system", null,
                    Map.of("task_id", taskId.toString(), "issue_id", issueId.toString())));
            assertThat(jdbc.queryForObject("""
                    SELECT credits_micros FROM task_usage WHERE task_id=? AND provider='qoder_cloud' AND model=''
                    """, Long.class, taskId)).isEqualTo(375_000);
            assertThat(jdbc.queryForObject("""
                    SELECT input_tokens FROM task_usage WHERE task_id=? AND provider='claude' AND model='Foo'
                        AND cost_usd_ticks IS NULL AND credits_micros=0
                    """, Long.class, taskId)).isEqualTo(4);
            assertThat(jdbc.queryForObject("""
                    SELECT input_tokens FROM task_usage WHERE task_id=? AND provider='claude' AND model='foo'
                        AND cost_usd_ticks=7 AND credits_micros IS NULL
                    """, Long.class, taskId)).isEqualTo(1);
        } finally {
            events.removeApplicationListener(capture);
        }
    }

    @Test
    void joinedWakeupPromptOmitsEmptyNotesAndKeepsParagraphsInOrder() throws Exception {
        var context = json.readTree("""
                {"wakeup_joined":[{"note":" First "},{"note":"  "},{"note":"Second"}]}
                """);
        assertThat(DaemonClaimAndLifecycleService.joinedWakeupNotes(context)).isEqualTo("First\n\nSecond");
        assertThat(DaemonClaimAndLifecycleService.joinedWakeupNotes(json.createObjectNode())).isEmpty();
    }

    @Test
    void claimIssuesTaskTokenHydratesPayloadAndExecutesFullLifecycleAutoRetryAndCancelAck()
            throws Exception {
        UUID runtimeId = registerSingleRuntime("claude");
        jdbc.update("""
                UPDATE workspace SET context='Workspace instructions', settings='{"agent_git_identity_mode":"bot"}'
                WHERE id=?
                """, workspaceId);
        jdbc.update("""
                INSERT INTO issue_status(workspace_id,key,name,description,category,color,position,archived_at)
                SELECT ?, 'custom_'||n, 'Status '||n, 'Stage '||n, 'started', '#123456', n,
                       CASE WHEN n=32 THEN now() END FROM generate_series(1,32) n
                """, workspaceId);
        UUID agentId = UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status, custom_env, custom_args)
                VALUES (?, ?, 'Claude Engineer', 'local', ?, ?, 'idle', '{"FOO_TOKEN":"bar123"}'::jsonb, '["--verbose"]'::jsonb)
                """,
                agentId, workspaceId, runtimeId, ownerUserId);

        UUID issueId = UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO issue (id, workspace_id, number, title, status, priority, assignee_type, assignee_id, creator_type, creator_id)
                VALUES (?, ?, 10, 'Implement daemon routes', 'todo', 'high', 'agent', ?, 'member', ?)
                """,
                issueId, workspaceId, agentId, ownerUserId);

        UUID taskId = UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, issue_id, status, priority, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, ?, 'queued', 5, ?, ?)
                """,
                taskId, agentId, runtimeId, issueId, ownerUserId, ownerUserId);

        // 1) Pending tasks view sees the queued task (without minting tokens)
        HttpResponse<String> pendingRes = send(
                "GET", "/api/daemon/runtimes/" + runtimeId + "/tasks/pending", ownerFullPat, null, Map.of());
        assertThat(pendingRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pendingRes.body()).size()).isEqualTo(1);

        // 2) Batch claim mints mat_ task_token and hydrates agent env/args & issue
        HttpResponse<String> claimRes = send(
                "POST",
                "/api/daemon/tasks/claim",
                ownerFullPat,
                Map.of("daemon_id", daemonId, "runtime_ids", List.of(runtimeId.toString()), "max_tasks", 4),
                Map.of());
        assertThat(claimRes.statusCode()).isEqualTo(200);
        JsonNode claimedTasks = json.readTree(claimRes.body()).path("tasks");
        assertThat(claimedTasks.size()).isEqualTo(1);
        JsonNode claimed = claimedTasks.get(0);
        assertThat(claimed.path("id").asText()).isEqualTo(taskId.toString());
        assertThat(claimed.path("status").asText()).isEqualTo("dispatched");
        assertThat(claimed.path("workspace_context").asText()).isEqualTo("Workspace instructions");
        assertThat(claimed.path("agent_git_identity_mode").asText()).isEqualTo("bot");
        assertThat(claimed.path("github_bot_name").asText()).isEqualTo("fixture[bot]");
        assertThat(claimed.path("github_bot_email").asText()).isEqualTo("12345+fixture[bot]@users.noreply.github.com");
        assertThat(claimed.path("issue_statuses")).hasSize(30);
        assertThat(claimed.path("issue_statuses").get(0).path("category").asText()).isEqualTo("in_progress");
        assertThat(claimed.path("issue_statuses").get(29).path("description").asText()).isEqualTo("Stage 30");
        assertThat(claimed.path("issue_statuses_omitted").asInt()).isOne();
        String matToken = claimed.path("auth_token").asText();
        assertThat(matToken).startsWith("mat_");
        assertThat(claimed.path("agent").path("custom_env").path("FOO_TOKEN").asText())
                .isEqualTo("bar123");
        assertThat(claimed.path("agent").path("custom_args").get(0).asText())
                .isEqualTo("--verbose");

        // 3) Verify minted mat_ token works on @TaskPermission route GET /api/runtimes/ and is denied on PATCH
        HttpResponse<String> matReadRes = send("GET", "/api/runtimes/", matToken, null, Map.of());
        assertThat(matReadRes.statusCode()).isEqualTo(200);
        HttpResponse<String> matPatchRes = send(
                "PATCH",
                "/api/runtimes/" + runtimeId + "/",
                matToken,
                Map.of("custom_name", "Should Fail"),
                Map.of());
        assertThat(matPatchRes.statusCode()).isEqualTo(403);

        // 4) Extend prepare-lease -> Start task -> Progress -> Messages -> Usage -> Rate limits -> Session -> Context receipt
        assertThat(send(
                                "POST",
                                "/api/daemon/runtimes/" + runtimeId + "/tasks/" + taskId + "/prepare-lease",
                                daemonToken,
                                Map.of(),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        HttpResponse<String> startRes = send(
                "POST",
                "/api/daemon/tasks/" + taskId + "/start",
                daemonToken,
                Map.of("capabilities", List.of("task-supplement-v1")),
                Map.of());
        assertThat(startRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(startRes.body()).path("status").asText()).isEqualTo("running");

        assertThat(send(
                                "POST",
                                "/api/daemon/tasks/" + taskId + "/progress",
                                daemonToken,
                                Map.of("summary", "Writing controllers", "step", 2, "total", 3),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        HttpResponse<String> msgPost = send(
                "POST",
                "/api/daemon/tasks/" + taskId + "/messages",
                daemonToken,
                Map.of("messages", List.of(
                        Map.of("seq", 1, "type", "thinking", "content", "Inspecting routes"),
                        Map.of("seq", 2, "type", "tool_use", "tool", "Read", "input", Map.of("file", "DaemonController.java")))),
                Map.of());
        assertThat(msgPost.statusCode()).isEqualTo(200);

        HttpResponse<String> msgList = send(
                "GET", "/api/daemon/tasks/" + taskId + "/messages?since_seq=1", daemonToken, null, Map.of());
        assertThat(msgList.statusCode()).isEqualTo(200);
        assertThat(json.readTree(msgList.body()).size()).isEqualTo(1);

        assertThat(send(
                                "POST",
                                "/api/daemon/tasks/" + taskId + "/usage",
                                daemonToken,
                                Map.of("usage", List.of(Map.of(
                                        "provider", "anthropic",
                                        "model", "claude-sonnet-4-5",
                                        "input_tokens", 1200,
                                        "output_tokens", 450,
                                        "cache_read_tokens", 300,
                                        "cache_write_tokens", 100))),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        assertUsageCorrections(taskId, issueId);

        assertThat(send(
                                "POST",
                                "/api/daemon/tasks/" + taskId + "/rate-limits",
                                daemonToken,
                                Map.of("rate_limits", Map.of(
                                        "observed_at", java.time.Instant.now().toString(),
                                        "five_hour_utilization", 0.25)),
                                Map.of())
                        .statusCode())
                .isEqualTo(204);

        assertThat(send(
                                "POST",
                                "/api/daemon/tasks/" + taskId + "/session",
                                daemonToken,
                                Map.of("session_id", "sess_abc123", "work_dir", "ws/task"),
                                Map.of())
                        .statusCode())
                .isEqualTo(204);

        assertThat(send(
                                "POST",
                                "/api/daemon/tasks/" + taskId + "/context-receipt",
                                daemonToken,
                                Map.of("receipt", Map.of(
                                        "schema_version", 1,
                                        "runtime", "claude",
                                        "prompt_sha256", "deadbeef")),
                                Map.of())
                        .statusCode())
                .isEqualTo(204);

        // Environments & environment-configs
        assertThat(send(
                                "POST",
                                "/api/daemon/tasks/" + taskId + "/environments",
                                daemonToken,
                                Map.of("environments", List.of(Map.of(
                                        "key", "web-preview-3000",
                                        "name", "web-preview",
                                        "source", "detected",
                                        "kind", "server",
                                        "state", "running",
                                        "url", "http://localhost:3000"))),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        assertThat(send(
                                "POST",
                                "/api/daemon/tasks/" + taskId + "/environment-configs",
                                daemonToken,
                                Map.of("environments", List.of(Map.of(
                                        "repo", "multica",
                                        "name", "dev-server",
                                        "label", "Dev Server",
                                        "start", "pnpm dev"))),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        // Live supplement claim & ack
        UUID commentId = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO comment (id, issue_id, workspace_id, author_type, author_id, content, type) VALUES (?, ?, ?, 'member', ?, 'Also add WebSocket tests!', 'comment')",
                commentId, issueId, workspaceId, ownerUserId);
        jdbc.update(
                "INSERT INTO task_supplement (task_id, workspace_id, issue_id, comment_id, author_id, client_request_id, status) VALUES (?, ?, ?, ?, ?, ?, 'pending')",
                taskId, workspaceId, issueId, commentId, ownerUserId, UUID.randomUUID());

        HttpResponse<String> suppClaim = send(
                "POST",
                "/api/daemon/tasks/" + taskId + "/supplements/claim",
                daemonToken,
                Map.of("capabilities", List.of("task-supplement-v1")),
                Map.of());
        assertThat(suppClaim.statusCode()).isEqualTo(200);
        assertThat(json.readTree(suppClaim.body()).path("comment_id").asText())
                .isEqualTo(commentId.toString());

        HttpResponse<String> suppAck = send(
                "POST",
                "/api/daemon/tasks/" + taskId + "/supplements/" + commentId + "/ack",
                daemonToken,
                Map.of("delivered", true),
                Map.of());
        assertThat(suppAck.statusCode()).isEqualTo(200);

        // Status & Complete (with fallback output comment)
        HttpResponse<String> statusRes = send(
                "GET", "/api/daemon/tasks/" + taskId + "/status", daemonToken, null, Map.of());
        assertThat(statusRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(statusRes.body()).path("status").asText()).isEqualTo("running");

        HttpResponse<String> completeRes = send(
                "POST",
                "/api/daemon/tasks/" + taskId + "/complete",
                daemonToken,
                Map.of("output", "Implemented all 81 routes and verified tests."),
                Map.of());
        assertThat(completeRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(completeRes.body()).path("status").asText()).isEqualTo("completed");

        Integer agentComments = jdbc.queryForObject(
                "SELECT count(*) FROM comment WHERE issue_id = ? AND author_type = 'agent' AND author_id = ?",
                Integer.class,
                issueId,
                agentId);
        assertThat(agentComments).isGreaterThanOrEqualTo(1);

        // 5) Fail with transient network error -> auto-retries by queueing a successor task
        UUID retryableTaskId = UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, issue_id, status, attempt, max_attempts, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, ?, 'queued', 1, 3, ?, ?)
                """,
                retryableTaskId, agentId, runtimeId, issueId, ownerUserId, ownerUserId);
        assertThat(send("POST", "/api/daemon/runtimes/" + runtimeId + "/tasks/claim", daemonToken, Map.of(), Map.of())
                        .statusCode())
                .isEqualTo(200);
        HttpResponse<String> failRes = send(
                "POST",
                "/api/daemon/tasks/" + retryableTaskId + "/fail",
                daemonToken,
                Map.of("error", "ECONNRESET upstream connection lost", "failure_reason", "network"),
                Map.of());
        assertThat(failRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(failRes.body()).path("status").asText()).isEqualTo("failed");
        Integer queuedRetryCount = jdbc.queryForObject(
                "SELECT count(*) FROM agent_task_queue WHERE agent_id = ? AND attempt = 2 AND status = 'queued'",
                Integer.class,
                agentId);
        assertThat(queuedRetryCount).isEqualTo(1);

        // 6) Cancel-ack on cancelled task
        UUID cancelTaskId = UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, issue_id, status, completed_at, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, ?, 'cancelled', now(), ?, ?)
                """,
                cancelTaskId, agentId, runtimeId, issueId, ownerUserId, ownerUserId);
        HttpResponse<String> cancelAckRes = send(
                "POST",
                "/api/daemon/tasks/" + cancelTaskId + "/cancel-ack",
                daemonToken,
                Map.of("process_cleanup_confirmed", true),
                Map.of());
        assertThat(cancelAckRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(cancelAckRes.body()).path("finalized").asBoolean()).isTrue();
    }

    // =========================================================================
    // 4. Live WebSocket /api/daemon/ws (Heartbeat, tasks.claim RPC, Push & Gone)
    // =========================================================================

    @Test
    void liveDaemonWebSocketSupportsHeartbeatClaimRpcWakeupPushesAndRuntimeGone() throws Exception {
        UUID runtimeId = registerSingleRuntime("claude");

        // Non-upgrade plain GET returns 400 {"error":"websocket upgrade required"}
        HttpResponse<String> nonWs = send(
                "GET", "/api/daemon/ws?runtime_ids=" + runtimeId, ownerFullPat, null, Map.of());
        assertThat(nonWs.statusCode()).isEqualTo(400);
        assertThat(json.readTree(nonWs.body()).path("error").asText())
                .isEqualTo("websocket upgrade required");

        BlockingQueue<JsonNode> frames = new LinkedBlockingQueue<>();
        WebSocket ws = http.newWebSocketBuilder()
                .header("Authorization", "Bearer " + ownerFullPat)
                .buildAsync(
                        URI.create("ws://127.0.0.1:" + port + "/api/daemon/ws?runtime_ids=" + runtimeId),
                        new WebSocket.Listener() {
                            private final StringBuilder buf = new StringBuilder();

                            @Override
                            public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                                buf.append(data);
                                if (last) {
                                    String raw = buf.toString();
                                    buf.setLength(0);
                                    try {
                                        frames.offer(json.readTree(raw));
                                    } catch (Exception ignored) {
                                    }
                                }
                                webSocket.request(1);
                                return CompletableFuture.completedFuture(null);
                            }
                        })
                .get(5, TimeUnit.SECONDS);

        try {
            // 1) Send daemon:heartbeat -> receive daemon:heartbeat_ack
            String hbFrame = json.writeValueAsString(Map.of(
                    "type", "daemon:heartbeat",
                    "payload", Map.of("runtime_id", runtimeId.toString())));
            ws.sendText(hbFrame, true).get(5, TimeUnit.SECONDS);

            JsonNode ack = awaitFrameOfType(frames, "daemon:heartbeat_ack");
            assertThat(ack.path("payload").path("status").asText()).isEqualTo("ok");
            assertThat(ack.path("payload").path("server_capabilities").toString())
                    .contains("rpc-v1", "task-terminal-hint-v1");

            // 2) Publish DaemonWakeupEvent -> receive pushed daemon:task_available
            events.publishEvent(new DaemonWakeupEvent(
                    runtimeId, null, null, DaemonWakeupEvent.KIND_TASK_AVAILABLE));
            JsonNode avail = awaitFrameOfType(frames, "daemon:task_available");
            assertThat(avail.path("payload").path("runtime_id").asText()).isEqualTo(runtimeId.toString());

            // 3) Enqueue a task and claim it over WebSocket via daemon:rpc_request tasks.claim!
            UUID agentId = UUID.randomUUID();
            jdbc.update(
                    "INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status) VALUES (?, ?, 'WS Agent', 'local', ?, ?, 'idle')",
                    agentId, workspaceId, runtimeId, ownerUserId);
            UUID issueId = UUID.randomUUID();
            jdbc.update(
                    "INSERT INTO issue (id, workspace_id, number, title, status, priority, creator_type, creator_id) VALUES (?, ?, 20, 'WS Claim Task', 'todo', 'medium', 'member', ?)",
                    issueId, workspaceId, ownerUserId);
            UUID taskId = UUID.randomUUID();
            jdbc.update(
                    "INSERT INTO agent_task_queue (id, agent_id, runtime_id, issue_id, status, originator_user_id, accountable_user_id) VALUES (?, ?, ?, ?, 'queued', ?, ?)",
                    taskId, agentId, runtimeId, issueId, ownerUserId, ownerUserId);

            String rpcReq = json.writeValueAsString(Map.of(
                    "type", "daemon:rpc_request",
                    "payload", Map.of(
                            "request_id", "rpc-claim-1",
                            "method", "tasks.claim",
                            "body", Map.of(
                                    "daemon_id", daemonId,
                                    "runtime_ids", List.of(runtimeId.toString()),
                                    "max_tasks", 2))));
            ws.sendText(rpcReq, true).get(5, TimeUnit.SECONDS);

            JsonNode rpcRes = awaitFrameOfType(frames, "daemon:rpc_response");
            assertThat(rpcRes.path("payload").path("request_id").asText()).isEqualTo("rpc-claim-1");
            assertThat(rpcRes.path("payload").path("status").asInt()).isEqualTo(200);
            JsonNode rpcTasks = rpcRes.path("payload").path("body").path("tasks");
            assertThat(rpcTasks.size()).isEqualTo(1);
            assertThat(rpcTasks.get(0).path("id").asText()).isEqualTo(taskId.toString());
            assertThat(rpcTasks.get(0).path("auth_token").asText()).startsWith("mat_");

            // 4) Publish task_terminal wakeup -> receive daemon:task_terminal
            events.publishEvent(new DaemonWakeupEvent(
                    runtimeId, agentId, taskId, DaemonWakeupEvent.KIND_TASK_TERMINAL));
            JsonNode term = awaitFrameOfType(frames, "daemon:task_terminal");
            assertThat(term.path("payload").path("task_id").asText()).isEqualTo(taskId.toString());
            assertThat(term.path("payload").path("runtime_id").asText()).isEqualTo(runtimeId.toString());

            // 5) Unbind-and-delete the runtime -> receive unsolicited daemon:heartbeat_ack with runtime_gone!
            HttpResponse<String> delRes = send(
                    "POST",
                    "/api/runtimes/" + runtimeId + "/unbind-agents-and-delete",
                    ownerJwt,
                    Map.of("expected_active_agent_ids", List.of(agentId.toString())),
                    Map.of("X-Workspace-ID", workspaceId.toString()));
            assertThat(delRes.statusCode()).isEqualTo(200);

            JsonNode goneAck = awaitFrameMatching(
                    frames,
                    n -> "daemon:heartbeat_ack".equals(n.path("type").asText())
                            && n.path("payload").path("runtime_gone").asBoolean(false));
            assertThat(goneAck.path("payload").path("runtime_id").asText())
                    .isEqualTo(runtimeId.toString());
        } finally {
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
        }
    }

    // =========================================================================
    // 5. Runtimes CRUD, Visibility Revocation, Local Skills, Models & Updates
    // =========================================================================

    @Test
    void runtimesCrudVisibilityRevocationAnalyticsSkillsModelsAndCliUpdates() throws Exception {
        UUID runtimeId = registerSingleRuntime("claude");
        Map<String, String> wsHeader = Map.of("X-Workspace-ID", workspaceId.toString());

        // List runtimes (both trailing-slash and non-trailing-slash)
        assertThat(send("GET", "/api/runtimes/", ownerJwt, null, wsHeader).statusCode()).isEqualTo(200);
        HttpResponse<String> listRes = send("GET", "/api/runtimes?owner=me", ownerJwt, null, wsHeader);
        assertThat(listRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(listRes.body()).size()).isEqualTo(1);

        // PATCH custom_name, max_concurrent_tasks, and visibility -> public
        HttpResponse<String> patchPublic = send(
                "PATCH",
                "/api/runtimes/" + runtimeId + "/",
                ownerJwt,
                Map.of("custom_name", "Team Claude Box", "max_concurrent_tasks", 4, "visibility", "public"),
                wsHeader);
        assertThat(patchPublic.statusCode()).isEqualTo(200);
        assertThat(json.readTree(patchPublic.body()).path("custom_name").asText()).isEqualTo("Team Claude Box");
        assertThat(json.readTree(patchPublic.body()).path("visibility").asText()).isEqualTo("public");

        // Bind a non-owner agent (owned by memberUserId) to this public runtime
        UUID memberAgentId = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status) VALUES (?, ?, 'Member Agent', 'local', ?, ?, 'idle')",
                memberAgentId, workspaceId, runtimeId, memberUserId);

        // Attempt PATCH back to private -> 409 runtime_access_revocation_confirmation_required!
        HttpResponse<String> patchPrivateConflict = send(
                "PATCH",
                "/api/runtimes/" + runtimeId,
                ownerJwt,
                Map.of("visibility", "private"),
                wsHeader);
        assertThat(patchPrivateConflict.statusCode()).isEqualTo(409);
        assertThat(json.readTree(patchPrivateConflict.body()).path("code").asText())
                .isEqualTo("runtime_access_revocation_confirmation_required");

        // Confirm via POST /revoke-workspace-access -> unbinds member's agent & flips to private
        HttpResponse<String> revokeRes = send(
                "POST",
                "/api/runtimes/" + runtimeId + "/revoke-workspace-access",
                ownerJwt,
                Map.of(
                        "expected_nonowner_agent_ids", List.of(memberAgentId.toString()),
                        "expected_task_ids", List.of()),
                wsHeader);
        assertThat(revokeRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(revokeRes.body()).path("runtime").path("visibility").asText())
                .isEqualTo("private");
        assertThat(json.readTree(revokeRes.body()).path("agents_unbound").asInt()).isEqualTo(1);

        // Analytics endpoints
        assertThat(send("GET", "/api/runtimes/" + runtimeId + "/activity?tz=UTC", ownerJwt, null, wsHeader)
                        .statusCode())
                .isEqualTo(200);
        assertThat(send("GET", "/api/runtimes/" + runtimeId + "/rate-limits", ownerJwt, null, wsHeader)
                        .statusCode())
                .isEqualTo(200);
        assertThat(send("GET", "/api/runtimes/" + runtimeId + "/usage?days=7&tz=UTC", ownerJwt, null, wsHeader)
                        .statusCode())
                .isEqualTo(200);
        assertThat(send("GET", "/api/runtimes/" + runtimeId + "/usage/by-agent?days=7", ownerJwt, null, wsHeader)
                        .statusCode())
                .isEqualTo(200);
        assertThat(send("GET", "/api/runtimes/" + runtimeId + "/usage/by-hour?days=7&tz=UTC", ownerJwt, null, wsHeader)
                        .statusCode())
                .isEqualTo(200);

        // Local skills list round-trip
        HttpResponse<String> initSkills = send(
                "POST", "/api/runtimes/" + runtimeId + "/local-skills", ownerJwt, Map.of(), wsHeader);
        assertThat(initSkills.statusCode()).isEqualTo(200);
        String skillReqId = json.readTree(initSkills.body()).path("id").asText();

        assertThat(send(
                                "POST",
                                "/api/daemon/runtimes/" + runtimeId + "/local-skills/" + skillReqId + "/result",
                                daemonToken,
                                Map.of(
                                        "status", "completed",
                                        "supported", true,
                                        "skills", List.of(Map.of("key", "pr-review", "name", "PR Review"))),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        HttpResponse<String> pollSkills = send(
                "GET", "/api/runtimes/" + runtimeId + "/local-skills/" + skillReqId, ownerJwt, null, wsHeader);
        assertThat(pollSkills.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pollSkills.body()).path("status").asText()).isEqualTo("completed");

        // Local skill import round-trip -> writes skill & skill_file into PostgreSQL
        HttpResponse<String> initImport = send(
                "POST",
                "/api/runtimes/" + runtimeId + "/local-skills/import",
                ownerJwt,
                Map.of("skill_key", "pr-review", "name", "PR Review Skill", "action", "create"),
                wsHeader);
        assertThat(initImport.statusCode()).isEqualTo(200);
        String importReqId = json.readTree(initImport.body()).path("id").asText();

        HttpResponse<String> importResultRes = send(
                "POST",
                "/api/daemon/runtimes/" + runtimeId + "/local-skills/import/" + importReqId + "/result",
                daemonToken,
                Map.of(
                        "status", "completed",
                        "skill", Map.of(
                                "name", "PR Review Skill",
                                "description", "Reviews pull requests",
                                "content", "# PR Review\nCheck lock order.",
                                "files", List.of(Map.of("path", "checklist.md", "content", "- MUL-9501")))),
                Map.of());
        assertThat(importResultRes.statusCode()).isEqualTo(200);

        HttpResponse<String> pollImport = send(
                "GET",
                "/api/runtimes/" + runtimeId + "/local-skills/import/" + importReqId,
                ownerJwt,
                null,
                wsHeader);
        assertThat(pollImport.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pollImport.body()).path("status").asText()).isEqualTo("completed");
        assertThat(json.readTree(pollImport.body()).path("skill").path("id").asText()).isNotBlank();

        // Model discovery + fast-path catalog cache
        HttpResponse<String> initModels = send(
                "POST", "/api/runtimes/" + runtimeId + "/models", ownerJwt, Map.of(), wsHeader);
        assertThat(initModels.statusCode()).isEqualTo(200);
        String modelReqId = json.readTree(initModels.body()).path("id").asText();

        assertThat(send(
                                "POST",
                                "/api/daemon/runtimes/" + runtimeId + "/models/" + modelReqId + "/result",
                                daemonToken,
                                Map.of(
                                        "status", "completed",
                                        "supported", true,
                                        "models", List.of(Map.of("id", "claude-opus-4-6", "name", "Claude Opus 4.6"))),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        HttpResponse<String> cachedModels = send(
                "POST", "/api/runtimes/" + runtimeId + "/models", ownerJwt, Map.of(), wsHeader);
        assertThat(cachedModels.statusCode()).isEqualTo(200);
        assertThat(json.readTree(cachedModels.body()).path("cached").asBoolean()).isTrue();
        assertThat(json.readTree(cachedModels.body()).path("id").asText())
                .isEqualTo("cached:" + runtimeId);

        // CLI update create -> conflict 409 -> cancel -> withdrawn 409 on late daemon report
        HttpResponse<String> initUpdate = send(
                "POST",
                "/api/runtimes/" + runtimeId + "/update",
                ownerJwt,
                Map.of("target_version", "0.9.0", "queue_when_busy", true),
                wsHeader);
        assertThat(initUpdate.statusCode()).isEqualTo(200);
        String updateId = json.readTree(initUpdate.body()).path("id").asText();

        assertThat(send(
                                "POST",
                                "/api/runtimes/" + runtimeId + "/update",
                                ownerJwt,
                                Map.of("target_version", "0.9.1"),
                                wsHeader)
                        .statusCode())
                .isEqualTo(409);

        HttpResponse<String> activeUpdate = send(
                "GET", "/api/runtimes/" + runtimeId + "/update", ownerJwt, null, wsHeader);
        assertThat(activeUpdate.statusCode()).isEqualTo(200);
        assertThat(json.readTree(activeUpdate.body()).path("update").path("id").asText())
                .isEqualTo(updateId);

        HttpResponse<String> cancelUpdate = send(
                "POST",
                "/api/runtimes/" + runtimeId + "/update/" + updateId + "/cancel",
                ownerJwt,
                Map.of(),
                wsHeader);
        assertThat(cancelUpdate.statusCode()).isEqualTo(200);
        assertThat(json.readTree(cancelUpdate.body()).path("status").asText()).isEqualTo("cancelled");

        assertThat(send(
                                "POST",
                                "/api/daemon/runtimes/" + runtimeId + "/update/" + updateId + "/result",
                                daemonToken,
                                Map.of("status", "running"),
                                Map.of())
                        .statusCode())
                .isEqualTo(409);

        // Delete clean runtime directly
        assertThat(send("DELETE", "/api/runtimes/" + runtimeId + "/", ownerJwt, null, wsHeader).statusCode())
                .isEqualTo(200);
    }

    // =========================================================================
    // 6. Workspace Custom Runtime Profiles & Qoder Cloud Agents
    // =========================================================================

    @Test
    void workspaceRuntimeProfilesAndQoderCloudAgentsFullFlow() throws Exception {
        registerSingleRuntime("claude");

        // --- Runtime Profiles (6 routes) ---
        // Reject museapp builtin backend (400) and secret fixed_args (400)
        assertThat(send(
                                "POST",
                                "/api/workspaces/" + workspaceId + "/runtime-profiles",
                                ownerJwt,
                                Map.of("display_name", "Bad Muse", "runtime_type", "museapp", "command_name", "claude"),
                                Map.of())
                        .statusCode())
                .isEqualTo(400);

        assertThat(send(
                                "POST",
                                "/api/workspaces/" + workspaceId + "/runtime-profiles",
                                ownerJwt,
                                Map.of(
                                        "display_name", "Secret Leak",
                                        "runtime_type", "claude",
                                        "command_name", "claude",
                                        "fixed_args", List.of("--api-key=sk-123456")),
                                Map.of())
                        .statusCode())
                .isEqualTo(400);

        // Create valid profile -> 201 Created
        HttpResponse<String> createProf = send(
                "POST",
                "/api/workspaces/" + workspaceId + "/runtime-profiles",
                ownerJwt,
                Map.of(
                        "daemon_id", daemonId,
                        "display_name", "Claude Bedrock",
                        "runtime_type", "claude",
                        "command_name", "claude",
                        "fixed_args", List.of("--verbose"),
                        "enabled", true),
                Map.of());
        assertThat(createProf.statusCode()).isEqualTo(201);
        String profileId = json.readTree(createProf.body()).path("id").asText();

        // Duplicate display_name -> 409
        assertThat(send(
                                "POST",
                                "/api/workspaces/" + workspaceId + "/runtime-profiles",
                                ownerJwt,
                                Map.of(
                                        "daemon_id", daemonId,
                                        "display_name", "Claude Bedrock",
                                        "runtime_type", "claude",
                                        "command_name", "claude"),
                                Map.of())
                        .statusCode())
                .isEqualTo(409);

        // GET list & single, daemon list, PATCH, PUT, DELETE
        assertThat(send("GET", "/api/workspaces/" + workspaceId + "/runtime-profiles", memberJwt, null, Map.of())
                        .statusCode())
                .isEqualTo(200);
        assertThat(send(
                                "GET",
                                "/api/workspaces/" + workspaceId + "/runtime-profiles/" + profileId,
                                memberJwt,
                                null,
                                Map.of())
                        .statusCode())
                .isEqualTo(200);
        HttpResponse<String> daemonProfs = send(
                "GET",
                "/api/daemon/workspaces/" + workspaceId + "/runtime-profiles?daemon_id=" + daemonId,
                daemonToken,
                null,
                Map.of());
        assertThat(daemonProfs.statusCode()).isEqualTo(200);
        assertThat(json.readTree(daemonProfs.body()).path("runtime_profiles").size()).isEqualTo(1);

        HttpResponse<String> patchProf = send(
                "PATCH",
                "/api/workspaces/" + workspaceId + "/runtime-profiles/" + profileId,
                ownerJwt,
                Map.of("display_name", "Claude Bedrock v2", "enabled", false),
                Map.of());
        assertThat(patchProf.statusCode()).isEqualTo(200);
        assertThat(json.readTree(patchProf.body()).path("display_name").asText())
                .isEqualTo("Claude Bedrock v2");

        assertThat(send(
                                "PUT",
                                "/api/workspaces/" + workspaceId + "/runtime-profiles/" + profileId,
                                ownerJwt,
                                Map.of("description", "Updated via PUT", "enabled", true),
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        assertThat(send(
                                "DELETE",
                                "/api/workspaces/" + workspaceId + "/runtime-profiles/" + profileId,
                                ownerJwt,
                                null,
                                Map.of())
                        .statusCode())
                .isEqualTo(200);

        // --- Qoder Cloud Agents (8 routes) ---
        HttpResponse<String> qoderInitial = send(
                "GET", "/api/workspaces/" + workspaceId + "/qoder", ownerJwt, null, Map.of());
        assertThat(qoderInitial.statusCode()).isEqualTo(200);
        assertThat(json.readTree(qoderInitial.body()).path("configured").asBoolean()).isFalse();

        Map<String, Object> qoderCfg = Map.of(
                "name", "Cloud Qoder",
                "base_url", mockQoderBaseUrl,
                "environment_id", "env_demo123",
                "qoder_token", "qpat_valid_secret_token",
                "max_concurrency", 5,
                "run_timeout_minutes", 90);

        HttpResponse<String> checkRes = send(
                "POST", "/api/workspaces/" + workspaceId + "/qoder/check", ownerJwt, qoderCfg, Map.of());
        assertThat(checkRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(checkRes.body()).path("ok").asBoolean()).isTrue();

        HttpResponse<String> envsRes = send(
                "POST",
                "/api/workspaces/" + workspaceId + "/qoder/environments",
                ownerJwt,
                Map.of("qoder_token", "qpat_valid_secret_token", "base_url", mockQoderBaseUrl),
                Map.of());
        assertThat(envsRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(envsRes.body()).path("items").get(0).path("id").asText())
                .isEqualTo("env_demo123");

        HttpResponse<String> saveQoder = send(
                "PUT", "/api/workspaces/" + workspaceId + "/qoder", ownerJwt, qoderCfg, Map.of());
        assertThat(saveQoder.statusCode()).isEqualTo(200);
        JsonNode savedJson = json.readTree(saveQoder.body());
        assertThat(savedJson.path("configured").asBoolean()).isTrue();
        assertThat(savedJson.path("has_token").asBoolean()).isTrue();
        assertThat(savedJson.toString()).doesNotContain("qpat_valid_secret_token");

        HttpResponse<String> agentsRes = send(
                "GET", "/api/workspaces/" + workspaceId + "/qoder/agents", memberJwt, null, Map.of());
        assertThat(agentsRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(agentsRes.body()).path("items").get(0).path("id").asText())
                .isEqualTo("agent_cloud1");

        HttpResponse<String> stopRes = send(
                "POST", "/api/workspaces/" + workspaceId + "/qoder/stop", ownerJwt, null, Map.of());
        assertThat(stopRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(stopRes.body()).path("enabled").asBoolean()).isFalse();
        assertThat(json.readTree(stopRes.body()).path("status").asText()).isEqualTo("stopped");

        // Resume reusing stored encrypted qoder_token!
        HttpResponse<String> resumeRes = send(
                "POST",
                "/api/workspaces/" + workspaceId + "/qoder/resume",
                ownerJwt,
                Map.of(
                        "name", "Cloud Qoder",
                        "base_url", mockQoderBaseUrl,
                        "environment_id", "env_demo123"),
                Map.of());
        assertThat(resumeRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(resumeRes.body()).path("enabled").asBoolean()).isTrue();
        assertThat(json.readTree(resumeRes.body()).path("status").asText()).isEqualTo("starting");

        HttpResponse<String> discRes = send(
                "DELETE", "/api/workspaces/" + workspaceId + "/qoder", ownerJwt, Map.of(), Map.of());
        assertThat(discRes.statusCode()).isEqualTo(200);
        assertThat(json.readTree(discRes.body()).path("configured").asBoolean()).isFalse();
    }

    // =========================================================================
    // Test Helpers
    // =========================================================================

    @ParameterizedTest
    @ValueSource(strings = {"success", "claim replay", "edit", "status roundtrip", "reassign", "newer task",
            "already reviewing", "already running", "local runtime", "triage", "failed", "cancelled", "custom status"})
    void qoderOnlyAdvancesTheIssueRevisionOwnedByThisRun(String scenario) throws Exception {
        UUID runtime = registerSingleRuntime("claude");
        if (!scenario.equals("local runtime")) {
            jdbc.update("UPDATE agent_runtime SET provider='qoder_cloud' WHERE id=?", runtime);
        }
        UUID agent = UUID.randomUUID();
        UUID issue = UUID.randomUUID();
        UUID task = UUID.randomUUID();
        String initial = switch (scenario) {
            case "already reviewing" -> "in_review";
            case "already running" -> "in_progress";
            case "custom status" -> {
                jdbc.update("""
                        INSERT INTO issue_status (workspace_id, key, name, category, color)
                        VALUES (?, 'custom_active', 'Active', 'started', '#123456')
                        """, workspaceId);
                yield "custom_active";
            }
            default -> "todo";
        };
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status)
                VALUES (?, ?, 'Cloud runner', 'local', ?, ?, 'idle')
                """, agent, workspaceId, runtime, ownerUserId);
        jdbc.update("""
                INSERT INTO issue (id, workspace_id, number, title, status, priority, assignee_type, assignee_id,
                                   creator_type, creator_id, triage_state)
                VALUES (?, ?, 11, 'Review a change', ?, 'high', 'agent', ?, 'member', ?, ?)
                """, issue, workspaceId, initial, agent, ownerUserId, scenario.equals("triage") ? "pending" : null);
        jdbc.update("""
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, issue_id, status, dispatched_at,
                                              originator_user_id, accountable_user_id, context)
                VALUES (?, ?, ?, ?, 'dispatched', now(), ?, ?, '{"qoder_issue_revision":1,"keep":true}')
                """, task, agent, runtime, issue, ownerUserId, ownerUserId);
        String root = "/api/daemon/tasks/" + task;
        String dispatched = jdbc.queryForObject("SELECT dispatched_at FROM agent_task_queue WHERE id=?",
                java.sql.Timestamp.class, task).toInstant().toString();
        Map<String, String> start = scenario.equals("claim replay")
                ? Map.of("runtime_id", runtime.toString(), "dispatched_at", dispatched) : Map.of();
        for (int i = 0; i < (start.isEmpty() ? 1 : 2); i++) {
            var result = send("POST", root + "/start", daemonToken, start, Map.of());
            assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
        }
        boolean owned = initial.equals("todo") && !Set.of("local runtime", "triage").contains(scenario);
        String afterStart = owned ? "in_progress" : initial;
        assertThat(jdbc.queryForObject("SELECT status FROM issue WHERE id=?", String.class, issue)).isEqualTo(afterStart);
        var marker = json.readTree(jdbc.queryForObject("SELECT context FROM agent_task_queue WHERE id=?", String.class, task));
        assertThat(marker.path("keep").asBoolean()).isTrue();
        if (owned) {
            assertThat(marker.path("qoder_issue_revision").longValue()).isEqualTo(
                    jdbc.queryForObject("SELECT revision FROM issue WHERE id=?", Long.class, issue));
        } else if (!scenario.equals("local runtime")) {
            assertThat(marker.path("qoder_issue_revision").asLong(-1)).isZero();
        }
        switch (scenario) {
            case "cancelled" -> taskQueue.cancelTask(task, TaskCancellationActor.SYSTEM);
            case "edit" -> jdbc.update("UPDATE issue SET title='Updated', revision=revision+1 WHERE id=?", issue);
            case "status roundtrip" -> {
                jdbc.update("UPDATE issue SET status='blocked', revision=revision+1 WHERE id=?", issue);
                jdbc.update("UPDATE issue SET status='in_progress', revision=revision+1 WHERE id=?", issue);
            }
            case "reassign" -> jdbc.update("""
                    UPDATE issue SET assignee_type='member', assignee_id=?, revision=revision+1 WHERE id=?
                    """, ownerUserId, issue);
            case "newer task" -> jdbc.update("""
                    INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, completed_at,
                                                  originator_user_id, accountable_user_id)
                    VALUES (?, ?, ?, 'completed', now(), ?, ?)
                    """, agent, runtime, issue, ownerUserId, ownerUserId);
        }
        if (scenario.equals("failed")) {
            var failed = send("POST", root + "/fail", daemonToken,
                    Map.of("error", "execution failed", "failure_reason", "qoder_cloud_execution"), Map.of());
            assertThat(failed.statusCode()).as(failed.body()).isEqualTo(200);
        }
        for (int i = 0; i < 2; i++) {
            var finished = send("POST", root + "/complete", daemonToken, Map.of(), Map.of());
            assertThat(finished.statusCode()).as(finished.body()).isEqualTo(200);
            String status = Set.of("failed", "cancelled").contains(scenario) ? scenario : "completed";
            assertThat(json.readTree(finished.body()).path("status").asText()).isEqualTo(status);
        }
        boolean reviewed = scenario.equals("success") || scenario.equals("claim replay");
        assertThat(jdbc.queryForObject("SELECT status FROM issue WHERE id=?", String.class, issue))
                .isEqualTo(reviewed ? "in_review" : afterStart);
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM activity_log WHERE issue_id=? AND actor_type='agent' AND actor_id=?
                AND action='status_changed' AND details->>'source'='qoder_cloud' AND details->>'task_id'=?
                """, Integer.class, issue, agent, task.toString())).isEqualTo(reviewed ? 2 : owned ? 1 : 0);
    }

    @ParameterizedTest
    @ValueSource(strings = {"issue", "chat"})
    void managedBridgeCompletesAClaimThroughTheDaemonAfterRestart(String kind) throws Exception {
        saveManagedConnection();
        var target = new QoderConnections.Target(workspaceId, jdbc.queryForObject(
                "SELECT revision FROM cloud_agent_connection WHERE workspace_id=?", Long.class, workspaceId));
        var session = new QoderSession(connections, target, uri("").toString());
        session.register();
        UUID runtime = UUID.fromString(session.state.runtimeId);
        UUID agent = UUID.randomUUID();
        UUID task = UUID.randomUUID();
        UUID issue = "issue".equals(kind) ? UUID.randomUUID() : null;
        UUID chat = "chat".equals(kind) ? UUID.randomUUID() : null;
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status, runtime_config)
                VALUES (?, ?, 'Managed', 'cloud', ?, ?, 'idle', '{"qoder_agent_id":"agent_one"}')
                """, agent, workspaceId, runtime, ownerUserId);
        jdbc.update("UPDATE workspace SET context='Workspace context example',repos='[]' WHERE id=?", workspaceId);
        if (issue != null) {
            jdbc.update("""
                    INSERT INTO issue (id, workspace_id, number, title, description, status, priority, assignee_type, assignee_id,
                                       creator_type, creator_id)
                    VALUES (?, ?, 17, 'Inspect the output', 'Read its report.', 'todo', 'medium', 'agent', ?, 'member', ?)
                    """, issue, workspaceId, agent, ownerUserId);
        } else {
            jdbc.update("UPDATE \"user\" SET language='ja' WHERE id=?", ownerUserId);
            jdbc.update("INSERT INTO chat_session (id, workspace_id, agent_id, creator_id) VALUES (?,?,?,?)",
                    chat, workspaceId, agent, ownerUserId);
            jdbc.update("""
                    INSERT INTO chat_message (chat_session_id, role, task_id, content, message_kind)
                    VALUES (?, 'user', ?, 'Read the result', 'message')
                    """, chat, task);
        }
        jdbc.update("""
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, issue_id, chat_session_id, status, priority,
                    originator_user_id, accountable_user_id, initiator_user_id, chat_input_task_id)
                VALUES (?, ?, ?, ?, ?, 'queued', 5, ?, ?, ?, ?)
                """, task, agent, runtime, issue, chat, ownerUserId, ownerUserId, ownerUserId, chat == null ? null : task);
        var prompts = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var deliveries = new java.util.concurrent.atomic.AtomicBoolean();
        String id = "session_" + task;
        String path = "/api/v1/cloud/sessions";
        var endpoint = mockQoderServer.createContext(path, exchange -> {
            try (exchange) {
                String url = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                if (!"Bearer qpat_valid_secret_token".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    exchange.sendResponseHeaders(401, -1);
                    return;
                }
                Object response;
                if (url.equals(path) && "POST".equals(method)) {
                    response = Map.of("id", id);
                } else if (url.equals(path + "/" + id + "/events") && "POST".equals(method)) {
                    var post = json.readTree(exchange.getRequestBody());
                    prompts.add(post.path("events").get(0).path("content").get(0).path("text").asText());
                    response = Map.of();
                } else if (url.equals(path + "/" + id + "/events")) {
                    response = Map.of("data", !deliveries.get() ? List.of() : List.of(
                            Map.of("type", "user.message", "id", "m1", "content",
                                    List.of(Map.of("type", "text", "text", prompts.getFirst()))),
                            Map.of("type", "agent.message", "id", "m2", "content",
                                    List.of(Map.of("type", "text", "text", "Checked the report."))),
                            Map.of("type", "session.status_idle", "id", "m3", "stop_reason", Map.of("type", "end_turn"))));
                } else if (url.equals(path + "/" + id)) {
                    response = Map.of("usage", Map.of("total_credits", 0.0125));
                } else {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                byte[] bytes = json.writeValueAsBytes(response);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        try {
            session.poll(new QoderExecution(session, github, json)::step);
            String state = jdbc.queryForObject("SELECT status || COALESCE(error,'') FROM agent_task_queue WHERE id=?",
                    String.class, task);
            assertThat(state).isEqualTo("running");
            assertThat(prompts).hasSize(1);
            assertThat(prompts.getFirst()).contains("Workspace context example", task.toString())
                    .doesNotContain("mat_", "qpat_valid_secret_token");
            if (issue != null) {
                assertThat(prompts.getFirst()).contains("DMN-17", "multica/dmn-17-inspect-the-output", "Read its report.");
                assertThat(jdbc.queryForObject("SELECT status FROM issue WHERE id=?", String.class, issue)).isEqualTo("in_progress");
            } else {
                assertThat(prompts.getFirst()).contains("Read the result", "Audience: direct room");
                assertThat(session.state.runs.getFirst().reply.path("locale").asText()).isEqualTo("ja");
            }
            var resumed = new QoderSession(connections, target, uri("").toString());
            assertThat(resumed.state.runs.getFirst().taskToken).isEmpty();
            resumed.register();
            deliveries.set(true);
            resumed.poll(new QoderExecution(resumed, github, json)::step);
            assertThat(prompts).hasSize(1);
            assertThat(resumed.state.runs).isEmpty();
            assertThat(jdbc.queryForObject("SELECT status FROM agent_task_queue WHERE id=?", String.class, task))
                    .isEqualTo("completed");
            assertThat(jdbc.queryForObject("SELECT content FROM task_message WHERE task_id=? AND seq=1",
                    String.class, task)).isEqualTo("Checked the report.");
            assertThat(jdbc.queryForObject("""
                    SELECT credits_micros FROM task_usage WHERE task_id=? AND provider='qoder_cloud' AND model=''
                    """, Long.class, task)).isEqualTo(12_500);
            if (issue != null) {
                assertThat(jdbc.queryForObject("SELECT status FROM issue WHERE id=?", String.class, issue)).isEqualTo("in_review");
            } else {
                assertThat(jdbc.queryForObject("""
                        SELECT content FROM chat_message WHERE chat_session_id=? AND role='assistant'
                        """, String.class, chat)).isEqualTo("Checked the report.");
            }
        } finally {
            mockQoderServer.removeContext(endpoint);
        }
    }

    @Test
    void managedSupervisorHandsOffThePostgresLockAndRevokesAnInactiveOwner() throws Exception {
        saveManagedConnection();
        int before = environmentReads.get();
        try (var schema = new IsolatedTestSchema(database, "workspace", "member", "daemon_token", "cloud_agent_connection")) {
            schema.db.update("INSERT INTO workspace SELECT * FROM public.workspace WHERE id=?", workspaceId);
            schema.db.update("INSERT INTO member SELECT * FROM public.member WHERE workspace_id=?", workspaceId);
            schema.db.update("""
                    INSERT INTO cloud_agent_connection SELECT * FROM public.cloud_agent_connection
                    WHERE workspace_id=? AND provider='qoder_cloud'
                    """, workspaceId);
            schema.db.update("""
                    INSERT INTO daemon_token SELECT * FROM public.daemon_token
                    WHERE id IN (SELECT token_id FROM cloud_agent_connection WHERE workspace_id=?)
                    """, workspaceId);
            schema.db.update("UPDATE daemon_token SET expires_at=now()+interval '5 minutes' WHERE workspace_id=?", workspaceId);
            var source = (org.springframework.jdbc.datasource.DriverManagerDataSource) schema.db.getDataSource();
            String endpoint = uri("").toString();
            try (var primary = new QoderSupervisor(source, connections, github, json);
                    var standby = new QoderSupervisor(source, connections, github, json)) {
                primary.start(endpoint);
                org.awaitility.Awaitility.await().atMost(Duration.ofMinutes(2)).untilAsserted(() -> {
                    assertThat(environmentReads.get()).isEqualTo(before + 1);
                    assertThat(jdbc.queryForObject("""
                            SELECT status FROM cloud_agent_connection WHERE workspace_id=? AND provider='qoder_cloud'
                            """, String.class, workspaceId)).isEqualTo("online");
                    assertThat(schema.db.queryForObject("""
                            SELECT expires_at > now()+interval '45 minutes' FROM daemon_token WHERE workspace_id=?
                            """, Boolean.class, workspaceId)).isTrue();
                });
                UUID runtime = jdbc.queryForObject("SELECT id FROM agent_runtime WHERE workspace_id=? AND provider='qoder_cloud'",
                        UUID.class, workspaceId);
                Integer leader = managedLeader();
                assertThat(leader).isNotNull();
                standby.start(endpoint);
                org.awaitility.Awaitility.await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(30))
                        .untilAsserted(() -> {
                            assertThat(managedLeader()).isEqualTo(leader);
                            assertThat(environmentReads.get()).isEqualTo(before + 1);
                        });
                primary.close();
                org.awaitility.Awaitility.await().atMost(Duration.ofMinutes(2)).untilAsserted(() -> {
                    assertThat(managedLeader()).isNotNull().isNotEqualTo(leader);
                    assertThat(environmentReads.get()).isEqualTo(before + 2);
                    assertThat(jdbc.queryForObject("""
                            SELECT status FROM cloud_agent_connection WHERE workspace_id=? AND provider='qoder_cloud'
                            """, String.class, workspaceId)).isEqualTo("online");
                    assertThat(jdbc.queryForObject("SELECT id FROM agent_runtime WHERE workspace_id=? AND provider='qoder_cloud'",
                            UUID.class, workspaceId)).isEqualTo(runtime);
                });
                schema.db.update("UPDATE member SET role='member' WHERE workspace_id=? AND user_id=?", workspaceId, ownerUserId);
                org.awaitility.Awaitility.await().atMost(Duration.ofMinutes(2)).untilAsserted(() ->
                        assertThat(schema.db.queryForObject("SELECT count(*) FROM daemon_token WHERE workspace_id=?",
                                Integer.class, workspaceId)).isZero());
            }
            org.awaitility.Awaitility.await().atMost(Duration.ofMinutes(1)).until(() -> managedLeader() == null);
        }
    }

    private Integer managedLeader() {
        return jdbc.queryForObject("""
                SELECT max(pid) FROM pg_locks
                WHERE locktype='advisory' AND classid=71243 AND objid=8191 AND objsubid=2 AND granted
                  AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                """, Integer.class);
    }

    private String saveManagedConnection() throws Exception {
        String path = "/api/workspaces/" + workspaceId + "/qoder";
        var result = send("PUT", path, ownerJwt, Map.of("name", "Cloud runner", "base_url", mockQoderBaseUrl,
                "environment_id", "env_demo123", "qoder_token", "qpat_valid_secret_token"), Map.of());
        assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
        return path;
    }

    @Test
    void managedRepositoryBindingsMatchGoUrlsAndKeepAuthorizationsOutOfTheJournal() throws Exception {
        String path = "/api/workspaces/" + workspaceId + "/qoder";
        String repo = "https://github.com/Team/Example.git/";
        String key = "https://github.com/team/example";
        var request = new java.util.LinkedHashMap<String, Object>(Map.of("name", "Runner",
                "base_url", mockQoderBaseUrl, "environment_id", "env_demo123", "qoder_token", "qpat_valid_secret_token"));
        for (String invalid : List.of("github.com/team/example", "https://github.com/../example",
                "https://github.com/team/example/other", "https://github.com/team%2Fexample",
                "https://github.com:444/team/example", "https://user@github.com/team/example")) {
            request.put("github_tokens", Map.of(invalid, "fixture-value"));
            assertThat(send("PUT", path, ownerJwt, request, Map.of()).statusCode()).isEqualTo(400);
        }
        request.put("github_tokens", Map.of(repo, "fixture-value", key, "second"));
        assertThat(send("PUT", path, ownerJwt, request, Map.of()).statusCode()).isEqualTo(400);
        request.put("github_tokens", Map.of(repo, "fixture-value"));
        assertThat(send("PUT", path, ownerJwt, request, Map.of()).statusCode()).isEqualTo(200);
        request.put("github_tokens", Map.of(key, ""));
        var saved = send("PUT", path, ownerJwt, request, Map.of());
        assertThat(saved.statusCode()).isEqualTo(200);
        assertThat(saved.body()).doesNotContain("fixture-value");
        assertThat(json.readTree(saved.body()).path("repositories")).isEqualTo(json.valueToTree(List.of(key)));
        long revision = jdbc.queryForObject("SELECT revision FROM cloud_agent_connection WHERE workspace_id=?",
                Long.class, workspaceId);
        var session = new QoderSession(connections, new QoderConnections.Target(workspaceId, revision), uri("").toString());
        var resource = QoderResources.repository(repo, "refs/heads/topic");
        var resolved = new QoderResources(session, github).authorize(List.of(resource));
        assertThat(resolved.repositories().getFirst().path("authorization_token").asText()).isEqualTo("fixture-value");
        assertThat(resolved.rotating()).isFalse();
        assertThat(resolved.fingerprint()).isEqualTo(DaemonRuntimeCatalog.sha256Hex(
                "multica-qoder-resources-v1\n" + key + "\0topic\0fixture-value\n"));
        assertThat(resource.path("checkout").path("name").asText()).isEqualTo("topic");
        assertThat(resource.has("authorization_token")).isFalse();
        assertThat(resolved.toString()).doesNotContain("fixture-value");
    }

    @Test
    void managedRuntimeRestartsFromAnEncryptedJournalWithoutReplayingATaskCredential() throws Exception {
        String path = saveManagedConnection();
        long revision = jdbc.queryForObject("SELECT revision FROM cloud_agent_connection WHERE workspace_id=?",
                Long.class, workspaceId);
        var target = new QoderConnections.Target(workspaceId, revision);
        var first = new QoderSession(connections, target, uri("").toString());
        first.register();
        String runtime = first.state.runtimeId;
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM agent_runtime WHERE id=? AND workspace_id=? AND provider='qoder_cloud'
                    AND visibility='public' AND owner_id=? AND daemon_id=?
                """, Integer.class, UUID.fromString(runtime), workspaceId, ownerUserId, "qoder-managed-" + workspaceId))
                .isEqualTo(1);
        var status = send("GET", path, ownerJwt, null, Map.of());
        assertThat(json.readTree(status.body()).path("status").asText()).isEqualTo("online");
        var pending = new QoderJournal.Run();
        pending.phase = "sending";
        pending.taskId = UUID.randomUUID().toString();
        pending.taskToken = "temporary-task-credential";
        pending.sessionId = "sess_fixture";
        pending.prompt = "private fixture prompt";
        pending.deadline = java.time.Instant.now().plusSeconds(7200);
        first.poll(() -> {
            first.state.runs.add(pending);
            first.persist();
        });
        String encrypted = jdbc.queryForObject("SELECT journal_encrypted FROM cloud_agent_connection WHERE workspace_id=?",
                String.class, workspaceId);
        assertThat(encrypted).doesNotContain(pending.prompt);
        var raw = secretBox.openVcsBase64(encrypted);
        assertThat(raw).doesNotContain(pending.taskToken);
        assertThat(json.readTree(raw).at("/runs/0/task_id").asText()).isEqualTo(pending.taskId);
        var restarted = new QoderSession(connections, target, uri("").toString());
        restarted.register();
        assertThat(restarted.state.runtimeId).isEqualTo(runtime);
        var loaded = restarted.state.runs.getFirst();
        assertThat(loaded.phase).isEqualTo("sending");
        assertThat(loaded.prompt).isEqualTo(pending.prompt);
        assertThat(loaded.taskToken).isEmpty();
        assertThat(loaded.deadline).isEqualTo(pending.deadline);
        restarted.poll(() -> restarted.remove(loaded));
        assertThat(connections.load(target).journal().runs).isEmpty();
    }

    @Test
    void qoderSettingsEnforceBridgeConcurrencyAndTimeLimits() throws Exception {
        String path = saveManagedConnection();
        var input = new java.util.HashMap<String, Object>(Map.of("name", "Cloud runner",
                "base_url", mockQoderBaseUrl, "environment_id", "env_demo123"));
        for (var invalid : List.of(Map.of("max_concurrency", 11), Map.of("max_concurrency", -1),
                Map.of("run_timeout_minutes", 4), Map.of("run_timeout_minutes", 241))) {
            var bad = new java.util.HashMap<>(input);
            bad.putAll(invalid);
            assertThat(send("PUT", path, ownerJwt, bad, Map.of()).statusCode()).isEqualTo(400);
        }
        input.put("max_concurrency", 10);
        input.put("run_timeout_minutes", 240);
        var saved = send("PUT", path, ownerJwt, input, Map.of());
        assertThat(saved.statusCode()).as(saved.body()).isEqualTo(200);
        assertThat(json.readTree(saved.body()).path("max_concurrency").asInt()).isEqualTo(10);
        assertThat(json.readTree(saved.body()).path("run_timeout_minutes").asInt()).isEqualTo(240);
    }

    @Test
    void managedExecutionLeaseRejectsChangesAndCannotClearASuccessor() throws Exception {
        String path = saveManagedConnection();
        long revision = jdbc.queryForObject("SELECT revision FROM cloud_agent_connection WHERE workspace_id=?",
                Long.class, workspaceId);
        assertThat(connections.acquire(workspaceId, revision + 1, true)).isNull();
        var first = connections.acquire(workspaceId, revision, true);
        assertThat(first).isNotNull();
        assertThat(connections.acquire(workspaceId, revision, true)).isNull();
        assertThat(send("POST", path + "/stop", ownerJwt, Map.of(), Map.of()).statusCode()).isEqualTo(409);
        jdbc.update("UPDATE cloud_agent_connection SET busy_until=now()-interval '1 minute' WHERE workspace_id=?",
                workspaceId);
        var second = connections.acquire(workspaceId, revision, true);
        assertThat(second).isNotNull();
        connections.release(first);
        assertThat(connections.acquire(workspaceId, revision, true)).isNull();
        connections.release(second);
        jdbc.update("UPDATE member SET role='member' WHERE workspace_id=? AND user_id=?", workspaceId, ownerUserId);
        assertThat(connections.acquire(workspaceId, revision, true)).isNull();
    }

    @Test
    void retirementUsesOnlyProviderCredentialsAndWaitsForRemoteCancellation() throws Exception {
        String path = saveManagedConnection();
        UUID runtime = registerSingleRuntime("claude");
        UUID agent = UUID.randomUUID();
        UUID task = UUID.randomUUID();
        jdbc.update("UPDATE agent_runtime SET provider='qoder_cloud' WHERE id=?", runtime);
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status)
                VALUES (?, ?, 'Cloud runner', 'local', ?, ?, 'working')
                """, agent, workspaceId, runtime, ownerUserId);
        jdbc.update("""
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, status, started_at, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, 'running', now(), ?, ?)
                """, task, agent, runtime, ownerUserId, ownerUserId);
        String session = "sess_" + workspaceId;
        String journal = secretBox.sealVcsBase64(json.writeValueAsString(Map.of("run", Map.of(
                "task_id", task.toString(), "session_id", session, "prompt", "confidential fixture"))));
        jdbc.update("UPDATE cloud_agent_connection SET journal_encrypted=? WHERE workspace_id=?", journal, workspaceId);
        String endpoint = "/api/v1/cloud/sessions/" + session;
        var calls = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var idle = new java.util.concurrent.atomic.AtomicBoolean();
        mockQoderServer.createContext(endpoint, exchange -> {
            try (exchange) {
                if (!"Bearer qpat_valid_secret_token".equals(exchange.getRequestHeaders().getFirst("Authorization"))
                        || exchange.getRequestHeaders().containsKey("X-Workspace-ID")) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                calls.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
                byte[] response = json.writeValueAsBytes(Map.of("status", idle.get() ? "idle" : "running"));
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        try {
            assertThat(connections.cleanup(workspaceId)).isFalse();
            assertThat(calls).isEmpty();
            jdbc.update("UPDATE member SET role='member' WHERE workspace_id=? AND user_id=?", workspaceId, ownerUserId);
            assertThat(connections.cleanup(workspaceId)).isFalse();
            assertThat(calls).containsExactly("POST " + endpoint + "/cancel", "GET " + endpoint);
            assertThat(jdbc.queryForObject("SELECT journal_encrypted FROM cloud_agent_connection WHERE workspace_id=?",
                    String.class, workspaceId)).isEqualTo(journal);
            assertThat(jdbc.queryForObject("SELECT status FROM agent_task_queue WHERE id=?", String.class, task))
                    .isEqualTo("failed");
            assertThat(jdbc.queryForObject("SELECT failure_reason FROM agent_task_queue WHERE id=?", String.class, task))
                    .isEqualTo("qoder_cloud_execution");
            idle.set(true);
            assertThat(connections.cleanup(workspaceId)).isTrue();
            assertThat(connections.cleanup(workspaceId)).isTrue();
            assertThat(calls).hasSize(4);
            assertThat(jdbc.queryForObject("SELECT journal_encrypted FROM cloud_agent_connection WHERE workspace_id=?",
                    String.class, workspaceId)).isEmpty();
            assertThat(send("POST", path + "/stop", ownerJwt, Map.of(), Map.of()).statusCode()).isEqualTo(403);
        } finally {
            mockQoderServer.removeContext(endpoint);
        }
    }

    @Test
    void disconnectRetainsUnconfirmedJournalAndAcceptsAnAlreadyGoneSession() throws Exception {
        String path = saveManagedConnection();
        String session = "sess_" + workspaceId;
        String endpoint = "/api/v1/cloud/sessions/" + session + "/cancel";
        String journal = secretBox.sealVcsBase64(json.writeValueAsString(Map.of("cleanup", List.of(session))));
        jdbc.update("UPDATE cloud_agent_connection SET journal_encrypted=? WHERE workspace_id=?", journal, workspaceId);
        mockQoderServer.createContext(endpoint, exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(503, -1);
            }
        });
        try {
            var result = send("DELETE", path, ownerJwt, Map.of(), Map.of());
            assertThat(result.statusCode()).as(result.body()).isEqualTo(409);
            assertThat(result.body()).contains("cancelling remote sessions").doesNotContain(journal);
            assertThat(jdbc.queryForObject("""
                    SELECT count(*) FROM cloud_agent_connection c LEFT JOIN daemon_token d ON d.id=c.token_id
                    WHERE c.workspace_id=? AND NOT c.enabled AND c.journal_encrypted=? AND d.id IS NULL
                    """, Integer.class, workspaceId, journal)).isEqualTo(1);
        } finally {
            mockQoderServer.removeContext(endpoint);
        }
        assertThat(send("DELETE", path, ownerJwt, Map.of(), Map.of()).statusCode()).isEqualTo(200);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM cloud_agent_connection WHERE workspace_id=?",
                Integer.class, workspaceId)).isZero();
    }

    private UUID registerSingleRuntime(String type) throws Exception {
        Map<String, Object> body = Map.of(
                "workspace_id", workspaceId.toString(),
                "daemon_id", daemonId,
                "device_name", "Test Daemon Host",
                "runtimes", List.of(Map.of(
                        "name", "Test " + type,
                        "type", type,
                        "version", "1.0.0",
                        "status", "online")));
        HttpResponse<String> res = send("POST", "/api/daemon/register", ownerFullPat, body, Map.of());
        assertThat(res.statusCode()).isEqualTo(200);
        return UUID.fromString(json.readTree(res.body()).path("runtimes").get(0).path("id").asText());
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private HttpResponse<String> send(
            String method,
            String path,
            String bearerToken,
            Object jsonBody,
            Map<String, String> extraHeaders)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(10));
        if (bearerToken != null) {
            b.header("Authorization", "Bearer " + bearerToken);
        }
        for (var entry : extraHeaders.entrySet()) {
            b.header(entry.getKey(), entry.getValue());
        }
        if (jsonBody != null) {
            String payload = json.writeValueAsString(jsonBody);
            b.header("Content-Type", "application/json");
            b.method(method, HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
        } else if ("POST".equals(method) || "PUT".equals(method) || "PATCH".equals(method)) {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static JsonNode awaitFrameOfType(BlockingQueue<JsonNode> frames, String wantType)
            throws InterruptedException {
        return awaitFrameMatching(frames, n -> wantType.equals(n.path("type").asText()));
    }

    private static JsonNode awaitFrameMatching(
            BlockingQueue<JsonNode> frames, java.util.function.Predicate<JsonNode> predicate)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        List<String> seen = new ArrayList<>();
        while (System.nanoTime() < deadline) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            JsonNode next = frames.poll(Math.max(10L, remainingMs), TimeUnit.MILLISECONDS);
            if (next == null) {
                break;
            }
            if (predicate.test(next)) {
                return next;
            }
            seen.add(next.toString());
        }
        throw new AssertionError("Timed out waiting for matching WS frame; saw: " + seen);
    }
}
