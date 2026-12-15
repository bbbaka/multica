package ai.multica.server.agents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.ServerApplication;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.crypto.DataKeyException;
import ai.multica.server.crypto.DataKeyUnwrapper;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationUtils;

@SpringBootTest(
        classes = {ServerApplication.class, AgentMutationDatabaseTest.FakeKmsConfig.class},
        properties = {
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=",
            "JWT_SECRET=agent-mutation-test-secret",
            "ACCESS_ALLOWED_EMAILS=",
            "FF_COMPOSIO_MCP_APPS=true",
            "COMPOSIO_API_KEY=fixture-composio-key",
            "COMPOSIO_STATE_SECRET=fixture-state-secret",
            "MULTICA_APP_URL=https://app.example.test",
            "MULTICA_DATA_KEY_KMS_KEY_ID=arn:aws:kms:us-east-1:111122223333:key/agent-mutation-test",
            "MULTICA_AGENT_SECRET_WRITE_MODE=sealed",
            "MULTICA_CLOUD_SERVICE_TOKEN=cloud-svc-token"
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Transactional
class AgentMutationDatabaseTest {
    private static final int KMS_KEY_ID = 930_001;
    private static final Map<UUID, String> CLOUD_POLICIES = new ConcurrentHashMap<>();
    private static HttpServer cloudServer;

    @DynamicPropertySource
    static void registerCloudServer(DynamicPropertyRegistry registry) throws IOException {
        if (cloudServer == null) {
            cloudServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            cloudServer.createContext("/api/v1/internal/entitlement-policies/", exchange -> {
                String path = exchange.getRequestURI().getPath();
                String[] parts = path.split("/");
                // /api/v1/internal/entitlement-policies/{workspaceId}
                UUID wsId = parts.length >= 6 ? UUID.fromString(parts[5]) : null;
                String body = wsId == null ? null : CLOUD_POLICIES.get(wsId);
                if (body == null) {
                    body = defaultUnlimitedPolicy(wsId);
                }
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            });
            cloudServer.start();
        }
        String baseUrl = "http://127.0.0.1:" + cloudServer.getAddress().getPort();
        registry.add("MULTICA_CLOUD_URL", () -> baseUrl);
    }

    @AfterAll
    static void stopCloudServer() {
        if (cloudServer != null) {
            cloudServer.stop(0);
            cloudServer = null;
        }
    }

    private static String defaultUnlimitedPolicy(UUID wsId) {
        String validUntil = Instant.now().plus(Duration.ofMinutes(5)).toString();
        return """
                {
                  "schema_version": 1,
                  "workspace_id": "%s",
                  "plan_key": "pro",
                  "policy_revision": 1,
                  "subscription_version": 1,
                  "valid_until": "%s",
                  "valid_for_seconds": 60,
                  "gates": {
                    "autopilot_runs": {"action": "off"},
                    "dashboard_history_days": {"action": "off"}
                  },
                  "features": {
                    "agent_invocation_members": {"action": "off"},
                    "team_app_accounts": {"action": "off"}
                  }
                }
                """.formatted(wsId, validUntil);
    }

    @TestConfiguration
    static class FakeKmsConfig {
        @Bean
        @Primary
        DataKeyUnwrapper fakeDataKeyUnwrapper() {
            return (keyId, wrappedKey) -> {
                String expected = "wrapped-" + keyId;
                if (!expected.equals(new String(wrappedKey, StandardCharsets.UTF_8))) {
                    throw new DataKeyException("InvalidCiphertextException");
                }
                byte[] raw = new byte[32];
                Arrays.fill(raw, (byte) 0x5A);
                return raw;
            };
        }
    }

    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate jdbc;
    @Autowired JdbcClient jdbcClient;
    @Autowired SessionTokens sessions;
    @Autowired ObjectMapper json;
    @Autowired AgentSecretCodec secretCodec;
    @Autowired ApplicationEvents events;

    private UUID workspace;
    private UUID owner;
    private UUID member;
    private UUID colleague;
    private UUID guest;
    private UUID codexRuntime;
    private UUID claudeRuntime;
    private String ownerToken;
    private String memberToken;
    private String guestToken;

    @BeforeEach
    void setUp() {
        jdbcClient.sql("INSERT INTO data_encryption_key (id, wrapped_key) VALUES (:id, :wrapped) ON CONFLICT (id) DO NOTHING")
                .param("id", KMS_KEY_ID)
                .param("wrapped", ("wrapped-" + KMS_KEY_ID).getBytes(StandardCharsets.UTF_8), Types.BINARY)
                .update();
        secretCodec.reload();
        assertThat(secretCodec.writesSealed()).isTrue();

        workspace = UUID.randomUUID();
        owner = UUID.randomUUID();
        member = UUID.randomUUID();
        colleague = UUID.randomUUID();
        guest = UUID.randomUUID();

        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Agents KMS', ?, 'AGT')",
                workspace, "agents-kms-" + workspace);
        insertMember(owner, "owner", "zh-CN");
        insertMember(member, "member", "en");
        insertMember(colleague, "member", "en");
        insertMember(guest, "guest", "en");

        ownerToken = sessions.issue(owner, owner + "@example.test", "Owner");
        memberToken = sessions.issue(member, member + "@example.test", "Member");
        guestToken = sessions.issue(guest, guest + "@example.test", "Guest");

        codexRuntime = jdbc.queryForObject("""
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, visibility, owner_id)
                VALUES (?, 'Codex Public', 'local', 'codex', 'online', 'public', ?) RETURNING id
                """, UUID.class, workspace, owner);
        claudeRuntime = jdbc.queryForObject("""
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, visibility, owner_id)
                VALUES (?, 'Claude Public', 'local', 'claude', 'online', 'public', ?) RETURNING id
                """, UUID.class, workspace, owner);
    }

    private void insertMember(UUID userId, String role, String language) {
        jdbc.update("INSERT INTO \"user\" (id, name, email, language) VALUES (?, 'User', ?, ?)",
                userId, userId + "@example.test", language);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)",
                workspace, userId, role);
    }

    private MvcResult performRaw(MockHttpServletRequestBuilder req, String token, int expectedStatus) throws Exception {
        return mvc.perform(req
                        .header("X-Workspace-ID", workspace.toString())
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().is(expectedStatus))
                .andReturn();
    }

    private JsonNode send(MockHttpServletRequestBuilder req, String token, int expectedStatus) throws Exception {
        byte[] body = performRaw(req, token, expectedStatus).getResponse().getContentAsByteArray();
        return body.length == 0 ? json.nullNode() : json.readTree(body);
    }

    private String issueTaskToken(UUID agentId, UUID runtimeId, UUID originatorId) {
        String rawToken = "mat_" + UUID.randomUUID();
        UUID taskId = jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, status, originator_user_id, accountable_user_id)
                VALUES (?, ?, 'running', ?, ?) RETURNING id
                """, UUID.class, agentId, runtimeId, originatorId, originatorId);
        jdbc.update("""
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (encode(sha256(?::bytea), 'hex'), ?, ?, ?, ?, now() + interval '1 day')
                """, rawToken, taskId, agentId, workspace, owner);
        return rawToken;
    }

    @Test
    void createUpdateAndReadAgentsAndMcpServersWithKmsEnvelopeEncryption() throws Exception {
        UUID skillId = jdbc.queryForObject("""
                INSERT INTO skill (workspace_id, name, description, content, created_by)
                VALUES (?, 'Review Skill', 'Desc', '# Review', ?) RETURNING id
                """, UUID.class, workspace, member);

        String createPayload = json.writeValueAsString(Map.ofEntries(
                Map.entry("name", "  Sealed Builder  "),
                Map.entry("description", "Handles KMS-sealed tasks"),
                Map.entry("instructions", "Always run tests."),
                Map.entry("runtime_id", claudeRuntime.toString()),
                Map.entry("runtime_config", Map.of("gateway", Map.of("url", "https://gw.test", "token", "gw-secret-1"))),
                Map.entry("custom_env", Map.of("OPENAI_API_KEY", "sk-secret-value-12345678", "MODE", "prod")),
                Map.entry("custom_args", List.of("--api-key", "super-secret-arg-value", "--verbose")),
                Map.entry("mcp_config", Map.of("docs", Map.of("url", "https://mcp.example.test"))),
                Map.entry("skill_ids", List.of(skillId.toString())),
                Map.entry("model", "claude-sonnet-4-6"),
                Map.entry("thinking_level", "high"),
                Map.entry("conversation_starters", List.of(Map.of("label", " Audit ", "prompt", " Run audit "))),
                Map.entry("composio_toolkit_allowlist", List.of("GitHub", "slack"))));

        send(post("/api/agents/").content(createPayload), guestToken, 403);

        JsonNode created = send(post("/api/agents/").content(createPayload), memberToken, 201);
        UUID agentId = UUID.fromString(created.required("id").asText());
        assertThat(created.required("name").asText()).isEqualTo("Sealed Builder");
        assertThat(created.required("status").asText()).isEqualTo("idle");
        assertThat(created.required("visibility").asText()).isEqualTo("workspace");
        assertThat(created.required("permission_mode").asText()).isEqualTo("public_to");
        assertThat(created.required("custom_env_key_count").asInt()).isEqualTo(2);
        assertThat(created.required("has_custom_env").asBoolean()).isTrue();
        assertThat(created.requiredAt("/runtime_config/gateway/token").asText()).isEqualTo("***");
        // Creator sees unredacted custom_args and mcp_config.
        assertThat(created.required("custom_args"))
                .isEqualTo(json.readTree("[\"--api-key\",\"super-secret-arg-value\",\"--verbose\"]"));
        assertThat(created.requiredAt("/mcp_config/docs/url").asText()).isEqualTo("https://mcp.example.test");
        assertThat(created.required("composio_toolkit_allowlist"))
                .isEqualTo(json.readTree("[\"github\",\"slack\"]"));
        assertThat(created.requiredAt("/skills/0/id").asText()).isEqualTo(skillId.toString());

        // Verify PostgreSQL stores placeholders in plaintext columns and ciphertext in *_sealed BYTEA columns.
        Map<String, Object> rawRow = jdbc.queryForMap("""
                SELECT custom_env::text AS env_plain, custom_env_sealed IS NOT NULL AS env_sealed,
                       custom_args::text AS args_plain, custom_args_sealed IS NOT NULL AS args_sealed,
                       mcp_config IS NULL AS mcp_null, mcp_config_sealed IS NOT NULL AS mcp_sealed
                FROM agent WHERE id = ?
                """, agentId);
        assertThat(rawRow.get("env_plain")).isEqualTo("{}");
        assertThat(rawRow.get("env_sealed")).isEqualTo(true);
        assertThat(rawRow.get("args_plain")).isEqualTo("[]");
        assertThat(rawRow.get("args_sealed")).isEqualTo(true);
        assertThat(rawRow.get("mcp_null")).isEqualTo(true);
        assertThat(rawRow.get("mcp_sealed")).isEqualTo(true);

        // Non-owner colleague reads via GET /api/agents/{id}: secrets are decrypted then redacted!
        JsonNode colleagueView = send(get("/api/agents/" + agentId), sessions.issue(colleague, "c@test", "C"), 200);
        assertThat(colleagueView.required("custom_args"))
                .isEqualTo(json.readTree("[\"--api-key\",\"****\",\"--verbose\"]"));
        assertThat(colleagueView.required("custom_args_redacted").asBoolean()).isTrue();
        assertThat(colleagueView.required("mcp_config").isNull()).isTrue();
        assertThat(colleagueView.required("mcp_config_redacted").asBoolean()).isTrue();
        assertThat(colleagueView.required("composio_toolkit_allowlist_redacted").asBoolean()).isTrue();

        // AgentEnvironment GET/PUT works seamlessly against KMS-sealed custom_env.
        JsonNode revealedEnv = send(get("/api/agents/" + agentId + "/env"), memberToken, 200);
        assertThat(revealedEnv.requiredAt("/custom_env/OPENAI_API_KEY").asText())
                .isEqualTo("sk-secret-value-12345678");
        send(put("/api/agents/" + agentId + "/env")
                .content("{\"custom_env\":{\"OPENAI_API_KEY\":\"****\",\"NEW_KEY\":\"v2\"}}"), memberToken, 200);
        assertThat(send(get("/api/agents/" + agentId + "/env"), memberToken, 200).required("custom_env"))
                .isEqualTo(json.readTree("{\"OPENAI_API_KEY\":\"sk-secret-value-12345678\",\"NEW_KEY\":\"v2\"}"));

        // WorkspaceMcpServers & AgentMcpAssignments seal config into config_sealed and still project transport!
        JsonNode mcpServer = send(post("/api/workspaces/" + workspace + "/mcp-servers")
                .content("{\"name\":\"docs_srv\",\"config\":{\"type\":\"streamable-http\",\"url\":\"https://mcp.test\"}}"),
                ownerToken, 201);
        UUID serverId = UUID.fromString(mcpServer.required("id").asText());
        assertThat(mcpServer.required("transport").asText()).isEqualTo("http");
        assertThat(jdbc.queryForObject(
                "SELECT config IS NULL AND config_sealed IS NOT NULL FROM workspace_mcp_server WHERE id = ?",
                Boolean.class, serverId)).isTrue();
        JsonNode assignedMcp = send(post("/api/agents/" + agentId + "/mcp-servers")
                .content("{\"server_id\":\"" + serverId + "\"}"), memberToken, 200);
        assertThat(assignedMcp.requiredAt("/0/transport").asText()).isEqualTo("http");

        // Queued task on claudeRuntime should move to codexRuntime when PUT /api/agents/{id} switches runtime,
        // masked "***" gateway token & "****" custom_args should restore, and incompatible claude model should clear.
        UUID queuedTask = jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, status)
                VALUES (?, ?, 'queued') RETURNING id
                """, UUID.class, agentId, claudeRuntime);

        send(put("/api/agents/" + agentId).content("{\"custom_env\":{}}"), memberToken, 400);

        String updatePayload = json.writeValueAsString(Map.of(
                "runtime_id", codexRuntime.toString(),
                "runtime_config", Map.of("gateway", Map.of("url", "https://gw2.test", "token", "***")),
                "custom_args", List.of("--api-key", "****", "--extra"),
                "service_tier", "fast",
                "tool_details_visibility", "restricted"));

        JsonNode updated = send(put("/api/agents/" + agentId + "/").content(updatePayload), memberToken, 200);
        assertThat(updated.required("runtime_id").asText()).isEqualTo(codexRuntime.toString());
        // claude-sonnet-4-6 was incompatible with codex and automatically cleared!
        assertThat(updated.required("model").asText()).isEmpty();
        assertThat(updated.required("service_tier").asText()).isEqualTo("fast");
        assertThat(updated.required("tool_details_visibility").asText()).isEqualTo("restricted");
        assertThat(updated.required("custom_args"))
                .isEqualTo(json.readTree("[\"--api-key\",\"super-secret-arg-value\",\"--extra\"]"));
        assertThat(jdbc.queryForObject(
                "SELECT runtime_config->'gateway'->>'token' FROM agent WHERE id = ?", String.class, agentId))
                .isEqualTo("gw-secret-1");
        assertThat(jdbc.queryForObject(
                "SELECT runtime_id FROM agent_task_queue WHERE id = ?", UUID.class, queuedTask))
                .isEqualTo(codexRuntime);

        // Machine token cannot modify custom_args, mcp_config, tool_details_visibility, or access.
        String mat = issueTaskToken(agentId, codexRuntime, member);
        send(put("/api/agents/" + agentId).content("{\"custom_args\":[]}"), mat, 403);
        send(put("/api/agents/" + agentId).content("{\"tool_details_visibility\":\"everyone\"}"), mat, 403);
        send(put("/api/agents/" + agentId).content("{\"permission_mode\":\"private\"}"), mat, 403);

        // Clear nullable fields explicitly.
        var cleared = new java.util.LinkedHashMap<String, Object>();
        cleared.put("mcp_config", null);
        cleared.put("thinking_level", "");
        cleared.put("service_tier", "");
        cleared.put("composio_toolkit_allowlist", null);
        JsonNode afterClear = send(put("/api/agents/" + agentId).content(json.writeValueAsString(cleared)),
                memberToken, 200);
        assertThat(afterClear.required("mcp_config").isNull()).isTrue();
        assertThat(afterClear.required("thinking_level").asText()).isEmpty();
        assertThat(afterClear.required("service_tier").asText()).isEmpty();
        assertThat(afterClear.has("composio_toolkit_allowlist")).isFalse();

        TransactionSynchronizationUtils.triggerAfterCommit();
        List<String> eventTypes = events.stream(WorkspaceEvent.class).map(WorkspaceEvent::type).toList();
        assertThat(eventTypes).contains("agent:created", "agent:status");
        events.stream(WorkspaceEvent.class)
                .filter(e -> "agent:created".equals(e.type()) || "agent:status".equals(e.type()))
                .forEach(e -> assertThat(json.valueToTree(e.payload()).toString())
                        .doesNotContain("super-secret-arg-value", "gw-secret-1", "mcp.example.test"));
    }

    @Test
    void mikaBootstrapArchiveAndCancelTasksFollowSystemAgentRules() throws Exception {
        send(post("/api/agents/mika").content("{}"), ownerToken, 400);

        JsonNode first = send(post("/api/agents/mika")
                .content("{\"runtime_id\":\"" + codexRuntime + "\",\"model\":\"gpt-5.4\"}"), ownerToken, 201);
        UUID mikaId = UUID.fromString(first.requiredAt("/agent/id").asText());
        String sessionId = first.requiredAt("/onboarding_session/id").asText();
        assertThat(first.requiredAt("/agent/system_key").asText()).isEqualTo("mika");
        assertThat(first.requiredAt("/agent/description").asText()).contains("你的工作区 Chief of Staff");
        assertThat(first.requiredAt("/agent/system_instructions").asText()).isNotBlank();
        assertThat(first.requiredAt("/agent/visibility").asText()).isEqualTo("workspace");

        // Idempotent second call returns 200 OK with the exact same Mika agent and onboarding session.
        JsonNode second = send(post("/api/agents/mika").content(""), ownerToken, 200);
        assertThat(second.requiredAt("/agent/id").asText()).isEqualTo(mikaId.toString());
        assertThat(second.requiredAt("/onboarding_session/id").asText()).isEqualTo(sessionId);

        // Enqueue 2 tasks for Mika and cancel them via POST /api/agents/{id}/cancel-tasks.
        for (String st : List.of("queued", "running")) {
            jdbc.update("INSERT INTO agent_task_queue (agent_id, runtime_id, status) VALUES (?, ?, ?)",
                    mikaId, codexRuntime, st);
        }
        JsonNode cancelled = send(post("/api/agents/" + mikaId + "/cancel-tasks"), ownerToken, 200);
        assertThat(cancelled.required("cancelled").asInt()).isEqualTo(2);

        // Non-Mika built-in system_key user agent cannot be archived (400), whereas Mika CAN be archived (200).
        UUID otherSystem = jdbc.queryForObject("""
                INSERT INTO agent (workspace_id, name, kind, system_key, runtime_mode, owner_id, permission_mode)
                VALUES (?, 'Guard', 'user', 'builtin_guard', 'local', ?, 'private') RETURNING id
                """, UUID.class, workspace, owner);
        assertThat(send(post("/api/agents/" + otherSystem + "/archive"), ownerToken, 400)
                .required("error").asText()).contains("built into Multica");

        jdbc.update("INSERT INTO agent_task_queue (agent_id, runtime_id, status) VALUES (?, ?, 'queued')",
                mikaId, codexRuntime);
        JsonNode archivedMika = send(post("/api/agents/" + mikaId + "/archive"), ownerToken, 200);
        assertThat(archivedMika.required("archived_at").isNull()).isFalse();
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM agent_task_queue WHERE agent_id = ? AND status = 'queued'",
                Integer.class, mikaId)).isZero();

        // Already archived -> 409, and POST /api/agents/mika refuses to provision past archived Mika -> 409.
        send(post("/api/agents/" + mikaId + "/archive"), ownerToken, 409);
        assertThat(send(post("/api/agents/mika").content("{}"), ownerToken, 409)
                .required("error").asText()).contains("Mika is archived");
    }

    @Test
    void enforcesCloudPaidFeaturesConnectedAppsAndDashboardHistoryLimit() throws Exception {
        String enforcedPolicy = """
                {
                  "schema_version": 1,
                  "workspace_id": "%s",
                  "plan_key": "free",
                  "policy_revision": 7,
                  "subscription_version": 3,
                  "valid_until": "%s",
                  "valid_for_seconds": 60,
                  "gates": {
                    "autopilot_runs": {"action": "off"},
                    "dashboard_history_days": {"action": "enforce", "limit": 7}
                  },
                  "features": {
                    "agent_invocation_members": {"action": "enforce"},
                    "team_app_accounts": {"action": "enforce"}
                  }
                }
                """.formatted(workspace, Instant.now().plus(Duration.ofMinutes(5)));
        CLOUD_POLICIES.put(workspace, enforcedPolicy);

        // 1. agent_invocation_members enforced -> specific member allow-list rejected with 403 feature_locked.
        String lockedAgentBody = json.writeValueAsString(Map.of(
                "name", "Member Only Agent",
                "runtime_id", codexRuntime.toString(),
                "permission_mode", "public_to",
                "invocation_targets", List.of(Map.of("target_type", "member", "target_id", colleague.toString()))));
        JsonNode lockedResp = send(post("/api/agents").content(lockedAgentBody), memberToken, 403);
        assertThat(lockedResp.required("code").asText()).isEqualTo("feature_locked");
        assertThat(lockedResp.required("feature").asText()).isEqualTo("agent_invocation_members");

        // Workspace-wide agent creation remains free!
        JsonNode freeAgent = send(post("/api/agents").content(json.writeValueAsString(Map.of(
                "name", "Free Workspace Agent",
                "runtime_id", codexRuntime.toString()))), memberToken, 201);
        UUID agentId = UUID.fromString(freeAgent.required("id").asText());

        // 2. PUT /api/agents/{id}/apps:
        //    - mat_ task token rejected by Authentication (401/403) because route has no @TaskPermission
        //    - Feishu team scope -> 400
        //    - non-admin assigning team scope -> 403
        //    - admin assigning team scope under enforced team_app_accounts -> 403 feature_locked
        //    - personal scope succeeds and syncs composio_toolkit_allowlist!
        String mat = issueTaskToken(agentId, codexRuntime, member);
        mvc.perform(put("/api/agents/" + agentId + "/apps")
                        .header("X-Workspace-ID", workspace.toString())
                        .header("Authorization", "Bearer " + mat)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"apps\":[]}"))
                .andExpect(result -> assertThat(result.getResponse().getStatus()).isIn(401, 403));

        send(put("/api/agents/" + agentId + "/apps")
                .content("{\"apps\":[{\"toolkit_slug\":\"feishu\",\"account_scope\":\"team\"}]}"),
                ownerToken, 400);
        send(put("/api/agents/" + agentId + "/apps")
                .content("{\"apps\":[{\"toolkit_slug\":\"sentry\",\"account_scope\":\"team\",\"level\":\"read\"}]}"),
                memberToken, 403);
        JsonNode teamLocked = send(put("/api/agents/" + agentId + "/apps")
                .content("{\"apps\":[{\"toolkit_slug\":\"sentry\",\"account_scope\":\"team\",\"level\":\"read\"}]}"),
                ownerToken, 403);
        assertThat(teamLocked.required("code").asText()).isEqualTo("feature_locked");
        assertThat(teamLocked.required("feature").asText()).isEqualTo("team_app_accounts");

        JsonNode savedApps = send(put("/api/agents/" + agentId + "/apps")
                .content("""
                        {"apps":[
                          {"toolkit_slug":"GitHub","account_scope":"personal"},
                          {"toolkit_slug":"slack","account_scope":"personal","level":"confirm_writes"}
                        ]}
                        """),
                memberToken, 200);
        assertThat(savedApps.required("apps")).hasSize(2);
        assertThat(savedApps.requiredAt("/apps/0/toolkit_slug").asText()).isEqualTo("github");
        assertThat(savedApps.requiredAt("/apps/0/level").asText()).isEqualTo("write");
        assertThat(savedApps.requiredAt("/apps/1/level").asText()).isEqualTo("confirm_writes");
        assertThat(send(get("/api/agents/" + agentId), memberToken, 200).required("composio_toolkit_allowlist"))
                .isEqualTo(json.readTree("[\"github\",\"slack\"]"));

        // 3. Dashboard history clamping under Cloud enforce=7 sets X-Dashboard-History-Limit-Days: 7
        //    and excludes usage older than 7 days!
        jdbc.update("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, status, started_at, completed_at)
                VALUES (?, ?, 'completed', now() - interval '2 days' - interval '30 seconds', now() - interval '2 days'),
                       (?, ?, 'completed', now() - interval '20 days' - interval '60 seconds', now() - interval '20 days')
                """, agentId, codexRuntime, agentId, codexRuntime);
        jdbc.update("""
                INSERT INTO task_usage_hourly (
                    bucket_hour, workspace_id, runtime_id, agent_id, provider, model,
                    input_tokens, output_tokens, task_count
                ) VALUES (date_trunc('hour', now() - interval '2 days'), ?, ?, ?, 'openai', 'gpt-5.4', 100, 50, 1),
                         (date_trunc('hour', now() - interval '20 days'), ?, ?, ?, 'openai', 'gpt-5.4', 9000, 4000, 1)
                """, workspace, codexRuntime, agentId, workspace, codexRuntime, agentId);

        MvcResult usageResult = performRaw(get("/api/dashboard/usage/by-agent?days=30&tz=UTC"), ownerToken, 200);
        assertThat(usageResult.getResponse().getHeader("X-Dashboard-History-Limit-Days")).isEqualTo("7");
        JsonNode usageRows = json.readTree(usageResult.getResponse().getContentAsByteArray());
        assertThat(usageRows).hasSize(1);
        assertThat(usageRows.requiredAt("/0/input_tokens").asLong()).isEqualTo(100L);

        MvcResult runtimeResult = performRaw(get("/api/dashboard/runtime/daily?days=30&tz=UTC"), ownerToken, 200);
        assertThat(runtimeResult.getResponse().getHeader("X-Dashboard-History-Limit-Days")).isEqualTo("7");
        JsonNode runtimeRows = json.readTree(runtimeResult.getResponse().getContentAsByteArray());
        assertThat(runtimeRows).hasSize(1);
        assertThat(runtimeRows.requiredAt("/0/total_seconds").asLong()).isEqualTo(30L);
    }
}
