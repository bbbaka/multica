package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationUtils;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS=", "FF_COMPOSIO_MCP_APPS=true",
        "MULTICA_DATA_KEY_KMS_KEY_ID=", "MULTICA_DINGTALK_SECRET_KEY_PREVIOUS=",
        "MULTICA_DINGTALK_SECRET_KEY=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "COMPOSIO_API_KEY=fixture", "COMPOSIO_CALLBACK_BASE_URL=https://example.test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Transactional
class AgentConfigurationDatabaseTest {
    private static final String ROOT = "/api/agents/";
    private static final String BATCH = ROOT + "env/batch";
    @Autowired ApplicationEvents events;
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;
    @Autowired ObjectMapper json;
    private final UUID workspace = UUID.randomUUID();
    private final UUID member = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private UUID runtime;
    private UUID mine;
    private String human;
    private String admin;

    @BeforeEach
    void setup() {
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Agents', ?, 'ACT')",
                workspace, "agents-" + workspace);
        for (UUID id : List.of(member, owner)) {
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Viewer', ?)", id, id + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)",
                    workspace, id, id.equals(owner) ? "owner" : "member");
        }
        human = sessions.issue(member, member + "@example.test", "Viewer");
        admin = sessions.issue(owner, owner + "@example.test", "Viewer");
        runtime = jdbc.queryForObject("""
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Runtime', 'local', 'codex', 'online', ?) RETURNING id
                """, UUID.class, workspace, owner);
        mine = agent(member, "user", "private");
    }

    private UUID agent(UUID user, String kind, String mode) {
        return jdbc.queryForObject("""
                INSERT INTO agent (workspace_id, name, kind, runtime_mode, owner_id, permission_mode)
                VALUES (?, ?, ?, 'local', ?, ?) RETURNING id
                """, UUID.class, workspace, "Agent-" + UUID.randomUUID(), kind, user, mode);
    }

    private UUID task(UUID agent, String status) {
        return jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, status) VALUES (?, ?, ?) RETURNING id
                """, UUID.class, agent, runtime, status);
    }

    private String machine(UUID caller, UUID originator) {
        String token = "mat_" + UUID.randomUUID();
        UUID source = task(caller, "running");
        jdbc.update("UPDATE agent_task_queue SET originator_user_id = ?, accountable_user_id = ? WHERE id = ?",
                originator, originator, source);
        jdbc.update("""
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (encode(sha256(?::bytea), 'hex'), ?, ?, ?, ?, now() + interval '1 day')
                """, token, source, caller, workspace, member);
        return token;
    }

    private JsonNode send(MockHttpServletRequestBuilder request, String token, int code) throws Exception {
        var result = mvc.perform(request.header("X-Workspace-ID", workspace).header("Authorization", "Bearer " + token))
                .andExpect(status().is(code)).andReturn().getResponse();
        return json.readTree(result.getContentAsByteArray());
    }

    private UUID server(String config) {
        return jdbc.queryForObject("""
                INSERT INTO workspace_mcp_server(workspace_id, name, config)
                VALUES (?, ?, ?::jsonb) RETURNING id
                """, UUID.class, workspace, "server-" + UUID.randomUUID(), config);
    }

    @Test
    void mcpInventoryHidesConfigurationAndRetainsDisabledAssignments() throws Exception {
        String path = ROOT + mine + "/mcp-servers";
        UUID server = server("{\"type\":\"WebSocket\",\"url\":\"example\",\"headers\":{\"token\":\"private\"}}");
        String body = json.writeValueAsString(Map.of("server_id", " " + server + " "));
        String enabled = path + "/" + server + "/enabled";
        send(post(path).content("{}"), human, 400);
        send(post(path).content("not-json"), human, 400);
        send(post(path).content(json.writeValueAsString(Map.of("server_id", UUID.randomUUID()))), human, 404);
        send(put(enabled).content("{}"), human, 400);
        send(put(enabled).content("{\"enabled\":true}"), human, 404);
        var attached = send(post(path).content(body), human, 200);
        assertThat(attached.requiredAt("/0/transport").asText()).isEqualTo("websocket");
        assertThat(attached.requiredAt("/0/enabled").asBoolean()).isTrue();
        assertThat(attached.toString()).doesNotContain("example", "private", "config", "agent_count");
        var disabled = send(put(enabled).content("{\"enabled\":false}"), admin, 200);
        assertThat(disabled.requiredAt("/0/enabled").asBoolean()).isFalse();
        assertThat(send(post(path).content(body), human, 200)).isEqualTo(disabled);
        var task = machine(mine, member);
        assertThat(send(get(path), task, 200)).isEqualTo(disabled);
        for (var request : List.of(delete(path + "/" + server), post(path).content(body), put(enabled).content("{}"))) {
            assertThat(send(request, task, 403).required("error").asText())
                    .isEqualTo("agents cannot modify MCP server assignments");
        }
        jdbc.update("UPDATE workspace_mcp_server SET config_sealed = 'fixture' WHERE id = ?", server);
        assertThat(send(get(path), human, 200).requiredAt("/0/transport").asText()).isEqualTo("unknown");
        assertThat(send(delete(path + "/" + server), admin, 200).isEmpty()).isTrue();
        send(delete(path + "/" + server), human, 404);
        var other = ROOT + agent(owner, "user", "private") + "/mcp-servers";
        send(get(other), human, 200);
        send(post(other).content(body), human, 403);
        assertThat(AgentMcpAssignments.transport("{\"command\":\"example\"}")).isEqualTo("stdio");
        assertThat(AgentMcpAssignments.transport("{\"url\":\"example\"}")).isEqualTo("http");
        assertThat(AgentMcpAssignments.transport("{\"type\":\"sse\",\"url\":\"example\"}")).isEqualTo("sse");
        assertThat(AgentMcpAssignments.transport("{\"type\":\"streamable-http\"}")).isEqualTo("http");
        assertThat(AgentMcpAssignments.transport("{}")).isEqualTo("unknown");
    }

    private List<JsonNode> audits() {
        return jdbc.query("""
                SELECT details FROM activity_log WHERE workspace_id = ? AND details->>'agent_id' = ?
                AND action IN ('agent_env_revealed', 'agent_env_updated')
                ORDER BY action
                """, (rs, i) -> {
            try {
                return json.readTree(rs.getString("details"));
            } catch (java.io.IOException e) {
                throw new java.sql.SQLException(e);
            }
        }, workspace, mine.toString());
    }

    @Test
    void onlyAuthorizedHumansCanRevealOrReplaceAndAuditsNeverIncludeValues() throws Exception {
        String path = ROOT + mine + "/env";
        jdbc.update("""
                UPDATE agent SET custom_env = '{"KEEP":"old-value","DROP":"removed-value","CHANGE":"prior-value"}'
                WHERE id = ?
                """, mine);
        String body = """
                {"custom_env":{"NEW":"added-value","KEEP":"****","ABSENT":"****","CHANGE":"changed-value"}}
                """;
        var task = machine(mine, member);
        send(get(path), task, 403);
        send(put(path).content(body), task, 403);
        var other = ROOT + agent(owner, "user", "private") + "/env";
        send(get(other), human, 403);
        send(put(other).content(body), human, 403);
        send(put(path).content("{\"custom_env\":{\"A\":true}}"), human, 400);
        assertThat(audits()).isEmpty();
        var result = send(put(path).content(body), human, 200);
        assertThat(result.required("custom_env")).isEqualTo(json.readTree("""
                {"KEEP":"old-value","CHANGE":"changed-value","NEW":"added-value"}
                """));
        assertThat(send(get(path), admin, 200)).isEqualTo(result);
        var log = audits();
        assertThat(log).hasSize(2);
        assertThat(log.toString()).doesNotContain("-value", "****");
        assertThat(log.getFirst().required("revealed_keys")).isEqualTo(json.readTree("[\"CHANGE\",\"KEEP\",\"NEW\"]"));
        var change = log.getLast();
        assertThat(change.requiredAt("/preserved_keys/0").asText()).isEqualTo("KEEP");
        assertThat(change.requiredAt("/changed_keys/0").asText()).isEqualTo("CHANGE");
        assertThat(change.requiredAt("/added_keys/0").asText()).isEqualTo("NEW");
        assertThat(change.requiredAt("/removed_keys/0").asText()).isEqualTo("DROP");
        jdbc.update("UPDATE agent SET custom_env_sealed = 'fixture' WHERE id = ?", mine);
        send(get(path), human, 500);
        send(put(path).content("{}"), human, 500);
        assertThat(audits()).hasSize(2);
        TransactionSynchronizationUtils.triggerAfterCommit();
        var event = events.stream(WorkspaceEvent.class).findFirst().orElseThrow();
        assertThat(event.type()).isEqualTo("agent:status");
        assertThat(json.valueToTree(event.payload()).toString()).doesNotContain("-value");
    }

    @Test
    void auditFailureRollsBackTheChangeAndDeniesTheRead() throws Exception {
        // Scope fault injection to this agent and let the test transaction remove the function and trigger.
        String name = "reject_env_" + mine.toString().replace("-", "");
        jdbc.execute("""
                CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'fixture audit failure'; END $$
                """.formatted(name));
        jdbc.execute("""
                CREATE TRIGGER %s BEFORE INSERT ON activity_log FOR EACH ROW
                WHEN (NEW.details->>'agent_id' = '%s') EXECUTE FUNCTION %s()
                """.formatted(name, mine, name));
        String path = ROOT + mine + "/env";
        var reveal = send(get(path), human, 500);
        assertThat(reveal.required("error").asText()).contains("audit log write failed");
        assertThat(reveal.has("custom_env")).isFalse();
        var update = send(put(path).content("{\"custom_env\":{\"K\":\"fixture-value\"}}"), human, 500);
        assertThat(update.required("error").asText()).contains("env update rolled back");
        assertThat(jdbc.queryForObject("SELECT custom_env::text FROM agent WHERE id = ?", String.class, mine)).isEqualTo("{}");
        assertThat(audits()).isEmpty();
        TransactionSynchronizationUtils.triggerAfterCommit();
        assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
    }

    @Test
    void previewDeduplicatesAndBatchCommitsEachAgentIndependently() throws Exception {
        UUID third = agent(member, "user", "private");
        UUID other = agent(owner, "user", "private");
        UUID unsupported = agent(member, "user", "private");
        UUID sealed = agent(member, "user", "private");
        jdbc.update("UPDATE agent SET custom_env = '{\"ONE\":\"old-value\",\"DROP\":\"old-value\"}' WHERE id = ?", mine);
        jdbc.update("UPDATE agent SET runtime_id = ? WHERE id = ?", runtime, unsupported);
        jdbc.update("UPDATE agent SET custom_env_sealed = 'fixture' WHERE id = ?", sealed);
        jdbc.update("UPDATE agent_runtime SET provider = 'qoder_cloud' WHERE id = ?", runtime);
        var ids = List.of(mine, mine, other, UUID.randomUUID(), unsupported, sealed, third);
        String body = json.writeValueAsString(Map.of("agent_ids", ids, "set", Map.of("ONE", "old-value", "TWO", "new-value"),
                "unset", List.of("DROP", "DROP"), "dry_run", true));
        send(post(BATCH).content(body), machine(mine, member), 403);
        var preview = send(post(BATCH).content(body), human, 200);
        assertThat(preview.toString()).doesNotContain("-value");
        var rows = preview.required("results");
        assertThat(rows.size()).isEqualTo(6);
        assertThat(rows.requiredAt("/0/added/0").asText()).isEqualTo("TWO");
        assertThat(rows.requiredAt("/0/overwritten/0").asText()).isEqualTo("ONE");
        assertThat(rows.requiredAt("/0/removed/0").asText()).isEqualTo("DROP");
        assertThat(rows.requiredAt("/1/reason").asText()).isEqualTo("forbidden");
        assertThat(rows.requiredAt("/2/reason").asText()).isEqualTo("not_found");
        assertThat(rows.requiredAt("/3/reason").asText()).isEqualTo("unsupported_runtime");
        assertThat(rows.requiredAt("/4/status").asText()).isEqualTo("failed");
        assertThat(rows.requiredAt("/5/status").asText()).isEqualTo("updated");
        assertThat(audits()).isEmpty();
        assertThat(send(post(BATCH).content(body.replace("true", "false")), human, 200).required("results"))
                .isEqualTo(rows);
        assertThat(audits()).hasSize(1);
        assertThat(audits().getFirst().required("batch").asBoolean()).isTrue();
        assertThat(audits().toString()).doesNotContain("-value");
        var unchanged = send(post(BATCH).content(json.writeValueAsString(
                Map.of("agent_ids", List.of(mine), "unset", List.of("DROP")))), human, 200);
        assertThat(unchanged.requiredAt("/results/0/status").asText()).isEqualTo("unchanged");
        for (String invalid : List.of("{}", "{\"agent_ids\":[\"bad\"],\"set\":{\"K\":\"A\"}}",
                body.replace("TWO", "BAD-KEY"), body.replace("TWO", "DROP"), body.replace("old-value", "****"))) {
            send(post(BATCH).content(invalid), human, 400);
        }
        assertThat(audits()).hasSize(1);
    }

    @Test
    void restoreRequiresArchivedAgentAndSeparatesResponseFromBroadcast() throws Exception {
        var path = ROOT + mine + "/restore";
        send(post(path), human, 409);
        send(post(ROOT + agent(owner, "user", "private") + "/restore"), human, 403);
        jdbc.update("""
                UPDATE agent SET archived_at = now(), archived_by = ?, custom_args = '["--secret=fixture-value"]',
                     mcp_config = '{"example":"private-value"}', permission_mode = 'public_to' WHERE id = ?
                """, member, mine);
        jdbc.update("INSERT INTO agent_invocation_target(agent_id,target_type,target_id) VALUES (?,'workspace',?)",
                mine, workspace);
        var restored = send(post(path), human, 200);
        assertThat(restored.required("archived_at").isNull()).isTrue();
        assertThat(restored.required("archived_by").isNull()).isTrue();
        assertThat(restored.required("invocation_targets").isEmpty()).isTrue();
        assertThat(restored.requiredAt("/mcp_config/example").asText()).isEqualTo("private-value");
        send(post(path), admin, 409);
        TransactionSynchronizationUtils.triggerAfterCommit();
        var event = events.stream(WorkspaceEvent.class).findFirst().orElseThrow();
        assertThat(event.type()).isEqualTo("agent:restored");
        assertThat(event.payload().toString()).doesNotContain("fixture-value", "private-value");
    }

    @Test
    void filtersDingTalkGroupsByAgentAndPagesInactiveGroupsAfterCheckingVisibility() throws Exception {
        var installation = jdbc.queryForObject("""
                INSERT INTO channel_installation(workspace_id, agent_id, channel_type, installer_user_id)
                VALUES (?, ?, 'dingtalk', ?) RETURNING id
                """, UUID.class, workspace, mine, member);
        jdbc.update("""
                INSERT INTO dingtalk_bot_identity(workspace_id, installation_id, bot_name)
                VALUES (?, ?, 'Example bot')
                """, workspace, installation);
        for (String title : List.of("Active", "Earlier", "Old")) {
            jdbc.update("""
                    INSERT INTO dingtalk_group_presence(workspace_id,installation_id,conversation_id,conversation_title,
                        last_active_at, mention_count)
                    VALUES (?, ?, ?, ?, CASE WHEN ? = 'Active' THEN now() ELSE now() - interval '120 days' END, 3)
                    """, workspace, installation, title, title, title);
        }
        String path = ROOT + mine + "/dingtalk/groups";
        String other = ROOT + agent(owner, "user", "private") + "/dingtalk/groups";
        send(get(other), human, 403);
        send(get(path).param("activity", "unknown"), human, 400);
        send(get(path).param("activity", "inactive"), human, 400);
        var active = send(get(path), human, 200);
        assertThat(active.required("groups").size()).isOne();
        assertThat(active.requiredAt("/groups/0/conversation_title").asText()).isEqualTo("Active");
        assertThat(active.requiredAt("/groups/0/bots/0/bot_name").asText()).isEqualTo("Example bot");
        assertThat(active.requiredAt("/groups/0/bots/0/mention_count").asInt()).isEqualTo(3);
        assertThat(active.required("inactive_group_counts").required(installation.toString()).asInt()).isEqualTo(2);
        assertThat(active.has("next_offset")).isFalse();
        var page = send(get(path).param("activity", "inactive").param("installation_id", installation.toString())
                .param("limit", "1"), human, 200);
        assertThat(page.requiredAt("/groups/0/conversation_title").asText()).isEqualTo("Earlier");
        assertThat(page.required("next_offset").asInt()).isOne();
        assertThat(send(get(other).param("activity", "inactive").param("installation_id", installation.toString()),
                admin, 200).required("groups").isEmpty()).isTrue();
        jdbc.update("UPDATE channel_installation SET status = 'revoked' WHERE id = ?", installation);
        assertThat(send(get(path), human, 200).required("groups").isEmpty()).isTrue();
    }

    @Test
    void appInventoryReturnsOnlyAssignmentsAndGuestCannotReadAnyConfiguration() throws Exception {
        jdbc.update("""
                INSERT INTO agent_app(workspace_id, agent_id, toolkit_slug, account_scope, level)
                VALUES (?, ?, 'example', 'personal', 'read')
                """, workspace, mine);
        var apps = send(get(ROOT + mine + "/apps"), human, 200);
        assertThat(apps.requiredAt("/apps/0/toolkit_slug").asText()).isEqualTo("example");
        assertThat(apps.requiredAt("/apps/0").size()).isEqualTo(4);
        jdbc.update("UPDATE member SET role = 'guest' WHERE workspace_id = ? AND user_id = ?", workspace, member);
        for (String suffix : List.of("/mcp-servers", "/apps", "/dingtalk/groups", "/env")) {
            send(get(ROOT + mine + suffix), human, 403);
        }
        send(post(BATCH), human, 403);
    }
}
