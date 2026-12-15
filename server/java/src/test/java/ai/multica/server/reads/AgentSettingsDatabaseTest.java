package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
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
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS=", "FF_COMPOSIO_MCP_APPS=true",
        "MULTICA_DATA_KEY_KMS_KEY_ID="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class AgentSettingsDatabaseTest {
    private static final String ROOT = "/api/agents/";
    private static final String BUILDER = "/api/agent-builder/sessions";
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
        return code == 204 ? null : json.readTree(result.getContentAsByteArray());
    }

    private String mcp() {
        return "/api/workspaces/" + workspace + "/mcp-servers";
    }

    @Test
    void workspaceMcpLibraryRequiresAdminAndOnlyProjectsTheInventory() throws Exception {
        String body = """
                {"name":"  Example_1  ","config":{"url":"https://example.test","headers":{"Test":"fixture-only"}}}
                """;
        send(post(mcp()).content(body), human, 403);
        send(post(mcp()).content(body), machine(mine, member), 403);
        for (String invalid : List.of("{}", "not-json", "{\"name\":\"bad name\"}", "{\"name\":\"good\"}",
                "{\"name\":\"good\",\"config\":null}", "{\"name\":\"good\",\"config\":{}}",
                "{\"name\":\"good\",\"config\":\"fixture-only\"}")) {
            assertThat(send(post(mcp()).content(invalid), admin, 400).toString()).doesNotContain("fixture-only");
        }
        var server = send(post(mcp()).content(body), admin, 201);
        String path = mcp() + "/" + server.required("id").asText();
        assertThat(server.required("name").asText()).isEqualTo("Example_1");
        assertThat(server.required("transport").asText()).isEqualTo("http");
        assertThat(server.has("agent_count")).isFalse();
        assertThat(server.toString()).doesNotContain("config", "example.test", "fixture-only");
        send(post(mcp()).content(body), admin, 409);
        var catalog = send(get(mcp()), human, 200);
        assertThat(catalog.requiredAt("/0/agent_count").asInt()).isZero();
        assertThat(catalog.toString()).doesNotContain("config", "example.test", "fixture-only");
        var id = UUID.fromString(server.required("id").asText());
        jdbc.update("INSERT INTO agent_mcp_server(agent_id, server_id, enabled) VALUES (?, ?, false)", mine, id);
        var archived = agent(owner, "user", "private");
        jdbc.update("UPDATE agent SET archived_at=now() WHERE id = ?", archived);
        jdbc.update("INSERT INTO agent_mcp_server(agent_id, server_id) VALUES (?, ?)", archived, id);
        assertThat(send(get(mcp()), admin, 200).requiredAt("/0/agent_count").asInt()).isOne();
        var renamed = send(put(path).content("{\"name\":\"Renamed\"}"), admin, 200);
        assertThat(renamed.required("transport").asText()).isEqualTo("http");
        var changed = send(put(path).content("{\"config\":{\"command\":\"fixture-only\"}}"), admin, 200);
        assertThat(changed.required("name").asText()).isEqualTo("Renamed");
        assertThat(changed.required("transport").asText()).isEqualTo("stdio");
        assertThat(changed.toString()).doesNotContain("fixture-only");
        send(put(path).content("{\"config\":null}"), admin, 400);
        var bindings = send(get(ROOT + mine + "/mcp-servers"), human, 200);
        assertThat(bindings.requiredAt("/0/name").asText()).isEqualTo("Renamed");
        assertThat(bindings.requiredAt("/0/enabled").asBoolean()).isFalse();
        send(delete(path), human, 403);
        send(delete(path), admin, 204);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_mcp_server WHERE server_id=?", Integer.class, id)).isZero();
        send(delete(path), admin, 404);
        send(put(path).content(body), admin, 404);
    }

    private UUID destination() {
        return jdbc.queryForObject("""
                INSERT INTO agent_runtime(workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Target', 'local', 'claude', 'online', ?) RETURNING id
                """, UUID.class, workspace, member);
    }

    private JsonNode create() throws Exception {
        return send(post(BUILDER).content(json.writeValueAsString(Map.of("runtime_id", runtime, "model", " sample "))),
                human, 201);
    }

    @Test
    void builderSessionsUseHiddenCarriersAndIgnoreUntouchedChats() throws Exception {
        String start = json.writeValueAsString(Map.of("runtime_id", runtime));
        send(post(BUILDER).content(start), human, 403);
        jdbc.update("UPDATE agent_runtime SET shared_with=ARRAY[?] WHERE id=?", member, runtime);
        var created = create();
        UUID carrier = UUID.fromString(created.required("builder_agent_id").asText());
        UUID session = UUID.fromString(created.required("session_id").asText());
        assertThat(jdbc.queryForObject("""
                SELECT kind = 'system' AND system_key LIKE 'agent_builder:%' AND model='sample' AND owner_id=?
                       AND permission_mode='private' AND instructions LIKE '%<agent_draft>%'
                  FROM agent WHERE id=?
                """, Boolean.class, member, carrier)).isTrue();
        assertThat(send(get(ROOT), admin, 200).toString()).doesNotContain(carrier.toString());
        assertThat(send(get(BUILDER), human, 200).required("sessions").isEmpty()).isTrue();
        String path = BUILDER + "/" + session;
        send(put(path + "/draft").content("{\"draft\":{\"sample\":true}}"), admin, 403);
        send(put(path + "/draft").content("{\"draft\":{\"sample\":true}}"), human, 204);
        var draft = send(get(BUILDER + "/"), human, 200).requiredAt("/sessions/0");
        assertThat(draft.required("session_id").asText()).isEqualTo(session.toString());
        assertThat(draft.requiredAt("/draft/sample").asBoolean()).isTrue();
        assertThat(draft.required("last_message_at").asText()).isEmpty();
        assertThat(send(get(BUILDER), admin, 200).required("sessions").isEmpty()).isTrue();
        send(put(path + "/draft").content("{\"draft\":null}"), human, 204);
        assertThat(send(get(BUILDER), human, 200).requiredAt("/sessions/0/draft").isNull()).isTrue();
        String target = destination().toString();
        String switchTo = "{\"runtime_id\":\"" + target + "\"}";
        send(patch(path + "/runtime").content(switchTo), human, 200);
        assertThat(send(get(BUILDER), human, 200).requiredAt("/sessions/0/runtime_id").asText()).isEqualTo(target);
        assertThat(jdbc.queryForObject("SELECT runtime_id FROM chat_session WHERE id=?", UUID.class, session))
                .isEqualTo(runtime);
        assertThat(jdbc.queryForObject("SELECT model IS NULL FROM agent WHERE id=?", Boolean.class, carrier)).isTrue();
        jdbc.update("UPDATE agent_task_queue SET chat_session_id=? WHERE id=?", session, task(carrier, "queued"));
        send(patch(path + "/runtime").content(start), human, 409);
        jdbc.update("UPDATE agent_runtime SET status='offline' WHERE id=?", runtime);
        assertThat(send(patch(path + "/runtime").content(start), human, 409).required("error").asText()).contains("online");
        jdbc.update("UPDATE chat_session SET status='archived' WHERE id=?", session);
        send(put(path + "/draft").content("{\"draft\":{}}"), human, 400);
        assertThat(send(get(BUILDER), human, 200).required("sessions").isEmpty()).isTrue();
    }

    @Test
    void validatesDraftSizeUsingOriginalJsonBytesAndRechecksTheTaskRuntimeOwner() throws Exception {
        jdbc.update("UPDATE agent_runtime SET owner_id=? WHERE id=?", member, runtime);
        var created = create();
        String draft = BUILDER + "/" + created.required("session_id").asText() + "/draft";
        send(put(draft).content("{}"), human, 400);
        String spaces = " ".repeat(256 * 1024 - 2);
        send(put(draft).content("{\"draft\":{" + spaces + " }}"), human, 413);
        send(put(draft).content("{\"draft\":{" + spaces + "}}"), human, 204);
        send(put(draft).content("{\"draft\":\"" + "é".repeat(131072) + "\"}"), human, 413);
        var ordinary = jdbc.queryForObject("""
                INSERT INTO chat_session(workspace_id, agent_id, creator_id) VALUES (?, ?, ?) RETURNING id
                """, UUID.class, workspace, mine, member);
        send(put(BUILDER + "/" + ordinary + "/draft").content("{\"draft\":{}}"), human, 404);
        var task = machine(mine, member);
        send(get(BUILDER), task, 200);
        send(get(BUILDER), machine(mine, owner), 403);
        jdbc.update("UPDATE agent_runtime SET owner_id=? WHERE id=?", owner, runtime);
        send(get(BUILDER), task, 403);
        send(put(draft).content("{\"draft\":null}"), task, 403);
        jdbc.update("UPDATE member SET role='guest' WHERE workspace_id=? AND user_id=?", workspace, member);
        send(get(BUILDER), human, 403);
        send(get(mcp()), human, 403);
    }
}
