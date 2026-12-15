package ai.multica.server.reads;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.crypto.AgentSecretCodec;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

@Service
public class AgentCatalogProjection {
    private static final String TARGETS = SqlcQueries.load("agent_invocation_target.sql")
            .statement("ListAgentInvocationTargetsByAgentIDs");
    private static final String RUNTIMES = SqlcQueries.load("runtime.sql").statement("GetAgentRuntimes")
            .replace("SELECT *", "SELECT id, workspace_id, owner_id, visibility, shared_with, status, last_seen_at");
    private static final SqlcQueries SKILLS = SqlcQueries.load("skill.sql");
    private static final String ALL_SKILLS = SKILLS.statement("ListAgentSkillsByWorkspace", "workspace");
    private static final String SKILL = SKILLS.statement("ListAgentSkillSummaries", "agent")
            .replace("WHERE ask.agent_id", "WHERE s.workspace_id = :workspace AND ask.agent_id");
    private static final List<String> STRINGS = List.of("runtime_id", "description", "instructions", "runtime_mode",
            "permission_mode", "status", "model", "thinking_level", "service_tier", "tool_details_visibility");
    private static final List<String> STARTER_FIELDS = List.of("label", "prompt");
    private static final List<String> RUNTIME_FIELDS = List.of("runtime_id", "provider", "root", "key", "name", "plugin");
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final AvatarUrls avatars;
    private final AgentSecretCodec secrets;
    private final String mika;

    @Autowired
    public AgentCatalogProjection(JdbcClient jdbc, ObjectMapper json, AvatarUrls avatars, AgentSecretCodec secrets)
            throws IOException {
        this.jdbc = jdbc;
        this.json = json;
        this.avatars = avatars;
        this.secrets = secrets == null ? AgentSecretCodec.unconfigured() : secrets;
        this.mika = new ClassPathResource("builtin_agents/mika/INSTRUCTIONS.md")
                .getContentAsString(StandardCharsets.UTF_8).replaceFirst("\n+$", "");
    }

    AgentCatalogProjection(JdbcClient jdbc, ObjectMapper json, AvatarUrls avatars) throws IOException {
        this(jdbc, json, avatars, AgentSecretCodec.unconfigured());
    }

    public static String select(String sql) {
        return sql.replace("SELECT * FROM agent", """
                SELECT id, workspace_id, runtime_id, name, description, instructions, conversation_starters,
                       system_key, avatar_url, runtime_mode, runtime_config, composio_toolkit_allowlist,
                       visibility, permission_mode, status, max_concurrent_tasks, model, thinking_level,
                       service_tier, tool_details_visibility, owner_id, disabled_runtime_skills,
                       created_at, updated_at, archived_at, archived_by,
                       custom_env, custom_env_sealed, custom_args, custom_args_sealed, mcp_config, mcp_config_sealed
                FROM agent""");
    }

    public record Viewer(UUID member, boolean manager, boolean alwaysRedact, boolean apps) {
        public static Viewer broadcast() {
            return new Viewer(null, false, true, true);
        }
    }

    public String mikaInstructions(String name) {
        String trimmed = name == null ? "" : name.strip();
        return mika.replace("{{AGENT_NAME}}", trimmed.isEmpty() ? "Mika" : trimmed);
    }

    public Viewer viewer(ReadContext ctx, TaskActor task, boolean apps) {
        try {
            boolean always = Boolean.TRUE.equals(jdbc.sql("""
                    SELECT COALESCE(settings->'always_redact_env' = 'true'::jsonb, false) FROM workspace WHERE id = ?
                    """).param(ctx.workspaceId()).query(Boolean.class).single());
            return new Viewer(task == null ? ctx.userId() : null, AgentCatalogAccess.manager(ctx),
                    task != null || always, apps);
        } catch (DataAccessException e) {
            return Viewer.broadcast();
        }
    }

    private ObjectNode identity(ResultSet rs) throws SQLException {
        return json.createObjectNode().put("id", rs.getString("id"))
                .put("workspace_id", rs.getString("workspace_id")).put("name", rs.getString("name"))
                .put("avatar_url", avatars.resolve(rs.getString("avatar_url")))
                .put("archived_at", ReadContext.timestamp(rs.getTimestamp("archived_at")));
    }

    ObjectNode guest(ResultSet rs) throws SQLException {
        var item = identity(rs);
        for (String key : STRINGS) {
            item.put(key, "");
        }
        item.put("runtime_bound", false).put("visibility", "").put("max_concurrent_tasks", 0)
                .putNull("owner_id").putNull("archived_by").put("created_at", "").put("updated_at", "")
                .putNull("mcp_config").put("mcp_config_redacted", false)
                .put("has_custom_env", false).put("custom_env_key_count", 0);
        item.putObject("runtime_config");
        for (String key : List.of("conversation_starters", "custom_args", "invocation_targets",
                "skills", "disabled_runtime_skills")) {
            item.putArray(key);
        }
        return item;
    }

    public ObjectNode project(ResultSet rs, Viewer viewer) throws SQLException {
        var item = identity(rs);
        for (String key : STRINGS) {
            String value = rs.getString(key);
            item.put(key, value == null ? "" : value);
        }
        item.put("runtime_bound", rs.getString("runtime_id") != null)
                .put("visibility", rs.getString("visibility")).put("max_concurrent_tasks", rs.getInt("max_concurrent_tasks"))
                .put("owner_id", rs.getString("owner_id")).put("archived_by", rs.getString("archived_by"))
                .put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")))
                .put("updated_at", ReadContext.timestamp(rs.getTimestamp("updated_at")));
        String system = rs.getString("system_key");
        if (system != null && !system.isEmpty()) {
            item.put("system_key", system);
            if ("mika".equals(system)) {
                item.put("system_instructions", mikaInstructions(rs.getString("name")));
            }
        }
        item.putArray("invocation_targets");
        item.putArray("skills");
        item.set("conversation_starters", typedArray(rs.getString("conversation_starters"), STARTER_FIELDS));
        item.set("disabled_runtime_skills", typedArray(rs.getString("disabled_runtime_skills"), RUNTIME_FIELDS));
        boolean owner = viewer.member() != null && viewer.member().equals(rs.getObject("owner_id", UUID.class));
        boolean redact = viewer.alwaysRedact() || (!owner && !viewer.manager());
        AgentCatalogSecrets.populate(json, secrets, rs, item, redact, viewer.apps(), owner);
        return item;
    }

    private ArrayNode typedArray(String raw, List<String> fields) {
        ArrayNode result = json.createArrayNode();
        if (raw == null) {
            return result;
        }
        try {
            var values = json.readTree(raw);
            if (!values.isArray()) {
                return result;
            }
            for (var value : values) {
                if (!value.isObject() && !value.isNull()) {
                    return result.removeAll();
                }
                var next = result.addObject();
                for (String key : fields) {
                    var field = value.path(key);
                    if (!field.isTextual() && !field.isNull() && !field.isMissingNode()) {
                        return result.removeAll();
                    }
                    String text = field.asText("");
                    if (!text.isEmpty() || (!"name".equals(key) && !"plugin".equals(key))) {
                        next.put(key, text);
                    }
                }
            }
        } catch (JsonProcessingException ignored) {
            result.removeAll();
        }
        return result;
    }

    public void targets(Map<UUID, ObjectNode> agents) {
        if (agents.isEmpty()) {
            return;
        }
        jdbc.sql(TARGETS).param("agent_ids", new SqlArrayValue("uuid", agents.keySet().toArray()))
                .query(rs -> {
                    var agent = agents.get(rs.getObject("agent_id", UUID.class));
                    String type = rs.getString("target_type");
                    agent.withArray("invocation_targets").addObject().put("target_type", type)
                            .put("target_id", rs.getString("target_id"));
                });
        for (var agent : agents.values()) {
            boolean shared = false;
            if ("public_to".equals(agent.path("permission_mode").asText())) {
                for (var target : agent.path("invocation_targets")) {
                    if ("workspace".equals(target.path("target_type").asText())) {
                        shared = true;
                        break;
                    }
                }
            }
            agent.put("visibility", shared ? "workspace" : "private");
        }
    }

    public void skills(UUID workspace, Map<UUID, ObjectNode> agents, UUID agentId) {
        if (agents.isEmpty()) {
            return;
        }
        var query = agentId == null ? jdbc.sql(ALL_SKILLS) : jdbc.sql(SKILL).param("agent", agentId);
        query.param("workspace", workspace).query(rs -> {
            var agent = agents.get(agentId == null ? rs.getObject("agent_id", UUID.class) : agentId);
            if (agent != null) {
                agent.withArray("skills").addObject().put("id", rs.getString("id")).put("name", rs.getString("name"))
                        .put("description", rs.getString("description")).put("enabled", rs.getBoolean("enabled"));
            }
        });
    }

    public void runtimes(ReadContext ctx, Map<UUID, ObjectNode> agents) {
        if (AgentCatalogAccess.manager(ctx)) {
            return;
        }
        var ids = new HashSet<UUID>();
        for (var agent : agents.values()) {
            if (agent.path("archived_at").isNull() && agent.path("runtime_bound").booleanValue()) {
                ids.add(UUID.fromString(agent.path("runtime_id").asText()));
            }
        }
        if (ids.isEmpty()) {
            return;
        }
        var availability = new HashMap<String, String>();
        var cutoff = Instant.now().minusSeconds(300);
        jdbc.sql(RUNTIMES).param("ids", new SqlArrayValue("uuid", ids.toArray())).query(rs -> {
            if (ctx.workspaceId().equals(rs.getObject("workspace_id", UUID.class)) && !canInspect(ctx.userId(), rs)) {
                String status = rs.getString("status");
                var last = rs.getTimestamp("last_seen_at");
                boolean recent = status != null && !status.isEmpty() && last != null && last.toInstant().isAfter(cutoff);
                availability.put(rs.getString("id"), "online".equals(status) ? "online" : recent ? "unstable" : "offline");
            }
        });
        for (var agent : agents.values()) {
            var value = availability.get(agent.path("runtime_id").asText());
            if (value != null && agent.path("archived_at").isNull()) {
                agent.put("runtime_availability", value);
            }
        }
    }

    private static boolean canInspect(UUID userId, ResultSet rs) throws SQLException {
        var owner = rs.getObject("owner_id", UUID.class);
        String visibility = rs.getString("visibility");
        if ("public".equals(visibility) || userId.equals(owner)) {
            return true;
        }
        if (owner == null || !"private".equals(visibility)) {
            return false;
        }
        var shared = rs.getArray("shared_with");
        if (shared == null) {
            return false;
        }
        try {
            return Arrays.asList((UUID[]) shared.getArray()).contains(userId);
        } finally {
            shared.free();
        }
    }
}
