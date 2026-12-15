package ai.multica.server.agents;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.config.PublicFeatureFlags;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.reads.AgentCatalogProjection;
import ai.multica.server.reads.AgentCatalogProjection.Viewer;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

/**
 * Shared persistence, row-locking (MUL-9501), secret sealing, permission checks,
 * and projection helpers for {@code ai.multica.server.agents}.
 */
@Service
class AgentMutationSupport {
    private static final Logger LOG = LoggerFactory.getLogger(AgentMutationSupport.class);

    private static final SqlcQueries AGENTS = SqlcQueries.load("agent.sql");
    private static final SqlcQueries TARGETS = SqlcQueries.load("agent_invocation_target.sql");
    private static final SqlcQueries APPS = SqlcQueries.load("connected_apps.sql");
    private static final SqlcQueries WORKSPACES = SqlcQueries.load("workspace.sql");

    static final String LOCK_WORKSPACE_KEY_SHARE =
            WORKSPACES.statement("LockWorkspaceForChatSessionCreate", "workspace_id");
    private static final String PROJECT_AGENT =
            AgentCatalogProjection.select(AGENTS.statement("GetAgentInWorkspace", "id", "workspace_id"));
    private static final String REFRESH_STATUS =
            AGENTS.statement("RefreshAgentStatusFromTasks", "agent_id").replace("RETURNING a.*", "RETURNING a.id");
    private static final String LIST_TARGETS =
            TARGETS.statement("ListAgentInvocationTargets", "agent_id");
    private static final String DELETE_TARGETS =
            TARGETS.statement("DeleteAgentInvocationTargets", "agent_id");
    private static final String CREATE_TARGET =
            TARGETS.statement("CreateAgentInvocationTarget", "agent_id", "target_type", "target_id");
    private static final String LIST_AGENT_APPS =
            APPS.statement("ListAgentApps", "agent_id");
    private static final String UPSERT_AGENT_APP =
            APPS.statement("UpsertAgentApp", "workspace_id", "agent_id", "toolkit_slug",
                    "account_scope", "level", "created_by").replace("RETURNING *", "RETURNING agent_id");
    private static final String DELETE_AGENT_APPS_EXCEPT =
            APPS.statement("DeleteAgentAppsExcept", "agent_id");

    private static final String SELECT_STORED_AGENT = """
            SELECT id, workspace_id, runtime_id, name, description, instructions, system_key, avatar_url,
                   runtime_mode, runtime_config, composio_toolkit_allowlist, visibility, permission_mode,
                   status, max_concurrent_tasks, model, thinking_level, service_tier,
                   tool_details_visibility, owner_id, archived_at,
                   custom_env, custom_env_sealed, custom_args, custom_args_sealed, mcp_config, mcp_config_sealed
            FROM agent
            WHERE id = :id AND workspace_id = :workspace_id AND kind = 'user'
            """;

    private static final String SELECT_RUNTIME = """
            SELECT id, workspace_id, owner_id, runtime_mode, provider, status, visibility, shared_with
            FROM agent_runtime
            WHERE id = :id AND workspace_id = :workspace_id
            """;

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final AgentSecretCodec secrets;
    private final AgentCatalogProjection projection;
    private final ApplicationEventPublisher events;
    private final Environment environment;

    AgentMutationSupport(
            JdbcClient jdbc,
            ObjectMapper json,
            AgentSecretCodec secrets,
            AgentCatalogProjection projection,
            ApplicationEventPublisher events,
            Environment environment) {
        this.jdbc = jdbc;
        this.json = json;
        this.secrets = secrets;
        this.projection = projection;
        this.events = events;
        this.environment = environment;
    }

    record RuntimeRow(
            UUID id,
            UUID workspaceId,
            UUID ownerId,
            String runtimeMode,
            String provider,
            String status,
            String visibility,
            Set<UUID> sharedWith) {}

    record StoredAgent(
            UUID id,
            UUID workspaceId,
            UUID runtimeId,
            String name,
            String description,
            String instructions,
            String systemKey,
            String avatarUrl,
            String runtimeMode,
            String runtimeConfig,
            List<String> composioToolkitAllowlist,
            String visibility,
            String permissionMode,
            String status,
            int maxConcurrentTasks,
            String model,
            String thinkingLevel,
            String serviceTier,
            String toolDetailsVisibility,
            UUID ownerId,
            Timestamp archivedAt,
            String customEnv,
            byte[] customEnvSealed,
            String customArgs,
            byte[] customArgsSealed,
            String mcpConfig,
            byte[] mcpConfigSealed) {}

    record ProjectedPair(ObjectNode response, ObjectNode broadcast) {}

    record ExistingAppRow(String toolkitSlug, String accountScope, String level) {}

    static ResponseEntity<Map<String, Object>> error(int status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }

    static boolean isManager(ReadContext ctx) {
        return "owner".equals(ctx.role()) || "admin".equals(ctx.role());
    }

    static UUID representedUser(ReadContext ctx, TaskActor actor) {
        if (actor == null) {
            return ctx.userId();
        }
        UUID owner = actor.userId();
        return owner != null
                        && owner.equals(actor.originatorId())
                        && (actor.agentOwnerId() == null || owner.equals(actor.agentOwnerId()))
                ? owner
                : null;
    }

    static boolean requestRepresentsUser(ReadContext ctx, TaskActor actor, UUID targetUserId) {
        if (targetUserId == null) {
            return false;
        }
        return targetUserId.equals(representedUser(ctx, actor));
    }

    static boolean canManageAgent(ReadContext ctx, TaskActor actor, UUID agentOwnerId) {
        return isManager(ctx) || requestRepresentsUser(ctx, actor, agentOwnerId);
    }

    boolean composioMcpAppsEnabled() {
        try {
            return PublicFeatureFlags.composioMcpApps(environment);
        } catch (IOException e) {
            return false;
        }
    }

    boolean lockWorkspaceForShare(UUID workspaceId) {
        return jdbc.sql(LOCK_WORKSPACE_KEY_SHARE)
                .param("workspace_id", workspaceId)
                .query(UUID.class)
                .optional()
                .isPresent();
    }

    StoredAgent loadAgent(UUID workspaceId, UUID agentId) {
        return jdbc.sql(SELECT_STORED_AGENT)
                .param("id", agentId)
                .param("workspace_id", workspaceId)
                .query(AgentMutationSupport::mapStoredAgent)
                .optional()
                .orElse(null);
    }

    StoredAgent loadAgentForUpdate(UUID workspaceId, UUID agentId) {
        return jdbc.sql(SELECT_STORED_AGENT + " FOR UPDATE")
                .param("id", agentId)
                .param("workspace_id", workspaceId)
                .query(AgentMutationSupport::mapStoredAgent)
                .optional()
                .orElse(null);
    }

    RuntimeRow loadRuntime(UUID workspaceId, UUID runtimeId) {
        return jdbc.sql(SELECT_RUNTIME)
                .param("id", runtimeId)
                .param("workspace_id", workspaceId)
                .query(AgentMutationSupport::mapRuntime)
                .optional()
                .orElse(null);
    }

    RuntimeRow lockRuntimeForAccessChange(UUID workspaceId, UUID runtimeId) {
        return jdbc.sql(SELECT_RUNTIME + " FOR NO KEY UPDATE")
                .param("id", runtimeId)
                .param("workspace_id", workspaceId)
                .query(AgentMutationSupport::mapRuntime)
                .optional()
                .orElse(null);
    }

    static boolean canUseRuntimeForAgent(RuntimeRow runtime, ReadContext ctx, TaskActor actor) {
        if (!runtimeAllowsUser(runtime, ctx.userId())) {
            return false;
        }
        if (actor != null) {
            for (UUID principal : actor.people()) {
                if (!runtimeAllowsUser(runtime, principal)) {
                    return false;
                }
            }
        }
        return true;
    }

    static boolean runtimeAllowsUser(RuntimeRow runtime, UUID userId) {
        if (runtime == null || userId == null) {
            return false;
        }
        if (userId.equals(runtime.ownerId())) {
            return true;
        }
        if ("public".equals(runtime.visibility())) {
            return true;
        }
        return runtime.ownerId() != null
                && "private".equals(runtime.visibility())
                && runtime.sharedWith().contains(userId);
    }

    Map<String, String> readCustomEnv(StoredAgent agent) {
        String raw = secrets.readString(
                AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                agent.workspaceId(),
                agent.customEnv(),
                agent.customEnvSealed());
        Map<String, String> out = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) {
            return out;
        }
        try {
            JsonNode node = json.readTree(raw);
            if (node != null && node.isObject()) {
                var fields = node.fields();
                while (fields.hasNext()) {
                    var entry = fields.next();
                    out.put(entry.getKey(), entry.getValue().isNull() ? "" : entry.getValue().asText(""));
                }
            }
        } catch (JsonProcessingException e) {
            LOG.warn("failed to unmarshal agent custom_env agent_id={}", agent.id());
        }
        return out;
    }

    List<String> readCustomArgs(StoredAgent agent) {
        String raw = secrets.readString(
                AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS,
                agent.workspaceId(),
                agent.customArgs(),
                agent.customArgsSealed());
        List<String> out = new ArrayList<>();
        if (raw == null || raw.isBlank()) {
            return out;
        }
        try {
            JsonNode node = json.readTree(raw);
            if (node != null && node.isArray()) {
                for (JsonNode item : node) {
                    out.add(item.isTextual() ? item.textValue() : "");
                }
            }
        } catch (JsonProcessingException e) {
            LOG.warn("failed to unmarshal agent custom_args agent_id={}", agent.id());
        }
        return out;
    }

    String readMcpConfig(StoredAgent agent) {
        return secrets.readString(
                AgentSecretCodec.FIELD_AGENT_MCP_CONFIG,
                agent.workspaceId(),
                agent.mcpConfig(),
                agent.mcpConfigSealed());
    }

    AgentSecretCodec.Columns sealCustomEnv(UUID workspaceId, String plaintextJson) {
        return secrets.writeString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, workspaceId, plaintextJson, "{}");
    }

    AgentSecretCodec.Columns sealCustomArgs(UUID workspaceId, String plaintextJson) {
        return secrets.writeString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS, workspaceId, plaintextJson, "[]");
    }

    AgentSecretCodec.Columns sealMcpConfig(UUID workspaceId, String plaintextJson) {
        return secrets.writeString(AgentSecretCodec.FIELD_AGENT_MCP_CONFIG, workspaceId, plaintextJson, null);
    }

    int countAgentSkills(UUID agentId) {
        Integer count = jdbc.sql("SELECT count(*)::int FROM agent_skill WHERE agent_id = :agent_id")
                .param("agent_id", agentId)
                .query(Integer.class)
                .single();
        return count == null ? 0 : count;
    }

    List<AgentValidation.TargetSpec> listInvocationTargets(UUID agentId) {
        return jdbc.sql(LIST_TARGETS)
                .param("agent_id", agentId)
                .query((rs, i) -> new AgentValidation.TargetSpec(
                        rs.getString("target_type"),
                        rs.getObject("target_id", UUID.class)))
                .list();
    }

    void replaceInvocationTargets(UUID agentId, UUID createdBy, List<AgentValidation.TargetSpec> targets) {
        jdbc.sql(DELETE_TARGETS).param("agent_id", agentId).update();
        if (targets == null) {
            return;
        }
        for (AgentValidation.TargetSpec target : targets) {
            jdbc.sql(CREATE_TARGET)
                    .param("agent_id", agentId)
                    .param("target_type", target.targetType())
                    .param("target_id", target.targetId(), Types.OTHER)
                    .param("created_by", createdBy, Types.OTHER)
                    .update();
        }
    }

    List<ExistingAppRow> listAgentApps(UUID agentId) {
        return jdbc.sql(LIST_AGENT_APPS)
                .param("agent_id", agentId)
                .query((rs, i) -> new ExistingAppRow(
                        rs.getString("toolkit_slug"),
                        rs.getString("account_scope"),
                        rs.getString("level")))
                .list();
    }

    void syncAgentAppsFromAllowlist(UUID workspaceId, UUID agentId, UUID createdBy, List<String> slugs) {
        List<String> normalized = slugs == null ? List.of() : slugs;
        Set<String> existing = new HashSet<>();
        for (ExistingAppRow row : listAgentApps(agentId)) {
            existing.add(row.toolkitSlug());
        }
        for (String slug : normalized) {
            if (!existing.contains(slug)) {
                jdbc.sql(UPSERT_AGENT_APP)
                        .param("workspace_id", workspaceId)
                        .param("agent_id", agentId)
                        .param("toolkit_slug", slug)
                        .param("account_scope", "personal")
                        .param("level", "write")
                        .param("created_by", createdBy, Types.OTHER)
                        .query(UUID.class)
                        .single();
            }
        }
        jdbc.sql(DELETE_AGENT_APPS_EXCEPT)
                .param("agent_id", agentId)
                .param("keep", new SqlArrayValue("text", normalized.toArray()))
                .update();
    }

    void reconcileStatusIfRuntimeOnline(UUID agentId, String runtimeStatus) {
        if ("online".equals(runtimeStatus)) {
            jdbc.sql(REFRESH_STATUS).param("agent_id", agentId).query(UUID.class).optional();
        }
    }

    ProjectedPair projectAgent(
            ReadContext ctx,
            TaskActor actor,
            UUID agentId,
            boolean includeTargets,
            boolean includeSkills) {
        Viewer viewer = projection.viewer(ctx, actor, composioMcpAppsEnabled());
        ProjectedPair pair = jdbc.sql(PROJECT_AGENT)
                .param("id", agentId)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> new ProjectedPair(
                        projection.project(rs, viewer),
                        projection.project(rs, Viewer.broadcast())))
                .single();
        if (includeTargets) {
            projection.targets(Map.of(agentId, pair.response()));
            pair.broadcast().set("invocation_targets", pair.response().required("invocation_targets").deepCopy());
            pair.broadcast().put("visibility", pair.response().path("visibility").asText("private"));
        }
        if (includeSkills) {
            projection.skills(ctx.workspaceId(), Map.of(agentId, pair.response()), agentId);
            pair.broadcast().set("skills", pair.response().required("skills").deepCopy());
        }
        return pair;
    }

    void publishAgentEvent(String eventType, ReadContext ctx, TaskActor actor, ObjectNode broadcast) {
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        eventType,
                        ctx.workspaceId(),
                        actor == null ? "member" : "agent",
                        actor == null ? ctx.userId() : actor.agentId(),
                        Map.of("agent", broadcast),
                        null));
    }

    private static StoredAgent mapStoredAgent(ResultSet rs, int row) throws SQLException {
        List<String> allowlist = null;
        Array arr = rs.getArray("composio_toolkit_allowlist");
        if (arr != null) {
            try {
                String[] raw = (String[]) arr.getArray();
                allowlist = raw == null ? List.of() : Arrays.asList(raw);
            } finally {
                arr.free();
            }
        }
        return new StoredAgent(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("runtime_id", UUID.class),
                rs.getString("name"),
                rs.getString("description"),
                rs.getString("instructions"),
                rs.getString("system_key"),
                rs.getString("avatar_url"),
                rs.getString("runtime_mode"),
                rs.getString("runtime_config"),
                allowlist,
                rs.getString("visibility"),
                rs.getString("permission_mode"),
                rs.getString("status"),
                rs.getInt("max_concurrent_tasks"),
                rs.getString("model"),
                rs.getString("thinking_level"),
                rs.getString("service_tier"),
                rs.getString("tool_details_visibility"),
                rs.getObject("owner_id", UUID.class),
                rs.getTimestamp("archived_at"),
                rs.getString("custom_env"),
                rs.getBytes("custom_env_sealed"),
                rs.getString("custom_args"),
                rs.getBytes("custom_args_sealed"),
                rs.getString("mcp_config"),
                rs.getBytes("mcp_config_sealed"));
    }

    private static RuntimeRow mapRuntime(ResultSet rs, int row) throws SQLException {
        Set<UUID> shared = new HashSet<>();
        Array arr = rs.getArray("shared_with");
        if (arr != null) {
            try {
                UUID[] ids = (UUID[]) arr.getArray();
                if (ids != null) {
                    shared.addAll(Arrays.asList(ids));
                }
            } finally {
                arr.free();
            }
        }
        return new RuntimeRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("owner_id", UUID.class),
                rs.getString("runtime_mode"),
                rs.getString("provider"),
                rs.getString("status"),
                rs.getString("visibility"),
                Set.copyOf(shared));
    }
}
