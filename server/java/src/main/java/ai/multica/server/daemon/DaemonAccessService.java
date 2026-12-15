package ai.multica.server.daemon;

import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.DaemonModels.RuntimeRow;
import ai.multica.server.plugins.ProblemResponses;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.TaskRecord;
import jakarta.servlet.http.HttpServletRequest;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/**
 * Authorization and access-control gates for {@code /api/daemon/*} (all three credential branches:
 * {@code mdt_}, {@code mul_}, and {@code jwt}) and {@code /api/runtimes/*}.
 */
@Service
public class DaemonAccessService {
    private static final SqlcQueries RUNTIME_SQL = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");

    private static final String GET_RUNTIME = RUNTIME_SQL.statement("GetAgentRuntime", "id");
    private static final String GET_RUNTIME_FOR_WS =
            RUNTIME_SQL.statement("GetAgentRuntimeForWorkspace", "id", "workspace_id");
    private static final String GET_AGENT_TASK = AGENT_SQL.statement("GetAgentTask", "id");

    private final JdbcClient jdbc;
    private final Environment env;

    public DaemonAccessService(JdbcClient jdbc, Environment env) {
        this.jdbc = jdbc;
        this.env = env;
    }

    public record DaemonPrincipal(
            String authPath,
            UUID daemonWorkspaceId,
            String daemonId,
            UUID daemonOwnerId,
            String daemonTokenHash,
            UUID userId,
            UUID patBoundWorkspaceId,
            String clientVersion,
            String clientCapabilities) {

        public boolean isDaemonToken() {
            return "daemon_token".equals(authPath) || daemonWorkspaceId != null;
        }

        public boolean isQoderManaged() {
            return daemonId != null && daemonId.startsWith("qoder-managed-");
        }

        public boolean hasCapability(String cap) {
            if (clientCapabilities == null || clientCapabilities.isBlank() || cap == null) {
                return false;
            }
            for (String token : clientCapabilities.split(",")) {
                if (cap.equalsIgnoreCase(token.strip())) {
                    return true;
                }
            }
            return false;
        }

        public static DaemonPrincipal fromRequest(HttpServletRequest request) {
            String authPath = (String) request.getAttribute(Authentication.DAEMON_AUTH_PATH);
            UUID daemonWsId = (UUID) request.getAttribute(Authentication.DAEMON_WORKSPACE_ID);
            String daemonId = (String) request.getAttribute(Authentication.DAEMON_ID);
            UUID daemonOwnerId = (UUID) request.getAttribute(Authentication.DAEMON_OWNER_ID);
            String tokenHash = (String) request.getAttribute(Authentication.DAEMON_TOKEN_HASH);
            UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
            UUID patWsId = (UUID) request.getAttribute(Authentication.WORKSPACE);
            String clientVersion = Objects.toString(request.getHeader("X-Client-Version"), "");
            String clientCaps = Objects.toString(request.getHeader("X-Client-Capabilities"), "");
            return new DaemonPrincipal(
                    authPath == null ? "" : authPath,
                    daemonWsId,
                    daemonId,
                    daemonOwnerId,
                    tokenHash,
                    userId,
                    patWsId,
                    clientVersion,
                    clientCaps);
        }
    }

    public record AuthorizedTask(TaskRecord task, UUID workspaceId, RuntimeRow runtime) {}

    public static UUID parseUuidOrBadRequest(String raw, String fieldName) {
        UUID parsed = ReadContext.parseId(raw == null ? null : raw.strip());
        if (parsed == null) {
            throw new DaemonApiException(400, "invalid " + fieldName);
        }
        return parsed;
    }

    public void requireDaemonWorkspaceAccess(DaemonPrincipal principal, UUID workspaceId) {
        if (workspaceId == null) {
            throw new DaemonApiException(400, "workspace_id is required");
        }
        if (principal.isDaemonToken()) {
            if (!workspaceId.equals(principal.daemonWorkspaceId())) {
                throw new DaemonApiException(404, "not found");
            }
            if (principal.isQoderManaged()) {
                boolean allowed;
                try {
                    allowed = qoderCredentialAllowed(workspaceId, principal.daemonId(), principal.daemonTokenHash());
                } catch (DataAccessException e) {
                    throw new DaemonApiException(503, "failed to verify runtime credential");
                }
                if (!allowed) {
                    throw new DaemonApiException(403, "runtime access revoked");
                }
            }
            return;
        }
        if (principal.patBoundWorkspaceId() != null && !workspaceId.equals(principal.patBoundWorkspaceId())) {
            throw new DaemonApiException(403, "token is bound to a different workspace");
        }
        if (principal.userId() == null) {
            throw new DaemonApiException(401, "unauthorized");
        }
        String role = lookupMemberRole(workspaceId, principal.userId());
        if (role == null) {
            throw new DaemonApiException(404, "not found");
        }
        if ("guest".equals(role)) {
            throw new DaemonApiException(403, "insufficient permissions");
        }
    }

    public boolean verifyDaemonWorkspaceAccess(DaemonPrincipal principal, UUID workspaceId) {
        if (workspaceId == null) {
            return false;
        }
        if (principal.isDaemonToken()) {
            if (!workspaceId.equals(principal.daemonWorkspaceId())) {
                return false;
            }
            if (principal.isQoderManaged()) {
                try {
                    return qoderCredentialAllowed(workspaceId, principal.daemonId(), principal.daemonTokenHash());
                } catch (DataAccessException e) {
                    return false;
                }
            }
            return true;
        }
        if (principal.patBoundWorkspaceId() != null && !workspaceId.equals(principal.patBoundWorkspaceId())) {
            return false;
        }
        if (principal.userId() == null) {
            return false;
        }
        try {
            String role = lookupMemberRole(workspaceId, principal.userId());
            return role != null && !"guest".equals(role);
        } catch (DaemonApiException e) {
            return false;
        }
    }

    /**
     * MUL-8154 lateral-movement fence: verifies that the authenticating daemon principal owns or
     * matches the target runtime's binding.
     */
    public boolean daemonRuntimeBindingAllowed(
            DaemonPrincipal principal, String runtimeDaemonId, UUID runtimeOwnerId) {
        if (principal.isDaemonToken()) {
            if (runtimeDaemonId == null
                    || runtimeDaemonId.isEmpty()
                    || !runtimeDaemonId.equals(principal.daemonId())) {
                return false;
            }
            if (principal.isQoderManaged()) {
                return true;
            }
            return principal.daemonOwnerId() != null && principal.daemonOwnerId().equals(runtimeOwnerId);
        }
        return principal.userId() != null && principal.userId().equals(runtimeOwnerId);
    }

    public boolean verifyDaemonRuntimeAuthorized(
            DaemonPrincipal principal, UUID workspaceId, String runtimeDaemonId, UUID runtimeOwnerId) {
        return verifyDaemonWorkspaceAccess(principal, workspaceId)
                && daemonRuntimeBindingAllowed(principal, runtimeDaemonId, runtimeOwnerId);
    }

    public void requireDaemonRuntimeAuthorized(
            DaemonPrincipal principal, UUID workspaceId, String runtimeDaemonId, UUID runtimeOwnerId) {
        requireDaemonWorkspaceAccess(principal, workspaceId);
        if (!daemonRuntimeBindingAllowed(principal, runtimeDaemonId, runtimeOwnerId)) {
            throw new DaemonApiException(404, "runtime not found");
        }
    }

    public RuntimeRow requireDaemonRuntimeAccess(DaemonPrincipal principal, String rawRuntimeId) {
        UUID runtimeId = parseUuidOrBadRequest(rawRuntimeId, "runtime_id");
        RuntimeRow rt;
        try {
            rt = jdbc.sql(GET_RUNTIME)
                    .param("id", runtimeId)
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .optional()
                    .orElse(null);
        } catch (EmptyResultDataAccessException e) {
            rt = null;
        } catch (DataAccessException e) {
            throw new DaemonApiException(500, "failed to load runtime");
        }
        if (rt == null) {
            throw new DaemonApiException(404, "runtime not found");
        }
        requireDaemonRuntimeAuthorized(principal, rt.workspaceId(), rt.daemonId(), rt.ownerId());
        return rt;
    }

    public AuthorizedTask requireDaemonTaskAccess(DaemonPrincipal principal, String rawTaskId) {
        UUID taskId = parseUuidOrBadRequest(rawTaskId, "task_id");
        TaskRecord task;
        try {
            task = jdbc.sql(GET_AGENT_TASK)
                    .param("id", taskId)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            throw new DaemonApiException(500, "failed to load task");
        }
        if (task == null) {
            throw new DaemonApiException(404, "task not found");
        }
        UUID workspaceId = resolveTaskWorkspaceChecked(task);
        if (workspaceId == null) {
            throw new DaemonApiException(404, "task not found");
        }
        requireDaemonWorkspaceAccess(principal, workspaceId);
        if (task.runtimeId() == null) {
            throw new DaemonApiException(404, "task not found");
        }
        RuntimeRow rt;
        try {
            rt = jdbc.sql(GET_RUNTIME)
                    .param("id", task.runtimeId())
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            throw new DaemonApiException(500, "failed to load task");
        }
        if (rt == null
                || !workspaceId.equals(rt.workspaceId())
                || !daemonRuntimeBindingAllowed(principal, rt.daemonId(), rt.ownerId())) {
            throw new DaemonApiException(404, "task not found");
        }
        return new AuthorizedTask(task, workspaceId, rt);
    }

    public UUID resolveTaskWorkspaceChecked(TaskRecord task) {
        try {
            if (task.issueId() != null) {
                return jdbc.sql("SELECT workspace_id FROM issue WHERE id = :id")
                        .param("id", task.issueId())
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
            }
            if (task.chatSessionId() != null) {
                return jdbc.sql("SELECT workspace_id FROM chat_session WHERE id = :id")
                        .param("id", task.chatSessionId())
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
            }
            if (task.autopilotRunId() != null) {
                return jdbc.sql("""
                        SELECT a.workspace_id
                        FROM autopilot_run r
                        JOIN autopilot a ON a.id = r.autopilot_id
                        WHERE r.id = :id
                        """)
                        .param("id", task.autopilotRunId())
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
            }
            if (task.docId() != null) {
                // Doc tasks retain workspace scope in their stamped context after deletion.
                return jdbc.sql("""
                        SELECT COALESCE(d.workspace_id::text,
                            CASE WHEN t.context->>'type'='doc_comment' THEN t.context->>'workspace_id' END)
                        FROM agent_task_queue t LEFT JOIN doc d ON d.id=t.doc_id
                        WHERE t.id=:id
                        """)
                        .param("id", task.id()).query(String.class).optional().map(ReadContext::parseId).orElse(null);
            }
            return jdbc.sql("SELECT workspace_id FROM agent WHERE id = :id")
                    .param("id", task.agentId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            throw new DaemonApiException(500, "failed to load task");
        }
    }

    public Set<UUID> daemonHiddenProjects(DaemonPrincipal principal, UUID workspaceId) {
        UUID principalUser = principal.userId() != null ? principal.userId() : principal.daemonOwnerId();
        if (principalUser == null) {
            // Qoder-managed credentials without a single user owner cannot read private projects.
            List<UUID> priv = jdbc.sql("SELECT id FROM project WHERE workspace_id = :ws AND visibility = 'private'")
                    .param("ws", workspaceId)
                    .query(UUID.class)
                    .list();
            return new HashSet<>(priv);
        }
        List<UUID> hidden = jdbc.sql("""
                SELECT p.id FROM project p
                WHERE p.workspace_id = :ws
                  AND p.visibility = 'private'
                  AND NOT EXISTS (
                      SELECT 1 FROM project_member pm WHERE pm.project_id = p.id AND pm.user_id = :uid
                  )
                """)
                .param("ws", workspaceId)
                .param("uid", principalUser)
                .query(UUID.class)
                .list();
        return new HashSet<>(hidden);
    }

    // =========================================================================
    // Runtime User-Facing Access Helpers (/api/runtimes/*)
    // =========================================================================

    public static boolean isHumanActor(HttpServletRequest request) {
        return TaskActor.from(request) == null && request.getAttribute(Authentication.MCP_AUTH) == null;
    }

    public static void requireHumanActor(HttpServletRequest request) {
        if (!isHumanActor(request)) {
            throw new DaemonApiException(403, "this endpoint is restricted to human users");
        }
    }

    public static void requireWorkspaceAdmin(ReadContext ctx) {
        if (!"owner".equals(ctx.role()) && !"admin".equals(ctx.role())) {
            throw new DaemonApiException(403, "insufficient permissions");
        }
    }

    public static boolean runtimeAllowsUser(RuntimeRow rt, UUID userId) {
        if (rt == null || userId == null) {
            return false;
        }
        if (userId.equals(rt.ownerId())) {
            return true;
        }
        if ("public".equals(rt.visibility())) {
            return true;
        }
        return "private".equals(rt.visibility()) && rt.sharedWith().contains(userId);
    }

    public RuntimeRow loadRuntimeInWorkspace(UUID workspaceId, String rawRuntimeId) {
        UUID runtimeId = parseUuidOrBadRequest(rawRuntimeId, "runtime_id");
        RuntimeRow rt = jdbc.sql(GET_RUNTIME_FOR_WS)
                .param("id", runtimeId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                .optional()
                .orElse(null);
        if (rt == null) {
            throw new DaemonApiException(404, "runtime not found");
        }
        return rt;
    }

    public RuntimeRow requireRuntimeReadAccess(ReadContext ctx, String rawRuntimeId) {
        RuntimeRow rt = loadRuntimeInWorkspace(ctx.workspaceId(), rawRuntimeId);
        if (!runtimeAllowsUser(rt, ctx.userId())) {
            throw new DaemonApiException(403, "this runtime is private to its owner");
        }
        return rt;
    }

    public static boolean canEditRuntime(HttpServletRequest request, ReadContext ctx, RuntimeRow rt) {
        if (!isHumanActor(request)) {
            return false;
        }
        return "owner".equals(ctx.role())
                || "admin".equals(ctx.role())
                || (ctx.userId() != null && ctx.userId().equals(rt.ownerId()));
    }

    public static boolean canSetRuntimeVisibility(HttpServletRequest request, ReadContext ctx, RuntimeRow rt) {
        return isHumanActor(request) && ctx.userId() != null && ctx.userId().equals(rt.ownerId());
    }

    public boolean isQoderManagedRuntime(RuntimeRow rt) {
        if (rt == null || !"qoder_cloud".equals(rt.provider())) {
            return false;
        }
        Boolean exists = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM cloud_agent_connection
                    WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                )
                """)
                .param("ws", rt.workspaceId())
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(exists);
    }

    public void refuseIfQoderManaged(RuntimeRow rt, String message) {
        if (isQoderManagedRuntime(rt)) {
            throw new DaemonApiException(409, message, "runtime_managed_by_connection");
        }
    }

    public boolean isPluginsV1Enabled() {
        return ProblemResponses.pluginsV1Enabled(env);
    }

    public void requirePluginsV1() {
        if (!isPluginsV1Enabled()) {
            throw new DaemonApiException(403, "Plugin management is not enabled", "plugin_api_disabled");
        }
    }

    private String lookupMemberRole(UUID workspaceId, UUID userId) {
        try {
            return jdbc.sql("""
                    SELECT role FROM member
                    WHERE workspace_id = :ws AND user_id = :uid
                      AND role IN ('owner', 'admin', 'member', 'guest')
                    """)
                    .param("ws", workspaceId)
                    .param("uid", userId)
                    .query(String.class)
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            throw new DaemonApiException(500, "failed to verify workspace membership");
        }
    }

    private boolean qoderCredentialAllowed(UUID workspaceId, String daemonId, String tokenHash) {
        if (tokenHash == null || tokenHash.isEmpty()) {
            return false;
        }
        Boolean allowed = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM cloud_agent_connection c
                    JOIN daemon_token d ON d.id = c.token_id
                    JOIN member m ON m.workspace_id = c.workspace_id AND m.user_id = c.owner_id
                    WHERE c.provider = 'qoder_cloud'
                      AND c.workspace_id = :ws
                      AND c.enabled = true
                      AND d.daemon_id = :daemon_id
                      AND d.token_hash = :token_hash
                      AND d.expires_at > now()
                      AND m.role IN ('owner', 'admin')
                )
                """)
                .param("ws", workspaceId)
                .param("daemon_id", daemonId)
                .param("token_hash", tokenHash)
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(allowed);
    }
}
