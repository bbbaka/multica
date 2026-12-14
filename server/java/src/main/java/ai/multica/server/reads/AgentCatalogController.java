package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.config.PublicFeatureFlags;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/agents")
@Conditional(AgentCatalogController.Unsealed.class)
class AgentCatalogController {
    static class Unsealed implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return context.getEnvironment().getProperty("MULTICA_DATA_KEY_KMS_KEY_ID", "").isBlank();
        }
    }

    private static final SqlcQueries AGENTS = SqlcQueries.load("agent.sql");
    private static final String ACTIVE = AGENTS.statement("ListAgents", "workspace");
    private static final String ALL = AGENTS.statement("ListAllAgents", "workspace");
    private static final String GET = AGENTS.statement("GetAgentInWorkspace", "agent", "workspace");
    private static final String SEEN = SqlcQueries.load("project_member.sql").statement("ListAgentIDsSeenByGuest");
    private final JdbcClient jdbc;
    private final WorkspaceAccess workspace;
    private final AgentCatalogAccess access;
    private final AgentCatalogProjection projection;
    private final Environment environment;

    AgentCatalogController(JdbcClient jdbc, WorkspaceAccess workspace, AgentCatalogAccess access,
                           AgentCatalogProjection projection, Environment environment) {
        this.jdbc = jdbc;
        this.workspace = workspace;
        this.access = access;
        this.projection = projection;
        this.environment = environment;
    }

    @TaskPermission
    @GetMapping({"", "/"})
    ResponseEntity<?> list(HttpServletRequest request) {
        String sql = "true".equals(request.getParameter("include_archived")) ? ALL : ACTIVE;
        return workspace.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "agent-catalog", "",
                ctx -> "guest".equals(ctx.role()) ? guests(ctx, sql) : read(ctx, request, sql, null));
    }

    @TaskPermission
    @GetMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> get(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, false, (ctx, agent) -> read(ctx, request, GET, agent.id()));
    }

    private ResponseEntity<?> guests(ReadContext ctx, String sql) {
        try {
            var seen = new HashSet<>(jdbc.sql(SEEN).param("workspace_id", ctx.workspaceId())
                    .param("user_id", ctx.userId()).query(UUID.class).list());
            if (seen.isEmpty()) {
                return ResponseEntity.ok(List.of());
            }
            return ResponseEntity.ok(jdbc.sql(sql.replace("SELECT *", "SELECT id, workspace_id, name, avatar_url, archived_at"))
                    .param("workspace", ctx.workspaceId()).query((rs, i) -> projection.guest(rs)).list().stream()
                    .filter(row -> seen.contains(UUID.fromString(row.path("id").asText()))).toList());
        } catch (DataAccessException e) {
            return error(500, "failed to list agents");
        }
    }

    private ResponseEntity<?> read(ReadContext ctx, HttpServletRequest request, String sql, UUID id) {
        String failure = "internal error";
        try {
            boolean always = Boolean.TRUE.equals(jdbc.sql("""
                    SELECT COALESCE(settings->'always_redact_env' = 'true'::jsonb, false) FROM workspace WHERE id = ?
                    """).param(ctx.workspaceId()).query(Boolean.class).single());
            boolean task = TaskActor.from(request) != null;
            var viewer = new AgentCatalogProjection.Viewer(task ? null : ctx.userId(),
                    AgentCatalogAccess.manager(ctx), task || always, PublicFeatureFlags.composioMcpApps(environment));
            failure = "failed to list agents";
            var agents = new LinkedHashMap<UUID, ObjectNode>();
            var query = jdbc.sql(AgentCatalogProjection.select(sql)).param("workspace", ctx.workspaceId());
            if (id != null) {
                query.param("agent", id);
            }
            query.query(rs -> {
                agents.put(rs.getObject("id", UUID.class), projection.project(rs, viewer));
            });
            if (id != null && agents.isEmpty()) {
                return error(404, "agent not found");
            }
            failure = "failed to load agent invocation targets";
            projection.targets(agents);
            if (!task && !viewer.manager()) {
                // Decide access from the same target list and owner as the response.
                agents.values().removeIf(agent -> !visible(agent, ctx.userId().toString()));
                if (id != null && agents.isEmpty()) {
                    return error(403, "you do not have access to this agent");
                }
            }
            failure = "failed to load agent runtime availability";
            projection.runtimes(ctx, agents);
            failure = "failed to load agent skills";
            projection.skills(ctx.workspaceId(), agents, id);
            return id == null ? ResponseEntity.ok(List.copyOf(agents.values())) : ResponseEntity.ok(agents.get(id));
        } catch (DataAccessException | IOException e) {
            return error(500, failure);
        }
    }

    private static boolean visible(ObjectNode agent, String user) {
        if (user.equals(agent.path("owner_id").asText()) || "workspace".equals(agent.path("visibility").asText())) {
            return true;
        }
        if ("public_to".equals(agent.path("permission_mode").asText())) {
            for (var target : agent.path("invocation_targets")) {
                if ("member".equals(target.path("target_type").asText()) && user.equals(target.path("target_id").asText())) {
                    return true;
                }
            }
        }
        return false;
    }
}
