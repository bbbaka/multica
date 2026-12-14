package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.config.PublicFeatureFlags;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
class AgentConnectedApps {
    private static final String LIST = SqlcQueries.load("connected_apps.sql").statement("ListAgentApps", "agent")
            .replace("WHERE agent_id", "WHERE workspace_id = :workspace AND agent_id");
    private final AgentCatalogAccess access;
    private final WorkspaceAccess workspace;
    private final JdbcClient jdbc;
    private final boolean ready;

    AgentConnectedApps(AgentCatalogAccess access, WorkspaceAccess workspace, JdbcClient jdbc, Environment environment) {
        this.access = access;
        this.workspace = workspace;
        this.jdbc = jdbc;
        this.ready = configured(environment);
    }

    // Match the integration startup gates. Inventory reads use only the local assignments.
    static boolean configured(Environment env) {
        if (env.getProperty("COMPOSIO_API_KEY", "").isBlank()
                || (env.getProperty("COMPOSIO_STATE_SECRET", "").isBlank() && env.getProperty("JWT_SECRET", "").isBlank())) {
            return false;
        }
        try {
            return PublicFeatureFlags.composioMcpApps(env)
                    && List.of("COMPOSIO_CALLBACK_BASE_URL", "MULTICA_PUBLIC_URL", "MULTICA_APP_URL", "FRONTEND_ORIGIN")
                    .stream().anyMatch(name -> !env.getProperty(name, "").strip().replaceFirst("/+$", "").isEmpty());
        } catch (IOException e) {
            return false;
        }
    }

    private record App(UUID agentId, String toolkitSlug, String accountScope, String level) {}

    @TaskPermission
    @GetMapping("/api/agents/{id}/apps")
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        if (!ready) {
            return workspace.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "agent-catalog-detail", id,
                    ctx -> ResponseEntity.status(403).body(Map.of("code", "apps_not_configured",
                            "error", "connected apps are not configured")));
        }
        return access.handle(request, id, false, (ctx, agent) -> {
            try {
                var apps = jdbc.sql(LIST).param("agent", agent.id()).param("workspace", ctx.workspaceId())
                        .query((rs, i) -> new App(agent.id(), rs.getString("toolkit_slug"),
                                rs.getString("account_scope"), rs.getString("level"))).list();
                return ResponseEntity.ok(Map.of("apps", apps));
            } catch (DataAccessException e) {
                return error(500, "failed to list agent apps");
            }
        });
    }
}
