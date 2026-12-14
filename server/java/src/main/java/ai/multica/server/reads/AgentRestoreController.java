package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.config.PublicFeatureFlags;
import ai.multica.server.reads.AgentCatalogProjection.Viewer;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Conditional(AgentCatalogController.Unsealed.class)
class AgentRestoreController {
    private static final SqlcQueries AGENTS = SqlcQueries.load("agent.sql");
    private static final String RESTORE = AGENTS.statement("RestoreAgent", "id")
            .replace("WHERE id = :id", """
                    WHERE id = :id AND workspace_id = :workspace AND kind = 'user'
                      AND archived_at IS NOT NULL AND (:manager OR owner_id = :owner)
                    """).replace("RETURNING *", "RETURNING id");
    private static final String GET = AgentCatalogProjection.select(AGENTS.statement("GetAgentInWorkspace", "id", "workspace"));
    private final AgentCatalogAccess access;
    private final AgentCatalogProjection projection;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ApplicationEventPublisher events;
    private final Environment environment;

    AgentRestoreController(AgentCatalogAccess access, AgentCatalogProjection projection, JdbcClient jdbc,
                           PlatformTransactionManager manager, ApplicationEventPublisher events, Environment environment) {
        this.access = access;
        this.projection = projection;
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        this.events = events;
        this.environment = environment;
    }

    private record Restored(ObjectNode item, ObjectNode broadcast) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/agents/{id}/restore")
    ResponseEntity<?> restore(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, true, (ctx, agent) -> {
            var task = TaskActor.from(request);
            Viewer viewer = viewer(ctx, task);
            Restored restored;
            try {
                restored = tx.execute(status -> {
                    if (jdbc.sql(RESTORE).param("id", agent.id()).param("workspace", ctx.workspaceId())
                            .param("manager", AgentCatalogAccess.manager(ctx)).param("owner", agent.owner())
                            .query(UUID.class).optional().isEmpty()) {
                        return null;
                    }
                    return jdbc.sql(GET).param("id", agent.id()).param("workspace", ctx.workspaceId())
                            .query((rs, i) -> new Restored(projection.project(rs, viewer),
                                    projection.project(rs, Viewer.broadcast()))).single();
                });
            } catch (DataAccessException | TransactionException e) {
                return error(500, "failed to restore agent");
            }
            if (restored == null) {
                return error(409, "agent is not archived");
            }
            try {
                // The restore response includes skills, but does not load invocation targets.
                projection.skills(ctx.workspaceId(), Map.of(agent.id(), restored.item()), agent.id());
                restored.broadcast().set("skills", restored.item().required("skills").deepCopy());
            } catch (DataAccessException e) {
                return error(500, "failed to load agent skills");
            }
            WorkspaceEvent.publish(events, new WorkspaceEvent("agent:restored", ctx.workspaceId(),
                    task == null ? "member" : "agent", task == null ? ctx.userId() : task.agentId(),
                    Map.of("agent", restored.broadcast()), null));
            return ResponseEntity.ok(restored.item());
        });
    }

    private Viewer viewer(ReadContext ctx, TaskActor task) {
        try {
            boolean always = jdbc.sql("""
                    SELECT COALESCE(settings->'always_redact_env' = 'true'::jsonb, false) FROM workspace WHERE id = ?
                    """).param(ctx.workspaceId()).query(Boolean.class).single();
            return new Viewer(task == null ? ctx.userId() : null, AgentCatalogAccess.manager(ctx),
                    task != null || always, PublicFeatureFlags.composioMcpApps(environment));
        } catch (DataAccessException | IOException e) {
            return Viewer.broadcast();
        }
    }
}
