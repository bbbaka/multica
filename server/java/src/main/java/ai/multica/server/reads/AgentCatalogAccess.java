package ai.multica.server.reads;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class AgentCatalogAccess {
    private final WorkspaceAccess access;
    private final JdbcClient jdbc;

    AgentCatalogAccess(WorkspaceAccess access, JdbcClient jdbc) {
        this.access = access;
        this.jdbc = jdbc;
    }

    record Agent(UUID id, UUID owner, UUID runtime) {}

    ResponseEntity<?> handle(HttpServletRequest request, String id, boolean manage,
                             BiFunction<ReadContext, Agent, ResponseEntity<?>> action) {
        UUID user = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, user, "agent-catalog-detail", id, ctx -> {
            UUID agentId = ReadContext.parseId(id);
            if (agentId == null) {
                return error(400, "invalid agent id");
            }
            Agent agent;
            try {
                agent = jdbc.sql("""
                        SELECT id, owner_id, runtime_id FROM agent WHERE id = ? AND workspace_id = ? AND kind = 'user'
                        """).params(agentId, ctx.workspaceId()).query((rs, i) -> new Agent(rs.getObject("id", UUID.class),
                                rs.getObject("owner_id", UUID.class), rs.getObject("runtime_id", UUID.class)))
                        .optional().orElse(null);
            } catch (DataAccessException e) {
                return error(404, "agent not found");
            }
            if (agent == null) {
                return error(404, "agent not found");
            }
            if (manage && !manager(ctx) && (agent.owner() == null ||
                    !agent.owner().equals(AgentStatsPrivacy.privateViewer(ctx, TaskActor.from(request))))) {
                return error(403, "only the agent owner can manage this agent");
            }
            return action.apply(ctx, agent);
        });
    }

    static boolean manager(ReadContext ctx) {
        return "owner".equals(ctx.role()) || "admin".equals(ctx.role());
    }

    static ResponseEntity<?> error(int status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }
}
