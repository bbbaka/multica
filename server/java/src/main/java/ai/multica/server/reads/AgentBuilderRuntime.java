package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.AgentBuilderSessions.Failure;
import ai.multica.server.reads.AgentBuilderSessions.Session;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class AgentBuilderRuntime {
    private static final SqlcQueries CHAT = AgentBuilderSessions.CHAT;
    private static final SqlcQueries AGENT = SqlcQueries.load("agent.sql");
    private static final SqlcQueries RUNTIME = SqlcQueries.load("runtime.sql");
    private static final String WORKSPACE = SqlcQueries.load("workspace.sql")
            .statement("LockWorkspaceForChatSessionCreate", "workspace");
    private static final String FIELDS = "SELECT id, owner_id, visibility, shared_with, status, runtime_mode";
    private static final String GET = RUNTIME.statement("GetAgentRuntimeForWorkspace", "id", "workspace")
            .replace("SELECT *", FIELDS);
    private static final String LOCK = RUNTIME.statement("LockAgentRuntimeForAccessChange", "id")
            .replace("SELECT *", FIELDS).replace("WHERE id = :id", "WHERE id = :id AND workspace_id = :workspace");
    private static final String CREATE = AGENT.statement("CreateAgentBuilder").replace("RETURNING *", "RETURNING id");
    private static final String SESSION = CHAT.statement("CreateChatSession", "workspace", "agent", "creator", "title", "intro")
            .replace("RETURNING *", "RETURNING id");
    private static final String EXPLICIT = CHAT.statement("MarkChatSessionExplicitlyCreated", "id")
            .replace("RETURNING *", "RETURNING id");
    private static final String LOCK_SESSION = CHAT.statement("LockChatSessionForRuntimeBind", "id")
            .replace("SELECT id FROM", "SELECT id, creator_id, agent_id, status FROM")
            .replace("WHERE id = :id", "WHERE id = :id AND workspace_id = :workspace");
    private static final String PENDING = CHAT.statement("GetPendingChatTask", "id");
    private static final String REBIND = AGENT.statement("RebindAgentBuilderRuntime")
            .replace("WHERE id = :id", "WHERE id = :id AND workspace_id = :workspace")
            .replace("RETURNING *", "RETURNING runtime_id");
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final String instructions;

    AgentBuilderRuntime(JdbcClient jdbc, PlatformTransactionManager manager) throws IOException {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        this.instructions = new ClassPathResource("builtin_agents/builder/INSTRUCTIONS.txt")
                .getContentAsString(StandardCharsets.UTF_8).stripTrailing();
    }

    private record Machine(UUID id, String mode, String status, UUID owner, String visibility, Set<UUID> shared) {
        boolean allows(UUID user) {
            return owner != null && (owner.equals(user) || "public".equals(visibility)
                    || "private".equals(visibility) && shared.contains(user));
        }
    }

    private Machine check(ReadContext ctx, TaskActor task, String raw, String verb, boolean lock) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) {
            throw new Failure(400, "invalid runtime_id");
        }
        Machine runtime;
        try {
            runtime = jdbc.sql(lock ? LOCK : GET).param("id", id).param("workspace", ctx.workspaceId())
                    .query((rs, row) -> new Machine(id, rs.getString("runtime_mode"), rs.getString("status"),
                            rs.getObject("owner_id", UUID.class), rs.getString("visibility"), shared(rs.getArray("shared_with"))))
                    .single();
        } catch (DataAccessException e) {
            throw new Failure(400, "invalid runtime_id");
        }
        // Verified builder tasks already share an originator, agent owner and runtime owner.
        // A distinct accountable person must also be allowed to use the destination.
        if (!runtime.allows(ctx.userId()) || task != null && task.accountableId() != null && !runtime.allows(task.accountableId())) {
            throw new Failure(403, "this runtime is private; ask its owner to grant you access");
        }
        if (!"online".equals(runtime.status())) {
            throw new Failure(409, "runtime must be online to " + verb + " an agent builder session");
        }
        return runtime;
    }

    private static Set<UUID> shared(java.sql.Array array) throws SQLException {
        if (array == null) {
            return Set.of();
        }
        try {
            return new HashSet<>(Arrays.asList((UUID[]) array.getArray()));
        } finally {
            array.free();
        }
    }

    private Machine lock(ReadContext ctx, TaskActor task, String raw, String verb) {
        // Take the workspace key-share lock first. The runtime lock permits a concurrent
        // enqueue holding the session to take its required runtime key-share lock.
        try {
            if (jdbc.sql(WORKSPACE).param("workspace", ctx.workspaceId()).query(UUID.class).optional().isEmpty()) {
                throw new Failure(404, "workspace not found");
            }
        } catch (DataAccessException e) {
            throw new Failure(500, "failed to lock workspace");
        }
        return check(ctx, task, raw, verb, true);
    }

    ResponseEntity<?> create(ReadContext ctx, TaskActor task, String raw, String model) {
        check(ctx, task, raw, "start", false);
        try {
            return tx.execute(status -> {
                var runtime = lock(ctx, task, raw, "start");
                UUID flow = UUID.randomUUID();
                UUID agent;
                try {
                    agent = jdbc.sql(CREATE).param("workspace_id", ctx.workspaceId())
                            .param("name", ".multica-agent-builder-" + flow).param("runtime_mode", runtime.mode())
                            .param("runtime_id", runtime.id()).param("owner_id", ctx.userId()).param("instructions", instructions)
                            .param("model", model.isEmpty() ? null : model).param("system_key", "agent_builder:" + flow)
                            .query(UUID.class).single();
                } catch (DataAccessException e) {
                    throw new Failure(500, "failed to prepare agent builder");
                }
                UUID session;
                try {
                    session = jdbc.sql(SESSION).param("workspace", ctx.workspaceId()).param("creator", ctx.userId())
                            .param("agent", agent).param("title", "Create an agent").param("intro", false)
                            .param("project_id", null).param("id", IssueAttributeEffects.newId()).query(UUID.class).single();
                } catch (DataAccessException e) {
                    throw new Failure(500, "failed to create agent builder session");
                }
                try {
                    jdbc.sql(EXPLICIT).param("id", session).query(UUID.class).single();
                } catch (DataAccessException e) {
                    throw new Failure(500, "failed to mark agent builder session explicit");
                }
                return ResponseEntity.status(201).body(Map.of("session_id", session, "builder_agent_id", agent, "runtime_id", raw));
            });
        } catch (CannotCreateTransactionException e) {
            return error(500, "failed to start agent builder session");
        } catch (TransactionException e) {
            return error(500, "failed to commit agent builder session");
        }
    }

    ResponseEntity<?> change(ReadContext ctx, TaskActor task, Session session, String raw) {
        check(ctx, task, raw, "switch", false);
        try {
            return tx.execute(status -> {
                var runtime = lock(ctx, task, raw, "switch");
                try {
                    var current = jdbc.sql(LOCK_SESSION).param("id", session.id()).param("workspace", ctx.workspaceId())
                            .query((rs, i) -> new Session(session.id(), rs.getObject("creator_id", UUID.class),
                                    rs.getObject("agent_id", UUID.class), rs.getString("status")))
                            .optional().orElseThrow(() -> new Failure(404, "chat session not found"));
                    current.verify(ctx, true);
                    if (!session.agent().equals(current.agent())) {
                        throw new Failure(404, "agent builder session not found");
                    }
                } catch (DataAccessException e) {
                    throw new Failure(500, "failed to lock chat session");
                }
                try {
                    if (jdbc.sql(PENDING).param("id", session.id()).query((rs, i) -> rs.getObject("id", UUID.class))
                            .optional().isPresent()) {
                        throw new Failure(409, "stop the current reply before switching runtime");
                    }
                } catch (DataAccessException e) {
                    throw new Failure(500, "failed to check pending builder task");
                }
                // Leave the chat resume pointer untouched. The next reply uses the carrier's new runtime.
                UUID id = jdbc.sql(REBIND).param("id", session.agent()).param("workspace", ctx.workspaceId())
                        .param("runtime_id", runtime.id()).param("runtime_mode", runtime.mode()).param("model", null)
                        .query(UUID.class).optional().orElseThrow(() -> new Failure(404, "agent builder session not found"));
                return ResponseEntity.ok(Map.of("runtime_id", id));
            });
        } catch (DataAccessException | CannotCreateTransactionException e) {
            return error(500, "failed to switch agent builder runtime");
        } catch (TransactionException e) {
            return error(500, "failed to commit agent builder runtime switch");
        }
    }
}
