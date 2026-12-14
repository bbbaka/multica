package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/agent-builder/sessions")
class AgentBuilderSessions {
    static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final String LIST = CHAT.statement("ListAgentBuilderSessionsByCreator", "workspace", "creator")
            .replace("JOIN agent a ON a.id = cs.agent_id", "JOIN agent a ON a.id = cs.agent_id AND a.workspace_id = cs.workspace_id")
            .replace("ON d.chat_session_id = cs.id", "ON d.chat_session_id = cs.id AND d.workspace_id = cs.workspace_id");
    private static final String SESSION = CHAT.statement("GetChatSessionInWorkspace", "id", "workspace");
    private static final String LOCK = CHAT.statement("LockChatSessionForDraftWrite", "id")
            .replace("WHERE id = :id", "WHERE id = :id AND workspace_id = :workspace");
    private static final String UPSERT = SqlcQueries.load("agent_builder.sql").statement("UpsertAgentBuilderDraft")
            .replace("RETURNING *", "RETURNING chat_session_id");
    private static final String TRIGGER = """
            SELECT EXISTS (
                SELECT 1 FROM agent_task_queue task JOIN agent_runtime rt ON rt.id = task.runtime_id
                WHERE task.id = :task AND task.agent_id = :agent AND task.originator_user_id = :user
                  AND task.status NOT IN ('completed', 'failed', 'cancelled')
                  AND rt.workspace_id = :workspace AND rt.owner_id = :user)
            """;
    private final WorkspaceAccess workspace;
    private final AgentBuilderRuntime runtime;
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final TransactionTemplate tx;

    AgentBuilderSessions(WorkspaceAccess workspace, AgentBuilderRuntime runtime, JdbcClient jdbc,
                         ObjectMapper json, PlatformTransactionManager manager) {
        this.workspace = workspace;
        this.runtime = runtime;
        this.jdbc = jdbc;
        this.json = json;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    static class Failure extends RuntimeException {
        final int status;

        Failure(int status, String message) {
            super(message);
            this.status = status;
        }
    }

    private ResponseEntity<?> handle(HttpServletRequest request, String id, Function<ReadContext, ResponseEntity<?>> action) {
        return workspace.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "agent-catalog-detail", id, ctx -> {
            try {
                return action.apply(ctx);
            } catch (Failure e) {
                return error(e.status, e.getMessage());
            }
        });
    }

    private void requireOwner(ReadContext ctx, TaskActor actor) {
        if (actor == null) {
            return;
        }
        try {
            if (ctx.userId().equals(AgentStatsPrivacy.privateViewer(ctx, actor))
                    && jdbc.sql(TRIGGER).param("task", actor.taskId()).param("agent", actor.agentId())
                    .param("user", ctx.userId()).param("workspace", ctx.workspaceId()).query(Boolean.class).single()) {
                return;
            }
        } catch (DataAccessException e) {
            throw new Failure(500, "failed to resolve chat access");
        }
        throw new Failure(403, "chat access requires the session owner's verified human trigger");
    }

    @TaskPermission
    @GetMapping({"", "/"})
    ResponseEntity<?> list(HttpServletRequest request) {
        return handle(request, "", ctx -> {
            requireOwner(ctx, TaskActor.from(request));
            try {
                var rows = jdbc.sql(LIST).param("workspace", ctx.workspaceId()).param("creator", ctx.userId())
                        .query((rs, i) -> {
                            String runtimeId = rs.getString("runtime_id");
                            String last = ReadContext.timestamp(rs.getTimestamp("last_message_at"));
                            var row = json.createObjectNode().put("session_id", rs.getString("id"))
                                    .put("title", rs.getString("title")).put("runtime_id", runtimeId == null ? "" : runtimeId)
                                    .put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")))
                                    .put("updated_at", ReadContext.timestamp(rs.getTimestamp("updated_at")))
                                    .put("last_message_content", rs.getString("last_message_content"))
                                    .put("last_message_role", rs.getString("last_message_role"))
                                    .put("last_message_at", last == null ? "" : last);
                            String draft = rs.getString("stored_draft");
                            if (draft != null) {
                                try {
                                    row.set("draft", json.readTree(draft));
                                } catch (JsonProcessingException e) {
                                    throw new SQLException("Unreadable builder draft");
                                }
                            }
                            return row;
                        }).list();
                return ResponseEntity.ok(Map.of("sessions", rows));
            } catch (DataAccessException e) {
                return error(500, "failed to list agent builder sessions");
            }
        });
    }

    record Session(UUID id, UUID creator, UUID agent, String status) {
        void verify(ReadContext ctx, boolean active) {
            if (!ctx.userId().equals(creator)) {
                throw new Failure(403, "not your chat session");
            }
            if (active && !"active".equals(status)) {
                throw new Failure(400, "chat session is archived");
            }
        }
    }

    private Session load(ReadContext ctx, TaskActor task, boolean switching) {
        UUID id = ReadContext.parseId(ctx.id());
        if (id == null) {
            throw new Failure(400, "invalid chat session id");
        }
        requireOwner(ctx, task);
        Session session = session(ctx, id, SESSION, false);
        session.verify(ctx, switching);
        try {
            boolean carrier = jdbc.sql("SELECT kind, system_key FROM agent WHERE id = ? AND workspace_id = ?")
                    .params(session.agent(), ctx.workspaceId()).query((rs, i) -> {
                        String key = rs.getString("system_key");
                        return "system".equals(rs.getString("kind")) && key != null && key.startsWith("agent_builder:");
                    }).single();
            if (!carrier) {
                throw new Failure(404, "agent builder session not found");
            }
        } catch (DataAccessException e) {
            throw new Failure(500, "failed to load chat agent");
        }
        return session;
    }

    private Session session(ReadContext ctx, UUID id, String sql, boolean lock) {
        try {
            return jdbc.sql(sql).param("id", id).param("workspace", ctx.workspaceId())
                    .query((rs, i) -> new Session(id, rs.getObject("creator_id", UUID.class),
                            rs.getObject("agent_id", UUID.class), rs.getString("status")))
                    .optional().orElseThrow(() -> new Failure(404, "chat session not found"));
        } catch (DataAccessException e) {
            throw lock ? new Failure(500, "failed to lock chat session") : new Failure(404, "chat session not found");
        }
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/{sessionId}/draft")
    ResponseEntity<?> save(HttpServletRequest request, @PathVariable String sessionId) {
        return handle(request, sessionId, ctx -> {
            AgentSettingsInput body;
            try {
                body = AgentSettingsInput.read(request, "draft");
            } catch (IOException e) {
                return error(400, "invalid request body");
            }
            if (body.data() == null) {
                return error(400, "draft is required");
            }
            if (body.size() > 256 * 1024) {
                return error(413, "draft is too large");
            }
            Session session = load(ctx, TaskActor.from(request), false);
            try {
                tx.executeWithoutResult(status -> {
                    Session locked = session(ctx, session.id(), LOCK, true);
                    locked.verify(ctx, true);
                    if (!locked.agent().equals(session.agent())) {
                        throw new Failure(404, "agent builder session not found");
                    }
                    jdbc.sql(UPSERT).param("chat_session_id", session.id()).param("workspace_id", ctx.workspaceId())
                            .param("draft", body.data(), Types.OTHER).query(UUID.class).single();
                });
                return ResponseEntity.noContent().build();
            } catch (DataAccessException | TransactionException e) {
                return error(500, "failed to save agent builder draft");
            }
        });
    }

    private record Create(String runtimeId, String model) {}
    private record Switch(String runtimeId) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"", "/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        return handle(request, "", ctx -> {
            var task = TaskActor.from(request);
            requireOwner(ctx, task);
            Create body;
            try {
                body = RequestJson.read(request, Create.class);
            } catch (IOException e) {
                return error(400, "invalid request body");
            }
            if (body == null || body.runtimeId() == null || body.runtimeId().isBlank()) {
                return error(400, "runtime_id is required");
            }
            return runtime.create(ctx, task, body.runtimeId().strip(), body.model() == null ? "" : body.model().strip());
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping("/{sessionId}/runtime")
    ResponseEntity<?> change(HttpServletRequest request, @PathVariable String sessionId) {
        return handle(request, sessionId, ctx -> {
            Switch body;
            try {
                body = RequestJson.read(request, Switch.class);
            } catch (IOException e) {
                return error(400, "invalid request body");
            }
            if (body == null || body.runtimeId() == null || body.runtimeId().isBlank()) {
                return error(400, "runtime_id is required");
            }
            var task = TaskActor.from(request);
            return runtime.change(ctx, task, load(ctx, task, true), body.runtimeId().strip());
        });
    }
}
