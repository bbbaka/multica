package ai.multica.server.reads;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskAccess;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.QuickActions.Failure;
import ai.multica.server.reads.QuickActions.Input;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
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
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class QuickActionController {
    private static final String ROOT = "/api/quick-actions";
    private final WorkspaceAccess access;
    private final TaskAccess tasks;
    private final QuickActions actions;
    private final IssueDetails issues;
    private final JdbcClient jdbc;
    private final TransactionTemplate transaction;

    QuickActionController(WorkspaceAccess access, TaskAccess tasks, QuickActions actions, IssueDetails issues,
                          JdbcClient jdbc, PlatformTransactionManager manager) {
        this.access = access;
        this.tasks = tasks;
        this.actions = actions;
        this.issues = issues;
        this.jdbc = jdbc;
        transaction = new TransactionTemplate(manager);
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    private UUID viewer(ReadContext ctx, TaskActor actor) {
        return actor == null || tasks.requireSelf(actor) ? ctx.userId() : null;
    }

    @TaskPermission
    @GetMapping({ROOT, ROOT + "/"})
    ResponseEntity<?> list(HttpServletRequest request) {
        return handle(request, "", "list quick actions", ctx -> ResponseEntity.ok(Map.of("quick_actions",
                actions.list(ctx, viewer(ctx, TaskActor.from(request)), "true".equals(request.getParameter("include_archived"))))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/quick-actions/{quickActionId}/render")
    ResponseEntity<?> preview(HttpServletRequest request, @PathVariable String id, @PathVariable String quickActionId) {
        return handle(request, id, "render quick action", ctx -> {
            if (issues.load(ctx) == null) throw new Failure(404, "issue not found");
            var actor = TaskActor.from(request);
            var action = actions.load(ctx, quickActionId, viewer(ctx, actor), false);
            return actions.render(ctx, action, actor == null ? ctx.userId() : actor.originatorId());
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({ROOT, ROOT + "/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        return write(request, "", "create");
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping({ROOT + "/{id}", ROOT + "/{id}/"})
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id) {
        return write(request, id, "update");
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({ROOT + "/{id}", ROOT + "/{id}/"})
    ResponseEntity<?> delete(HttpServletRequest request, @PathVariable String id) {
        return write(request, id, "delete");
    }

    private ResponseEntity<?> write(HttpServletRequest request, String id, String operation) {
        return handle(request, "", operation + " quick action", ctx -> {
            if (TaskActor.from(request) != null) throw new Failure(403, "agents cannot manage quick actions");
            boolean delete = operation.equals("delete");
            if (!id.isEmpty() && !delete) actions.load(ctx, id, ctx.userId(), false);
            Input input = delete ? null : decode(request);
            return transaction.execute(tx -> {
                // Serialize changes to the workspace's active count. Recheck membership after waiting.
                if (jdbc.sql("SELECT id FROM workspace WHERE id = ? FOR NO KEY UPDATE").param(ctx.workspaceId())
                        .query(UUID.class).optional().isEmpty()) throw new Failure(404, "workspace not found");
                return access.handle(request, ctx.userId(), "quick-actions", "", current -> {
                    if (!ctx.workspaceId().equals(current.workspaceId())) throw new Failure(404, "workspace not found");
                    if (id.isEmpty()) return ResponseEntity.status(201).body(actions.create(current, input));
                    var action = actions.load(current, id, current.userId(), true);
                    if (!delete) return ResponseEntity.ok(actions.update(current, action, input));
                    actions.delete(current, action);
                    return ResponseEntity.noContent().build();
                });
            });
        });
    }

    private static Input decode(HttpServletRequest request) {
        try {
            var body = RequestJson.read(request, Input.class);
            if (body != null) return body;
        } catch (IOException e) {
            // Keep malformed and empty requests on the same error contract.
        }
        throw new Failure("invalid request body");
    }

    private ResponseEntity<?> handle(HttpServletRequest request, String issue, String message,
                                     Function<ReadContext, ResponseEntity<?>> handler) {
        String operation = issue.isEmpty() ? "quick-actions" : "quick-action-preview";
        try {
            return access.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), operation, issue, handler);
        } catch (Failure e) {
            return ResponseEntity.status(e.status).body(Map.of("error", e.getMessage()));
        } catch (DataAccessException | TransactionException e) {
            return ResponseEntity.internalServerError().body(Map.of("error", "failed to " + message));
        }
    }
}
