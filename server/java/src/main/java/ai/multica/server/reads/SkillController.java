package ai.multica.server.reads;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.SkillLibrary.Failure;
import ai.multica.server.reads.SkillLibrary.Skill;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/skills")
class SkillController {
    private final WorkspaceAccess access;
    private final SkillLibrary library;
    private final SkillMutations writes;
    private final TransactionTemplate transaction;
    private final ClawHubSearch search;

    SkillController(WorkspaceAccess access, SkillLibrary library, SkillMutations writes, ClawHubSearch search,
                    PlatformTransactionManager manager) {
        this.search = search;
        this.access = access;
        this.library = library;
        this.writes = writes;
        transaction = new TransactionTemplate(manager);
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    @TaskPermission
    @GetMapping({"", "/"})
    ResponseEntity<?> list(HttpServletRequest request) {
        return handle(request, "", "list skills", ctx -> ResponseEntity.ok(library.list(ctx)));
    }

    @TaskPermission
    @GetMapping("/search")
    ResponseEntity<?> search(HttpServletRequest request) {
        return handle(request, "", "search skills", ctx -> search.search(request.getParameter("q")));
    }

    @TaskPermission
    @GetMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> detail(HttpServletRequest request, @PathVariable String id) {
        return display(request, id, false);
    }

    @TaskPermission
    @GetMapping("/{id}/files")
    ResponseEntity<?> files(HttpServletRequest request, @PathVariable String id) {
        return display(request, id, true);
    }

    private ResponseEntity<?> display(HttpServletRequest request, String id, boolean files) {
        return handle(request, id, "list skill files", ctx -> ResponseEntity.ok(
                library.display(ctx, Objects.toString(request.getParameter("include"), ""), files)));
    }

    @TaskPermission
    @GetMapping("/{id}/labels")
    ResponseEntity<?> labels(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, "list skill labels", ctx -> ResponseEntity.ok(library.labels(library.load(ctx, false))));
    }

    @TaskPermission
    @GetMapping("/{id}/versions")
    ResponseEntity<?> versions(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, "list skill versions", ctx -> ResponseEntity.ok(library.versions(library.load(ctx, false))));
    }

    @TaskPermission
    @GetMapping("/{id}/versions/{version}")
    ResponseEntity<?> version(HttpServletRequest request, @PathVariable String id, @PathVariable String version) {
        return handle(request, id, "load skill version",
                ctx -> ResponseEntity.ok(library.version(library.load(ctx, false), version)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"", "/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        return handle(request, "", "create skill", ctx -> {
            var body = decode(request, SkillMutations.Create.class);
            return transaction.execute(tx -> writes.create(ctx, TaskActor.from(request), body));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id) {
        return change(request, id, "update skill", SkillMutations.Update.class,
                body -> (ctx, actor, skill) -> writes.update(ctx, actor, skill, body));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> delete(HttpServletRequest request, @PathVariable String id) {
        return change(request, id, "delete skill", writes::delete);
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/versions/{version}/restore")
    ResponseEntity<?> restore(HttpServletRequest request, @PathVariable String id, @PathVariable String version) {
        return change(request, id, "restore skill version", (ctx, actor, skill) -> writes.restore(ctx, actor, skill, version));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/{id}/files")
    ResponseEntity<?> upsert(HttpServletRequest request, @PathVariable String id) {
        return change(request, id, "upsert skill file", SkillMutations.Upload.class,
                body -> (ctx, actor, skill) -> writes.upsert(ctx, actor, skill, body));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{id}/files/{fileId}")
    ResponseEntity<?> remove(HttpServletRequest request, @PathVariable String id, @PathVariable String fileId) {
        return change(request, id, "delete skill file", (ctx, actor, skill) ->
                writes.removeFile(ctx, actor, skill, fileId, Objects.toString(request.getParameter("base_revision"), "")));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/labels")
    ResponseEntity<?> attach(HttpServletRequest request, @PathVariable String id) {
        return change(request, id, "attach skill label", SkillMutations.Label.class,
                body -> (ctx, actor, skill) -> writes.attach(ctx, skill, body));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{id}/labels/{labelId}")
    ResponseEntity<?> detach(HttpServletRequest request, @PathVariable String id, @PathVariable String labelId) {
        return change(request, id, "detach skill label", (ctx, actor, skill) -> writes.detach(ctx, skill, labelId));
    }

    private static <T> T decode(HttpServletRequest request, Class<T> type) {
        try {
            T body = RequestJson.read(request, type);
            if (body != null) return body;
        } catch (IOException e) {
            // Use the same validation response for empty and malformed input.
        }
        throw new Failure(400, type == SkillMutations.Label.class ? "label_id is required" : "invalid request body");
    }

    private interface Change {
        ResponseEntity<?> apply(ReadContext ctx, TaskActor actor, Skill skill);
    }

    private <T> ResponseEntity<?> change(HttpServletRequest request, String id, String operation, Class<T> type,
                                       Function<T, Change> prepare) {
        return handle(request, id, operation, ctx -> {
            // Authorize before parsing, but never wait for an upload with the row locked.
            writes.requireManager(ctx, TaskActor.from(request), library.load(ctx, false));
            return commit(request, ctx, prepare.apply(decode(request, type)));
        });
    }

    private ResponseEntity<?> change(HttpServletRequest request, String id, String operation, Change change) {
        return handle(request, id, operation, ctx -> commit(request, ctx, change));
    }

    private ResponseEntity<?> commit(HttpServletRequest request, ReadContext ctx, Change change) {
        return transaction.execute(tx -> {
            var actor = TaskActor.from(request);
            var locked = writes.lock(ctx, actor);
            // Recheck membership after waiting on the skill lock. No mutation is retried.
            return access.handle(request, ctx.userId(), "skills", ctx.id(), current -> {
                if (!ctx.workspaceId().equals(current.workspaceId())) throw new Failure(404, "skill not found");
                writes.requireManager(current, actor, locked);
                return change.apply(current, actor, locked);
            });
        });
    }

    private ResponseEntity<?> handle(HttpServletRequest request, String id, String operation,
                                     Function<ReadContext, ResponseEntity<?>> action) {
        try {
            return access.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "skills", id, action);
        } catch (Failure e) {
            return e.response;
        } catch (DuplicateKeyException e) {
            return new Failure(409, "a skill with this name already exists").response;
        } catch (DataAccessException | TransactionException e) {
            return new Failure(500, "failed to " + operation).response;
        }
    }
}
