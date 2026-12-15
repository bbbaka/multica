package ai.multica.server.reads;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.SquadMutations.Add;
import ai.multica.server.reads.SquadMutations.Create;
import ai.multica.server.reads.SquadMutations.Edit;
import ai.multica.server.reads.SquadMutations.Remove;
import ai.multica.server.reads.SquadReads.Failure;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/squads")
class SquadController {
    private final WorkspaceAccess access;
    private final SquadReads squads;
    private final SquadStatus status;
    private final SquadBriefs briefs;
    private final SquadMutations mutations;
    private final ApplicationEventPublisher events;

    SquadController(WorkspaceAccess access, SquadReads squads, SquadStatus status, SquadBriefs briefs,
                    SquadMutations mutations, ApplicationEventPublisher events) {
        this.access = access;
        this.squads = squads;
        this.status = status;
        this.briefs = briefs;
        this.mutations = mutations;
        this.events = events;
    }

    @FunctionalInterface
    private interface Handler {
        ResponseEntity<?> run(ReadContext ctx, TaskActor task) throws IOException;
    }

    private ResponseEntity<?> handle(HttpServletRequest request, String operation, String id, String failure, Handler run) {
        return access.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), operation, id, ctx -> {
            try {
                TaskActor task = TaskActor.from(request);
                if ("squad-write".equals(operation) && !id.isEmpty()) {
                    // Check the caller before parsing an edit body. Each mutation rechecks under the squad lock.
                    squads.managed(ctx, task, false);
                }
                return run.run(ctx, task);
            } catch (Failure e) {
                return ResponseEntity.status(e.status).body(Map.of("error", e.getMessage()));
            } catch (IOException e) {
                return ResponseEntity.badRequest().body(Map.of("error", "invalid request body"));
            } catch (DataAccessException | TransactionException e) {
                return ResponseEntity.internalServerError().body(Map.of("error", failure));
            }
        });
    }

    @TaskPermission
    @GetMapping({"", "/"})
    ResponseEntity<?> list(HttpServletRequest request) {
        return handle(request, "squads", "", "failed to list squads",
                (ctx, task) -> ResponseEntity.ok(squads.list(ctx)));
    }

    @TaskPermission
    @GetMapping("/involved")
    ResponseEntity<?> involved(HttpServletRequest request) {
        return handle(request, "squads-involved", "", "failed to list involved squads",
                (ctx, task) -> ResponseEntity.ok(squads.involved(ctx)));
    }

    @TaskPermission
    @GetMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> detail(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad", id, "failed to load squad member preview",
                (ctx, task) -> ResponseEntity.ok(squads.detail(squads.load(ctx, false))));
    }

    @TaskPermission
    @GetMapping("/{id}/members")
    ResponseEntity<?> members(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-members", id, "failed to list squad members",
                (ctx, task) -> ResponseEntity.ok(squads.members(squads.load(ctx, false))));
    }

    @TaskPermission
    @GetMapping("/{id}/members/status")
    ResponseEntity<?> status(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-status", id, "failed to list squad member status",
                (ctx, task) -> ResponseEntity.ok(status.read(ctx, squads.load(ctx, false))));
    }

    @TaskPermission
    @GetMapping("/{id}/briefs")
    ResponseEntity<?> briefs(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-briefs", id, "failed to list squad members",
                (ctx, task) -> ResponseEntity.ok(briefs.preview(squads.managed(ctx, task, false))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"", "/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        return handle(request, "squad-write", "", "failed to create squad", (ctx, task) -> {
            var input = Objects.requireNonNullElse(RequestJson.read(request, Create.class),
                    new Create(null, null, null, null));
            var result = mutations.create(ctx, task, input);
            BusinessEvent.SQUAD_CREATED.record(events);
            WorkspaceEvent.publish(events, ctx, "squad:created", Map.of("squad", result), null);
            return ResponseEntity.status(201).body(result);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-write", id, "failed to update squad", (ctx, task) -> {
            var input = Objects.requireNonNullElse(RequestJson.read(request, Edit.class),
                    new Edit(null, null, null, null, null, null));
            var updated = mutations.update(ctx, task, input);
            WorkspaceEvent.publish(events, ctx, "squad:updated", Map.of("squad", updated.squad()), null);
            for (var paused : updated.paused()) {
                WorkspaceEvent.publish(events, ctx, "autopilot:updated", Map.of("autopilot", paused), null);
            }
            return ResponseEntity.ok(updated.squad());
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> archive(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-write", id, "failed to archive squad", (ctx, task) -> {
            var result = mutations.archive(ctx, task);
            WorkspaceEvent.publish(events, ctx, "squad:deleted",
                    Map.of("squad_id", result.squad().id(), "leader_id", result.squad().leaderId()), null);
            if (result.workflowsChanged()) {
                WorkspaceEvent.publish(events, ctx, "issue_workflow:changed", Map.of("action", "updated"), null);
            }
            return ResponseEntity.noContent().build();
        });
    }

    private void rosterChanged(ReadContext ctx, UUID squad) {
        WorkspaceEvent.publish(events, ctx, "squad:updated", Map.of("squad_id", squad), null);
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/members")
    ResponseEntity<?> add(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-write", id, "failed to add squad member", (ctx, task) -> {
            var input = Objects.requireNonNullElse(RequestJson.read(request, Add.class), new Add(null, null, null));
            var result = mutations.add(ctx, task, input);
            rosterChanged(ctx, result.squadId());
            return ResponseEntity.status(201).body(result);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{id}/members")
    ResponseEntity<?> remove(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-write", id, "failed to remove squad member", (ctx, task) -> {
            var input = Objects.requireNonNullElse(RequestJson.read(request, Remove.class), new Remove(null, null));
            rosterChanged(ctx, mutations.remove(ctx, task, input));
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping("/{id}/members/role")
    ResponseEntity<?> role(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "squad-write", id, "failed to update squad member", (ctx, task) -> {
            var input = Objects.requireNonNullElse(RequestJson.read(request, Add.class), new Add(null, null, null));
            var result = mutations.role(ctx, task, input);
            rosterChanged(ctx, result.squadId());
            return ResponseEntity.ok(result);
        });
    }
}
