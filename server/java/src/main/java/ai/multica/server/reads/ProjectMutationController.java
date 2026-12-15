package ai.multica.server.reads;

import static ai.multica.server.reads.ProjectMutationAccess.human;
import static ai.multica.server.reads.ProjectMutationAccess.parse;
import static ai.multica.server.reads.ProjectMutationAccess.parseIds;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.ProjectMutationAccess.Failure;
import ai.multica.server.reads.ProjectMutationDetails.Create;
import ai.multica.server.reads.ProjectReads.Project;
import ai.multica.server.reads.ProjectReads.Row;
import ai.multica.server.reads.ProjectResourceController.Resource;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/projects")
class ProjectMutationController {
    private static final Logger LOG = LoggerFactory.getLogger(ProjectMutationController.class);
    private final WorkspaceAccess access;
    private final ProjectMutationAccess grants;
    private final ProjectMutationDetails details;
    private final ProjectMutationEffects effects;
    private final ProjectReads projects;
    private final MemberReads members;
    private final ApplicationEventPublisher events;
    private final TransactionTemplate transactions;

    ProjectMutationController(WorkspaceAccess access, ProjectMutationAccess grants, ProjectMutationDetails details,
                              ProjectMutationEffects effects, ProjectReads projects, MemberReads members,
                              ApplicationEventPublisher events, PlatformTransactionManager manager) {
        this.access = access;
        this.grants = grants;
        this.details = details;
        this.effects = effects;
        this.projects = projects;
        this.members = members;
        this.events = events;
        this.transactions = new TransactionTemplate(manager);
        this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    private record Created(@JsonUnwrapped Project project, List<Resource> resources) {}
    private record Add(List<String> userIds) {}
    private record Join(Row project, boolean inserted, List<UUID> previous) {}

    @FunctionalInterface
    private interface Operation {
        ResponseEntity<?> run(ReadContext ctx, TaskActor task) throws IOException;
    }

    private ResponseEntity<?> handle(HttpServletRequest request, String operation, String id, String failure, Operation run) {
        return access.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), operation, id, ctx -> {
            try {
                return run.run(ctx, TaskActor.from(request));
            } catch (Failure e) {
                return e.response;
            } catch (IOException e) {
                return ResponseEntity.badRequest().body(Map.of("error", "invalid request body"));
            } catch (DataAccessException | TransactionException e) {
                return ResponseEntity.internalServerError().body(Map.of("error", failure));
            }
        });
    }

    private void visible(ReadContext ctx) {
        // Check visibility before reporting body errors, then recheck under lock after the body is read.
        UUID id = parse(ctx.id(), "project id");
        try {
            projects.visibleProject(ctx, id);
        } catch (DataAccessException e) {
            throw new Failure(404, "project not found");
        }
    }

    private static Project basic(Row row, int resources) {
        return new Project(row.fields(), row.fields().updatedAt(), 0, 0, ProjectReads.Progress.of(0, 0, 0, 0),
                resources, row.extra(), row.updated().toInstant().getEpochSecond());
    }

    private void membershipChanged(ReadContext ctx, Row row) {
        WorkspaceEvent.publish(events, ctx, "project:members_changed", Map.of("project_id", row.fields().id()), null);
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"", "/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        return handle(request, "project-create", "", "failed to create project", (ctx, task) -> {
            Create input = RequestJson.read(request, Create.class);
            var change = transactions.execute(tx -> details.create(ctx, task, input));
            Project project = basic(change.project(), change.resources().size());
            // Creation and ordinary edits are announced under the initiating user, including task runs.
            WorkspaceEvent.publish(events, ctx, "project:created", Map.of("project", project), null);
            for (var resource : change.resources()) {
                WorkspaceEvent.publish(events, ctx, "project_resource:created",
                        Map.of("project_id", project.fields().id(), "resource", resource), null);
            }
            return ResponseEntity.status(201).body(change.echo() ? new Created(project, change.resources()) : project);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "project-mutations", id, "failed to update project", (ctx, task) -> {
            visible(ctx);
            JsonNode input = RequestJson.reader(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readValue(request.getInputStream());
            var fields = input.isNull() ? JsonNodeFactory.instance.objectNode() : input;
            var change = transactions.execute(tx -> details.update(ctx, task, grants.lock(ctx, task, false), fields));
            if (change.membersChanged()) {
                membershipChanged(ctx, change.project());
            }
            var result = projects.summarize(ctx.workspaceId(), List.of(change.project())).getFirst();
            WorkspaceEvent.publish(events, ctx, "project:updated", Map.of("project", result), null);
            return ResponseEntity.ok(result);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/members")
    ResponseEntity<?> add(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "project-mutations", id, "failed to add project members", (ctx, task) -> {
            visible(ctx);
            human(task);
            Add input = RequestJson.read(request, Add.class);
            var ids = parseIds(input == null ? null : input.userIds(), "user_ids");
            if (ids.isEmpty()) {
                throw new Failure(400, "user_ids is required");
            }
            var result = transactions.execute(tx -> {
                var project = grants.lock(ctx, task, false);
                grants.manager(ctx, project, "add members");
                grants.add(ctx, project, ids);
                grants.touch(project);
                return members.project(ctx);
            });
            WorkspaceEvent.publish(events, ctx, "project:members_changed", Map.of("project_id", parse(id, "project id")), null);
            return result;
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{id}/members/{userId}")
    ResponseEntity<?> remove(HttpServletRequest request, @PathVariable String id, @PathVariable String userId) {
        return handle(request, "project-mutations", id, "failed to remove project member", (ctx, task) -> {
            var project = transactions.execute(tx -> {
                var locked = grants.lock(ctx, task, false);
                human(task);
                grants.remove(ctx, locked, parse(userId, "user id"));
                return locked;
            });
            try {
                transactions.executeWithoutResult(tx -> grants.touch(project));
            } catch (Failure | DataAccessException | TransactionException e) {
                // A search refresh failure must not undo a revocation.
                LOG.warn("Failed to refresh project search entries after member removal");
            }
            membershipChanged(ctx, project);
            return ResponseEntity.noContent().build();
        });
    }

    // No TaskPermission: recovery is reserved for a human workspace owner, even on the owner's own runtime.
    @PostMapping("/{id}/join")
    ResponseEntity<?> join(HttpServletRequest request, @PathVariable String id) {
        return handle(request, "project-join", id, "failed to join project", (ctx, task) -> {
            var change = transactions.execute(tx -> {
                var project = grants.lock(ctx, task, true);
                var previous = grants.members(project);
                boolean added = grants.join(ctx, project);
                if (added) {
                    grants.touch(project);
                }
                return new Join(project, added, previous);
            });
            if (change.inserted()) {
                membershipChanged(ctx, change.project());
                effects.ownerNotices(ctx, change.project(), change.previous());
            }
            return ResponseEntity.ok(basic(change.project(), 0));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/archive")
    ResponseEntity<?> archive(HttpServletRequest request, @PathVariable String id) {
        return archive(request, id, true);
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/restore")
    ResponseEntity<?> restore(HttpServletRequest request, @PathVariable String id) {
        return archive(request, id, false);
    }

    private ResponseEntity<?> archive(HttpServletRequest request, String id, boolean archive) {
        String error = archive ? "failed to archive project" : "failed to restore project";
        return handle(request, "project-mutations", id, error, (ctx, task) -> {
            var state = transactions.execute(tx -> effects.archive(grants.lock(ctx, task, false), task, ctx.userId(), archive));
            var result = projects.summarize(ctx.workspaceId(), List.of(state.project())).getFirst();
            effects.publishArchive(ctx, task, result, state.paused());
            if (archive) {
                var ids = state.paused().stream().map(ProjectMutationEffects.Autopilot::id).toList();
                return ResponseEntity.ok(new ProjectMutationEffects.Archived(result, ids));
            }
            return ResponseEntity.ok(result);
        });
    }
}
