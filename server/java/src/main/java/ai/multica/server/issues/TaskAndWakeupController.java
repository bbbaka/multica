package ai.multica.server.issues;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

/**
 * Group 4 REST controller: global task actions (cancel, purge messages, reassign, rerun,
 * retry-source-context), workspace & issue wakeups, and workspace & issue system wakeups (22 routes).
 */
@RestController
class TaskAndWakeupController {
    private final WorkspaceAccess access;
    private final IssueTaskActionService taskActions;
    private final SourceContextService sourceContexts;
    private final IssueWakeupSupport wakeups;

    TaskAndWakeupController(
            WorkspaceAccess access,
            IssueTaskActionService taskActions,
            SourceContextService sourceContexts,
            IssueWakeupSupport wakeups) {
        this.access = access;
        this.taskActions = taskActions;
        this.sourceContexts = sourceContexts;
        this.wakeups = wakeups;
    }

    // ── Tasks (5 routes) ─────────────────────────────────────────────────────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/tasks/{taskId}/cancel")
    ResponseEntity<?> cancelTask(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String taskId) {
        return invoke(
                request,
                userId,
                "tasks-write",
                taskId,
                ctx -> ResponseEntity.ok(taskActions.cancelTaskByUser(request, ctx, taskId)));
    }

    @DeleteMapping("/api/tasks/{taskId}/messages")
    ResponseEntity<?> purgeTaskTranscript(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String taskId) {
        return invoke(
                request,
                userId,
                "tasks-write",
                taskId,
                ctx -> ResponseEntity.ok(taskActions.purgeTaskTranscript(request, ctx, taskId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/tasks/{taskId}/reassign")
    ResponseEntity<?> reassignTask(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String taskId) {
        return invoke(
                request,
                userId,
                "tasks-write",
                taskId,
                ctx -> ResponseEntity.ok(taskActions.reassignTask(request, ctx, taskId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/tasks/{taskId}/rerun")
    ResponseEntity<?> rerunTask(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String taskId) {
        return invoke(
                request,
                userId,
                "tasks-write",
                taskId,
                ctx -> ResponseEntity.status(202).body(taskActions.rerunTask(request, ctx, taskId)));
    }

    @PostMapping("/api/tasks/{taskId}/retry-source-context")
    ResponseEntity<?> retrySourceContextQuickCreate(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String taskId) {
        return invoke(
                request,
                userId,
                "tasks-write",
                taskId,
                ctx -> ResponseEntity.status(202)
                        .body(sourceContexts.retrySourceContextQuickCreate(request, ctx, taskId)));
    }

    // ── Issue Wakeups (13 routes) ────────────────────────────────────────────

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issue-wakeups")
    ResponseEntity<?> listWorkspaceWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issue-wakeups",
                "",
                ctx -> ResponseEntity.ok(wakeups.listWorkspaceWakeups(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issue-wakeup-paused")
    ResponseEntity<?> listPausedWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issue-wakeup-paused",
                "",
                ctx -> ResponseEntity.ok(wakeups.listPausedWakeups(ctx)));
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issue-wakeup-summaries")
    ResponseEntity<?> listWorkspaceWakeupSummaries(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issue-wakeup-summaries",
                "",
                ctx -> ResponseEntity.ok(wakeups.listWorkspaceWakeupSummaries(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/{id}/wakeups")
    ResponseEntity<?> listIssueWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issue-wakeups",
                id,
                ctx -> ResponseEntity.ok(wakeups.listIssueWakeups(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/wakeups")
    ResponseEntity<?> createIssueWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issue-wakeups",
                id,
                ctx -> ResponseEntity.status(201).body(wakeups.saveWakeup(request, ctx, id, null)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/api/issues/{id}/wakeups/{wakeupID}")
    ResponseEntity<?> updateIssueWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(
                request,
                userId,
                "issue-wakeups",
                id,
                ctx -> ResponseEntity.ok(wakeups.saveWakeup(request, ctx, id, wakeupID)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/api/issues/{id}/wakeups/{wakeupID}")
    ResponseEntity<?> deleteIssueWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(request, userId, "issue-wakeups", id, ctx -> {
            wakeups.deleteWakeup(request, ctx, id, wakeupID);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/wakeups/{wakeupID}/checkin")
    ResponseEntity<?> checkInIssueWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(request, userId, "issue-wakeups", id, ctx -> {
            wakeups.checkInWakeup(request, ctx, id, wakeupID);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/wakeups/{wakeupID}/disable")
    ResponseEntity<?> disableIssueWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(
                request,
                userId,
                "issue-wakeups",
                id,
                ctx -> ResponseEntity.ok(wakeups.disableWakeup(request, ctx, id, wakeupID)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/wakeups/{wakeupID}/enable")
    ResponseEntity<?> enableIssueWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(
                request,
                userId,
                "issue-wakeups",
                id,
                ctx -> ResponseEntity.ok(wakeups.enableWakeup(request, ctx, id, wakeupID)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping("/api/issues/{id}/wakeups/{wakeupID}/instruction")
    ResponseEntity<?> editIssueWakeupInstruction(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(request, userId, "issue-wakeups", id, ctx -> {
            wakeups.editInstruction(request, ctx, id, wakeupID);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/{id}/wakeups/{wakeupID}/runs")
    ResponseEntity<?> listIssueWakeupRuns(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(
                request,
                userId,
                "issue-wakeups",
                id,
                ctx -> ResponseEntity.ok(wakeups.listIssueWakeupRuns(ctx, id, wakeupID)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/wakeups/{wakeupID}/trigger")
    ResponseEntity<?> triggerIssueWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String wakeupID) {
        return invoke(request, userId, "issue-wakeups", id, ctx -> {
            wakeups.triggerWakeup(request, ctx, id, wakeupID);
            return ResponseEntity.noContent().build();
        });
    }

    // ── System Wakeups (4 routes) ────────────────────────────────────────────

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/system-wakeups")
    ResponseEntity<?> listWorkspaceSystemWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "system-wakeups",
                "",
                ctx -> ResponseEntity.ok(wakeups.listWorkspaceSystemWakeups(ctx)));
    }

    @PutMapping("/api/system-wakeups/{rule}")
    ResponseEntity<?> updateWorkspaceSystemWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String rule) {
        return invoke(
                request,
                userId,
                "system-wakeups",
                rule,
                ctx -> ResponseEntity.ok(wakeups.updateWorkspaceSystemWakeup(request, ctx, rule)));
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/{id}/system-wakeups")
    ResponseEntity<?> listIssueSystemWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "system-wakeups",
                id,
                ctx -> ResponseEntity.ok(wakeups.listIssueSystemWakeups(ctx, id)));
    }

    @PutMapping("/api/issues/{id}/system-wakeups/{rule}")
    ResponseEntity<?> updateIssueSystemWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String rule) {
        return invoke(
                request,
                userId,
                "system-wakeups",
                id,
                ctx -> ResponseEntity.ok(wakeups.updateIssueSystemWakeup(request, ctx, id, rule)));
    }

    private ResponseEntity<?> invoke(
            HttpServletRequest request,
            UUID userId,
            String operation,
            String id,
            Function<ReadContext, ResponseEntity<?>> fn) {
        return access.handle(request, userId, operation, id, ctx -> {
            try {
                return fn.apply(ctx);
            } catch (IssueApiException e) {
                return e.toResponse();
            }
        });
    }
}
