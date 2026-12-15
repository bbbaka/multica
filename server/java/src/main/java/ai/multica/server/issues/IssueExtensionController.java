package ai.multica.server.issues;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

/**
 * Group 3 REST controller: issue PR summaries, per-issue PR links & auto-complete, environments &
 * commands, quick-action execution, issue rerun, squad leader evaluation, issue-scoped task cancel,
 * and steering supplements + retry (17 routes).
 */
@RestController
class IssueExtensionController {
    private final WorkspaceAccess access;
    private final IssuePullRequestService pullRequests;
    private final IssueEnvironmentService environments;
    private final IssueTaskActionService taskActions;

    IssueExtensionController(
            WorkspaceAccess access,
            IssuePullRequestService pullRequests,
            IssueEnvironmentService environments,
            IssueTaskActionService taskActions) {
        this.access = access;
        this.pullRequests = pullRequests;
        this.environments = environments;
        this.taskActions = taskActions;
    }

    // ── Pull Requests (5 routes) ─────────────────────────────────────────────

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/pull-requests")
    ResponseEntity<?> listIssuePullRequestSummaries(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issue-prs",
                "",
                ctx -> ResponseEntity.ok(Map.of("pull_requests", pullRequests.listPullRequestSummaries(ctx))));
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/{id}/pull-requests")
    ResponseEntity<?> listPullRequestsForIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issue-prs",
                id,
                ctx -> ResponseEntity.ok(pullRequests.listPullRequestsForIssue(ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/pull-requests")
    ResponseEntity<?> linkIssuePullRequest(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issue-prs",
                id,
                ctx -> ResponseEntity.ok(pullRequests.linkPullRequest(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/api/issues/{id}/pull-requests/{prId}")
    ResponseEntity<?> unlinkIssuePullRequest(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String prId) {
        return invoke(
                request,
                userId,
                "issue-prs",
                id,
                ctx -> ResponseEntity.ok(pullRequests.unlinkPullRequest(request, ctx, id, prId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/api/issues/{id}/pr-auto-complete")
    ResponseEntity<?> setIssuePrAutoComplete(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issue-prs",
                id,
                ctx -> ResponseEntity.ok(pullRequests.setIssuePrAutoComplete(request, ctx, id)));
    }

    // ── Environments (6 routes) ──────────────────────────────────────────────

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/{id}/environments")
    ResponseEntity<?> listIssueEnvironments(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issue-environments",
                id,
                ctx -> ResponseEntity.ok(environments.listIssueEnvironments(request, ctx, id)));
    }

    @PostMapping("/api/issues/{id}/environments/start")
    ResponseEntity<?> startIssueEnvironment(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issue-environments",
                id,
                ctx -> ResponseEntity.status(202).body(environments.startEnvironment(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/environments/{environmentId}/logs")
    ResponseEntity<?> readIssueEnvironmentLogs(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String environmentId) {
        return invoke(
                request,
                userId,
                "issue-environments",
                id,
                ctx -> ResponseEntity.status(202)
                        .body(environments.commandEnvironment(request, ctx, id, environmentId, "logs")));
    }

    @PostMapping("/api/issues/{id}/environments/{environmentId}/restart")
    ResponseEntity<?> restartIssueEnvironment(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String environmentId) {
        return invoke(
                request,
                userId,
                "issue-environments",
                id,
                ctx -> ResponseEntity.status(202)
                        .body(environments.commandEnvironment(request, ctx, id, environmentId, "restart")));
    }

    @PostMapping("/api/issues/{id}/environments/{environmentId}/stop")
    ResponseEntity<?> stopIssueEnvironment(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String environmentId) {
        return invoke(
                request,
                userId,
                "issue-environments",
                id,
                ctx -> ResponseEntity.status(202)
                        .body(environments.commandEnvironment(request, ctx, id, environmentId, "stop")));
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/{id}/environment-commands/{commandId}")
    ResponseEntity<?> getIssueEnvironmentCommand(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String commandId) {
        return invoke(
                request,
                userId,
                "issue-environments",
                id,
                ctx -> ResponseEntity.ok(environments.getEnvironmentCommand(request, ctx, id, commandId)));
    }

    // ── Quick Actions, Rerun, Squad & Issue Tasks (6 routes) ─────────────────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/quick-actions/{quickActionId}/run")
    ResponseEntity<?> runQuickAction(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String quickActionId) {
        return invoke(
                request,
                userId,
                "issues-write",
                id,
                ctx -> ResponseEntity.status(201)
                        .body(taskActions.runQuickAction(request, ctx, id, quickActionId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/rerun")
    ResponseEntity<?> rerunIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "tasks-write",
                id,
                ctx -> ResponseEntity.status(202).body(taskActions.rerunIssue(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/squad-evaluated")
    ResponseEntity<?> recordSquadLeaderEvaluation(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issues-write",
                id,
                ctx -> ResponseEntity.status(201).body(taskActions.recordSquadEvaluated(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/tasks/{taskId}/cancel")
    ResponseEntity<?> cancelIssueTask(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String taskId) {
        return invoke(
                request,
                userId,
                "tasks-write",
                id,
                ctx -> ResponseEntity.ok(taskActions.cancelIssueTask(request, ctx, id, taskId)));
    }

    @PostMapping("/api/issues/{id}/tasks/{taskId}/supplements")
    ResponseEntity<?> createTaskSupplement(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String taskId) {
        return invoke(request, userId, "tasks-write", id, ctx -> {
            var res = taskActions.createTaskSupplement(request, ctx, id, taskId);
            return ResponseEntity.status(res.httpStatus()).body(res.comment());
        });
    }

    @PostMapping("/api/issues/{id}/tasks/{taskId}/supplements/{commentId}/retry")
    ResponseEntity<?> retryTaskSupplement(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @PathVariable String taskId,
            @PathVariable String commentId) {
        return invoke(
                request,
                userId,
                "tasks-write",
                id,
                ctx -> ResponseEntity.ok(
                        taskActions.retryTaskSupplement(request, ctx, id, taskId, commentId)));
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
