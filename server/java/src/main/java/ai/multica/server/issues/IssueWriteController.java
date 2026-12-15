package ai.multica.server.issues;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Group 2 REST controller: issue CRUD, batch-update, batch-delete, quick-create, trigger previews,
 * move, collab ticket, description edits, comment creation, and workflow handoff preview (13 routes).
 */
@RestController
class IssueWriteController {
    private final WorkspaceAccess access;
    private final IssueWriteService issueWrites;
    private final CommentWriteService commentWrites;
    private final CommentTriggerService commentTriggers;
    private final IssueDomainProjection projection;
    private final IssueWorkflowSupport workflows;

    IssueWriteController(
            WorkspaceAccess access,
            IssueWriteService issueWrites,
            CommentWriteService commentWrites,
            CommentTriggerService commentTriggers,
            IssueDomainProjection projection,
            IssueWorkflowSupport workflows) {
        this.access = access;
        this.issueWrites = issueWrites;
        this.commentWrites = commentWrites;
        this.commentTriggers = commentTriggers;
        this.projection = projection;
        this.workflows = workflows;
    }

    private record PreviewIssueTriggerInput(
            String status, String assigneeType, String assigneeId, String projectId) {}

    private record PreviewCommentTriggerInput(
            String content, String parentId, String editingCommentId) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"/api/issues", "/api/issues/"})
    ResponseEntity<?> createIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issues-write",
                "",
                ctx -> ResponseEntity.status(201).body(issueWrites.createIssue(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping({"/api/issues/{id}", "/api/issues/{id}/"})
    ResponseEntity<?> updateIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issues-write",
                id,
                ctx -> ResponseEntity.ok(issueWrites.updateIssue(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({"/api/issues/{id}", "/api/issues/{id}/"})
    ResponseEntity<?> deleteIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(request, userId, "issues-write", id, ctx -> {
            issueWrites.deleteIssue(request, ctx, id);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/batch-update")
    ResponseEntity<?> batchUpdateIssues(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issues-write",
                "",
                ctx -> ResponseEntity.ok(issueWrites.batchUpdateIssues(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/batch-delete")
    ResponseEntity<?> batchDeleteIssues(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issues-write",
                "",
                ctx -> ResponseEntity.ok(issueWrites.batchDeleteIssues(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/quick-create")
    ResponseEntity<?> quickCreateIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(
                request,
                userId,
                "issues-write",
                "",
                ctx -> ResponseEntity.status(202).body(issueWrites.quickCreateIssue(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/preview-trigger")
    ResponseEntity<?> previewIssueTrigger(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "issues-write", "", ctx -> {
            PreviewIssueTriggerInput in = IssueJsonSupport.readBody(
                    request, 16_384, PreviewIssueTriggerInput.class);
            return ResponseEntity.ok(commentTriggers.previewIssueTrigger(
                    request, ctx, in.status(), in.assigneeType(), in.assigneeId(), in.projectId()));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/move")
    ResponseEntity<?> moveIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issues-write",
                id,
                ctx -> ResponseEntity.ok(issueWrites.moveIssue(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/collab-ticket")
    ResponseEntity<?> createIssueCollabTicket(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issues-write",
                id,
                ctx -> ResponseEntity.ok(issueWrites.createCollabTicket(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/description/edits")
    ResponseEntity<?> editIssueDescription(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(
                request,
                userId,
                "issues-write",
                id,
                ctx -> ResponseEntity.ok(issueWrites.editIssueDescription(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/comments")
    ResponseEntity<?> createComment(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(request, userId, "guest-comments-create", id, ctx -> {
            var res = commentWrites.createComment(request, ctx, id, null);
            return ResponseEntity.status(res.httpStatus()).body(res.comment());
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/{id}/comments/trigger-preview")
    ResponseEntity<?> previewCommentTriggers(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id) {
        return invoke(request, userId, "comments-write", id, ctx -> {
            IssueRow issue = projection.loadIssueOrThrow(ctx, id);
            PreviewCommentTriggerInput in = IssueJsonSupport.readBody(
                    request, IssueApiException.COMMENT_BODY_MAX_BYTES, PreviewCommentTriggerInput.class);
            UUID editingId = in.editingCommentId() == null ? null
                    : IssueJsonSupport.parseUuidOrBadRequest(in.editingCommentId(), "editing_comment_id");
            UUID parentId = in.parentId() == null ? null : IssueJsonSupport.parseUuidOrBadRequest(in.parentId(), "parent_id");
            return ResponseEntity.ok(commentTriggers.previewCommentTriggers(
                    request, ctx, issue, in.content(), parentId, editingId));
        });
    }

    @TaskPermission(TaskPermission.Mode.READ)
    @GetMapping("/api/issues/{id}/workflow-handoff")
    ResponseEntity<?> previewWorkflowHandoff(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String id,
            @RequestParam(name = "status", required = false) String status,
            @RequestParam(name = "project_id", required = false) String projectId) {
        return invoke(request, userId, "issues-write", id, ctx -> {
            IssueRow issue = projection.loadIssueOrThrow(ctx, id);
            return ResponseEntity.ok(workflows.previewWorkflowHandoff(ctx, issue, status, projectId));
        });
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
