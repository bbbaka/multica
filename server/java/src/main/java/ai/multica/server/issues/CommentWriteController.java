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
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

/**
 * Group 1 REST controller: comment update, leaf/tombstone deletion, and human-only sub-issue
 * source context preview & creation (5 routes).
 */
@RestController
class CommentWriteController {
    private final WorkspaceAccess access;
    private final CommentWriteService commentWrites;
    private final SourceContextService sourceContexts;

    CommentWriteController(
            WorkspaceAccess access,
            CommentWriteService commentWrites,
            SourceContextService sourceContexts) {
        this.access = access;
        this.commentWrites = commentWrites;
        this.sourceContexts = sourceContexts;
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping({"/api/comments/{commentId}", "/api/comments/{commentId}/"})
    ResponseEntity<?> updateComment(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String commentId) {
        return invoke(
                request,
                userId,
                "guest-comments-update",
                commentId,
                ctx -> ResponseEntity.ok(commentWrites.updateComment(request, ctx, commentId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({"/api/comments/{commentId}", "/api/comments/{commentId}/"})
    ResponseEntity<?> deleteComment(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String commentId) {
        return invoke(request, userId, "guest-comments-delete", commentId, ctx -> {
            commentWrites.deleteComment(request, ctx, commentId);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/api/comments/{commentId}/keep-replies")
    ResponseEntity<?> deleteCommentKeepReplies(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String commentId) {
        return invoke(request, userId, "guest-comments-delete", commentId, ctx -> {
            commentWrites.deleteComment(request, ctx, commentId);
            return ResponseEntity.noContent().build();
        });
    }

    @GetMapping("/api/comments/{commentId}/sub-issue-preview")
    ResponseEntity<?> previewCommentSubIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String commentId) {
        return invoke(
                request,
                userId,
                "comments-write",
                commentId,
                ctx -> ResponseEntity.ok(sourceContexts.previewSubIssue(ctx, commentId)));
    }

    @PostMapping("/api/comments/{commentId}/sub-issues")
    ResponseEntity<?> createCommentSubIssue(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String commentId) {
        return invoke(request, userId, "comments-write", commentId, ctx -> {
            var res = sourceContexts.createSubIssue(request, ctx, commentId);
            return ResponseEntity.status(res.httpStatus()).body(res.body());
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
