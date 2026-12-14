package ai.multica.server.reads;

import static ai.multica.server.reads.DocumentMutationAccess.SQL;
import static ai.multica.server.reads.DocumentMutationAccess.parse;

import ai.multica.server.reads.DocumentMutationAccess.Failure;
import jakarta.servlet.http.HttpServletRequest;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/docs/{id}/comments/{commentId}")
class DocumentMutationComments {
    private static final String GET = SQL.statement("GetDocComment");
    private static final String RESOLVE = SQL.statement("SetDocCommentResolution");
    private final DocumentMutationAccess access;

    DocumentMutationComments(DocumentMutationAccess access) {
        this.access = access;
    }

    @PostMapping("/resolve")
    ResponseEntity<?> resolve(HttpServletRequest request, @PathVariable String id, @PathVariable String commentId) {
        return update(request, id, commentId, true);
    }

    @PostMapping("/reopen")
    ResponseEntity<?> reopen(HttpServletRequest request, @PathVariable String id, @PathVariable String commentId) {
        return update(request, id, commentId, false);
    }

    private ResponseEntity<?> update(HttpServletRequest request, String id, String commentId, boolean resolve) {
        return access.write(request, id, "failed to update comment", author -> {
            var doc = access.lockDoc(author, parse(id, "doc id"));
            UUID key = parse(commentId, "comment id");
            var comment = access.scoped(GET, author).param("doc_id", doc.id()).param("id", key)
                    .query(DocumentHistory::comment).optional().orElseThrow(() -> new Failure(404, "comment not found"));
            if (comment.parentId() != null) {
                throw new Failure("only a discussion's first comment can be resolved");
            }
            var updated = access.scoped(RESOLVE, author).param("doc_id", doc.id()).param("id", key)
                    .param("resolved_at", resolve ? OffsetDateTime.now() : null)
                    .param("resolved_by_type", resolve ? author.type() : null)
                    .param("resolved_by_id", resolve ? author.id() : null).query(DocumentHistory::comment).single();
            access.publish(author, "doc_comment:changed", doc.visibility(), doc.ownerId(),
                    Map.of("doc_id", doc.id(), "comment_id", key));
            return ResponseEntity.ok(updated);
        });
    }
}
