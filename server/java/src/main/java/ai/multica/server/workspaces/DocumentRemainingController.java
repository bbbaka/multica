package ai.multica.server.workspaces;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.WorkspaceAccess;
import ai.multica.server.workspaces.DocumentRemainingService.CreateDocCommentRequest;
import ai.multica.server.workspaces.DocumentRemainingService.MoveDocFolderRequest;
import ai.multica.server.workspaces.DocumentRemainingService.MoveDocRequest;
import ai.multica.server.workspaces.WorkspaceModels.DocCommentView;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller for the 5 remaining document, doc-folder, and doc-comment mutation routes
 * (Routes 17–21).
 */
@RestController
@RequestMapping("/api")
class DocumentRemainingController {
    private static final int MOVE_BODY_LIMIT = 4096;
    private static final int COMMENT_BODY_LIMIT = 256 << 10;

    private final WorkspaceAccess access;
    private final DocumentRemainingService docs;

    DocumentRemainingController(WorkspaceAccess access, DocumentRemainingService docs) {
        this.access = access;
        this.docs = docs;
    }

    // Route 17: DELETE /api/docs/{id} & /api/docs/{id}/
    @DeleteMapping({"/docs/{id}", "/docs/{id}/"})
    ResponseEntity<?> deleteDoc(HttpServletRequest request, @PathVariable String id) {
        UUID docId = WorkspaceModels.parseUuidOrBadRequest(id, "doc id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "document-mutation", id, ctx -> {
            docs.deleteDoc(ctx, request, docId);
            return ResponseEntity.noContent().build();
        });
    }

    // Route 18: POST /api/docs/{id}/move
    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping({"/docs/{id}/move", "/docs/{id}/move/"})
    ResponseEntity<?> moveDoc(HttpServletRequest request, @PathVariable String id) {
        UUID docId = WorkspaceModels.parseUuidOrBadRequest(id, "doc id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "document-mutation", id, ctx -> {
            MoveDocRequest req = readBody(request, MOVE_BODY_LIMIT, MoveDocRequest.class);
            return ResponseEntity.ok(docs.moveDoc(ctx, request, docId, req));
        });
    }

    // Route 19: POST /api/doc-folders/{id}/move
    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping({"/doc-folders/{id}/move", "/doc-folders/{id}/move/"})
    ResponseEntity<?> moveDocFolder(HttpServletRequest request, @PathVariable String id) {
        UUID folderId = WorkspaceModels.parseUuidOrBadRequest(id, "folder id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "document-mutation", id, ctx -> {
            MoveDocFolderRequest req = readBody(request, MOVE_BODY_LIMIT, MoveDocFolderRequest.class);
            return ResponseEntity.ok(docs.moveDocFolder(ctx, request, folderId, req));
        });
    }

    // Route 20: POST /api/docs/{id}/comments & /api/docs/{id}/comments/
    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping({"/docs/{id}/comments", "/docs/{id}/comments/"})
    ResponseEntity<?> createDocComment(HttpServletRequest request, @PathVariable String id) {
        UUID docId = WorkspaceModels.parseUuidOrBadRequest(id, "doc id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "document-mutation", id, ctx -> {
            CreateDocCommentRequest req = readBody(request, COMMENT_BODY_LIMIT, CreateDocCommentRequest.class);
            DocCommentView created = docs.createDocComment(ctx, request, docId, req);
            return ResponseEntity.status(201).body(created);
        });
    }

    // Route 21: DELETE /api/docs/{id}/comments/{docCommentId}
    @DeleteMapping({"/docs/{id}/comments/{docCommentId}", "/docs/{id}/comments/{docCommentId}/"})
    ResponseEntity<?> deleteDocComment(
            HttpServletRequest request, @PathVariable String id, @PathVariable String docCommentId) {
        UUID docId = WorkspaceModels.parseUuidOrBadRequest(id, "doc id");
        UUID commentId = WorkspaceModels.parseUuidOrBadRequest(docCommentId, "comment id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "document-mutation", id, ctx -> {
            docs.deleteDocComment(ctx, request, docId, commentId);
            return ResponseEntity.noContent().build();
        });
    }

    @ExceptionHandler(HttpFailure.class)
    ResponseEntity<?> handleHttpFailure(HttpFailure failure) {
        return failure.response();
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<?> handleDataAccess(DataAccessException e) {
        return ResponseEntity.internalServerError().body(Map.of("error", "document operation failed"));
    }

    private static <T> T readBody(HttpServletRequest request, int limit, Class<T> schema) {
        try {
            T parsed = RequestJson.read(request, limit, schema);
            return parsed != null ? parsed : RequestJson.reader(schema).readValue("{}");
        } catch (IOException e) {
            throw HttpFailure.error(400, "invalid request body");
        }
    }
}
