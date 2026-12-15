package ai.multica.server.attachments;

import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.auth.TaskPermission;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP controller exposing all 10 attachment, avatar, and file upload endpoints.
 */
@RestController
public class AttachmentController {
    private final AttachmentService attachments;

    public AttachmentController(AttachmentService attachments) {
        this.attachments = attachments;
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/upload-file")
    public ResponseEntity<?> uploadFile(HttpServletRequest request) {
        return attachments.uploadFile(request);
    }

    @TaskPermission
    @GetMapping("/api/attachments/{id}")
    public ResponseEntity<?> getAttachment(HttpServletRequest request, @PathVariable String id) {
        return attachments.getAttachment(request, id);
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/api/attachments/{id}")
    public ResponseEntity<?> deleteAttachment(HttpServletRequest request, @PathVariable String id) {
        return attachments.deleteAttachment(request, id);
    }

    @TaskPermission
    @GetMapping("/api/attachments/{id}/download")
    public void downloadAttachment(
            HttpServletRequest request, HttpServletResponse response, @PathVariable String id) throws IOException {
        attachments.downloadAttachment(request, response, id);
    }

    @NoSessionRequired
    @GetMapping("/api/attachments/{id}/signed-download")
    public void downloadWithCapability(
            HttpServletRequest request, HttpServletResponse response, @PathVariable String id) throws IOException {
        attachments.downloadWithCapability(request, response, id);
    }

    @TaskPermission
    @GetMapping("/api/attachments/{id}/download-metadata")
    public ResponseEntity<?> getDownloadMetadata(HttpServletRequest request, @PathVariable String id) {
        return attachments.getDownloadMetadata(request, id);
    }

    @TaskPermission
    @GetMapping("/api/attachments/{id}/content")
    public ResponseEntity<?> getAttachmentContent(HttpServletRequest request, @PathVariable String id) {
        return attachments.getAttachmentContent(request, id);
    }

    @TaskPermission
    @GetMapping("/api/attachments/{id}/original")
    public void getAttachmentOriginal(
            HttpServletRequest request, HttpServletResponse response, @PathVariable String id) throws IOException {
        attachments.getAttachmentOriginal(request, response, id);
    }

    @TaskPermission
    @GetMapping("/api/attachments/{id}/thumbnail")
    public void getAttachmentThumbnail(
            HttpServletRequest request, HttpServletResponse response, @PathVariable String id) throws IOException {
        attachments.getAttachmentThumbnail(request, response, id);
    }

    @NoSessionRequired
    @GetMapping("/api/avatars/{sig}/{*key}")
    public void serveAvatar(
            HttpServletRequest request,
            HttpServletResponse response,
            @PathVariable String sig,
            @PathVariable(required = false) String key)
            throws IOException {
        attachments.serveAvatar(request, response, sig, key);
    }
}
