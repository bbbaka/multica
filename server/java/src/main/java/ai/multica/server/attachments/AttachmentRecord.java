package ai.multica.server.attachments;

import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.UUID;

/**
 * Database row projections and JSON wire payloads for attachment endpoints and realtime events.
 */
record AttachmentRecord(
        UUID id,
        UUID workspaceId,
        UUID issueId,
        UUID commentId,
        UUID chatSessionId,
        UUID chatMessageId,
        UUID taskId,
        UUID sourceContextId,
        String uploaderType,
        UUID uploaderId,
        String filename,
        String url,
        String contentType,
        long sizeBytes,
        Timestamp createdAt,
        Integer width,
        Integer height) {

    boolean isBound() {
        return issueId != null
                || commentId != null
                || chatSessionId != null
                || chatMessageId != null
                || taskId != null;
    }

    static AttachmentRecord read(ResultSet rs, int rowNum) throws SQLException {
        return new AttachmentRecord(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("issue_id", UUID.class),
                rs.getObject("comment_id", UUID.class),
                rs.getObject("chat_session_id", UUID.class),
                rs.getObject("chat_message_id", UUID.class),
                rs.getObject("task_id", UUID.class),
                rs.getObject("source_context_id", UUID.class),
                rs.getString("uploader_type"),
                rs.getObject("uploader_id", UUID.class),
                rs.getString("filename"),
                rs.getString("url"),
                rs.getString("content_type"),
                rs.getLong("size_bytes"),
                rs.getTimestamp("created_at"),
                rs.getObject("width", Integer.class),
                rs.getObject("height", Integer.class));
    }

    record CreateResult(AttachmentRecord attachment, long issueRevision, long commentRevision) {
        static CreateResult read(ResultSet rs, int rowNum) throws SQLException {
            return new CreateResult(
                    AttachmentRecord.read(rs, rowNum),
                    rs.getLong("issue_revision"),
                    rs.getLong("comment_revision"));
        }
    }

    record DeleteResult(boolean changed, long issueRevision, long commentRevision) {
        static DeleteResult read(ResultSet rs, int rowNum) throws SQLException {
            return new DeleteResult(
                    rs.getBoolean("changed"),
                    rs.getLong("issue_revision"),
                    rs.getLong("comment_revision"));
        }
    }

    record AttachmentResponse(
            String id,
            String workspaceId,
            String issueId,
            String commentId,
            String chatSessionId,
            String chatMessageId,
            String uploaderType,
            String uploaderId,
            String filename,
            String url,
            String downloadUrl,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String attachmentDownloadUrl,
            String markdownUrl,
            String contentType,
            long sizeBytes,
            String createdAt,
            @JsonInclude(JsonInclude.Include.NON_NULL) Integer width,
            @JsonInclude(JsonInclude.Include.NON_NULL) Integer height,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String thumbnailUrl) {

        AttachmentResponse withDownloadUrls(String nextDownloadUrl, String nextAttachmentDownloadUrl) {
            return new AttachmentResponse(
                    id,
                    workspaceId,
                    issueId,
                    commentId,
                    chatSessionId,
                    chatMessageId,
                    uploaderType,
                    uploaderId,
                    filename,
                    url,
                    nextDownloadUrl,
                    nextAttachmentDownloadUrl != null && !nextAttachmentDownloadUrl.isEmpty()
                            ? nextAttachmentDownloadUrl
                            : null,
                    markdownUrl,
                    contentType,
                    sizeBytes,
                    createdAt,
                    width,
                    height,
                    thumbnailUrl);
        }
    }

    record SimpleUploadResponse(String id, String url, String filename) {}

    record CommentReactionPayload(
            UUID id,
            UUID commentId,
            String actorType,
            UUID actorId,
            String emoji,
            String createdAt) {}

    record CommentUpdatedPayload(
            UUID id,
            UUID issueId,
            String authorType,
            UUID authorId,
            String content,
            String type,
            UUID parentId,
            String createdAt,
            String updatedAt,
            long revision,
            String resolvedAt,
            String resolvedByType,
            UUID resolvedById,
            String pinnedAt,
            String pinnedByType,
            UUID pinnedById,
            @JsonInclude(JsonInclude.Include.NON_NULL) UUID sourceTaskId,
            @JsonInclude(JsonInclude.Include.NON_NULL) String deletedAt,
            @JsonInclude(JsonInclude.Include.NON_NULL) UUID quickActionId,
            @JsonInclude(JsonInclude.Include.NON_NULL) String actorSource,
            @JsonInclude(JsonInclude.Include.NON_NULL) String actorSourceLabel,
            List<CommentReactionPayload> reactions,
            List<AttachmentResponse> attachments) {

        record RawComment(
                UUID id,
                UUID workspaceId,
                UUID issueId,
                String authorType,
                UUID authorId,
                String content,
                String type,
                UUID parentId,
                String createdAt,
                String updatedAt,
                long revision,
                String resolvedAt,
                String resolvedByType,
                UUID resolvedById,
                String pinnedAt,
                String pinnedByType,
                UUID pinnedById,
                UUID sourceTaskId,
                String deletedAt,
                UUID quickActionId,
                String actorSource,
                String actorSourceLabel) {

            static RawComment read(ResultSet rs, int rowNum) throws SQLException {
                String deleted = ReadContext.timestamp(rs.getTimestamp("deleted_at"));
                return new RawComment(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getString("author_type"),
                        rs.getObject("author_id", UUID.class),
                        deleted == null ? rs.getString("content") : "",
                        rs.getString("type"),
                        rs.getObject("parent_id", UUID.class),
                        ReadContext.timestamp(rs.getTimestamp("created_at")),
                        ReadContext.timestamp(rs.getTimestamp("updated_at")),
                        rs.getLong("revision"),
                        ReadContext.timestamp(rs.getTimestamp("resolved_at")),
                        rs.getString("resolved_by_type"),
                        rs.getObject("resolved_by_id", UUID.class),
                        ReadContext.timestamp(rs.getTimestamp("pinned_at")),
                        rs.getString("pinned_by_type"),
                        rs.getObject("pinned_by_id", UUID.class),
                        rs.getObject("source_task_id", UUID.class),
                        deleted,
                        rs.getObject("quick_action_id", UUID.class),
                        rs.getString("actor_source"),
                        rs.getString("actor_source_label"));
            }

            CommentUpdatedPayload toPayload(
                    List<CommentReactionPayload> reactions, List<AttachmentResponse> attachments) {
                return new CommentUpdatedPayload(
                        id,
                        issueId,
                        authorType,
                        authorId,
                        content,
                        type,
                        parentId,
                        createdAt,
                        updatedAt,
                        revision,
                        resolvedAt,
                        resolvedByType,
                        resolvedById,
                        pinnedAt,
                        pinnedByType,
                        pinnedById,
                        sourceTaskId,
                        deletedAt,
                        quickActionId,
                        actorSource,
                        actorSourceLabel,
                        reactions == null ? List.of() : reactions,
                        attachments == null ? List.of() : attachments);
            }
        }
    }
}
