package ai.multica.server.workspaces;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;

/**
 * Shared request/response models, ResultSet mappers, and HTTP failure carrier for workspace,
 * document, account-deletion, theme-store, feedback, and client-usage endpoints.
 */
final class WorkspaceModels {
    private WorkspaceModels() {}

    static final class HttpFailure extends RuntimeException {
        private final ResponseEntity<?> response;

        HttpFailure(ResponseEntity<?> response) {
            super(String.valueOf(response.getStatusCode().value()), null, false, false);
            this.response = response;
        }

        ResponseEntity<?> response() {
            return response;
        }

        static HttpFailure error(int status, String message) {
            return new HttpFailure(ResponseEntity.status(status).body(Map.of("error", message)));
        }

        static HttpFailure coded(int status, String message, String code) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("error", message);
            body.put("code", code);
            return new HttpFailure(ResponseEntity.status(status).body(body));
        }

        static HttpFailure custom(int status, Map<String, ?> body) {
            return new HttpFailure(ResponseEntity.status(status).body(body));
        }
    }

    record WorkspaceView(
            UUID id,
            String name,
            String slug,
            String description,
            String context,
            JsonNode settings,
            JsonNode repos,
            String avatarUrl,
            String issuePrefix,
            String createdAt,
            String updatedAt) {

        static WorkspaceView map(ResultSet rs, ObjectMapper mapper, AvatarUrls avatars) throws SQLException {
            Instant expiry = Instant.now().plusSeconds(12L * 3600L);
            return new WorkspaceView(
                    rs.getObject("id", UUID.class),
                    rs.getString("name"),
                    rs.getString("slug"),
                    rs.getString("description"),
                    rs.getString("context"),
                    parseJsonObject(rs.getString("settings"), mapper),
                    parseJsonArray(rs.getString("repos"), mapper),
                    avatars.resolve(rs.getString("avatar_url")),
                    rs.getString("issue_prefix"),
                    iso(rs.getTimestamp("created_at")),
                    iso(rs.getTimestamp("updated_at")));
        }
    }

    record MemberView(
            UUID id,
            UUID workspaceId,
            UUID userId,
            String role,
            String createdAt) {

        static MemberView map(ResultSet rs) throws SQLException {
            return new MemberView(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("user_id", UUID.class),
                    rs.getString("role"),
                    iso(rs.getTimestamp("created_at")));
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record MemberWithUserView(
            UUID id,
            UUID workspaceId,
            UUID userId,
            String role,
            String createdAt,
            String name,
            String email,
            String avatarUrl,
            List<UUID> projectIds) {

        static MemberWithUserView map(
                ResultSet rs, AvatarUrls avatars, List<UUID> guestProjects) throws SQLException {
            String role = rs.getString("role");
            List<UUID> projects = "guest".equals(role)
                    ? (guestProjects != null ? List.copyOf(guestProjects) : List.of())
                    : null;
            return new MemberWithUserView(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("user_id", UUID.class),
                    role,
                    iso(rs.getTimestamp("created_at")),
                    rs.getString("user_name"),
                    rs.getString("user_email"),
                    avatars.resolve(rs.getString("user_avatar_url")),
                    projects);
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record InvitationView(
            UUID id,
            UUID workspaceId,
            UUID inviterId,
            String inviteeEmail,
            UUID inviteeUserId,
            String role,
            List<UUID> projectIds,
            String status,
            String createdAt,
            String updatedAt,
            String expiresAt,
            String inviterName,
            String inviterEmail,
            String workspaceName) {

        InvitationView withoutProjectIds() {
            return new InvitationView(
                    id,
                    workspaceId,
                    inviterId,
                    inviteeEmail,
                    inviteeUserId,
                    role,
                    null,
                    status,
                    createdAt,
                    updatedAt,
                    expiresAt,
                    inviterName,
                    inviterEmail,
                    workspaceName);
        }

        static InvitationView map(
                ResultSet rs,
                String inviterName,
                String inviterEmail,
                String workspaceName,
                boolean includeGuestProjects)
                throws SQLException {
            String role = rs.getString("role");
            List<UUID> projects = null;
            if (includeGuestProjects && "guest".equals(role)) {
                projects = readUuidArray(rs.getArray("project_ids"));
            }
            return new InvitationView(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("inviter_id", UUID.class),
                    rs.getString("invitee_email"),
                    rs.getObject("invitee_user_id", UUID.class),
                    role,
                    projects,
                    rs.getString("status"),
                    iso(rs.getTimestamp("created_at")),
                    iso(rs.getTimestamp("updated_at")),
                    iso(rs.getTimestamp("expires_at")),
                    inviterName,
                    inviterEmail,
                    workspaceName);
        }
    }

    record DocView(
            UUID id,
            UUID workspaceId,
            UUID folderId,
            String title,
            Double position,
            long revision,
            int versionCount,
            String visibility,
            UUID ownerId,
            String createdByType,
            UUID createdById,
            String updatedByType,
            UUID updatedById,
            String createdAt,
            String updatedAt) {

        static DocView map(ResultSet rs) throws SQLException {
            return new DocView(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("folder_id", UUID.class),
                    rs.getString("title"),
                    rs.getObject("position", Double.class),
                    rs.getLong("revision"),
                    rs.getInt("version_count"),
                    rs.getString("visibility"),
                    rs.getObject("owner_id", UUID.class),
                    rs.getString("created_by_type"),
                    rs.getObject("created_by_id", UUID.class),
                    rs.getString("updated_by_type"),
                    rs.getObject("updated_by_id", UUID.class),
                    iso(rs.getTimestamp("created_at")),
                    iso(rs.getTimestamp("updated_at")));
        }
    }

    record DocFolderView(
            UUID id,
            UUID workspaceId,
            UUID parentId,
            String title,
            Double position,
            String visibility,
            UUID ownerId,
            String createdByType,
            UUID createdById,
            String createdAt,
            String updatedAt) {

        static DocFolderView map(ResultSet rs) throws SQLException {
            return new DocFolderView(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("parent_id", UUID.class),
                    rs.getString("title"),
                    rs.getObject("position", Double.class),
                    rs.getString("visibility"),
                    rs.getObject("owner_id", UUID.class),
                    rs.getString("created_by_type"),
                    rs.getObject("created_by_id", UUID.class),
                    iso(rs.getTimestamp("created_at")),
                    iso(rs.getTimestamp("updated_at")));
        }
    }

    record DocCommentView(
            UUID id,
            UUID docId,
            UUID parentId,
            String authorType,
            UUID authorId,
            String content,
            String anchorQuote,
            String anchorPrefix,
            String anchorSuffix,
            String resolvedAt,
            String resolvedByType,
            UUID resolvedById,
            String createdAt,
            String updatedAt) {

        static DocCommentView map(ResultSet rs) throws SQLException {
            return new DocCommentView(
                    rs.getObject("id", UUID.class),
                    rs.getObject("doc_id", UUID.class),
                    rs.getObject("parent_id", UUID.class),
                    rs.getString("author_type"),
                    rs.getObject("author_id", UUID.class),
                    rs.getString("content"),
                    rs.getString("anchor_quote"),
                    rs.getString("anchor_prefix"),
                    rs.getString("anchor_suffix"),
                    iso(rs.getTimestamp("resolved_at")),
                    rs.getString("resolved_by_type"),
                    rs.getObject("resolved_by_id", UUID.class),
                    iso(rs.getTimestamp("created_at")),
                    iso(rs.getTimestamp("updated_at")));
        }
    }

    static String iso(Timestamp ts) {
        return ReadContext.timestamp(ts);
    }

    static ObjectNode parseJsonObject(String raw, ObjectMapper mapper) {
        if (raw != null && !raw.isBlank()) {
            try {
                JsonNode parsed = mapper.readTree(raw);
                if (parsed != null && parsed.isObject()) {
                    return (ObjectNode) parsed;
                }
            } catch (Exception ignored) {
                // Fall back to empty object if legacy value is malformed.
            }
        }
        return mapper.createObjectNode();
    }

    static ArrayNode parseJsonArray(String raw, ObjectMapper mapper) {
        if (raw != null && !raw.isBlank()) {
            try {
                JsonNode parsed = mapper.readTree(raw);
                if (parsed != null && parsed.isArray()) {
                    return (ArrayNode) parsed;
                }
            } catch (Exception ignored) {
                // Fall back to empty array if legacy value is malformed.
            }
        }
        return mapper.createArrayNode();
    }

    static List<UUID> readUuidArray(Array sqlArray) throws SQLException {
        if (sqlArray == null) {
            return List.of();
        }
        Object raw = sqlArray.getArray();
        if (raw == null) {
            return List.of();
        }
        List<UUID> result = new ArrayList<>();
        if (raw instanceof UUID[] uuids) {
            for (UUID u : uuids) {
                if (u != null) {
                    result.add(u);
                }
            }
        } else if (raw instanceof Object[] objs) {
            for (Object obj : objs) {
                if (obj instanceof UUID u) {
                    result.add(u);
                } else if (obj != null) {
                    result.add(UUID.fromString(obj.toString()));
                }
            }
        }
        return List.copyOf(result);
    }

    static UUID parseUuidOrBadRequest(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            throw HttpFailure.error(400, "invalid " + fieldName);
        }
        try {
            return UUID.fromString(raw.strip());
        } catch (IllegalArgumentException e) {
            throw HttpFailure.error(400, "invalid " + fieldName);
        }
    }
}
