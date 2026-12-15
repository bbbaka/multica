package ai.multica.server.issues;

import static java.util.stream.Collectors.groupingBy;

import ai.multica.server.GoDuration;
import ai.multica.server.auth.CloudFrontCookies;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

/**
 * Projects {@code attachment} rows to wire-compatible JSON objects (matching
 * {@code IssueDetailsAttachments.File} in {@code reads}).
 */
@Service
class AttachmentProjection {
    private static final SqlcQueries FILES = SqlcQueries.load("attachment.sql");
    private static final String BY_ISSUE = FILES.statement("ListAttachmentsByIssue", "issue_id", "workspace_id");
    private static final String BY_COMMENTS =
            FILES.statement("ListAttachmentsByCommentIDs", "comment_ids", "workspace_id");
    private static final Pattern STABLE = Pattern.compile("(?U)(?:^|,)\\s*stable_attachment_urls\\s*(?:,|$)");
    private static final Set<String> SIGNATURE_PARAMS =
            Set.of("Signature", "X-Amz-Signature", "Key-Pair-Id", "Expires", "X-Amz-Expires");

    private final JdbcClient jdbc;
    private final CloudFrontCookies signer;
    private final boolean local;
    private final boolean cdn;
    private final boolean signing;
    private final String base;
    private final Duration ttl;

    AttachmentProjection(JdbcClient jdbc, CloudFrontCookies signer, Environment env) {
        this.jdbc = jdbc;
        this.signer = signer;
        this.local = env.getProperty("S3_BUCKET", "").isEmpty();
        this.cdn = !env.getProperty("CLOUDFRONT_DOMAIN", "").isEmpty();
        this.signing = !env.getProperty("CLOUDFRONT_KEY_PAIR_ID", "").isEmpty();
        this.base = env.getProperty("MULTICA_PUBLIC_URL", "").strip().replaceFirst("/+$", "");
        this.ttl = lifetime(env.getProperty("ATTACHMENT_DOWNLOAD_URL_TTL", ""));
    }

    record AttachmentView(
            UUID id,
            UUID workspaceId,
            UUID issueId,
            UUID commentId,
            UUID chatSessionId,
            UUID chatMessageId,
            String uploaderType,
            UUID uploaderId,
            String filename,
            String url,
            String downloadUrl,
            String markdownUrl,
            String contentType,
            long sizeBytes,
            String createdAt,
            @JsonInclude(JsonInclude.Include.NON_NULL) Integer width,
            @JsonInclude(JsonInclude.Include.NON_NULL) Integer height,
            @JsonInclude(JsonInclude.Include.NON_NULL) String thumbnailUrl) {}

    List<AttachmentView> byIssue(UUID workspaceId, UUID issueId, HttpServletRequest request) {
        String capabilities = request == null ? null : request.getHeader("X-Client-Capabilities");
        try {
            return readFiles(
                    jdbc.sql(BY_ISSUE).param("workspace_id", workspaceId).param("issue_id", issueId),
                    capabilities);
        } catch (DataAccessException e) {
            return List.of();
        }
    }

    List<AttachmentView> byComment(UUID workspaceId, UUID commentId, HttpServletRequest request) {
        if (commentId == null) {
            return List.of();
        }
        return byComments(workspaceId, List.of(commentId), request).getOrDefault(commentId, List.of());
    }

    Map<UUID, List<AttachmentView>> byComments(UUID workspaceId, List<UUID> commentIds, HttpServletRequest request) {
        if (commentIds == null || commentIds.isEmpty()) {
            return Map.of();
        }
        String capabilities = request == null ? null : request.getHeader("X-Client-Capabilities");
        try {
            var stmt = jdbc.sql(BY_COMMENTS)
                    .param("workspace_id", workspaceId)
                    .param("comment_ids", new SqlArrayValue("uuid", commentIds.toArray()));
            return readFiles(stmt, capabilities).stream()
                    .filter(a -> a.commentId() != null)
                    .collect(groupingBy(AttachmentView::commentId));
        } catch (DataAccessException e) {
            return Map.of();
        }
    }

    private List<AttachmentView> readFiles(JdbcClient.StatementSpec stmt, String capabilities) {
        boolean stable = capabilities != null && STABLE.matcher(capabilities).find();
        return stmt.query((rs, n) -> {
                    UUID id = rs.getObject("id", UUID.class);
                    String path = "/api/attachments/" + id;
                    String raw = rs.getString("url");
                    String download = downloadUrl(raw, path + "/download", stable);
                    String markdown = !local && cdn && !signing && durable(raw) ? raw : base + path + "/download";
                    String type = rs.getString("content_type");
                    long size = rs.getLong("size_bytes");
                    Integer width = rs.getObject("width", Integer.class);
                    Integer height = rs.getObject("height", Integer.class);
                    if (width == null || height == null) {
                        width = null;
                        height = null;
                    }
                    return new AttachmentView(
                            id,
                            rs.getObject("workspace_id", UUID.class),
                            rs.getObject("issue_id", UUID.class),
                            rs.getObject("comment_id", UUID.class),
                            rs.getObject("chat_session_id", UUID.class),
                            rs.getObject("chat_message_id", UUID.class),
                            rs.getString("uploader_type"),
                            rs.getObject("uploader_id", UUID.class),
                            rs.getString("filename"),
                            local ? markdown : raw,
                            download,
                            markdown,
                            type,
                            size,
                            ReadContext.timestamp(rs.getTimestamp("created_at")),
                            width,
                            height,
                            thumbnail(raw, type, size, width, height) ? path + "/thumbnail" : null);
                })
                .list();
    }

    private String downloadUrl(String raw, String path, boolean stable) {
        if (!signing) {
            return path;
        }
        if (!signer.enabled()) {
            throw IssueApiException.of(503, "attachment signing unavailable");
        }
        if (stable) {
            return path;
        }
        String signed = signer.signedUrl(raw, Instant.now().plus(ttl));
        if (signed == null) {
            throw IssueApiException.of(503, "attachment signing unavailable");
        }
        return signed;
    }

    private static boolean durable(String raw) {
        if (raw == null || raw.isEmpty()) {
            return false;
        }
        try {
            URI uri = URI.create(raw);
            if (uri.getHost() == null
                    || !("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()))) {
                return false;
            }
            if (uri.getRawQuery() != null) {
                for (String pair : uri.getRawQuery().split("&")) {
                    int at = pair.indexOf('=');
                    if (at > 0
                            && at + 1 < pair.length()
                            && SIGNATURE_PARAMS.contains(
                                    URLDecoder.decode(pair.substring(0, at), StandardCharsets.UTF_8))) {
                        return false;
                    }
                }
            }
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean thumbnail(String raw, String type, long size, Integer width, Integer height) {
        if (raw == null || type == null) {
            return false;
        }
        int dot = raw.lastIndexOf('.');
        return dot > raw.lastIndexOf('/')
                && size <= (64L << 20)
                && Set.of(".jpg", ".jpeg", ".png", ".webp")
                        .contains(raw.substring(dot).toLowerCase(Locale.ROOT))
                && Set.of("image/jpeg", "image/png", "image/webp").contains(type)
                && (size >= (512L << 10) || (width != null && (long) width * height >= 4_000_000L));
    }

    private static Duration lifetime(String raw) {
        if (raw == null || raw.isEmpty()) {
            return Duration.ofMinutes(30);
        }
        try {
            long nanos = GoDuration.nanos(raw.startsWith("+") ? raw.substring(1) : raw);
            if (nanos > 0) {
                return Duration.ofNanos(nanos);
            }
        } catch (ArithmeticException | NumberFormatException ignored) {
            // Fall through to default 30m TTL.
        }
        return Duration.ofMinutes(30);
    }
}
