package ai.multica.server.channels.media;

import ai.multica.server.UuidV7;
import ai.multica.server.channels.media.ChannelMediaMarkdown.Bound;
import ai.multica.server.chat.ChatModels;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.storage.MimeSniffer;
import ai.multica.server.storage.ObjectStorage;
import java.io.IOException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Detached provider downloads must leave a durable intent even when the remote PUT times out. */
@Service
public final class ChannelMediaService {
    public record Media(String key, String url, String filename, String contentType, long size, String placeholder, int index) {}
    private record Stored(String url, long size) {}
    private static final SqlcQueries CHANNEL = SqlcQueries.load("channel.sql");
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final SqlcQueries ISSUE = SqlcQueries.load("issue.sql");
    private static final SqlcQueries ATTACHMENT = SqlcQueries.load("attachment.sql");
    private static final int MAX_BYTES = 100 << 20;
    private final JdbcClient jdbc;
    private final ObjectStorage storage;
    private final TransactionTemplate transactions;

    public ChannelMediaService(JdbcClient jdbc, TransactionTemplate template, ObjectStorage storage) {
        this.jdbc = jdbc;
        this.storage = storage;
        transactions = new TransactionTemplate(Objects.requireNonNull(template.getTransactionManager()));
        transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public Media upload(UUID workspace, UUID installation, UUID message, String key, String filename,
                        String contentType, byte[] data, String placeholder, int index) throws IOException {
        if (data == null || data.length == 0 || data.length > MAX_BYTES) throw new IOException("Invalid media size");
        String name = filename == null ? "" : filename;
        String type = contentType == null ? "" : contentType.split(";", 2)[0].strip().toLowerCase(Locale.ROOT);
        if (type.isBlank() || type.equals("application/octet-stream")) type = MimeSniffer.detectContentType(data, name);
        StoredObject object = transactions.execute(tx -> recordIntent(workspace, installation, message, key));
        if (object == null) throw new IOException("Channel media upload could not be reserved");
        storage.upload(object.key(), data, type, name);
        return new Media(object.key(), object.url(), name, type, data.length, placeholder, index);
    }

    private record StoredObject(String key, String url) {}

    private StoredObject recordIntent(UUID workspace, UUID installation, UUID message, String requestedKey) {
        String platform = jdbc.sql("""
                SELECT i.channel_type FROM chat_message m JOIN chat_session s ON s.id=m.chat_session_id
                JOIN channel_chat_session_binding b ON b.chat_session_id=s.id
                JOIN channel_installation i ON i.id=b.installation_id AND i.workspace_id=s.workspace_id
                WHERE m.id=? AND s.workspace_id=? AND i.id=? AND m.role='user' AND m.channel_ingested
                FOR UPDATE OF m
                """).params(message, workspace, installation).query(String.class).optional().orElse(null);
        if (platform == null) return null;
        if ("feishu".equals(platform)) platform = "lark";
        if (!platform.matches("[a-z][a-z0-9_-]*")) return null;
        String prefix = ObjectStorage.workspacePrefix(workspace) + platform + "/" + installation + "/";
        String key = requestedKey == null || requestedKey.isEmpty() ? prefix + UuidV7.next() : requestedKey;
        if (!key.startsWith(prefix) || !key.substring(prefix.length()).matches("[a-zA-Z0-9_-]{1,128}")) return null;
        String url = storage.objectUrl(key);
        // A redelivery after a successful bind must never re-create a deletion intent.
        if (jdbc.sql("SELECT EXISTS (SELECT 1 FROM attachment WHERE workspace_id=? AND url=?)")
                .params(workspace, url).query(Boolean.class).single()) return null;
        return jdbc.sql(CHANNEL.statement("RecordChannelMediaPendingObject", "storage_key", "workspace_id",
                        "chat_message_id", "storage_url"))
                .param("storage_key", key).param("workspace_id", workspace).param("chat_message_id", message)
                .param("storage_url", url).param("installation_id", installation)
                .query(String.class).optional().map(k -> new StoredObject(k, url)).orElse(null);
    }

    /** The caller resolves the provider identity and authorizes the issue before starting a download. */
    public List<UUID> bind(UUID workspace, UUID session, UUID message, UUID sender, UUID issue,
                           String issueDescriptionBase, String issueCommandText, List<Media> refs) {
        try {
            return transactions.execute(tx -> {
                String body = messageBody(workspace, session, message);
                if (body == null) return List.of();
                var attached = attach(workspace, session, message, sender, issue, refs);
                List<UUID> ids = attached.stream().map(Bound::id).toList();
                if (!ids.isEmpty()) {
                    var markdown = new ChannelMediaMarkdown(body, attached, issue != null);
                    if (issue == null) {
                        linkToChat(workspace, session, message, sender, ids, attached, body, markdown.inline());
                    } else {
                        linkToIssue(workspace, issue, issueDescriptionBase, issueCommandText, attached, markdown);
                    }
                }
                clearPending(session, message);
                return ids;
            });
        } catch (RuntimeException failure) {
            // Release the dispatch barrier even if attachment insertion or materialization rolled back.
            try {
                transactions.executeWithoutResult(tx -> {
                    if (messageBody(workspace, session, message) != null) clearPending(session, message);
                });
            } catch (RuntimeException clearFailure) {
                failure.addSuppressed(clearFailure);
            }
            throw failure;
        }
    }

    private String messageBody(UUID workspace, UUID session, UUID message) {
        // Chat teardown takes the session first and then cascades to messages.
        if (jdbc.sql("SELECT id FROM chat_session WHERE id=? AND workspace_id=? FOR KEY SHARE")
                .params(session, workspace).query(UUID.class).optional().isEmpty()) return null;
        return jdbc.sql("""
                SELECT m.content FROM chat_message m JOIN chat_session s ON s.id=m.chat_session_id
                WHERE m.id=? AND m.chat_session_id=? AND s.workspace_id=? AND m.role='user' AND m.channel_ingested
                FOR UPDATE OF m
                """).params(message, session, workspace).query(String.class).optional().orElse(null);
    }

    private void clearPending(UUID session, UUID message) {
        jdbc.sql(CHAT.statement("ClearChatMessageChannelMediaPending", "id", "chat_session_id"))
                .param("id", message).param("chat_session_id", session).update();
    }

    private List<Bound> attach(UUID workspace, UUID session, UUID message, UUID sender, UUID issue, List<Media> refs) {
        if (refs.isEmpty()) return List.of();
        if (issue != null) {
            jdbc.sql(ISSUE.statement("LockIssueForChannelMediaBind", "id", "workspace_id"))
                    .param("id", issue).param("workspace_id", workspace).query(UUID.class).single();
        }
        var byKey = new LinkedHashMap<String, Media>();
        for (Media item : refs) byKey.putIfAbsent(item.key(), item);
        // Lock the exact message and URL pairs before using the shared, workspace-scoped DELETE RETURNING.
        var keys = jdbc.sql("""
                SELECT storage_key, storage_url FROM channel_media_pending_object
                WHERE workspace_id=:workspace AND chat_message_id=:message AND state='pending'
                  AND storage_key=ANY(:keys::text[]) ORDER BY storage_key FOR UPDATE
                """).param("workspace", workspace).param("message", message)
                .param("keys", new SqlArrayValue("text", byKey.keySet().toArray()))
                .query((rs, i) -> new StoredObject(rs.getString(1), rs.getString(2))).list().stream()
                .filter(row -> row.url().equals(byKey.get(row.key()).url())).map(StoredObject::key).toList();
        if (keys.isEmpty()) return List.of();
        var claimed = new HashSet<>(jdbc.sql(CHANNEL.statement("ClaimChannelMediaPendingObjectsForBind"))
                .param("workspace_id", workspace).param("storage_keys", new SqlArrayValue("text", keys.toArray()))
                .query(String.class).list());
        List<Bound> attached = new ArrayList<>();
        for (Media item : byKey.values()) {
            if (!claimed.contains(item.key())) continue;
            UUID id = UuidV7.next();
            String name = item.filename().isEmpty() ? defaultFilename(item.contentType(), id) : item.filename();
            jdbc.sql(ATTACHMENT.statement("CreateAttachment", "id", "workspace_id", "uploader_type",
                            "uploader_id", "filename", "url", "content_type", "size_bytes"))
                    .param("id", id).param("workspace_id", workspace).param("issue_id", issue)
                    .param("chat_session_id", issue == null ? session : null).param("task_id", null)
                    .param("comment_id", null).param("source_context_id", null)
                    .param("uploader_type", "member").param("uploader_id", sender)
                    .param("filename", name).param("url", item.url()).param("content_type", item.contentType())
                    .param("size_bytes", item.size()).param("width", null, Types.INTEGER).param("height", null, Types.INTEGER)
                    .query((rs, i) -> rs.getObject("id", UUID.class)).single();
            attached.add(new Bound(id, item, name));
        }
        return attached;
    }

    private void linkToChat(UUID workspace, UUID session, UUID message, UUID sender, List<UUID> ids,
                            List<Bound> attached, String body, String replacement) {
        for (Bound item : attached) {
            String source = item.source().filename();
            if (source.isBlank()) {
                String kind = kind(item.source().contentType());
                source = Character.toUpperCase(kind.charAt(0)) + kind.substring(1) + " chat";
            }
            String title = ChatModels.deriveTitleFromFilename(source);
            if (title.isBlank()) continue;
            jdbc.sql(CHAT.statement("InitializeChatSessionMediaTitle"))
                    .param("id", session).param("message_id", message).param("title", title)
                    .query((rs, i) -> true).optional();
            break;
        }
        var linked = jdbc.sql(ATTACHMENT.statement("LinkAttachmentsToChatMessage"))
                .param("chat_message_id", message).param("chat_session_id", session).param("workspace_id", workspace)
                .param("uploader_type", "member").param("uploader_id", sender)
                .param("attachment_ids", new SqlArrayValue("uuid", ids.toArray())).query(UUID.class).list();
        if (linked.size() != ids.size()) throw new IllegalStateException("Incomplete chat attachment binding");
        if (!body.equals(replacement)) {
            int changed = jdbc.sql(CHAT.statement("UpdateChatMessageContentForChannelMedia"))
                    .param("id", message).param("chat_session_id", session).param("content", replacement).update();
            if (changed != 1) throw new IllegalStateException("Missing channel message");
        }
    }

    private void linkToIssue(UUID workspace, UUID issue, String base, String command, List<Bound> attached,
                             ChannelMediaMarkdown markdown) {
        String composed = base == null ? null : markdown.issueDescription(command);
        String blocks = attached.stream().map(item -> item.markdown(true)).collect(Collectors.joining("\n\n"));
        jdbc.sql(ISSUE.statement("MaterializeIssueChannelMediaMarkdown"))
                .param("id", issue).param("workspace_id", workspace)
                .param("base_description", composed == null ? null : base, Types.VARCHAR)
                .param("description", composed == null ? "" : composed)
                .param("markdown", blocks).param("max_chars", 65536).query((rs, i) -> true).optional();
    }

    private static String kind(String type) {
        String group = type.split("/", 2)[0];
        return switch (group) {
            case "image", "video", "audio" -> group;
            default -> "file";
        };
    }

    private static String defaultFilename(String type, UUID id) {
        return kind(type) + "-" + id + switch (type) {
            case "image/jpeg" -> ".jpg";
            case "image/png" -> ".png";
            case "image/gif" -> ".gif";
            case "image/webp" -> ".webp";
            case "video/mp4" -> ".mp4";
            default -> "";
        };
    }

    /** For use after the outbound router has authorized this task and attachment. */
    public byte[] read(UUID workspace, UUID attachment) throws IOException {
        return read(workspace, attachment, MAX_BYTES);
    }

    public byte[] read(UUID workspace, UUID attachment, int maxBytes) throws IOException {
        Stored stored = jdbc.sql(ATTACHMENT.statement("GetAttachment", "id", "workspace_id"))
                .param("id", attachment).param("workspace_id", workspace)
                .query((rs, i) -> new Stored(rs.getString("url"), rs.getLong("size_bytes")))
                .optional().orElseThrow(() -> new IOException("Missing channel attachment"));
        int limit = Math.min(maxBytes, MAX_BYTES);
        if (stored.size() < 0 || stored.size() > limit) throw new IOException("Channel attachment exceeds size limit");
        String key = storage.keyFromUrl(stored.url());
        if (!key.startsWith(ObjectStorage.workspacePrefix(workspace)) || key.contains("\\")
                || Arrays.stream(key.split("/", -1)).anyMatch(part -> part.isEmpty() || part.equals(".") || part.equals(".."))) {
            throw new IOException("Invalid channel attachment key");
        }
        try (var input = storage.openStream(key)) {
            byte[] data = input.readNBytes(limit + 1);
            if (data.length > limit) throw new IOException("Channel attachment exceeds size limit");
            return data;
        }
    }
}
