package ai.multica.server.daemon;

import ai.multica.server.daemon.QoderJournal.Run;
import ai.multica.server.daemon.QoderSession.Rejected;
import ai.multica.server.storage.ImageDimensions;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

final class QoderAttachments {
    private static final int FILE_LIMIT = 5 << 20;
    private static final int ENCODED_LIMIT = 6 << 20;
    private static final int IMAGE_LIMIT = ENCODED_LIMIT / 4 * 3;
    private static final int MAX_SIDE = 8000;
    private static final Set<String> IMAGES = Set.of("image/jpeg", "image/png", "image/webp", "image/gif");

    private QoderAttachments() {}

    static void append(QoderSession session, Run run, StringBuilder prompt, JsonNode attachments, boolean chat) {
        if (attachments.isEmpty()) return;
        var task = session.local.withToken(run.taskToken);
        String directory = "/data/attachments/" + (chat ? run.taskId + "/" : "");
        run.mountFiles = chat;
        var mounted = new ArrayList<String>();
        var images = new ArrayList<String>();
        var skipped = new ArrayList<String>();
        var names = new HashSet<String>();
        int encoded = 0;
        for (var entry : attachments) {
            JsonNode file = entry;
            if (chat) {
                try {
                    file = task.get("/api/attachments/" + QoderApi.segment(entry.path("id").asText()));
                } catch (QoderApi.Failure failure) {
                    if (failure.status != 404) throw failure;
                    skipped.add(name(entry.path("filename").asText(), names) + " (deleted)");
                    continue;
                }
            }
            String name = name(file.path("filename").asText(), names);
            String media = file.path("content_type").asText("").split(";", 2)[0].strip().toLowerCase(Locale.ROOT);
            boolean image = IMAGES.contains(media);
            int limit = image ? IMAGE_LIMIT : FILE_LIMIT;
            String tooLarge = name + (image ? " (image too large)" : " (file too large)");
            if (file.path("size_bytes").asLong() > limit) {
                skipped.add(tooLarge);
                continue;
            }
            String url = file.path("download_url").asText("");
            if (url.isEmpty()) throw new Rejected("attachment has no download URL");
            byte[] data;
            try {
                data = task.download(url, limit);
            } catch (QoderApi.Failure failure) {
                if (!"response_too_large".equals(failure.code)) throw failure;
                skipped.add(tooLarge);
                continue;
            }
            if (image) {
                if (encoded + 4 * ((data.length + 2) / 3) > ENCODED_LIMIT) {
                    skipped.add(tooLarge);
                    continue;
                }
                var size = ImageDimensions.parse(data);
                if (size.isEmpty()) {
                    skipped.add(name + " (unreadable image)");
                    continue;
                }
                if (size.get().width() > MAX_SIDE || size.get().height() > MAX_SIDE) {
                    skipped.add(name + " (image larger than " + MAX_SIDE + " px per side)");
                    continue;
                }
                String value = Base64.getEncoder().encodeToString(data);
                encoded += value.length();
                run.images.add(JsonNodeFactory.instance.objectNode().put("type", "base64")
                        .put("media_type", media).put("data", value));
                images.add(name);
            } else {
                String id;
                try {
                    id = session.remote.upload("/files", name, data, Map.of()).path("id").asText("");
                } catch (QoderApi.Failure failure) {
                    if (!Set.of(400, 413, 415).contains(failure.status)) throw failure;
                    skipped.add(name + " (rejected by Qoder Files)");
                    continue;
                }
                if (id.isBlank()) throw new Rejected("Qoder file upload returned no file ID");
                run.files.add(JsonNodeFactory.instance.objectNode().put("type", "file")
                        .put("file_id", id).put("mount_path", directory + name));
                mounted.add(directory + name);
            }
        }
        prompt.append(chat ? "\nMessage attachments:\n" : "\nIssue attachments:\n");
        mounted.forEach(file -> prompt.append("- ").append(file).append(" (mounted file)\n"));
        images.forEach(file -> prompt.append("- ").append(file).append(" (image attached to this message)\n"));
        skipped.forEach(file -> prompt.append("- ").append(file).append(": not available in this session\n"));
    }

    static String name(String raw, Set<String> used) {
        String clean = raw.strip().replaceAll("[/\\\\\\x00-\\x1f]", "_");
        byte[] bytes = clean.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > 200) {
            int start = bytes.length - 200;
            while ((bytes[start] & 0xc0) == 0x80) start++;
            clean = new String(bytes, start, bytes.length - start, StandardCharsets.UTF_8);
        }
        if (clean.isEmpty() || ".".equals(clean) || "..".equals(clean)) clean = "attachment";
        int dot = clean.lastIndexOf('.');
        if (dot < 0) dot = clean.length();
        String candidate = clean;
        for (int i = 2; !used.add(candidate); i++) {
            candidate = clean.substring(0, dot) + "-" + i + clean.substring(dot);
        }
        return candidate;
    }
}
