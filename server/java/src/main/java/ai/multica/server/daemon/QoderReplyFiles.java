package ai.multica.server.daemon;

import ai.multica.server.daemon.QoderJournal.Run;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.TextNode;
import java.io.IOException;
import java.time.Duration;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;

final class QoderReplyFiles {
    private static final int LIMIT = 10 << 20;
    private static final String TOO_LARGE = "not attached because it exceeds the 10 MB limit";
    private static final JsonNode COPY = loadCopy();

    private QoderReplyFiles() {}

    private static JsonNode loadCopy() {
        try (var stream = QoderReplyFiles.class.getResourceAsStream("/qoder/reply-files.json")) {
            return new ObjectMapper().readTree(stream);
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    static void add(Run run, JsonNode event) {
        if (run.reply == null) return;
        String id = event.path("file_id").asText("");
        if (id.isEmpty()) return;
        var files = run.reply.withArray("delivered");
        for (var file : files) if (id.equals(file.path("file_id").asText())) return;
        files.addObject().put("file_id", id).put("name", event.path("original_filename").asText(""))
                .put("size", event.path("size").asLong());
    }

    static void attachOne(QoderSession session, Run run) {
        int index = run.reply.path("handled").asInt();
        var file = run.reply.path("delivered").path(index);
        String name = file.path("name").asText("");
        if (name.isBlank()) name = file.path("file_id").asText();
        String reason;
        try {
            reason = transfer(session, run, file, name);
        } catch (QoderApi.Failure error) {
            if (Thread.currentThread().isInterrupted()) throw error;
            int attempts = run.reply.path("attempts").asInt() + 1;
            if (attempts < 3) {
                run.reply.put("attempts", attempts);
                session.persist();
                throw error;
            }
            reason = "not attached because the file transfer failed after 3 attempts";
        }
        if (!reason.isEmpty()) run.reply.withArray("skipped").addObject().put("name", name).put("reason", reason);
        run.reply.put("attempts", 0).put("handled", index + 1);
        session.persist();
    }

    private static String transfer(QoderSession session, Run run, JsonNode file, String name) {
        if (run.taskToken.isEmpty()) return "not attached because the bridge restarted during the run";
        if (file.path("size").asLong() > LIMIT) return TOO_LARGE;
        var remote = session.remote.limitedTo(Duration.ofSeconds(20));
        String path = "/files/" + QoderApi.segment(file.path("file_id").asText());
        String link;
        try {
            var meta = remote.get(path);
            if (!run.sessionId.equals(meta.path("scope").path("id").asText(""))) {
                return "not attached because access to the file could not be verified";
            }
            link = remote.get(path + "/content").path("url").asText("");
        } catch (QoderApi.Failure failure) {
            if (failure.status == 403 || failure.status == 404) {
                return "not attached because Qoder did not offer the file for download";
            }
            throw failure;
        }
        byte[] data;
        try {
            data = remote.download(link, LIMIT);
        } catch (QoderApi.Failure failure) {
            if ("response_too_large".equals(failure.code)) return TOO_LARGE;
            if (failure.rejected()) return "not attached because the download was refused";
            throw failure;
        }
        var local = session.local.withToken(run.taskToken);
        local.deadline(remote.deadlineNanos());
        if (System.nanoTime() >= local.deadlineNanos()) throw new QoderApi.Failure(0, "");
        try {
            var attachment = local.upload("/api/upload-file", QoderAttachments.name(name, new HashSet<>()), data,
                    Map.of("task_id", run.taskId));
            if (attachment.path("id").asText("").isBlank()) {
                return "not attached because Multica could not save the attachment";
            }
            return "";
        } catch (QoderApi.Failure failure) {
            // Once the upload reached Multica a retry could create a duplicate attachment.
            return failure.rejected() ? "not attached because Multica refused the upload"
                    : "delivery could not be confirmed; check the attachments before retrying";
        }
    }

    static String output(Run run) {
        if (run.reply == null || run.reply.path("skipped").isEmpty()) return run.output;
        var copy = COPY.path(language(run.reply.path("locale").asText("")));
        StringBuilder result = new StringBuilder(run.output);
        if (!result.isEmpty()) result.append("\n\n");
        result.append(copy.path("title").asText("Attachment delivery notice:")).append('\n');
        for (var item : run.reply.path("skipped")) {
            String reason = item.path("reason").asText();
            String quoted = TextNode.valueOf(item.path("name").asText()).toString();
            result.append("\n- ");
            for (char c : quoted.toCharArray()) {
                if ("\\`*_[]<>".indexOf(c) >= 0) result.append('\\');
                result.append(c);
            }
            result.append(": ").append(copy.path(reason).asText(reason + "."));
        }
        return result.toString();
    }

    private static String language(String raw) {
        String tag = raw.strip().toLowerCase(Locale.ROOT);
        if (tag.equals("zh-hant") || tag.startsWith("zh-hant-") || tag.equals("zh-hk") || tag.equals("zh-tw")) {
            return "zh-Hant";
        }
        String language = tag.split("-", 2)[0];
        return language.equals("zh") ? "zh-Hans" : language;
    }
}
