package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class TelegramProvider implements ChannelProvider {
    private final ProviderHttp http;
    private final ChannelRouter router;
    private final JdbcClient jdbc;

    TelegramProvider(ProviderHttp http, ChannelRouter router, JdbcClient jdbc) {
        this.http = http;
        this.router = router;
        this.jdbc = jdbc;
    }

    @Override public String platform() { return "telegram"; }

    private String endpoint(Installation row, boolean file) throws DeliveryException {
        String token = http.open(row, "bot_token_encrypted");
        if (!token.startsWith(row.app() + ":") || !token.matches("[0-9]{1,20}:[A-Za-z0-9_-]{10,}")) {
            throw new DeliveryException(Kind.REJECTED);
        }
        return http.base("TELEGRAM_API", "https://api.telegram.org") + (file ? "/file/bot" : "/bot") + token + "/";
    }

    private static JsonNode result(JsonNode data) throws DeliveryException {
        if (data.path("ok").asBoolean() && data.hasNonNull("result")) return data.path("result");
        if (data.path("error_code").asInt() == 429) {
            throw new DeliveryException(Kind.RETRY, Duration.ofSeconds(Math.clamp(
                    data.at("/parameters/retry_after").asLong(30), 1, 3600)));
        }
        throw new DeliveryException(data.has("error_code") ? Kind.REJECTED : Kind.UNKNOWN);
    }

    @Override
    public void connect(Installation row, BooleanSupplier owner) throws Exception {
        String url = endpoint(row, false) + "getUpdates";
        long offset = 0;
        while (owner.getAsBoolean()) {
            try {
                JsonNode updates = result(http.post(url, Map.of(),
                        Map.of("offset", offset, "timeout", 50, "allowed_updates", List.of("message")), Duration.ofSeconds(60)));
                if (!updates.isArray()) throw new IOException("Invalid Telegram updates");
                for (var update : updates) {
                    if (!owner.getAsBoolean()) return;
                    if (!update.path("update_id").canConvertToLong()) continue;
                    long id = update.path("update_id").asLong();
                    if (id < offset) continue;
                    dispatch(row, update.path("message"));
                    // Telegram drops an update once a poll names a later offset. Advance only after durable ingest.
                    offset = id + 1;
                }
                if (updates.isEmpty()) Thread.sleep(250);
            } catch (DeliveryException failure) {
                if (failure.kind() != Kind.RETRY) throw failure;
                Thread.sleep(failure.retryAfter());
            }
        }
    }

    void dispatch(Installation row, JsonNode message) throws InterruptedException, DeliveryException {
        JsonNode chat = message.path("chat");
        String chatId = chat.path("id").asText("");
        if (!chatId.matches("-?[0-9]+") || !Set.of("private", "group", "supergroup").contains(chat.path("type").asText(""))) return;
        boolean group = !"private".equals(chat.path("type").asText());
        if (message.has("migrate_to_chat_id") || message.has("migrate_from_chat_id")) {
            String from = message.path("migrate_from_chat_id").asText(chatId);
            String to = message.path("migrate_to_chat_id").asText(chatId);
            if (group && from.matches("-[0-9]+") && to.matches("-[0-9]+")) {
                jdbc.sql(ai.multica.server.reads.SqlcQueries.load("channel.sql").statement("MoveChannelChat"))
                        .param("installation_id", row.id()).param("old_chat_id", from).param("new_chat_id", to).update();
            }
            return;
        }
        String sender = message.at("/from/id").asText("");
        if (!sender.matches("[0-9]+") || message.at("/from/is_bot").asBoolean() || message.hasNonNull("sender_chat")
                || message.path("message_id").asLong() <= 0 || !group && !chatId.equals(sender)) return;
        String id = chatId + ":" + message.path("message_id").asText();
        String thread = message.path("is_topic_message").asBoolean() ? message.path("message_thread_id").asText("") : "";
        var target = new Target(chatId, thread, id, sender, group);
        String text = message.path("text").asText(message.path("caption").asText(""));
        String name = row.config().path("bot_username").asText("");
        boolean addressed = !group || row.app().equals(message.at("/reply_to_message/from/id").asText(""));
        StringBuilder cleaned = new StringBuilder(text);
        var entities = message.path(message.has("text") ? "entities" : "caption_entities");
        // Telegram measures entity offsets in UTF-16 code units, like StringBuilder.
        for (int i = entities.size() - 1; i >= 0; i--) {
            JsonNode entity = entities.path(i);
            int start = entity.path("offset").asInt(-1);
            int end = start + entity.path("length").asInt();
            if (start < 0 || end <= start || end > cleaned.length()) continue;
            String type = entity.path("type").asText("");
            String literal = cleaned.substring(start, end);
            if ("mention".equals(type) && !name.isBlank() && literal.equalsIgnoreCase("@" + name)
                    || "text_mention".equals(type) && row.app().equals(entity.at("/user/id").asText(""))) {
                addressed = true;
                cleaned.delete(start, end);
            } else if ("bot_command".equals(type) && start == 0 && literal.contains("@")) {
                int at = literal.lastIndexOf('@');
                if (!literal.substring(at + 1).equalsIgnoreCase(name)) return;
                addressed = true;
                cleaned.delete(at, end);
            }
        }
        String command = cleaned.toString().strip();
        List<Attachment> media = attachments(row, message);
        String body = command;
        for (Attachment file : media) body = (body + "\n" + file.placeholder()).strip();
        if (body.isEmpty()) return;
        var outcome = router.receive(row, new Inbound(target, body, command, addressed, media));
        if (!outcome.reply().isBlank()) send(row, target, outcome.reply(), "");
    }

    List<Attachment> attachments(Installation row, JsonNode message) {
        for (String type : List.of("photo", "document", "video", "audio", "voice", "animation")) {
            JsonNode entry = message.path(type);
            if ("photo".equals(type)) entry = entry.path(entry.size() - 1);
            String id = entry.path("file_id").asText("");
            if (id.isBlank() || entry.path("file_size").asLong() > 20L << 20) continue;
            String marker = switch (type) {
                case "photo" -> "[Image]";
                case "video", "animation" -> "[Video]";
                case "audio", "voice" -> "[Audio]";
                default -> "[File]";
            };
            String filename = entry.path("file_name").asText("photo".equals(type) ? "photo.jpg" : type);
            String contentType = entry.path("mime_type").asText("photo".equals(type) ? "image/jpeg" : "application/octet-stream");
            return List.of(new Attachment(filename, contentType, marker, () -> {
                try {
                    JsonNode file = result(http.post(endpoint(row, false) + "getFile", Map.of(), Map.of("file_id", id), ProviderHttp.REQUEST));
                    String path = file.path("file_path").asText("");
                    if (!path.matches("[a-zA-Z0-9_.\\-/]+") || path.contains("..") || path.startsWith("/")) {
                        throw new IOException("Invalid Telegram file");
                    }
                    return http.download(endpoint(row, true) + path, Map.of(), 20 << 20);
                } catch (DeliveryException e) {
                    throw new IOException("Unable to retrieve Telegram media");
                }
            }));
        }
        return List.of();
    }

    @Override
    public String send(Installation row, Target target, String body, String placeholder)
            throws DeliveryException, InterruptedException {
        boolean edit = !placeholder.isEmpty();
        var payload = ChannelCryptoSupport.JSON.createObjectNode().put("chat_id", Long.parseLong(target.chat())).put("text", body);
        if (edit) {
            payload.put("message_id", Long.parseLong(placeholder));
        } else {
            if (!target.thread().isBlank()) payload.put("message_thread_id", Long.parseLong(target.thread()));
            if (target.message().startsWith(target.chat() + ":")) {
                String ref = target.message().substring(target.chat().length() + 1);
                if (ref.matches("[0-9]+")) payload.putObject("reply_parameters")
                        .put("message_id", Long.parseLong(ref)).put("allow_sending_without_reply", true);
            }
        }
        var reply = result(http.post(endpoint(row, false) + (edit ? "editMessageText" : "sendMessage"),
                Map.of(), payload, ProviderHttp.REQUEST));
        String id = reply.path("message_id").asText(placeholder);
        if (id.isBlank()) throw new DeliveryException(Kind.UNKNOWN);
        return id;
    }

    @Override
    public String sendAttachment(Installation row, Target target, java.util.UUID attachment, String filename, String contentType)
            throws DeliveryException, InterruptedException {
        byte[] bytes = http.attachment(row, attachment, 50 << 20);
        String mime = ProviderHttp.mime(contentType);
        String field = switch (mime) {
            case "image/jpeg", "image/png", "image/webp" -> bytes.length <= 10 << 20 ? "photo" : "document";
            case "image/gif" -> "animation";
            case "video/mp4" -> "video";
            case "audio/mpeg", "audio/mp4", "audio/ogg" -> "audio";
            default -> "document";
        };
        var fields = target.thread().isBlank() ? Map.of("chat_id", target.chat())
                : Map.of("chat_id", target.chat(), "message_thread_id", target.thread());
        String url = endpoint(row, false);
        JsonNode reply;
        try {
            String method = "send" + Character.toUpperCase(field.charAt(0)) + field.substring(1);
            reply = result(http.multipart(url + method, Map.of(), fields, field, filename, mime, bytes));
        } catch (DeliveryException failed) {
            if (failed.kind() != Kind.REJECTED || "document".equals(field)) throw failed;
            reply = result(http.multipart(url + "sendDocument", Map.of(), fields, "document", filename, mime, bytes));
        }
        String id = reply.path("message_id").asText("");
        if (id.isEmpty()) throw new DeliveryException(Kind.UNKNOWN);
        return id;
    }
}
