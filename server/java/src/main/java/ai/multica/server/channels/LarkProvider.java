package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.web.util.UriComponentsBuilder;

@Component
final class LarkProvider implements ChannelProvider {
    private static final String RECORD_RECEIPT = SqlcQueries.load("feishu_verification.sql")
            .statement("RecordFeishuInboundReceipt");
    private final ProviderHttp http;
    private final ChannelRouter router;
    private final JdbcClient jdbc;

    LarkProvider(ProviderHttp http, ChannelRouter router, JdbcClient jdbc) {
        this.http = http;
        this.router = router;
        this.jdbc = jdbc;
    }

    @Override public String platform() { return "feishu"; }

    private String base(Installation row) {
        return http.base("LARK_OPEN", "lark".equals(row.config().path("region").asText())
                ? "https://open.larksuite.com" : "https://open.feishu.cn");
    }

    @Override
    public void connect(Installation row, BooleanSupplier owner) throws Exception {
        var login = http.post(http.base("LARK_CALLBACK", base(row)) + "/callback/ws/endpoint", Map.of("locale", "zh"),
                Map.of("AppID", row.app(), "AppSecret", http.open(row, "app_secret_encrypted")), ProviderHttp.REQUEST);
        if (login.path("code").asInt(-1) != 0) throw new DeliveryException(Kind.REJECTED);
        String endpoint = login.at("/data/URL").asText("");
        int service = Integer.parseInt(UriComponentsBuilder.fromUri(URI.create(endpoint)).build().getQueryParams().getFirst("service_id"));
        int interval = Math.clamp(login.at("/data/ClientConfig/PingInterval").asInt(120), 1, 600);
        var chunks = new LarkFrame.Chunks();
        try (var socket = new ChannelSocket(endpoint)) {
            Instant next = Instant.now().plusSeconds(interval);
            while (owner.getAsBoolean()) {
                byte[] packet = socket.read(Duration.between(Instant.now(), next));
                if (!owner.getAsBoolean()) return;
                if (!next.isAfter(Instant.now())) {
                    socket.write(LarkFrame.control(service, "ping").encode());
                    next = Instant.now().plusSeconds(interval);
                }
                if (packet == null) continue;
                var frame = LarkFrame.decode(packet);
                if (frame.method() == 0) {
                    if ("ping".equals(frame.headers().get("type"))) socket.write(LarkFrame.control(service, "pong").encode());
                    continue;
                }
                if (frame.method() != 1 || frame.payload() == null) continue;
                var data = chunks.accept(frame);
                if (data == null) continue;
                try {
                    dispatch(row, ChannelCryptoSupport.JSON.readTree(data));
                } catch (IOException malformed) {
                    // A syntactically invalid event cannot be repaired by redelivery.
                } catch (RuntimeException failure) {
                    socket.write(frame.ack(false).encode());
                    throw failure;
                }
                socket.write(frame.ack(true).encode());
            }
        }
    }

    private String token(Installation row) throws DeliveryException, InterruptedException {
        var data = http.post(base(row) + "/open-apis/auth/v3/tenant_access_token/internal", Map.of(),
                Map.of("app_id", row.app(), "app_secret", http.open(row, "app_secret_encrypted")), ProviderHttp.REQUEST);
        String token = data.path("tenant_access_token").asText("");
        if (token.isBlank() || data.path("code").asInt() != 0) throw new DeliveryException(Kind.REJECTED);
        return token;
    }

    void dispatch(Installation row, JsonNode data) throws IOException, DeliveryException, InterruptedException {
        var header = data.path("header");
        var sender = data.at("/event/sender");
        var message = data.at("/event/message");
        if (!"im.message.receive_v1".equals(header.path("event_type").asText())
                || !row.app().equals(header.path("app_id").asText())
                || !"user".equals(sender.path("sender_type").asText())) return;
        String tenant = row.config().path("tenant_key").asText("");
        if (!tenant.isBlank() && !tenant.equals(header.path("tenant_key").asText(""))) return;
        String type = message.path("chat_type").asText("");
        if (!Set.of("p2p", "group").contains(type)) return;
        String user = sender.at("/sender_id/open_id").asText("");
        String bot = row.config().path("bot_open_id").asText("");
        if (bot.isBlank() || bot.equals(user)) return;
        boolean group = "group".equals(type);
        boolean addressed = !group;
        String id = message.path("message_id").asText("");
        String thread = message.path("thread_id").asText("");
        var target = new Target(message.path("chat_id").asText(""), thread, id, user, group);
        var content = ChannelCryptoSupport.JSON.readTree(message.path("content").asText(""));
        String kind = message.path("message_type").asText("");
        if (content == null || !content.isObject() || kind.isBlank() || user.isBlank() || id.isBlank() || target.chat().isBlank()) return;
        if (!header.path("event_id").asText("").isBlank() && !row.config().hasNonNull("first_message_received_at")) {
            jdbc.sql(RECORD_RECEIPT).param("id", row.id()).param("workspace_id", row.workspace()).param("app_id", row.app())
                    .param("binding_generation", row.config().path("binding_generation").asText("")).update();
        }
        String text = content.path("text").asText("");
        var attachments = new ArrayList<Attachment>();
        if ("post".equals(kind)) {
            StringBuilder formatted = new StringBuilder(content.path("title").asText(""));
            for (var line : content.path("content")) {
                if (!formatted.isEmpty()) formatted.append('\n');
                for (var part : line) {
                    formatted.append(part.path("text").asText(""));
                    if ("at".equals(part.path("tag").asText()) && bot.equals(part.path("user_id").asText())) addressed = true;
                }
            }
            text = formatted.toString();
        }
        for (JsonNode mention : message.path("mentions")) {
            String marker = mention.path("key").asText("");
            if (marker.isEmpty()) continue;
            if (bot.equals(mention.at("/id/open_id").asText(""))) {
                addressed = true;
                text = text.replace(marker, "");
            } else {
                text = text.replace(marker, "@" + mention.path("name").asText(""));
            }
        }
        String command = text.strip();
        if (Set.of("image", "file", "audio", "media").contains(kind)) {
            String key = content.path("image".equals(kind) ? "image_key" : "file_key").asText("");
            if (key.matches("[a-zA-Z0-9_-]+") && id.matches("[a-zA-Z0-9_-]+")) {
                String marker = switch (kind) {
                    case "image" -> "[Image]";
                    case "audio" -> "[Audio]";
                    case "media" -> "[Video]";
                    default -> "[File]";
                };
                attachments.add(new Attachment(content.path("file_name").asText(kind), "application/octet-stream", marker, () -> {
                    try {
                        return http.download(base(row) + "/open-apis/im/v1/messages/" + id + "/resources/" + key
                                        + "?type=" + ("image".equals(kind) ? "image" : "file"),
                                Map.of("Authorization", "Bearer " + token(row)), 30 << 20);
                    } catch (DeliveryException failure) {
                        throw new IOException("Lark media unavailable");
                    }
                }));
                text = (text + "\n" + marker).strip();
            }
        }
        var result = router.receive(row, new Inbound(target, text.strip(), command, addressed, attachments));
        if (!result.reply().isBlank()) send(row, target, result.reply(), "");
    }

    @Override
    public String send(Installation row, Target target, String body, String placeholder)
            throws DeliveryException, InterruptedException {
        if (!placeholder.isBlank()) throw new DeliveryException(Kind.REJECTED);
        var content = ChannelCryptoSupport.JSON.createObjectNode().put("text", body);
        return deliver(row, target, "text", content, token(row));
    }

    private String deliver(Installation row, Target target, String kind, JsonNode content, String auth)
            throws DeliveryException, InterruptedException {
        var payload = ChannelCryptoSupport.JSON.createObjectNode().put("msg_type", kind).put("content", content.toString());
        String endpoint = base(row) + "/open-apis/im/v1/messages";
        if (target.message().matches("[a-zA-Z0-9_-]+")) {
            endpoint += "/" + target.message() + "/reply";
            payload.put("reply_in_thread", !target.thread().isBlank());
        } else {
            endpoint += "?receive_id_type=chat_id";
            payload.put("receive_id", target.chat());
        }
        var reply = http.post(endpoint, Map.of("Authorization", "Bearer " + auth), payload, ProviderHttp.REQUEST);
        if (reply.path("code").asInt(-1) != 0) throw new DeliveryException(Kind.REJECTED);
        String id = reply.at("/data/message_id").asText("");
        if (id.isBlank()) throw new DeliveryException(Kind.UNKNOWN);
        return id;
    }

    @Override
    public String sendAttachment(Installation row, Target target, java.util.UUID id, String filename, String type)
            throws DeliveryException, InterruptedException {
        byte[] bytes = http.attachment(row, id, 30_000_000);
        String mime = ProviderHttp.mime(type);
        String name = ProviderHttp.name(filename);
        String suffix = name.substring(name.lastIndexOf('.') + 1).toLowerCase(java.util.Locale.ROOT);
        String format = Set.of("opus", "mp4", "pdf", "doc", "xls", "ppt").contains(suffix) ? suffix : "stream";
        boolean image = Set.of("image/jpeg", "image/gif", "image/webp", "image/png", "image/bmp", "image/x-icon",
                "image/tiff", "image/heic").contains(mime) && bytes.length <= 10_000_000;
        String field = image ? "image" : "file";
        String auth = token(row);
        JsonNode upload = http.multipart(base(row) + "/open-apis/im/v1/" + field + "s",
                Map.of("Authorization", "Bearer " + auth),
                image ? Map.of("image_type", "message") : Map.of("file_name", name, "file_type", format),
                field, name, mime, bytes);
        String key = upload.at("/data/" + field + "_key").asText("");
        if (upload.path("code").asInt(-1) != 0 || key.isEmpty()) throw new DeliveryException(Kind.REJECTED);
        String kind = image ? "image" : "mp4".equals(format) ? "media" : "opus".equals(format) ? "audio" : "file";
        var content = ChannelCryptoSupport.JSON.createObjectNode().put(field + "_key", key);
        return deliver(row, target, kind, content, auth);
    }
}
