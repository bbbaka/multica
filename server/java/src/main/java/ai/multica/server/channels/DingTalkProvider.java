package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.storage.MimeSniffer;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class DingTalkProvider implements ChannelProvider {
    private static final String TOPIC = "/v1.0/im/bot/messages/get";
    private static final SignedMediaDownload DOWNLOADS = new SignedMediaDownload(true, "");
    private static final SqlcQueries SQL = SqlcQueries.load("dingtalk.sql");
    private final ProviderHttp http;
    private final ChannelRouter router;
    private final JdbcClient jdbc;
    private final Map<Group, Identity> names = new ConcurrentHashMap<>();
    private record Group(UUID installation, String conversation) {}
    private record Identity(String name, String issue, Instant expiry) {}

    DingTalkProvider(ProviderHttp http, ChannelRouter router, JdbcClient jdbc) {
        this.http = http;
        this.router = router;
        this.jdbc = jdbc;
    }

    @Override public String platform() { return "dingtalk"; }

    private String api() { return http.base("DINGTALK_API", "https://api.dingtalk.com"); }

    @Override
    public void connect(Installation row, BooleanSupplier owner) throws Exception {
        var open = http.post(api() + "/v1.0/gateway/connections/open", Map.of(),
                Map.of("clientId", row.app(), "clientSecret", http.open(row, "app_secret_encrypted"),
                        "ua", "multica-dingtalk/1.0", "subscriptions", List.of(
                        Map.of("type", "SYSTEM", "topic", "ping"), Map.of("type", "SYSTEM", "topic", "disconnect"),
                        Map.of("type", "CALLBACK", "topic", TOPIC))), ProviderHttp.REQUEST);
        String endpoint = open.path("endpoint").asText("");
        String ticket = open.path("ticket").asText("");
        if (endpoint.isBlank() || ticket.isBlank()) throw new DeliveryException(Kind.REJECTED);
        String url = endpoint + (endpoint.contains("?") ? "&" : "?") + "ticket=" + URLEncoder.encode(ticket, StandardCharsets.UTF_8);
        try (var socket = new ChannelSocket(url)) {
            while (owner.getAsBoolean()) {
                byte[] packet = socket.read(Duration.ofSeconds(90));
                if (!owner.getAsBoolean() || packet == null) return;
                JsonNode frame = ChannelCryptoSupport.JSON.readTree(packet);
                String topic = frame.at("/headers/topic").asText("");
                String data = frame.path("data").asText("");
                if ("CALLBACK".equals(frame.path("type").asText()) && TOPIC.equals(topic)) {
                    dispatch(row, ChannelCryptoSupport.JSON.readTree(data));
                }
                socket.write(Map.of("code", 200, "message", "ok", "data", "ping".equals(topic) ? data : "",
                        "headers", Map.of("messageId", frame.at("/headers/messageId").asText(""), "contentType", "application/json")));
                if ("disconnect".equals(topic)) return;
            }
        }
    }

    void dispatch(Installation row, JsonNode message) throws InterruptedException, DeliveryException {
        String type = message.path("conversationType").asText("");
        if (!Set.of("1", "2").contains(type)) return;
        boolean group = "2".equals(type);
        String sender = message.path("senderStaffId").asText("");
        var target = new Target(message.path("conversationId").asText(""), "", message.path("msgId").asText(""), sender, group);
        var input = parse(row, target, message);
        Identity identity = null;
        if (target.group() && input.addressed() && !target.chat().isBlank() && !target.message().isBlank()
                && jdbc.sql("""
                    SELECT EXISTS (SELECT 1 FROM channel_user_binding b
                      JOIN member m ON m.workspace_id=b.workspace_id AND m.user_id=b.multica_user_id
                      WHERE b.installation_id=? AND b.workspace_id=? AND b.channel_user_id=?)
                    """).params(row.id(), row.workspace(), sender).query(Boolean.class).single()) {
            identity = identity(row, target.chat());
            if (!identity.name().isEmpty()) {
                Pattern mention = Pattern.compile("(?U)(?<!\\S)@" + Pattern.quote(identity.name()) + "(?!\\S)\\h*");
                input = new Inbound(target, mention.matcher(input.text()).replaceAll("").strip(),
                        mention.matcher(input.command()).replaceAll("").strip(), true, input.attachments());
            }
        }
        var result = router.receive(row, input);
        if (identity != null && result.message() != null) {
            jdbc.sql(SQL.statement("UpsertDingTalkBotIdentity"))
                    .param("workspace_id", row.workspace()).param("installation_id", row.id())
                    .param("bot_name", identity.name()).param("bot_identity_issue", identity.issue())
                    .query((rs, i) -> true).optional();
            jdbc.sql(SQL.statement("RecordDingTalkGroupPresence"))
                    .param("workspace_id", row.workspace()).param("installation_id", row.id())
                    .param("conversation_id", target.chat())
                    .param("conversation_title", message.path("conversationTitle").asText("").strip())
                    .query((rs, i) -> true).optional();
            jdbc.sql(SQL.statement("RecordDingTalkGroupActivity"))
                    .param("installation_id", row.id()).param("conversation_id", target.chat())
                    .query((rs, i) -> true).optional();
        }
        if (!result.reply().isBlank()) send(row, target, result.reply(), "");
    }

    private Identity identity(Installation row, String conversation) throws InterruptedException {
        var group = new Group(row.id(), conversation);
        var cached = names.get(group);
        if (cached != null && cached.expiry().isAfter(Instant.now())) return cached;
        var result = new Identity("", "", Instant.now().plusSeconds(60));
        try {
            var reply = http.send(api() + "/v1.0/robot/groups/robots/query",
                    Map.of("x-acs-dingtalk-access-token", token(row)),
                    ChannelCryptoSupport.JSON.writeValueAsBytes(Map.of("openConversationId", conversation)),
                    "application/json", Duration.ofSeconds(3), true);
            String robot = row.config().path("robot_code").asText(row.app());
            if ("Forbidden.AccessDenied.AccessTokenPermissionDenied".equals(reply.path("code").asText())
                    && reply.path("message").asText("").contains("qyapi_chat_manage")) {
                result = new Identity("", "missing_qyapi_chat_manage", Instant.now().plusSeconds(30));
            } else {
                for (JsonNode item : reply.path("chatbotInstanceVOList")) {
                    String name = item.path("name").asText("").strip();
                    if (robot.equals(item.path("robotCode").asText()) && !name.isEmpty()) {
                        result = new Identity(name, "", Instant.now().plusSeconds(3600));
                        break;
                    }
                }
            }
        } catch (DeliveryException | IOException unavailable) {
            // A name lookup is optional. Preserve the user's full text if the bot cannot be identified.
        }
        if (names.size() >= 4096) names.entrySet().removeIf(entry -> !entry.getValue().expiry().isAfter(Instant.now()));
        if (names.size() < 4096) names.put(group, result);
        return result;
    }

    Inbound parse(Installation row, Target target, JsonNode message) {
        StringBuilder body = new StringBuilder();
        StringBuilder command = new StringBuilder();
        List<Attachment> files = new ArrayList<>();
        JsonNode content = message.path("content");
        String kind = message.path("msgtype").asText("text");
        switch (kind) {
            case "richText" -> {
                for (JsonNode part : content.path("richText")) {
                    if (part.hasNonNull("downloadCode") || "picture".equals(part.path("type").asText())) {
                        body.append(marker(row, files, "picture", part));
                    } else {
                        String text = part.path("text").asText("");
                        body.append(text);
                        command.append(text);
                    }
                }
            }
            case "file", "audio", "video", "picture" -> {
                body.append(marker(row, files, kind, content));
                if ("audio".equals(kind) && !content.path("recognition").asText("").isBlank()) {
                    body.append("\nTranscript: ").append(content.path("recognition").asText(""));
                }
            }
            case "text" -> {
                body.append(message.at("/text/content").asText(""));
                command.append(body);
            }
        }
        String action = message.path("isForwardMsg").asBoolean() ? "" : command.toString().strip();
        return new Inbound(target, body.toString().strip(), action,
                !target.group() || message.path("isInAtList").asBoolean(), files);
    }

    private String marker(Installation row, List<Attachment> files, String kind, JsonNode content) {
        boolean image = "picture".equals(kind);
        String name = image ? "Image" : Character.toUpperCase(kind.charAt(0)) + kind.substring(1);
        String code = content.path("downloadCode").asText("");
        if (code.isBlank() || files.size() >= 4) return "[" + name + " unavailable]";
        String placeholder = "[" + name + "]";
        String filename = content.path("fileName").asText("");
        int position = files.size() + 1;
        files.add(new Attachment(placeholder, () -> {
            JsonNode result;
            try {
                result = http.post(api() + "/v1.0/robot/messageFiles/download", Map.of("x-acs-dingtalk-access-token", token(row)),
                        Map.of("robotCode", row.config().path("robot_code").asText(row.app()), "downloadCode", code),
                        ProviderHttp.REQUEST);
            } catch (DeliveryException ignored) {
                throw new IOException("DingTalk media unavailable");
            }
            var response = DOWNLOADS.fetch(result.path("downloadUrl").asText(""), (image ? 10 : 20) << 20);
            String file = filename.isBlank() ? response.name() : ProviderHttp.name(filename);
            if (file.isBlank()) file = "dingtalk-" + kind + "-" + position;
            String type = MimeSniffer.detectContentType(response.bytes(), file);
            if (image && !Set.of("image/gif", "image/jpeg", "image/png", "image/webp").contains(type)) {
                throw new IOException("Unsupported DingTalk image");
            }
            return new Download(file, type, response.bytes());
        }));
        return placeholder;
    }

    private String token(Installation row) throws DeliveryException, InterruptedException {
        var auth = http.post(api() + "/v1.0/oauth2/accessToken", Map.of(),
                Map.of("appKey", row.app(), "appSecret", http.open(row, "app_secret_encrypted")), ProviderHttp.REQUEST);
        String token = auth.path("accessToken").asText("");
        if (token.isBlank()) throw new DeliveryException(Kind.REJECTED);
        return token;
    }

    @Override
    public String send(Installation row, Target target, String body, String placeholder)
            throws DeliveryException, InterruptedException {
        if (!placeholder.isBlank()) throw new DeliveryException(Kind.REJECTED);
        String token = token(row);
        var markdown = ChannelCryptoSupport.JSON.createObjectNode().put("title", "Multica").put("text", body);
        var payload = ChannelCryptoSupport.JSON.createObjectNode().put("robotCode", row.config().path("robot_code").asText(row.app()))
                .put("msgKey", "sampleMarkdown").put("msgParam", markdown.toString());
        if (target.group()) payload.put("openConversationId", target.chat());
        else payload.putArray("userIds").add(target.sender());
        String url = api() + (target.group() ? "/v1.0/robot/groupMessages/send" : "/v1.0/robot/oToMessages/batchSend");
        var reply = http.post(url, Map.of("x-acs-dingtalk-access-token", token), payload, ProviderHttp.REQUEST);
        String id = reply.path("processQueryKey").asText("");
        if (id.isBlank()) throw new DeliveryException(Kind.UNKNOWN);
        return id;
    }
}
