package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

@Component
final class SlackProvider implements ChannelProvider {
    private final ProviderHttp http;
    private final ChannelRouter router;

    SlackProvider(ProviderHttp http, ChannelRouter router) {
        this.http = http;
        this.router = router;
    }

    @Override public String platform() { return "slack"; }

    private JsonNode call(Installation row, String method, Object body) throws DeliveryException, InterruptedException {
        String token = http.open(row, "apps.connections.open".equals(method) ? "app_token_encrypted" : "bot_token_encrypted");
        JsonNode reply = http.post(http.base("SLACK_API", "https://slack.com/api") + "/" + method,
                Map.of("Authorization", "Bearer " + token), body, ProviderHttp.REQUEST);
        if (!reply.path("ok").asBoolean()) {
            if (Set.of("ratelimited", "rate_limited").contains(reply.path("error").asText(""))) {
                throw new DeliveryException(Kind.RETRY, Duration.ofSeconds(30));
            }
            throw new DeliveryException(Kind.REJECTED);
        }
        return reply;
    }

    @Override
    public void connect(Installation row, BooleanSupplier owner) throws Exception {
        String url = call(row, "apps.connections.open", Map.of()).path("url").asText("");
        try (var socket = new ChannelSocket(url)) {
            while (owner.getAsBoolean()) {
                var packet = socket.read(Duration.ofSeconds(20));
                if (!owner.getAsBoolean()) return;
                if (packet == null) continue;
                JsonNode frame = ChannelCryptoSupport.JSON.readTree(packet);
                if ("disconnect".equals(frame.path("type").asText())) return;
                String envelope = frame.path("envelope_id").asText("");
                if (envelope.isBlank()) continue;
                var reply = dispatch(row, frame);
                var ack = ChannelCryptoSupport.JSON.createObjectNode().put("envelope_id", envelope);
                if (reply != null && !reply.reply().isBlank()) {
                    ack.putObject("payload").put("response_type", "ephemeral").put("text", reply.reply());
                }
                socket.write(ack);
            }
        }
    }

    ChannelRouter.Outcome dispatch(Installation row, JsonNode frame) throws DeliveryException, InterruptedException {
        JsonNode payload = frame.path("payload");
        String team = row.config().path("team_id").asText("");
        if (team.isBlank() || !team.equals(payload.path("team_id").asText(""))
                || !row.app().equals(payload.path("api_app_id").asText(""))) return null;
        if ("slash_commands".equals(frame.path("type").asText())) {
            String action = payload.path("command").asText("");
            String chat = payload.path("channel_id").asText("");
            String sender = payload.path("user_id").asText("");
            String trigger = frame.path("envelope_id").asText(payload.path("trigger_id").asText(""));
            if ("/issue".equalsIgnoreCase(action)) action = "/issue";
            if (!Set.of("/issue", "/new", "/clear", "/help").contains(action) || trigger.isBlank()) return null;
            var target = new Target(chat, "", "slash:" + trigger, sender, !chat.startsWith("D"));
            var result = router.receive(row, new Inbound(target, action + " " + payload.path("text").asText(""), true));
            if (result.message() != null && result.reply().isBlank()) {
                return ChannelRouter.Outcome.answer("/new".equals(action) ? "New chat started." : "Context cleared.");
            }
            return result;
        }
        if (!"events_api".equals(frame.path("type").asText())) return null;
        var event = payload.path("event");
        String user = event.path("user").asText("");
        String bot = row.config().path("bot_user_id").asText("");
        String type = event.path("type").asText("");
        if (user.isEmpty() || user.equals(bot) || !event.path("bot_id").asText("").isEmpty()
                || !Set.of("message", "app_mention").contains(type)
                || !Set.of("", "file_share", "thread_broadcast").contains(event.path("subtype").asText(""))) return null;
        String chat = event.path("channel").asText("");
        boolean group = !"im".equals(event.path("channel_type").asText()) && !chat.startsWith("D");
        String id = event.path("ts").asText("");
        String thread = event.path("thread_ts").asText("");
        if (group && thread.isEmpty()) thread = id;
        var target = new Target(chat, thread, id, user, group);
        String text = event.path("text").asText("");
        var mention = Pattern.compile("<@" + Pattern.quote(bot) + "(?:\\|[^>]*)?>").matcher(text);
        boolean addressed = !group || "app_mention".equals(type) || mention.find();
        String command = mention.replaceAll("").strip();
        String body = command;
        var attachments = new ArrayList<Attachment>();
        for (JsonNode file : event.path("files")) {
            String url = file.path("url_private_download").asText(file.path("url_private").asText(""));
            if (url.isEmpty()) continue;
            String name = file.path("name").asText("attachment");
            String mime = file.path("mimetype").asText("application/octet-stream");
            String marker = mime.startsWith("image/") ? "[Image]" : "[File]";
            attachments.add(new Attachment(name, mime, marker, () -> {
                var uri = URI.create(url);
                if (!"https".equals(uri.getScheme()) || !"files.slack.com".equalsIgnoreCase(uri.getHost())
                        || uri.getUserInfo() != null || uri.getPort() != -1) throw new IOException("Invalid Slack file URL");
                try {
                    return http.download(url, Map.of("Authorization", "Bearer " + http.open(row, "bot_token_encrypted")), 20 << 20);
                } catch (DeliveryException failure) {
                    throw new IOException("Slack media unavailable");
                }
            }));
            body = (body + "\n" + marker).strip();
        }
        var result = router.receive(row, new Inbound(target, body, command, addressed, attachments));
        if (!result.reply().isBlank()) send(row, target, result.reply(), "");
        return null;
    }

    @Override
    public String send(Installation row, Target target, String body, String placeholder)
            throws DeliveryException, InterruptedException {
        var data = ChannelCryptoSupport.JSON.createObjectNode().put("channel", target.chat()).put("text", body)
                .put("unfurl_links", false).put("unfurl_media", false);
        if (!placeholder.isBlank()) data.put("ts", placeholder);
        else if (!target.thread().isEmpty()) data.put("thread_ts", target.thread());
        String id = call(row, placeholder.isBlank() ? "chat.postMessage" : "chat.update", data).path("ts").asText(placeholder);
        if (id.isBlank()) throw new DeliveryException(Kind.UNKNOWN);
        return id;
    }
}
