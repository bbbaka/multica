package ai.multica.server.channels;

import ai.multica.server.ProviderResponses;
import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelProvider.Target;
import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Component;

/** Provider-specific typing and reaction protocols. None of these requests delivers an agent reply. */
@Component
final class ChannelActivityClient {
    private static final Duration TIMEOUT = Duration.ofSeconds(3);
    private final ProviderHttp http;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(TIMEOUT)
            .followRedirects(HttpClient.Redirect.NEVER).build();

    ChannelActivityClient(ProviderHttp http) {
        this.http = http;
    }

    void telegram(Installation row, Target target) throws DeliveryException, InterruptedException {
        String token = http.open(row, "bot_token_encrypted");
        if (!token.startsWith(row.app() + ":") || !token.matches("[0-9]{1,20}:[A-Za-z0-9_-]{10,}")) {
            throw new DeliveryException(Kind.REJECTED);
        }
        var body = ChannelCryptoSupport.JSON.createObjectNode().put("chat_id", Long.parseLong(target.chat()))
                .put("action", "typing");
        if (!target.thread().isBlank()) body.put("message_thread_id", Long.parseLong(target.thread()));
        http.post(http.base("TELEGRAM_API", "https://api.telegram.org") + "/bot" + token + "/sendChatAction",
                Map.of(), body, TIMEOUT);
    }

    void slack(Installation row, Target target, boolean clear) throws DeliveryException, InterruptedException {
        String operation = clear ? "remove" : "add";
        var response = http.post(http.base("SLACK_API", "https://slack.com/api") + "/reactions." + operation,
                Map.of("Authorization", "Bearer " + http.open(row, "bot_token_encrypted")),
                Map.of("name", "eyes", "channel", target.chat(), "timestamp", target.message()), TIMEOUT);
        if (!response.path("ok").asBoolean()
                && !(clear && "no_reaction".equals(response.path("error").asText()))) {
            throw new DeliveryException(Kind.REJECTED);
        }
    }

    void dingTalk(Installation row, Target target, boolean clear, boolean done)
            throws DeliveryException, InterruptedException {
        String api = http.base("DINGTALK_API", "https://api.dingtalk.com");
        var auth = http.post(api + "/v1.0/oauth2/accessToken", Map.of(),
                Map.of("appKey", row.app(), "appSecret", http.open(row, "app_secret_encrypted")), TIMEOUT);
        String token = auth.path("accessToken").asText("");
        if (token.isBlank()) throw new DeliveryException(Kind.REJECTED);
        var response = http.post(api + "/v1.0/robot/emotion/" + (clear ? "recall" : "reply"),
                Map.of("x-acs-dingtalk-access-token", token),
                Map.of("robotCode", row.config().path("robot_code").asText(row.app()), "openConversationId", target.chat(),
                        "openMsgId", target.message(), "emotionType", 1, "emotionName", done ? "Done" : "\u6536\u5230"), TIMEOUT);
        if (!response.path("success").asBoolean()) throw new DeliveryException(Kind.REJECTED);
    }

    String ticket(Installation row, String user, String context) throws DeliveryException, InterruptedException {
        return weixin(row, "getconfig", Map.of("ilink_user_id", user, "context_token", context))
                .path("typing_ticket").asText("");
    }

    void weixin(Installation row, String user, String ticket, boolean clear) throws DeliveryException, InterruptedException {
        weixin(row, "sendtyping", Map.of("ilink_user_id", user, "typing_ticket", ticket, "status", clear ? 2 : 1));
    }

    private JsonNode weixin(Installation row, String method, Map<String, Object> values)
            throws DeliveryException, InterruptedException {
        String base = ChannelBindingAndPlatformService.weixinBase(row.config().path("base_url").asText("https://ilinkai.weixin.qq.com"));
        String uin = Long.toString(Long.parseLong(ChannelCryptoSupport.randomHex(4), 16));
        var headers = Map.of("Authorization", "Bearer " + http.open(row, "bot_token_encrypted"),
                "AuthorizationType", "ilink_bot_token", "iLink-App-Id", "bot",
                "X-WECHAT-UIN", Base64.getEncoder().encodeToString(uin.getBytes(StandardCharsets.UTF_8)),
                "iLink-App-ClientVersion", Integer.toString(2 << 16 | 4 << 8 | 10));
        var body = new LinkedHashMap<>(values);
        body.put("base_info", Map.of("channel_version", "2.4.10", "bot_agent", "Multica"));
        var response = http.post(http.base("WEIXIN_API", base) + "/ilink/bot/" + method, headers, body, TIMEOUT);
        if (response.path("ret").asInt() != 0 || response.path("errcode").asInt() != 0) {
            throw new DeliveryException(Kind.REJECTED);
        }
        return response;
    }

    private record Endpoint(String url, String token) {
        @Override public String toString() { return "Lark reactions"; }
    }

    private Endpoint lark(Installation row, String message) throws DeliveryException, InterruptedException {
        if (!message.matches("[a-zA-Z0-9_-]+")) throw new DeliveryException(Kind.REJECTED);
        String api = http.base("LARK_OPEN", "lark".equals(row.config().path("region").asText())
                ? "https://open.larksuite.com" : "https://open.feishu.cn");
        var auth = http.post(api + "/open-apis/auth/v3/tenant_access_token/internal", Map.of(),
                Map.of("app_id", row.app(), "app_secret", http.open(row, "app_secret_encrypted")), TIMEOUT);
        String token = auth.path("tenant_access_token").asText("");
        if (token.isBlank() || auth.path("code").asInt() != 0) throw new DeliveryException(Kind.REJECTED);
        return new Endpoint(api + "/open-apis/im/v1/messages/" + message + "/reactions", token);
    }

    String addLark(Installation row, String message) throws DeliveryException, InterruptedException {
        var endpoint = lark(row, message);
        var result = http.post(endpoint.url(), Map.of("Authorization", "Bearer " + endpoint.token()),
                Map.of("reaction_type", Map.of("emoji_type", "Typing")), TIMEOUT);
        String id = result.at("/data/reaction_id").asText("");
        if (result.path("code").asInt(-1) != 0 || id.isBlank()) throw new DeliveryException(Kind.UNKNOWN);
        return id;
    }

    void clearLark(Installation row, String message, String reaction) throws DeliveryException, InterruptedException, IOException {
        var endpoint = lark(row, message);
        if (!reaction.isEmpty() && remove(endpoint, reaction)) return;
        String page = "";
        for (int i = 0; i < 50; i++) {
            String query = "?page_size=50&reaction_type=Typing" + (page.isEmpty() ? ""
                    : "&page_token=" + URLEncoder.encode(page, StandardCharsets.UTF_8));
            var result = http.send(endpoint.url() + query, Map.of("Authorization", "Bearer " + endpoint.token()),
                    null, "", TIMEOUT);
            if (result.path("code").asInt(-1) != 0 || !result.path("data").isObject()) throw new DeliveryException(Kind.UNKNOWN);
            for (var item : result.at("/data/items")) {
                String id = item.path("reaction_id").asText("");
                if (!reaction.isEmpty()) {
                    if (reaction.equals(id)) throw new DeliveryException(Kind.RETRY);
                } else if ("app".equals(item.at("/operator/operator_type").asText())
                        && row.app().equals(item.at("/operator/operator_id").asText())
                        && "Typing".equals(item.at("/reaction_type/emoji_type").asText()) && !remove(endpoint, id)) {
                    throw new DeliveryException(Kind.RETRY);
                }
            }
            if (!result.at("/data/has_more").asBoolean()) return;
            String next = result.at("/data/page_token").asText("");
            if (next.isBlank() || next.equals(page)) break;
            page = next;
        }
        throw new DeliveryException(Kind.RETRY);
    }

    private boolean remove(Endpoint endpoint, String id) throws IOException, InterruptedException {
        if (!id.matches("[a-zA-Z0-9_-]+")) return false;
        var request = HttpRequest.newBuilder(URI.create(endpoint.url() + "/" + id)).timeout(TIMEOUT)
                .header("Authorization", "Bearer " + endpoint.token()).DELETE().build();
        var response = client.send(request, ProviderResponses.bounded(1 << 20, TIMEOUT));
        if (response.statusCode() != 200) return false;
        var body = ChannelCryptoSupport.JSON.readTree(response.body());
        return body != null && body.path("code").asInt(-1) == 0;
    }
}
