package ai.multica.server.channels;

import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import ai.multica.server.chat.ChatAccessSupport.TurnTaskContext;
import ai.multica.server.chat.ChatApiException;
import ai.multica.server.chat.ChatModels.ChatChannelHistoryView;
import ai.multica.server.chat.ChatModels.ChatChannelMessageView;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

/** Only a task's own session can select the Slack installation and channel. */
@Service
public class SlackChatHistory {
    private static final SqlcQueries CHANNEL = SqlcQueries.load("channel.sql");
    private static final String PROVENANCE = SqlcQueries.load("chat.sql").statement("ListChannelOutboundMessageIDsForContext");
    private static final Set<String> OPTIONAL = Set.of("missing_scope", "access_denied", "message_not_found", "channel_not_found");
    private final ProviderHttp http;
    private final JdbcClient jdbc;

    SlackChatHistory(ProviderHttp http, JdbcClient jdbc) {
        this.http = http;
        this.jdbc = jdbc;
    }

    private record Route(Installation installation, UUID binding, String key, String channel, String root,
                         String start, String end, boolean pending) {}
    private record Bounds(String start, String end, boolean pending) {}
    private record Item(String id, String user, String text, JsonNode message) {}
    private record Owner(UUID binding, String kind) {}

    public boolean configured() {
        return ChannelCryptoSupport.SecretBox.fromEnv(http.env, "MULTICA_SLACK_SECRET_KEY") != null;
    }

    /** A null result permits a local transcript fallback. An active Slack API failure remains a 502. */
    public ChatChannelHistoryView read(UUID workspace, TurnTaskContext turn, boolean thread, String threadId,
                                       String before, int limit) {
        Bounds context = turn.channelContextRevision() == null ? new Bounds("", "", false)
                : jdbc.sql(CHANNEL.statement("GetChannelChatContextGeneration")).param("chat_session_id", turn.chatSessionId())
                    .param("revision", turn.channelContextRevision())
                    .query((rs, i) -> new Bounds(string(rs, "history_start_message_id"), string(rs, "history_end_message_id"),
                            rs.getBoolean("history_boundary_pending")))
                    .optional().orElseThrow(() -> ChatApiException.of(404, "chat context generation not found"));
        if (!configured()) return null;
        var route = jdbc.sql("""
                SELECT i.*, b.id AS binding, b.channel_chat_id, b.last_thread_id, b.config->>'channel_id' AS channel,
                       b.history_start_message_id, b.history_end_message_id, b.history_boundary_pending
                  FROM channel_chat_session_binding b
                  JOIN chat_session s ON s.id=b.chat_session_id
                  JOIN agent_task_queue t ON t.chat_session_id=s.id AND t.agent_id=s.agent_id
                  JOIN channel_installation i ON i.id=b.installation_id AND i.workspace_id=s.workspace_id
                       AND i.agent_id=t.agent_id AND i.channel_type=b.channel_type
                 WHERE b.chat_session_id=? AND s.workspace_id=? AND b.channel_type='slack' AND i.status='active'
                       AND t.id=? AND t.agent_id=?
                """).params(turn.chatSessionId(), workspace, turn.taskId(), turn.agentId()).query((rs, i) -> {
                    String key = rs.getString("channel_chat_id");
                    String channel = string(rs, "channel");
                    String root = string(rs, "last_thread_id");
                    if (root.isEmpty() && key.contains(":")) root = key.substring(key.indexOf(':') + 1);
                    return new Route(ChannelTextGateway.read(rs), rs.getObject("binding", UUID.class), key,
                            channel.isBlank() ? key : channel, root, string(rs, "history_start_message_id"),
                            string(rs, "history_end_message_id"), rs.getBoolean("history_boundary_pending"));
                }).optional().orElse(null);
        if (route == null) return null;
        String topic = thread ? threadId == null || threadId.isEmpty() ? route.root() : threadId : "";
        String start = bound(context.start(), route.start(), true);
        String end = bound(context.end(), route.end(), false);
        if (context.pending() || route.pending() || !start.isEmpty() && !timestamp(start) || !end.isEmpty() && !timestamp(end)
                || timestamp(before) && !start.isEmpty() && compare(before, start) <= 0) {
            return new ChatChannelHistoryView(null, null, null, "slack", topic, List.of(), null, null);
        }
        try {
            return page(turn, route, thread, topic, timestamp(before) ? before : "", limit <= 0 ? 20 : Math.min(limit, 50),
                    start, end, context.start());
        } catch (DeliveryException unavailable) {
            throw ChatApiException.of(502, "failed to read channel history");
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw ChatApiException.of(502, "failed to read channel history");
        }
    }

    private ChatChannelHistoryView page(TurnTaskContext turn, Route route, boolean thread, String topic, String before,
            int limit, String start, String end, String contextStart) throws DeliveryException, InterruptedException {
        var parameters = new LinkedHashMap<String, String>();
        parameters.put("channel", route.channel());
        parameters.put("include_all_metadata", "true");
        parameters.put("limit", Integer.toString(limit));
        String latest = bound(before, end, false);
        if (!latest.isEmpty()) parameters.put("latest", latest);
        if (before.isBlank() && !start.isEmpty()) parameters.put("oldest", start);
        parameters.put("inclusive", Boolean.toString(before.isEmpty() && (!start.isEmpty() || !end.isEmpty())));
        if (!topic.isBlank()) parameters.put("ts", topic);
        var response = call(route, topic.isBlank() ? "conversations.history" : "conversations.replies", parameters, false);
        if (!response.path("messages").isArray()) throw new DeliveryException(Kind.UNKNOWN);
        var window = new ArrayList<JsonNode>();
        String oldest = "";
        for (var m : response.path("messages")) {
            String ts = m.path("ts").asText("");
            if (!timestamp(ts)) continue;
            oldest = bound(oldest, ts, false);
            if (!start.isBlank() && compare(ts, start) < 0 || !latest.isBlank() && compare(ts, latest) >= 0) continue;
            window.add(m);
        }
        boolean more = response.path("messages").size() >= limit || topic.isBlank()
                && (response.path("has_more").asBoolean() || !response.at("/response_metadata/next_cursor").asText("").isEmpty());
        String cursor = more && !oldest.isBlank() && (start.isEmpty() || compare(oldest, start) > 0)
                && (before.isEmpty() || compare(oldest, before) < 0) ? oldest : null;
        String bot = route.installation().config().path("bot_user_id").asText("");
        if (bot.isBlank()) throw new DeliveryException(Kind.REJECTED);
        String[] ids = window.stream().map(m -> m.path("ts").asText()).toArray(String[]::new);
        var owners = owners(route, ids);
        var allowed = allowed(turn, route, ids);
        var messages = new ArrayList<Item>();
        for (var m : window) {
            String id = m.path("ts").asText();
            String user = m.path("user").asText("");
            if (bot.equals(user) && allowed != null && !allowed.contains(id)) continue;
            var owner = owners.get(id);
            if (owner != null && (!route.binding().equals(owner.binding()) || "control_ack".equals(owner.kind()))) continue;
            if ("multica_channel_outbound".equals(m.at("/metadata/event_type").asText())) {
                String binding = m.at("/metadata/event_payload/binding_id").asText("");
                if ("control_ack".equals(m.at("/metadata/event_payload/kind").asText())
                        || !binding.isBlank() && !route.binding().toString().equals(binding)) continue;
            }
            String text = text(m);
            if (id.equals(route.start()) || id.equals(contextStart)) {
                String bare = text.replace("<@" + bot + ">", "").strip();
                String action = id.equals(route.start()) ? "/new" : "/clear";
                if (bare.equals(action)) continue;
                if (bare.startsWith(action) && bare.length() > action.length() && Character.isWhitespace(bare.charAt(action.length()))) {
                    text = bare.substring(action.length()).strip();
                }
            }
            if (!text.isEmpty()) messages.add(new Item(id, user, text, m));
        }
        messages.sort(Comparator.comparing(m -> new BigDecimal(m.id())));
        return normalized(route, messages, bot, thread, topic, cursor);
    }

    private Map<String, Owner> owners(Route route, String[] ids) {
        var result = new HashMap<String, Owner>();
        if (ids.length > 0) {
            jdbc.sql(CHANNEL.statement("ListChannelOutboundMessagesByIDs"))
                    .param("installation_id", route.installation().id())
                    .param("channel_message_ids", new SqlArrayValue("text", (Object[]) ids))
                    .query((rs, i) -> result.put(rs.getString("channel_message_id"),
                            new Owner(rs.getObject("binding_id", UUID.class), rs.getString("outbound_kind")))).list();
        }
        return result;
    }

    private Set<String> allowed(TurnTaskContext turn, Route route, String[] ids) {
        if (turn.channelContextRevision() == null || turn.channelContextRevision() <= 1) return null;
        var result = new HashSet<String>();
        if (ids.length > 0) {
            for (String key : new HashSet<>(List.of(route.channel(), route.key()))) {
                result.addAll(jdbc.sql(PROVENANCE).param("chat_session_id", turn.chatSessionId())
                        .param("channel_type", "slack").param("installation_id", route.installation().id())
                        .param("channel_chat_id", key).param("channel_context_revision", turn.channelContextRevision())
                        .param("candidate_message_ids", new SqlArrayValue("text", (Object[]) ids)).query(String.class).list());
            }
        }
        return result;
    }

    private ChatChannelHistoryView normalized(Route route, List<Item> items, String bot, boolean thread, String topic,
                                               String cursor) throws InterruptedException {
        String users = items.stream().map(Item::user).filter(id -> !id.isEmpty() && !id.equals(bot))
                .distinct().collect(Collectors.joining(","));
        var names = new HashMap<String, String>();
        boolean optionalMetadata = true;
        if (!users.isEmpty()) {
            try {
                var response = call(route, "users.info", Map.of("users", users, "include_locale", "true"), true);
                for (var user : response.path("users")) {
                    String label = user.at("/profile/display_name").asText("");
                    if (label.isEmpty()) label = user.path("real_name").asText("");
                    if (label.isEmpty()) label = user.path("name").asText("");
                    if (!label.isBlank()) names.put(user.path("id").asText(""), label);
                }
            } catch (DeliveryException unavailable) {
                optionalMetadata = false;
            }
        }
        var messages = new ArrayList<ChatChannelMessageView>();
        int anonymous = 0;
        for (var item : items) {
            boolean own = item.user().equals(bot);
            var node = item.message();
            String key = item.user().isBlank() ? "bot:" + node.path("bot_id").asText("") : item.user();
            String author = own ? "Bot" : names.getOrDefault(key, node.path("username").asText(""));
            if (author.isBlank()) author = "User " + ++anonymous;
            names.putIfAbsent(key, author);
            int replies = thread ? 0 : Math.max(0, node.path("reply_count").asInt());
            messages.add(new ChatChannelMessageView(item.id(), author, item.user(), own ? "assistant" : "user",
                    item.text(), item.id(), replies == 0 ? null : item.id(), replies, replies == 0 ? null
                    : node.path("latest_reply").asText("")));
        }
        String channel = thread && route.channel().matches("[CGD][A-Z0-9]{1,63}") ? route.channel() : null;
        String name = null;
        String link = null;
        if (channel != null && optionalMetadata) {
            try {
                if (!topic.isEmpty()) {
                    JsonNode response = call(route, "chat.getPermalink", Map.of("channel", channel, "message_ts", topic), true);
                    link = safeLink(channel, response.path("permalink").asText(""));
                }
                var info = call(route, "conversations.info", Map.of("channel", channel), true).path("channel");
                if (channel.equals(info.path("id").asText())) {
                    String value = info.path("name").asText("");
                    if (value.codePointCount(0, value.length()) <= 80 && value.chars().noneMatch(Character::isISOControl)) name = value;
                }
            } catch (DeliveryException optionalFailure) {
                // Permission and metadata failures must not discard an already-authorized page.
            }
        }
        return new ChatChannelHistoryView(channel, name, link, "slack", topic, messages, cursor, null);
    }

    private JsonNode call(Route route, String method, Map<String, String> values, boolean metadata)
            throws DeliveryException, InterruptedException {
        String token = http.open(route.installation(), "bot_token_encrypted");
        String encoded = values.entrySet().stream()
                .map(e -> e.getKey() + "=" + URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8))
                .collect(Collectors.joining("&"));
        var response = http.send(http.base("SLACK_API", "https://slack.com/api") + "/" + method,
                Map.of("Authorization", "Bearer " + token), encoded.getBytes(StandardCharsets.UTF_8),
                "application/x-www-form-urlencoded", Duration.ofSeconds(metadata ? 2 : 10));
        if (response.path("ok").asBoolean()) return response;
        if (metadata && OPTIONAL.contains(response.path("error").asText(""))) {
            return ChannelCryptoSupport.JSON.createObjectNode();
        }
        throw new DeliveryException(Kind.REJECTED);
    }

    static String safeLink(String channel, String value) {
        if (value.isBlank() || value.length() > 2048 || !channel.matches("[CGD][A-Z0-9]{1,63}")) return null;
        try {
            URI uri = URI.create(value);
            String host = uri.getHost() == null ? "" : uri.getHost().toLowerCase(Locale.ROOT);
            if (!"https".equals(uri.getScheme()) || uri.getUserInfo() != null || uri.getPort() != -1 || uri.getFragment() != null
                    || !(host.endsWith(".slack.com") || host.endsWith(".slack-gov.com"))
                    || !uri.getRawPath().matches("/archives/" + channel + "/p[0-9]+")) return null;
            if (uri.getRawQuery() != null) {
                var seen = new HashSet<String>();
                for (String entry : uri.getRawQuery().split("&")) {
                    var pair = entry.split("=", 2);
                    if (pair.length != 2 || !seen.add(pair[0])) return null;
                    String param = URLDecoder.decode(pair[1], StandardCharsets.UTF_8);
                    if (!("cid".equals(pair[0]) && channel.equals(param) || "thread_ts".equals(pair[0]) && timestamp(param))) return null;
                }
            }
            return value;
        } catch (IllegalArgumentException malformed) {
            return null;
        }
    }

    private static String text(JsonNode message) {
        String plain = message.path("text").asText("").strip();
        if (!plain.isEmpty()) return plain;
        List<String> parts = new ArrayList<>();
        for (var item : message.path("attachments")) {
            var fields = new ArrayList<String>();
            for (String key : List.of("pretext", "title", "text")) add(fields, item.path(key).asText(""));
            for (var field : item.path("fields")) add(fields, field.path("title").asText("") + " " + field.path("value").asText(""));
            if (fields.isEmpty()) add(fields, item.path("fallback").asText(""));
            if (fields.isEmpty()) blocks(item.path("blocks"), fields);
            parts.addAll(fields);
        }
        if (parts.isEmpty()) blocks(message.path("blocks"), parts);
        String text = String.join("\n", parts).strip();
        return text.codePointCount(0, text.length()) <= 4000 ? text : text.substring(0, text.offsetByCodePoints(0, 4000));
    }

    private static void blocks(JsonNode blocks, List<String> parts) {
        for (var block : blocks) {
            switch (block.path("type").asText("")) {
                case "section", "header", "markdown" -> {
                    add(parts, block.at("/text/text").asText(block.path("text").asText("")));
                    for (var field : block.path("fields")) add(parts, field.path("text").asText(""));
                }
                case "context" -> {
                    for (var part : block.path("elements")) add(parts, part.path("text").asText(""));
                }
                case "rich_text" -> richText(block, parts, 0);
            }
        }
    }

    private static void richText(JsonNode item, List<String> parts, int depth) {
        if (depth > 4) return;
        StringBuilder line = new StringBuilder();
        for (var element : item.path("elements")) {
            switch (element.path("type").asText("")) {
                case "text" -> line.append(element.path("text").asText(""));
                case "link" -> line.append(element.path("text").asText(element.path("url").asText("")));
                default -> richText(element, parts, depth + 1);
            }
        }
        add(parts, line.toString());
    }

    private static void add(List<String> output, String value) {
        if (!value.isBlank()) output.add(value.strip());
    }

    private static String string(ResultSet rs, String name) throws SQLException {
        return java.util.Objects.toString(rs.getString(name), "");
    }

    private static boolean timestamp(String value) {
        return value != null && value.length() <= 64 && value.matches("[0-9]+\\.[0-9]+");
    }

    private static int compare(String left, String right) {
        return new BigDecimal(left).compareTo(new BigDecimal(right));
    }

    private static String bound(String left, String right, boolean maximum) {
        if (left.isEmpty()) return right;
        if (right.isEmpty()) return left;
        if (!timestamp(left) || !timestamp(right)) return "pending";
        return (compare(left, right) > 0) == maximum ? left : right;
    }
}
