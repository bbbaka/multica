package ai.multica.server.chat;

import ai.multica.server.chat.ChatModels.QuickActionPillView;
import ai.multica.server.redact.Redact;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.springframework.core.io.ClassPathResource;

final class ChatQuickActionText {
    private static final ObjectMapper JSON = new ObjectMapper();
    static final String SYSTEM = resource("system");
    private static final String LANGUAGE = resource("language");
    private static final String FENCE = "```";

    private ChatQuickActionText() {}

    private static String resource(String name) {
        try {
            return new ClassPathResource("chat_quick_actions/" + name + ".txt")
                    .getContentAsString(StandardCharsets.UTF_8).stripTrailing();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    record Message(UUID task, String role, String kind, String content, String previous) {}

    /** The page is newest first, strictly before the delivered assistant message. */
    static String prompt(List<Message> page, Message target, UUID inputOwner) {
        var answered = new HashSet<UUID>();
        answered.add(target.task());
        answered.add(inputOwner);
        for (var row : page) {
            if ("assistant".equals(row.role()) && row.task() != null) answered.add(row.task());
        }
        var turns = new ArrayList<Message>();
        turns.add(target);
        for (var row : page) {
            if (turns.size() == 6) break;
            if ("user".equals(row.role()) && row.task() != null && !answered.contains(row.task())) continue;
            if ("message".equals(row.kind()) && !row.content().isBlank()) turns.add(row);
        }

        var seen = new LinkedHashMap<String, String>();
        for (var turn : turns) {
            if (turn.previous() == null || seen.size() >= 6) continue;
            try {
                JsonNode previous = JSON.readTree(turn.previous());
                if (!previous.isArray()) continue;
                for (JsonNode action : previous) {
                    String label = action.path("label").asText("").strip();
                    if (!label.isEmpty()) seen.putIfAbsent(label.toLowerCase(Locale.ROOT), label);
                    if (seen.size() == 6) break;
                }
            } catch (IOException ignored) {
                // A malformed historical suggestion must not block the next turn.
            }
        }

        var text = new StringBuilder("CONVERSATION (oldest first):\n");
        for (var turn : turns.reversed()) {
            String content = turn.content().strip();
            int size = content.codePointCount(0, content.length());
            if (turn == target && size > 3000) {
                content = content.substring(0, content.offsetByCodePoints(0, 2000)) + "\n…[truncated]…\n"
                        + content.substring(content.offsetByCodePoints(content.length(), -1000));
            } else if (turn != target && size > 800) {
                content = content.substring(0, content.offsetByCodePoints(0, 800)) + "…";
            }
            text.append("user".equals(turn.role()) ? "[user]: " : "[agent]: ").append(content).append('\n');
        }
        text.append("\nALREADY SUGGESTED (do not repeat or paraphrase):\n");
        if (seen.isEmpty()) text.append("(none)\n");
        for (String label : seen.values()) text.append("- ").append(label).append('\n');
        return text.append('\n').append(LANGUAGE)
                .append("\n\nProduce the follow-up suggestions for the latest agent reply.").toString();
    }

    static List<QuickActionPillView> parse(String raw) {
        if (raw == null || raw.isBlank()) return List.of();
        String text = raw.strip();
        var actions = decode(text);
        if (actions != null) return actions;
        int open = text.indexOf(FENCE);
        if (open >= 0) {
            int start = text.indexOf('\n', open + FENCE.length());
            int end = text.indexOf(FENCE, start + 1);
            if (start >= 0 && end > start) {
                actions = decode(text.substring(start + 1, end).strip());
                if (actions != null) return actions;
            }
        }
        int start = text.indexOf('[');
        int end = text.lastIndexOf(']');
        if (start >= 0 && end > start) actions = decode(text.substring(start, end + 1));
        return actions == null ? List.of() : actions;
    }

    // A complete empty response is valid. Null lets the caller try a fenced or embedded answer.
    private static List<QuickActionPillView> decode(String text) {
        try (JsonParser parser = JSON.createParser(text)) {
            JsonNode node = JSON.readTree(parser);
            if (node == null) return null;
            if (node.isObject()) node = node.path("actions");
            if (!node.isArray()) return null;
            var result = new ArrayList<QuickActionPillView>();
            var seen = new HashSet<String>();
            boolean primary = false;
            for (JsonNode item : node) {
                if (item.isNull()) continue;
                if (!item.isObject() || item.hasNonNull("label") && !item.get("label").isTextual()
                        || item.hasNonNull("prompt") && !item.get("prompt").isTextual()
                        || item.hasNonNull("primary") && !item.get("primary").isBoolean()) return null;
                if (result.size() == 3) continue;
                String label = shorten(item.path("label").asText("").replaceAll("(?U)\\s+", " ").strip(), 80);
                if (label.isEmpty() || !seen.add(label.toLowerCase(Locale.ROOT))) continue;
                String prompt = item.path("prompt").asText("").strip();
                boolean selected = !primary && item.path("primary").asBoolean();
                primary |= selected;
                result.add(new QuickActionPillView(Redact.text(label),
                        Redact.text(prompt.isEmpty() ? label : shorten(prompt, 500)), selected));
            }
            if (result.isEmpty() && parser.currentLocation().getCharOffset() < text.length()) return null;
            if (!result.isEmpty() && !primary) {
                var first = result.getFirst();
                result.set(0, new QuickActionPillView(first.label(), first.prompt(), true));
            }
            return result;
        } catch (IOException ignored) {
            return null;
        }
    }

    private static String shorten(String text, int max) {
        return text.codePointCount(0, text.length()) <= max ? text
                : text.substring(0, text.offsetByCodePoints(0, max - 1)) + "…";
    }
}
