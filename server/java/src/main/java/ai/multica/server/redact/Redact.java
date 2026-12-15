package ai.multica.server.redact;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.TextNode;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.regex.Pattern;

/** Mirrors pkg/redact for provider output before persistence and realtime publication. */
public final class Redact {
    private Redact() {}

    private record Rule(Pattern pattern, String replacement) {}

    private static final List<Rule> RULES = List.of(
            new Rule(Pattern.compile("\\bAKIA[0-9A-Z]{16}\\b"), "[REDACTED AWS KEY]"),
            new Rule(Pattern.compile("(?i)(?:aws_secret_access_key|secret_?access_?key)\\s*[=:]\\s*[A-Za-z0-9/+=]{40}"), "[REDACTED AWS SECRET]"),
            new Rule(Pattern.compile("(?s)-----BEGIN[A-Z\\s]*PRIVATE KEY-----.*?-----END[A-Z\\s]*PRIVATE KEY-----"), "[REDACTED PRIVATE KEY]"),
            new Rule(Pattern.compile("\\b(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{36,255}\\b"), "[REDACTED GITHUB TOKEN]"),
            new Rule(Pattern.compile("\\bgithub_pat_[A-Za-z0-9_]{20,255}\\b"), "[REDACTED GITHUB TOKEN]"),
            new Rule(Pattern.compile("\\bsk-[A-Za-z0-9_-]{20,}\\b"), "[REDACTED API KEY]"),
            new Rule(Pattern.compile("\\bxox[bporase]-[A-Za-z0-9\\-]{10,}\\b"), "[REDACTED SLACK TOKEN]"),
            new Rule(Pattern.compile("\\bxapp-[A-Za-z0-9-]{10,}\\b"), "[REDACTED SLACK TOKEN]"),
            new Rule(Pattern.compile("\\bglpat-[A-Za-z0-9_-]{20,}\\b"), "[REDACTED GITLAB TOKEN]"),
            new Rule(Pattern.compile("(?:\\b|(\\\\[bfnrt]))(?:mat|mul|mdt|mcn)_[0-9a-fA-F]{40}\\b"), "$1[REDACTED_MULTICA_TOKEN]"),
            new Rule(Pattern.compile("\\bAIza[0-9A-Za-z_-]{35}([^0-9A-Za-z_-]|$)"), "[REDACTED GOOGLE API KEY]$1"),
            new Rule(Pattern.compile("\\b(?:sk|rk)_live_[0-9A-Za-z]{16,}\\b"), "[REDACTED STRIPE KEY]"),
            new Rule(Pattern.compile("\\bey[A-Za-z0-9_-]{10,}\\.[A-Za-z0-9_-]{10,}\\.[A-Za-z0-9_-]{10,}\\b"), "[REDACTED JWT]"),
            new Rule(Pattern.compile("(?i)\\bBearer\\s+[A-Za-z0-9\\-._~+/]+=*\\b"), "Bearer [REDACTED]"),
            new Rule(Pattern.compile("(?i)(?:postgres|mysql|mongodb|redis|amqp)(?:ql)?://[^:\\s]+:[^@\\s]+@"), "[REDACTED CONNECTION STRING]@"),
            new Rule(Pattern.compile("(?i)(?:API_KEY|API_SECRET|SECRET_KEY|SECRET|ACCESS_TOKEN|AUTH_TOKEN|PRIVATE_KEY|DATABASE_URL|DB_PASSWORD|DB_URL|REDIS_URL|PASSWORD|TOKEN)\\s*[=:]\\s*\\S+"), "[REDACTED CREDENTIAL]"));

    private static final Pattern BASE64 = Pattern.compile("[A-Za-z0-9+/_-]{20,}+(?:\\r?\\n[A-Za-z0-9+/_-]{4,}+)*+={0,2}");
    private static final Pattern NON_TEXT = Pattern.compile("[\\x00-\\x08\\x0b\\x0c\\x0e-\\x1f\\x7f\\ufffd]++");

    public static String text(String value) {
        return text(value, 0);
    }

    private static String text(String value, int depth) {
        if (value == null || value.isEmpty()) return value;
        for (var rule : RULES) value = rule.pattern().matcher(value).replaceAll(rule.replacement());
        if (depth >= 2) return value;
        return BASE64.matcher(value).replaceAll(match -> hidesSecret(match.group(), depth)
                ? "[REDACTED BASE64 SECRET]" : match.group());
    }

    // Leading words and wrapped lines can share the alphabet. Check all four
    // alignments and scan only printable stretches, bounded by size and nesting.
    private static boolean hidesSecret(String encoded, int depth) {
        String compact = encoded.replace("\n", "").replace("\r", "").replace("=", "");
        if (compact.length() < 24 || compact.length() > (1 << 20)
                || compact.chars().noneMatch(Character::isLowerCase)
                || compact.chars().noneMatch(Character::isUpperCase)) return false;
        compact = compact.replace('-', '+').replace('_', '/');
        for (int shift = 0; shift < 4; shift++) {
            int end = compact.length() - (compact.length() - shift) % 4;
            byte[] decoded = Base64.getDecoder().decode(compact.substring(shift, end));
            for (String part : NON_TEXT.split(new String(decoded, StandardCharsets.UTF_8))) {
                if (part.length() >= 4 && part.getBytes(StandardCharsets.UTF_8).length >= 12
                        && !text(part, depth + 1).equals(part)) return true;
            }
        }
        return false;
    }

    /** Copy the input tree without mutating the caller's original tool arguments. */
    public static JsonNode input(JsonNode node) {
        return input(node, 0);
    }

    private static JsonNode input(JsonNode node, int depth) {
        if (node == null) return null;
        if (depth >= 32) return TextNode.valueOf("[REDACTED DEPTH LIMIT]");
        if (node.isTextual()) return TextNode.valueOf(text(node.asText().replace("\0", "")));
        if (node.isObject()) {
            var out = JsonNodeFactory.instance.objectNode();
            node.fields().forEachRemaining(field -> out.set(field.getKey().replace("\0", ""), input(field.getValue(), depth + 1)));
            return out;
        }
        if (node.isArray()) {
            var out = JsonNodeFactory.instance.arrayNode();
            node.forEach(item -> out.add(input(item, depth + 1)));
            return out;
        }
        return node;
    }
}
