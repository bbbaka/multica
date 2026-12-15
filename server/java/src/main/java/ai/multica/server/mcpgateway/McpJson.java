package ai.multica.server.mcpgateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.nio.charset.StandardCharsets;

final class McpJson {
    private McpJson() {}

    static String text(JsonNode input, String field) {
        return input.path(field).isTextual() ? input.path(field).textValue() : "";
    }

    static String required(JsonNode input, String field) {
        String value = text(input, field).strip();
        if (value.isEmpty()) throw new Failure(field + " is required");
        return value;
    }

    static int number(JsonNode input, String field, int fallback) {
        var node = input.path(field);
        return node.isNumber() ? node.intValue() : fallback;
    }

    static boolean flag(JsonNode input, String field, boolean fallback) {
        var node = input.path(field);
        return node.isBoolean() ? node.booleanValue() : fallback;
    }

    static String quote(String value) {
        return TextNode.valueOf(value).toString();
    }

    static ObjectNode pick(JsonNode node, String... fields) {
        ObjectNode selected = JsonNodeFactory.instance.objectNode();
        for (var field : fields) {
            if (node.hasNonNull(field)) selected.set(field, node.get(field));
        }
        return selected;
    }

    static String truncate(String text, int budget, int cut, String suffix) {
        var bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= budget) return text;
        while (cut > 0 && (bytes[cut] & 0xc0) == 0x80) cut--;
        return new String(bytes, 0, cut, StandardCharsets.UTF_8) + suffix;
    }

    static final class Failure extends RuntimeException {
        Failure(String message) { super(message); }
    }
}
