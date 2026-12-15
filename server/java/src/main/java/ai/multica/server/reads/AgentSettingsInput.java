package ai.multica.server.reads;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonToken;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

// Retain the original bytes for the builder's draft size check and opaque JSONB payloads.
record AgentSettingsInput(String name, String data, int size, boolean object, boolean empty) {
    private static final JsonFactory JSON = new JsonFactory();

    static AgentSettingsInput read(HttpServletRequest request, String field) throws IOException {
        byte[] bytes = request.getInputStream().readAllBytes();
        String name = "";
        String data = null;
        int size = 0;
        boolean object = false;
        boolean empty = false;
        try (var parser = JSON.createParser(bytes)) {
            var first = parser.nextToken();
            if (first == JsonToken.VALUE_NULL) {
                return new AgentSettingsInput("", null, 0, false, true);
            }
            if (first != JsonToken.START_OBJECT) {
                throw new IOException("Expected a JSON object");
            }
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String key = parser.currentName();
                var token = parser.nextToken();
                if (field.equalsIgnoreCase(key)) {
                    long start = parser.currentTokenLocation().getByteOffset();
                    parser.skipChildren();
                    parser.finishToken();
                    long end = parser.currentLocation().getByteOffset();
                    if (start < 0 || end < start || end > bytes.length) {
                        throw new IOException("Expected UTF-8 input");
                    }
                    size = (int) (end - start);
                    data = new String(bytes, (int) start, size, StandardCharsets.UTF_8);
                    object = token == JsonToken.START_OBJECT;
                    empty = token == JsonToken.VALUE_NULL || object && data.indexOf('"') < 0;
                } else if ("config".equals(field) && "name".equalsIgnoreCase(key)) {
                    if (token == JsonToken.VALUE_STRING) {
                        name = parser.getText().strip();
                    } else if (token != JsonToken.VALUE_NULL) {
                        throw new IOException("Expected a string name");
                    }
                } else {
                    parser.skipChildren();
                }
            }
        }
        return new AgentSettingsInput(name, data, size, object, empty);
    }

    @Override
    public String toString() {
        return "AgentSettingsInput[size=" + size + "]";
    }
}
