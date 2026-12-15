package ai.multica.server.cloud;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Upstream HTTP response returned by {@link CloudClient#request(CloudRequest)}.
 */
public record CloudResponse(int statusCode, Map<String, List<String>> headers, byte[] body) {

    public CloudResponse {
        if (headers == null || headers.isEmpty()) {
            headers = Map.of();
        } else {
            Map<String, List<String>> copy = new LinkedHashMap<>(headers.size());
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    copy.put(entry.getKey(), List.copyOf(entry.getValue()));
                }
            }
            headers = Collections.unmodifiableMap(copy);
        }
        body = body == null ? new byte[0] : body.clone();
    }

    @Override
    public byte[] body() {
        return body.clone();
    }

    byte[] unsafeBody() {
        return body;
    }

    public String bodyText() {
        return new String(body, StandardCharsets.UTF_8);
    }

    public String firstHeader(String name) {
        if (name == null) {
            return null;
        }
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (name.equalsIgnoreCase(entry.getKey()) && !entry.getValue().isEmpty()) {
                return entry.getValue().get(0);
            }
        }
        return null;
    }

    public List<String> headerValues(String name) {
        if (name == null) {
            return List.of();
        }
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (name.equalsIgnoreCase(entry.getKey())) {
                return entry.getValue();
            }
        }
        return List.of();
    }
}
