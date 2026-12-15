package ai.multica.server.cloud;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Outbound HTTP request descriptor for {@link CloudClient}.
 */
public record CloudRequest(
        String method,
        String path,
        Map<String, List<String>> query,
        String rawQuery,
        byte[] body,
        String userId,
        String requestId,
        String op,
        Map<String, List<String>> headers,
        Duration timeout,
        Integer maxResponseBodyBytes) {

    public CloudRequest {
        Objects.requireNonNull(method, "method must not be null");
        Objects.requireNonNull(path, "path must not be null");
        query = copyMultiMap(query);
        headers = copyMultiMap(headers);
        body = body == null ? null : body.clone();
    }

    @Override
    public byte[] body() {
        return body == null ? null : body.clone();
    }

    byte[] unsafeBody() {
        return body;
    }

    public static CloudRequest get(String path) {
        return builder("GET", path).build();
    }

    public static CloudRequest post(String path, byte[] body) {
        return builder("POST", path).body(body).build();
    }

    public static Builder builder(String method, String path) {
        return new Builder(method, path);
    }

    private static Map<String, List<String>> copyMultiMap(Map<String, List<String>> source) {
        if (source == null || source.isEmpty()) {
            return Map.of();
        }
        Map<String, List<String>> copy = new LinkedHashMap<>(source.size());
        for (Map.Entry<String, List<String>> entry : source.entrySet()) {
            if (entry.getKey() != null && entry.getValue() != null) {
                copy.put(entry.getKey(), List.copyOf(entry.getValue()));
            }
        }
        return Collections.unmodifiableMap(copy);
    }

    public static final class Builder {
        private final String method;
        private final String path;
        private final Map<String, List<String>> query = new LinkedHashMap<>();
        private String rawQuery;
        private byte[] body;
        private String userId;
        private String requestId;
        private String op;
        private final Map<String, List<String>> headers = new LinkedHashMap<>();
        private Duration timeout;
        private Integer maxResponseBodyBytes;

        private Builder(String method, String path) {
            this.method = Objects.requireNonNull(method, "method must not be null");
            this.path = Objects.requireNonNull(path, "path must not be null");
        }

        public Builder queryParam(String name, String value) {
            Objects.requireNonNull(name, "query param name must not be null");
            query.computeIfAbsent(name, k -> new ArrayList<>()).add(value == null ? "" : value);
            return this;
        }

        public Builder query(Map<String, List<String>> params) {
            query.clear();
            if (params != null) {
                params.forEach((k, v) -> {
                    if (k != null && v != null) {
                        query.put(k, new ArrayList<>(v));
                    }
                });
            }
            return this;
        }

        public Builder rawQuery(String rawQuery) {
            this.rawQuery = rawQuery;
            return this;
        }

        public Builder body(byte[] body) {
            this.body = body == null ? null : body.clone();
            return this;
        }

        public Builder userId(String userId) {
            this.userId = userId;
            return this;
        }

        public Builder requestId(String requestId) {
            this.requestId = requestId;
            return this;
        }

        public Builder op(String op) {
            this.op = op;
            return this;
        }

        public Builder header(String name, String value) {
            Objects.requireNonNull(name, "header name must not be null");
            if (value != null) {
                headers.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
            }
            return this;
        }

        public Builder headers(String name, List<String> values) {
            Objects.requireNonNull(name, "header name must not be null");
            if (values != null && !values.isEmpty()) {
                headers.put(name, new ArrayList<>(values));
            }
            return this;
        }

        public Builder headers(Map<String, List<String>> headers) {
            this.headers.clear();
            if (headers != null) {
                headers.forEach((k, v) -> {
                    if (k != null && v != null) {
                        this.headers.put(k, new ArrayList<>(v));
                    }
                });
            }
            return this;
        }

        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public Builder maxResponseBodyBytes(Integer maxResponseBodyBytes) {
            this.maxResponseBodyBytes = maxResponseBodyBytes;
            return this;
        }

        public CloudRequest build() {
            return new CloudRequest(
                    method,
                    path,
                    query,
                    rawQuery,
                    body,
                    userId,
                    requestId,
                    op,
                    headers,
                    timeout,
                    maxResponseBodyBytes);
        }
    }
}
