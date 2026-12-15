package ai.multica.server.autopilots;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Structured HTTP exception for autopilot and webhook endpoints.
 */
public final class AutopilotApiException extends RuntimeException {
    private static final DateTimeFormatter RFC3339 =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

    private final int status;
    private final Map<String, Object> body;
    private final Map<String, String> headers;

    public AutopilotApiException(int status, Map<String, Object> body) {
        this(status, body, Map.of());
    }

    public AutopilotApiException(int status, Map<String, Object> body, Map<String, String> headers) {
        super(body != null && body.get("error") instanceof String s ? s : "http " + status);
        this.status = status;
        this.body = body == null ? Map.of() : body;
        this.headers = headers == null ? Map.of() : headers;
    }

    public int status() {
        return status;
    }

    public Map<String, Object> body() {
        return body;
    }

    public Map<String, String> headers() {
        return headers;
    }

    public static AutopilotApiException of(int status, String error) {
        Map<String, Object> payload = new LinkedHashMap<>(2);
        payload.put("error", error);
        return new AutopilotApiException(status, payload);
    }

    public static AutopilotApiException of(int status, String error, String code) {
        Map<String, Object> payload = new LinkedHashMap<>(4);
        payload.put("error", error);
        if (code != null && !code.isBlank()) {
            payload.put("code", code);
        }
        return new AutopilotApiException(status, payload);
    }

    public static AutopilotApiException fieldTooLong(String field, int maxChars, int actualChars) {
        Map<String, Object> payload = new LinkedHashMap<>(6);
        payload.put("error", field + " must be at most " + maxChars + " characters");
        payload.put("code", "field_too_long");
        payload.put("field", field);
        payload.put("max_chars", maxChars);
        payload.put("actual_chars", actualChars);
        return new AutopilotApiException(413, payload);
    }

    public static AutopilotApiException quotaExceeded(long used, long reserved, long limit, Instant resetAt) {
        long retryAfter = 1L;
        if (resetAt != null) {
            long secs = Duration.between(Instant.now(), resetAt).getSeconds();
            retryAfter = Math.max(1L, secs);
        }
        Map<String, Object> payload = new LinkedHashMap<>(6);
        payload.put("reason_code", "quota_exceeded");
        payload.put("used", used);
        payload.put("reserved", reserved);
        payload.put("limit", limit);
        if (resetAt != null) {
            payload.put("reset_at", RFC3339.format(resetAt));
        }
        return new AutopilotApiException(429, payload, Map.of("Retry-After", Long.toString(retryAfter)));
    }

    public static AutopilotApiException rateLimited(long retryAfterSeconds) {
        long secs = Math.max(1L, retryAfterSeconds);
        return new AutopilotApiException(
                429,
                Map.of("error", "rate limit exceeded"),
                Map.of("Retry-After", Long.toString(secs)));
    }
}
