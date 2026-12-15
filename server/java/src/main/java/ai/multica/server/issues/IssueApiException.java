package ai.multica.server.issues;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * Typed HTTP failure thrown across issue, comment, task, and wakeup write services so transaction
 * boundaries roll back cleanly and controllers render exact Go-compatible JSON error bodies.
 */
final class IssueApiException extends RuntimeException {
    static final int ISSUE_TITLE_MAX_CHARS = 500;
    static final int ISSUE_DESCRIPTION_MAX_CHARS = 65_536;
    static final int COMMENT_CONTENT_MAX_CHARS = 65_536;
    static final int COMMENT_BODY_MAX_BYTES = 3 * 4 * COMMENT_CONTENT_MAX_CHARS + (64 << 10);

    private final int status;
    private final Map<String, Object> body;

    IssueApiException(int status, Map<String, Object> body) {
        super(String.valueOf(body.getOrDefault("error", "request failed")));
        this.status = status;
        this.body = Map.copyOf(body);
    }

    int status() {
        return status;
    }

    Map<String, Object> body() {
        return body;
    }

    ResponseEntity<Map<String, Object>> toResponse() {
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(body);
    }

    static IssueApiException of(int status, String error) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("error", error);
        return new IssueApiException(status, payload);
    }

    static IssueApiException ofCode(int status, String code, String error) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("error", error);
        if (code != null && !code.isEmpty()) {
            payload.put("code", code);
        }
        return new IssueApiException(status, payload);
    }

    static IssueApiException badRequest(String error) {
        return of(400, error);
    }

    static IssueApiException badRequest(String code, String error) {
        return ofCode(400, code, error);
    }

    static IssueApiException unauthorized(String error) {
        return of(401, error);
    }

    static IssueApiException forbidden(String error) {
        return of(403, error);
    }

    static IssueApiException forbidden(String code, String error) {
        return ofCode(403, code, error);
    }

    static IssueApiException notFound(String error) {
        return of(404, error);
    }

    static IssueApiException conflict(String error) {
        return of(409, error);
    }

    static IssueApiException conflict(String code, String error) {
        return ofCode(409, code, error);
    }

    static IssueApiException conflict(Map<String, Object> body) {
        return new IssueApiException(409, body);
    }

    static IssueApiException unprocessable(String error) {
        return of(422, error);
    }

    static IssueApiException unprocessable(String code, String error) {
        return ofCode(422, code, error);
    }

    static IssueApiException unprocessable(Map<String, Object> body) {
        return new IssueApiException(422, body);
    }

    static IssueApiException tooLarge(String error) {
        return of(413, error);
    }

    static IssueApiException internal(String error) {
        return of(500, error);
    }

    static IssueApiException badGateway(String error) {
        return of(502, error);
    }

    static IssueApiException fieldTooLong(String field, int maxChars, int actualChars) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("error", field + " must be at most " + maxChars + " characters");
        payload.put("code", "field_too_long");
        payload.put("field", field);
        payload.put("max_chars", maxChars);
        if (actualChars > 0) {
            payload.put("actual_chars", actualChars);
        }
        return new IssueApiException(413, payload);
    }

    static void checkMaxChars(String field, String value, int maxChars) {
        if (value == null) {
            return;
        }
        int actual = value.codePointCount(0, value.length());
        if (actual > maxChars) {
            throw fieldTooLong(field, maxChars, actual);
        }
    }

    static IssueApiException dispatchBlocked(String reasonCode, String error) {
        int httpStatus = switch (reasonCode) {
            case "invocation_not_allowed", "runtime_access_denied" -> 403;
            case "already_active" -> 409;
            default -> 422;
        };
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("error", error);
        payload.put("code", "dispatch_blocked");
        payload.put("reason_code", reasonCode);
        return new IssueApiException(httpStatus, payload);
    }
}
