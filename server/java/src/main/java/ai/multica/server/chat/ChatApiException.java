package ai.multica.server.chat;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.ResponseEntity;

/**
 * Typed HTTP error for Chat endpoints carrying status, message, and optional {@code code} or
 * {@code reason_code}.
 */
public final class ChatApiException extends RuntimeException {
    private final int status;
    private final String code;
    private final String reasonCode;

    private ChatApiException(int status, String message, String code, String reasonCode) {
        super(message);
        this.status = status;
        this.code = code;
        this.reasonCode = reasonCode;
    }

    public static ChatApiException of(int status, String message) {
        return new ChatApiException(status, message, null, null);
    }

    public static ChatApiException withCode(int status, String code, String message) {
        return new ChatApiException(status, message, code, null);
    }

    public static ChatApiException dispatchBlocked(int status, String reasonCode, String message) {
        return new ChatApiException(status, message, null, reasonCode);
    }

    public int status() {
        return status;
    }

    public ResponseEntity<Map<String, Object>> toResponse() {
        Map<String, Object> body = new LinkedHashMap<>(3);
        body.put("error", getMessage());
        if (code != null && !code.isEmpty()) {
            body.put("code", code);
        }
        if (reasonCode != null && !reasonCode.isEmpty()) {
            body.put("reason_code", reasonCode);
        }
        return ResponseEntity.status(status).body(body);
    }
}
