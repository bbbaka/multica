package ai.multica.server.cloud;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * Unchecked exception carrying fail-closed seat capacity errors and their exact HTTP responses.
 */
public final class SeatCapacityException extends RuntimeException {

    public static final String CODE_UNAVAILABLE = "seat_capacity_unavailable";
    public static final String MESSAGE_UNAVAILABLE =
            "Member capacity could not be verified. Please try again.";

    public static final String CODE_RATE_LIMITED = "seat_capacity_rate_limited";
    public static final String MESSAGE_RATE_LIMITED =
            "Member capacity is busy. Please retry shortly.";

    public static final String CODE_FULL = "seat_capacity_full";
    public static final String MESSAGE_FULL =
            "No purchased member seats are available. Add seats in Billing before adding another member.";

    public static final String CODE_OVERCOMMITTED = "seat_capacity_overcommitted";
    public static final String MESSAGE_OVERCOMMITTED =
            "Workspace members exceed purchased seats. Add enough seats or remove members before adding another member.";

    public static final String RATE_LIMIT_SCOPE_GLOBAL = "global";
    public static final String RATE_LIMIT_SCOPE_WORKSPACE = "workspace";

    public enum Kind {
        UNAVAILABLE,
        RATE_LIMITED,
        CAPACITY_FULL,
        CAPACITY_OVERCOMMITTED
    }

    private final Kind kind;
    private final int upstreamStatusCode;
    private final String upstreamCode;
    private final String upstreamMessage;
    private final Duration retryAfter;
    private final String rateLimitScope;

    private SeatCapacityException(
            Kind kind,
            String message,
            Throwable cause,
            int upstreamStatusCode,
            String upstreamCode,
            String upstreamMessage,
            Duration retryAfter,
            String rateLimitScope) {
        super(message, cause);
        this.kind = Objects.requireNonNull(kind, "kind must not be null");
        this.upstreamStatusCode = upstreamStatusCode;
        this.upstreamCode = upstreamCode == null ? "" : upstreamCode;
        this.upstreamMessage = upstreamMessage == null ? "" : upstreamMessage;
        this.retryAfter = retryAfter == null || retryAfter.isNegative() ? Duration.ZERO : retryAfter;
        this.rateLimitScope = rateLimitScope == null ? "" : rateLimitScope;
    }

    public static SeatCapacityException unavailable(String message, Throwable cause) {
        return new SeatCapacityException(Kind.UNAVAILABLE, message, cause, 0, "", "", Duration.ZERO, "");
    }

    public static SeatCapacityException upstreamHttp(
            int statusCode,
            String code,
            String remoteMessage,
            Duration retryAfter,
            String rateLimitScope) {
        String safeCode = code == null ? "" : code;
        String detail = !safeCode.isEmpty()
                ? "seat capacity request returned " + statusCode + " (" + safeCode + ")"
                : "seat capacity request returned " + statusCode;
        Kind mappedKind = Kind.UNAVAILABLE;
        if (statusCode == 429) {
            mappedKind = Kind.RATE_LIMITED;
        } else if (statusCode == 409 && "capacity_overcommitted".equals(safeCode)) {
            mappedKind = Kind.CAPACITY_OVERCOMMITTED;
        }
        return new SeatCapacityException(
                mappedKind, detail, null, statusCode, safeCode, remoteMessage, retryAfter, rateLimitScope);
    }

    public static SeatCapacityException capacityFull() {
        return new SeatCapacityException(
                Kind.CAPACITY_FULL,
                "no purchased member seats are available",
                null,
                409,
                "capacity_full",
                MESSAGE_FULL,
                Duration.ZERO,
                "");
    }

    public static SeatCapacityException capacityOvercommitted() {
        return new SeatCapacityException(
                Kind.CAPACITY_OVERCOMMITTED,
                "workspace members exceed purchased seat capacity",
                null,
                409,
                "capacity_overcommitted",
                MESSAGE_OVERCOMMITTED,
                Duration.ZERO,
                "");
    }

    public Kind kind() {
        return kind;
    }

    public int upstreamStatusCode() {
        return upstreamStatusCode;
    }

    public String upstreamCode() {
        return upstreamCode;
    }

    public String upstreamMessage() {
        return upstreamMessage;
    }

    public Duration retryAfter() {
        return retryAfter;
    }

    public String rateLimitScope() {
        return rateLimitScope;
    }

    public boolean isUnavailable() {
        return kind == Kind.UNAVAILABLE;
    }

    public boolean isRateLimited() {
        return kind == Kind.RATE_LIMITED;
    }

    public boolean isCapacityFull() {
        return kind == Kind.CAPACITY_FULL;
    }

    public boolean isCapacityOvercommitted() {
        return kind == Kind.CAPACITY_OVERCOMMITTED;
    }

    public boolean isNotFound() {
        return upstreamStatusCode == 404;
    }

    /**
     * Converts this exception into the exact wire HTTP response returned by Multica's
     * seat-capacity admission endpoints.
     */
    public ResponseEntity<Map<String, String>> toResponse() {
        return switch (kind) {
            case RATE_LIMITED -> {
                Duration effective = retryAfter.compareTo(Duration.ofSeconds(1)) < 0
                        ? Duration.ofSeconds(1)
                        : retryAfter;
                long oneSecNanos = Duration.ofSeconds(1).toNanos();
                long retryAfterSeconds = (effective.toNanos() + oneSecNanos - 1L) / oneSecNanos;
                HttpHeaders headers = new HttpHeaders();
                headers.setContentType(MediaType.APPLICATION_JSON);
                headers.set("Cache-Control", "no-store");
                headers.set("Retry-After", Long.toString(retryAfterSeconds));
                yield ResponseEntity.status(429)
                        .headers(headers)
                        .body(errorBody(CODE_RATE_LIMITED, MESSAGE_RATE_LIMITED));
            }
            case CAPACITY_OVERCOMMITTED -> ResponseEntity.status(409)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(errorBody(CODE_OVERCOMMITTED, MESSAGE_OVERCOMMITTED));
            case CAPACITY_FULL -> ResponseEntity.status(409)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(errorBody(CODE_FULL, MESSAGE_FULL));
            case UNAVAILABLE -> unavailableResponse();
        };
    }

    public static ResponseEntity<Map<String, String>> unavailableResponse() {
        return ResponseEntity.status(503)
                .contentType(MediaType.APPLICATION_JSON)
                .body(errorBody(CODE_UNAVAILABLE, MESSAGE_UNAVAILABLE));
    }

    private static Map<String, String> errorBody(String code, String error) {
        Map<String, String> body = new LinkedHashMap<>(2);
        body.put("code", code);
        body.put("error", error);
        return body;
    }
}
