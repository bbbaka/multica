package ai.multica.server.cloud;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;

/**
 * Product-side HTTP client for Multica Cloud's purchased workspace seat capacity protocol.
 *
 * <p>Strictly <b>fail-closed</b> whenever {@code MULTICA_CLOUD_URL} is non-blank: malformed URLs,
 * network errors, timeouts, oversized payloads, or unexpected responses raise
 * {@link SeatCapacityException} ({@code 503 seat_capacity_unavailable}) rather than admitting
 * unverified membership growth.
 */
@Component
public class SeatCapacityClient {
    private static final Logger LOG = LoggerFactory.getLogger(SeatCapacityClient.class);

    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(3);
    public static final int MAX_RESPONSE_BODY_BYTES = 64 << 10; // 64 KiB
    public static final String RATE_LIMIT_SCOPE_HEADER = "X-Multica-RateLimit-Scope";

    public static final String KIND_INVITATION = "invitation";
    public static final String KIND_SHARE_JOIN = "share_join";

    private static final ObjectMapper JSON = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private static final DateTimeFormatter RFC_850_FORMATTER = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendPattern("EEEE, dd-MMM-yy HH:mm:ss zzz")
            .toFormatter(Locale.US);

    private static final DateTimeFormatter ASCTIME_FORMATTER = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendPattern("EEE MMM ppd HH:mm:ss yyyy")
            .toFormatter(Locale.US);

    private final boolean enabled;
    private final boolean misconfigured;
    private final URI baseUri;
    private final String serviceToken;
    private final HttpClient httpClient;
    private final Duration timeout;
    private final Clock clock;

    @Autowired
    public SeatCapacityClient(Environment env) {
        this(
                env.getProperty("MULTICA_CLOUD_URL", ""),
                env.getProperty("MULTICA_CLOUD_SERVICE_TOKEN", ""),
                CloudUrls.DEFAULT_HTTP_CLIENT,
                DEFAULT_TIMEOUT,
                Clock.systemUTC());
    }

    public SeatCapacityClient(String baseUrl, String serviceToken) {
        this(baseUrl, serviceToken, CloudUrls.DEFAULT_HTTP_CLIENT, DEFAULT_TIMEOUT, Clock.systemUTC());
    }

    public SeatCapacityClient(
            String baseUrl,
            String serviceToken,
            HttpClient httpClient,
            Duration timeout,
            Clock clock) {
        CloudUrls.ParsedBaseUrl parsed = CloudUrls.parseBaseUrl(baseUrl);
        this.enabled = parsed.configured();
        this.misconfigured = parsed.misconfigured();
        this.baseUri = parsed.uri();
        this.serviceToken = serviceToken == null ? "" : serviceToken.strip();
        this.httpClient = buildNoRedirectClient(httpClient);
        this.timeout = (timeout == null || timeout.isZero() || timeout.isNegative()) ? DEFAULT_TIMEOUT : timeout;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        if (this.enabled && this.misconfigured) {
            LOG.error("subscription seat capacity executor unavailable: invalid MULTICA_CLOUD_URL");
        }
    }

    private static HttpClient buildNoRedirectClient(HttpClient candidate) {
        if (candidate == null) {
            return CloudUrls.DEFAULT_HTTP_CLIENT;
        }
        if (candidate.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalArgumentException("SeatCapacityClient requires HttpClient with Redirect.NEVER");
        }
        return candidate;
    }

    /**
     * Returns {@code true} whenever {@code MULTICA_CLOUD_URL} is non-blank (including when
     * malformed, preserving fail-closed behavior).
     */
    public boolean enabled() {
        return enabled;
    }

    public boolean misconfigured() {
        return misconfigured;
    }

    /**
     * Reports whether background outbox recovery may safely settle durable intents.
     * False when self-hosted (disabled) or when {@code MULTICA_CLOUD_URL} is misconfigured.
     */
    public boolean recoveryAvailable() {
        return enabled && !misconfigured;
    }

    public SeatCapacityDecision reserve(UUID workspaceId, UUID invitationId, Instant expiresAt) {
        return reserve(workspaceId, invitationId, KIND_INVITATION, invitationId, expiresAt);
    }

    public SeatCapacityDecision reserveInvitation(UUID workspaceId, UUID invitationId, Instant expiresAt) {
        return reserve(workspaceId, invitationId, KIND_INVITATION, invitationId, expiresAt);
    }

    public SeatCapacityDecision reserve(
            UUID workspaceId,
            UUID token,
            String kind,
            UUID subjectId,
            Instant expiresAt) {
        if (!enabled) {
            return SeatCapacityDecision.unmanaged();
        }
        requireValidUuid(token, "token");
        requireValidUuid(subjectId, "subject_id");
        if (kind == null || kind.isBlank() || expiresAt == null) {
            throw SeatCapacityException.unavailable("seat capacity: reserve arguments are required", null);
        }
        Map<String, Object> payload = new LinkedHashMap<>(4);
        payload.put("token", token.toString());
        payload.put("kind", kind);
        payload.put("subject_id", subjectId.toString());
        payload.put("expires_at", expiresAt.toString());
        return post(workspaceId, "reserve", payload);
    }

    public SeatCapacityDecision claim(UUID workspaceId, UUID intentId) {
        return claim(workspaceId, intentId, KIND_SHARE_JOIN, intentId);
    }

    public SeatCapacityDecision claimShareJoin(UUID workspaceId, UUID intentId) {
        return claim(workspaceId, intentId, KIND_SHARE_JOIN, intentId);
    }

    public SeatCapacityDecision claim(UUID workspaceId, UUID token, String kind, UUID subjectId) {
        if (!enabled) {
            return SeatCapacityDecision.unmanaged();
        }
        requireValidUuid(token, "token");
        requireValidUuid(subjectId, "subject_id");
        if (kind == null || kind.isBlank()) {
            throw SeatCapacityException.unavailable("seat capacity: claim kind is required", null);
        }
        Map<String, Object> payload = new LinkedHashMap<>(3);
        payload.put("token", token.toString());
        payload.put("kind", kind);
        payload.put("subject_id", subjectId.toString());
        return post(workspaceId, "claim", payload);
    }

    public SeatCapacityDecision consume(UUID workspaceId, UUID token) {
        if (!enabled) {
            return SeatCapacityDecision.unmanaged();
        }
        requireValidUuid(token, "token");
        return post(workspaceId, "consume", Map.of("token", token.toString()));
    }

    public SeatCapacityDecision confirm(UUID workspaceId, UUID token, UUID memberId) {
        if (!enabled) {
            return SeatCapacityDecision.unmanaged();
        }
        requireValidUuid(token, "token");
        requireValidUuid(memberId, "member_id");
        Map<String, Object> payload = new LinkedHashMap<>(2);
        payload.put("token", token.toString());
        payload.put("member_id", memberId.toString());
        return post(workspaceId, "confirm", payload);
    }

    public SeatCapacityDecision release(UUID workspaceId, UUID token) {
        if (!enabled) {
            return SeatCapacityDecision.unmanaged();
        }
        requireValidUuid(token, "token");
        return post(workspaceId, "release", Map.of("token", token.toString()));
    }

    public SeatCapacityDecision releaseMember(UUID workspaceId, UUID memberId) {
        if (!enabled) {
            return SeatCapacityDecision.unmanaged();
        }
        requireValidUuid(memberId, "member_id");
        return post(workspaceId, "release-member", Map.of("member_id", memberId.toString()));
    }

    public SeatCapacityDecision getOperation(UUID workspaceId, UUID token) {
        if (!enabled) {
            return SeatCapacityDecision.unmanaged();
        }
        requireValidUuid(token, "token");
        return execute("GET", workspaceId, "operations/" + token, null);
    }

    public static ResponseEntity<Map<String, String>> errorResponse(Throwable error) {
        if (error instanceof SeatCapacityException sce) {
            return sce.toResponse();
        }
        return SeatCapacityException.unavailableResponse();
    }

    private SeatCapacityDecision post(UUID workspaceId, String action, Map<String, Object> payload) {
        byte[] body;
        try {
            body = JSON.writeValueAsBytes(payload);
        } catch (IOException e) {
            throw SeatCapacityException.unavailable("seat capacity request encode failed", e);
        }
        return execute("POST", workspaceId, action, body);
    }

    private SeatCapacityDecision execute(String method, UUID workspaceId, String suffix, byte[] body) {
        if (misconfigured || baseUri == null) {
            throw SeatCapacityException.unavailable(
                    "seat capacity executor unavailable: invalid MULTICA_CLOUD_URL", null);
        }
        requireValidUuid(workspaceId, "workspace_id");

        String path = "/api/v1/internal/subscriptions/" + workspaceId + "/capacity/" + suffix;
        URI targetUri = CloudUrls.buildTargetUri(baseUri, path, null, null);

        boolean hasBody = body != null && body.length > 0;
        HttpRequest.BodyPublisher publisher = hasBody
                ? HttpRequest.BodyPublishers.ofByteArray(body)
                : HttpRequest.BodyPublishers.noBody();

        HttpRequest.Builder builder = HttpRequest.newBuilder(targetUri)
                .timeout(timeout)
                .method(method, publisher)
                .setHeader("Accept", "application/json");
        if (hasBody) {
            builder.setHeader("Content-Type", "application/json");
        }
        CloudUrls.setServiceAuth(builder, serviceToken);

        CloudUrls.RawHttpResult raw;
        try {
            raw = CloudUrls.sendBounded(
                    httpClient, builder.build(), timeout, MAX_RESPONSE_BODY_BYTES, false);
        } catch (CloudClientException e) {
            throw SeatCapacityException.unavailable("seat capacity request failed: " + e.getMessage(), e);
        }

        if (raw.bodyTooLarge()) {
            throw SeatCapacityException.unavailable(
                    "seat capacity response exceeded " + MAX_RESPONSE_BODY_BYTES + " bytes", null);
        }

        int status = raw.statusCode();
        if (status < 200 || status >= 300) {
            String remoteCode = "";
            String remoteError = "";
            if (raw.body().length > 0) {
                try {
                    JsonNode errNode = JSON.readTree(raw.body());
                    if (errNode != null && errNode.isObject()) {
                        JsonNode codeNode = errNode.get("code");
                        if (codeNode != null && codeNode.isTextual()) {
                            remoteCode = codeNode.asText();
                        }
                        JsonNode msgNode = errNode.get("error");
                        if (msgNode != null && msgNode.isTextual()) {
                            remoteError = msgNode.asText();
                        }
                    }
                } catch (IOException ignored) {
                    // Proxy-generated 429/5xx bodies may not be JSON; status code and headers suffice.
                }
            }
            Duration retryAfter = parseRetryAfter(firstHeader(raw.headers(), "Retry-After"), clock.instant());
            String scope = normalizeRateLimitScope(firstHeader(raw.headers(), RATE_LIMIT_SCOPE_HEADER));
            throw SeatCapacityException.upstreamHttp(status, remoteCode, remoteError, retryAfter, scope);
        }

        try {
            SeatCapacityDecision decision = JSON.readValue(raw.body(), SeatCapacityDecision.class);
            if (decision == null) {
                throw SeatCapacityException.unavailable("seat capacity response decode produced null", null);
            }
            return decision;
        } catch (IOException e) {
            throw SeatCapacityException.unavailable("seat capacity response decode failed", e);
        }
    }

    private static void requireValidUuid(UUID id, String field) {
        if (CloudUrls.isNilUuid(id)) {
            throw SeatCapacityException.unavailable("seat capacity: " + field + " is required", null);
        }
    }

    private static String firstHeader(Map<String, List<String>> headers, String name) {
        if (headers == null || name == null) {
            return null;
        }
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (name.equalsIgnoreCase(entry.getKey()) && entry.getValue() != null && !entry.getValue().isEmpty()) {
                return entry.getValue().get(0);
            }
        }
        return null;
    }

    static String normalizeRateLimitScope(String value) {
        if (value == null) {
            return "";
        }
        return switch (value.strip().toLowerCase(Locale.ROOT)) {
            case SeatCapacityException.RATE_LIMIT_SCOPE_GLOBAL -> SeatCapacityException.RATE_LIMIT_SCOPE_GLOBAL;
            case SeatCapacityException.RATE_LIMIT_SCOPE_WORKSPACE -> SeatCapacityException.RATE_LIMIT_SCOPE_WORKSPACE;
            default -> "";
        };
    }

    public static Duration parseRetryAfter(String headerValue, Instant now) {
        if (headerValue == null) {
            return Duration.ZERO;
        }
        String trimmed = headerValue.strip();
        if (trimmed.isEmpty()) {
            return Duration.ZERO;
        }
        try {
            long seconds = Long.parseLong(trimmed);
            return seconds < 1L ? Duration.ZERO : Duration.ofSeconds(seconds);
        } catch (NumberFormatException ignored) {
            // Fall through to HTTP-date formats.
        }
        Instant retryAt = parseHttpDate(trimmed);
        if (retryAt == null) {
            return Duration.ZERO;
        }
        Duration delay = Duration.between(now, retryAt);
        return (delay.isNegative() || delay.isZero()) ? Duration.ZERO : delay;
    }

    private static Instant parseHttpDate(String value) {
        try {
            return ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
        } catch (DateTimeParseException ignored) {
        }
        try {
            return ZonedDateTime.parse(value, RFC_850_FORMATTER).toInstant();
        } catch (DateTimeParseException ignored) {
        }
        try {
            return LocalDateTime.parse(value, ASCTIME_FORMATTER).toInstant(ZoneOffset.UTC);
        } catch (DateTimeParseException ignored) {
        }
        return null;
    }
}
