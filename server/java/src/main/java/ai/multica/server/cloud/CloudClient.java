package ai.multica.server.cloud;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;

/**
 * Shared HTTP client and proxy helper for Multica Cloud requests.
 *
 * <p>Reads {@code MULTICA_CLOUD_URL} and {@code MULTICA_CLOUD_SERVICE_TOKEN} from
 * {@link Environment}, disables HTTP redirects so bearer credentials never leak across origins,
 * strips caller-supplied {@code Authorization}/{@code X-User-ID}/{@code X-Request-ID} headers,
 * and stamps authoritative values.
 */
@Component
public class CloudClient {
    private static final Logger LOG = LoggerFactory.getLogger(CloudClient.class);

    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(35);
    public static final int DEFAULT_MAX_RESPONSE_BODY_BYTES = 1 << 20; // 1 MiB
    public static final Duration INTERNAL_TIMEOUT = Duration.ofSeconds(3);
    public static final int INTERNAL_MAX_RESPONSE_BODY_BYTES = 64 << 10; // 64 KiB

    public static final String CODE_NOT_CONFIGURED = "cloud_runtime_not_configured";
    public static final String CODE_MISCONFIGURED = "cloud_runtime_misconfigured";

    private static final ObjectMapper STRICT_JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    @FunctionalInterface
    public interface RequestRecorder {
        void recordCloudRequest(String op, String status, double durationSeconds);
    }

    private final CloudUrls.ParsedBaseUrl parsedBaseUrl;
    private final String serviceToken;
    private final HttpClient httpClient;
    private final Duration defaultTimeout;
    private final int defaultMaxBodyBytes;
    private volatile RequestRecorder recorder;

    @Autowired
    public CloudClient(Environment env) {
        this(
                env.getProperty("MULTICA_CLOUD_URL", ""),
                env.getProperty("MULTICA_CLOUD_SERVICE_TOKEN", ""),
                CloudUrls.DEFAULT_HTTP_CLIENT,
                DEFAULT_TIMEOUT,
                DEFAULT_MAX_RESPONSE_BODY_BYTES);
    }

    public CloudClient(String baseUrl, String serviceToken) {
        this(baseUrl, serviceToken, CloudUrls.DEFAULT_HTTP_CLIENT, DEFAULT_TIMEOUT, DEFAULT_MAX_RESPONSE_BODY_BYTES);
    }

    public CloudClient(
            String baseUrl,
            String serviceToken,
            HttpClient httpClient,
            Duration defaultTimeout,
            int defaultMaxBodyBytes) {
        this.parsedBaseUrl = CloudUrls.parseBaseUrl(baseUrl);
        this.serviceToken = serviceToken == null ? "" : serviceToken.strip();
        this.httpClient = buildNoRedirectClient(httpClient);
        this.defaultTimeout = (defaultTimeout == null || defaultTimeout.isZero() || defaultTimeout.isNegative())
                ? DEFAULT_TIMEOUT
                : defaultTimeout;
        this.defaultMaxBodyBytes = defaultMaxBodyBytes <= 0 ? DEFAULT_MAX_RESPONSE_BODY_BYTES : defaultMaxBodyBytes;
    }

    private static HttpClient buildNoRedirectClient(HttpClient candidate) {
        if (candidate == null) {
            return CloudUrls.DEFAULT_HTTP_CLIENT;
        }
        if (candidate.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalArgumentException("CloudClient requires HttpClient with Redirect.NEVER");
        }
        return candidate;
    }

    public void setRecorder(RequestRecorder recorder) {
        this.recorder = recorder;
    }

    public boolean enabled() {
        return parsedBaseUrl.configured();
    }

    public boolean misconfigured() {
        return parsedBaseUrl.misconfigured();
    }

    public String baseUrl() {
        return parsedBaseUrl.normalizedRaw();
    }

    public CloudResponse request(
            String method,
            String path,
            byte[] body,
            String userId,
            String requestId) {
        return request(CloudRequest.builder(method, path)
                .body(body)
                .userId(userId)
                .requestId(requestId)
                .build());
    }

    public CloudResponse request(CloudRequest req) {
        Objects.requireNonNull(req, "req must not be null");
        if (!parsedBaseUrl.configured()) {
            throw new CloudClientException(
                    CloudClientException.Kind.DISABLED, "multica-cloud URL is not configured");
        }

        String op = inferCloudOp(req.op(), req.method(), req.path());
        long startNanos = System.nanoTime();
        CloudResponse response = null;
        CloudClientException failure = null;
        try {
            response = doInner(req);
            return response;
        } catch (CloudClientException e) {
            failure = e;
            throw e;
        } finally {
            RequestRecorder activeRecorder = this.recorder;
            if (activeRecorder != null) {
                double elapsedSeconds = (System.nanoTime() - startNanos) / 1_000_000_000.0;
                activeRecorder.recordCloudRequest(op, requestStatusBucket(response, failure), elapsedSeconds);
            }
        }
    }

    private CloudResponse doInner(CloudRequest req) {
        if (parsedBaseUrl.misconfigured() || parsedBaseUrl.uri() == null) {
            throw new CloudClientException(
                    CloudClientException.Kind.MISCONFIGURED,
                    "multica-cloud URL is invalid: " + parsedBaseUrl.normalizedRaw());
        }

        URI targetUri = CloudUrls.buildTargetUri(parsedBaseUrl.uri(), req.path(), req.rawQuery(), req.query());
        byte[] body = req.unsafeBody();
        boolean hasBody = body != null && body.length > 0;

        Duration timeout = (req.timeout() == null || req.timeout().isZero() || req.timeout().isNegative())
                ? defaultTimeout
                : req.timeout();
        int maxBodyBytes = (req.maxResponseBodyBytes() == null || req.maxResponseBodyBytes() <= 0)
                ? defaultMaxBodyBytes
                : req.maxResponseBodyBytes();

        HttpRequest.BodyPublisher publisher = hasBody
                ? HttpRequest.BodyPublishers.ofByteArray(body)
                : HttpRequest.BodyPublishers.noBody();

        HttpRequest.Builder builder = HttpRequest.newBuilder(targetUri)
                .timeout(timeout)
                .method(req.method().toUpperCase(Locale.ROOT), publisher);

        // 1. Default headers.
        builder.setHeader("Accept", "application/json");
        if (hasBody) {
            builder.setHeader("Content-Type", "application/json");
        }

        // 2. Caller headers override defaults (e.g. Stripe webhook Content-Type / Stripe-Signature),
        // except Authorization, X-User-ID, X-Request-ID, and restricted hop-by-hop headers.
        for (Map.Entry<String, List<String>> entry : req.headers().entrySet()) {
            String key = entry.getKey();
            if (key == null || CloudUrls.isAuthoritativeHeader(key) || CloudUrls.isRestrictedHeader(key)) {
                continue;
            }
            List<String> values = entry.getValue();
            if (values == null || values.isEmpty()) {
                continue;
            }
            // Replace default Accept / Content-Type case-insensitively before adding multi-values.
            String headerName = canonicalDefaultHeaderName(key);
            boolean first = true;
            for (String value : values) {
                if (value == null) {
                    continue;
                }
                if (first) {
                    builder.setHeader(headerName, value);
                    first = false;
                } else {
                    builder.header(headerName, value);
                }
            }
        }

        // 3. Authoritative stamps.
        CloudUrls.setServiceAuth(builder, serviceToken);
        if (req.userId() != null && !req.userId().isEmpty()) {
            builder.setHeader("X-User-ID", req.userId());
        }
        if (req.requestId() != null && !req.requestId().isEmpty()) {
            builder.setHeader("X-Request-ID", req.requestId());
        }

        CloudUrls.RawHttpResult raw = CloudUrls.sendBounded(httpClient, builder.build(), timeout, maxBodyBytes, false);
        if (raw.bodyTooLarge()) {
            throw new CloudClientException(
                    CloudClientException.Kind.BODY_TOO_LARGE,
                    "cloud response exceeds " + maxBodyBytes + " bytes");
        }
        return new CloudResponse(raw.statusCode(), raw.headers(), raw.body());
    }

    private static String canonicalDefaultHeaderName(String header) {
        if ("accept".equalsIgnoreCase(header)) {
            return "Accept";
        }
        if ("content-type".equalsIgnoreCase(header)) {
            return "Content-Type";
        }
        return header;
    }

    /**
     * Executes a user-facing proxy request to Multica Cloud and translates disabled,
     * misconfigured, timeout, network, and upstream 401 responses into the exact wire payloads.
     */
    public ResponseEntity<?> proxy(CloudRequest req) {
        Objects.requireNonNull(req, "req must not be null");
        if (!enabled()) {
            return notConfiguredResponse();
        }
        try {
            CloudResponse resp = request(req);
            return relayUserResponse(resp);
        } catch (CloudClientException e) {
            return mapProxyError(e);
        }
    }

    /**
     * Executes a webhook passthrough request to Multica Cloud. Unlike {@link #proxy(CloudRequest)},
     * an upstream 401 (e.g. invalid {@code Stripe-Signature}) is relayed verbatim.
     */
    public ResponseEntity<?> proxyWebhook(CloudRequest req) {
        Objects.requireNonNull(req, "req must not be null");
        if (!enabled()) {
            return notConfiguredResponse();
        }
        try {
            CloudResponse resp = request(req);
            return relayResponse(resp);
        } catch (CloudClientException e) {
            return mapProxyError(e);
        }
    }

    /**
     * Relays an upstream Cloud response for an authenticated user route.
     * Cloud returns 401 on user routes only when rejecting {@code MULTICA_CLOUD_SERVICE_TOKEN};
     * relaying 401 would sign users out, so it is mapped to 502 Bad Gateway.
     */
    public ResponseEntity<?> relayUserResponse(CloudResponse resp) {
        Objects.requireNonNull(resp, "resp must not be null");
        if (resp.statusCode() == 401) {
            LOG.error(
                    "multica cloud rejected this server's credentials; check MULTICA_CLOUD_SERVICE_TOKEN (cloud_request_id={})",
                    resp.firstHeader("X-Request-ID"));
            return ResponseEntity.status(502)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "Multica Cloud request failed"));
        }
        return relayResponse(resp);
    }

    /**
     * Relays an upstream Cloud response verbatim (status, JSON body including 402, and X-Request-ID),
     * wrapping non-JSON non-empty bodies in {@code {"error": "<text>"}}.
     */
    public ResponseEntity<?> relayResponse(CloudResponse resp) {
        Objects.requireNonNull(resp, "resp must not be null");
        HttpHeaders outHeaders = new HttpHeaders();
        String upstreamRequestId = resp.firstHeader("X-Request-ID");
        if (upstreamRequestId != null && !upstreamRequestId.isEmpty()) {
            outHeaders.set("X-Request-ID", upstreamRequestId);
        }

        byte[] trimmed = trimAsciiWhitespace(resp.unsafeBody());
        if (trimmed.length == 0) {
            return ResponseEntity.status(resp.statusCode()).headers(outHeaders).build();
        }
        if (isValidJson(trimmed)) {
            outHeaders.setContentType(MediaType.APPLICATION_JSON);
            return ResponseEntity.status(resp.statusCode()).headers(outHeaders).body(trimmed);
        }
        outHeaders.setContentType(MediaType.APPLICATION_JSON);
        return ResponseEntity.status(resp.statusCode())
                .headers(outHeaders)
                .body(Map.of("error", new String(trimmed, StandardCharsets.UTF_8)));
    }

    public ResponseEntity<Map<String, String>> mapProxyError(CloudClientException e) {
        if (e == null) {
            return ResponseEntity.status(502)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "Multica Cloud request failed"));
        }
        return switch (e.kind()) {
            case DISABLED -> notConfiguredResponse();
            case MISCONFIGURED -> misconfiguredResponse();
            case TIMEOUT -> ResponseEntity.status(504)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "Multica Cloud request timed out"));
            case INVALID_REQUEST, BODY_TOO_LARGE, NETWORK -> {
                LOG.warn("cloud request failed: {}", e.getMessage());
                yield ResponseEntity.status(502)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(Map.of("error", "Multica Cloud request failed"));
            }
        };
    }

    public static ResponseEntity<Map<String, String>> notConfiguredResponse() {
        Map<String, String> body = new LinkedHashMap<>(2);
        body.put("code", CODE_NOT_CONFIGURED);
        body.put("error", "Multica Cloud is not configured");
        return ResponseEntity.status(403).contentType(MediaType.APPLICATION_JSON).body(body);
    }

    public static ResponseEntity<Map<String, String>> misconfiguredResponse() {
        Map<String, String> body = new LinkedHashMap<>(2);
        body.put("code", CODE_MISCONFIGURED);
        body.put("error", "Multica Cloud is misconfigured");
        return ResponseEntity.status(500).contentType(MediaType.APPLICATION_JSON).body(body);
    }

    public static String resolveRequestId(HttpServletRequest request) {
        if (request == null) {
            return "";
        }
        String header = request.getHeader("X-Request-ID");
        if (header != null && !header.isEmpty()) {
            return header;
        }
        Object attr = request.getAttribute("X-Request-ID");
        return attr instanceof String s ? s : "";
    }

    private static byte[] trimAsciiWhitespace(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return new byte[0];
        }
        int start = 0;
        int end = bytes.length;
        while (start < end && isWhitespaceByte(bytes[start])) {
            start++;
        }
        while (end > start && isWhitespaceByte(bytes[end - 1])) {
            end--;
        }
        if (start == 0 && end == bytes.length) {
            return bytes;
        }
        byte[] slice = new byte[end - start];
        System.arraycopy(bytes, start, slice, 0, slice.length);
        return slice;
    }

    private static boolean isWhitespaceByte(byte b) {
        return b == ' ' || b == '\t' || b == '\n' || b == '\r';
    }

    private static boolean isValidJson(byte[] data) {
        try (JsonParser parser = STRICT_JSON.createParser(data)) {
            if (parser.nextToken() == null) {
                return false;
            }
            parser.skipChildren();
            return parser.nextToken() == null;
        } catch (IOException e) {
            return false;
        }
    }

    static String inferCloudOp(String op, String method, String path) {
        String normalizedOp = op == null ? "" : op.strip().toLowerCase(Locale.ROOT);
        if (!normalizedOp.isEmpty()) {
            return normalizedOp;
        }
        if (path != null) {
            if (path.contains("/billing")) {
                return "billing";
            }
            if (path.contains("/status") || path.contains("/health") || path.contains("/ready")) {
                return "status";
            }
        }
        return "fleet";
    }

    static String requestStatusBucket(CloudResponse resp, CloudClientException err) {
        if (err != null) {
            if (err.isTimeout()) {
                return "timeout";
            }
            return "error";
        }
        if (resp == null) {
            return "error";
        }
        int code = resp.statusCode();
        if (code >= 200 && code < 400) {
            return "ok";
        }
        if (code >= 400 && code < 500) {
            return "4xx";
        }
        if (code >= 500 && code < 600) {
            return "5xx";
        }
        return "error";
    }
}
