package ai.multica.server.daemon;

import ai.multica.server.ProviderResponses;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.web.util.UriUtils;

/** A single authenticated endpoint of the managed bridge. Never include credentials or task content in errors. */
final class QoderApi {
    static final class Failure extends RuntimeException {
        final int status;
        final String code;

        boolean rejected() {
            return status >= 400 && status < 500 && status != 408 && status != 429;
        }

        Failure(int status, String code) {
            super(status == 0 ? "Remote API request failed" : "Remote API returned HTTP " + status);
            this.status = status;
            this.code = code;
        }
    }

    private final HttpClient http;
    private final ObjectMapper json;
    private final String base;
    private final String token;
    private final UUID workspace;
    private long deadline;

    QoderApi(HttpClient http, ObjectMapper json, String base, String token, UUID workspace) {
        URI uri = URI.create(base);
        boolean local = uri.getHost() != null && Set.of("localhost", "127.0.0.1", "[::1]").contains(uri.getHost());
        if (uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || !("https".equals(uri.getScheme()) || (local && "http".equals(uri.getScheme())))
                || token == null || token.isBlank()) {
            throw new IllegalArgumentException("Invalid bridge endpoint or credentials");
        }
        this.http = http;
        this.json = json;
        this.base = base.replaceFirst("/+$", "");
        this.token = token;
        this.workspace = workspace;
    }

    static String segment(String id) {
        if (id == null || id.isBlank() || ".".equals(id) || "..".equals(id)) {
            throw new IllegalArgumentException("Invalid resource identifier");
        }
        return UriUtils.encodePathSegment(id, StandardCharsets.UTF_8);
    }

    void deadline(long deadline) {
        this.deadline = deadline;
    }

    long deadlineNanos() {
        return deadline;
    }

    QoderApi withToken(String bearer) {
        var copy = new QoderApi(http, json, base, bearer, workspace);
        copy.deadline = deadline;
        return copy;
    }

    private Duration remaining(Duration limit) {
        if (deadline == 0) return limit;
        return Duration.ofNanos(Math.min(limit.toNanos(), deadline - System.nanoTime()));
    }

    JsonNode get(String path) {
        return call("GET", path, null, Duration.ofSeconds(30));
    }

    JsonNode post(String path, Object body) {
        return call("POST", path, body, Duration.ofSeconds(30));
    }

    JsonNode call(String method, String path, Object body, Duration timeout) {
        try {
            var publisher = body == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body));
            return exchange(method, path, "application/json", publisher, timeout);
        } catch (IOException e) {
            throw new Failure(0, "");
        }
    }

    private JsonNode exchange(String method, String path, String contentType, HttpRequest.BodyPublisher body,
            Duration timeout) {
        timeout = remaining(timeout);
        if (!path.startsWith("/") || timeout.isNegative() || timeout.isZero()) throw new Failure(0, "");
        try {
            var request = HttpRequest.newBuilder(URI.create(base + path)).timeout(timeout)
                    .header("Authorization", "Bearer " + token).header("Accept", "application/json")
                    .header("Content-Type", contentType).method(method, body);
            if (workspace != null) request.header("X-Workspace-ID", workspace.toString());
            HttpResponse<byte[]> response = http.send(request.build(), ProviderResponses.bounded(8 << 20, timeout));
            int status = response.statusCode();
            if (status < 200 || status >= 300) {
                String code = "";
                if (status >= 400 && status < 500 && response.body().length <= 65536) {
                    try {
                        code = json.readTree(response.body()).path("code").asText("");
                    } catch (IOException ignored) {
                        // The status still determines whether a submission was accepted.
                    }
                }
                throw new Failure(status, code);
            }
            if (response.body().length == 0) return NullNode.getInstance();
            return json.readTree(response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Failure(0, "");
        } catch (IOException | IllegalArgumentException e) {
            throw new Failure(0, e.getMessage() != null && e.getMessage().contains("response too large")
                    ? "response_too_large" : "");
        }
    }

    boolean cancelSession(String session, long deadline) {
        String path = "/sessions/" + segment(session);
        try {
            call("POST", path + "/cancel", Map.of(), Duration.ofNanos(deadline - System.nanoTime()));
            String status = call("GET", path, null, Duration.ofNanos(deadline - System.nanoTime()))
                    .path("status").asText();
            return "idle".equals(status) || "terminated".equals(status);
        } catch (Failure error) {
            if (error.status == 404) return true;
            throw error;
        }
    }
}
