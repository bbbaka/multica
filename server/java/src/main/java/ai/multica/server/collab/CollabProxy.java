package ai.multica.server.collab;

import ai.multica.server.publicapi.ClientIp;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.http.server.ServletServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;

/** Collaboration authenticates individual documents using signed tickets inside the socket. */
@Component
@Order(2)
class CollabProxy extends OncePerRequestFilter {
    private final String endpoint;
    private final HttpClient http;
    private final ClientIp clients;
    private final int maxSockets;
    private final Map<String, Integer> active = new HashMap<>();

    CollabProxy(Environment env) {
        clients = new ClientIp(env.getProperty("RATE_LIMIT_TRUSTED_PROXIES", ""));
        maxSockets = limit(env.getProperty("COLLAB_MAX_SOCKETS_PER_CLIENT", ""));
        if (CollabCallbacks.enabled(env)) {
            URI target = URI.create(env.getRequiredProperty("COLLAB_INTERNAL_URL").strip());
            endpoint = ("https".equals(target.getScheme()) ? "wss://" : "ws://") + target.getRawAuthority() + "/";
            http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER)
                    .connectTimeout(Duration.ofSeconds(5)).build();
        } else {
            endpoint = null;
            http = null;
        }
    }

    @PreDestroy
    void shutdown() {
        if (http != null) http.shutdownNow();
    }

    private static int limit(String raw) {
        try {
            int value = Integer.parseInt(raw);
            return value > 0 ? value : 100;
        } catch (NumberFormatException e) {
            return 100;
        }
    }

    private synchronized boolean acquire(String key) {
        int count = active.getOrDefault(key, 0);
        if (count >= maxSockets) return false;
        active.put(key, count + 1);
        return true;
    }

    private synchronized void release(String key) {
        active.computeIfPresent(key, (ignored, n) -> n == 1 ? null : n - 1);
    }

    @Override protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return http == null || !(path.startsWith("/internal/collab/") || path.equals("/internal/collab")
                || ("GET".equals(request.getMethod()) && "/collab".equals(path)));
    }

    @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        if (!"/collab".equals(request.getRequestURI())) {
            error(response, 403, "collab callbacks are served on COLLAB_CALLBACK_ADDR, not the public listener");
            return;
        }
        if (!"websocket".equalsIgnoreCase(request.getHeader("Upgrade"))) {
            error(response, 400, "websocket upgrade required");
            return;
        }
        String key = clients.rateLimitKey(request);
        if (!acquire(key)) {
            error(response, 429, "too many live editing connections");
            return;
        }
        var relay = new CollabSocket(() -> release(key));
        boolean upgraded = false;
        try {
            String query = request.getQueryString();
            URI target = URI.create(endpoint + (query == null ? "" : "?" + query));
            var builder = http.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5));
            // Build a fresh handshake. Session cookies and authorization headers stay at the API.
            String origin = request.getHeader("Origin");
            if (origin != null && !origin.isEmpty()) builder.header("Origin", origin);
            String protocols = request.getHeader("Sec-WebSocket-Protocol");
            if (protocols != null && !protocols.isBlank()) {
                String[] values = protocols.strip().split("\\s*,\\s*");
                builder.subprotocols(values[0], Arrays.copyOfRange(values, 1, values.length));
            }
            WebSocket service = builder.buildAsync(target, relay).get(10, TimeUnit.SECONDS);
            relay.attach(service);
            var upgrade = new DefaultHandshakeHandler() {
                @Override
                protected String selectProtocol(List<String> requested, WebSocketHandler handler) {
                    return service.getSubprotocol().isEmpty() ? null : service.getSubprotocol();
                }
            };
            upgraded = upgrade.doHandshake(new ServletServerHttpRequest(request), new ServletServerHttpResponse(response),
                    relay, Map.of());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (!response.isCommitted()) response.setStatus(502);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            if (!response.isCommitted()) response.setStatus(502);
        } finally {
            if (!upgraded) relay.stop();
        }
    }

    private static void error(HttpServletResponse response, int status, String message) throws IOException {
        response.setStatus(status);
        response.setContentType("text/plain; charset=utf-8");
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
    }
}
