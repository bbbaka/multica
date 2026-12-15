package ai.multica.server.ws;

import ai.multica.server.GoJson;
import ai.multica.server.auth.NoSessionRequired;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.http.server.ServletServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.HandshakeFailureException;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;

/**
 * Exposes {@code GET /ws} (client realtime WebSocket handshake + upgrade) and
 * {@code GET /health/realtime} (operational realtime & relay metrics).
 */
@RestController
public class ClientWebSocketController {
    private final ClientRealtimeHub hub;
    private final WsAuthSupport authSupport;
    private final RealtimeMetrics metrics;
    private final Environment env;
    private final ObjectMapper json;
    private final DefaultHandshakeHandler defaultHandshakeHandler = new DefaultHandshakeHandler();

    public ClientWebSocketController(
            ClientRealtimeHub hub,
            WsAuthSupport authSupport,
            RealtimeMetrics metrics,
            Environment env,
            ObjectMapper json) {
        this.hub = hub;
        this.authSupport = authSupport;
        this.metrics = metrics;
        this.env = env;
        this.json = json;
    }

    @NoSessionRequired
    @GetMapping("/ws")
    public void handleWebSocket(HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        var wsResolution = authSupport.resolveWorkspace(request);
        if (wsResolution.workspaceId() == null) {
            writeJsonError(response, wsResolution.httpStatus(), wsResolution.errorMessage());
            return;
        }

        if (!authSupport.checkOrigin(request)) {
            writeJsonError(response, 403, "origin not allowed");
            return;
        }

        UUID preAuthUserId = null;
        var credential = authSupport.extractPreUpgradeCredential(request);
        if (credential.present()) {
            var authRes = authSupport.authenticateToken(credential.token(), wsResolution.workspaceId());
            if (!authRes.ok()) {
                writeRawJson(response, authRes.httpStatus(), authRes.errorJson());
                return;
            }
            boolean member;
            try {
                member = authSupport.isNonGuestMember(authRes.userId(), wsResolution.workspaceId());
            } catch (DataAccessException e) {
                writeJsonError(response, 503, "membership lookup failed");
                return;
            }
            if (!member) {
                writeJsonError(response, 403, "not a member of this workspace");
                return;
            }
            preAuthUserId = authRes.userId();
        }

        String upgrade = request.getHeader(HttpHeaders.UPGRADE);
        if (upgrade == null || !"websocket".equalsIgnoreCase(upgrade.strip())) {
            writeJsonError(response, 400, "websocket upgrade required");
            return;
        }

        Map<String, Object> attributes = new HashMap<>(4);
        attributes.put(ClientRealtimeHub.ATTR_WORKSPACE_ID, wsResolution.workspaceId());
        if (preAuthUserId != null) {
            attributes.put(ClientRealtimeHub.ATTR_PREAUTH_USER_ID, preAuthUserId);
        }

        DefaultHandshakeHandler handler = defaultHandshakeHandler;
        if (credential.selectedSubprotocol() != null) {
            final String subprotocol = credential.selectedSubprotocol();
            handler = new DefaultHandshakeHandler() {
                @Override
                protected String selectProtocol(List<String> requestedProtocols, WebSocketHandler webSocketHandler) {
                    return subprotocol;
                }
            };
        }

        try {
            handler.doHandshake(
                    new ServletServerHttpRequest(request),
                    new ServletServerHttpResponse(response),
                    hub,
                    attributes);
        } catch (HandshakeFailureException e) {
            if (!response.isCommitted()) {
                writeJsonError(response, 400, "websocket handshake failed");
            }
        }
    }

    @NoSessionRequired
    @GetMapping("/health/realtime")
    public ResponseEntity<?> realtimeHealth(HttpServletRequest request) {
        String configuredToken = env.getProperty("REALTIME_METRICS_TOKEN", "").strip();
        if (!configuredToken.isEmpty()) {
            if (!hasConstantTimeBearer(request, configuredToken)) {
                return ResponseEntity.status(401)
                        .header(HttpHeaders.WWW_AUTHENTICATE, "Bearer realm=\"metrics\"")
                        .contentType(new MediaType("text", "plain", StandardCharsets.UTF_8))
                        .body("unauthorized\n");
            }
        } else if (!authSupport.isDirectLoopback(request)) {
            return ResponseEntity.status(404)
                    .header("X-Content-Type-Options", "nosniff")
                    .contentType(new MediaType("text", "plain", StandardCharsets.UTF_8))
                    .body("404 page not found\n");
        }

        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(metrics.snapshot());
    }

    private static boolean hasConstantTimeBearer(HttpServletRequest request, String expectedToken) {
        String auth = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (auth == null || auth.length() <= 7 || !auth.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return false;
        }
        String got = auth.substring(7).strip();
        if (got.isEmpty()) {
            return false;
        }
        byte[] gotBytes = got.getBytes(StandardCharsets.UTF_8);
        byte[] wantBytes = expectedToken.getBytes(StandardCharsets.UTF_8);
        return gotBytes.length == wantBytes.length && MessageDigest.isEqual(gotBytes, wantBytes);
    }

    private void writeJsonError(HttpServletResponse response, int status, String message)
            throws IOException {
        String raw = json.writeValueAsString(Map.of("error", message));
        writeRawJson(response, status, raw);
    }

    private static void writeRawJson(HttpServletResponse response, int status, String rawJson)
            throws IOException {
        byte[] body = (GoJson.htmlSafe(rawJson) + "\n").getBytes(StandardCharsets.UTF_8);
        response.setStatus(status);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setContentLength(body.length);
        response.getOutputStream().write(body);
    }
}
