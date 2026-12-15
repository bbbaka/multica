package ai.multica.server.apps;

import static ai.multica.server.apps.AppStore.Query.REMOTE;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.*;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppHttp.Upstream;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.security.SecureRandom;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
class RemoteApps {
    private static final String RESOURCE = "https://api.mobbin.com/mcp";
    private static final String SLUG = "mobbin";
    private final String redirect;
    private final Apps apps;
    private final AppStore db;
    private final AppHttp http;
    private final SecureRandom random = new SecureRandom();

    RemoteApps(Apps apps, AppHttp http) {
        this.apps = apps;
        this.db = apps.db;
        this.http = http;
        redirect = apps.callbackBase + "/api/apps/oauth/callback";
    }

    private static String endpoint(String raw) {
        try {
            URI uri = URI.create(raw);
            if (!"https".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
                    || uri.getFragment() != null) throw new Upstream(502);
            for (InetAddress ip : InetAddress.getAllByName(uri.getHost())) {
                if (ip.isAnyLocalAddress() || ip.isLoopbackAddress() || ip.isLinkLocalAddress() || ip.isSiteLocalAddress()
                        || ip.isMulticastAddress() || (ip.getAddress().length == 16 && (ip.getAddress()[0] & 254) == 252)
                        || (ip.getAddress().length == 4 && ip.getAddress()[0] == 100 && (ip.getAddress()[1] & 192) == 64)) {
                    throw new Upstream(502);
                }
            }
            return raw;
        } catch (UnknownHostException | IllegalArgumentException e) {
            throw new Upstream(502);
        }
    }

    private byte[] seal(String v) {
        return v == null || v.isEmpty() ? null : apps.box.seal(v.getBytes(UTF_8));
    }

    private String open(byte[] v) {
        return v == null || v.length == 0 ? "" : new String(apps.box.open(v), UTF_8);
    }

    private Row client() {
        Row row = db.find(REMOTE, "GetRemoteAppOAuthClient", SLUG, redirect);
        if (row != null) return row;
        var resource = http.json("GET", "https://api.mobbin.com/.well-known/oauth-protected-resource/mcp", Map.of(), null);
        URI issuer = URI.create(endpoint(resource.path("authorization_servers").path(0).asText()));
        String url = "https://" + issuer.getRawAuthority() + "/.well-known/oauth-authorization-server"
                + ("/".equals(issuer.getPath()) ? "" : issuer.getRawPath());
        var auth = http.json("GET", endpoint(url), Map.of(), null);
        String authorize = endpoint(auth.path("authorization_endpoint").asText());
        String token = endpoint(auth.path("token_endpoint").asText());
        var registration = http.json("POST", endpoint(auth.path("registration_endpoint").asText()), Map.of("Content-Type", "application/json"),
                values("client_name", "Multica", "redirect_uris", List.of(redirect), "grant_types", List.of("authorization_code", "refresh_token"),
                        "response_types", List.of("code"), "token_endpoint_auth_method", "none"));
        String id = registration.path("client_id").asText("");
        if (id.isEmpty()) throw new Upstream(502);
        var scopes = new ArrayList<String>();
        JsonNode available = resource.has("scopes_supported") ? resource : auth;
        available.path("scopes_supported").forEach(s -> scopes.add(s.asText()));
        Row saved = db.find(REMOTE, "InsertRemoteAppOAuthClient", SLUG, redirect, authorize, token, String.join(" ", scopes),
                id, seal(registration.path("client_secret").asText("")), registration.path("token_endpoint_auth_method").asText("none"));
        return saved == null ? db.find(REMOTE, "GetRemoteAppOAuthClient", SLUG, redirect) : saved;
    }

    String begin(ReadContext ctx, boolean team, String path, boolean desktop) {
        Row client = client();
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        String verifier = base64(nonce);
        var claims = values("a", SLUG, "s", team ? "team" : "personal", "o", team ? ctx.workspaceId() : ctx.userId(),
                "u", ctx.userId(), "c", client.id(), "v", verifier, "w", ctx.workspaceId(), "e", Instant.now().plusSeconds(600).getEpochSecond());
        if (Composio.safe(path)) claims.put("r", path);
        if (desktop) claims.put("d", true);
        var query = values("response_type", "code", "client_id", client.str("client_id"), "redirect_uri", redirect,
                "state", base64(seal(db.encode(claims))), "code_challenge", base64(sha256(verifier)), "code_challenge_method", "S256",
                "resource", RESOURCE);
        if (!client.str("scope").isBlank()) query.put("scope", client.str("scope"));
        String url = endpoint(client.str("authorization_endpoint"));
        return url + (url.contains("?") ? "&" : "?") + AppHttp.form(query);
    }

    JsonNode state(String token) {
        try {
            var state = db.parse(open(Base64.getUrlDecoder().decode(token)));
            if (state.path("e").asLong() >= Instant.now().getEpochSecond() && SLUG.equals(state.path("a").asText())
                    && Set.of("personal", "team").contains(state.path("s").asText()) && !state.path("v").asText().isEmpty()
                    && ReadContext.parseId(state.path("c").asText()) != null && ReadContext.parseId(state.path("u").asText()) != null
                    && ReadContext.parseId(state.path("w").asText()) != null
                    && state.path("o").asText().equals(state.path("team".equals(state.path("s").asText()) ? "w" : "u").asText())) return state;
        } catch (RuntimeException ignored) {
            // Invalid encrypted state is indistinguishable from an expired session.
        }
        return MissingNode.getInstance();
    }

    private JsonNode exchange(UUID clientId, Map<String, Object> fields) {
        Row client = db.find(REMOTE, "GetRemoteAppOAuthClientByID", clientId);
        if (client == null || !SLUG.equals(client.str("app_slug"))) throw new Upstream(400);
        String id = client.str("client_id");
        String secret = open(client.bytes("client_secret"));
        Map<String, String> headers = new HashMap<>();
        headers.put("Content-Type", "application/x-www-form-urlencoded");
        fields.put("resource", RESOURCE);
        if ("client_secret_basic".equals(client.str("token_endpoint_auth_method"))) {
            headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString((id + ":" + secret).getBytes(UTF_8)));
        } else {
            fields.put("client_id", id);
            if (!secret.isBlank()) fields.put("client_secret", secret);
        }
        var response = http.send("POST", endpoint(client.str("token_endpoint")), headers, AppHttp.form(fields).getBytes(UTF_8));
        JsonNode token = db.parse(new String(response.body(), UTF_8));
        if (token == null || response.statusCode() / 100 != 2 || token.path("access_token").asText("").isBlank()) {
            if (token != null && "invalid_client".equals(token.path("error").asText())) {
                db.query(REMOTE, "DeleteRemoteAppOAuthClient", clientId).update();
            }
            throw new Upstream(response.statusCode());
        }
        return token;
    }

    boolean finish(JsonNode state, String code) {
        if (code.isEmpty() || state.isMissingNode()) return false;
        UUID client = UUID.fromString(state.path("c").asText());
        var token = exchange(client, values("grant_type", "authorization_code", "code", code, "redirect_uri", redirect,
                "code_verifier", state.path("v").asText()));
        String scope = state.path("s").asText();
        UUID ws = UUID.fromString(state.path("w").asText());
        Runnable admission = "team".equals(scope) ? apps.connectionGate(ws, SLUG) : null;
        db.find(REMOTE, "UpsertRemoteAppConnection", SLUG, scope, UUID.fromString(state.path("o").asText()),
                UUID.fromString(state.path("u").asText()), client, seal(token.path("access_token").asText()),
                seal(token.path("refresh_token").asText("")), LarkApps.expires(token.path("expires_in").asLong()), ws);
        if (admission != null) admission.run();
        return true;
    }

    private String access(Row account, String stale) {
        String token = db.transaction.execute(tx -> {
            Row row = db.find(REMOTE, "LockRemoteAppConnection", account.id());
            if (row == null || !"active".equals(row.str("status"))) return null;
            String access = open(row.bytes("access_token"));
            var expires = (Timestamp) row.get("expires_at");
            if (!access.isEmpty() && !access.equals(stale) && (expires == null || expires.toInstant().isAfter(Instant.now().plusSeconds(120)))) {
                return access;
            }
            String refresh = open(row.bytes("refresh_token"));
            if (!refresh.isEmpty()) {
                try {
                    var next = exchange(row.id("oauth_client_id"), values("grant_type", "refresh_token", "refresh_token", refresh));
                    String updated = next.path("access_token").asText();
                    String replacement = next.path("refresh_token").asText("");
                    db.query(REMOTE, "UpdateRemoteAppConnectionTokens", row.id(), seal(updated),
                            replacement.isEmpty() ? row.bytes("refresh_token") : seal(replacement),
                            LarkApps.expires(next.path("expires_in").asLong())).update();
                    return updated;
                } catch (Upstream e) {
                    if (e.status != 400 && e.status != 401) throw e;
                }
            }
            db.query(REMOTE, "SetRemoteAppConnectionStatus", row.id(), "expired").update();
            return null;
        });
        if (token == null) throw new Upstream(401);
        return token;
    }

    private JsonNode rpc(Map<String, String> headers, String method, int id, Object params) {
        var request = values("jsonrpc", "2.0", "method", method, "params", params);
        if (id > 0) request.put("id", id);
        var response = http.send("POST", RESOURCE, headers, db.encode(request).getBytes(UTF_8));
        if (response.statusCode() / 100 != 2) throw new Upstream(response.statusCode());
        response.headers().firstValue("Mcp-Session-Id").ifPresent(session -> headers.put("Mcp-Session-Id", session));
        if (id == 0) return MissingNode.getInstance();
        String raw = new String(response.body(), UTF_8);
        if (response.headers().firstValue("Content-Type").orElse("").contains("text/event-stream")) {
            raw = raw.lines().filter(s -> s.startsWith("data:")).map(s -> s.substring(5).strip()).findFirst().orElse("");
        }
        var result = db.parse(raw);
        if (result == null || !result.has("result")) throw new Upstream(502);
        return result.get("result");
    }

    JsonNode call(Row account, String method, Object params) {
        String token = access(account, null);
        for (int attempt = 0; attempt < 2; attempt++) {
            var headers = new HashMap<>(Map.of("Authorization", "Bearer " + token, "Content-Type", "application/json",
                    "Accept", "application/json, text/event-stream"));
            try {
                var init = rpc(headers, "initialize", 1, values("protocolVersion", "2025-03-26", "capabilities", Map.of(),
                        "clientInfo", Map.of("name", "Multica", "version", "1")));
                headers.put("MCP-Protocol-Version", init.path("protocolVersion").asText("2025-03-26"));
                rpc(headers, "notifications/initialized", 0, Map.of());
                return rpc(headers, method, 2, params);
            } catch (Upstream ex) {
                if (ex.status != 401 || attempt != 0) throw ex;
                token = access(account, token);
            }
        }
        throw new Upstream(401);
    }

    List<JsonNode> tools(Row account) {
        List<JsonNode> result = new ArrayList<>();
        if (account != null) call(account, "tools/list", Map.of()).path("tools").forEach(result::add);
        return result;
    }
}
