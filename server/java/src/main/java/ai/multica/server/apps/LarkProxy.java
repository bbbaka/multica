package ai.multica.server.apps;

import static ai.multica.server.apps.AppStore.Query.LARK;
import static ai.multica.server.apps.AppStore.values;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.auth.NoSessionRequired;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpResponse;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class LarkProxy {
    private static final int LIMIT = 25 << 20;
    private static final Set<String> READS = Set.of("fetch", "search", "query", "list", "mget", "batch_get", "batch_get_id",
            "freebusy", "instance_view", "check", "preview", "find");
    private static final Set<String> DELETES = Set.of("batch_delete", "delete", "trash", "remove", "cancel", "archive", "revert");
    private static final Set<Integer> EXPIRED = Set.of(99991663, 99991664, 99991668, 99991677);

    private final Apps apps;
    private final AppStore db;
    private final AppOverlay overlay;
    private final AppCalls calls;
    private final AppHttp http;

    LarkProxy(Apps apps, AppOverlay overlay, AppCalls calls, AppHttp http) {
        this.apps = apps;
        db = apps.db;
        this.overlay = overlay;
        this.calls = calls;
        this.http = http;
    }

    private static String header(HttpServletRequest req, String key) {
        String value = req.getHeader("X-Lark-Proxy-" + key);
        return value == null ? "" : value.strip();
    }

    private static ResponseEntity<?> error(int status, String subtype, String msg) {
        return ResponseEntity.status(status).body(values("code", status, "msg", msg,
                "error", values("type", "multica_proxy", "subtype", subtype, "message", msg)));
    }

    static String path(String input) {
        if (input.isEmpty()) throw new IllegalArgumentException("empty lark proxy path");
        if (input.chars().anyMatch(c -> c < 32 || c == 127 || c == '\\')) throw new IllegalArgumentException("invalid characters in lark proxy path");
        if (input.contains("#")) throw new IllegalArgumentException("fragments are not allowed in lark proxy path");
        String raw = input.split("\\?", 2)[0];
        String decoded;
        try {
            decoded = URLDecoder.decode(raw.replace("+", "%2B"), UTF_8);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("malformed percent-encoding in lark proxy path");
        }
        if (decoded.chars().anyMatch(c -> c < 32 || c == 127 || c == '\\' || c == '#')) {
            throw new IllegalArgumentException("invalid characters in decoded lark proxy path");
        }
        if (decoded.contains("..") || decoded.contains("//") || decoded.contains("%")) throw new IllegalArgumentException("path traversal is not allowed");
        String path = decoded.toLowerCase(Locale.ROOT).replaceAll("/[.](?=/|$)", "").replaceFirst("/$", "");
        if (!path.equals("/mcp") && !path.startsWith("/mcp/") && !path.startsWith("/open-apis/")) {
            throw new IllegalArgumentException("unsupported lark proxy path \"" + raw + "\"");
        }
        if (path.equals("/open-apis/auth") || path.startsWith("/open-apis/auth/")) {
            throw new IllegalArgumentException("auth token endpoints are blocked on the proxy");
        }
        return path;
    }

    private static String action(String method, String path, String last) {
        if ("GET".equals(method) || "HEAD".equals(method)) return "read";
        if ("DELETE".equals(method)) return "delete";
        if ("POST".equals(method) && (READS.contains(last) || path.contains("/search/") || path.endsWith("/search"))) return "read";
        if (DELETES.contains(last)) return "delete";
        if (List.of("/permission", "/members", "/collaborator", "/transfer_owner", "/public").stream().anyMatch(path::contains)) return "share";
        if (path.startsWith("/open-apis/im/") && (Set.of("messages", "reply", "forward", "merge_forward").contains(last)
                || last.startsWith("urgent"))) return "send";
        if (path.startsWith("/open-apis/message/") && Set.of("batch_send", "send").contains(last)) return "send";
        if (path.startsWith("/open-apis/mail/") && Set.of("send", "reply", "forward").contains(last)) return "send";
        if (path.startsWith("/open-apis/calendar/") && (path.contains("/attendees") || last.equals("events"))) return "send";
        return "write";
    }

    record Tool(String name, String action) {}

    static Tool classify(String method, String path) {
        String first = path.replaceFirst("^/(open-apis/)?", "").split("/")[0];
        String domain = switch (first) {
            case "docx", "docs_ai", "doc" -> "docs";
            case "bitable" -> "base";
            case "message" -> "im";
            case "authen" -> "contact";
            case "vc" -> "minutes";
            case "board" -> "whiteboard";
            default -> first.replaceAll("[^a-z0-9]", "_").replaceAll("^_+|_+$", "");
        };
        String last = path.substring(path.lastIndexOf('/') + 1);
        String action = action(method, path, last);
        String verb = switch (action) {
            case "read" -> path.contains("/search") ? "search" : "read";
            case "delete" -> "delete";
            case "share" -> "update_permissions";
            default -> "POST".equals(method) ? "create" : "update";
        };
        if ("docs".equals(domain) && "fetch".equals(last)) verb = "fetch_doc";
        if ("docs".equals(domain) && "POST".equals(method) && "documents".equals(last)) verb = "create_doc";
        if ("drive".equals(domain) && path.contains("upload")) verb = "upload_media";
        if ("drive".equals(domain) && path.contains("download")) verb = "download_file";
        if ("send".equals(action)) verb = switch (domain) {
            case "im" -> "reply".equals(last) ? "reply_message" : "send_message";
            case "mail" -> "send_mail";
            case "calendar" -> "create_event";
            default -> verb;
        };
        return new Tool("feishu_" + (domain.isEmpty() ? "api" : domain) + "_" + verb, action);
    }

    @NoSessionRequired
    @PostMapping("/api/apps/lark/proxy")
    ResponseEntity<?> proxy(HttpServletRequest req) throws IOException {
        if (!apps.enabled()) return AppGateway.error(503, "connected apps are not configured");
        if (apps.box == null) return AppGateway.error(503, "lark cli app is not configured");
        var run = overlay.run(req.getHeader("Authorization"));
        if (run == null) return AppGateway.error(401, "unauthorized");
        var app = run.apps().get("feishu");
        if (app == null) return error(403, "feishu_not_attached", "Feishu / Lark is not enabled for this agent");
        String identity = header(req, "Identity");
        if (!identity.isEmpty() && !"user".equalsIgnoreCase(identity)) {
            return error(403, "identity_not_allowed", "only user identity is permitted for Feishu / Lark personal accounts");
        }
        String auth = header(req, "Auth-Header");
        if (auth.isEmpty()) auth = "Authorization";
        if (!Set.of("Authorization", "X-Lark-MCP-UAT").contains(auth)) return error(400, "invalid_auth_header", "unsupported auth header");
        String method = header(req, "Method").toUpperCase(Locale.ROOT);
        if (!Set.of("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD").contains(method)) return error(400, "invalid_method", "unsupported upstream HTTP method");
        String raw = header(req, "Path");
        Tool tool;
        try {
            tool = classify(method, path(raw));
        } catch (IllegalArgumentException ex) {
            return error(403, "blocked_path", "connectedapps: " + ex.getMessage());
        }
        byte[] body = req.getInputStream().readNBytes(LIMIT + 1);
        if (body.length > LIMIT) return error(413, "body_too_large", "request body exceeds proxy limit");
        Row account = calls.account(run, app);
        if (account == null) return error(412, "account_not_connected", "Feishu / Lark account is not connected. "
                + "Call apps_request_connection on multica_apps with app=\"feishu\" and end your turn.");
        String target = header(req, "Target").toLowerCase(Locale.ROOT).replaceFirst("/$", "");
        String brand = account.str("brand");
        if (!Set.of(LarkApps.host("open", brand), LarkApps.host("mcp", brand)).contains(target)) {
            return error(403, "target_not_allowed", "connectedapps: lark proxy target \"" + target + "\" is not allowed for brand \"" + brand + "\"");
        }
        var check = calls.check(run, app, tool.name, tool.action, false);
        if (check.refusal() != null) return switch (check.outcome()) {
            case "rate_limited" -> error(429, "rate_limited", "rate limited: this Feishu / Lark account exceeded 30 calls per minute");
            case "blocked" -> error(403, "policy_blocked", "blocked by Multica policy: " + tool.action + " calls (" + tool.name
                    + ") are not allowed on Feishu / Lark. Do not work around this.");
            default -> error(403, "run_unauthorized", check.refusal());
        };
        var headers = new HashMap<String, String>();
        for (String key : List.of("Content-Type", "Accept", "Accept-Language", "User-Agent", "Mcp-Session-Id", "X-Lark-User-Agent")) {
            if (req.getHeader(key) != null) headers.put(key, req.getHeader(key));
        }
        String stale = null;
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                String token = access(account.id(), brand, stale);
                if (token == null) break;
                headers.put(auth, auth.equals("Authorization") ? "Bearer " + token : token);
                HttpResponse<byte[]> response = http.send(method, target + raw, headers, body);
                JsonNode data = MissingNode.getInstance();
                try {
                    data = db.json.readTree(response.body());
                } catch (IOException ignored) {
                    // The upstream may return a binary attachment.
                }
                int code = data == null ? 0 : data.path("code").asInt();
                if (response.statusCode() == 401 || EXPIRED.contains(code)) {
                    stale = token;
                    continue;
                }
                var result = ResponseEntity.status(response.statusCode());
                String error = response.statusCode() >= 400 ? "upstream HTTP " + response.statusCode() : null;
                if (code == 99991679 || code == 99991672) {
                    var missing = new LinkedHashSet<String>();
                    for (var violation : data.path("error").path("permission_violations")) {
                        String subject = violation.path("subject").asText("").strip();
                        if (!subject.isBlank()) missing.add(subject);
                    }
                    if (!missing.isEmpty()) result.header("X-Multica-Lark-Missing-Scopes", String.join(",", missing));
                    error = missing.isEmpty() ? "missing Feishu / Lark scope (" + code + ")" : "missing scopes (" + code + "): " + String.join(", ", missing);
                }
                for (String key : List.of("Content-Type", "Content-Disposition", "X-Tt-Logid", "Mcp-Session-Id")) {
                    response.headers().firstValue(key).ifPresent(v -> result.header(key, v));
                }
                calls.touch(run, account);
                calls.log(run, app, tool.name, tool.action, error == null ? "ok" : "error", null, error, null);
                return result.body(response.body());
            }
        } catch (AppHttp.Upstream | IllegalArgumentException ex) {
            calls.log(run, app, tool.name, tool.action, "error", null, "upstream failed", null);
            return error(502, "upstream_failed", "upstream Feishu / Lark request failed");
        }
        calls.log(run, app, tool.name, tool.action, "error", null, "sign-in expired", null);
        return error(401, "sign_in_expired", "Feishu / Lark sign-in expired. Call apps_request_connection on multica_apps with app=\"feishu\" and end your turn.");
    }

    private String access(UUID id, String brand, String stale) {
        return db.transaction.execute(tx -> {
            Row row = db.find(LARK, "LockLarkAppConnection", id);
            if (row == null || !brand.equals(row.str("brand")) || !"active".equals(row.str("status"))) return null;
            Timestamp expiry = (Timestamp) row.get("expires_at");
            String token = new String(apps.box.open(row.bytes("access_token")), UTF_8);
            if (!token.equals(stale) && !token.isEmpty() && (expiry == null || expiry.toInstant().isAfter(Instant.now().plusSeconds(120)))) return token;
            if (row.bytes("refresh_token") != null) {
                byte[] input = db.encode(values("client_id", row.str("app_id"), "client_secret", new String(apps.box.open(row.bytes("app_secret")), UTF_8),
                        "grant_type", "refresh_token", "refresh_token", new String(apps.box.open(row.bytes("refresh_token")), UTF_8))).getBytes(UTF_8);
                var response = http.send("POST", LarkApps.host("accounts", brand) + "/oauth/v3/token", Map.of("Content-Type", "application/json"), input);
                var next = db.parse(new String(response.body(), UTF_8));
                String access = next.path("access_token").asText("");
                if (!access.isEmpty()) {
                    String refresh = next.path("refresh_token").asText("");
                    db.query(LARK, "UpdateLarkAppConnectionTokens", id, apps.box.seal(access.getBytes(UTF_8)),
                            refresh.isEmpty() ? row.bytes("refresh_token") : apps.box.seal(refresh.getBytes(UTF_8)),
                            LarkApps.expires(next.path("expires_in").asLong(7200)),
                            LarkApps.expires(next.path("refresh_token_expires_in").asLong(next.path("refresh_expires_in").asLong()))).update();
                    return access;
                }
                if (!Set.of("invalid_grant", "expired_token", "invalid_client", "unauthorized_client", "access_denied").contains(next.path("error").asText())
                        && !Set.of(20026, 20037, 20064, 20073, 230027, 99991662, 99991673, 99991543, 10014).contains(next.path("code").asInt())) {
                    throw new AppHttp.Upstream(502);
                }
            }
            db.query(LARK, "SetLarkAppConnectionStatus", id, "expired").update();
            return null;
        });
    }
}
