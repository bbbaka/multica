package ai.multica.server.apps;

import static ai.multica.server.apps.AppPolicy.normalize;
import static ai.multica.server.apps.AppStore.Query.LARK;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.*;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class LarkApps {
    static final String UNSUPPORTED = "connectedapps: team account is not yet supported for Feishu / Lark";
    private static final String SESSION_ERROR = "connect session expired or invalid; please start again";
    private static final String REGISTRATION = "/oauth/v1/app/registration";
    private static final String SETUP = "please create or configure a Feishu / Lark app first";
    record Domain(String key, boolean recommended, List<String> scopes) {}

    private static final List<Domain> DOMAINS = List.of(
            new Domain("docs", true, List.of("docx:document", "docx:document:readonly", "docs:doc:readonly")),
            new Domain("drive", true, List.of("drive:drive", "drive:drive:readonly", "drive:file:upload")),
            new Domain("calendar", true, List.of("calendar:calendar", "calendar:calendar:readonly")),
            new Domain("im", true, List.of("im:message", "im:message:readonly", "im:chat:readonly")),
            new Domain("base", true, List.of("bitable:app", "bitable:app:readonly")),
            new Domain("sheets", true, List.of("sheets:spreadsheet", "sheets:spreadsheet:readonly")),
            new Domain("task", true, List.of("task:task:read", "task:task:write")),
            new Domain("wiki", true, List.of("wiki:wiki", "wiki:wiki:readonly")),
            new Domain("contact", true, List.of("contact:user.base:readonly", "contact:contact.base:readonly")),
            new Domain("mail", false, List.of("mail:user_mailbox.message:readonly", "mail:user_mailbox.message:send")),
            new Domain("approval", false, List.of("approval:approval:readonly")),
            new Domain("minutes", false, List.of("minutes:minutes:readonly", "vc:meeting:readonly")),
            new Domain("okr", false, List.of("okr:okr:readonly")));

    private final Apps apps;
    private final AppStore db;
    private final AppHttp http;
    private final ApplicationEventPublisher events;

    LarkApps(Apps apps, AppHttp http, ApplicationEventPublisher events) {
        this.apps = apps;
        this.db = apps.db;
        this.http = http;
        this.events = events;
    }

    static String brand(String input) {
        return Set.of("lark", "larksuite", "intl", "international").contains(normalize(input)) ? "lark" : "feishu";
    }

    static String host(String subdomain, String brand) {
        return "https://" + subdomain + ("lark".equals(brand) ? ".larksuite.com" : ".feishu.cn");
    }

    static List<String> words(String text) {
        return text == null || text.isBlank() ? List.of() : List.of(text.strip().split("(?U)\\s+"));
    }

    private static List<String> domains(String scopes) {
        var tokens = words(scopes);
        var result = DOMAINS.stream().filter(d -> !Collections.disjoint(d.scopes, tokens)).map(Domain::key).toList();
        return result.isEmpty() ? null : result;
    }

    static Map<String, Object> metadata(Row row) {
        var map = row.fields("brand app_id account_name");
        map.values().removeIf(v -> v == null || v.toString().isBlank());
        String scopes = row.str("granted_scopes");
        if (!scopes.isBlank()) map.put("granted_scopes", words(scopes));
        List<String> grants = domains(scopes);
        if (grants != null) map.put("granted_domains", grants);
        return map;
    }

    static String scopes(List<String> domains, List<String> extra, String existing) {
        var selected = domains == null ? List.of() : domains.stream().map(AppPolicy::normalize).toList();
        var grants = new TreeSet<>(words(existing));
        boolean defaults = selected.isEmpty() && (extra == null || extra.isEmpty()) && grants.isEmpty();
        grants.add("offline_access");
        for (Domain preset : DOMAINS) {
            if ((defaults && preset.recommended) || selected.contains(preset.key)) grants.addAll(preset.scopes);
        }
        if (extra != null) extra.forEach(s -> grants.addAll(words(s)));
        return String.join(" ", grants);
    }

    private void check() {
        if (apps.box == null) throw new Failure(ResponseEntity.status(403)
                .body(values("code", "apps_not_configured", "error", "Feishu / Lark app is not configured")));
    }

    private Row existing(ReadContext ctx) {
        return db.find(LARK, "GetLarkAppConnectionForScope", "feishu", "personal", ctx.userId(), ctx.workspaceId());
    }

    @GetMapping("/api/apps/lark/domains")
    ResponseEntity<?> domains(HttpServletRequest req) {
        return apps.member(req, "failed to load app", ctx -> {
            check();
            var row = existing(ctx);
            Map<String, Object> existing = null;
            if (row != null && !"revoked".equals(row.str("status")) && !row.str("app_id").isEmpty()
                    && row.bytes("app_secret") != null && row.bytes("app_secret").length != 0) {
                existing = row.fields("app_id brand status account_name");
                existing.put("granted_domains", domains(row.str("granted_scopes")));
                existing.put("granted_scopes", words(row.str("granted_scopes")));
            }
            return values("domains", DOMAINS, "existing_app", existing);
        });
    }

    record Input(String scope, String brand, String sessionToken, String appId, String appSecret,
                 List<String> domains, List<String> scopes, boolean replaceScopes) {}

    private Input input(HttpServletRequest req, ReadContext ctx, boolean catalog) {
        if (catalog && !apps.catalog(ctx.workspaceId()).allows("feishu")) {
            throw new Failure(403, "Feishu / Lark is not enabled in this workspace");
        }
        Input i = body(req, Input.class);
        check();
        if (i.scope != null && !i.scope.isEmpty() && !"personal".equals(i.scope)) throw new Failure(400, UNSUPPORTED);
        return i;
    }

    private Object save(ReadContext ctx, String brand, String id, String secret, String openId) {
        if (id == null || secret == null || id.isBlank() || secret.isBlank()) throw new Failure(502, "app_id and app_secret are required");
        Row saved = db.find(LARK, "UpsertLarkAppCredentials", "feishu", "personal", ctx.userId(), ctx.workspaceId(), ctx.userId(),
                brand(brand), id.strip(), apps.box.seal(secret.strip().getBytes(UTF_8)), openId);
        return values("status", "ready", "app_id", saved.str("app_id"), "brand", saved.str("brand"));
    }

    @PostMapping("/api/apps/lark/manual-app")
    ResponseEntity<?> manual(HttpServletRequest req) {
        return apps.member(req, "failed to save app", ctx -> {
            Input i = input(req, ctx, true);
            return save(ctx, i.brand, i.appId, i.appSecret, "");
        });
    }

    private String seal(Object state) {
        return base64(apps.box.seal(db.encode(state).getBytes(UTF_8)));
    }

    private ObjectNode session(ReadContext ctx, String token, String kind) {
        try {
            var state = db.parse(new String(apps.box.open(Base64.getUrlDecoder().decode(token)), UTF_8));
            if (state instanceof ObjectNode node && ctx.workspaceId().toString().equals(state.path("w").asText())
                    && ctx.userId().toString().equals(state.path("o").asText()) && ctx.userId().toString().equals(state.path("u").asText())
                    && "personal".equals(state.path("s").asText()) && kind.equals(state.path("k").asText())
                    && state.path("e").asLong() >= Instant.now().getEpochSecond()) return node;
        } catch (RuntimeException ignored) {
            // Do not expose which part of the sealed session failed validation.
        }
        throw new Failure(400, SESSION_ERROR);
    }

    private JsonNode form(String brand, String path, Map<String, String> form, String basic) {
        var headers = new java.util.HashMap<String, String>();
        headers.put("Content-Type", "application/x-www-form-urlencoded");
        if (basic != null) headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString(basic.getBytes(UTF_8)));
        try {
            var response = http.send("POST", host("accounts", brand) + path, headers, AppHttp.form(form).getBytes(UTF_8));
            var data = db.parse(new String(response.body(), UTF_8));
            if (data != null && data.isObject()) return data;
        } catch (IllegalArgumentException | AppHttp.Upstream ignored) {
            // The form may contain client credentials.
        }
        throw new Failure(502, "lark request failed");
    }

    @PostMapping("/api/apps/lark/register/begin")
    ResponseEntity<?> register(HttpServletRequest req) {
        return apps.member(req, "failed to register", ctx -> {
            Input i = input(req, ctx, true);
            JsonNode result = form("feishu", REGISTRATION, Map.of("action", "begin", "archetype", "PersonalAgent",
                    "auth_method", "client_secret", "request_user_info", "open_id tenant_brand"), null);
            return begin(ctx, brand(i.brand), null, "", result);
        });
    }

    private Object begin(ReadContext ctx, String brand, Row row, String scopes, JsonNode result) {
        boolean register = row == null;
        String verb = register ? "lark registration begin" : "lark device auth";
        if (result.hasNonNull("error")) throw new Failure(502, verb + " failed: " + result.path("error_description").asText(result.path("error").asText()));
        String code = result.path("device_code").asText("");
        if (code.isBlank()) throw new Failure(502, verb + ": missing device_code");
        String user = result.path("user_code").asText("");
        int expires = result.path("expire_in").asInt(result.path("expires_in").asInt(register ? 600 : 240));
        String url = result.path("verification_uri_complete").asText(result.path("verification_uri").asText());
        if (register && !user.isEmpty()) url = host("open", brand) + "/page/cli?user_code=" + AppHttp.escape(user) + "&from=cli";
        var claims = values("k", register ? "register" : "auth", "dc", code, "b", brand, "pb", register ? "feishu" : brand,
                "s", "personal", "o", ctx.userId(), "u", ctx.userId(), "w", ctx.workspaceId(),
                "e", Instant.now().plusSeconds(expires <= 0 ? 900 : Math.min(expires, 900)).getEpochSecond());
        var response = values("verification_url", url, "user_code", user, "expires_in", expires,
                "interval", result.path("interval").asInt(5), "brand", brand);
        if (!register) {
            claims.putAll(values("aid", row.str("app_id"), "cid", row.id(), "sc", scopes));
            response.putAll(values("app_id", row.str("app_id"), "scopes", words(scopes), "domains", domains(scopes)));
        }
        response.put("session_token", seal(claims));
        return response;
    }

    @PostMapping("/api/apps/lark/register/poll")
    ResponseEntity<?> registerPoll(HttpServletRequest req) {
        return apps.member(req, "failed to save app", ctx -> {
            ObjectNode state = session(ctx, input(req, ctx, false).sessionToken, "register");
            String brand = state.path("pb").asText();
            var params = Map.of("action", "poll", "device_code", state.path("dc").asText());
            var data = form(brand, REGISTRATION, params, null);
            String tenant = data.path("user_info").path("tenant_brand").asText("");
            if (!tenant.isEmpty() && !brand(tenant).equals(brand) && !state.path("sw").asBoolean()) {
                brand = brand(tenant);
                state.put("pb", brand).put("b", brand).put("sw", true);
                data = form(brand, REGISTRATION, params, null);
            }
            if (!data.path("client_id").asText("").isBlank() && !data.path("client_secret").asText("").isBlank()) {
                return save(ctx, brand, data.path("client_id").asText(), data.path("client_secret").asText(),
                        data.path("user_info").path("open_id").asText());
            }
            return pending(data, state);
        });
    }

    private Object pending(JsonNode data, ObjectNode state) {
        String err = data.path("error").asText("");
        String status = switch (err) {
            case "", "authorization_pending", "slow_down" -> "pending";
            case "expired_token", "invalid_grant" -> "expired";
            case "access_denied" -> "denied";
            default -> "error";
        };
        var result = values("status", status);
        if ("pending".equals(status)) {
            result.put("interval", "slow_down".equals(err) ? 10 : 5);
            if (state != null) result.putAll(values("brand", state.path("pb").asText(), "session_token", seal(state)));
        } else {
            String message = data.path("error_description").asText("error".equals(status) ? err : "");
            if (!message.isBlank()) result.put("message", message);
        }
        return result;
    }

    private String secret(Row row) {
        if (row == null || row.str("app_id").isBlank()) throw new Failure(412, SETUP);
        try {
            return new String(apps.box.open(row.bytes("app_secret")), UTF_8);
        } catch (RuntimeException e) {
            throw new Failure(412, SETUP);
        }
    }

    @PostMapping("/api/apps/lark/auth/begin")
    ResponseEntity<?> auth(HttpServletRequest req) {
        return apps.member(req, "failed to load app", ctx -> {
            Input input = input(req, ctx, false);
            Row row = existing(ctx);
            String secret = secret(row);
            String scopes = scopes(input.domains, input.scopes, input.replaceScopes ? "" : row.str("granted_scopes"));
            var data = form(row.str("brand"), "/oauth/v1/device_authorization",
                    Map.of("client_id", row.str("app_id"), "scope", scopes), row.str("app_id") + ":" + secret);
            return begin(ctx, row.str("brand"), row, scopes, data);
        });
    }

    static Timestamp expires(long seconds) {
        return seconds > 0 ? Timestamp.from(Instant.now().plusSeconds(seconds)) : null;
    }

    @PostMapping("/api/apps/lark/auth/poll")
    ResponseEntity<?> authPoll(HttpServletRequest req) {
        return apps.member(req, "failed to activate app", ctx -> {
            var state = session(ctx, input(req, ctx, false).sessionToken, "auth");
            Row row = existing(ctx);
            String secret = secret(row);
            if (!row.id().toString().equals(state.path("cid").asText()) || !row.str("app_id").equals(state.path("aid").asText())) {
                throw new Failure(400, SESSION_ERROR);
            }
            var token = form(row.str("brand"), "/oauth/v3/token", Map.of("grant_type", "urn:ietf:params:oauth:grant-type:device_code",
                    "client_id", row.str("app_id"), "client_secret", secret, "device_code", state.path("dc").asText()), null);
            String access = token.path("access_token").asText("");
            if (access.isEmpty()) return pending(token, null);
            String refresh = token.path("refresh_token").asText("");
            String name = "", openId = "";
            try {
                var user = http.json("GET", host("open", row.str("brand")) + "/open-apis/authen/v1/user_info",
                        Map.of("Authorization", "Bearer " + access), null).path("data");
                name = user.path("name").asText("");
                openId = user.path("open_id").asText("");
            } catch (AppHttp.Upstream ignored) {
                // User info only supplies display metadata.
            }
            var saved = db.find(LARK, "ActivateLarkAppConnection", row.id(), apps.box.seal(access.getBytes(UTF_8)),
                    refresh.isEmpty() ? null : apps.box.seal(refresh.getBytes(UTF_8)), expires(token.path("expires_in").asLong(7200)),
                    expires(token.path("refresh_token_expires_in").asLong(token.path("refresh_expires_in").asLong())),
                    token.path("scope").asText(state.path("sc").asText()), values("account_name", name, "open_id", openId));
            events.publishEvent(new Apps.Connected(ctx.workspaceId(), ctx.userId(), "feishu", false));
            return values("status", "connected", "connection", AppsController.account(saved, ctx.userId(), Set.of()));
        });
    }
}
