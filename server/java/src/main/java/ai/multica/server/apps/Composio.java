package ai.multica.server.apps;

import static ai.multica.server.apps.AppHttp.escape;
import static ai.multica.server.apps.AppPolicy.normalize;
import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.Query.COMPOSIO;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.*;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppHttp.Upstream;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
class Composio {
    private static final List<String> KEY_MODES = List.of("API_KEY", "BEARER_TOKEN", "BASIC");
    private final Apps apps;
    private final AppStore db;
    private final AppHttp http;
    private final String base;
    private final Map<String, String> headers;
    private final Map<String, Cache> pages = new HashMap<>();

    Composio(Apps apps, AppHttp http) {
        this.apps = apps;
        this.db = apps.db;
        this.http = http;
        String override = apps.prop("COMPOSIO_BASE_URL");
        base = override.isEmpty() ? "https://backend.composio.dev/api/v3.1" : override.replaceFirst("/+$", "");
        headers = Map.of("x-api-key", apps.apiKey, "Content-Type", "application/json", "Accept", "application/json");
    }

    private JsonNode call(String method, String path, Object body) {
        return http.json(method, base + path, headers, body);
    }

    private record Cache(Instant expires, List<JsonNode> rows) {}

    private synchronized List<JsonNode> list(String path) {
        var cached = pages.get(path);
        if (cached != null && cached.expires.isAfter(Instant.now())) return cached.rows;
        var rows = new ArrayList<JsonNode>();
        String cursor = "";
        for (int i = 0; i < 20; i++) {
            var page = call("GET", path + (path.contains("?") ? "&" : "?") + "limit=1000"
                    + (cursor.isEmpty() ? "" : "&cursor=" + escape(cursor)), null);
            page.path("items").forEach(rows::add);
            cursor = page.path("next_cursor").asText("");
            if (cursor.isEmpty()) break;
        }
        if (pages.size() >= 256) pages.clear();
        pages.put(path, new Cache(Instant.now().plusSeconds(path.startsWith("/tools?") ? 600 : 300), rows));
        return rows;
    }

    private Map<String, JsonNode> authConfigs() {
        var map = new HashMap<String, JsonNode>();
        for (JsonNode ac : list("/auth_configs")) {
            String slug = normalize(ac.path("toolkit").path("slug").asText());
            if (slug.isEmpty() || ac.path("id").asText().isBlank() || "disabled".equals(normalize(ac.path("status").asText()))) continue;
            var old = map.get(slug);
            if (old != null) {
                boolean managed = ac.path("is_composio_managed").asBoolean();
                if (managed != old.path("is_composio_managed").asBoolean() ? managed
                        : ac.path("last_updated_at").asText().compareTo(old.path("last_updated_at").asText()) <= 0) continue;
            }
            map.put(slug, ac);
        }
        return map;
    }

    private static String keyMode(JsonNode toolkit) {
        if (toolkit.path("no_auth").asBoolean()) return "";
        var modes = new HashSet<String>();
        var needsProject = new HashSet<String>();
        for (var scheme : toolkit.path("auth_schemes")) modes.add(scheme.asText().strip().toUpperCase(Locale.ROOT));
        boolean infer = modes.isEmpty();
        for (var entry : toolkit.path("auth_config_details")) {
            String mode = entry.path("mode").asText().strip().toUpperCase(Locale.ROOT);
            if (infer) modes.add(mode);
            for (var field : entry.path("fields").path("auth_config_creation").path("required")) {
                if (field.path("default").asText("").isEmpty()) needsProject.add(mode);
            }
        }
        return KEY_MODES.stream().filter(m -> modes.contains(m) && !needsProject.contains(m)).findFirst().orElse("");
    }

    List<Map<String, Object>> catalog(boolean legacy) {
        var configs = authConfigs();
        var seen = new HashSet<String>();
        var out = new ArrayList<Map<String, Object>>();
        for (var tk : list("/toolkits?sort_by=usage")) {
            String slug = normalize(tk.path("slug").asText());
            if (slug.isEmpty() || !seen.add(slug)) continue;
            JsonNode ac = configs.get(slug);
            boolean managed = !tk.path("composio_managed_auth_schemes").isEmpty();
            if (ac == null && !managed && keyMode(tk).isEmpty()) continue;
            boolean key = ac == null ? !managed : KEY_MODES.contains(ac.path("auth_scheme").asText().toUpperCase(Locale.ROOT));
            String logo = tk.path("logo").asText("");
            if (logo.isEmpty()) logo = tk.path("meta").path("logo").asText("");
            if (logo.isEmpty()) logo = "https://logos.composio.dev/api/" + escape(slug);
            var result = values("slug", legacy ? tk.path("slug").asText() : slug, "name", tk.path("name").asText(), "logo", logo);
            for (var category : tk.path("meta").path("categories")) {
                String name = category.isTextual() ? category.asText() : category.path("name").asText("");
                if (name.isEmpty()) continue;
                result.put("category", name);
                if (!legacy && !category.path("id").asText("").isEmpty()) result.put("category_id", category.path("id").asText());
                break;
            }
            if (legacy) result.put("connectable", true);
            else result.put("connect_method", key ? "key" : "oauth");
            out.add(result);
        }
        return out;
    }

    private synchronized String authConfig(String slug) {
        JsonNode existing = authConfigs().get(slug);
        if (existing != null) return existing.path("id").asText();
        JsonNode tk = call("GET", "/toolkits/" + escape(slug), null);
        boolean managed = !tk.path("composio_managed_auth_schemes").isEmpty();
        String scheme = keyMode(tk);
        if (!managed && scheme.isEmpty()) throw new Upstream(404);
        var config = managed ? values("type", "use_composio_managed_auth") : values("type", "use_custom_auth",
                "authScheme", scheme, "name", tk.path("name").asText(slug), "credentials", Map.of());
        var created = call("POST", "/auth_configs", values("toolkit", Map.of("slug", slug), "auth_config", config));
        pages.remove("/auth_configs");
        String id = created.path("auth_config").path("id").asText("");
        if (id.isEmpty()) throw new Upstream(502);
        return id;
    }

    static boolean safe(String path) {
        return path != null && path.getBytes(UTF_8).length <= 512 && path.startsWith("/") && !path.startsWith("//")
                && path.chars().noneMatch(c -> c < 32 || c == 127 || c == '\\');
    }

    String begin(UUID actor, UUID ws, boolean team, String slug, String returnTo, boolean desktop) {
        String user = team ? "ws_" + ws : actor.toString();
        String config = authConfig(slug);
        var claims = values("u", user, "t", slug, "a", config);
        if (team) claims.putAll(values("w", ws, "c", actor));
        else if (ws != null) claims.put("pw", ws);
        if (safe(returnTo)) claims.put("r", returnTo);
        if (desktop) claims.put("d", true);
        claims.put("e", Instant.now().plusSeconds(300).getEpochSecond());
        String payload = base64(db.encode(claims).getBytes(UTF_8));
        String callback = apps.callbackBase + "/api/integrations/composio/callback?state=" + payload + "." + base64(mac(apps.secret, payload));
        return call("POST", "/connected_accounts/link", values("auth_config_id", config, "user_id", user,
                "callback_url", callback)).path("redirect_url").asText();
    }

    JsonNode state(String token) {
        int dot = token.indexOf('.');
        if (dot < 1) return MissingNode.getInstance();
        String payload = token.substring(0, dot);
        if (!MessageDigest.isEqual(base64(mac(apps.secret, payload)).getBytes(UTF_8), token.substring(dot + 1).getBytes(UTF_8))) {
            return MissingNode.getInstance();
        }
        try {
            JsonNode claims = db.parse(new String(Base64.getUrlDecoder().decode(payload), UTF_8));
            if (claims != null && claims.path("e").isIntegralNumber() && Instant.now().getEpochSecond() <= claims.path("e").asLong()) {
                return claims;
            }
        } catch (IllegalArgumentException ignored) {
            // Invalid state always uses the same failure redirect.
        }
        return MissingNode.getInstance();
    }

    boolean finish(JsonNode state, String account) {
        String user = state.path("u").asText();
        String config = state.path("a").asText();
        String slug = state.path("t").asText();
        if (account.isBlank() || user.isBlank() || config.isBlank() || slug.isBlank()) return false;
        boolean verified = false;
        for (var row : call("GET", "/connected_accounts?connected_account_ids=" + escape(account), null).path("items")) {
            if (!account.equals(row.path("id").asText())) continue;
            verified = user.equals(row.path("user_id").asText()) && config.equals(row.path("auth_config").path("id").asText());
            break;
        }
        if (!verified) return false;
        if (!state.has("w")) {
            UUID ws = ReadContext.parseId(state.path("pw").asText());
            if (state.has("pw") && ws == null) return false;
            db.find(COMPOSIO, "UpsertUserComposioConnection", uuid(user, "user id"), slug, config, account, user, values("workspace_id", ws));
            return true;
        }
        UUID ws = uuid(state.path("w").asText(), "workspace id");
        UUID actor = uuid(state.path("c").asText(), "user id");
        if (!user.equals("ws_" + ws)) return false;
        Runnable admitted;
        try {
            admitted = apps.connectionGate(ws, slug);
        } catch (Failure denied) {
            revokeQuietly(account);
            throw denied;
        }
        var saved = db.find(APPS, "UpsertWorkspaceComposioConnection", ws, slug, config, account, user, actor);
        admitted.run();
        for (var old : db.rows(APPS, "RevokeOtherWorkspaceComposioConnections", ws, slug, saved.id())) {
            revokeQuietly(old.str("connected_account_id"));
        }
        return true;
    }

    private void revokeQuietly(String account) {
        try {
            revoke(account);
        } catch (Upstream ignored) {
            // The previous account has already been disabled in Multica.
        }
    }

    void revoke(String account) {
        String path = "/connected_accounts/" + escape(account);
        for (String method : List.of("POST", "DELETE")) {
            try {
                call(method, path + ("POST".equals(method) ? "/revoke" : ""), null);
            } catch (Upstream e) {
                if (e.status != 404) throw e;
            }
        }
    }

    List<JsonNode> tools(String slug) {
        return list("/tools?toolkit_slug=" + escape(slug) + "&toolkit_versions=latest").stream()
                .filter(t -> !t.path("is_deprecated").asBoolean()).toList();
    }

    JsonNode tool(String slug, String tool) {
        String upper = tool.strip().toUpperCase(Locale.ROOT);
        try {
            for (var t : tools(slug)) {
                if (upper.equalsIgnoreCase(t.path("slug").asText())) return t;
            }
        } catch (Upstream ignored) {
            // Fall back to the provider's individual tool lookup.
        }
        var t = call("GET", "/tools/" + escape(upper) + "?toolkit_version=latest", null);
        if (!slug.equalsIgnoreCase(t.path("toolkit").path("slug").asText())) throw new Upstream(404);
        return t;
    }

    JsonNode execute(Row account, JsonNode tool, JsonNode args) {
        if (account.str("composio_user_id").isBlank() || account.str("connected_account_id").isBlank()) throw new Upstream(400);
        String version = tool.path("version").asText("");
        return call("POST", "/tools/execute/" + escape(tool.path("slug").asText()),
                values("arguments", args, "connected_account_id", account.str("connected_account_id"),
                        "user_id", account.str("composio_user_id"), "version", version.isEmpty() ? "latest" : version));
    }
}
