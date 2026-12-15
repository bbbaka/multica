package ai.multica.server.apps;

import static ai.multica.server.apps.AppPolicy.normalize;
import static ai.multica.server.apps.AppStore.Query.*;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.*;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppHttp.Upstream;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URLDecoder;
import java.sql.Timestamp;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.web.bind.annotation.*;

@RestController
class ConnectionsController {
    private static final String BASE = "/api/integrations/composio";
    private final Apps apps;
    private final AppStore db;
    private final Composio composio;
    private final AppOverlay overlay;
    private final RemoteApps remote;
    private final ApplicationEventPublisher events;

    ConnectionsController(Apps apps, Composio composio, AppOverlay overlay, RemoteApps remote, ApplicationEventPublisher events) {
        this.apps = apps;
        this.db = apps.db;
        this.composio = composio;
        this.overlay = overlay;
        this.remote = remote;
        this.events = events;
    }

    @GetMapping(BASE + "/toolkits")
    Object toolkits() {
        apps.check(true);
        try {
            return composio.catalog(true);
        } catch (Upstream e) {
            throw new Failure(502, "failed to list composio toolkits");
        }
    }

    @GetMapping("/api/apps/catalog")
    ResponseEntity<?> catalog(HttpServletRequest req) {
        return apps.member(req, "failed to load apps", ctx -> {
            boolean viewAll = admin(ctx) && "all".equals(req.getParameter("view"));
            Catalog catalog = apps.catalog(ctx.workspaceId());
            var entries = new ArrayList<Map<String, Object>>();
            if (apps.box != null) {
                entries.add(values("slug", "mobbin", "name", "Mobbin", "category", "design", "provider", "multica_remote"));
                entries.add(values("slug", "feishu", "name", "Feishu / Lark", "category", "collaboration", "provider", "multica_cli"));
            }
            try {
                for (var entry : composio.catalog(false)) {
                    String slug = (String) entry.get("slug");
                    if (!overlay.remote(slug) && !overlay.lark(slug)) entries.add(entry);
                }
            } catch (Upstream e) {
                throw new Failure(502, "failed to load apps");
            }
            var result = new ArrayList<Map<String, Object>>();
            for (var entry : entries) {
                String slug = (String) entry.get("slug");
                boolean allowed = catalog.allows(slug);
                if (!viewAll && !allowed) continue;
                String scope = AppPolicy.recommendedScope(slug);
                entry.put("curated", scope != null);
                entry.put("allowed", allowed);
                if (scope != null && !scope.isEmpty()) entry.put("recommended_scope", scope);
                result.add(entry);
            }
            result.sort(Comparator.comparing(entry -> !Boolean.TRUE.equals(entry.get("curated"))));
            return values("catalog_mode", catalog.mode(), "apps", result);
        });
    }

    static String classify(String slug, String name, JsonNode tool) {
        var tags = new ArrayList<String>();
        tool.path("tags").forEach(tag -> tags.add(tag.asText()));
        for (String tag : List.of("readOnlyHint", "destructiveHint")) {
            if (tool.path("annotations").path(tag).asBoolean()) tags.add(tag);
        }
        return AppPolicy.classify(slug, name, tags);
    }

    @GetMapping("/api/apps/tools")
    ResponseEntity<?> tools(HttpServletRequest req) {
        return apps.member(req, "failed to load tools", ctx -> {
            String slug = requiredSlug(req.getParameter("toolkit_slug"));
            if (overlay.lark(slug)) return Map.of("tools", List.of());
            var overrides = new HashMap<String, String>();
            for (var row : db.rows(APPS, "ListAppToolClassOverrides", ctx.workspaceId(), slug)) {
                overrides.put(row.str("tool_slug").toUpperCase(Locale.ROOT), row.str("action_class"));
            }
            try {
                List<JsonNode> tools;
                if (overlay.remote(slug)) {
                    var account = overlay.account(ctx.workspaceId(), ctx.userId(), slug, "team");
                    if (account == null) account = overlay.account(ctx.workspaceId(), ctx.userId(), slug, "personal");
                    tools = remote.tools(account);
                } else tools = composio.tools(slug);
                return Map.of("tools", tools.stream().map(t -> {
                    String name = t.path(overlay.remote(slug) ? "name" : "slug").asText();
                    String auto = classify(slug, name, t);
                    String override = overrides.get(name.toUpperCase(Locale.ROOT));
                    return values("slug", name, "name", t.path("name").asText(), "description", t.path("description").asText(),
                            "auto_class", auto, "class", override == null ? auto : override, "overridden", override != null);
                }).toList());
            } catch (Upstream e) {
                throw new Failure(502, "failed to load tools");
            }
        });
    }

    record Connect(String toolkitSlug, String returnTo, boolean desktop) {}

    @PostMapping(BASE + "/connect/init")
    Object init(HttpServletRequest req) {
        apps.check(true);
        var input = body(req, Connect.class);
        try {
            return Map.of("redirect_url", composio.begin(user(req), null, false, requiredSlug(input.toolkitSlug), "", false));
        } catch (Upstream e) {
            if (e.status == 404) throw new Failure(400, "toolkit not supported");
            throw new Failure(502, "failed to start composio connect");
        }
    }

    @PostMapping("/api/apps/team/connect")
    ResponseEntity<?> team(HttpServletRequest req) {
        return connect(req, true);
    }

    @PostMapping("/api/apps/personal/connect")
    ResponseEntity<?> personal(HttpServletRequest req) {
        return connect(req, false);
    }

    private ResponseEntity<?> connect(HttpServletRequest req, boolean team) {
        return apps.member(req, "failed to list team accounts", ctx -> {
            if (team && !admin(ctx)) throw new Failure(403, "only workspace admins can connect team accounts");
            var input = body(req, Connect.class);
            String slug = apps.allowedSlug(ctx.workspaceId(), input.toolkitSlug);
            if (team) apps.connectionGate(ctx.workspaceId(), slug);
            if (overlay.lark(slug)) throw new Failure(400, team ? LarkApps.UNSUPPORTED
                    : "Feishu / Lark connects through the /api/apps/lark/* device flow");
            try {
                return Map.of("redirect_url", overlay.remote(slug) ? remote.begin(ctx, team, input.returnTo, input.desktop)
                        : composio.begin(ctx.userId(), ctx.workspaceId(), team, slug, input.returnTo, input.desktop));
            } catch (Upstream ex) {
                if (ex.status == 404) throw new Failure(400, "app not supported");
                throw new Failure(502, "failed to start connect");
            }
        });
    }

    @NoSessionRequired
    @GetMapping(BASE + "/callback")
    ResponseEntity<?> callback(HttpServletRequest req) {
        apps.check(true);
        return finish(req, composio.state(param(req, "state")), false);
    }

    @NoSessionRequired
    @GetMapping("/api/apps/oauth/callback")
    ResponseEntity<?> oauth(HttpServletRequest req) {
        apps.check(false);
        return finish(req, remote.state(param(req, "state")), true);
    }

    private ResponseEntity<?> finish(HttpServletRequest req, JsonNode state, boolean mobbin) {
        boolean success = false, locked = false;
        boolean team = mobbin ? "team".equals(state.path("s").asText()) : state.has("w");
        String slug = state.path(mobbin ? "a" : "t").asText();
        try {
            success = mobbin ? param(req, "error").isEmpty() && remote.finish(state, param(req, "code"))
                    : "success".equals(normalize(req.getParameter("status"))) && composio.finish(state, param(req, "connected_account_id"));
            if (success) {
                UUID ws = ReadContext.parseId(state.path(mobbin || team ? "w" : "pw").asText());
                UUID actor = ReadContext.parseId(state.path(!mobbin && team ? "c" : "u").asText());
                if (ws != null && actor != null) events.publishEvent(new Connected(ws, actor, slug, team));
            }
        } catch (Failure ex) {
            locked = ex.response.getStatusCode().value() == 403;
        } catch (RuntimeException ignored) {
            // The callback deliberately collapses provider and storage failures into one redirect.
        }
        String url = apps.frontend + redirect(state.path("r").asText(), state.path("d").asBoolean(), slug, team, success, locked);
        return ResponseEntity.status(302).header("Location", url).build();
    }

    static String redirect(String path, boolean desktop, String slug, boolean team, boolean success, boolean locked) {
        var query = new TreeMap<String, String>();
        if (!desktop && !Composio.safe(path)) {
            query.put("tab", "apps");
            if (team) query.put("scope", "team");
            if (success) query.put("connected", slug);
            else query.put("error", "composio_connect_failed");
            if (locked) query.put("reason", "feature_locked");
            return "/settings?" + AppHttp.form(query);
        }
        if (desktop) {
            if (Composio.safe(path)) query.put("return_to", path);
            path = "/apps/return";
        } else if (path.contains("?")) {
            int at = path.indexOf('?');
            try {
                for (String pair : path.substring(at + 1).split("&")) {
                    if (pair.isEmpty()) continue;
                    String[] parts = pair.split("=", 2);
                    query.put(URLDecoder.decode(parts[0], UTF_8), parts.length == 2 ? URLDecoder.decode(parts[1], UTF_8) : "");
                }
            } catch (IllegalArgumentException e) {
                query.clear();
            }
            path = path.substring(0, at);
        }
        if (success) query.put("app_connected", slug);
        else if (!slug.isEmpty()) query.put("app_connect_error", slug);
        else query.put("error", "composio_connect_failed");
        if (locked) query.put("app_connect_error_reason", "feature_locked");
        return path + "?" + AppHttp.form(query);
    }

    @GetMapping(BASE + "/connections")
    Object connections(HttpServletRequest req) {
        apps.check(true);
        return db.rows(COMPOSIO, "ListAllActiveUserComposioConnections", user(req)).stream().map(r -> {
            var result = r.fields("id toolkit_slug status last_used_at");
            result.put("connected_at", ((Timestamp) r.get("connected_at")).toInstant().truncatedTo(ChronoUnit.SECONDS).toString());
            return result;
        }).toList();
    }

    private Row connection(String id, UUID owner, boolean team) {
        UUID key = uuid(id, "connection id");
        Row row = team ? db.find(APPS, "GetWorkspaceComposioConnection", key, owner)
                : db.find(COMPOSIO, "GetUserComposioConnection", key, owner);
        if (row == null && apps.box != null) row = db.find(REMOTE, "GetRemoteAppConnectionForOwner", key, team ? "team" : "personal", owner);
        if (row == null && apps.box != null && !team) row = db.find(LARK, "GetLarkAppConnectionForOwner", key, "personal", owner);
        if (row == null) throw new Failure(404, team ? "connection not found" : "composio connection not found");
        return row;
    }

    @GetMapping(BASE + "/connections/{id}/impact")
    Object impact(HttpServletRequest req, @PathVariable String id) {
        apps.check(true);
        UUID owner = user(req);
        Row account = connection(id, owner, false);
        var agents = db.rows(APPS, "ListPersonalAppAgentsForUser", values("user_id", owner, "toolkit_slug", slug(account)))
                .stream().filter(a -> account.id("workspace_id") == null || account.id("workspace_id").equals(a.id("workspace_id"))).toList();
        var active = db.rows(APPS, "ListAgentsWithActiveTasksForOriginator", values("originator_user_id", owner,
                "agent_ids", new SqlArrayValue("uuid", agents.stream().map(Row::id).toArray()))).stream().map(a -> a.id("agent_id")).toList();
        return Map.of("agents", agents.stream().map(a -> {
            var view = a.fields("id name workspace_id workspace_name");
            view.put("running", active.contains(a.id()));
            return view;
        }).toList());
    }

    private void disconnect(Row row, UUID owner, boolean team) {
        if ("revoked".equals(row.str("status"))) return;
        if (row.containsKey("app_slug")) {
            if (row.containsKey("brand")) db.query(LARK, "SetLarkAppConnectionStatus", row.id(), "revoked").update();
            else db.query(REMOTE, "SetRemoteAppConnectionStatus", row.id(), "revoked").update();
            return;
        }
        if (!team && !"active".equals(row.str("status"))) return;
        try {
            composio.revoke(row.str("connected_account_id"));
        } catch (Upstream e) {
            throw new Failure(502, team ? "failed to disconnect" : "failed to disconnect composio connection");
        }
        if (team) db.query(APPS, "SetWorkspaceComposioConnectionStatus", row.id(), owner, "revoked").update();
        else db.query(COMPOSIO, "MarkUserComposioConnectionRevoked", row.id(), owner).update();
    }

    @DeleteMapping(BASE + "/connections/{id}")
    ResponseEntity<?> delete(HttpServletRequest req, @PathVariable String id) {
        apps.check(true);
        disconnect(connection(id, user(req), false), user(req), false);
        return ResponseEntity.noContent().build();
    }

    @DeleteMapping("/api/apps/team/connections/{id}")
    ResponseEntity<?> deleteTeam(HttpServletRequest req, @PathVariable String id) {
        return apps.member(req, "failed to disconnect", ctx -> {
            if (!admin(ctx)) throw new Failure(403, "only workspace admins can disconnect team accounts");
            var row = connection(id, ctx.workspaceId(), true);
            disconnect(row, ctx.workspaceId(), true);
            for (var request : db.rows(APPS, "CancelPendingTeamAppActionRequests", ctx.workspaceId(), slug(row))) {
                events.publishEvent(new Apps.Decided(request));
            }
            return null;
        });
    }
}
