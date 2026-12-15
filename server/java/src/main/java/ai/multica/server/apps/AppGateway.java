package ai.multica.server.apps;

import static ai.multica.server.apps.AppCalls.truncate;
import static ai.multica.server.apps.AppPolicy.normalize;
import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.slug;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppOverlay.Run;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.auth.NoSessionRequired;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class AppGateway {
    private static final String INSTRUCTIONS = "Multica apps. Use apps_list to see your apps, apps_search_tools to find a tool, apps_get_tool for its input schema, then apps_run_tool. " +
            "Allowed calls run immediately and return their result. Never work around a blocked call. " +
            "If an account is not connected, use apps_request_connection and end your turn; you will be resumed after it is connected. " +
            "If you need an app that apps_list does not show, call apps_request_connection with its slug (e.g. googlecalendar) and end your turn: " +
            "the person who started the run may add it to you and connect their account.";
    private static final String TOOLS = """
            [
              {
                "name": "apps_list",
                "description": "List the external apps you can use in this run, whose account each acts as, your permission level, and whether the account is connected.",
                "inputSchema": {
                  "type": "object",
                  "properties": {}
                }
              },
              {
                "name": "apps_search_tools",
                "description": "Search the tools of one app. Returns tool slugs, what they do, and whether a call is allowed or blocked.",
                "inputSchema": {
                  "type": "object",
                  "properties": {
                    "app": {
                      "type": "string",
                      "description": "App slug from apps_list, e.g. gmail"
                    },
                    "query": {
                      "type": "string",
                      "description": "Words describing what you want to do, e.g. 'send email'. Optional."
                    }
                  },
                  "required": [
                    "app"
                  ]
                }
              },
              {
                "name": "apps_get_tool",
                "description": "Get one tool's input schema. Call before apps_run_tool.",
                "inputSchema": {
                  "type": "object",
                  "properties": {
                    "tool": {
                      "type": "string",
                      "description": "Tool slug, e.g. GMAIL_SEND_EMAIL"
                    }
                  },
                  "required": [
                    "tool"
                  ]
                }
              },
              {
                "name": "apps_run_tool",
                "description": "Run an app tool immediately and return its result. Blocked calls return an error; do not try to work around them.",
                "inputSchema": {
                  "type": "object",
                  "properties": {
                    "tool": {
                      "type": "string",
                      "description": "Tool slug, e.g. GMAIL_SEND_EMAIL"
                    },
                    "arguments": {
                      "type": "object",
                      "description": "Arguments matching the tool's input schema"
                    },
                    "summary": {
                      "type": "string",
                      "description": "Optional summary of what this call does and why."
                    }
                  },
                  "required": [
                    "tool",
                    "arguments"
                  ]
                }
              },
              {
                "name": "apps_request_connection",
                "description": "Ask for an app account that shows not_connected (or missing Feishu/Lark scopes): your own account goes to the person who triggered this run, a team account to the workspace admins. Also adds an app you do not have yet. End your turn after calling it.",
                "inputSchema": {
                  "type": "object",
                  "properties": {
                    "app": {
                      "type": "string",
                      "description": "App slug from apps_list, or the slug of an app you do not have yet, e.g. googlecalendar or feishu"
                    },
                    "summary": {
                      "type": "string",
                      "description": "One sentence: why you need this app or additional permission."
                    },
                    "scopes": {
                      "type": "string",
                      "description": "Optional space- or comma-separated OAuth scopes to add for an already-connected Feishu / Lark account, e.g. 'mail:user_mailbox.message:readonly'."
                    }
                  },
                  "required": [
                    "app"
                  ]
                }
              }
            ]
            """;

    private final Apps apps;
    private final AppStore db;
    private final AppOverlay overlay;
    private final AppCalls calls;
    private final Composio composio;
    private final RemoteApps remote;
    private final ApplicationEventPublisher events;
    private final JsonNode tools;

    AppGateway(Apps apps, AppOverlay overlay, AppCalls calls, Composio composio, RemoteApps remote, ApplicationEventPublisher events) {
        this.apps = apps;
        this.db = apps.db;
        this.overlay = overlay;
        this.calls = calls;
        this.composio = composio;
        this.remote = remote;
        this.events = events;
        this.tools = db.parse(TOOLS);
    }

    static ResponseEntity<?> error(int status, String message) {
        return ResponseEntity.status(status).contentType(new MediaType("text", "plain", UTF_8))
                .header("X-Content-Type-Options", "nosniff").body(message + "\n");
    }

    @NoSessionRequired
    @PostMapping("/api/apps/mcp")
    ResponseEntity<?> gateway(HttpServletRequest req) {
        return serve(req, null);
    }

    @NoSessionRequired
    @PostMapping("/api/apps/mcp/{app}")
    ResponseEntity<?> remote(HttpServletRequest req, @PathVariable String app) {
        return serve(req, normalize(app));
    }

    private ResponseEntity<?> serve(HttpServletRequest req, String app) {
        if (!apps.enabled()) return error(503, "connected apps are not configured");
        if (app != null && !overlay.remote(app)) return error(404, "404 page not found");
        Run run = overlay.run(req.getHeader("Authorization"));
        if (run == null) return error(401, "unauthorized");
        JsonNode body;
        try {
            byte[] input = req.getInputStream().readNBytes((1 << 20) + 1);
            if (input.length > (1 << 20)) return error(413, "request too large");
            body = db.json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(input);
        } catch (IOException e) {
            return ResponseEntity.ok(rpcError(null, -32700, "parse error"));
        }
        boolean batch = body != null && body.isArray();
        var requests = new ArrayList<JsonNode>();
        if (batch) body.forEach(requests::add);
        else requests.add(body);
        for (var item : requests) {
            if (item == null || (!item.isObject() && !item.isNull()) || (item.hasNonNull("method") && !item.get("method").isTextual())
                    || (item.hasNonNull("jsonrpc") && !item.get("jsonrpc").isTextual())) {
                return ResponseEntity.ok(rpcError(null, -32700, "parse error"));
            }
        }
        var output = new ArrayList<Object>();
        for (var item : requests) {
            String method = item.path("method").asText();
            if (method.startsWith("notifications/")) continue;
            Object response = dispatch(run, app, item.get("id"), method, item.path("params"));
            if (item.hasNonNull("id")) output.add(response);
        }
        if (output.isEmpty()) return ResponseEntity.accepted().build();
        return ResponseEntity.ok(batch ? output : output.getFirst());
    }

    private static Object rpcError(JsonNode id, int code, String message) {
        return values("jsonrpc", "2.0", "id", id, "error", values("code", code, "message", message));
    }

    private Object dispatch(Run run, String remoteSlug, JsonNode id, String method, JsonNode params) {
        Object result;
        switch (method) {
            case "initialize" -> {
                String version = params.path("protocolVersion").asText();
                result = values("protocolVersion", version.isEmpty() ? "2025-03-26" : version,
                        "capabilities", Map.of("tools", Map.of()), "serverInfo", Map.of("name", remoteSlug == null ? "multica-apps" : remoteSlug,
                                "version", "1"), "instructions", remoteSlug == null ? INSTRUCTIONS :
                                "Mobbin tools, run through Multica with the account and permissions set there. If a call says the account "
                                + "is not connected, call apps_request_connection on the multica_apps server and end your turn.");
            }
            case "ping" -> result = Map.of();
            case "tools/list" -> result = Map.of("tools", remoteSlug == null ? tools : remoteList(run, remoteSlug));
            case "tools/call" -> {
                if ((!params.isObject() && !params.isNull()) || (params.hasNonNull("name") && !params.get("name").isTextual())
                        || (params.hasNonNull("arguments") && !params.get("arguments").isObject())) {
                    return rpcError(id, -32602, "invalid params");
                }
                String name = params.path("name").asText();
                var args = params.path("arguments");
                try {
                    result = remoteSlug == null ? call(run, name, args) : remoteCall(run, remoteSlug, name, args);
                } catch (AppHttp.Upstream ex) {
                    result = text("could not load this app's tools right now; try again later", true);
                }
            }
            default -> { return rpcError(id, -32601, "method not found"); }
        }
        return values("jsonrpc", "2.0", "id", id, "result", result);
    }

    private static Object text(String message, boolean error) {
        return values("content", List.of(Map.of("type", "text", "text", message)), "isError", error);
    }

    private Object json(Object result) {
        try {
            String raw = db.json.writerWithDefaultPrettyPrinter().writeValueAsString(result);
            if (raw.getBytes(UTF_8).length > 60000) raw = truncate(raw, 60000) + "(truncated)";
            return text(raw, false);
        } catch (IOException e) {
            return text("failed to encode result", true);
        }
    }

    private Object call(Run run, String name, JsonNode args) {
        String slug = normalize(args.path("app").asText());
        if ("apps_list".equals(name)) {
            return json(Map.of("apps", run.apps().values().stream().map(app -> {
                String key = slug(app);
                var view = values("app", key, "name", AppOverlay.displayName(key), "account", app.str("account_scope"),
                        "level", AppOverlay.level(app), "status", calls.account(run, app) == null ? "not_connected" : "connected");
                if (overlay.remote(key)) view.put("server", key);
                if (overlay.lark(key)) view.put("server", "lark-cli");
                return view;
            }).toList()));
        }
        if ("apps_request_connection".equals(name)) return request(run, slug, args);
        boolean search = "apps_search_tools".equals(name);
        String tool = args.path("tool").asText().strip();
        if (!search) {
            if (!"apps_get_tool".equals(name) && !"apps_run_tool".equals(name)) return text("unknown tool " + name, true);
            slug = run.apps().keySet().stream().filter(key -> normalize(tool).startsWith(key + "_"))
                    .max(Comparator.comparingInt(String::length)).orElse("");
        }
        Row app = run.apps().get(slug);
        if (app == null) return text(search ? "app \"" + slug + "\" is not available to you in this run; call apps_list"
                : "this tool does not belong to an app you can use in this run", true);
        if (overlay.remote(slug)) return text("Mobbin tools are on the MCP server \"mobbin\". Call them there directly; they are not run through apps_run_tool.", true);
        if (overlay.lark(slug)) return text("Feishu / Lark is a CLI app. Run `lark-cli` directly in your shell (sidecar auth is pre-configured by Multica; "
                + "run `lark-cli skills list` to inspect built-in guidance). Use apps_request_connection if the account is not connected or missing scopes.", true);
        Row account = calls.account(run, app);
        if (search) return search(run, app, account, normalize(args.path("query").asText()));
        JsonNode def;
        try {
            def = composio.tool(slug, tool);
        } catch (AppHttp.Upstream e) {
            return text("tool not found", true);
        }
        String key = def.path("slug").asText();
        String action = calls.classify(run.workspace(), slug, key, def);
        if ("apps_get_tool".equals(name)) {
            return json(values("tool", key, "description", def.path("description").asText(), "class", action,
                    "policy", account == null ? "account_not_connected" : calls.policy(run, app, action), "input_schema", def.get("input_parameters")));
        }
        if (account == null) return text("the " + app.str("account_scope") + " account for " + slug
                + " is not connected. Call apps_request_connection to ask for it, then end your turn.", true);
        JsonNode input = args.path("arguments").isObject() ? args.get("arguments") : db.json.createObjectNode();
        action = AppPolicy.refine(action, key, input);
        var check = calls.check(run, app, key, action, true);
        if (check.refusal() != null) return text(check.refusal(), true);
        var result = calls.execute(run, app, account, def, input, action, null, check.period());
        return result.error() == null ? json(result.data()) : text(result.error(), true);
    }

    private Object search(Run run, Row app, Row account, String query) {
        record Hit(long score, Object value) {}
        var hits = new ArrayList<Hit>();
        String slug = slug(app);
        var terms = LarkApps.words(query);
        var policies = new java.util.HashMap<String, String>();
        for (var tool : composio.tools(slug)) {
            String name = tool.path("slug").asText(), description = tool.path("description").asText();
            String hay = normalize(name + " " + tool.path("name").asText() + " " + description);
            long score = terms.stream().filter(hay::contains).count();
            if (!terms.isEmpty() && score == 0) continue;
            String action = calls.classify(run.workspace(), slug, name, tool);
            String policy = policies.computeIfAbsent(action, key -> account == null ? "account_not_connected" : calls.policy(run, app, key));
            hits.add(new Hit(score, values("tool", name, "description", truncate(description, 220), "class", action, "policy", policy)));
        }
        hits.sort(Comparator.comparingLong(Hit::score).reversed());
        return json(values("app", slug, "tools", hits.isEmpty() ? null : hits.stream().limit(40).map(Hit::value).toList()));
    }

    private Object request(Run run, String slug, JsonNode args) {
        Row app = run.apps().get(slug);
        boolean add = app == null;
        String scope = add ? "personal" : app.str("account_scope");
        List<String> scopes = add ? List.of() : LarkApps.words(args.path("scopes").asText().replace(',', ' ')).stream().distinct().toList();
        boolean incremental = overlay.lark(slug) && !scopes.isEmpty();
        if (slug.isEmpty()) return text("app is required", true);
        if (!apps.catalog(run.workspace()).allows(slug)) return text("app \"" + slug + "\" is not available in this workspace", true);
        if (!add && !incremental && calls.account(run, app) != null) return text("the account is already connected; use the app directly", false);
        if (run.user() == null) {
            if ("team".equals(scope)) return text("no person started this run, so the request cannot wait on it. A workspace admin "
                    + "connects the team account in Apps › Accounts; say so in your reply and end your turn.", true);
            return text("no person triggered this run, so nobody can be asked to " + (add ? "add an app" : "connect an account"), true);
        }
        if (add) {
            if (AppPolicy.recommendedScope(slug) == null && composio.tools(slug).isEmpty()) return text("there is no app with the slug \"" + slug + "\"", true);
            if (!canManage(run.workspace(), run.agent(), run.user())) {
                return text(AppOverlay.displayName(slug) + " is not on your app list, and the person who started this run cannot add apps to you. "
                        + "Do not retry; say so in your reply and end your turn.", true);
            }
        }
        String arguments = db.encode(scopes.isEmpty() ? Map.of() : Map.of("scopes", scopes));
        var row = db.find(APPS, "FindPendingAppActionRequest", run.task(), "connect", slug, "", values("arguments", arguments));
        if (row == null) row = create(run, scope, slug, arguments, args.path("summary").asText());
        if (add) return text("requested: the person who triggered this run is asked to add " + slug
                + " to you and connect their account (request " + row.id() + "). End your turn now; you will be resumed after they do.", false);
        String who = "team".equals(scope) ? "the workspace admins are" : "the person who triggered this run is";
        if (incremental) return text("requested: " + who + " asked to grant additional " + slug + " permissions (" + String.join(", ", scopes)
                + ") (request " + row.id() + "). End your turn now; you will be resumed after authorization.", false);
        return text("requested: " + who + " asked to connect " + slug + " (request " + row.id()
                + "). End your turn now; you will be resumed after it is connected.", false);
    }

    boolean canManage(UUID workspace, UUID agent, UUID actor) {
        return db.jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM agent a JOIN member m ON m.workspace_id = a.workspace_id
                  WHERE a.workspace_id = ? AND a.id = ? AND a.archived_at IS NULL AND m.user_id = ?
                    AND (m.role IN ('admin','owner') OR (m.role = 'member' AND a.owner_id = m.user_id)))
                """).params(workspace, agent, actor).query(Boolean.class).single();
    }

    Row create(Run run, String scope, String slug, String arguments, String summary) {
        Row row = db.query(APPS, "CreateAppActionRequest", run.workspace(), "connect", run.task(), run.agent(), run.issue(),
                run.chat(), run.user(), scope, slug, "", "send").param("p11", arguments, Types.OTHER)
                .param("p12", truncate(summary, 500)).param("p13", Timestamp.from(Instant.now()
                        .plus(run.task() == null ? 30 : 7, ChronoUnit.DAYS))).query(db::row).single();
        events.publishEvent(new Apps.Decided(row));
        return row;
    }

    private List<JsonNode> remoteList(Run run, String slug) {
        var app = run.apps().get(slug);
        var account = calls.account(run, app);
        if (account == null) return List.of();
        try {
            return remote.tools(account).stream().filter(t -> "allow".equals(calls.policy(run, app,
                    calls.classify(run.workspace(), slug, t.path("name").asText(), t)))).toList();
        } catch (AppHttp.Upstream e) {
            return List.of();
        }
    }

    private Object remoteCall(Run run, String slug, String name, JsonNode args) {
        Row app = run.apps().get(slug);
        if (app == null) return text("Mobbin is not available to you in this run", true);
        var account = calls.account(run, app);
        if (account == null) return text("the Mobbin account is not connected. Call apps_request_connection on multica_apps and end your turn.", true);
        var tool = remote.tools(account).stream().filter(t -> name.equals(t.path("name").asText())).findFirst().orElse(null);
        if (tool == null) return text("Mobbin has no tool named \"" + name + "\"", true);
        String action = AppPolicy.refine(calls.classify(run.workspace(), slug, name, tool), name, args);
        var check = calls.check(run, app, name, action, true);
        if (check.refusal() != null) return text(check.refusal(), true);
        try {
            var result = remote.call(account, "tools/call", values("name", name, "arguments", args.isObject() ? args : Map.of()));
            boolean failed = result.path("isError").asBoolean();
            calls.log(run, app, name, action, failed ? "error" : "ok", null, failed ? "the tool returned an error" : null, check.period());
            return result;
        } catch (AppHttp.Upstream e) {
            calls.log(run, app, name, action, "error", null, e.getMessage(), check.period());
            return text("could not reach Mobbin right now; try again later", true);
        } finally {
            calls.touch(run, account);
        }
    }
}
