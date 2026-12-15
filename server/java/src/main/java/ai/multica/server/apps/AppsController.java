package ai.multica.server.apps;

import static ai.multica.server.apps.AppPolicy.normalize;
import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.Query.LARK;
import static ai.multica.server.apps.AppStore.Query.REMOTE;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.*;

import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.AppsAccess;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class AppsController {
    private final Apps apps;
    private final AppStore db;
    private final WorkspaceAccess access;
    private final AppsAccess issues;
    private final AppQuota quota;

    AppsController(Apps apps, WorkspaceAccess access, AppsAccess issues, AppQuota quota) {
        this.apps = apps;
        db = apps.db;
        this.access = access;
        this.issues = issues;
        this.quota = quota;
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/workspaces/{id}/app-call-usage")
    ResponseEntity<?> usage(HttpServletRequest req, @PathVariable String id) {
        return access.handle(req, user(req), "apps-workspace", id, ctx -> ResponseEntity.ok(quota.usage(ctx)));
    }

    @GetMapping({"/api/apps", "/api/apps/"})
    ResponseEntity<?> overview(HttpServletRequest req) {
        return apps.member(req, "failed to list team accounts", this::overview);
    }

    record Account(UUID owner, String slug) {}

    private Object overview(ReadContext ctx) {
        UUID ws = ctx.workspaceId();
        var team = apps.team(ws);
        var personal = new ArrayList<>(db.rows(APPS, "ListUserComposioConnectionsAnyStatus",
                ctx.userId(), values("workspace_id", ws)));
        if (apps.box != null) {
            personal.addAll(db.rows(REMOTE, "ListRemoteAppConnectionsForOwner", "personal", ctx.userId(), values("workspace_id", ws)));
            personal.addAll(db.rows(LARK, "ListLarkAppConnectionsForOwner", "personal", ctx.userId(), ws));
        }
        var slugs = new HashSet<String>();
        var active = new HashSet<String>();
        for (Row row : team) {
            slugs.add(slug(row));
            if ("active".equals(row.str("status"))) active.add(slug(row));
        }
        for (Row row : personal) slugs.add(slug(row));
        var blocked = new HashSet<Account>();
        for (var rule : db.rows(APPS, "ListAppActionRulesForRun", ws,
                values("toolkit_slugs", new SqlArrayValue("text", slugs.toArray()), "owner_user_id", ctx.userId()))) {
            if ("block".equals(rule.str("policy"))) blocked.add(new Account(rule.id("owner_user_id"), slug(rule)));
        }
        var asks = new ArrayList<Map<String, Object>>();
        for (var row : db.rows(APPS, "ListTeamAccountRequestSummaries", ws)) {
            if (active.contains(slug(row))) continue;
            var ask = row.fields("toolkit_slug last_requested_at");
            for (String key : List.of("requested_by", "asked_by", "agent_ids")) {
                ask.put(key, row.list(key).stream().distinct().toList());
            }
            asks.add(ask);
        }
        var catalog = apps.catalog(ws);
        return values("catalog_mode", catalog.mode(), "allowed_toolkits", catalog.allowed(), "can_manage", admin(ctx),
                "team", team.stream().map(row -> account(row, null, blocked)).toList(),
                "personal", personal.stream().map(row -> account(row, ctx.userId(), blocked)).toList(),
                "agent_apps", db.rows(APPS, "ListAgentAppsInWorkspace", ws).stream()
                        .map(row -> row.fields("agent_id toolkit_slug account_scope level")).toList(),
                "team_requests", asks);
    }

    static Map<String, Object> account(Row row, UUID owner, Set<Account> blocked) {
        var result = row.fields("id status connected_at last_used_at");
        result.put("toolkit_slug", slug(row));
        result.put("actions_blocked", blocked.contains(new Account(owner, slug(row))));
        if (owner == null && row.id("connected_by") != null) result.put("connected_by", row.id("connected_by"));
        if (row.containsKey("brand")) result.put("metadata", LarkApps.metadata(row));
        return result;
    }

    record Settings(String catalogMode, List<String> allowedToolkits) {}

    @PutMapping("/api/apps/settings")
    ResponseEntity<?> settings(HttpServletRequest req) {
        return apps.member(req, "failed to save settings", ctx -> {
            requireAdmin(ctx);
            var settings = body(req, Settings.class);
            if (settings.catalogMode == null || !Set.of("all", "custom", "curated").contains(settings.catalogMode)) {
                throw new Failure(400, "catalog_mode must be all, curated or custom");
            }
            var allowed = settings.allowedToolkits == null ? List.of() : settings.allowedToolkits.stream()
                    .map(AppPolicy::normalize).filter(s -> !s.isEmpty()).distinct().toList();
            if (allowed.size() > 500) throw new Failure(400, "too many apps in the list");
            return db.find(APPS, "UpsertWorkspaceAppSetting", ctx.workspaceId(), settings.catalogMode, ctx.userId(),
                    values("allowed_toolkits", new SqlArrayValue("text", allowed.toArray()))).fields("catalog_mode allowed_toolkits");
        });
    }

    @GetMapping("/api/apps/team/impact")
    ResponseEntity<?> impact(HttpServletRequest req) {
        return apps.member(req, "failed to list agent apps", ctx -> {
            requireAdmin(ctx);
            String slug = normalize(req.getParameter("toolkit_slug"));
            UUID ws = ctx.workspaceId();
            var agents = db.jdbc.sql("""
                    SELECT a.id, a.name FROM agent_app app JOIN agent a ON a.id = app.agent_id AND a.workspace_id = app.workspace_id
                    WHERE app.workspace_id = ? AND app.toolkit_slug = ? AND app.account_scope = 'team' AND a.archived_at IS NULL
                    ORDER BY app.agent_id
                    """).params(ws, slug).query(db::row).list();
            var ids = agents.stream().map(Row::id).toArray();
            return values("agents", agents.stream().map(row -> row.fields("id name")).toList(),
                    "active_tasks", db.find(APPS, "CountActiveTasksForAgents",
                            values("agent_ids", new SqlArrayValue("uuid", ids))).number("count"),
                    "active_autopilots", db.find(APPS, "CountActiveAutopilotsForAgents", ws,
                            values("agent_ids", new SqlArrayValue("uuid", ids))).number("count"),
                    "pending_requests", db.find(APPS, "CountPendingTeamAppActionRequests", ws, slug).number("count"));
        });
    }

    private static UUID ruleOwner(HttpServletRequest req, ReadContext ctx) {
        return switch (param(req, "scope")) {
            case "team" -> null;
            case "personal" -> ctx.userId();
            default -> throw new Failure(400, "scope must be team or personal");
        };
    }

    private Map<String, String> policies(UUID ws, UUID owner, String slug) {
        var map = new HashMap<String, String>();
        for (var row : db.rows(APPS, "ListAppActionRules", ws, slug, values("owner_user_id", owner))) {
            map.put(row.str("action_class"), row.str("policy"));
        }
        return map;
    }

    private Object rules(UUID ws, UUID owner, String slug) {
        var policies = policies(ws, owner, slug);
        return Map.of("rules", AppPolicy.CLASSES.stream().map(action -> values("action_class", action,
                "policy", policies.getOrDefault(action, "allow"), "default_policy", "allow",
                "custom", policies.containsKey(action))).toList());
    }

    @GetMapping("/api/apps/rules")
    ResponseEntity<?> rules(HttpServletRequest req) {
        return apps.member(req, "failed to list rules", ctx -> rules(ctx.workspaceId(), ruleOwner(req, ctx),
                normalize(req.getParameter("toolkit_slug"))));
    }

    record Rule(String actionClass, String policy) {}
    record Rules(List<Rule> rules) {}

    @PutMapping("/api/apps/rules")
    ResponseEntity<?> changeRules(HttpServletRequest req) {
        return apps.member(req, "failed to save rules", ctx -> {
            UUID owner = ruleOwner(req, ctx);
            if (owner == null && !admin(ctx)) throw new Failure(403, "only workspace admins can change team account rules");
            String slug = requiredSlug(req.getParameter("toolkit_slug"));
            var input = body(req, Rules.class);
            List<Rule> updates = input.rules == null ? List.of() : input.rules;
            for (Rule rule : updates) {
                if (rule == null || rule.actionClass == null || !AppPolicy.CLASSES.contains(rule.actionClass)
                        || rule.policy == null || !AppPolicy.POLICIES.contains(rule.policy)) throw new Failure(400, "invalid rule");
            }
            UUID ws = ctx.workspaceId();
            var current = policies(ws, owner, slug);
            boolean added = owner == null && updates.stream().anyMatch(r ->
                    !r.policy.equals("allow") && !r.policy.equals(current.get(r.actionClass)));
            var admission = added ? apps.admission(ws, "change_team_rules") : null;
            db.transaction.executeWithoutResult(tx -> {
                for (Rule rule : updates) {
                    db.find(APPS, "UpsertAppActionRule", ws, slug, rule.actionClass, rule.policy,
                            ctx.userId(), values("owner_user_id", owner));
                }
            });
            if (admission != null) admission.run();
            return rules(ws, owner, slug);
        });
    }

    @GetMapping("/api/apps/activity")
    ResponseEntity<?> activity(HttpServletRequest req) {
        return apps.member(req, "failed to list activity", ctx -> {
            UUID owner = ruleOwner(req, ctx);
            if (owner == null) requireAdmin(ctx);
            int limit = 50;
            try {
                int requested = Integer.parseInt(param(req, "limit"));
                if (requested > 0 && requested <= 200) limit = requested;
            } catch (NumberFormatException ignored) {
                // Missing and invalid limits use the same default.
            }
            String slug = normalize(req.getParameter("toolkit_slug"));
            var rows = owner == null ? db.rows(APPS, "ListTeamAppToolCalls", ctx.workspaceId(), slug, limit)
                    : db.rows(APPS, "ListPersonalAppToolCalls", ctx.workspaceId(), slug, owner, limit);
            return Map.of("calls", rows.stream().map(r -> r.fields(
                    "id agent_id issue_id chat_session_id triggered_by tool_slug action_class outcome error created_at")).toList());
        });
    }

    record ToolClass(String toolkitSlug, String toolSlug, String actionClass) {}

    @PutMapping("/api/apps/tools/class")
    ResponseEntity<?> changeClass(HttpServletRequest req) {
        return apps.member(req, "failed to save", ctx -> {
            if (!admin(ctx)) throw new Failure(403, "only workspace admins can change how tools are classified");
            ToolClass input = body(req, ToolClass.class);
            String slug = normalize(input.toolkitSlug);
            String tool = normalize(input.toolSlug).toUpperCase(Locale.ROOT);
            if (slug.isEmpty() || tool.isEmpty()) throw new Failure(400, "toolkit_slug and tool_slug are required");
            if (input.actionClass == null || input.actionClass.isEmpty()) {
                db.query(APPS, "DeleteAppToolClassOverride", ctx.workspaceId(), slug, tool).update();
            } else {
                if (!AppPolicy.CLASSES.contains(input.actionClass)) throw new Failure(400, "invalid action_class");
                db.query(APPS, "UpsertAppToolClassOverride", ctx.workspaceId(), slug, tool, input.actionClass, ctx.userId()).update();
            }
            return null;
        });
    }

    @GetMapping("/api/app-calls")
    ResponseEntity<?> calls(HttpServletRequest req) {
        return apps.member(req, "failed to list calls", ctx -> {
            UUID issueId = issues.issueId(ctx);
            if (issueId == null) throw new Failure(404, "issue not found");
            return Map.of("calls", db.rows(APPS, "ListIssueAppToolCalls", ctx.workspaceId(), issueId).stream().map(row -> {
                var call = row.fields("id task_id agent_id account_scope account_owner_user_id toolkit_slug tool_slug "
                        + "action_class outcome request_id created_at");
                call.put("error", ctx.userId().equals(row.id("account_owner_user_id")) ? row.get("error") : null);
                return call;
            }).toList());
        });
    }
}
