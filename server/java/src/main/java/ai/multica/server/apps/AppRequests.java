package ai.multica.server.apps;

import static ai.multica.server.apps.AppCalls.truncate;
import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.*;

import ai.multica.server.apps.AppOverlay.Run;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.reads.AppsAccess;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.web.bind.annotation.*;

@RestController
class AppRequests {
    private static final int PAGE = 50;
    private final Apps apps;
    private final AppStore db;
    private final AppOverlay overlay;
    private final AppGateway gateway;
    private final AppsAccess issues;
    private final Composio composio;
    private final AppCalls calls;
    private final AppQuota quota;
    private final ApplicationEventPublisher events;

    AppRequests(Apps apps, AppOverlay overlay, AppGateway gateway, AppsAccess issues, Composio composio, AppCalls calls,
                AppQuota quota, ApplicationEventPublisher events) {
        this.apps = apps;
        db = apps.db;
        this.overlay = overlay;
        this.gateway = gateway;
        this.issues = issues;
        this.composio = composio;
        this.calls = calls;
        this.quota = quota;
        this.events = events;
    }

    record Ask(String toolkitSlug, String agentId) {}

    @PostMapping("/api/apps/team/requests")
    ResponseEntity<?> ask(HttpServletRequest req) {
        return apps.member(req, "failed to save the request", ctx -> {
            Ask ask = body(req, Ask.class);
            UUID ws = ctx.workspaceId();
            String slug = apps.allowedSlug(ws, ask.toolkitSlug);
            UUID agent = null;
            if (ask.agentId != null && !ask.agentId.isEmpty()) {
                agent = uuid(ask.agentId, "agent_id");
                if (!db.jdbc.sql("SELECT EXISTS(SELECT 1 FROM agent WHERE id = ? AND workspace_id = ? AND archived_at IS NULL)")
                        .params(agent, ws).query(Boolean.class).single()) throw new Failure(400, "agent not found");
            }
            if (apps.team(ws).stream().anyMatch(r -> "active".equals(r.str("status")) && slug.equals(slug(r)))) {
                throw new Failure(409, "the workspace already has a team account for this app");
            }
            if (db.find(APPS, "FindPendingTeamAsk", ws, slug, ctx.userId()) == null) {
                gateway.create(new Run(null, ws, ctx.userId(), agent, null, null, Map.of()), "team", slug, "{}", "");
            }
            return null;
        });
    }

    @DeleteMapping("/api/apps/team/requests")
    ResponseEntity<?> dismiss(HttpServletRequest req) {
        return apps.member(req, "failed to decline the requests", ctx -> {
            String slug = requiredSlug(req.getParameter("toolkit_slug"));
            if (admin(ctx)) {
                for (var row : db.rows(APPS, "ListPendingTeamConnectRequests", ctx.workspaceId(), slug)) {
                    try {
                        decide(row, ctx.userId(), true, false, null, "");
                    } catch (Failure ex) {
                        if (ex.response.getStatusCode().value() != 409) throw ex;
                    }
                }
            } else {
                var row = db.find(APPS, "FindPendingTeamAsk", ctx.workspaceId(), slug, ctx.userId());
                if (row != null) withdraw(row);
            }
            return null;
        });
    }

    private void withdraw(Row row) {
        var updated = db.find(APPS, "CancelAppActionRequest", row.id(), row.id("workspace_id"));
        if (updated != null) events.publishEvent(new Decided(updated));
    }

    static boolean team(Row row) {
        return "connect".equals(row.str("kind")) && "team".equals(row.str("account_scope"));
    }

    static Map<String, Object> view(Row row, ReadContext ctx, boolean adds) {
        var result = row.fields("id kind status agent_id issue_id chat_session_id approver_user_id account_scope toolkit_slug "
                + "tool_slug action_class summary error reason expires_at decided_by decided_at created_at");
        if (row.id("agent_id") == null) result.put("agent_id", "");
        boolean owner = ctx.userId().equals(row.id("approver_user_id"));
        result.put("can_decide", team(row) ? admin(ctx) : owner);
        result.put("redacted", !owner);
        result.put("adds_app", adds);
        if (owner) {
            for (String key : List.of("arguments", "approved_arguments", "result")) {
                if (row.get(key) != null) result.put(key, row.get(key));
            }
        } else result.put("error", null);
        return result;
    }

    @GetMapping({"/api/app-requests", "/api/app-requests/"})
    ResponseEntity<?> requests(HttpServletRequest req) {
        return apps.member(req, "failed to list requests", ctx -> {
            var before = param(req, "before");
            Timestamp cursor;
            try {
                cursor = before.isEmpty() ? null : Timestamp.from(OffsetDateTime.parse(before).toInstant());
            } catch (DateTimeParseException e) {
                throw new Failure(400, "invalid before");
            }
            UUID ws = ctx.workspaceId();
            String chat = param(req, "chat_session_id");
            List<Row> pending, decided = List.of();
            if (ctx.id().isEmpty() && chat.isEmpty()) {
                pending = db.rows(APPS, "ListPendingAppActionRequestsForApprover", ws, ctx.userId(), values("as_admin", admin(ctx)));
            } else {
                UUID target;
                String suffix;
                if (!ctx.id().isEmpty()) {
                    target = issues.issueId(ctx);
                    if (target == null) throw new Failure(404, "issue not found");
                    suffix = "Issue";
                } else {
                    target = uuid(chat, "chat_session_id");
                    if (!db.jdbc.sql("SELECT EXISTS(SELECT 1 FROM chat_session WHERE id = ? AND workspace_id = ? AND creator_id = ?)")
                            .params(target, ws, ctx.userId()).query(Boolean.class).single()) throw new Failure(404, "chat session not found");
                    suffix = "ChatSession";
                }
                pending = cursor == null ? db.rows(APPS, "ListPendingAppActionRequestsFor" + suffix, ws, target) : List.of();
                decided = db.rows(APPS, "ListDecidedAppActionRequestsFor" + suffix, ws, target, values("before", cursor, "page_size", PAGE));
            }
            var result = new ArrayList<Map<String, Object>>();
            for (Row row : decided.reversed()) result.add(view(row, ctx, false));
            var attached = new HashMap<UUID, List<String>>();
            for (Row row : pending) {
                boolean adds = "connect".equals(row.str("kind")) && row.id("task_id") != null
                        && !attached.computeIfAbsent(row.id("agent_id"), id -> db.rows(APPS, "ListAgentApps", id).stream()
                        .map(Apps::slug).toList()).contains(slug(row));
                result.add(view(row, ctx, adds));
            }
            return values("requests", result, "next_before", decided.size() == PAGE
                    ? cursor((Timestamp) decided.getLast().get("created_at")) : null);
        });
    }

    private static String cursor(Timestamp time) {
        return new java.time.format.DateTimeFormatterBuilder().appendInstant(-1).toFormatter().format(time.toInstant());
    }

    record Approval(Map<String, Object> arguments) {}
    record Rejection(String reason) {}

    @PostMapping("/api/app-requests/{id}/approve")
    ResponseEntity<?> approve(HttpServletRequest req, @PathVariable String id) {
        return decision(req, id, true);
    }

    @PostMapping("/api/app-requests/{id}/reject")
    ResponseEntity<?> reject(HttpServletRequest req, @PathVariable String id) {
        return decision(req, id, false);
    }

    private ResponseEntity<?> decision(HttpServletRequest req, String id, boolean approve) {
        return apps.member(req, "failed to decide", ctx -> {
            UUID request = uuid(id, "request id");
            Map<String, Object> args = null;
            String reason = null;
            if (req.getContentLengthLong() != 0) {
                if (approve) args = body(req, Approval.class).arguments;
                else reason = body(req, Rejection.class).reason;
            }
            Row row = db.find(APPS, "GetAppActionRequest", request, ctx.workspaceId());
            if (row == null) throw new Failure(404, "request not found");
            return view(decide(row, ctx.userId(), admin(ctx), approve, args, reason), ctx, false);
        });
    }

    @EventListener
    void resolve(Connected event) {
        var waiting = event.team() ? db.rows(APPS, "ListPendingTeamConnectRequests", event.workspace(), event.slug())
                : db.rows(APPS, "ListPendingConnectRequestsForUser", event.workspace(), event.actor(), event.slug());
        for (var row : waiting) {
            try {
                decide(row, event.actor(), event.team(), true, null, null);
            } catch (Failure | DataAccessException ignored) {
                // A request can be withdrawn independently during the browser handshake.
            }
        }
    }

    private Row decide(Row row, UUID actor, boolean admin, boolean approve, Map<String, Object> args, String reason) {
        UUID ws = row.id("workspace_id"), owner = row.id("approver_user_id"), agent = row.id("agent_id");
        String slug = slug(row);
        if (!owner.equals(actor) && !(team(row) && admin)) throw new Failure(403, "only the person asked can decide");
        if (!"pending".equals(row.str("status"))) throw new Failure(409, "request is no longer pending");
        boolean connect = "connect".equals(row.str("kind"));
        boolean task = row.id("task_id") != null;
        var run = new Run(row.id("task_id"), ws, owner, agent, row.id("issue_id"), row.id("chat_session_id"), Map.of());
        boolean add = false;
        if (approve) {
            boolean canUse = task ? overlay.canUse(ws, agent, owner)
                    : db.jdbc.sql("SELECT EXISTS(SELECT 1 FROM member WHERE workspace_id=? AND user_id=?)").params(ws, owner).query(Boolean.class).single();
            if (!canUse) {
                withdraw(row);
                throw new Failure(403, "you can no longer use this agent; the request was withdrawn");
            }
            add = connect && task && db.rows(APPS, "ListAgentApps", agent).stream().noneMatch(a -> slug.equals(slug(a)));
            if (add && (team(row) || !gateway.canManage(ws, agent, actor) || !apps.catalog(ws).allows(slug))) {
                withdraw(row);
                throw new Failure(403, "you cannot add this app to the agent; the request was withdrawn");
            }
            var account = calls.account(run, row);
            if (connect && account == null) throw new Failure(409, "connect the account first");
            if (!connect && account != null && calls.limited(run, row)) {
                throw new Failure(429, "this account reached its per-minute call limit; approve again in a minute");
            }
        }
        String approved = approve ? db.encode(args != null && !connect ? args : row.get("arguments")) : null;
        Row result = db.find(APPS, "DecideAppActionRequest", row.id(), ws, approve ? "approved" : "rejected", actor,
                values("as_admin", admin && team(row), "approved_arguments", approved,
                        "reason", reason == null || reason.isBlank() ? null : truncate(reason.strip(), 1000)));
        if (result == null) throw new Failure(409, "request is no longer pending");
        if (add) {
            try {
                db.transaction.executeWithoutResult(tx -> {
                    var slugs = new ArrayList<>(db.rows(APPS, "ListAgentApps", agent).stream().map(Apps::slug).toList());
                    if (!slugs.contains(slug)) {
                        db.find(APPS, "UpsertAgentApp", ws, agent, slug, "personal", "write", actor);
                        slugs.add(slug);
                    }
                    db.query(APPS, "SetAgentComposioToolkitAllowlist", agent, values("slugs", new SqlArrayValue("text", slugs.toArray()))).update();
                });
            } catch (DataAccessException ex) {
                result = outcome(result, null, "the app could not be added to the agent");
            }
        }
        if (!connect && approve) result = execute(run, result);
        if (!connect && !approve) calls.log(run, row, row.str("tool_slug"), row.str("action_class"), "rejected", row.id(), null, null);
        events.publishEvent(new Decided(result));
        return result;
    }

    private Row execute(Run run, Row row) {
        String slug = slug(row), tool = row.str("tool_slug");
        var app = db.rows(APPS, "ListAgentApps", run.agent()).stream().filter(a -> slug.equals(slug(a))).findFirst().orElse(null);
        String error;
        String outcome = "error";
        try {
            if (app == null) error = "the app is no longer attached to the agent";
            else if (!apps.catalog(run.workspace()).allows(slug)) error = "the workspace no longer allows this app";
            else {
                var account = calls.account(run, row);
                if (account == null) error = "the account is no longer connected";
                else {
                    var def = composio.tool(slug, tool);
                    var args = (JsonNode) row.get("approved_arguments");
                    String action = AppPolicy.refine(calls.classify(run.workspace(), slug, tool, def), tool, args);
                    if (args == null || !args.isObject()) error = "the approved arguments are invalid";
                    else if ("block".equals(calls.policy(run, app, action))) error = "a rule now blocks this call";
                    else {
                        var admission = quota.admit(run.workspace());
                        if (admission.refusal() == null) {
                            var result = calls.execute(run, row, account, def, args, row.str("action_class"), row.id(), admission.period());
                            return outcome(row, result.error() == null ? db.encode(result.data()) : null, result.error());
                        }
                        outcome = "quota_exceeded";
                        error = admission.refusal();
                    }
                }
            }
        } catch (AppHttp.Upstream ex) {
            error = "the tool could not be loaded";
        }
        calls.log(run, row, tool, row.str("action_class"), outcome, row.id(), error, null);
        return outcome(row, null, error);
    }

    private Row outcome(Row row, String result, String error) {
        if (result != null && result.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 60000) result = "{\"truncated\":true}";
        var updated = db.find(APPS, "SetAppActionRequestOutcome", row.id(), row.id("workspace_id"), error == null ? "approved" : "failed",
                values("result", result, "error", error));
        return updated == null ? row : updated;
    }
}
