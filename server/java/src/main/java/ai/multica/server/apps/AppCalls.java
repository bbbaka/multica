package ai.multica.server.apps;

import static ai.multica.server.apps.AppStore.Query.*;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.slug;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppOverlay.Run;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

@Service
class AppCalls {
    record Blocked(Run run, String scope, String slug, String tool, String action) {}
    record Result(JsonNode data, String error) {}
    record Check(Timestamp period, String outcome, String refusal) {}

    private final AppStore db;
    private final AppOverlay overlay;
    private final AppQuota quota;
    private final ApplicationEventPublisher events;
    private final Composio composio;

    AppCalls(AppStore db, AppOverlay overlay, AppQuota quota, ApplicationEventPublisher events, Composio composio) {
        this.db = db;
        this.overlay = overlay;
        this.quota = quota;
        this.events = events;
        this.composio = composio;
    }

    static String truncate(String text, int max) {
        byte[] bytes = text.getBytes(UTF_8);
        if (bytes.length <= max) return text;
        while (max > 0 && (bytes[max] & 192) == 128) max--;
        return new String(bytes, 0, max, UTF_8) + "…";
    }

    String classify(UUID ws, String slug, String name, JsonNode tool) {
        var override = db.find(APPS, "GetAppToolClassOverride", ws, slug, name.toUpperCase(Locale.ROOT));
        return override == null ? ConnectionsController.classify(slug, name, tool) : override.str("action_class");
    }

    static UUID owner(Run run, Row app) {
        return "personal".equals(app.str("account_scope")) ? run.user() : null;
    }

    Row account(Run run, Row app) {
        return app == null ? null : overlay.account(run.workspace(), run.user(), slug(app), app.str("account_scope"));
    }

    String policy(Run run, Row app, String action) {
        if (!AppPolicy.CLASSES.contains(action)) return "block";
        if (!"read".equals(action) && !"write".equals(AppOverlay.level(app))) return "block";
        var rules = db.rows(APPS, "ListAppActionRules", run.workspace(), slug(app), values("owner_user_id", owner(run, app)));
        return rules.stream().anyMatch(r -> action.equals(r.str("action_class")) && "block".equals(r.str("policy"))) ? "block" : "allow";
    }

    boolean limited(Run run, Row app) {
        return db.find(APPS, "CountRecentAppAccountCalls", run.workspace(), slug(app), app.str("account_scope"),
                values("owner", owner(run, app), "since", Timestamp.from(Instant.now().minusSeconds(60)))).number("count") >= 30;
    }

    Check check(Run run, Row app, String tool, String action, boolean meter) {
        String slug = slug(app);
        if ("block".equals(policy(run, app, action))) {
            boolean first = !Boolean.TRUE.equals(db.find(APPS, "HasBlockedAppToolCall", run.workspace(), slug, run.task(), tool,
                    values("since", Timestamp.from(Instant.now().minusSeconds(26 * 3600)))).get("exists"));
            log(run, app, tool, action, "blocked", null, null, null);
            if (first && run.user() != null) events.publishEvent(new Blocked(run, app.str("account_scope"), slug, tool, action));
            return new Check(null, "blocked", "blocked: " + action + " calls (" + tool + ") are not allowed for you on " + slug
                    + ". Do not work around this; tell the person what you would have done.");
        }
        if (!overlay.canUse(run.workspace(), run.agent(), run.user())) {
            return new Check(null, "", "this run is no longer allowed to use this agent");
        }
        if (limited(run, app)) {
            log(run, app, tool, action, "rate_limited", null, null, null);
            return new Check(null, "rate_limited", "rate limited: this " + slug + " account already ran 30 calls in the last minute. "
                    + "Wait a minute before the next call, and batch work where the app allows it.");
        }
        if (!meter) return new Check(null, "", null);
        var admission = quota.admit(run.workspace());
        if (admission.refusal() != null) log(run, app, tool, action, "quota_exceeded", null, admission.refusal(), null);
        return new Check(admission.period(), "quota_exceeded", admission.refusal());
    }

    void log(Run run, Row app, String tool, String action, String outcome, UUID request, String error, Timestamp period) {
        try {
            db.query(APPS, "InsertAppToolCall", run.workspace(), run.task(), run.agent(), run.issue(), run.chat(),
                    run.user(), app.str("account_scope"), owner(run, app), slug(app), tool, action, outcome, request,
                    error == null || error.isEmpty() ? null : truncate(error, 500), period).update();
            if (run.issue() != null) {
                WorkspaceEvent.publish(events, new WorkspaceEvent(run.workspace(), "app_call:created", "agent",
                        run.agent(), values("issue_id", run.issue())));
            }
        } catch (DataAccessException ignored) {
            // A failed audit insert must not cause a completed provider operation to be retried.
        }
    }

    void touch(Run run, Row row) {
        try {
            if (row.containsKey("brand")) db.query(LARK, "TouchLarkAppConnection", row.id()).update();
            else if (row.containsKey("app_slug")) db.query(REMOTE, "TouchRemoteAppConnection", row.id()).update();
            else if (row.containsKey("user_id")) db.query(APPS, "TouchUserComposioConnection", row.id(), run.user()).update();
            else db.query(APPS, "TouchWorkspaceComposioConnection", row.id(), run.workspace()).update();
        } catch (DataAccessException ignored) {
            // last_used_at is best effort.
        }
    }

    Result execute(Run run, Row app, Row account, JsonNode tool, JsonNode args, String action, UUID request, Timestamp period) {
        String name = tool.path("slug").asText();
        String error;
        boolean failed = false;
        try {
            var response = composio.execute(account, tool, args);
            if (response.path("successful").asBoolean()) {
                log(run, app, name, action, request == null ? "ok" : "approved", request, null, period);
                return new Result(response.get("data"), null);
            }
            error = response.path("error").asText("");
        } catch (AppHttp.Upstream ex) {
            failed = true;
            error = ex.getMessage();
        } finally {
            touch(run, account);
        }
        log(run, app, name, action, "error", request, error, period);
        return new Result(null, request != null ? truncate(error, 500)
                : (failed ? "the app call failed: " : "the app returned an error: ") + truncate(error, failed ? 500 : 2000));
    }
}
