package ai.multica.server.apps;

import static ai.multica.server.apps.AppStore.Query.QUOTA;
import static ai.multica.server.apps.AppStore.values;

import ai.multica.server.cloud.EntitlementAction;
import ai.multica.server.cloud.EntitlementGate;
import ai.multica.server.cloud.GateName;
import ai.multica.server.reads.ReadContext;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

@Service
class AppQuota {
    private final Apps apps;
    private final AppStore db;

    AppQuota(Apps apps) {
        this.apps = apps;
        db = apps.db;
    }

    private EntitlementGate policy(UUID ws, boolean refresh) {
        var decision = refresh ? apps.entitlements.refreshGateNow(ws, GateName.APP_TOOL_CALLS)
                : apps.entitlements.gate(ws, GateName.APP_TOOL_CALLS);
        var gate = decision.gate();
        if (gate.action() == EntitlementAction.OFF || gate.periodStart() == null || gate.periodEnd() == null
                || gate.resetAt() == null || gate.limit() == null) return null;
        if (Instant.now().isBefore(gate.periodEnd())) return gate;
        return refresh ? null : policy(ws, true);
    }

    private long used(UUID ws, EntitlementGate gate) {
        var row = db.find(QUOTA, "GetAppToolCallQuotaUsed", ws, Timestamp.from(gate.periodStart()), Timestamp.from(gate.periodEnd()));
        return row == null ? 0 : row.number("used_count");
    }

    Map<String, Object> usage(ReadContext ctx) {
        UUID ws = ctx.workspaceId();
        var gate = policy(ws, false);
        if (gate == null) return values("action", "off");
        long used;
        try {
            used = used(ws, gate);
        } catch (DataAccessException ex) {
            throw new Apps.Failure(500, "failed to load app call usage");
        }
        var out = values("action", gate.action().wireValue(), "limit", gate.limit(), "used", used,
                "period_start", gate.periodStart().truncatedTo(ChronoUnit.SECONDS).toString(),
                "reset_at", gate.resetAt().truncatedTo(ChronoUnit.SECONDS).toString());
        if (gate.action() == EntitlementAction.ENFORCE) out.put("reached", used >= gate.limit());
        if (Apps.admin(ctx)) {
            try {
                var members = db.rows(QUOTA, "ListAppToolCallUsageByMember", ws,
                        values("metered_period_start", Timestamp.from(gate.periodStart())));
                if (!members.isEmpty()) out.put("members", members.stream().map(row ->
                        values("user_id", row.id("triggered_by"), "calls", row.number("calls"))).toList());
            } catch (DataAccessException ignored) {
                // A missing optional breakdown must not hide the total.
            }
        }
        return out;
    }

    record Admission(Timestamp period, String refusal) {}

    Admission admit(UUID ws) {
        for (int attempt = 0; attempt < 2; attempt++) {
            var gate = policy(ws, attempt != 0);
            if (gate == null) break;
            var start = Timestamp.from(gate.periodStart());
            try {
                var counted = db.find(QUOTA, "IncrementAppToolCallQuota", values("workspace_id", ws, "period_start", start,
                        "period_end", Timestamp.from(gate.periodEnd()), "enforce", gate.action() == EntitlementAction.ENFORCE,
                        "limit_value", gate.limit()));
                if (counted != null) return new Admission(start, null);
            } catch (DataAccessException ex) {
                break;
            }
            if (attempt == 0) continue;
            long used = gate.limit();
            try {
                used = used(ws, gate);
            } catch (DataAccessException ignored) {
                // The atomic increment already established the refusal.
            }
            String reset = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'UTC'").withZone(ZoneOffset.UTC).format(gate.resetAt());
            return new Admission(null, "app call limit reached: this workspace has used " + used + " of its " + gate.limit()
                    + " app calls for this period; the allowance resets at " + reset + ". Do not retry. Tell the person that "
                    + "this workspace is out of app calls until then, or until it upgrades its plan or adds seats.");
        }
        return new Admission(null, null);
    }
}
