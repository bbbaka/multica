package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.issues.IssueWakeup.Receipt;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Types;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class WakeupTimeline {
    private static final String CREATE = SqlcQueries.load("activity.sql")
            .statement("CreateActivity", "workspace_id", "issue_id", "actor_type", "actor_id", "action", "details");
    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;

    WakeupTimeline(JdbcClient jdbc, ApplicationEventPublisher events, ObjectMapper json) {
        this.jdbc = jdbc;
        this.events = events;
        this.json = json;
    }

    static Map<String, Object> facts(IssueWakeup rule, List<Receipt> receipts) {
        Map<String, Object> details = new LinkedHashMap<>();
        if (rule.system()) {
            details.put("rule", rule.systemRule());
            if (rule.blockers()) return details;
            for (var r : receipts.reversed()) {
                if (!"condition.met".equals(r.type())) continue;
                var observed = r.payload().path("observed");
                details.put("total", observed.path("total").asInt());
                if (!observed.path("all").asBoolean() && observed.hasNonNull("stage")) {
                    int stage = observed.path("stage").asInt();
                    details.put("stage", stage);
                    for (var count : observed.path("stages")) {
                        if (stage == count.path("stage").asInt()) details.put("total", count.path("total").asInt());
                    }
                }
                break;
            }
            return details;
        }
        long count = 0;
        var types = new LinkedHashSet<String>();
        for (var r : receipts) {
            types.add(r.type());
            var payload = r.payload();
            count += Math.max(1, payload.path("coalesced_count").asLong());
            if (payload.has("observed")) details.put("observed", payload.get("observed"));
            String actor = payload.path("actor_type").asText();
            if ("agent".equals(actor) || "member".equals(actor)) {
                details.put("actor_type", actor);
                details.put("actor_id", payload.path("actor_id").asText());
            }
        }
        details.put("events", types);
        details.put("count", count);
        return details;
    }

    void note(IssueWakeup w, String action, Map<String, ?> details) {
        note(w, action, "system", null, details);
    }

    void note(IssueWakeup w, String action, String actor, UUID actorId, Map<String, ?> details) {
        Map<String, Object> preview = new LinkedHashMap<>();
        preview.put("id", w.id());
        preview.put("kind", w.kind());
        preview.put("mode", w.mode());
        preview.put("event_types", w.events());
        preview.put("agent_id", Objects.toString(w.agent(), ""));
        preview.put("timezone", w.timezone());
        preview.put("created_by", Objects.toString(w.creator(), ""));
        if (w.source() != null) {
            jdbc.sql("SELECT agent_id FROM agent_task_queue WHERE id=? AND issue_id=?")
                    .params(w.source(), w.issue()).query(UUID.class).optional()
                    .ifPresent(agent -> preview.put("created_by_agent_id", agent));
        }
        if (w.condition() != null) preview.put("condition", w.publicCondition());
        if (w.interval() != null) preview.put("interval_seconds", w.interval());
        if (w.cron() != null) preview.put("cron_expression", w.cron());
        if (w.actorType() != null) {
            preview.put("filter_actor_type", w.actorType());
            preview.put("filter_actor_id", w.actorId());
        }
        if (w.filterAgent() != null) preview.put("filter_agent_id", w.filterAgent());
        if (w.next() != null && w.condition() == null) preview.put("next_fire_at", w.next().truncatedTo(ChronoUnit.SECONDS));
        if (w.expires() != null) preview.put("expires_at", w.expires().truncatedTo(ChronoUnit.SECONDS));
        Map<String, Object> data = new LinkedHashMap<>(details);
        data.put("wakeup", preview);
        var id = UuidV7.next();
        String created = jdbc.sql(CREATE).param("id", id).param("workspace_id", w.workspace())
                .param("issue_id", w.issue()).param("actor_type", actor).param("actor_id", actorId, Types.OTHER)
                .param("action", action).param("details", json.valueToTree(data).toString(), Types.OTHER)
                .query((rs, i) -> ReadContext.timestamp(rs.getTimestamp("created_at"))).single();
        Map<String, Object> entry = Map.of("id", id.toString(), "type", "activity", "action", action, "details", data,
                "actor_type", actor, "actor_id", Objects.toString(actorId, ""), "created_at", created);
        WorkspaceEvent.publish(events, new WorkspaceEvent(w.workspace(), "activity:created", actor, actorId,
                Map.of("issue_id", w.issue().toString(), "entry", entry)));
    }
}
