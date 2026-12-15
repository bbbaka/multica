package ai.multica.server.autopilots;

import ai.multica.server.autopilots.AutopilotModels.AutopilotRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotTriggerRow;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.CronJob;
import ai.multica.server.workers.CronJob.Latest;
import ai.multica.server.workers.CronJob.Plan;
import ai.multica.server.workers.CronJob.Result;
import ai.multica.server.workers.CronJob.Scope;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

@Configuration(proxyBeanMethods = false)
class AutopilotSchedule {
    private static final Logger LOG = LoggerFactory.getLogger(AutopilotSchedule.class);
    private static final SqlcQueries SQL = SqlcQueries.load("autopilot.sql");
    private static final Duration LATENESS = Duration.ofMinutes(5);
    private final JdbcClient jdbc;
    private final AutopilotDispatchService dispatcher;

    AutopilotSchedule(JdbcClient jdbc, AutopilotDispatchService dispatcher) {
        this.jdbc = jdbc;
        this.dispatcher = dispatcher;
    }

    @Bean("scheduledAutopilotDispatch")
    CronJob autopilotSchedule() {
        return new CronJob("autopilot_schedule_dispatch", CronJob.Policy.seconds(120, 300, 30, 60, 300),
                this::plans, this::dispatch);
    }

    private record Trigger(Scope scope, String cron, String zone, Instant cursor) {}

    private List<Plan> plans(Instant now, Function<Scope, Optional<Latest>> latest) {
        var triggers = jdbc.sql(SQL.statement("ListSchedulableAutopilotTriggers")).query((rs, index) -> {
            var fired = rs.getTimestamp("last_fired_at");
            return new Trigger(new Scope("autopilot_trigger", rs.getString("id")),
                    rs.getString("cron_expression"), rs.getString("timezone"),
                    (fired == null ? rs.getTimestamp("created_at") : fired).toInstant());
        }).list();
        var result = new ArrayList<Plan>();
        Instant floor = now.minus(LATENESS);
        for (var trigger : triggers) {
            var last = latest.apply(trigger.scope());
            if (last.isPresent() && last.get().retryEligible(now)) {
                result.add(new Plan(trigger.scope(), last.get().time()));
                continue;
            }
            Instant cursor = last.map(Latest::time).orElse(trigger.cursor());
            if (cursor.isBefore(floor)) cursor = floor.minusNanos(1);
            try {
                // Five-field schedules have at most six occurrences in the inclusive five-minute window.
                var times = CronEvaluator.nextOccurrencesAfterUtc(trigger.cron(), trigger.zone(), cursor, 6);
                times.stream().filter(time -> !time.isAfter(now)).max(Instant::compareTo)
                        .ifPresent(time -> result.add(new Plan(trigger.scope(), time)));
            } catch (IllegalArgumentException invalid) {
                LOG.warn("Invalid cron or timezone for trigger {}", trigger.scope().id());
            }
        }
        return result;
    }

    private Result dispatch(CronJob.Run run) {
        UUID id = UUID.fromString(run.plan().scope().id());
        var trigger = jdbc.sql(SQL.statement("GetAutopilotTrigger", "id")).param("id", id)
                .query((rs, index) -> AutopilotTriggerRow.fromResultSet(rs, false)).optional().orElse(null);
        if (trigger == null) return new Result(0, Map.of("skipped_reason", "trigger_not_found"));
        if (!trigger.enabled() || !"schedule".equals(trigger.kind())) {
            return new Result(0, Map.of("skipped_reason", "trigger_disabled"));
        }
        var autopilot = jdbc.sql(SQL.statement("GetAutopilot", "id")).param("id", trigger.autopilotId())
                .query((rs, index) -> AutopilotRow.fromResultSet(rs)).optional().orElse(null);
        if (autopilot == null) return new Result(0, Map.of("skipped_reason", "autopilot_not_found"));
        if (!"active".equals(autopilot.status())) {
            return new Result(0, Map.of("skipped_reason", "autopilot_inactive", "status", autopilot.status()));
        }
        var admitted = dispatcher.dispatchForPlan(autopilot, id, run.plan().time());
        Instant now = jdbc.sql("SELECT now()").query(Timestamp.class).single().toInstant();
        Instant anchor = run.plan().time().isAfter(now) ? run.plan().time() : now;
        try {
            var next = CronEvaluator.nextOccurrenceAfterUtc(trigger.cronExpression(), trigger.timezone(), anchor);
            jdbc.sql(SQL.statement("AdvanceTriggerNextRun", "id")).param("id", id)
                    .param("next_run_at", next.map(Timestamp::from).orElse(null)).update();
        } catch (IllegalArgumentException invalid) {
            jdbc.sql(SQL.statement("TouchAutopilotTriggerFiredAt", "id")).param("id", id).update();
        }
        return new Result(1, Map.of("run_id", admitted.id().toString(), "run_status", admitted.status()));
    }
}
