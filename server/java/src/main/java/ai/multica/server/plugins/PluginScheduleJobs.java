package ai.multica.server.plugins;

import ai.multica.server.plugins.PluginManagementService.PluginHookScheduleRow;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.CronJob;
import ai.multica.server.workers.CronJob.Latest;
import ai.multica.server.workers.CronJob.Plan;
import ai.multica.server.workers.CronJob.Policy;
import ai.multica.server.workers.CronJob.Result;
import ai.multica.server.workers.CronJob.Run;
import ai.multica.server.workers.CronJob.Scope;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;

@Configuration(proxyBeanMethods = false)
class PluginScheduleJobs {
    private static final SqlcQueries SQL = SqlcQueries.load("plugin.sql");
    private static final String LIST = SQL.statement("ListEnabledPluginHookSchedules");
    private static final String GET = SQL.statement("GetPluginHookSchedule", "id");
    private static final String INSTALLATION = SQL.statement("GetPluginInstallation", "id");
    private static final String UPDATE_NEXT = SQL.statement("UpdatePluginHookScheduleNextRun", "id", "generation");
    private static final Policy POLICY = Policy.seconds(45, 90, 15, 30, 120);
    private final JdbcClient jdbc;
    private final Environment env;
    private final PluginManagementService management;
    private final PluginActionService actions;
    private final Map<Scope, Occurrence> pending = new ConcurrentHashMap<>();

    PluginScheduleJobs(JdbcClient jdbc, Environment env, PluginManagementService management, PluginActionService actions) {
        this.jdbc = jdbc;
        this.env = env;
        this.management = management;
        this.actions = actions;
    }

    @Bean
    CronJob pluginHookScheduleDispatch() {
        return new CronJob("plugin_hook_schedule_dispatch", POLICY, this::plans, this::execute);
    }

    record Occurrence(Instant time, int coalesced) {}

    // Keep just one occurrence per generation, including after a long outage.
    static Occurrence latestDue(String expression, String timezone, Instant after, Instant now) {
        if (!after.isBefore(now)) {
            return null;
        }
        var cron = PluginCronSchedule.parse("schedule", expression);
        var zone = PluginCronSchedule.parseTimezone("schedule", timezone);
        var next = cron.next(after.atZone(zone));
        Instant last = null;
        int count = 0;
        while (next != null && !next.toInstant().isAfter(now)) {
            last = next.toInstant();
            count++;
            next = cron.next(next);
        }
        return last == null ? null : new Occurrence(last, count - 1);
    }

    private List<Plan> plans(Instant now, Function<Scope, Optional<Latest>> latest) {
        if (!ProblemResponses.pluginsV1Enabled(env)) {
            pending.clear();
            return List.of();
        }
        var plans = new ArrayList<Plan>();
        var active = new HashSet<Scope>();
        for (var row : jdbc.sql(LIST).query(PluginManagementService::readScheduleRow).list()) {
            if (row.activatedAt() == null || row.generation() == null) {
                continue;
            }
            var scope = new Scope("plugin_hook_schedule", row.id() + ":" + row.generation());
            active.add(scope);
            var previous = latest.apply(scope).orElse(null);
            Instant after = row.activatedAt().toInstant();
            if (previous != null) {
                if ("RUNNING".equals(previous.status())) {
                    continue;
                }
                if ("FAILED".equals(previous.status()) && previous.attempt() < previous.maxAttempts()) {
                    if (previous.retryEligible(now)) {
                        plans.add(new Plan(scope, previous.time()));
                    }
                    continue;
                }
                after = previous.time();
            }
            var due = latestDue(row.cronExpression(), row.timezone(), after, now);
            if (due != null) {
                pending.put(scope, due);
                plans.add(new Plan(scope, due.time()));
            }
        }
        pending.keySet().retainAll(active);
        return plans;
    }

    private Result execute(Run run) {
        var plan = run.plan();
        String[] ids = plan.scope().id().split(":", -1);
        if (ids.length != 2) {
            throw new IllegalArgumentException("expected schedule:generation scope");
        }
        UUID id = UUID.fromString(ids[0]);
        UUID generation = UUID.fromString(ids[1]);
        if (!ProblemResponses.pluginsV1Enabled(env)) {
            return skipped("feature_disabled");
        }
        var row = jdbc.sql(GET).param("id", id).query(PluginManagementService::readScheduleRow).optional().orElse(null);
        if (row == null) {
            return skipped("schedule_not_found");
        }
        if (!row.enabled() || !generation.equals(row.generation())) {
            return skipped("schedule_generation_changed");
        }
        var installation = jdbc.sql(INSTALLATION).param("id", row.installationId())
                .query(PluginManagementService::readInstallationRow).optional().orElse(null);
        if (installation == null || !installation.workspaceId().equals(row.workspaceId())) {
            return skipped("installation_not_found");
        }
        if (!installation.enabled()) {
            return skipped("installation_disabled");
        }
        PluginContract.Hook hook;
        try {
            hook = management.findHook(installation, row.hookKey());
        } catch (PluginException e) {
            return skipped("manifest_changed");
        }
        if (hook.schedule() == null || !hook.triggers().contains(PluginContract.TRIGGER_SCHEDULE)
                || !PluginContract.TRANSPORT_HTTP.equals(hook.transport().type())
                || !row.cronExpression().equals(hook.schedule().cron()) || !row.timezone().equals(hook.schedule().timezone())) {
            return skipped("manifest_changed");
        }

        boolean open = actions.circuitOpen(row.installationId(), row.hookKey());
        String deliveryId = deliveryId(row.installationId(), row.hookKey(), generation, plan.time());
        if (!open) {
            try {
                actions.invokeBackgroundHook(installation, hook,
                        new PluginActionService.Delivery(run.attempt(), deliveryId, plan.time(), null), null, null);
            } catch (RuntimeException e) {
                if (run.attempt() > POLICY.retryDelays().size()) {
                    advance(row, plan);
                }
                throw e;
            }
        }
        int coalesced = advance(row, plan);
        long lag = Math.max(Duration.between(plan.time(), Instant.now()).toMillis(), 0);
        return new Result(open ? 0 : 1, Map.of(
                open ? "skipped_reason" : "delivery_id", open ? "circuit_open" : deliveryId,
                "coalesced_occurrences", coalesced, "dispatch_lag_ms", lag));
    }

    static String deliveryId(UUID installation, String hook, UUID generation, Instant plannedAt) {
        String payload = String.join("\0", installation.toString(), hook, generation.toString(),
                PluginActionService.NANO_UTC.format(plannedAt));
        return "psd_" + PluginCrypto.sha256Hex(payload);
    }

    private int advance(PluginHookScheduleRow row, Plan plan) {
        // next_run_at is for display only. A failed refresh must not redeliver a completed request.
        try {
            var next = PluginCronSchedule.nextOccurrenceAfterUtc(row.cronExpression(), row.timezone(), plan.time());
            if (next != null) {
                jdbc.sql(UPDATE_NEXT).param("id", row.id()).param("generation", row.generation())
                        .param("next_run_at", Timestamp.from(next)).update();
            }
        } catch (IllegalArgumentException | DataAccessException ignored) {
            // Planning uses the execution history and the current generation.
        }
        var occurrence = pending.get(plan.scope());
        return occurrence != null && occurrence.time().equals(plan.time()) && pending.remove(plan.scope(), occurrence)
                ? occurrence.coalesced() : 0;
    }

    private static Result skipped(String reason) {
        return new Result(0, Map.of("skipped_reason", reason));
    }
}
