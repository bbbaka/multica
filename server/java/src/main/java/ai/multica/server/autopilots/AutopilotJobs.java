package ai.multica.server.autopilots;

import ai.multica.server.GoDuration;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotView;
import ai.multica.server.events.InboxDeliverySupport;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workers.ReplicaJob;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
final class AutopilotJobs {
    private static final Logger LOG = LoggerFactory.getLogger(AutopilotJobs.class);
    private static final SqlcQueries SQL = SqlcQueries.load("autopilot.sql");
    private static final String MANAGERS = SqlcQueries.load("member.sql").statement("ListWorkspaceManagerUserIDs", "id");
    private static final String REASON = "auto_paused_high_failure_rate";
    private final JdbcClient jdbc;
    private final AutopilotService service;
    private final ApplicationEventPublisher events;
    private final InboxDeliverySupport inbox;

    AutopilotJobs(JdbcClient jdbc, AutopilotService service, ApplicationEventPublisher events,
            TransactionTemplate transactions, ObjectMapper json) {
        this.jdbc = jdbc;
        this.service = service;
        this.events = events;
        this.inbox = new InboxDeliverySupport(jdbc, transactions, events, json);
    }

    @Bean
    ReplicaJob autopilotQuotaReconciler(AutopilotQuotaService quota) {
        return new ReplicaJob("autopilot-quota", Duration.ZERO, Duration.ofMinutes(1), Duration.ofMinutes(1), () -> {
            if (quota.quotaEnabled()) quota.reconcile(Instant.now());
        });
    }

    @Bean
    ReplicaJob webhookRecovery(AutopilotDispatchService dispatch) {
        return new ReplicaJob("autopilot-webhooks", Duration.ZERO, Duration.ofSeconds(1), Duration.ofSeconds(5),
                dispatch::notifyDeliveryWorker);
    }

    record Monitor(Duration interval, Duration delay, Duration lookback, long minRuns, double ratio) {
        static Monitor read(Environment env) {
            String prefix = "AUTOPILOT_FAIL_MONITOR_";
            long count = 50;
            double ratio = 0.9;
            try {
                long configured = Long.parseLong(env.getProperty(prefix + "MIN_RUNS", "50"));
                if (configured > 0) count = configured;
            } catch (NumberFormatException ignored) {
                // An invalid override leaves the original threshold in force.
            }
            try {
                double configured = Double.parseDouble(env.getProperty(prefix + "FAIL_RATIO", "0.9"));
                if (configured > 0 && configured <= 1) ratio = configured;
            } catch (NumberFormatException ignored) {
                // Handle the two overrides independently.
            }
            return new Monitor(duration(env.getProperty(prefix + "INTERVAL"), Duration.ofDays(1), true, true),
                    duration(env.getProperty(prefix + "STARTUP_DELAY"), Duration.ofMinutes(1), true, false),
                    duration(env.getProperty(prefix + "LOOKBACK"), Duration.ofDays(7), false, false), count, ratio);
        }

        private static Duration duration(String raw, Duration fallback, boolean zero, boolean negative) {
            if (raw == null || raw.isBlank()) return fallback;
            boolean minus = raw.startsWith("-");
            if (minus && !negative) return fallback;
            String value = minus || raw.startsWith("+") ? raw.substring(1) : raw;
            try {
                long ns = GoDuration.nanos(value);
                if (ns == 0 && (!zero || !value.matches("0+(?:\\.0+)?(?:ns|us|µs|μs|ms|s|m|h)?"))) return fallback;
                return minus ? Duration.ZERO : Duration.ofNanos(ns);
            } catch (ArithmeticException e) {
                return fallback;
            }
        }

        String period() {
            long seconds = lookback.toSeconds();
            if (lookback.getNano() == 0 && seconds % 86400 == 0) {
                return lookback.toDays() == 1 ? "1 day" : lookback.toDays() + " days";
            }
            if (lookback.getNano() == 0 && seconds % 3600 == 0) {
                return lookback.toHours() == 1 ? "1 hour" : lookback.toHours() + " hours";
            }
            return (seconds >= 3600 ? seconds / 3600 + "h" : "")
                    + (seconds >= 60 ? lookback.toMinutesPart() + "m" : "")
                    + java.math.BigDecimal.valueOf(lookback.toSecondsPart())
                            .add(java.math.BigDecimal.valueOf(lookback.getNano(), 9)).stripTrailingZeros().toPlainString() + "s";
        }
    }

    static final class MonitorEnabled implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return Monitor.read(context.getEnvironment()).interval().isPositive();
        }
    }

    @Bean
    @Conditional(MonitorEnabled.class)
    ReplicaJob autopilotFailureMonitor(Environment env) {
        Monitor config = Monitor.read(env);
        return new ReplicaJob("autopilot-failures", config.delay(), config.interval(), Duration.ofMinutes(10), () -> {
            for (Candidate candidate : candidates(config)) {
                if (Thread.currentThread().isInterrupted()) return;
                try {
                    pause(candidate, config);
                } catch (RuntimeException e) {
                    LOG.warn("Failed to pause autopilot {} ({})", candidate.id(), e.getClass().getSimpleName());
                }
            }
        });
    }

    record Candidate(UUID id, long failed, long total) {}

    List<Candidate> candidates(Monitor config) {
        return jdbc.sql(SQL.statement("SelectAutopilotsExceedingFailureThreshold"))
                .param("since", Timestamp.from(Instant.now().minus(config.lookback())))
                .param("min_runs", config.minRuns()).param("fail_ratio_threshold", config.ratio())
                .query((rs, i) -> new Candidate(rs.getObject("id", UUID.class),
                        rs.getLong("failed_runs"), rs.getLong("total_runs"))).list();
    }

    boolean pause(Candidate candidate, Monitor config) {
        var paused = jdbc.sql(SQL.statement("SystemPauseAutopilot", "id")).param("id", candidate.id())
                .query((rs, i) -> AutopilotRow.fromResultSet(rs)).optional().orElse(null);
        if (paused == null) return false;
        try {
            service.recordRuleVersion(paused, "system", null);
        } catch (RuntimeException e) {
            LOG.warn("Could not record the automatic pause for {} ({})", paused.id(), e.getClass().getSimpleName());
        }
        double percent = Math.round(candidate.failed() * 1000.0 / candidate.total()) / 10.0;
        String title = "Autopilot paused: " + paused.title();
        String body = String.format(Locale.ROOT,
                "Auto-paused after %d of %d runs failed (%.1f%%) in the last %s. "
                        + "Investigate the failures, fix the root cause, then re-enable from the autopilot page.",
                candidate.failed(), candidate.total(), percent, config.period());
        var facts = Map.of("autopilot_id", paused.id().toString(), "autopilot_title", paused.title(),
                "failed_runs", candidate.failed(), "total_runs", candidate.total(), "fail_pct", percent,
                "lookback_seconds", config.lookback().toSeconds(), "threshold_min_runs", config.minRuns(),
                "threshold_fail_ratio", config.ratio(), "reason", REASON);
        try {
            for (UUID recipient : recipients(paused)) {
                try {
                    inbox.deliverAutopilotPause(paused.workspaceId(), recipient, title, body, facts);
                } catch (RuntimeException e) {
                    LOG.warn("Unable to deliver pause notice for {} ({})", paused.id(), e.getClass().getSimpleName());
                }
            }
        } finally {
            WorkspaceEvent.publish(events, new WorkspaceEvent(paused.workspaceId(), "autopilot:updated", "system",
                    null, Map.of("autopilot", AutopilotView.fromRow(paused, null, null, null, null, null, null),
                            "reason", REASON)));
        }
        return true;
    }

    private List<UUID> recipients(AutopilotRow row) {
        var owner = jdbc.sql("""
                SELECT m.user_id FROM member m
                WHERE m.workspace_id=:ws AND (
                    (:kind='member' AND m.user_id=:creator) OR
                    (:kind='agent' AND m.user_id=(SELECT owner_id FROM agent WHERE workspace_id=:ws AND id=:creator)))
                """).param("ws", row.workspaceId()).param("creator", row.createdById())
                .param("kind", row.createdByType()).query(UUID.class).optional();
        return owner.map(List::of).orElseGet(() ->
                jdbc.sql(MANAGERS).param("id", row.workspaceId()).query(UUID.class).list());
    }
}
