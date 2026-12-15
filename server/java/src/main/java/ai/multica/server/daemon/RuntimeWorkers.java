package ai.multica.server.daemon;

import ai.multica.server.GoDuration;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workers.ReplicaJob;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;

@Configuration(proxyBeanMethods = false)
class RuntimeWorkers {
    private static final Logger LOG = LoggerFactory.getLogger(RuntimeWorkers.class);
    private static final SqlcQueries RUNTIME = SqlcQueries.load("runtime.sql");
    private static final double STALE_SECONDS = 150;
    private final JdbcClient jdbc;
    private final RuntimeRedisStores liveness;
    private final ApplicationEventPublisher events;
    private final double grace;

    RuntimeWorkers(JdbcClient jdbc, RuntimeRedisStores liveness, ApplicationEventPublisher events, Environment env) {
        this.jdbc = jdbc;
        this.liveness = liveness;
        this.events = events;
        this.grace = reconnectGraceSeconds(env.getProperty("MULTICA_RUNTIME_RECONNECT_GRACE", ""));
    }

    static double reconnectGraceSeconds(String raw) {
        try {
            long nanos = GoDuration.nanos(raw.startsWith("+") ? raw.substring(1) : raw);
            if (nanos > 0) return Math.max(STALE_SECONDS, nanos / 1_000_000_000d);
        } catch (ArithmeticException ignored) {
            // A duration outside the Go int64 range is invalid.
        }
        return Duration.ofHours(3).toSeconds();
    }

    @Bean
    ReplicaJob runtimeSweeper(RuntimeTaskRecovery tasks, RuntimeChatRecovery chats) {
        Duration interval = Duration.ofSeconds(30);
        return new ReplicaJob("runtime-sweeper", interval, interval, Duration.ofMinutes(5), () -> {
            stage("stale runtimes", this::markOffline);
            stage("offline tasks", () -> tasks.failOffline(grace));
            stage("reconnect retries", () -> tasks.expireReconnectRetries(grace));
            // Keep both statements independent. The delivery-specific reason takes precedence.
            stage("undelivered dispatches", () -> tasks.failUndelivered(grace));
            stage("expired leases", () -> tasks.failStale(grace));
            stage("expired queue", () -> tasks.expireQueued(grace));
            stage("cancelled chats", chats::finalizeDeferred);
        });
    }

    @Bean
    ReplicaJob runtimeGCSweeper(RuntimeGarbageCollector collector) {
        Duration interval = Duration.ofHours(1);
        return new ReplicaJob("runtime-gc", interval, interval, Duration.ofSeconds(15), collector::sweep);
    }

    @Bean
    ReplicaJob delegatedFailureRecoverySweeper(DelegatedFailureRecovery recovery) {
        Duration interval = Duration.ofMinutes(5);
        return new ReplicaJob("delegated-failure-recovery", interval, interval, interval, recovery::sweep);
    }

    static void stage(String name, Runnable action) {
        if (Thread.currentThread().isInterrupted()) return;
        try {
            action.run();
        } catch (RuntimeException error) {
            LOG.warn("Runtime sweep stage {} failed ({})", name, error.getClass().getSimpleName());
        }
    }

    void markOffline() {
        List<UUID> candidates = jdbc.sql(RUNTIME.statement("SelectStaleOnlineRuntimes"))
                .param("stale_seconds", STALE_SECONDS)
                .query((rs, i) -> rs.getObject("id", UUID.class)).list();
        if (candidates.isEmpty()) return;
        Set<UUID> alive = liveness.liveRuntimeIds(candidates);
        Object[] stale = candidates.stream().filter(id -> !alive.contains(id)).toArray();
        if (stale.length == 0) return;
        record Offline(UUID id, UUID workspace) {}
        List<Offline> changed = jdbc.sql(RUNTIME.statement("MarkRuntimesOfflineByIDs"))
                .param("ids", new SqlArrayValue("uuid", stale))
                .param("stale_seconds", STALE_SECONDS)
                .query((rs, i) -> new Offline(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class)))
                .list();
        Set<UUID> workspaces = new HashSet<>();
        for (Offline runtime : changed) {
            liveness.forgetLiveness(runtime.id());
            workspaces.add(runtime.workspace());
        }
        for (UUID workspace : workspaces) {
            WorkspaceEvent.publish(events, new WorkspaceEvent("daemon:register", workspace, "system", null,
                    Map.of("action", "stale_sweep"), null));
        }
    }
}
