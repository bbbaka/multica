package ai.multica.server.daemon;

import ai.multica.server.daemon.DaemonModels.RuntimeLease;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workers.ReplicaJob;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;

@Component
final class RuntimeHeartbeats implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(RuntimeHeartbeats.class);
    private static final SqlcQueries SQL = SqlcQueries.load("runtime.sql");
    private static final String BATCH = SQL.statement("TouchAgentRuntimesLastSeenBatch");
    private static final String LEASES = SQL.statement("GetAgentRuntimeHeartbeatLeases");
    private static final String FLIP = SQL.statement("MarkAgentRuntimeOnlineIfOffline", "id");
    private static final String TOUCH = SQL.statement("TouchAgentRuntimeLastSeen", "id");
    private static final String ONLINE = SQL.statement("MarkAgentRuntimeOnline", "id");
    private static final Duration INTERVAL = Duration.ofSeconds(30);
    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;
    private final DaemonWebSocketHub hub;
    private final boolean enabled;
    private volatile boolean running;
    private Set<UUID> pending = new HashSet<>();

    RuntimeHeartbeats(JdbcClient jdbc, ApplicationEventPublisher events, DaemonWebSocketHub hub,
            @Value("${MULTICA_JAVA_WORKERS:false}") boolean enabled) {
        this.jdbc = jdbc;
        this.events = events;
        this.hub = hub;
        this.enabled = enabled;
    }

    @Bean
    ReplicaJob heartbeatBatchJob() {
        return new ReplicaJob("runtime-heartbeats", INTERVAL, INTERVAL, Duration.ofSeconds(25), this::flush);
    }

    /** Recovery is synchronous. Only recurring receipts from online runtimes can be coalesced. */
    boolean record(UUID id, UUID workspace, boolean online) {
        if (online) {
            synchronized (this) {
                if (enabled && running) {
                    pending.add(id);
                    return true;
                }
            }
            if (jdbc.sql(TOUCH).param("id", id).update() == 1) return true;
        }
        if (jdbc.sql(FLIP).param("id", id).update() == 1) {
            recovered(workspace);
            return true;
        }
        return jdbc.sql(ONLINE).param("id", id).query((rs, row) -> true).optional().orElse(false);
    }

    private void recovered(UUID workspace) {
        if (workspace != null) WorkspaceEvent.publish(events, new WorkspaceEvent("daemon:register", workspace, "system",
                null, Map.of("action", "heartbeat_recovery"), null));
    }

    synchronized int pendingCount() { return pending.size(); }

    private synchronized Set<UUID> drain() {
        var batch = pending;
        pending = new HashSet<>();
        return batch;
    }

    void flush() {
        var unresolved = drain();
        if (unresolved.isEmpty()) return;
        try {
            var touched = jdbc.sql(BATCH).param("ids", new SqlArrayValue("uuid", unresolved.toArray())).query(UUID.class).list();
            unresolved.removeAll(touched);
            if (unresolved.isEmpty()) return;
            var leases = jdbc.sql(LEASES).param("ids", new SqlArrayValue("uuid", unresolved.toArray()))
                    .query((rs, i) -> RuntimeLease.fromResultSet(rs)).list();
            for (RuntimeLease lease : leases) {
                // A recent offline row is an explicit deregistration. A delayed heartbeat receipt
                // must not undo it. Recheck the observed timestamp after any competing update.
                if ("offline".equals(lease.status()) && lease.lastSeenAt() != null
                        && !lease.lastSeenAt().isAfter(Instant.now().minusSeconds(RuntimeWorkers.STALE_SECONDS))) {
                    int changed = jdbc.sql("""
                            UPDATE agent_runtime SET status='online',last_seen_at=now(),updated_at=now()
                            WHERE id=? AND status='offline' AND last_seen_at=?
                            """).params(lease.id(), java.sql.Timestamp.from(lease.lastSeenAt())).update();
                    if (changed == 1) recovered(lease.workspaceId());
                    else if (!jdbc.sql("SELECT EXISTS (SELECT 1 FROM agent_runtime WHERE id=?)")
                            .param(lease.id()).query(Boolean.class).single()) hub.notifyRuntimeGone(lease.id());
                }
                unresolved.remove(lease.id());
            }
            for (var ids = unresolved.iterator(); ids.hasNext();) {
                hub.notifyRuntimeGone(ids.next());
                ids.remove();
            }
        } catch (RuntimeException failure) {
            synchronized (this) {
                pending.addAll(unresolved);
            }
            LOG.warn("Deferred {} runtime heartbeat receipts ({})", unresolved.size(), failure.getClass().getSimpleName());
        }
    }

    @Override public synchronized void start() { running = true; }
    @Override public boolean isRunning() { return running; }

    @Override
    public void stop() {
        synchronized (this) {
            running = false;
        }
        flush();
    }

    // Drain after request processing and the periodic worker have stopped, before Redis and JDBC close.
    @Override public int getPhase() { return Integer.MAX_VALUE - 8192; }
}
