package ai.multica.server.daemon;

import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
final class RuntimeGarbageCollector {
    private static final Logger LOG = LoggerFactory.getLogger(RuntimeGarbageCollector.class);
    private static final double TTL_SECONDS = Duration.ofDays(7).toSeconds();
    private static final SqlcQueries RUNTIME = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries AGENT = SqlcQueries.load("agent.sql");
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final RuntimeManagementService management;
    private final DaemonWebSocketHub hub;
    private final RuntimeRedisStores liveness;
    private final ApplicationEventPublisher events;

    RuntimeGarbageCollector(JdbcClient jdbc, PlatformTransactionManager manager, RuntimeManagementService management,
            DaemonWebSocketHub hub, RuntimeRedisStores liveness, ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.tx.setTimeout(5);
        this.management = management;
        this.hub = hub;
        this.liveness = liveness;
        this.events = events;
    }

    void sweep() {
        long end = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        List<UUID> candidates = tx.execute(status -> jdbc.sql(RUNTIME.statement("ListStaleOfflineRuntimeGCCandidates"))
                .param("stale_seconds", TTL_SECONDS).param("max_per_tick", 500).query(UUID.class).list());
        Set<UUID> changed = new HashSet<>();
        for (UUID candidate : candidates) {
            if (Thread.currentThread().isInterrupted() || end - System.nanoTime() <= 0) break;
            try {
                Deleted deleted = tx.execute(status -> deleteIfIdle(candidate));
                if (deleted == null) continue;
                changed.add(deleted.workspace());
                liveness.forgetLiveness(candidate);
                hub.notifyRuntimeGone(candidate);
                var teardown = deleted.teardown();
                management.publishCancelledTasksAndAgents(deleted.workspace(), teardown.cancelledTasks(),
                        teardown.unboundAgentIds(), teardown.pausedAutopilotIds());
            } catch (RuntimeException error) {
                LOG.warn("Runtime GC failed for {} ({})", candidate, error.getClass().getSimpleName());
            }
        }
        for (UUID workspace : changed) {
            WorkspaceEvent.publish(events, new WorkspaceEvent("daemon:register", workspace, "system", null,
                    Map.of("action", "runtime_gc"), null));
        }
    }

    private record Deleted(UUID workspace, RuntimeManagementService.TeardownResult teardown) {}
    private record Agent(UUID id, UUID workspace) {}

    private Deleted deleteIfIdle(UUID runtime) {
        // An enqueue may hold the agent and still need KEY SHARE on its runtime. Hold NO KEY UPDATE
        // until the agent locks are acquired. Only the actual delete needs the stronger lock.
        UUID workspace = jdbc.sql(RUNTIME.statement("LockAgentRuntimeForAccessChange", "id"))
                .param("id", runtime).query((rs, i) -> rs.getObject("workspace_id", UUID.class)).optional().orElse(null);
        if (workspace == null) return null;
        List<Agent> agents = jdbc.sql(AGENT.statement("ListUserAgentsByRuntimeForUpdate", "id"))
                .param("id", runtime)
                .query((rs, i) -> new Agent(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class)))
                .list();
        if (agents.stream().anyMatch(agent -> !workspace.equals(agent.workspace()))) return null;
        jdbc.sql(RUNTIME.statement("LockAgentRuntime", "id")).param("id", runtime)
                .query((rs, i) -> rs.getObject("id", UUID.class)).single();
        // A late FK reference may have appeared before the upgrade. Reconsider it on the next tick.
        if (jdbc.sql("SELECT count(*) FROM agent WHERE runtime_id = ? AND kind = 'user'")
                .param(runtime).query(Integer.class).single() != agents.size()) return null;
        boolean eligible = jdbc.sql(RUNTIME.statement("IsAgentRuntimeEligibleForGC"))
                .param("id", runtime).param("stale_seconds", TTL_SECONDS).query(Boolean.class).single();
        if (!eligible) return null;
        long active = jdbc.sql(RUNTIME.statement("CountUndrainedTasksByRuntimeOrAgent"))
                .param("runtime_ids", new SqlArrayValue("uuid", runtime))
                .param("agent_ids", new SqlArrayValue("uuid", agents.stream().map(Agent::id).toArray()))
                .query(Long.class).single();
        if (active != 0) return null;
        var teardown = management.teardownRuntimeInTx(runtime, false);
        jdbc.sql(RUNTIME.statement("DeleteAgentRuntime", "id")).param("id", runtime).update();
        return new Deleted(workspace, teardown);
    }
}
