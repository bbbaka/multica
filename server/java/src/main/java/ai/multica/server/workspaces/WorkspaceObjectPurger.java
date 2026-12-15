package ai.multica.server.workspaces;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.workers.ReplicaJob;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Complete the two passes recorded by workspace teardown, including uploads that finish after deletion. */
@Component
final class WorkspaceObjectPurger {
    private static final Logger LOG = LoggerFactory.getLogger(WorkspaceObjectPurger.class);
    private static final SqlcQueries SQL = SqlcQueries.load("workspace_object_purge.sql");
    private static final int SWEEP_LIMIT = 10;
    private static final Duration PASS_TIMEOUT = Duration.ofMinutes(5);
    private final JdbcClient jdbc;
    private final ObjectStorage storage;
    private final TransactionTemplate tx;

    private record Claim(UUID workspace, UUID token, int attempts, int passes) {}

    WorkspaceObjectPurger(JdbcClient jdbc, PlatformTransactionManager manager, ObjectStorage storage) {
        this.jdbc = jdbc;
        this.storage = storage;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.tx.setTimeout(5);
    }

    @Bean
    ReplicaJob workspaceObjectPurgeJob() {
        return new ReplicaJob("workspace-object-purge", Duration.ofMinutes(1), Duration.ofMinutes(1),
                PASS_TIMEOUT.plusSeconds(15).multipliedBy(SWEEP_LIMIT), this::sweep);
    }

    boolean purgeNow(UUID workspace) {
        try {
            Claim claim = claim(workspace);
            return claim != null && run(claim, Duration.ofSeconds(20));
        } catch (RuntimeException error) {
            LOG.warn("Workspace object cleanup deferred for {} ({})", workspace, error.getClass().getSimpleName());
            return false;
        }
    }

    int sweep() {
        int completed = 0;
        for (int i = 0; i < SWEEP_LIMIT && !Thread.currentThread().isInterrupted(); i++) {
            Claim claim = claim(null);
            if (claim == null) break;
            if (run(claim, PASS_TIMEOUT)) completed++;
        }
        return completed;
    }

    private Claim claim(UUID workspace) {
        return tx.execute(status -> {
            var statement = workspace == null ? jdbc.sql(SQL.statement("ClaimDueWorkspaceObjectPurge"))
                    : jdbc.sql(SQL.statement("ClaimWorkspaceObjectPurge")).param("workspace_id", workspace);
            return statement.param("lease_token", UuidV7.next()).param("lease", "10 minutes")
                    .query((rs, row) -> new Claim(rs.getObject("workspace_id", UUID.class),
                            rs.getObject("lease_token", UUID.class), rs.getInt("attempts"), rs.getInt("passes_done")))
                    .optional().orElse(null);
        });
    }

    private boolean run(Claim claim, Duration budget) {
        var pass = new FutureTask<Void>(() -> {
            if (jdbc.sql("SELECT EXISTS (SELECT 1 FROM workspace WHERE id=?)")
                    .param(claim.workspace()).query(Boolean.class).single()) {
                throw new IllegalStateException("Workspace still present");
            }
            storage.deletePrefix(ObjectStorage.workspacePrefix(claim.workspace()));
            return null;
        });
        Thread.ofVirtual().name("workspace-object-pass").start(pass);
        try {
            pass.get(budget.toMillis(), TimeUnit.MILLISECONDS);
            return Boolean.TRUE.equals(tx.execute(status -> {
                if (claim.passes() == 0) {
                    return owned("AdvanceWorkspaceObjectPurge", claim).param("redelete_delay", "1 hour").update() == 1;
                }
                // Only the current owner may clear usage left behind by a concurrent rollup.
                if (owned("DeleteWorkspaceObjectPurge", claim).update() != 1) return false;
                jdbc.sql(SQL.statement("DeleteWorkspaceUsageRollupLeftovers")).param("workspace_id", claim.workspace()).update();
                return true;
            }));
        } catch (Exception error) {
            pass.cancel(true);
            try {
                release(claim, error.getCause() == null ? error : error.getCause());
            } finally {
                if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    private void release(Claim claim, Throwable error) {
        int minutes = Math.min(60, 1 << Math.clamp(claim.attempts() - 1, 0, 10));
        String reason = error.getClass().getSimpleName();
        try {
            tx.executeWithoutResult(status -> owned("ReleaseWorkspaceObjectPurge", claim)
                    .param("backoff", minutes + " minutes").param("last_error", reason).update());
        } catch (RuntimeException failed) {
            LOG.warn("Could not release workspace purge lease for {} ({})", claim.workspace(), failed.getClass().getSimpleName());
        }
        LOG.warn("Workspace object cleanup deferred for {} ({})", claim.workspace(), reason);
    }

    private JdbcClient.StatementSpec owned(String statement, Claim claim) {
        return jdbc.sql(SQL.statement(statement)).param("workspace_id", claim.workspace()).param("lease_token", claim.token());
    }
}
