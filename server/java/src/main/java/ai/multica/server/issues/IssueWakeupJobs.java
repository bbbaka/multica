package ai.multica.server.issues;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import static ai.multica.server.issues.IssueWakeup.SQL;

import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.workers.CronJob;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration(proxyBeanMethods = false)
class IssueWakeupJobs {
    private static final Logger LOG = LoggerFactory.getLogger(IssueWakeupJobs.class);
    private static final long BUDGET = Duration.ofSeconds(15).toNanos();
    private static final int MAX_RULES = 1500;
    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;
    private final TransactionTemplate transactions;
    private final IssueWakeupDispatcher dispatcher;
    private volatile boolean blockersBackfilled;

    IssueWakeupJobs(JdbcClient jdbc, DatabaseReads databaseReads, TransactionTemplate transactions, IssueWakeupDispatcher dispatcher) {
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
        this.transactions = transactions;
        this.dispatcher = dispatcher;
    }

    @Bean
    CronJob issueWakeupDispatch() {
        return CronJob.global("issue_wakeup_dispatch", Duration.ofSeconds(30), Duration.ZERO,
                CronJob.Policy.seconds(45, 60, 10), run -> CronJob.Result.rows(tick(null)));
    }

    @Bean
    CronJob issueChildEventSweep(IssueChildEvents children) {
        return CronJob.global("issue_child_event_sweep", Duration.ofSeconds(30), Duration.ZERO,
                CronJob.Policy.seconds(45, 60, 10), run -> CronJob.Result.rows(children.sweep(null)));
    }

    private void backfillBlockers(UUID scope) {
        if (scope == null && blockersBackfilled) return;
        int count = transactions.execute(tx -> {
            record Target(UUID workspace, UUID issue) {}
            var ids = jdbc.sql("""
                    SELECT i.workspace_id,i.id FROM issue i WHERE i.parent_issue_id IS NOT NULL AND i.stage IS NOT NULL
                    AND i.status NOT IN ('done','cancelled') AND (:ws::uuid IS NULL OR i.workspace_id=:ws)
                    AND NOT EXISTS(SELECT 1 FROM issue_wakeup w WHERE w.issue_id=i.id AND w.system_rule='blockers_done')
                    AND issue_has_open_blockers(i.workspace_id,i.id) LIMIT 100
                    """).param("ws", scope, Types.OTHER)
                    .query((rs, i) -> new Target(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class))).list();
            for (var id : ids) {
                jdbc.sql("SELECT arm_issue_blocker_wakeup(?,?)").params(id.workspace(), id.issue()).query().listOfRows();
            }
            return ids.size();
        });
        if (scope == null && count < 100) blockersBackfilled = true;
    }

    int tick(UUID scope) {
        backfillBlockers(scope);
        long start = System.nanoTime(), inputSpent = 0;
        List<RuntimeException> failures = new ArrayList<>();
        if (scope == null) {
            try {
                jdbc.sql(SQL.statement("DeleteExpiredWakeupReceipts"))
                        .param("cutoff", Timestamp.from(Instant.now().minus(Duration.ofDays(7)))).update();
            } catch (RuntimeException e) {
                failures.add(e);
            }
        }
        var claimed = new ArrayList<UUID>();
        var inputs = new ArrayDeque<IssueWakeup>();
        var due = new ArrayDeque<IssueWakeup>();
        boolean inputsDone = false, dueDone = false, inputTurn = true;
        int processed = 0;
        while (processed < MAX_RULES && System.nanoTime() - start < BUDGET && !Thread.currentThread().isInterrupted()) {
            if (inputs.isEmpty() && !inputsDone && claimed.size() < MAX_RULES) {
                inputsDone = fill(scope, "ListInputWakeups", claimed, inputs, 50);
            }
            if (due.isEmpty() && !dueDone && claimed.size() < MAX_RULES) {
                dueDone = fill(scope, "ListDueWakeups", claimed, due, 100 - inputs.size());
            }
            boolean fromInput = !inputs.isEmpty() && (due.isEmpty() || (inputTurn && inputSpent < BUDGET / 2));
            var rule = (fromInput ? inputs : due).poll();
            if (rule == null) break;
            inputTurn = !fromInput;
            long began = System.nanoTime();
            String failure = null;
            try {
                dispatcher.dispatch(rule);
            } catch (RuntimeException e) {
                failures.add(e);
                failure = TaskQueueService.truncateForSummary(e.getMessage() == null ? "Wakeup dispatch failed" : e.getMessage(), 500);
                LOG.warn("Wakeup {} failed, retaining inputs for retry", rule.id(), e);
            }
            touch(rule.id(), failure);
            if (fromInput) inputSpent += System.nanoTime() - began;
            processed++;
        }
        if (!failures.isEmpty()) {
            var error = new IllegalStateException("Issue wakeup dispatch failures: " + failures.size());
            failures.forEach(error::addSuppressed);
            throw error;
        }
        return processed;
    }

    private boolean fill(UUID scope, String name, List<UUID> claimed, ArrayDeque<IssueWakeup> queue, int batch) {
        int limit = Math.min(batch, MAX_RULES - claimed.size());
        Function<JdbcClient, List<IssueWakeup>> scan = db -> db.sql(SQL.statement(name)).param("workspace_ids",
                        scope == null ? null : new SqlArrayValue("uuid", scope), Types.ARRAY)
                .param("skip_ids", new SqlArrayValue("uuid", claimed.toArray()))
                .param("row_limit", limit).query(IssueWakeup::read).list();
        var rows = "ListDueWakeups".equals(name) ? databaseReads.read(Business.WAKEUP_DUE_SCAN, scan)
                : scan.apply(jdbc);
        rows.forEach(w -> claimed.add(w.id()));
        queue.addAll(rows);
        return rows.size() < limit;
    }

    private void touch(UUID id, String failure) {
        try {
            transactions.executeWithoutResult(tx -> {
                jdbc.sql("SET LOCAL lock_timeout='100ms'").update();
                if (failure == null) jdbc.sql(SQL.statement("TouchWakeupDispatch")).param("id", id).update();
                else jdbc.sql(SQL.statement("NoteWakeupFailure")).param("id", id).param("last_error", failure).update();
            });
        } catch (RuntimeException e) {
            LOG.debug("Could not update scan order for {}", id, e);
        }
    }
}
