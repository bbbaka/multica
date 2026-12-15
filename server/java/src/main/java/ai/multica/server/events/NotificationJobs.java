package ai.multica.server.events;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.CronJob;
import ai.multica.server.workers.CronJob.Policy;
import ai.multica.server.workers.CronJob.Result;
import ai.multica.server.workspaces.AccountDeletionCleanupRunner;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration(proxyBeanMethods = false)
class NotificationJobs {
    private static final Logger LOG = LoggerFactory.getLogger(NotificationJobs.class);
    private static final String PENDING = SqlcQueries.load("issue_notify_cursor.sql")
            .statement("ListPendingIssueNotifyCursors");

    @Bean
    CronJob deletionCleanup(AccountDeletionCleanupRunner runner) {
        return CronJob.global("account_deletion_cleanup", Duration.ofMinutes(1), Duration.ZERO,
                Policy.seconds(900, 1200, 30), run -> Result.rows(runner.runDueCleanups()));
    }

    @Bean
    CronJob issueNotifications(JdbcClient jdbc, DatabaseReads reads, ObjectProvider<DomainEventListeners> handlers,
            PlatformTransactionManager transactions, ApplicationEventPublisher events, ObjectMapper mapper) {
        return CronJob.global("issue_notify_sweep", Duration.ofMinutes(5), Duration.ZERO,
                Policy.seconds(60, 120, 20), run -> {
                    var listener = handlers.getIfAvailable(() -> new DomainEventListeners(jdbc, transactions, events, mapper));
                    return Result.rows(sweep(jdbc, reads, listener));
                });
    }

    private record Pending(UUID workspace, UUID issue, Timestamp since) {}

    private static long sweep(JdbcClient jdbc, DatabaseReads reads, DomainEventListeners listener) throws InterruptedException {
        var cutoff = jdbc.sql("SELECT now() - interval '60 minutes'").query(Timestamp.class).single();
        Pending after = null;
        long count = 0;
        for (int page = 0; page < 10; page++) {
            var batch = jdbc.sql(PENDING).param("row_limit", 100)
                    .param("after_pending_since", after == null ? null : after.since(), Types.TIMESTAMP)
                    .param("after_issue_id", after == null ? null : after.issue(), Types.OTHER)
                    .query((rs, i) -> new Pending(rs.getObject("workspace_id", UUID.class),
                            rs.getObject("issue_id", UUID.class), rs.getTimestamp("pending_since"))).list();
            for (var row : batch) {
                if (Thread.interrupted()) throw new InterruptedException();
                try {
                    boolean overdue = !row.since().after(cutoff);
                    // Replica lag can defer a notification. Only a primary recheck can release it.
                    if (!overdue && reads.read(Business.ISSUE_NOTIFY_SWEEP,
                            db -> DomainEventListeners.issueHasActiveWork(db, row.issue(), null))) continue;
                    if (listener.settlePending(row.workspace(), row.issue(), overdue)) count++;
                } catch (DataAccessException e) {
                    LOG.warn("Cannot settle pending notification for issue {} ({})", row.issue(), e.getClass().getSimpleName());
                }
            }
            if (batch.size() < 100) break;
            after = batch.getLast();
        }
        return count;
    }
}
