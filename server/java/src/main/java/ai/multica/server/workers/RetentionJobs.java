package ai.multica.server.workers;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.storage.ThumbnailService;
import java.io.IOException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Per-replica retention tasks. Object-store operations run outside database transactions. */
@Component
final class RetentionJobs {
    private static final Logger LOG = LoggerFactory.getLogger(RetentionJobs.class);
    private static final SqlcQueries SOURCE = SqlcQueries.load("source_context.sql");
    private static final SqlcQueries ATTACHMENTS = SqlcQueries.load("attachment.sql");
    private static final String LOG_COMMANDS =
            SqlcQueries.load("issue_environment.sql").statement("DeleteIssueEnvironmentLogCommandsBefore");
    private static final String RECEIPTS =
            SqlcQueries.load("comment_idempotency.sql").statement("DeleteCommentIdempotencyReceiptsBefore");
    private static final Duration MINUTE = Duration.ofMinutes(1);
    private static final Duration HOUR = Duration.ofHours(1);
    private static final RowMapper<Context> CONTEXT = (rs, i) ->
            new Context(rs.getObject("workspace_id", UUID.class), rs.getObject("id", UUID.class));
    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectStorage storage;

    RetentionJobs(JdbcClient jdbc, TransactionTemplate transactions, ObjectStorage storage) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.storage = storage;
    }

    @Bean
    ReplicaJob environmentLogs() {
        return new ReplicaJob("environment-log-commands", MINUTE, MINUTE, Duration.ofSeconds(30),
                () -> jdbc.sql(LOG_COMMANDS)
                        .param("created_before", Timestamp.from(Instant.now().minus(Duration.ofMinutes(10)))).update());
    }

    @Bean
    ReplicaJob commentReceipts() {
        return new ReplicaJob("comment-idempotency", HOUR, HOUR, MINUTE, () -> {
            var cutoff = Timestamp.from(Instant.now().minus(Duration.ofDays(7)));
            while (!Thread.currentThread().isInterrupted()) {
                int removed = jdbc.sql(RECEIPTS).param("before", cutoff).param("batch_size", 1000).update();
                if (removed < 1000) return;
            }
        });
    }

    @Bean
    ReplicaJob sourceContexts() {
        return new ReplicaJob("source-context", MINUTE, MINUTE, Duration.ofSeconds(45), () -> {
            try {
                cleanIntents(50);
            } catch (RuntimeException e) {
                LOG.warn("Source context intent sweep failed ({})", e.getClass().getSimpleName());
            }
            if (!Thread.currentThread().isInterrupted()) cleanAbandoned(50);
        });
    }

    private record Context(UUID workspace, UUID id) {}
    private record Intent(UUID workspace, UUID context, UUID attachment, String key, String url) {}

    void cleanIntents(int limit) throws InterruptedException {
        for (int attempts = 0; attempts < limit && !Thread.currentThread().isInterrupted(); attempts++) {
            UUID token = UuidV7.next();
            var intent = jdbc.sql(SOURCE.statement("ClaimSourceContextObjectIntentForCleanup"))
                    .param("lease_token", token).query((rs, i) -> new Intent(rs.getObject("workspace_id", UUID.class),
                            rs.getObject("source_context_id", UUID.class), rs.getObject("attachment_id", UUID.class),
                            rs.getString("storage_key"), rs.getString("object_url"))).optional().orElse(null);
            if (intent == null) return;
            try {
                boolean referenced = jdbc.sql(SOURCE.statement("SourceContextObjectIntentIsReferenced"))
                        .param("workspace_id", intent.workspace()).param("source_context_id", intent.context())
                        .param("attachment_id", intent.attachment()).param("object_url", intent.url())
                        .query(Boolean.class).single();
                if (!referenced) delete(intent.key(), false);
            } catch (IOException | RuntimeException | InterruptedException e) {
                jdbc.sql(SOURCE.statement("ReleaseSourceContextObjectIntent"))
                        .param("last_error", "Object cleanup failed (" + e.getClass().getSimpleName() + ")")
                        .param("workspace_id", intent.workspace()).param("storage_key", intent.key())
                        .param("lease_token", token).update();
                if (e instanceof IOException) continue;
                if (e instanceof InterruptedException interrupted) throw interrupted;
                throw (RuntimeException) e;
            }
            int removed = jdbc.sql(SOURCE.statement("DeleteClaimedSourceContextObjectIntent"))
                    .param("workspace_id", intent.workspace()).param("storage_key", intent.key())
                    .param("lease_token", token).update();
            if (removed != 1) throw new IllegalStateException("Source context cleanup lease changed");
        }
    }

    private void cleanAbandoned(int limit) throws InterruptedException {
        transactions.executeWithoutResult(tx -> {
            var expired = jdbc.sql(SOURCE.statement("ListExpiredPendingSourceContextsForCleanup"))
                    .param("row_limit", limit).query(CONTEXT).list();
            for (var item : expired) {
                int changed = jdbc.sql(SOURCE.statement("AbandonIssueSourceContext"))
                        .param("id", item.id()).param("workspace_id", item.workspace()).update();
                if (changed != 1) throw new IllegalStateException("Locked source context changed");
            }
        });
        var abandoned = jdbc.sql(SOURCE.statement("ListAbandonedSourceContextsForCleanup"))
                .param("row_limit", limit).query(CONTEXT).list();
        for (var item : abandoned) {
            if (Thread.currentThread().isInterrupted()) return;
            List<String> urls = jdbc.sql(ATTACHMENTS.statement("ListAttachmentsBySourceContext"))
                    .param("source_context_id", item.id()).param("workspace_id", item.workspace())
                    .query((rs, i) -> rs.getString("url")).list();
            boolean failed = false;
            for (String url : urls) {
                if (Thread.currentThread().isInterrupted()) return;
                try {
                    delete(storage.keyFromUrl(url), true);
                } catch (IOException | IllegalArgumentException e) {
                    LOG.warn("Retaining source context {} after object deletion failed ({})",
                            item.id(), e.getClass().getSimpleName());
                    failed = true;
                }
            }
            if (failed) continue;
            transactions.executeWithoutResult(tx -> {
                jdbc.sql(ATTACHMENTS.statement("DeleteAttachmentsBySourceContext"))
                        .param("workspace_id", item.workspace()).param("source_context_id", item.id())
                        .query((rs, i) -> rs.getObject("id", UUID.class)).list();
                jdbc.sql(SOURCE.statement("DeleteAbandonedIssueSourceContext"))
                        .param("workspace_id", item.workspace()).param("id", item.id()).update();
            });
        }
    }

    private void delete(String key, boolean includeThumbnail) throws IOException, InterruptedException {
        if (key == null || key.isBlank()) throw new IOException("Missing object key");
        var deletion = new FutureTask<Void>(() -> {
            storage.deleteObject(key);
            if (includeThumbnail) {
                var thumbnail = ThumbnailService.thumbnailKey(key);
                if (thumbnail.isPresent()) storage.deleteObject(thumbnail.get());
            }
            return null;
        });
        Thread.ofVirtual().name("source-context-delete").start(deletion);
        try {
            deletion.get(30, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new IOException("Source context object deletion failed", e);
        } finally {
            deletion.cancel(true);
        }
    }
}
