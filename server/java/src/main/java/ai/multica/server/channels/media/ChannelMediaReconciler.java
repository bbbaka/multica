package ai.multica.server.channels.media;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.storage.TimedObjectDeletion;
import ai.multica.server.workers.ReplicaJob;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
public final class ChannelMediaReconciler {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelMediaReconciler.class);
    private static final SqlcQueries SQL = SqlcQueries.load("channel.sql");
    private static final List<String> RETRIES = List.of("15 minutes", "1 hour", "6 hours", "24 hours");
    private final LongAdder deleted = new LongAdder();
    private final LongAdder referenced = new LongAdder();
    private final LongAdder failures = new LongAdder();
    private final LongAdder tombstoneReferenced = new LongAdder();
    private final JdbcClient jdbc;
    private final ObjectStorage storage;

    private record Claim(UUID workspace, UUID message, UUID token, String key, String url,
                         boolean tombstone, int pass, int attempt) {}

    ChannelMediaReconciler(JdbcClient jdbc, ObjectStorage storage) {
        this.jdbc = jdbc;
        this.storage = storage;
    }

    @Bean
    ReplicaJob channelMediaCleanup() {
        return new ReplicaJob("channel-media", Duration.ofMinutes(1), Duration.ofMinutes(1),
                Duration.ofMinutes(26), this::sweep);
    }

    public Map<String, Long> counters() {
        return Map.of("objects_deleted", deleted.sum(), "rows_referenced", referenced.sum(),
                "delete_failures", failures.sum(), "tombstone_referenced", tombstoneReferenced.sum());
    }

    void sweep() throws InterruptedException {
        // Claim immediately before the check. Never hold a batch of leases during a remote delete.
        for (int n = 0; n < 50 && !Thread.currentThread().isInterrupted(); n++) {
            UUID token = UuidV7.next();
            Claim claim = jdbc.sql(SQL.statement("ClaimNextChannelMediaPendingObjectForReconcile"))
                    .param("settle_delay", "15 minutes").param("lease", "2 minutes").param("lease_token", token)
                    .query((rs, i) -> new Claim(rs.getObject("workspace_id", UUID.class),
                            rs.getObject("chat_message_id", UUID.class), token, rs.getString("storage_key"),
                            rs.getString("storage_url"), "tombstoned".equals(rs.getString("state")),
                            rs.getInt("tombstone_pass"), rs.getInt("attempt"))).optional().orElse(null);
            if (claim == null) return;
            try {
                settle(claim);
            } catch (IOException | IllegalArgumentException | DataAccessException failure) {
                boolean storageFailure = !(failure instanceof DataAccessException);
                if (storageFailure) failures.increment();
                int minutes = Math.min(60, 1 << Math.clamp(claim.attempt() - 1, 0, 10));
                owned("ReleaseChannelMediaPendingObject", claim)
                        .param("backoff", minutes + " minutes")
                        .param("last_error", storageFailure ? "storage deletion failed" : "database operation failed").update();
                LOG.warn("Channel media cleanup deferred for message {} ({})",
                        claim.message(), failure.getClass().getSimpleName());
            }
        }
    }

    private void settle(Claim claim) throws IOException, InterruptedException {
        boolean linked = jdbc.sql(SQL.statement("ChannelMediaObjectIsReferenced"))
                .param("chat_message_id", claim.message()).param("workspace_id", claim.workspace())
                .param("storage_url", claim.url()).query(Boolean.class).single();
        if (linked) {
            if (claim.tombstone()) {
                tombstoneReferenced.increment();
                LOG.error("Keeping referenced channel media on a tombstone pass for message {}", claim.message());
            }
            if (owned("DeleteChannelMediaPendingObject", claim).update() == 1) referenced.increment();
            return;
        }
        if (!claim.key().startsWith(ObjectStorage.workspacePrefix(claim.workspace()))) {
            throw new IOException("Unexpected workspace media prefix");
        }
        TimedObjectDeletion.delete(storage, claim.key(), false);
        // An abandoned PUT can finish after the first successful DELETE. Recheck the reference on every pass.
        int pass = claim.tombstone() ? claim.pass() + 1 : 0;
        if (pass >= RETRIES.size()) {
            owned("DeleteChannelMediaPendingObject", claim).update();
            return;
        }
        int marked = owned("TombstoneChannelMediaPendingObject", claim)
                .param("redelete_delay", RETRIES.get(pass)).param("tombstone_pass", pass).update();
        if (marked == 1 && !claim.tombstone()) deleted.increment();
    }

    private JdbcClient.StatementSpec owned(String statement, Claim claim) {
        return jdbc.sql(SQL.statement(statement)).param("storage_key", claim.key())
                .param("workspace_id", claim.workspace()).param("lease_token", claim.token());
    }
}
