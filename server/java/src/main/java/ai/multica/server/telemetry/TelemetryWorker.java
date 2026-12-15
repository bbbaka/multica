package ai.multica.server.telemetry;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;

final class TelemetryWorker {
    private static final Logger LOG = LoggerFactory.getLogger(TelemetryWorker.class);
    private static final long LEADER_KEY = 0x4d554c54454c45L;
    private static final Duration MAX_DELAY = Duration.ofHours(6);
    private static final Duration LEADER_RETRY = Duration.ofMinutes(1);
    private static final Duration COLLECTION_RETRY = Duration.ofHours(1);
    private static final String CLEAR = """
            pending_day=NULL, pending_body=NULL, next_attempt_at=NULL, attempt_count=0, updated_at=now()
            WHERE singleton
            """;
    private final DriverManagerDataSource sessions;
    private final String version;
    private final Sender sender;
    private Instant nextLog = Instant.MIN;

    enum Delivery { ACCEPTED, RETRY, STOP_FOR_DAY }

    interface Sender {
        Delivery send(byte[] body) throws InterruptedException;
    }

    private record State(UUID instance, LocalDate successfulDay, LocalDate pendingDay,
                         byte[] pending, Timestamp retryAt, int attempt) {}

    TelemetryWorker(DriverManagerDataSource sessions, String version, Sender sender) {
        this.sessions = sessions;
        this.version = version;
        this.sender = sender;
    }

    Instant runOnce(Instant now) throws InterruptedException {
        // Closing the physical connection releases the Go-compatible lock even on cancellation.
        // Save the body in autocommit before sending so a new leader can retry it byte-for-byte.
        try (var connection = sessions.getConnection()) {
            var session = new SingleConnectionDataSource(connection, true);
            var db = JdbcClient.create(session);
            if (!db.sql("SELECT pg_try_advisory_lock(?)").param(LEADER_KEY).query(Boolean.class).single()) {
                return now.plus(LEADER_RETRY);
            }
            db.sql("INSERT INTO instance_telemetry_state(singleton) VALUES(true) ON CONFLICT DO NOTHING").update();
            var state = db.sql("""
                    SELECT instance_id, last_successful_day, pending_day, pending_body, next_attempt_at, attempt_count
                      FROM instance_telemetry_state WHERE singleton
                    """).query((rs, i) -> new State(rs.getObject(1, UUID.class), rs.getObject(2, LocalDate.class),
                    rs.getObject(3, LocalDate.class), rs.getBytes(4), rs.getTimestamp(5), rs.getInt(6))).single();
            var today = now.atZone(ZoneOffset.UTC).toLocalDate();
            var tomorrow = scheduledAt(state.instance(), today.plusDays(1));
            boolean done = today.equals(state.successfulDay());
            boolean pending = today.equals(state.pendingDay());
            if (state.pendingDay() != null && (done || !pending)) {
                db.sql("UPDATE instance_telemetry_state SET " + CLEAR).update();
            }
            if (done) return tomorrow;

            byte[] body;
            if (pending) {
                body = state.pending();
                if (body == null || body.length == 0 || body.length > InstanceSnapshot.MAX_BYTES) {
                    db.sql("UPDATE instance_telemetry_state SET " + CLEAR).update();
                    return failure(now, COLLECTION_RETRY);
                }
                if (state.retryAt() != null && now.isBefore(state.retryAt().toInstant())) {
                    return state.retryAt().toInstant();
                }
            } else {
                Instant due = scheduledAt(state.instance(), today);
                if (now.isBefore(due)) return due;
                try {
                    var transaction = new TransactionTemplate(new DataSourceTransactionManager(session));
                    body = transaction.execute(ignored -> InstanceSnapshot.collect(db, state.instance(), now, version));
                } catch (RuntimeException error) {
                    return failure(now, COLLECTION_RETRY);
                }
                db.sql("""
                        UPDATE instance_telemetry_state SET pending_day=?, pending_body=?, next_attempt_at=?,
                               attempt_count=0, updated_at=now() WHERE singleton
                        """).params(today, body, Timestamp.from(now)).update();
            }
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
            var result = sender.send(body);
            if (result == Delivery.ACCEPTED) {
                db.sql("UPDATE instance_telemetry_state SET last_successful_day=?, " + CLEAR).param(today).update();
                return tomorrow;
            }
            int attempt = pending ? Math.incrementExact(state.attempt()) : 1;
            var next = result == Delivery.RETRY ? now.plus(backoff(state.instance(), today, attempt)) : tomorrow;
            db.sql("""
                    UPDATE instance_telemetry_state SET next_attempt_at=?, attempt_count=?, updated_at=now()
                     WHERE singleton
                    """).params(Timestamp.from(next), attempt).update();
            return next;
        } catch (SQLException | RuntimeException error) {
            return failure(now, LEADER_RETRY);
        }
    }

    private Instant failure(Instant now, Duration retry) {
        if (!now.isBefore(nextLog)) {
            LOG.warn("Self-host telemetry attempt failed. Normal server operation continues.");
            nextLog = now.plus(Duration.ofHours(1));
        }
        return now.plus(retry);
    }

    // Keep nanosecond jitter identical across Go and Java leaders during a rolling restart.
    static Instant scheduledAt(UUID instance, LocalDate day) {
        var midnight = day.atStartOfDay(ZoneOffset.UTC).toInstant();
        return midnight.plusNanos(offset(instance, MAX_DELAY.toNanos()));
    }

    static Duration backoff(UUID instance, LocalDate day, int attempt) {
        int n = Math.max(1, attempt);
        if (n >= 10) return MAX_DELAY;
        var base = Duration.ofMinutes(1L << (n - 1));
        long seconds = day.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
        return base.plusNanos(offset(instance, base.toNanos() / 4, seconds, n));
    }

    private static long offset(UUID instance, long limit, long... extra) {
        var seed = ByteBuffer.allocate(16 + extra.length * Long.BYTES);
        seed.putLong(instance.getMostSignificantBits()).putLong(instance.getLeastSignificantBits());
        for (long value : extra) seed.putLong(value);
        try {
            var hash = MessageDigest.getInstance("SHA-256").digest(seed.array());
            return Long.remainderUnsigned(ByteBuffer.wrap(hash).getLong(), limit);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
