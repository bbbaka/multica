package ai.multica.server.workspaces;

import ai.multica.server.cloud.SeatCapacityException;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.stereotype.Component;

/** Share the Go seat-capacity advisory lock. Each statement commits on the same session as the lock. */
@Component
final class WorkspaceSeatLocks {
    private static final Duration WAIT = Duration.ofSeconds(30);
    private final DataSource pool;
    private final Semaphore slots;
    private final ConcurrentHashMap<UUID, Gate> gates = new ConcurrentHashMap<>();

    private static final class Gate {
        final Semaphore owner = new Semaphore(1, true);
        int references;
    }

    WorkspaceSeatLocks(DataSource pool) {
        this.pool = pool;
        int size = pool instanceof HikariDataSource hikari ? hikari.getMaximumPoolSize() : 4;
        this.slots = new Semaphore(Math.clamp(size / 4, 1, 4), true);
    }

    static long key(UUID id) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update("multica-seat-capacity:".getBytes(StandardCharsets.UTF_8));
            byte[] uuid = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array();
            return ByteBuffer.wrap(digest.digest(uuid)).getLong();
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    <T> T locked(UUID workspace, Function<JdbcClient, T> operation) {
        return locked(workspace, WAIT, operation);
    }

    <T> T locked(UUID workspace, Duration timeout, Function<JdbcClient, T> operation) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Gate gate = gates.compute(workspace, (id, existing) -> {
            Gate g = existing == null ? new Gate() : existing;
            g.references++;
            return g;
        });
        try {
            acquire(gate.owner, deadline);
            try {
                acquire(slots, deadline);
                try {
                    return run(key(workspace), deadline, operation);
                } finally {
                    slots.release();
                }
            } finally {
                gate.owner.release();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw SeatCapacityException.unavailable("Workspace capacity lock interrupted", interrupted);
        } catch (SQLException error) {
            throw SeatCapacityException.unavailable("Workspace capacity lock unavailable", error);
        } finally {
            gates.compute(workspace, (id, current) -> --gate.references == 0 ? null : gate);
        }
    }

    private static void acquire(Semaphore gate, long deadline) throws InterruptedException {
        if (!gate.tryAcquire(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
            throw SeatCapacityException.unavailable("Workspace capacity lock timed out", null);
        }
    }

    private <T> T run(long key, long deadline, Function<JdbcClient, T> operation) throws SQLException, InterruptedException {
        while (System.nanoTime() < deadline) {
            // A waiter returns the connection before pausing. Never join a caller's transaction:
            // the outbox intent must be visible before the remote request starts.
            try (Connection connection = pool.getConnection()) {
                if (!connection.getAutoCommit()) connection.setAutoCommit(true);
                boolean acquired;
                try {
                    acquired = query(connection, "SELECT pg_try_advisory_lock(?)", key);
                } catch (SQLException ambiguous) {
                    discard(connection);
                    throw ambiguous;
                }
                if (acquired) {
                    try {
                        return operation.apply(JdbcClient.create(new SingleConnectionDataSource(connection, true)));
                    } finally {
                        unlock(connection, key);
                    }
                }
            }
            long remaining = deadline - System.nanoTime();
            if (remaining > 0) TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(25)));
        }
        throw SeatCapacityException.unavailable("Workspace capacity lock timed out", null);
    }

    private static boolean query(Connection connection, String sql, long key) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(3);
            statement.setLong(1, key);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new SQLException("Missing capacity lock result");
                return result.getBoolean(1);
            }
        }
    }

    private void unlock(Connection connection, long key) throws SQLException {
        boolean interrupted = false;
        try {
            try {
                Thread.sleep(75);
            } catch (InterruptedException stopped) {
                interrupted = true;
            }
            if (!query(connection, "SELECT pg_advisory_unlock(?)", key)) discard(connection);
        } catch (SQLException failed) {
            discard(connection);
            throw failed;
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void discard(Connection connection) throws SQLException {
        // A pooled session with an unknown lock state must not return to another request.
        if (pool instanceof HikariDataSource hikari) hikari.evictConnection(connection);
        else connection.abort(Runnable::run);
    }
}
