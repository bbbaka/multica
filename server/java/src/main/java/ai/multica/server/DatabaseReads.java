package ai.multica.server;

import ai.multica.server.workers.ReplicaJob;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PreDestroy;
import java.net.SocketException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.function.LongSupplier;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Only explicitly eventual, side-effect-free reads can run on the optional PostgreSQL replica. */
@Component
public final class DatabaseReads implements AutoCloseable {
    public enum Business {
        DAEMON_WORKSPACES, GITHUB_PR_REFRESH, INBOX_LIST, DELEGATED_FAILURE_RECOVERY, ISSUE_TASK_RUNS,
        AGENT_TASKS, AGENT_TASK_USAGE, CHAT_SESSION_LIST, ISSUE_LIST, ISSUE_TABLE_FACETS, ISSUE_SEARCH,
        ARCHIVED_INBOX_PAGE, TASK_SUPPLEMENT_METADATA, ISSUE_COMMENT_ROOTS, ISSUE_COMMENT_LIST,
        TASK_MESSAGES, ISSUE_BLOCKERS, INBOX_UNREAD_SUMMARY, WORKING_AGENTS, WAKEUP_DUE_SCAN,
        GITHUB_PR_CHECKS_SWEEP, ISSUE_NOTIFY_SWEEP
    }

    public record Route(String business, String role, String reason) {}
    private record Trial(long generation, boolean probe) {}
    private static final Logger LOG = LoggerFactory.getLogger(DatabaseReads.class);
    private static final long COOLDOWN = Duration.ofSeconds(2).toNanos();
    private final Map<Route, LongAdder> counts = new ConcurrentHashMap<>();
    private final Map<String, HikariDataSource> pools = new LinkedHashMap<>();
    private final JdbcClient primary;
    private final JdbcClient replica;
    private final DataSource primarySource;
    private final HikariDataSource replicaSource;
    private final LongSupplier clock;
    private long generation;
    private long retryAt;
    private boolean open;
    private boolean probing;

    @Autowired
    DatabaseReads(JdbcClient primary, DataSource source, Environment environment) {
        this(primary, source, replica(environment), System::nanoTime);
    }

    DatabaseReads(JdbcClient primary, DataSource source, HikariDataSource replica, LongSupplier clock) {
        this.primary = primary;
        this.primarySource = source;
        this.replicaSource = replica;
        this.replica = replica == null ? null : JdbcClient.create(replica);
        this.clock = clock;
        if (source instanceof HikariDataSource pool) pools.put("primary", pool);
        if (replica != null) pools.put("replica", replica);
    }

    public static DatabaseReads primaryOnly(JdbcClient primary) {
        return new DatabaseReads(primary, null, null, System::nanoTime);
    }

    private static HikariDataSource replica(Environment env) {
        String raw = env.getProperty("DATABASE_REPLICA_URL", "").strip();
        if (raw.isEmpty()) return null;
        try {
            return new Database(raw).pool(env, true);
        } catch (IllegalArgumentException | ArithmeticException invalid) {
            LOG.warn("Database replica configuration is invalid. Using the primary for reads.");
            return null;
        }
    }

    public Map<String, HikariDataSource> pools() {
        return Map.copyOf(pools);
    }

    public Map<Route, Long> routes() {
        Map<Route, Long> snapshot = new LinkedHashMap<>();
        counts.forEach((route, count) -> snapshot.put(route, count.sum()));
        return snapshot;
    }

    @Bean
    ReplicaJob databasePoolStats() {
        var interval = Duration.ofSeconds(15);
        return new ReplicaJob("database-pool-stats", interval, interval, Duration.ofSeconds(5),
                () -> pools.forEach(PoolActivity::report));
    }

    @Override
    @PreDestroy
    public void close() {
        if (replicaSource != null) replicaSource.close();
    }

    public <T> T read(Business business, Function<JdbcClient, T> query) {
        return select(business, db -> query.apply(db == primarySource ? primary : replica));
    }

    /** A null business means the transaction must run on the primary. */
    public <T> T transaction(Business business, int timeoutSeconds, Function<JdbcClient, T> query) {
        return transaction(business, timeoutSeconds, TransactionDefinition.ISOLATION_DEFAULT, query);
    }

    public <T> T snapshot(Business business, int timeoutSeconds, Function<JdbcClient, T> query) {
        return transaction(business, timeoutSeconds, TransactionDefinition.ISOLATION_REPEATABLE_READ, query);
    }

    private <T> T transaction(Business business, int timeoutSeconds, int isolation, Function<JdbcClient, T> query) {
        Function<DataSource, T> run = source -> {
            var transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
            transaction.setReadOnly(true);
            transaction.setTimeout(timeoutSeconds);
            transaction.setIsolationLevel(isolation);
            return transaction.execute(ignored -> query.apply(source == primarySource ? primary : replica));
        };
        return business == null ? run.apply(primarySource) : select(business, run);
    }

    private <T> T select(Business business, Function<DataSource, T> query) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            record(business, "primary", "strong_consistency");
            return query.apply(primarySource);
        }
        if (replica == null) {
            record(business, "primary", "replica_disabled");
            return query.apply(primarySource);
        }
        Trial trial = allow();
        if (trial == null) {
            record(business, "primary", "circuit_open");
            return query.apply(primarySource);
        }
        record(business, "replica", "replica_selected");
        try {
            T result = query.apply(replicaSource);
            succeeded(trial);
            return result;
        } catch (RuntimeException failure) {
            String reason = Thread.currentThread().isInterrupted() ? null : fallback(failure);
            if (reason == null) {
                if (trial.probe()) {
                    if (postgresResponded(failure)) succeeded(trial);
                    else failed(trial);
                }
                throw failure;
            }
            if ("recovery_conflict".equals(reason)) succeeded(trial);
            else failed(trial);
            record(business, "primary", reason);
            return query.apply(primarySource);
        } finally {
            release(trial);
        }
    }

    private void record(Business business, String role, String reason) {
        var route = new Route(business.name().toLowerCase(Locale.ROOT), role, reason);
        counts.computeIfAbsent(route, ignored -> new LongAdder()).increment();
    }

    private static boolean postgresResponded(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sql && sql.getSQLState() != null) return true;
        }
        return false;
    }

    private static String fallback(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof CannotGetJdbcConnectionException || cause instanceof SQLTransientConnectionException
                    || cause instanceof SocketException) return "connection_failed";
            if (cause instanceof SQLException sql) {
                String state = sql.getSQLState();
                if ("40001".equals(state)) return "recovery_conflict";
                if (state != null && (state.startsWith("08") || state.equals("57P01")
                        || state.equals("57P02") || state.equals("57P03"))) return "connection_failed";
            }
        }
        return null;
    }

    private synchronized Trial allow() {
        if (!open) return new Trial(generation, false);
        if (probing || clock.getAsLong() - retryAt < 0) return null;
        probing = true;
        return new Trial(generation, true);
    }

    private synchronized void succeeded(Trial trial) {
        if (!trial.probe() || generation != trial.generation()) return;
        generation++;
        open = false;
        probing = false;
    }

    private synchronized void failed(Trial trial) {
        if (generation != trial.generation()) return;
        generation++;
        open = true;
        probing = false;
        retryAt = clock.getAsLong() + COOLDOWN;
    }

    private synchronized void release(Trial trial) {
        if (trial.probe() && generation == trial.generation()) probing = false;
    }
}
