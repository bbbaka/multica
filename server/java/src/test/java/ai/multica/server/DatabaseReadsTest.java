package ai.multica.server;

import static ai.multica.server.DatabaseReads.Business.ISSUE_LIST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.env.MockEnvironment;

class DatabaseReadsTest {
    private final MockEnvironment env = new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true");

    @Test
    void goPoolParametersAreConsumedBeforeOpeningJdbcConnections() {
        var primary = new Database("postgres://db/app?pool_max_conns=6&pool_min_conns=4&pool_max_conn_lifetime=20m"
                + "&sslmode=require&user=test&password=example");
        assertThat(primary.getJdbcUrl()).isEqualTo("jdbc:postgresql://db/app?sslmode=require");
        assertThat(primary.getUsername()).isEqualTo("test");
        assertThat(primary.getPassword()).isEqualTo("example");
        env.withProperty("DATABASE_MAX_CONNS", "3").withProperty("DATABASE_MIN_CONNS", "0");
        try (var pool = primary.pool(env, false)) {
            assertThat(pool.getMaximumPoolSize()).isEqualTo(3);
            assertThat(pool.getMinimumIdle()).isEqualTo(3);
            assertThat(pool.getMaxLifetime()).isEqualTo(Duration.ofMinutes(20).toMillis());
        }
        var defaults = new Database("postgres://db/app");
        try (var primaryPool = defaults.pool(new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true"), false);
                var replica = defaults.pool(env, true)) {
            assertThat(primaryPool.getMaximumPoolSize()).isEqualTo(25);
            assertThat(primaryPool.getMinimumIdle()).isEqualTo(5);
            assertThat(replica.getMaximumPoolSize()).isEqualTo(10);
            assertThat(replica.getMinimumIdle()).isZero();
            assertThat(replica.getMaxLifetime()).isEqualTo(Duration.ofMinutes(5).toMillis());
        }
    }

    @Test
    void malformedReplicaConfigurationLeavesThePrimaryAvailable() {
        try (var source = new HikariDataSource()) {
            var client = JdbcClient.create(source);
            env.withProperty("DATABASE_REPLICA_URL", "not a database URL");
            try (var reads = new DatabaseReads(client, source, env)) {
                assertThat(reads.pools()).containsOnlyKeys("primary");
                JdbcClient chosen = reads.read(ISSUE_LIST, db -> db);
                assertThat(chosen).isSameAs(client);
                assertThat(reads.routes()).containsEntry(route("primary", "replica_disabled"), 1L);
            }
        }
    }

    private static DatabaseReads.Route route(String role, String reason) {
        return new DatabaseReads.Route("issue_list", role, reason);
    }

    private static RuntimeException failure(String state) {
        return new DataAccessResourceFailureException("fixture", new SQLException("fixture", state));
    }

    @Test
    void theCircuitPermitsOneProbeAndIgnoresLateFailuresFromThePreviousGeneration() throws Exception {
        var time = new AtomicLong();
        try (var source = new HikariDataSource();
                var replica = new HikariDataSource();
                var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var primary = JdbcClient.create(source);
            var reads = new DatabaseReads(primary, source, replica, time::get);
            var started = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var previous = threads.submit(() -> reads.read(ISSUE_LIST, client -> {
                if (client == primary) return "primary";
                started.countDown();
                waitFor(release);
                throw failure("08006");
            }));
            waitFor(started);
            try {
                String first = reads.read(ISSUE_LIST, client -> {
                    if (client == primary) return "primary";
                    throw failure("57P01");
                });
                assertThat(first).isEqualTo("primary");
                JdbcClient before = reads.read(ISSUE_LIST, db -> db);
                assertThat(before).isSameAs(primary);
                time.addAndGet(Duration.ofSeconds(2).toNanos());
                JdbcClient probe = reads.read(ISSUE_LIST, client -> {
                    JdbcClient competing = reads.read(ISSUE_LIST, db -> db);
                    assertThat(competing).isSameAs(primary);
                    return client;
                });
                assertThat(probe).isNotSameAs(primary);
            } finally {
                release.countDown();
            }
            assertThat(previous.get()).isEqualTo("primary");
            JdbcClient after = reads.read(ISSUE_LIST, db -> db);
            assertThat(after).isNotSameAs(primary);
            assertThat(reads.routes()).containsEntry(route("primary", "circuit_open"), 2L)
                    .containsEntry(route("primary", "connection_failed"), 2L);
            JdbcClient recovered = reads.read(ISSUE_LIST, client -> {
                if (client == primary) return client;
                throw failure("40001");
            });
            assertThat(recovered).isSameAs(primary);
            assertThat(reads.routes()).containsEntry(route("primary", "recovery_conflict"), 1L);
            assertThatThrownBy(() -> reads.read(ISSUE_LIST, client -> {
                assertThat(client).isNotSameAs(primary);
                throw failure("42601");
            })).isInstanceOf(DataAccessResourceFailureException.class);
        }
    }

    private static void waitFor(CountDownLatch latch) {
        try {
            if (!latch.await(30, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("Missing synchronization");
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new AssertionError(stopped);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
    void readOnlyPostgresReceivesEventualReadsWhileTransactionsAndWritableEndpointsStayOnPrimary() {
        String main = System.getenv("MULTICA_TEST_DATABASE_URL");
        String secondary = System.getenv().getOrDefault("MULTICA_TEST_REPLICA_DATABASE_URL", main);
        try (var a = new IsolatedTestSchema(new Database(main));
                var b = new IsolatedTestSchema(new Database(secondary))) {
            a.db.execute("CREATE TABLE marker(value text)");
            a.db.update("INSERT INTO marker VALUES ('primary')");
            b.db.execute("CREATE TABLE marker(value text)");
            b.db.update("INSERT INTO marker VALUES ('replica')");
            String schema = b.db.queryForObject("SELECT current_schema()", String.class);
            String url = secondary + (secondary.contains("?") ? "&" : "?") + "currentSchema=" + schema;
            env.withProperty("DATABASE_REPLICA_URL", url + "&options=-c%20default_transaction_read_only%3Don");
            try (var reads = new DatabaseReads(a.client, a.db.getDataSource(), env)) {
                String eventual = reads.read(ISSUE_LIST, DatabaseReadsTest::marker);
                assertThat(eventual).isEqualTo("replica");
                String snapshot = reads.snapshot(ISSUE_LIST, 8, DatabaseReadsTest::marker);
                assertThat(snapshot).isEqualTo("replica");
                String transactional = a.transactions.execute(status -> reads.read(ISSUE_LIST, DatabaseReadsTest::marker));
                assertThat(transactional).isEqualTo("primary");
                assertThatThrownBy(() -> JdbcClient.create(reads.pools().get("replica"))
                        .sql("UPDATE marker SET value='unexpected'").update()).isInstanceOf(DataAccessException.class);
                assertThat(marker(b.client)).isEqualTo("replica");
            }
            env.withProperty("DATABASE_REPLICA_URL", url);
            try (var reads = new DatabaseReads(a.client, a.db.getDataSource(), env)) {
                String fallback = reads.read(ISSUE_LIST, DatabaseReadsTest::marker);
                assertThat(fallback).isEqualTo("primary");
                assertThat(reads.routes()).containsEntry(route("primary", "connection_failed"), 1L);
            }
        }
    }

    private static String marker(JdbcClient client) {
        return client.sql("SELECT value FROM marker").query(String.class).single();
    }
}
