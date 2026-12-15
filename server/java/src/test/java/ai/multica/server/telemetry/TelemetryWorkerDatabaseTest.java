package ai.multica.server.telemetry;

import static ai.multica.server.telemetry.TelemetryWorker.Delivery.ACCEPTED;
import static ai.multica.server.telemetry.TelemetryWorker.Delivery.RETRY;
import static ai.multica.server.telemetry.TelemetryWorker.Delivery.STOP_FOR_DAY;
import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.IsolatedTestSchema;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.env.MockEnvironment;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "DO_NOT_TRACK=1"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class TelemetryWorkerDatabaseTest {
    private static final Instant NOW = Instant.parse("2026-04-17T21:00:01.123456Z");
    private static final LocalDate DAY = LocalDate.parse("2026-04-17");
    private static final UUID ID = UUID.fromString("a0b0c0d0-1111-4222-8333-444455556666");
    @Autowired JdbcConnectionDetails database;
    @Autowired ObjectMapper json;
    private IsolatedTestSchema schema;
    private JdbcTemplate db;
    private DriverManagerDataSource sessions;

    @BeforeEach
    void setup() {
        schema = new IsolatedTestSchema(database, "instance_telemetry_state", "workspace", "member", "agent",
                "agent_runtime", "agent_task_queue", "client_usage_daily", "member_delegation_day");
        db = schema.db;
        sessions = (DriverManagerDataSource) db.getDataSource();
        db.update("INSERT INTO instance_telemetry_state(instance_id) VALUES (?)", ID);
    }

    @AfterEach
    void cleanup() {
        if (schema != null) schema.close();
    }

    @Test
    void countsUseRollingTaskWindowsButOnlyCompleteUtcDaysAndCurrentMembers() throws Exception {
        var workspace = UUID.randomUUID();
        var member = UUID.randomUUID();
        var second = UUID.randomUUID();
        var agent = UUID.randomUUID();
        db.update("INSERT INTO workspace(id,name,slug) VALUES (?, 'private workspace', ?)", workspace, workspace.toString());
        db.update("INSERT INTO member(workspace_id,user_id,role) VALUES (?,?,'member'),(?,?,'owner')",
                workspace, member, workspace, second);
        db.update("""
                INSERT INTO agent(id, workspace_id, name, runtime_mode, archived_at)
                VALUES (?,?,'private agent','local',NULL),(gen_random_uuid(),?,'archived','local',now())
                """, agent, workspace, workspace);
        db.update("""
                INSERT INTO agent_runtime(workspace_id,name,runtime_mode,provider,daemon_id,last_seen_at)
                VALUES (?,'private runtime','local','example','daemon',?),(?,'old','local','example','old',?)
                """, workspace, Timestamp.from(NOW.minusSeconds(86_400)), workspace, Timestamp.from(NOW));
        for (String status : List.of("completed", "failed", "cancelled")) {
            for (long age : List.of(0L, 1L, 86_400L, 86_401L)) {
                Timestamp timestamp = Timestamp.from(NOW.minusSeconds(age));
                db.update("""
                        INSERT INTO agent_task_queue(agent_id,status,started_at,completed_at)
                        VALUES (?,?,?,?)
                        """, agent, status, timestamp, timestamp);
            }
        }
        for (int ago : List.of(1, 2, 7)) visit(member, ago);
        visit(second, 28);
        visit(UUID.randomUUID(), 1);
        db.update("""
                INSERT INTO member_delegation_day(user_id,activity_date) VALUES (?,?),(?,?),(?,?),(?,?)
                """,
                member, DAY, second, DAY.minusDays(7), member, DAY.minusDays(29), UUID.randomUUID(), DAY.minusDays(1));
        List<byte[]> sent = new ArrayList<>();
        var worker = new TelemetryWorker(sessions, "1.2.3", body -> { sent.add(body); return ACCEPTED; });
        assertThat(worker.runOnce(NOW)).isEqualTo(TelemetryWorker.scheduledAt(ID, DAY.plusDays(1)));
        assertThat(sent).hasSize(1);
        var snapshot = json.readTree(sent.getFirst());
        assertThat(snapshot.size()).isEqualTo(5);
        assertThat(snapshot.required("instance_id").asText()).isEqualTo(ID.toString());
        assertThat(snapshot.required("event_name").asText()).isEqualTo("instance_daily_snapshot");
        assertThat(snapshot.required("schema_version").asInt()).isEqualTo(2);
        assertThat(snapshot.required("occurred_at").asText()).isEqualTo("2026-04-17T21:00:01Z");
        assertThat(snapshot.required("payload")).isEqualTo(json.readTree("""
                {"server_version":"v1.2.3","workspace_count_bucket":"1","human_member_count_bucket":"2-5",
                 "agent_count_bucket":"1","active_daemon_count_24h_bucket":"1","tasks_started_24h":6,
                 "tasks_completed_24h":2,"tasks_failed_24h":2,"tasks_cancelled_24h":2,
                 "visiting_member_count_1d_bucket":"1","visiting_member_count_7d_bucket":"1",
                 "visiting_member_count_28d_bucket":"2-5","delegating_member_count_1d_bucket":"0",
                 "delegating_member_count_7d_bucket":"1","delegating_member_count_28d_bucket":"1"}
                """));
        assertThat(snapshot.toString()).doesNotContain(member.toString(), workspace.toString(), agent.toString(), "private");
    }

    private void visit(UUID member, int ago) {
        db.update("""
                INSERT INTO client_usage_daily(user_id,client_type,install_id,activity_date,client_version,os,
                                               first_active_at,last_active_at)
                VALUES (?,'web',gen_random_uuid(),?,'test','test',now(),now())
                """, member, DAY.minusDays(ago));
    }

    @Test
    void waitingFollowerCannotSendAndAnotherProcessCanResumeTheCommittedBody() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        List<byte[]> sent = new ArrayList<>();
        var leader = new TelemetryWorker(sessions, "1.2.3", body -> {
            sent.add(body);
            entered.countDown();
            if (!release.await(30, TimeUnit.SECONDS)) throw new AssertionError("Leader was not released");
            return RETRY;
        });
        var follower = new TelemetryWorker(sessions, "9.9.9", body -> { sent.add(body); return ACCEPTED; });
        Instant retry;
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var attempt = pool.submit(() -> leader.runOnce(NOW));
            try {
                assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();
                assertThat(pending()).isEqualTo(sent.getFirst());
                assertThat(follower.runOnce(NOW)).isEqualTo(NOW.plusSeconds(60));
                assertThat(sent).hasSize(1);
            } finally {
                release.countDown();
            }
            retry = attempt.get();
        }
        assertThat(retry).isEqualTo(NOW.plus(TelemetryWorker.backoff(ID, DAY, 1)));
        assertThat(follower.runOnce(NOW.plusSeconds(1))).isCloseTo(retry,
                org.assertj.core.api.Assertions.within(1, java.time.temporal.ChronoUnit.MICROS));
        assertThat(sent).hasSize(1);
        db.update("INSERT INTO workspace(name,slug) VALUES ('new','new')");
        var tomorrow = TelemetryWorker.scheduledAt(ID, DAY.plusDays(1));
        assertThat(follower.runOnce(retry.plusSeconds(1))).isEqualTo(tomorrow);
        assertThat(follower.runOnce(retry.plusSeconds(2))).isEqualTo(tomorrow);
        assertThat(sent).hasSize(2);
        assertThat(sent.getLast()).isEqualTo(sent.getFirst());
        assertThat(pending()).isNull();
        assertThat(db.queryForObject("SELECT last_successful_day FROM instance_telemetry_state", LocalDate.class))
                .isEqualTo(DAY);
    }

    @Test
    void staleOrInvalidPendingSnapshotsAreNeverReplayed() throws Exception {
        List<byte[]> sent = new ArrayList<>();
        var worker = new TelemetryWorker(sessions, "dev", body -> { sent.add(body); return STOP_FOR_DAY; });
        db.update("UPDATE instance_telemetry_state SET pending_day=?, pending_body=?, next_attempt_at=now()",
                DAY.minusDays(1), new byte[] {1});
        var due = TelemetryWorker.scheduledAt(ID, DAY);
        assertThat(worker.runOnce(due.minusSeconds(1))).isEqualTo(due);
        assertThat(pending()).isNull();
        for (var invalid : List.of(new byte[0], new byte[InstanceSnapshot.MAX_BYTES + 1])) {
            db.update("UPDATE instance_telemetry_state SET pending_day=?, pending_body=?, next_attempt_at=?",
                    DAY, invalid, Timestamp.from(NOW.plusSeconds(20)));
            assertThat(worker.runOnce(NOW)).isEqualTo(NOW.plus(Duration.ofHours(1)));
            assertThat(pending()).isNull();
        }
        assertThat(sent).isEmpty();
        var tomorrow = TelemetryWorker.scheduledAt(ID, DAY.plusDays(1));
        assertThat(worker.runOnce(NOW)).isEqualTo(tomorrow);
        worker.runOnce(NOW.plusSeconds(10));
        assertThat(sent).hasSize(1);
        worker.runOnce(tomorrow.plusSeconds(1));
        assertThat(sent).hasSize(2);
        assertThat(sent.getFirst()).isNotEqualTo(sent.getLast());
    }

    @Test
    void optOutAndComparisonRolesDoNotWriteAndAnUnavailableLedgerCannotAbortTheAction() {
        var user = UUID.randomUUID();
        var env = new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true").withProperty("DO_NOT_TRACK", " True ");
        new MemberDelegations(schema.client, schema.transactions.getTransactionManager(), env).record(user, NOW);
        new MemberDelegations(schema.client, schema.transactions.getTransactionManager(), new MockEnvironment()).record(user, NOW);
        assertThat(db.queryForObject("SELECT count(*) FROM member_delegation_day WHERE user_id=?", Integer.class, user))
                .isZero();
        env.withProperty("DO_NOT_TRACK", "0");
        var enabled = new MemberDelegations(schema.client, schema.transactions.getTransactionManager(), env);
        schema.transactions.executeWithoutResult(tx -> {
            enabled.record(user, NOW);
            tx.setRollbackOnly();
        });
        assertThat(db.queryForObject("SELECT count(*) FROM member_delegation_day WHERE user_id=?", Integer.class, user))
                .isZero();
        try (var unavailable = new IsolatedTestSchema(database, "workspace")) {
            var ledger = new MemberDelegations(unavailable.client, unavailable.transactions.getTransactionManager(), env);
            unavailable.transactions.executeWithoutResult(tx -> {
                unavailable.db.update("INSERT INTO workspace(name,slug) VALUES ('initial','action')");
                ledger.record(user, NOW);
                unavailable.db.update("UPDATE workspace SET name='committed' WHERE slug='action'");
            });
            assertThat(unavailable.db.queryForObject("SELECT name FROM workspace WHERE slug='action'", String.class))
                    .isEqualTo("committed");
        }
    }

    @Test
    void missingAggregateSourceNeverSendsAPartialSnapshot() throws Exception {
        try (var incomplete = new IsolatedTestSchema(database, "instance_telemetry_state")) {
            var worker = new TelemetryWorker((DriverManagerDataSource) incomplete.db.getDataSource(),
                    "dev", body -> { throw new AssertionError("Must not send on collection failure"); });
            assertThat(worker.runOnce(NOW)).isEqualTo(NOW.plus(Duration.ofHours(1)));
            assertThat(incomplete.db.queryForObject("SELECT count(*) FROM instance_telemetry_state WHERE pending_day IS NOT NULL",
                    Integer.class)).isZero();
        }
    }

    private byte[] pending() {
        return db.queryForObject("SELECT pending_body FROM instance_telemetry_state", byte[].class);
    }
}
