package ai.multica.server.daemon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import ai.multica.server.IsolatedTestSchema;
import ai.multica.server.daemon.DaemonModels.RuntimeLease;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=heartbeat-test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class RuntimeHeartbeatsDatabaseTest {
    @Autowired JdbcConnectionDetails database;
    private final UUID workspace = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final List<Object> events = new CopyOnWriteArrayList<>();
    private final DaemonWebSocketHub hub = mock(DaemonWebSocketHub.class);
    private IsolatedTestSchema schema;
    private JdbcTemplate db;
    private RuntimeHeartbeats beats;

    @BeforeEach
    void prepare() {
        schema = new IsolatedTestSchema(database, "agent_runtime");
        db = schema.db;
        beats = new RuntimeHeartbeats(schema.client, events::add, hub, true);
        beats.start();
    }

    @AfterEach
    void close() {
        if (schema != null) schema.close();
    }

    private UUID runtime(String status, int age) {
        var id = UUID.randomUUID();
        db.update("""
                INSERT INTO agent_runtime (id,workspace_id,owner_id,provider,runtime_mode,name,status,last_seen_at,updated_at)
                VALUES (?,?,?,'codex','local',?,?,now()-make_interval(secs=>?),now()-interval '1 day')
                """, id, workspace, owner, "fixture-" + id, status, age);
        return id;
    }

    private boolean fresh(UUID id) {
        return db.queryForObject("""
                SELECT status='online' AND last_seen_at>now()-interval '1 minute' FROM agent_runtime WHERE id=?
                """, Boolean.class, id);
    }

    @Test
    void parallelReceiptsUseOneUpdatePerRuntimeAndShutdownDrainsLateReceipts() throws Exception {
        var first = runtime("online", 300);
        var second = runtime("online", 360);
        var late = runtime("online", 300);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var requests = new ArrayList<java.util.concurrent.Future<Boolean>>();
            for (int i = 0; i < 100; i++) {
                UUID id = i % 2 == 0 ? first : second;
                requests.add(pool.submit(() -> beats.record(id, workspace, true)));
            }
            for (var attempt : requests) assertThat(attempt.get()).isTrue();
        }
        assertThat(beats.pendingCount()).isEqualTo(2);
        assertThat(fresh(first)).isFalse();
        beats.flush();
        assertThat(beats.pendingCount()).isZero();
        assertThat(fresh(first) && fresh(second)).isTrue();
        assertThat(db.queryForObject("SELECT bool_and(updated_at<now()-interval '1 hour') FROM agent_runtime", Boolean.class)).isTrue();
        assertThat(beats.record(late, workspace, true)).isTrue();
        beats.stop();
        assertThat(fresh(late)).isTrue();
        var after = runtime("online", 300);
        assertThat(beats.record(after, workspace, true)).isTrue();
        assertThat(fresh(after)).isTrue();
        assertThat(events).isEmpty();
    }

    @Test
    void recoversOnlySweeperRacesAndNotifiesGoneForDeletedRuntimes() {
        var explicit = runtime("offline", 1);
        var stale = runtime("offline", 400);
        var missing = UUID.randomUUID();
        var unknown = runtime("offline", 1);
        db.update("UPDATE agent_runtime SET last_seen_at=NULL WHERE id=?", unknown);
        for (var id : List.of(explicit, stale, missing, unknown)) beats.record(id, workspace, true);
        beats.flush();
        assertThat(fresh(stale)).isTrue();
        assertThat(fresh(explicit)).isFalse();
        assertThat(db.queryForObject("SELECT status FROM agent_runtime WHERE id=?", String.class, unknown)).isEqualTo("offline");
        assertThat(events).containsExactly(new WorkspaceEvent("daemon:register", workspace, "system", null,
                Map.of("action", "heartbeat_recovery"), null));
        verify(hub).notifyRuntimeGone(missing);
        verifyNoMoreInteractions(hub);
        assertThat(beats.pendingCount()).isZero();
    }

    @Test
    void failedBatchRetainsReceiptsWithoutReportingGone() {
        var first = runtime("online", 200);
        var second = runtime("online", 240);
        db.execute("""
                CREATE FUNCTION interrupt_heartbeat() RETURNS trigger AS $body$
                BEGIN RAISE EXCEPTION 'test failure'; END $body$ LANGUAGE plpgsql
                """);
        db.execute("CREATE TRIGGER heartbeat_failure BEFORE UPDATE ON agent_runtime FOR EACH STATEMENT EXECUTE FUNCTION interrupt_heartbeat()");
        beats.record(first, workspace, true);
        beats.flush();
        assertThat(beats.pendingCount()).isOne();
        assertThat(fresh(first)).isFalse();
        verifyNoMoreInteractions(hub);
        db.execute("DROP TRIGGER heartbeat_failure ON agent_runtime");
        beats.record(second, workspace, true);
        beats.flush();
        assertThat(fresh(first) && fresh(second)).isTrue();
        assertThat(beats.pendingCount()).isZero();
    }

    @Test
    void immediateRecoveryPublishesOnceAndComparisonModeWritesWithoutAWorker() {
        var id = runtime("offline", 1);
        assertThat(beats.record(id, workspace, false)).isTrue();
        assertThat(beats.record(id, workspace, false)).isTrue();
        assertThat(fresh(id)).isTrue();
        assertThat(events).hasSize(1);
        assertThat(beats.pendingCount()).isZero();
        var comparison = new RuntimeHeartbeats(schema.client, events::add, hub, false);
        comparison.start();
        var next = runtime("online", 200);
        assertThat(comparison.record(next, workspace, true)).isTrue();
        assertThat(fresh(next)).isTrue();
        assertThat(comparison.record(UUID.randomUUID(), workspace, true)).isFalse();
    }

    @Test
    void socketAdvancesTheLeaseOnlyWhenItSchedulesADatabaseReceipt() {
        var stores = mock(RuntimeRedisStores.class);
        var id = runtime("online", 1);
        when(stores.recordHeartbeat(id)).thenReturn(true, true, false);
        var service = new DaemonLifecycleAndWorkspaceService(schema.client,
                ai.multica.server.DatabaseReads.primaryOnly(schema.client), schema.transactions.getTransactionManager(),
                events::add, null, stores, beats, hub, new ObjectMapper(), new MockEnvironment());
        var observed = new ArrayList<Instant>();
        var current = new RuntimeLease(id, workspace, "daemon", owner, "online", Instant.now());
        var old = new RuntimeLease(id, workspace, "daemon", owner, "online", Instant.now().minusSeconds(100));
        assertThat(service.processWsHeartbeat(id, current, true, false, observed::add).status()).isEqualTo("ok");
        assertThat(observed).isEmpty();
        assertThat(beats.pendingCount()).isZero();
        service.processWsHeartbeat(id, old, true, false, observed::add);
        assertThat(observed).hasSize(1);
        beats.flush();
        service.processWsHeartbeat(id, current, true, false, observed::add);
        assertThat(observed).hasSize(2);
        assertThat(beats.pendingCount()).isOne();
    }
}
