package ai.multica.server.workspaces;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import ai.multica.server.IsolatedTestSchema;
import ai.multica.server.storage.LocalObjectStorage;
import ai.multica.server.storage.ObjectStorage;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=workspace-purge-test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class WorkspaceObjectPurgerDatabaseTest {
    @Autowired JdbcConnectionDetails database;
    @TempDir Path files;
    private final UUID workspace = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();
    private final String prefix = ObjectStorage.workspacePrefix(workspace);
    private final String sibling = ObjectStorage.workspacePrefix(other);
    private IsolatedTestSchema schema;
    private JdbcTemplate db;
    private LocalObjectStorage storage;
    private WorkspaceObjectPurger worker;

    @BeforeEach
    void prepare() {
        schema = new IsolatedTestSchema(database, "workspace", "workspace_object_purge", "task_usage_hourly",
                "task_usage_hourly_dirty");
        db = schema.db;
        storage = spy(new LocalObjectStorage(files, ""));
        worker = new WorkspaceObjectPurger(schema.client, schema.transactions.getTransactionManager(), storage);
        db.update("INSERT INTO workspace_object_purge(workspace_id) VALUES (?)", workspace);
    }

    @AfterEach
    void close() {
        if (schema != null) schema.close();
    }

    private void put(String key) throws IOException {
        storage.upload(key, new byte[]{1, 2}, "text/plain", "report.txt");
    }

    private void due() {
        db.update("UPDATE workspace_object_purge SET next_attempt_at=now()-interval '1 minute'");
    }

    private void seedRollups() {
        for (String table : List.of("task_usage_hourly", "task_usage_hourly_dirty")) {
            db.update("INSERT INTO " + table + """
                    (bucket_hour,workspace_id,runtime_id,agent_id,provider,model)
                    SELECT date_trunc('hour', now()),id,gen_random_uuid(),gen_random_uuid(),'fixture','model'
                    FROM (VALUES (?::uuid),(?::uuid)) AS w(id)
                    """, workspace, other);
        }
    }

    @Test
    void laterPassRemovesLateUploadsAndUsageOnlyForTheDeletedWorkspace() throws Exception {
        put(prefix + "nested/old");
        put(sibling + "retain");
        assertThat(worker.purgeNow(workspace)).isTrue();
        assertThat(db.queryForObject("""
                SELECT passes_done=1 AND attempts=0 AND lease_token IS NULL
                   AND next_attempt_at BETWEEN now()+interval '59 minutes' AND now()+interval '61 minutes'
                FROM workspace_object_purge
                """, Boolean.class)).isTrue();
        assertThat(files.resolve(prefix + "nested/old")).doesNotExist();
        put(prefix + "late");
        seedRollups();
        assertThat(worker.sweep()).isZero();
        assertThat(files.resolve(prefix + "late")).exists();
        due();
        assertThat(worker.sweep()).isOne();
        assertThat(files.resolve(prefix + "late")).doesNotExist();
        assertThat(files.resolve(sibling + "retain")).exists();
        assertThat(db.queryForObject("SELECT count(*) FROM workspace_object_purge", Integer.class)).isZero();
        for (String table : List.of("task_usage_hourly", "task_usage_hourly_dirty")) {
            assertThat(db.queryForList("SELECT workspace_id FROM " + table, UUID.class)).containsExactly(other);
        }
    }

    @Test
    void retriesFailuresWithCappedBackoffWithoutStoringProviderDiagnostics() throws Exception {
        doThrow(new IOException("private provider diagnostics")).when(storage).deletePrefix(prefix);
        assertThat(worker.sweep()).isZero();
        assertThat(db.queryForObject("""
                SELECT attempts=1 AND lease_token IS NULL AND passes_done=0 AND last_error='IOException'
                    AND next_attempt_at BETWEEN now()+interval '40 seconds' AND now()+interval '65 seconds'
                FROM workspace_object_purge
                """, Boolean.class)).isTrue();
        db.update("UPDATE workspace_object_purge SET attempts=20,next_attempt_at=now()");
        assertThat(worker.sweep()).isZero();
        assertThat(db.queryForObject("""
                SELECT attempts=21 AND lease_token IS NULL AND next_attempt_at>now()+interval '59 minutes'
                    AND next_attempt_at<=now()+interval '60 minutes' FROM workspace_object_purge
                """, Boolean.class)).isTrue();
    }

    @Test
    void staleOwnerCannotSettleTheFinalPassOrEraseRollups() throws Exception {
        seedRollups();
        db.update("UPDATE workspace_object_purge SET passes_done=1");
        UUID successor = UUID.randomUUID();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(call -> {
            started.countDown();
            release.await();
            return null;
        }).when(storage).deletePrefix(prefix);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(worker::sweep);
            try {
                assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
                assertThat(worker.purgeNow(workspace)).isFalse();
                assertThat(worker.sweep()).isZero();
                db.update("UPDATE workspace_object_purge SET lease_token=?", successor);
            } finally {
                release.countDown();
            }
            assertThat(first.get()).isZero();
        }
        assertThat(db.queryForObject("SELECT lease_token FROM workspace_object_purge", UUID.class)).isEqualTo(successor);
        assertThat(db.queryForObject("SELECT count(*) FROM task_usage_hourly", Integer.class)).isEqualTo(2);
        db.update("UPDATE workspace_object_purge SET lease_expires_at=now()-interval '1 second'");
        assertThat(worker.sweep()).isOne();
        assertThat(db.queryForObject("SELECT count(*) FROM task_usage_hourly", Integer.class)).isOne();
    }

    @Test
    void activeWorkspaceIsNeverPurgedAndOneSweepIsBounded() throws Exception {
        db.update("INSERT INTO workspace(id,name,slug) VALUES (?,'Example','example')", workspace);
        assertThat(worker.purgeNow(workspace)).isFalse();
        verify(storage, never()).deletePrefix(prefix);
        db.update("INSERT INTO workspace_object_purge(workspace_id) SELECT gen_random_uuid() FROM generate_series(1,11)");
        assertThat(worker.sweep()).isEqualTo(10);
        assertThat(worker.sweep()).isOne();
        assertThat(worker.sweep()).isZero();
        verify(storage, never()).deletePrefix(prefix);
    }
}
