package ai.multica.server.workers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import ai.multica.server.storage.LocalObjectStorage;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "JWT_SECRET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class RetentionJobsDatabaseTest {
    @Autowired JdbcConnectionDetails database;
    @TempDir Path files;
    private final UUID workspace = UUID.randomUUID();
    private final String schema = "retention_" + workspace.toString().replace("-", "");
    private JdbcTemplate admin;
    private JdbcTemplate jdbc;
    private LocalObjectStorage storage;
    private RetentionJobs jobs;

    @BeforeEach
    void setUp() {
        admin = new JdbcTemplate(new DriverManagerDataSource(database.getJdbcUrl(), database.getUsername(), database.getPassword()));
        admin.execute("CREATE SCHEMA " + schema);
        var source = new DriverManagerDataSource(database.getJdbcUrl(), database.getUsername(), database.getPassword());
        var props = new Properties();
        props.setProperty("currentSchema", schema + ",pg_catalog");
        source.setConnectionProperties(props);
        jdbc = new JdbcTemplate(source);
        for (String table : List.of("issue_environment_command", "comment_idempotency_receipt", "agent_task_queue",
                "issue_source_context", "issue_source_context_object_intent", "attachment")) {
            jdbc.execute("CREATE TABLE " + table + " (LIKE public." + table + " INCLUDING DEFAULTS INCLUDING INDEXES)");
        }
        storage = spy(new LocalObjectStorage(files, ""));
        jobs = new RetentionJobs(JdbcClient.create(source),
                new TransactionTemplate(new DataSourceTransactionManager(source)), storage);
    }

    @AfterEach
    void tearDown() {
        if (admin != null) admin.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    }

    @Test
    void retentionIsBoundedByActionAndAgeAndDrainsMoreThanOneBatch() throws Exception {
        jdbc.update("""
                INSERT INTO issue_environment_command (workspace_id,issue_id,runtime_id,action,actor_type,created_at)
                SELECT ?, gen_random_uuid(), gen_random_uuid(), action, 'member', now()-age
                FROM (VALUES ('logs', interval '12 minutes'), ('logs',interval '9 minutes'),
                             ('stop',interval '2 hours')) AS c(action,age)
                """, workspace);
        jdbc.update("""
                INSERT INTO comment_idempotency_receipt (workspace_id,actor_type,actor_id,idempotency_key,
                    issue_id,comment_id,request_fingerprint,created_at)
                SELECT ?, 'member', gen_random_uuid(), n::text, gen_random_uuid(), gen_random_uuid(),
                    decode('00','hex'), now()-CASE WHEN n=1 THEN interval '6 days' ELSE interval '8 days' END
                FROM generate_series(1,1002) n
                """, workspace);
        jobs.environmentLogs().action().run();
        jobs.commentReceipts().action().run();
        assertThat(jdbc.queryForList("SELECT action FROM issue_environment_command ORDER BY action", String.class))
                .containsExactly("logs", "stop");
        assertThat(jdbc.queryForList("SELECT idempotency_key FROM comment_idempotency_receipt", String.class))
                .containsExactly("1");
    }

    private UUID context(String status, int age) {
        UUID task = jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id,status) VALUES (gen_random_uuid(),?) RETURNING id
                """, UUID.class, status);
        UUID id = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO issue_source_context (id,workspace_id,source_issue_id,anchor_comment_id,captured_by_user_id,
                        snapshot_version,snapshot,capture_digest,state,origin_task_id,captured_at)
                VALUES (?,?,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1,'{}','digest','pending',?,
                        now()-?*interval '1 day')
                """, id, workspace, task, age);
        return id;
    }

    private void object(UUID context, String key, boolean attachment, boolean intent) throws IOException {
        String url = storage.upload(key, new byte[]{42}, "image/png", "image.png");
        UUID id = UUID.randomUUID();
        if (attachment) {
            jdbc.update("""
                    INSERT INTO attachment (id,workspace_id,source_context_id,uploader_type,uploader_id,
                            filename,url,content_type,size_bytes)
                    VALUES (?,?,?,'member',gen_random_uuid(),'image.png',?,'image/png',1)
                    """, id, workspace, context, url);
        }
        if (intent) {
            jdbc.update("""
                    INSERT INTO issue_source_context_object_intent
                        (storage_key,workspace_id,source_context_id,attachment_id,object_url,created_at,next_attempt_at)
                    VALUES (?,?,?,?,?,now()-interval '2 hours',now()-interval '1 hour')
                    """, key, workspace, context, id, url);
        }
    }

    @Test
    void expiredCapturesWaitForTerminalTasksAndFailedDeletesRetainMetadataForRetry() throws Exception {
        UUID expired = context("completed", 31);
        UUID active = context("running", 31);
        UUID recent = context("failed", 29);
        UUID empty = context("cancelled", 60);
        object(expired, "old.png", true, false);
        object(expired, "old.png.thumb", false, false);
        object(recent, "recent.png", true, false);
        doThrow(new IOException("store unavailable")).doCallRealMethod().when(storage).deleteObject("old.png.thumb");
        jobs.sourceContexts().action().run();
        assertThat(jdbc.queryForList("SELECT id FROM issue_source_context", UUID.class))
                .containsExactlyInAnyOrder(expired, active, recent).doesNotContain(empty);
        assertThat(jdbc.queryForObject("SELECT state FROM issue_source_context WHERE id=?", String.class, expired))
                .isEqualTo("abandoned");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM attachment", Integer.class)).isEqualTo(2);
        assertThat(Files.exists(files.resolve("old.png.thumb"))).isTrue();
        jobs.sourceContexts().action().run();
        assertThat(jdbc.queryForList("SELECT id FROM issue_source_context", UUID.class))
                .containsExactlyInAnyOrder(active, recent);
        assertThat(jdbc.queryForList("SELECT source_context_id FROM attachment", UUID.class)).containsExactly(recent);
        assertThat(files.resolve("old.png.thumb")).doesNotExist();
        assertThat(files.resolve("recent.png")).exists();
    }

    @Test
    void leasedIntentCleanupPreservesReferencedObjectsDelaysFailuresAndBoundsAttempts() throws Exception {
        UUID id = context("completed", 5);
        object(id, "a.png", false, true);
        object(id, "b.png", false, true);
        object(id, "c.png", true, true);
        object(id, "d.png", false, true);
        jdbc.update("UPDATE issue_source_context_object_intent SET created_at=now() WHERE storage_key='d.png'");
        jdbc.update("UPDATE issue_source_context_object_intent SET next_attempt_at=now()-interval '2 hours' WHERE storage_key='a.png'");
        doThrow(new IOException("unavailable")).doCallRealMethod().when(storage).deleteObject("a.png");
        jobs.cleanIntents(1);
        assertThat(jdbc.queryForObject("""
                SELECT next_attempt_at>now() AND lease_token IS NULL AND last_error IS NOT NULL
                FROM issue_source_context_object_intent WHERE storage_key='a.png'
                """, Boolean.class)).isTrue();
        assertThat(files.resolve("b.png")).exists();
        jobs.cleanIntents(50);
        assertThat(files.resolve("a.png")).exists();
        assertThat(files.resolve("b.png")).doesNotExist();
        assertThat(files.resolve("c.png")).exists();
        assertThat(files.resolve("d.png")).exists();
        jdbc.update("UPDATE issue_source_context_object_intent SET next_attempt_at=now()");
        jobs.cleanIntents(50);
        assertThat(files.resolve("a.png")).doesNotExist();
        assertThat(jdbc.queryForList("SELECT storage_key FROM issue_source_context_object_intent", String.class))
                .containsExactly("d.png");
    }

    @Test
    void concurrentSweepersConvergeOnAbandonedRowsAndRespectLiveLeases() throws Exception {
        UUID expired = context("failed", 37);
        object(expired, "stale.png", true, false);
        object(expired, "leased.png", false, true);
        jdbc.update("""
                UPDATE issue_source_context_object_intent SET state='deleting',lease_token=gen_random_uuid(),
                    lease_expires_at=now()+interval '2 minutes'
                """);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> { jobs.sourceContexts().action().run(); return true; });
            var second = pool.submit(() -> { jobs.sourceContexts().action().run(); return true; });
            assertThat(first.get() && second.get()).isTrue();
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM issue_source_context", Integer.class)).isZero();
        assertThat(files.resolve("stale.png")).doesNotExist();
        assertThat(files.resolve("leased.png")).exists();
        jdbc.update("UPDATE issue_source_context_object_intent SET lease_expires_at=now()-interval '1 minute'");
        jobs.cleanIntents(1);
        assertThat(files.resolve("leased.png")).doesNotExist();
    }
}
