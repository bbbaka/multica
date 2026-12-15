package ai.multica.server.workers;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.IsolatedTestSchema;
import ai.multica.server.reads.WorkspaceEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=inbox-worker-test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class InboxTrimmerDatabaseTest {
    @Autowired JdbcConnectionDetails database;
    private final UUID workspace = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final List<Object> events = new ArrayList<>();
    private IsolatedTestSchema schema;
    private JdbcTemplate db;
    private InboxTrimmer worker;

    @BeforeEach
    void prepare() {
        schema = new IsolatedTestSchema(database, "inbox_item", "project", "project_member", "issue");
        db = schema.db;
        worker = new InboxTrimmer(schema.client, events::add);
    }

    @AfterEach
    void cleanUp() {
        if (schema != null) schema.close();
    }

    private void fill(UUID ws, String type, UUID recipient, int total) {
        db.update("""
                INSERT INTO inbox_item (workspace_id,recipient_type,recipient_id,type,title,created_at)
                SELECT ?,?,?,'issue_assigned','notice-'||n,now()-n*interval '1 second'
                FROM generate_series(1, ?) n
                """, ws, type, recipient, total);
    }

    private int archived() {
        return db.queryForObject("SELECT count(*) FROM inbox_item WHERE archived", Integer.class);
    }

    private WorkspaceEvent item(UUID ws, String type, UUID recipient) {
        return new WorkspaceEvent("inbox:new", workspace, "system", null,
                Map.of("item", Map.of("workspace_id", ws.toString(), "recipient_type", type,
                        "recipient_id", recipient.toString())), null);
    }

    @Test
    void trimsOnlyVisibleActiveRowsAndAnnouncesOnceToTheMember() {
        fill(workspace, "member", user, 2504);
        fill(UUID.randomUUID(), "member", user, 2001);
        fill(workspace, "member", UUID.randomUUID(), 2001);
        UUID hidden = UUID.randomUUID();
        UUID issue = UUID.randomUUID();
        db.update("INSERT INTO project(id,workspace_id,title,visibility) VALUES (?,?,'Private','private')", hidden, workspace);
        db.update("""
                INSERT INTO issue(id,workspace_id,title,creator_type,creator_id,project_id)
                VALUES (?,?,'Hidden','member',?,?)
                """, issue, workspace, user, hidden);
        db.update("UPDATE inbox_item SET issue_id=? WHERE title='notice-2504'", issue);
        db.update("UPDATE inbox_item SET snoozed_until=now()+interval '1 day' WHERE title='notice-2503'");
        worker.mark(item(workspace, "member", user));
        worker.mark(item(workspace, "member", user));
        worker.flush();
        worker.flush();
        assertThat(archived()).isEqualTo(502);
        assertThat(db.queryForList("""
                SELECT title FROM inbox_item WHERE workspace_id=? AND recipient_id=? AND NOT archived
                    AND title IN ('notice-2000','notice-2001','notice-2503','notice-2504')
                """, String.class, workspace, user)).containsExactlyInAnyOrder("notice-2000", "notice-2503", "notice-2504");
        assertThat(events).containsExactly(new WorkspaceEvent("inbox:batch-archived", workspace, "system", null,
                Map.of("recipient_id", user.toString(), "count", 502, "reason", "inbox_limit"), user));
    }

    @Test
    void rejectsUnrelatedAndConflictingEventsAndTrimsAgentsPrivately() {
        fill(workspace, "agent", user, 2001);
        worker.mark(item(UUID.randomUUID(), "agent", user));
        worker.mark(item(workspace, "other", user));
        worker.mark(new WorkspaceEvent("inbox:new", workspace, "system", null,
                item(workspace, "agent", user).payload(), UUID.randomUUID()));
        worker.mark(new WorkspaceEvent("inbox:new", workspace, "system", null, Map.of(), null));
        worker.flush();
        assertThat(archived()).isZero();
        worker.mark(item(workspace, "agent", user));
        worker.flush();
        assertThat(archived()).isOne();
        assertThat(events).isEmpty();
    }

    @Test
    void lockedOverflowIsRetriedAfterTheOtherWriterReleasesTheRow() {
        fill(workspace, "member", user, 2001);
        worker.mark(new WorkspaceEvent("inbox:unarchived", workspace, "member", user,
                Map.of("recipient_id", user), user));
        hold("notice-2001");
        assertThat(archived()).isZero();
        worker.flush();
        assertThat(archived()).isOne();
        assertThat(events).hasSize(1);
    }

    private void hold(String title) {
        schema.transactions.executeWithoutResult(tx -> {
            db.queryForObject("SELECT id FROM inbox_item WHERE title=? FOR UPDATE", UUID.class, title);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                pool.submit(worker::flush).get();
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });
    }

    @Test
    void duplicateSnoozeRankHoldsArchivalUntilTheNewestRowGetsTheReturn() {
        fill(workspace, "member", user, 2002);
        db.update("""
                UPDATE inbox_item SET issue_id=?,returned_at=CASE WHEN title='notice-2002' THEN now() END
                WHERE title IN ('notice-2001','notice-2002')
                """, UUID.randomUUID());
        worker.mark(new WorkspaceEvent("inbox:unsnoozed", workspace, "member", user,
                Map.of("recipient_id", user.toString()), user));
        hold("notice-2002");
        assertThat(archived()).isZero();
        assertThat(events).isEmpty();
        worker.flush();
        assertThat(archived()).isEqualTo(2);
        assertThat(db.queryForList("SELECT title FROM inbox_item WHERE archived", String.class))
                .containsExactlyInAnyOrder("notice-2002", "notice-2000");
        assertThat(db.queryForObject("SELECT title FROM inbox_item WHERE returned_at IS NOT NULL", String.class))
                .isEqualTo("notice-2001");
    }

    @Test
    void largeBacklogContinuesNextRoundAndAFullPageCanRequeueAnOldInbox() {
        fill(workspace, "member", user, 12001);
        worker.markFullInbox(workspace, user);
        worker.flush();
        assertThat(archived()).isEqualTo(10000);
        worker.flush();
        assertThat(archived()).isEqualTo(10001);
        worker.markFullInbox(workspace, user);
        worker.flush();
        assertThat(events).hasSize(2);
    }

    @Test
    void backfillHandlesMultipleBatchesAndSkipsOlderAndArchivedRows() {
        fill(workspace, "member", user, 504);
        db.update("UPDATE inbox_item SET issue_id=gen_random_uuid(),snoozed_until=now()-interval '1 minute'");
        db.update("UPDATE inbox_item SET issue_id=? WHERE title IN ('notice-1','notice-2')", UUID.randomUUID());
        db.update("UPDATE inbox_item SET archived=true WHERE title='notice-3'");
        worker.backfill();
        worker.backfill();
        assertThat(db.queryForList("SELECT title FROM inbox_item WHERE returned_at IS NULL", String.class))
                .containsExactlyInAnyOrder("notice-2", "notice-3");
        assertThat(db.queryForObject("SELECT count(*) FROM inbox_item WHERE returned_at=snoozed_until", Integer.class))
                .isEqualTo(502);
        assertThat(worker.inboxSnoozeBackfill().runLimit()).isEqualTo(2);
    }
}
