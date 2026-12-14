package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "MULTICA_CLOUD_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Timeout(value = 3, unit = TimeUnit.MINUTES)
class ProjectMutationConcurrencyTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;
    @Autowired TransactionTemplate transactions;
    @Autowired ApplicationEvents events;
    private final UUID workspace = UUID.randomUUID();
    private final UUID project = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final UUID member = UUID.randomUUID();

    @BeforeEach
    void setup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Projects', ?)", workspace, "race-" + workspace);
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Owner', ?), (?, 'Member', ?)",
                    owner, owner + "@example.test", member, member + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner'), (?, ?, 'member')",
                    workspace, owner, workspace, member);
            jdbc.update("INSERT INTO project (id, workspace_id, title, visibility) VALUES (?, ?, 'Draft', 'private')",
                    project, workspace);
            jdbc.update("INSERT INTO project_member (workspace_id, project_id, user_id) VALUES (?, ?, ?)",
                    workspace, project, member);
        });
    }

    @AfterEach
    void cleanup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.execute("SET LOCAL multica.workspace_teardown = 'on'");
            jdbc.update("DELETE FROM inbox_item WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM project_member WHERE workspace_id = ? AND project_id = ?", workspace, project);
            jdbc.update("DELETE FROM project WHERE workspace_id = ? AND id = ?", workspace, project);
            jdbc.update("DELETE FROM search_index_change WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM member WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM workspace WHERE id = ?", workspace);
            jdbc.update("DELETE FROM \"user\" WHERE id IN (?, ?)", owner, member);
        });
    }

    private void send(UUID user, String action, int expected) {
        var token = sessions.issue(user, user + "@example.test", "Person");
        try {
            mvc.perform(post("/api/projects/" + project + "/" + action).header("Authorization", "Bearer " + token)
                    .header("X-Workspace-ID", workspace)).andExpect(status().is(expected));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private void compete(Runnable first, Runnable second) throws Exception {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var pending = transactions.execute(tx -> {
                first.run();
                var request = executor.submit(second);
                // Let the second request finish its first access check before the grant change commits.
                while (!jdbc.queryForObject("""
                        SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted
                            AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))
                        """, Boolean.class)) {
                    if (request.isDone() || Thread.currentThread().isInterrupted()) {
                        throw new AssertionError("The second project mutation did not wait for the project lock");
                    }
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                }
                return request;
            });
            pending.get();
        }
    }

    @Test
    void anArchiveWaitingForRevocationRechecksItsGrantUnderLock() throws Exception {
        compete(() -> {
            jdbc.queryForObject("SELECT id FROM project WHERE id = ? AND workspace_id = ? FOR NO KEY UPDATE",
                    UUID.class, project, workspace);
            jdbc.update("DELETE FROM project_member WHERE workspace_id = ? AND project_id = ? AND user_id = ?",
                    workspace, project, member);
        }, () -> send(member, "archive", 404));
        assertThat(jdbc.queryForObject("SELECT archived_at IS NULL FROM project WHERE id = ?", Boolean.class, project))
                .isTrue();
        assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
    }

    @Test
    void racingOwnerJoinsCreateOnlyOneNoticeAndPublishOnlyAfterCommit() throws Exception {
        compete(() -> {
            send(owner, "join", 200);
            assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
        }, () -> send(owner, "join", 200));
        assertThat(jdbc.queryForList("""
                SELECT recipient_id FROM inbox_item WHERE workspace_id = ? AND type = 'project_owner_joined'
                """, UUID.class, workspace)).containsExactly(member);
        assertThat(events.stream(WorkspaceEvent.class)).extracting(WorkspaceEvent::type)
                .containsExactly("project:members_changed", "inbox:new");
    }
}
