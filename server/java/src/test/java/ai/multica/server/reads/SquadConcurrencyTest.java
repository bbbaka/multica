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
class SquadConcurrencyTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;
    @Autowired TransactionTemplate transactions;
    @Autowired ApplicationEvents events;
    private final UUID workspace = UUID.randomUUID();
    private final UUID squad = UUID.randomUUID();
    private final UUID leader = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final UUID member = UUID.randomUUID();

    @BeforeEach
    void setup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Squads', ?)", workspace, "race-" + workspace);
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Owner', ?), (?, 'Member', ?)",
                    owner, owner + "@example.test", member, member + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner'), (?, ?, 'member')",
                    workspace, owner, workspace, member);

            jdbc.update("""
                    INSERT INTO agent (id, workspace_id, name, runtime_mode, owner_id)
                    VALUES (?, ?, 'Lead', 'local', ?)
                    """, leader, workspace, owner);
            jdbc.update("""
                    INSERT INTO squad (id, workspace_id, name, creator_id, leader_id)
                    VALUES (?, ?, 'Squad', ?, ?)
                    """, squad, workspace, owner, leader);
        });
    }

    @AfterEach
    void cleanup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.execute("SET LOCAL multica.workspace_teardown = 'on'");
            jdbc.update("DELETE FROM squad_member WHERE squad_id = ?", squad);
            jdbc.update("DELETE FROM squad WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM member WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM search_index_change WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM workspace WHERE id = ?", workspace);
            jdbc.update("DELETE FROM \"user\" WHERE id IN (?, ?)", owner, member);
        });
    }

    private void addMember(int expected) {
        var token = sessions.issue(owner, owner + "@example.test", "Owner");
        try {
            mvc.perform(post("/api/squads/" + squad + "/members").header("Authorization", "Bearer " + token)
                    .header("X-Workspace-ID", workspace).contentType("application/json")
                    .content("{\"member_type\":\"member\",\"member_id\":\"" + member + "\"}"))
                    .andExpect(status().is(expected));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private void compete(Runnable first, Runnable second) throws Exception {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var pending = transactions.execute(tx -> {
                first.run();
                var request = executor.submit(second);
                // Wait for the contending statement to block on this transaction before committing.
                while (!jdbc.queryForObject("""
                        SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted
                            AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))
                        """, Boolean.class)) {
                    if (request.isDone() || Thread.currentThread().isInterrupted()) {
                        throw new AssertionError("The membership edit did not wait for its lock");
                    }
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                }
                return request;
            });
            pending.get();
        }
    }

    @Test
    void memberRemovalSerializesWithRosterAddition() throws Exception {
        compete(() -> {
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(hashtext(?), hashtext(?))",
                    (rs, i) -> true, workspace.toString(), member.toString());
            jdbc.update("DELETE FROM member WHERE workspace_id = ? AND user_id = ?", workspace, member);
        }, () -> addMember(400));
        assertThat(jdbc.queryForList("SELECT member_id FROM squad_member WHERE squad_id = ?", UUID.class, squad))
                .isEmpty();
        assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
    }

    @Test
    void concurrentRosterAdditionPublishesOnce() throws Exception {
        compete(() -> {
            addMember(201);
            assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
        }, () -> addMember(409));
        assertThat(jdbc.queryForList("SELECT member_id FROM squad_member WHERE squad_id = ?", UUID.class, squad))
                .containsExactly(member);
        assertThat(events.stream(WorkspaceEvent.class)).extracting(WorkspaceEvent::type).containsExactly("squad:updated");
    }
}
