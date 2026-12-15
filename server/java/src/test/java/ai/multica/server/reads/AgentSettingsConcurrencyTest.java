package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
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
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS=", "MULTICA_DATA_KEY_KMS_KEY_ID="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Timeout(value = 3, unit = TimeUnit.MINUTES)
class AgentSettingsConcurrencyTest {
    @Autowired TransactionTemplate transactions;
    @Autowired JdbcTemplate jdbc;
    @Autowired SessionTokens sessions;
    @Autowired MockMvc mvc;
    private final UUID workspace = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final UUID session = UUID.randomUUID();
    private final UUID source = UUID.randomUUID();
    private final UUID target = UUID.randomUUID();
    private final UUID server = UUID.randomUUID();

    @BeforeEach
    void setup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.update("INSERT INTO workspace(id,name,slug) VALUES (?, 'Concurrency', ?)", workspace, "builder-" + workspace);
            jdbc.update("INSERT INTO \"user\"(id,name,email) VALUES (?, 'Owner', ?)", user, user + "@example.test");
            jdbc.update("INSERT INTO member(workspace_id,user_id,role) VALUES (?,?,'owner')", workspace, user);
            for (UUID id : new UUID[]{source, target}) {
                jdbc.update("""
                        INSERT INTO agent_runtime(id,workspace_id,name,runtime_mode,provider,status,owner_id)
                        VALUES (?,?,?,'local','codex','online',?)
                        """, id, workspace, "runtime-" + id, user);
            }
            jdbc.update("""
                    INSERT INTO agent(id,workspace_id,name,kind,system_key,runtime_id,runtime_mode,owner_id)
                    VALUES (?,?,'Builder','system',?,?,'local',?)
                    """, agent, workspace, "agent_builder:" + agent, source, user);
            jdbc.update("""
                    INSERT INTO chat_session(id,workspace_id,agent_id,creator_id,runtime_id) VALUES (?,?,?,?,?)
                    """, session, workspace, agent, user, source);
            jdbc.update("""
                    INSERT INTO workspace_mcp_server(id, workspace_id, name, config)
                    VALUES (?, ?, 'Server', '{"command":"example"}')
                    """, server, workspace);
        });
    }

    @AfterEach
    void cleanup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.execute("SET LOCAL multica.workspace_teardown = 'on'");
            jdbc.update("DELETE FROM agent_mcp_server WHERE server_id=?", server);
            jdbc.update("DELETE FROM workspace_mcp_server WHERE id=?", server);
            jdbc.update("DELETE FROM agent_builder_draft WHERE chat_session_id=?", session);
            jdbc.update("DELETE FROM agent_task_queue WHERE agent_id=?", agent);
            jdbc.update("DELETE FROM chat_session WHERE id=?", session);
            jdbc.update("DELETE FROM agent WHERE id=?", agent);
            jdbc.update("DELETE FROM agent_runtime WHERE workspace_id=?", workspace);
            jdbc.update("DELETE FROM member WHERE workspace_id=?", workspace);
            jdbc.update("DELETE FROM search_index_change WHERE workspace_id=?", workspace);
            jdbc.update("DELETE FROM workspace WHERE id=?", workspace);
            jdbc.update("DELETE FROM \"user\" WHERE id=?", user);
        });
    }

    private void compete(Runnable first, MockHttpServletRequestBuilder request, int expected, Runnable whileBlocked)
            throws Exception {
        var token = sessions.issue(user, user + "@example.test", "Member");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var result = transactions.execute(tx -> {
                first.run();
                var second = executor.submit(() -> mvc.perform(request.header("Authorization", "Bearer " + token)
                                .header("X-Workspace-ID", workspace).contentType("application/json"))
                        .andExpect(status().is(expected)).andReturn().getResponse());
                // Release the first writer only once PostgreSQL observes a waiter on this connection.
                while (!jdbc.queryForObject("""
                        SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted
                            AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))
                        """, Boolean.class)) {
                    if (second.isDone() || Thread.currentThread().isInterrupted()) {
                        throw new AssertionError("The competing writer did not wait for the fixture transaction");
                    }
                }
                whileBlocked.run();
                return second;
            });
            result.get();
        }
    }

    @Test
    void aSwitchWaitingForASendDoesNotBlockRuntimeKeyShareAndSeesThePendingTask() throws Exception {
        compete(() -> jdbc.queryForObject("SELECT id FROM chat_session WHERE id=? FOR UPDATE", UUID.class, session),
                patch("/api/agent-builder/sessions/" + session + "/runtime")
                        .content("{\"runtime_id\":\"" + target + "\"}"), 409, () -> {
                    // The switch owns the target runtime, then waits for our session. FOR UPDATE
                    // on that runtime would block this enqueue and reverse the lock order.
                    jdbc.queryForObject("SELECT id FROM agent_runtime WHERE id=? FOR KEY SHARE NOWAIT", UUID.class, target);
                    jdbc.update("""
                            INSERT INTO agent_task_queue(agent_id,runtime_id,chat_session_id,status)
                            VALUES (?,?,?,'queued')
                            """, agent, source, session);
                });
        assertThat(jdbc.queryForObject("SELECT runtime_id FROM agent WHERE id=?", UUID.class, agent)).isEqualTo(source);
    }

    @Test
    void aWaitingDraftCannotResurrectADeletedSession() throws Exception {
        compete(() -> jdbc.update("DELETE FROM chat_session WHERE id=?", session),
                put("/api/agent-builder/sessions/" + session + "/draft").content("{\"draft\":{}}"), 404, () -> {});
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_builder_draft WHERE chat_session_id=?",
                Integer.class, session)).isZero();
    }

    @Test
    void serverDeletionSweepsAnAssignmentThatCommittedWhileItWaited() throws Exception {
        compete(() -> jdbc.queryForObject("SELECT id FROM workspace_mcp_server WHERE id=? FOR SHARE", UUID.class, server),
                delete("/api/workspaces/" + workspace + "/mcp-servers/" + server), 204,
                () -> jdbc.update("INSERT INTO agent_mcp_server(agent_id,server_id) VALUES (?,?)", agent, server));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_mcp_server WHERE server_id=?", Integer.class, server))
                .isZero();
    }
}
