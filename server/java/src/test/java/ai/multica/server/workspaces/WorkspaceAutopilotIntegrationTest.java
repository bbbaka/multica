package ai.multica.server.workspaces;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.ops.BusinessMetricsProbe;
import ai.multica.server.ops.IsolatedServer;
import ai.multica.server.reads.WorkspaceEvent;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
        "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "MULTICA_JAVA_DOMAIN_LISTENERS=true",
        "MULTICA_JAVA_WORKERS=false", "REDIS_URL=", "METRICS_ADDR=127.0.0.1:0", "MULTICA_CLOUD_URL=", "JWT_SECRET=autopilot-test"
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
class WorkspaceAutopilotIntegrationTest {
    @Autowired @Qualifier("metricsListener") IsolatedServer metrics;
    @Autowired JdbcTemplate jdbc;
    @Autowired WorkspaceTeardownService teardown;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;
    @Autowired ApplicationEventPublisher publisher;
    @Autowired ApplicationEvents events;

    private final UUID workspace = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final UUID runtime = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private final UUID autopilot = UUID.randomUUID();
    private final UUID run = UUID.randomUUID();
    private final UUID task = UUID.randomUUID();
    private String auth;

    @BeforeEach
    void seed() {
        String email = user + "@example.test";
        jdbc.update("INSERT INTO workspace(id,name,slug,issue_prefix) VALUES (?,'Reports',?,'RPT')",
                workspace, "reports-" + workspace);
        jdbc.update("INSERT INTO \"user\"(id,name,email) VALUES (?,'Owner',?)", user, email);
        jdbc.update("INSERT INTO member(workspace_id,user_id,role) VALUES (?,?,'owner')", workspace, user);
        jdbc.update("""
                INSERT INTO agent_runtime(id,workspace_id,owner_id,name,runtime_mode,provider,status,last_seen_at)
                VALUES (?,?,?,'Worker','local','claude','online',now())
                """, runtime, workspace, user);
        jdbc.update("""
                INSERT INTO agent(id,workspace_id,owner_id,name,runtime_mode,runtime_id)
                VALUES (?,?,?,'Reporter','local',?)
                """, agent, workspace, user, runtime);
        jdbc.update("""
                INSERT INTO autopilot(id,workspace_id,title,assignee_id,created_by_type,created_by_id,status)
                VALUES (?,?,'Report',?,'member',?,'active')
                """, autopilot, workspace, agent, user);
        auth = "Bearer " + sessions.issue(user, email, "Owner");
    }

    @AfterEach
    void cleanup() {
        teardown.deleteWorkspaceData(workspace, null);
        jdbc.update("DELETE FROM workspace_object_purge WHERE workspace_id=?", workspace);
        jdbc.update("DELETE FROM \"user\" WHERE id=?", user);
    }

    private long failedRuns() throws Exception {
        return BusinessMetricsProbe.counter(metrics, "autopilot_run_terminal",
                "terminal_status=\"failed\"", "cadence=\"manual\"", "trigger_kind=\"manual\"");
    }

    private void assertDoneEvent(String status) {
        var terminal = events.stream(WorkspaceEvent.class)
                .filter(event -> workspace.equals(event.workspaceId()) && event.type().startsWith("autopilot:run_"))
                .toList();
        assertThat(terminal).hasSize(1);
        var done = terminal.getFirst();
        assertThat(done.type()).isEqualTo("autopilot:run_done");
        assertThat(done.actorType()).isEqualTo("system");
        assertThat(done.payload()).isEqualTo(Map.of(
                "status", status, "run_id", run.toString(), "autopilot_id", autopilot.toString()));
    }

    @Test
    void closingIssueMustWaitForRunningRetryAndSettleOnlyOnce() throws Exception {
        UUID issue = UUID.randomUUID();
        UUID retry = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO issue(id,workspace_id,title,status,creator_type,creator_id,assignee_type,assignee_id,
                                  origin_type,origin_id)
                VALUES (?,?,'Report','in_progress','agent',?,'agent',?,'autopilot',?)
                """, issue, workspace, agent, agent, autopilot);
        jdbc.update("""
                INSERT INTO autopilot_run(id,autopilot_id,source,status,issue_id)
                VALUES (?,?,'manual','issue_created',?)
                """, run, autopilot, issue);
        jdbc.update("""
                INSERT INTO agent_task_queue(id,runtime_id,agent_id,issue_id,status,retry_of_task_id,created_at)
                VALUES (?,?,?,?,'failed',NULL,now()-interval '1 minute'), (?,?,?,?,'running',?,now())
                """, task, runtime, agent, issue, retry, runtime, agent, issue, task);

        jdbc.update("UPDATE autopilot_run SET task_id=? WHERE id=?", task, run);
        mvc.perform(put("/api/issues/" + issue).header("Authorization", auth)
                        .header("X-Workspace-ID", workspace).contentType("application/json")
                        .content("{\"status\":\"done\"}"))
                .andExpect(status().isOk());
        assertThat(jdbc.queryForObject("SELECT status FROM issue WHERE id=?", String.class, issue)).isEqualTo("done");
        assertThat(jdbc.queryForObject("SELECT status FROM autopilot_run WHERE id=?", String.class, run))
                .isEqualTo("issue_created");
        jdbc.update("UPDATE agent_task_queue SET status='failed', error='retry failed' WHERE id=?", retry);
        var failed = new WorkspaceEvent(workspace, "task:failed", "system", null, Map.of("task_id", retry.toString()));
        long before = failedRuns();
        publisher.publishEvent(failed);
        publisher.publishEvent(failed);
        assertThat(failedRuns()).isEqualTo(before + 1);
        assertThat(jdbc.queryForMap("SELECT status, failure_reason FROM autopilot_run WHERE id=?", run))
                .containsEntry("status", "failed").containsEntry("failure_reason", "retry failed");
        assertDoneEvent("failed");
    }

    @Test
    void cancellingRunOnlyTaskReleasesTheReservationAndPublishesOneTerminalEvent() throws Exception {
        jdbc.update("UPDATE autopilot SET execution_mode='run_only' WHERE id=?", autopilot);
        jdbc.update("""
                INSERT INTO autopilot_quota_period(workspace_id,period_start,period_end,reserved_count)
                VALUES (?,date_trunc('day',now()),date_trunc('day',now())+interval '1 day',1)
                """, workspace);
        UUID reservation = jdbc.queryForObject("""
                INSERT INTO autopilot_quota_reservation(workspace_id,period_start,period_end,policy_revision,
                    subscription_version,source,idempotency_key)
                SELECT workspace_id,period_start,period_end,1,1,'manual',?
                FROM autopilot_quota_period WHERE workspace_id=? RETURNING id
                """, UUID.class, run.toString(), workspace);
        jdbc.update("""
                INSERT INTO autopilot_run(id,autopilot_id,source,status,quota_reservation_id)
                VALUES (?,?,'manual','running',?)
                """, run, autopilot, reservation);
        jdbc.update("""
                INSERT INTO agent_task_queue(id,runtime_id,agent_id,autopilot_run_id,status,originator_user_id,accountable_user_id)
                VALUES (?,?,?,?,'queued',?,?)
                """, task, runtime, agent, run, user, user);
        jdbc.update("UPDATE autopilot_run SET task_id=? WHERE id=?", task, run);
        mvc.perform(post("/api/tasks/" + task + "/cancel")
                        .header("Authorization", auth).header("X-Workspace-ID", workspace))
                .andExpect(status().isOk());
        assertThat(jdbc.queryForObject("SELECT status FROM autopilot_run WHERE id=?", String.class, run))
                .isEqualTo("failed");
        assertThat(jdbc.queryForObject("SELECT state FROM autopilot_quota_reservation WHERE id=?",
                String.class, reservation)).isEqualTo("released");
        assertThat(jdbc.queryForObject("SELECT reserved_count FROM autopilot_quota_period WHERE workspace_id=?",
                Integer.class, workspace)).isZero();
        assertDoneEvent("failed");
    }
}
