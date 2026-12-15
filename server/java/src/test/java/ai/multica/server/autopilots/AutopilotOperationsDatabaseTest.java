package ai.multica.server.autopilots;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.reads.WorkspaceEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "MULTICA_CLOUD_URL=", "JWT_SECRET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Transactional
class AutopilotOperationsDatabaseTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired AutopilotRunSettlement settlement;
    @Autowired AutopilotQuotaService quota;
    @Autowired AutopilotJobs jobs;
    @Autowired AutopilotDispatchService dispatch;
    private final UUID workspace = UUID.randomUUID();
    private final UUID creator = UUID.randomUUID();
    private final UUID runtime = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private final UUID autopilot = UUID.randomUUID();
    private final UUID issue = UUID.randomUUID();

    @BeforeEach
    void seed() {
        jdbc.update("INSERT INTO workspace(id,name,slug) VALUES (?,'Automations',?)", workspace, "auto-" + workspace);
        jdbc.update("INSERT INTO \"user\"(id,name,email) VALUES (?,'Owner',?)", creator, creator + "@example.test");
        jdbc.update("INSERT INTO member(workspace_id,user_id,role) VALUES (?,?,'member')", workspace, creator);
        jdbc.update("""
                INSERT INTO agent_runtime(id,workspace_id,owner_id,name,runtime_mode,provider,status)
                VALUES (?,?,?,'Worker','local','claude','online')
                """, runtime, workspace, creator);
        jdbc.update("""
                INSERT INTO agent(id,workspace_id,owner_id,name,runtime_mode,runtime_id)
                VALUES (?,?,?,'Report agent','local',?)
                """, agent, workspace, creator, runtime);
        jdbc.update("""
                INSERT INTO autopilot(id,workspace_id,title,assignee_id,created_by_type,created_by_id,status)
                VALUES (?,?,'Report',?,'member',?,'active')
                """, autopilot, workspace, agent, creator);
        jdbc.update("""
                INSERT INTO issue(id,workspace_id,title,creator_type,creator_id,assignee_type,assignee_id,origin_type,origin_id)
                VALUES (?,?,'Linked','agent',?,'agent',?,'autopilot',?)
                """, issue, workspace, agent, agent, autopilot);
    }

    private UUID run(String status, UUID linkedIssue) {
        return jdbc.queryForObject("""
                INSERT INTO autopilot_run(autopilot_id,source,status,issue_id)
                VALUES (?,'manual',?,?) RETURNING id
                """, UUID.class, autopilot, status, linkedIssue);
    }

    private UUID task(UUID linkedRun, UUID parent, String status, int age) {
        return jdbc.queryForObject("""
                INSERT INTO agent_task_queue(runtime_id,agent_id,issue_id,autopilot_run_id,retry_of_task_id,status,
                        created_at,error,result)
                VALUES (?,?,?,?,?,?,now()-?*interval '1 minute','Dispatch error','{"result":"ok"}') RETURNING id
                """, UUID.class, runtime, agent, linkedRun == null ? issue : null, linkedRun, parent, status, age);
    }

    private WorkspaceEvent event(String type, UUID id) {
        return new WorkspaceEvent(workspace, type, "system", null, Map.of("task_id", id.toString()));
    }

    private WorkspaceEvent status() {
        return new WorkspaceEvent(workspace, "issue:updated", "system", null,
                Map.of("status_changed", true, "issue", Map.of("id", issue, "status", "done")));
    }

    private String state(UUID run) {
        return jdbc.queryForObject("SELECT status FROM autopilot_run WHERE id=?", String.class, run);
    }

    @Test
    void linkedRunsIgnoreOtherTasksBackfillTheOriginalDispatchAndWaitForRetries() {
        UUID run = run("issue_created", issue);
        UUID first = task(null, null, "failed", 10);
        UUID retry = task(null, first, "running", 9);
        UUID other = task(null, null, "completed", 7);
        settlement.settle(event("task:completed", other));
        assertThat(state(run)).isEqualTo("issue_created");
        assertThat(jdbc.queryForObject("SELECT task_id FROM autopilot_run WHERE id=?", UUID.class, run)).isEqualTo(first);
        settlement.settle(event("task:failed", first));
        jdbc.update("UPDATE issue SET status='done' WHERE id=?", issue);
        settlement.settle(status());
        assertThat(state(run)).isEqualTo("issue_created");
        jdbc.update("UPDATE agent_task_queue SET status='completed' WHERE id=?", retry);
        settlement.settle(event("task:completed", retry));
        assertThat(state(run)).isEqualTo("completed");
        settlement.settle(event("task:failed", first));
        jdbc.update("UPDATE issue SET status='cancelled' WHERE id=?", issue);
        settlement.settle(status());
        assertThat(state(run)).isEqualTo("completed");
    }

    @Test
    void storedIssueLifecycleControlsSettlementAndNoDispatchYetDoesNotComplete() {
        UUID run = run("issue_created", issue);
        jdbc.update("UPDATE issue SET status='in_review' WHERE id=?", issue);
        settlement.settle(status());
        assertThat(state(run)).isEqualTo("issue_created");
        jdbc.update("UPDATE issue SET status='cancelled' WHERE id=?", issue);
        settlement.settle(status());
        assertThat(state(run)).isEqualTo("failed");
        assertThat(jdbc.queryForObject("SELECT failure_reason FROM autopilot_run WHERE id=?", String.class, run))
                .isEqualTo("issue cancelled");
    }

    @Test
    void terminalRunOnlyResultIsScopedAndCannotBeReplacedByALateEvent() {
        UUID run = run("running", null);
        UUID task = task(run, null, "completed", 1);
        settlement.settle(new WorkspaceEvent(UUID.randomUUID(), "task:completed", "system", null, Map.of("task_id", task)));
        assertThat(state(run)).isEqualTo("running");
        settlement.settle(event("task:completed", task));
        assertThat(state(run)).isEqualTo("completed");
        assertThat(jdbc.queryForObject("SELECT result->>'result' FROM autopilot_run WHERE id=?", String.class, run))
                .isEqualTo("ok");
        jdbc.update("UPDATE agent_task_queue SET status='failed' WHERE id=?", task);
        settlement.settle(event("task:failed", task));
        assertThat(state(run)).isEqualTo("completed");
    }

    @Test
    void failureMonitorRecordsOneVersionAndNotifiesAgentOwnerOrWorkspaceManagers() {
        jdbc.update("UPDATE autopilot SET created_by_type='agent',created_by_id=? WHERE id=?", agent, autopilot);
        run("failed", null);
        run("failed", null);
        run("skipped", null);
        run("completed", null);
        var config = new AutopilotJobs.Monitor(Duration.ofHours(24), Duration.ZERO, Duration.ofDays(7), 3, 0.66);
        var candidate = jobs.candidates(config).stream().filter(c -> c.id().equals(autopilot)).findFirst().orElseThrow();
        assertThat(jobs.pause(candidate, config)).isTrue();
        assertThat(jobs.pause(candidate, config)).isFalse();
        assertThat(jdbc.queryForObject("SELECT status FROM autopilot WHERE id=?", String.class, autopilot)).isEqualTo("paused");
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM autopilot_rule_version
                WHERE autopilot_id=? AND published_by_type='system' AND published_by_id IS NULL
                """, Integer.class, autopilot)).isOne();
        assertThat(jdbc.queryForMap("""
                SELECT recipient_id, severity, details->>'failed_runs' AS failed, details->>'total_runs' AS total
                FROM inbox_item WHERE workspace_id=? AND type='autopilot_paused'
                """, workspace)).containsEntry("recipient_id", creator).containsEntry("severity", "attention")
                .containsEntry("failed", "2").containsEntry("total", "3");
        UUID manager = UUID.randomUUID();
        jdbc.update("INSERT INTO \"user\"(id,name,email) VALUES (?,'Manager',?)", manager, manager + "@example.test");
        jdbc.update("DELETE FROM member WHERE workspace_id=?", workspace);
        jdbc.update("INSERT INTO member(workspace_id,user_id,role) VALUES (?,?,'admin')", workspace, manager);
        jdbc.update("UPDATE autopilot SET status='active' WHERE id=?", autopilot);
        assertThat(jobs.pause(candidate, config)).isTrue();
        assertThat(jdbc.queryForList("SELECT recipient_id FROM inbox_item WHERE workspace_id=?", UUID.class, workspace))
                .containsExactlyInAnyOrder(manager, creator);
    }

    @Test
    void monitorHonorsDisableAndFallsBackForInvalidThresholds() {
        var env = new MockEnvironment().withProperty("AUTOPILOT_FAIL_MONITOR_INTERVAL", "0")
                .withProperty("AUTOPILOT_FAIL_MONITOR_STARTUP_DELAY", "0s")
                .withProperty("AUTOPILOT_FAIL_MONITOR_LOOKBACK", "2h30m")
                .withProperty("AUTOPILOT_FAIL_MONITOR_MIN_RUNS", "-1")
                .withProperty("AUTOPILOT_FAIL_MONITOR_FAIL_RATIO", "NaN");
        var config = AutopilotJobs.Monitor.read(env);
        assertThat(config.interval()).isZero();
        assertThat(config.delay()).isZero();
        assertThat(config.lookback()).isEqualTo(Duration.ofMinutes(150));
        assertThat(config.minRuns()).isEqualTo(50);
        assertThat(config.ratio()).isEqualTo(0.9);
        assertThat(AutopilotJobs.Monitor.read(env.withProperty("AUTOPILOT_FAIL_MONITOR_INTERVAL", "invalid"))
                .interval()).isEqualTo(Duration.ofDays(1));
    }

    private UUID webhook(boolean enabled) {
        jdbc.execute("CREATE TEMP TABLE webhook_delivery (LIKE public.webhook_delivery INCLUDING DEFAULTS INCLUDING INDEXES) ON COMMIT DROP");
        return jdbc.queryForObject("""
                INSERT INTO autopilot_trigger(autopilot_id,kind,enabled,provider)
                VALUES (?,'webhook',?,'generic') RETURNING id
                """, UUID.class, autopilot, enabled);
    }

    private UUID queue(UUID trigger, UUID owner, String payload) {
        return jdbc.queryForObject("""
                INSERT INTO webhook_delivery(workspace_id,autopilot_id,trigger_id,provider,raw_body,status,
                                             signature_status,content_type)
                VALUES (?,?,?,'generic',?,'queued','not_required','application/json') RETURNING id
                """, UUID.class, owner, autopilot, trigger, payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private Map<String, Object> delivery(UUID id) {
        return jdbc.queryForMap("SELECT *, available_at > now() AS deferred FROM webhook_delivery WHERE id=?", id);
    }

    @Test
    void webhookRecoveryChecksOwnershipAndFiltersOnlyDeliveriesWithoutAnAdmission() {
        UUID trigger = webhook(false);
        UUID wrong = queue(trigger, UUID.randomUUID(), "{}");
        UUID ignored = queue(trigger, workspace, "{}");
        UUID invalid = queue(trigger, workspace, "[");
        UUID admitted = queue(trigger, workspace, "{}");
        UUID failed = jdbc.queryForObject("""
                INSERT INTO autopilot_run(autopilot_id,trigger_id,source,status,webhook_delivery_id,failure_reason)
                VALUES (?,?,'webhook','failed',?,'Failed earlier') RETURNING id
                """, UUID.class, autopilot, trigger, admitted);
        for (int i = 0; i < 4; i++) assertThat(dispatch.processNextDelivery()).isTrue();
        assertThat(dispatch.processNextDelivery()).isFalse();
        assertThat(delivery(wrong)).containsEntry("status", "failed").containsEntry("error", "delivery ownership mismatch");
        assertThat(delivery(ignored)).containsEntry("status", "ignored").containsEntry("error", "trigger_disabled");
        assertThat(delivery(invalid)).containsEntry("status", "failed").containsEntry("dispatch_attempts", 1);
        assertThat(delivery(admitted)).containsEntry("status", "failed").containsEntry("autopilot_run_id", failed)
                .containsEntry("error", "Failed earlier");
    }

    @Test
    void workerDefersExcessWithoutChargingADispatchAttemptAndRetriesTransientFailures() {
        UUID trigger = webhook(true);
        UUID retry = queue(UUID.randomUUID(), workspace, "{}");
        assertThat(dispatch.processNextDelivery()).isTrue();
        assertThat(delivery(retry)).containsEntry("status", "queued").containsEntry("deferred", true)
                .containsEntry("dispatch_attempts", 1).containsEntry("lease_token", null);
        jdbc.update("UPDATE webhook_delivery SET available_at=now(),dispatch_attempts=4 WHERE id=?", retry);
        assertThat(dispatch.processNextDelivery()).isTrue();
        assertThat(delivery(retry)).containsEntry("status", "failed").containsEntry("dispatch_attempts", 5);
        for (int i = 0; i < 60; i++) assertThat(quota.webhookTriggerDelay(trigger)).isZero();
        UUID queued = queue(trigger, workspace, "{}");
        assertThat(dispatch.processNextDelivery()).isTrue();
        assertThat(delivery(queued)).containsEntry("status", "queued").containsEntry("deferred", true)
                .containsEntry("lease_token", null).containsEntry("dispatch_attempts", 0);
        assertThat(dispatch.processNextDelivery()).isFalse();
    }

    @Test
    void reservationRecoveryAccountsForCompletedOrphanedAndUnlinkedRunsOnce() {
        // Keep the global recovery scan off other tests' rows.
        for (String table : new String[]{"autopilot_quota_period", "autopilot_quota_reservation", "autopilot_run"}) {
            jdbc.execute("CREATE TEMP TABLE " + table + " (LIKE public." + table
                    + " INCLUDING DEFAULTS INCLUDING INDEXES) ON COMMIT DROP");
        }
        jdbc.update("""
                INSERT INTO autopilot_quota_period(workspace_id,period_start,period_end,reserved_count)
                VALUES (?,date_trunc('day',now()),date_trunc('day',now())+interval '1 day',6)
                """, workspace);
        for (String key : new String[]{"completed", "failed", "orphan", "manual", "schedule", "recent"}) {
            UUID reservation = jdbc.queryForObject("""
                    INSERT INTO autopilot_quota_reservation(workspace_id,period_start,period_end,policy_revision,
                                 subscription_version,source,idempotency_key,created_at)
                    SELECT workspace_id,period_start,period_end,1,1,'manual',?,now()-?*interval '1 hour'
                    FROM autopilot_quota_period RETURNING id
                    """, UUID.class, key, key.equals("recent") ? 1 : 7);
            if (!"orphan".equals(key)) {
                jdbc.update("""
                        INSERT INTO autopilot_run(autopilot_id,source,status,quota_reservation_id)
                        VALUES (?,?,?,?)
                        """, autopilot, key.equals("schedule") ? "schedule" : "manual",
                        key.equals("completed") || key.equals("failed") ? key : "running", reservation);
            }
        }
        quota.reconcile(Instant.now());
        quota.reconcile(Instant.now());
        assertThat(jdbc.queryForMap("SELECT reserved_count,used_count FROM autopilot_quota_period"))
                .containsEntry("reserved_count", 2L).containsEntry("used_count", 1L);
        assertThat(jdbc.queryForList("SELECT idempotency_key FROM autopilot_quota_reservation WHERE state='reserved'",
                String.class)).containsExactlyInAnyOrder("schedule", "recent");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM autopilot_run WHERE reason_code='internal_error'", Integer.class))
                .isOne();
    }
}
