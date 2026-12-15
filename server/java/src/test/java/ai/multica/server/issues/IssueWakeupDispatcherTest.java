package ai.multica.server.issues;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

import ai.multica.server.UuidV7;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.workers.CronJob;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {
    "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS="
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class IssueWakeupDispatcherTest extends IssuesTestFixtureSupport {
    @Autowired IssueWakeupJobs jobs;
    @Autowired IssueChildEvents children;
    @Autowired IssueWakeupDispatcher dispatcher;
    @Autowired TaskQueueService queue;
    @Autowired TransactionTemplate tx;
    @Autowired List<CronJob> cronJobs;

    private UUID workspace, owner, agent, issue;
    private String token;

    @BeforeEach
    void setup() throws Exception {
        workspace = createWorkspace("WAKE");
        owner = createMember(workspace, "owner", "Owner");
        token = bearerFor(owner);
        var runtime = createOnlineRuntime(workspace, owner, List.of("joined-wakeups-v1"));
        agent = createUserAgent(workspace, runtime, owner, "Observer");
        issue = createIssue("Main", Map.of());
    }

    private UUID createIssue(String title, Map<String, ?> fields) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("title", title);
        body.put("status", "in_progress");
        body.put("suppress_run", true);
        body.putAll(fields);
        return UUID.fromString(exchangeJson(post("/api/issues"), token, workspace, body, 201).path("id").asText());
    }

    private UUID register(Map<String, ?> fields) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("kind", "event");
        body.put("agent_id", agent);
        body.put("instruction", "Check current state");
        body.putAll(fields);
        return UUID.fromString(exchangeJson(post("/api/issues/" + issue + "/wakeups"), token, workspace, body, 201)
                .path("id").asText());
    }

    private int count(String sql, Object... params) {
        return jdbc.queryForObject(sql, Integer.class, params);
    }

    private int tasks(UUID rule) {
        return count("SELECT count(*) FROM agent_task_queue WHERE issue_id=? AND context->>'wakeup_id'=?", issue, rule.toString());
    }

    private int pending(UUID rule) {
        return count("SELECT count(*) FROM issue_wakeup_receipt WHERE wakeup_id=? AND processed_at IS NULL", rule);
    }

    private IssueWakeup read(UUID rule) {
        return jdbc.queryForObject("SELECT * FROM issue_wakeup WHERE id=?", IssueWakeup::read, rule);
    }

    private TaskRecord last(UUID rule) {
        return queue.getTask(read(rule).lastTask());
    }

    private void status(UUID id, String status) {
        jdbc.update("UPDATE issue SET status=? WHERE workspace_id=? AND id=?", status, workspace, id);
    }

    private void due(UUID rule) {
        jdbc.update("UPDATE issue_wakeup SET next_fire_at=now()-interval '2 hours' WHERE id=?", rule);
    }

    private void finish(UUID task) {
        jdbc.update("UPDATE agent_task_queue SET status='completed',completed_at=now() WHERE id=?", task);
    }

    @Test
    void schedulerSharesGoLeaseNamesAndRecurringRunsCoalesceMissedIntervals() throws Exception {
        for (String name : List.of("issue_wakeup_dispatch", "issue_child_event_sweep")) {
            var job = cronJobs.stream().filter(c -> name.equals(c.name())).toList();
            assertThat(job).hasSize(1);
            assertThat(job.getFirst().policy()).isEqualTo(CronJob.Policy.seconds(45, 60, 10));
            var plans = job.getFirst().planner().plans(Instant.ofEpochSecond(172), ignored -> java.util.Optional.empty());
            assertThat(plans).containsExactly(new CronJob.Plan(CronJob.Scope.GLOBAL, Instant.ofEpochSecond(150)));
        }
        UUID rule = register(Map.of("kind", "every", "interval_seconds", 600));
        due(rule);
        assertThat(jobs.tick(workspace)).isEqualTo(1);
        assertThat(read(rule).next()).isAfter(Instant.now());
        TaskRecord first = last(rule);
        assertThat(first.handoffNote()).contains("multica issue wakeup checkin", "time.due");
        assertThat(first.originatorSource()).isEqualTo("trigger_owner");
        assertThat(first.triggerEvidenceRefId()).isEqualTo(rule);
        assertThat(first.workflowStep()).isEqualTo("in_progress");
        due(rule);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(read(rule).fireCount()).isEqualTo(1);
        assertThat(json.readTree(last(rule).contextJson()).path("wakeup_evidence").path("facts")).hasSize(1);
        finish(first.id());
        due(rule);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(2);
        assertThat(read(rule).fireCount()).isEqualTo(2);
    }

    @Test
    void triggerReceiptsCoalesceAndMergeIntoOneUnclaimedTaskThenPauseAtCap() throws Exception {
        UUID rule = register(Map.of("mode", "continuous", "event_types", List.of("issue.status_changed"), "max_fires", 2));
        status(issue, "in_review");
        status(issue, "blocked");
        assertThat(pending(rule)).isEqualTo(1);
        jobs.tick(workspace);
        var task = last(rule);
        assertThat(task.handoffNote()).contains("Some trigger details were omitted", "coalesced_count");
        status(issue, "in_progress");
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(json.readTree(last(rule).contextJson()).path("wakeup_evidence").path("facts")).hasSize(2);
        finish(task.id());
        status(issue, "in_review");
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(2);
        assertThat(read(rule).enabled()).isFalse();
        assertThat(jdbc.queryForObject("SELECT paused_reason FROM issue_wakeup WHERE id=?", String.class, rule)).isEqualTo("max_fires");
        assertThat(dispatcher.checkClaim(last(rule), workspace)).isTrue();
        assertThat(dispatcher.checkClaim(last(rule), UuidV7.next())).isFalse();
        assertThat(pending(rule)).isZero();
    }

    @Test
    void onceConditionFiresOnlyOnTheObservedStateAndConcurrentDispatchIsIdempotent() throws Exception {
        UUID rule = register(Map.of("condition", Map.of("type", "issue_field", "field", "status", "value", "in_review")));
        jobs.tick(workspace);
        assertThat(tasks(rule)).isZero();
        status(issue, "in_review");
        var before = read(rule);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch start = new CountDownLatch(1);
            var futures = java.util.stream.IntStream.range(0, 5).mapToObj(n -> pool.submit(() -> {
                start.await();
                dispatcher.immediate(before);
                return null;
            })).toList();
            start.countDown();
            for (var future : futures) future.get();
        }
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(read(rule).enabled()).isFalse();
        assertThat(pending(rule)).isZero();
        assertThat(last(rule).handoffNote()).contains("condition.met", "in_review").doesNotContain("issue.status_changed");
        assertThat(count("SELECT count(*) FROM issue_wakeup_receipt WHERE wakeup_id=? AND event_type='condition.met'", rule))
                .isEqualTo(1);
        assertThat(dispatcher.checkClaim(last(rule), workspace)).isTrue();
        jdbc.update("DELETE FROM member WHERE workspace_id=? AND user_id=?", workspace, owner);
        assertThat(dispatcher.checkClaim(last(rule), workspace)).isFalse();
    }

    @Test
    void staleRevisionAndLostPermissionCannotStartWork() throws Exception {
        UUID rule = register(Map.of("kind", "at", "after_seconds", 10));
        due(rule);
        var stale = read(rule);
        jdbc.update("UPDATE issue_wakeup SET revision=revision+1 WHERE id=?", rule);
        dispatcher.dispatch(stale);
        assertThat(tasks(rule)).isZero();
        jdbc.update("UPDATE agent SET archived_at=now() WHERE id=?", agent);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isZero();
        assertThat(read(rule).disabled()).isNotNull();
    }

    @Test
    void expiredRuleWithWakeEmitsOneDeadlineAndKeepsAClaimableTask() throws Exception {
        UUID rule = register(Map.of("event_types", List.of("comment.created"), "expires_in_seconds", 60, "on_timeout", "wake"));
        jdbc.update("UPDATE issue_wakeup SET expires_at=now()-interval '1 minute' WHERE id=?", rule);
        jobs.tick(workspace);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(last(rule).handoffNote()).contains("wakeup.timeout");
        assertThat(read(rule).enabled()).isFalse();
        assertThat(dispatcher.checkClaim(last(rule), workspace)).isTrue();
        assertThat(count("SELECT count(*) FROM activity_log WHERE issue_id=? AND action='wakeup_timed_out'", issue)).isEqualTo(1);
    }

    @Test
    void staleChildEventsWakeAtStageFrontierThenAtCompletionWithoutDoubleDelivery() throws Exception {
        jdbc.update("UPDATE issue SET assignee_type='member',assignee_id=? WHERE id=?", owner, issue);
        UUID first = createIssue("First", Map.of("parent_issue_id", issue, "stage", 1));
        UUID second = createIssue("Second", Map.of("parent_issue_id", issue, "stage", 2, "status", "backlog"));
        status(first, "cancelled");
        jdbc.update("UPDATE issue_child_event SET created_at=now()-interval '1 hour' WHERE parent_id=?", issue);
        assertThat(children.sweep(workspace)).isEqualTo(1);
        assertThat(children.sweep(workspace)).isZero();
        assertThat(count("SELECT count(*) FROM inbox_item WHERE issue_id=? AND type='children_done' AND recipient_id=?", issue, owner))
                .isEqualTo(1);
        UUID rule = jdbc.queryForObject("SELECT id FROM issue_wakeup WHERE issue_id=? AND system_rule='child_done'", UUID.class, issue);
        assertThat(read(rule).state()).isEqualTo("stage:1");
        status(second, "done");
        children.process(workspace, issue);
        children.process(workspace, issue);
        assertThat(read(rule).state()).isEqualTo("all");
        assertThat(count("SELECT count(*) FROM inbox_item WHERE issue_id=? AND type='children_done' AND recipient_id=?", issue, owner))
                .isEqualTo(2);
        assertThat(pending(rule)).isZero();
    }

    @Test
    void blockerReleaseRedactsPrivateDependenciesAndHonorsCurrentAssignee() throws Exception {
        var project = createProject(workspace, "Private", "private", owner);
        UUID blocker = createIssue("Restricted name", Map.of());
        jdbc.update("UPDATE issue SET project_id=? WHERE id=?", project, blocker);
        jdbc.update("UPDATE issue SET assignee_type='agent',assignee_id=? WHERE id=?", agent, issue);
        jdbc.update("""
                INSERT INTO issue_blocker(workspace_id,issue_id,blocker_issue_id,created_by_type,created_by_id)
                VALUES(?,?,?,'member',?)
                """, workspace, issue, blocker, owner);
        var rule = jdbc.queryForObject("SELECT id FROM issue_wakeup WHERE issue_id=? AND system_rule='blockers_done'", UUID.class, issue);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isZero();
        status(blocker, "done");
        jobs.tick(workspace);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(last(rule).handoffNote()).contains("restricted", "ended").doesNotContain("Restricted name", blocker.toString());
        assertThat(read(rule).state()).isEqualTo("ready");
    }

    @Test
    void aWaitingRunReservesInputsOnlyUntilItStarts() throws Exception {
        UUID rule = register(Map.of("event_types", List.of("issue.status_changed")));
        TaskRecord ordinary = queue.enqueueIssueTask(IssueTaskEnqueueRequest.directAssign(workspace, issue, agent, "medium", owner));
        status(issue, "blocked");
        jobs.tick(workspace);
        assertThat(tasks(rule)).isZero();
        assertThat(pending(rule)).isEqualTo(1);
        jdbc.update("UPDATE agent_task_queue SET status='dispatched', dispatched_at=now() WHERE id=?", ordinary.id());
        TaskRecord claimed = queue.getTask(ordinary.id());
        tx.executeWithoutResult(status -> {
            assertThat(dispatcher.joinWaitingWakeups(claimed, workspace)).isNotNull();
            status.setRollbackOnly();
        });
        assertThat(count("SELECT count(*) FROM issue_wakeup_receipt WHERE wakeup_id=? AND task_id IS NOT NULL", rule)).isZero();
        assertThat(queue.getTask(ordinary.id()).contextJson()).isEqualTo(claimed.contextJson());
        JsonNode context = dispatcher.joinWaitingWakeups(claimed, workspace);
        assertThat(dispatcher.joinWaitingWakeups(queue.getTask(ordinary.id()), workspace)).isNull();
        assertThat(context.path("wakeup_joined").get(0).path("note").asText()).contains("issue.status_changed");
        jobs.tick(workspace);
        assertThat(read(rule).fireCount()).isZero();
        assertThat(pending(rule)).isEqualTo(1);
        jdbc.update("UPDATE agent_task_queue SET status='running',started_at=now() WHERE id=?", ordinary.id());
        jobs.tick(workspace);
        assertThat(read(rule).lastTask()).isEqualTo(ordinary.id());
        assertThat(read(rule).fireCount()).isEqualTo(1);
        assertThat(pending(rule)).isZero();
        assertThat(tasks(rule)).isZero();
    }

    @Test
    void cancelledReservationReleasesEvidenceForTheNextTick() throws Exception {
        UUID rule = register(Map.of("event_types", List.of("issue.status_changed")));
        TaskRecord ordinary = queue.enqueueIssueTask(IssueTaskEnqueueRequest.directAssign(workspace, issue, agent, "medium", owner));
        status(issue, "in_review");
        jdbc.update("UPDATE agent_task_queue SET status='dispatched',dispatched_at=now() WHERE id=?", ordinary.id());
        assertThat(dispatcher.joinWaitingWakeups(queue.getTask(ordinary.id()), workspace)).isNotNull();
        jdbc.update("UPDATE agent_task_queue SET status='cancelled',completed_at=now() WHERE id=?", ordinary.id());
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(last(rule).id()).isNotEqualTo(ordinary.id());
        assertThat(pending(rule)).isZero();
    }

    @Test
    void terminalTaskSnapshotAndRearmRespectClaimGenerationAndActiveRun() throws Exception {
        TaskRecord ordinary = queue.enqueueIssueTask(IssueTaskEnqueueRequest.directAssign(workspace, issue, agent, "medium", owner));
        finish(ordinary.id());
        UUID rule = register(Map.of("filter_task_id", ordinary.id(), "event_types", List.of("task.completed")));
        assertThat(pending(rule)).isEqualTo(1);
        assertThat(read(rule).enabled()).isFalse();
        jobs.tick(workspace);
        assertThat(last(rule).handoffNote()).contains("registration_snapshot", ordinary.id().toString());
        UUID first = last(rule).id();
        long revision = read(rule).revision();
        String enable = "/api/issues/" + issue + "/wakeups/" + rule + "/enable";
        exchangeJson(post(enable), token, workspace, Map.of("revision", revision), 400);
        exchangeJson(post(enable), token, workspace, Map.of("revision", revision, "rearm", true), 409);
        finish(first);
        exchangeJson(post(enable), token, workspace, Map.of("revision", revision, "rearm", true), 200);
        assertThat(dispatcher.checkClaim(queue.getTask(first), workspace)).isFalse();
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(2);
        assertThat(last(rule).id()).isNotEqualTo(first);
        assertThat(read(rule).revision()).isEqualTo(revision + 1);
    }

    @Test
    void commandRespectsCapacityAndRejectsSystemOnlyFlags() throws Exception {
        String path = "/api/issues/" + issue + "/wakeups";
        exchangeJson(post(path), token, workspace, Map.of("kind", "event", "agent_id", agent,
                "instruction", "Check", "condition", Map.of("type", "children_done", "each_stage", true)), 400);
        jdbc.update("""
                INSERT INTO issue_wakeup(id,workspace_id,issue_id,agent_id,created_by,instruction,kind,mode,event_types)
                SELECT gen_random_uuid(),?,?,?,?,'check','event','continuous',ARRAY['comment.created'] FROM generate_series(1,32)
                """, workspace, issue, agent, owner);
        var body = exchangeJson(post(path), token, workspace, Map.of("kind", "at", "after_seconds", 600,
                "agent_id", agent, "instruction", "Check"), 400);
        assertThat(body.toString()).contains("wakeup_capacity_exceeded", "32");
    }

    @Test
    void handoffSuppressesOnlyTheAssignedAgentAndLeavesOtherObservers() throws Exception {
        UUID first = register(Map.of("event_types", List.of("issue.assignee_changed")));
        UUID secondAgent = createUserAgent(workspace, createOnlineRuntime(workspace, owner, List.of()), owner, "Second");
        UUID observer = register(Map.of("agent_id", secondAgent, "event_types", List.of("issue.assignee_changed")));
        exchangeJson(put("/api/issues/" + issue), token, workspace, Map.of("assignee_type", "agent", "assignee_id", agent), 200);
        assertThat(pending(first)).isZero();
        assertThat(pending(observer)).isEqualTo(1);
        jobs.tick(workspace);
        assertThat(tasks(first)).isZero();
        assertThat(tasks(observer)).isEqualTo(1);
        assertThat(last(observer).agentId()).isEqualTo(secondAgent);
        assertThat(count("SELECT count(*) FROM agent_task_queue WHERE issue_id=? AND agent_id=?", issue, agent)).isEqualTo(1);
    }

    @Test
    void selfEventsAreAcknowledgedButExplicitAgentFiltersStillFire() throws Exception {
        UUID implicit = register(Map.of("event_types", List.of("issue.status_changed")));
        UUID explicit = register(Map.of("event_types", List.of("issue.status_changed"), "filter_agent_id", agent));
        tx.executeWithoutResult(tx -> {
            jdbc.queryForObject("SELECT set_config('multica.actor_type','agent',true)", String.class);
            jdbc.queryForObject("SELECT set_config('multica.actor_id',?,true)", String.class, agent.toString());
            status(issue, "in_review");
        });
        jobs.tick(workspace);
        assertThat(tasks(implicit)).isZero();
        assertThat(read(implicit).enabled()).isTrue();
        assertThat(pending(implicit)).isZero();
        assertThat(tasks(explicit)).isEqualTo(1);
    }

    @Test
    void otherIssueConditionCanResetAndFireAgain() throws Exception {
        UUID sibling = createIssue("Dependency", Map.of());
        UUID rule = register(Map.of("mode", "continuous",
                "condition", Map.of("type", "other_issue", "issue_id", sibling, "state", "ended")));
        assertThat(read(rule).condition().path("identifier").asText()).startsWith("WAKE-");
        jobs.tick(workspace);
        assertThat(tasks(rule)).isZero();
        status(sibling, "done");
        due(rule);
        jobs.tick(workspace);
        finish(last(rule).id());
        due(rule);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        status(sibling, "todo");
        due(rule);
        jobs.tick(workspace);
        assertThat(read(rule).state()).isEmpty();
        status(sibling, "cancelled");
        due(rule);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(2);
    }

    @Test
    void selfHostedChecksBaselineRecordsCurrentSuccessAndFiresForAnAdditionalCheckOnly() throws Exception {
        UUID pr = UuidV7.next(), connection = UuidV7.next();
        jdbc.update("""
                INSERT INTO vcs_pull_request(id,workspace_id,connection_id,provider,repo_owner,repo_name,pr_number,title,
                state,html_url,head_sha,pr_created_at,pr_updated_at)
                VALUES(?,?,?,'forgejo','org','repo',3,'Example','open','https://example.test/pr/3','a1',now(),now())
                """, pr, workspace, connection);
        jdbc.update("INSERT INTO issue_vcs_pull_request(issue_id,pull_request_id) VALUES(?,?)", issue, pr);
        jdbc.update("INSERT INTO vcs_commit_status(connection_id,sha,context,state) VALUES(?,'a1','lint','success')", connection);
        UUID rule = register(Map.of("condition", Map.of("type", "pull_request", "event", "checks_finished")));
        assertThat(read(rule).state()).endsWith("SUCCESS:1");
        due(rule);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isZero();
        jdbc.update("INSERT INTO vcs_commit_status(connection_id,sha,context,state) VALUES(?,'a1','unit','success')", connection);
        due(rule);
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(last(rule).handoffNote()).contains("condition.met", "forgejo", "success");
    }

    @Test
    void lockContentionPreservesInputsAndRetryReevaluatesCurrentState() throws Exception {
        UUID rule = register(Map.of("event_types", List.of("issue.status_changed")));
        status(issue, "in_review");
        IssueWakeup before = read(rule);
        tx.executeWithoutResult(status -> {
            jdbc.queryForObject("SELECT id FROM issue_wakeup_receipt WHERE wakeup_id=? FOR UPDATE", UUID.class, rule);
            assertThatThrownBy(() -> dispatcher.dispatch(before)).isInstanceOf(org.springframework.dao.DataAccessException.class);
        });
        assertThat(pending(rule)).isEqualTo(1);
        assertThat(tasks(rule)).isZero();
        assertThat(read(rule).fireCount()).isZero();
        jobs.tick(workspace);
        assertThat(tasks(rule)).isEqualTo(1);
        assertThat(pending(rule)).isZero();
    }
}
