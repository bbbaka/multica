package ai.multica.server.daemon;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.workers.ReplicaJob;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Sweeps are global. The opt-in database must be a separate, fully migrated test database. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"DATABASE_URL=${MULTICA_TEST_RUNTIME_DATABASE_URL}",
        "REDIS_URL=${MULTICA_TEST_REDIS_URL:}", "MULTICA_CLOUD_URL=", "JWT_SECRET=local-runtime-test",
        "MULTICA_JAVA_WORKERS=false", "MULTICA_RUNTIME_RECONNECT_GRACE=3h"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_RUNTIME_DATABASE_URL", matches = ".+")
class RuntimeWorkersDatabaseTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Capture {
        final List<WorkspaceEvent> events = new CopyOnWriteArrayList<>();
        @EventListener
        void receive(WorkspaceEvent event) {
            events.add(event);
        }
    }

    @Autowired Capture capture;
    @Autowired ObjectMapper json;
    @LocalServerPort int port;
    @Autowired JdbcTemplate db;
    @Autowired RuntimeWorkers workers;
    @Autowired RuntimeTaskRecovery recovery;
    @Autowired RuntimeGarbageCollector gc;
    @Autowired RuntimeChatRecovery chats;
    @Autowired DelegatedFailureRecovery delegated;
    @Autowired RuntimeRedisStores stores;
    @Autowired TaskQueueService queue;
    @Autowired PlatformTransactionManager transactions;
    @Autowired List<ReplicaJob> jobs;
    @Autowired(required = false) StringRedisTemplate redis;

    private final UUID workspace = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final List<UUID> runtimes = new ArrayList<>();
    private int number;

    @BeforeEach
    void setup() {
        String name = db.queryForObject("SELECT current_database()", String.class);
        assertThat(name).contains("runtime").contains("test");
        db.update("INSERT INTO \"user\" (id,name,email) VALUES (?, 'Worker', ?)", user, user + "@example.test");
        db.update("INSERT INTO workspace (id,name,slug,issue_prefix) VALUES (?,'Runtime',?,'RT')", workspace, "rt-" + workspace);
        db.update("INSERT INTO member (workspace_id,user_id,role) VALUES (?,?,'owner')", workspace, user);
    }

    @AfterEach
    void cleanup() {
        capture.events.removeIf(event -> event.workspaceId().equals(workspace));
        for (UUID runtime : runtimes) {
            stores.forgetLiveness(runtime);
            if (stores.isUsingRedis()) redis.delete("mul:claim:runtime:version:" + runtime);
        }
        for (String table : List.of("daemon_token", "doc", "chat_wakeup", "attachment", "task_token", "chat_task_supplement", "inbox_item", "activity_log")) {
            db.update("DELETE FROM " + table + " WHERE workspace_id=?", workspace);
        }
        for (String table : List.of("chat_draft_restore", "chat_message")) {
            db.update("DELETE FROM " + table + " WHERE chat_session_id IN (SELECT id FROM chat_session WHERE workspace_id=?)", workspace);
        }
        db.update("DELETE FROM task_message WHERE task_id IN (SELECT q.id FROM agent_task_queue q JOIN agent a ON a.id=q.agent_id WHERE a.workspace_id=?)", workspace);
        db.update("DELETE FROM agent_task_queue WHERE agent_id IN (SELECT id FROM agent WHERE workspace_id=?)", workspace);
        db.update("DELETE FROM squad_member WHERE squad_id IN (SELECT id FROM squad WHERE workspace_id=?)", workspace);
        for (String table : List.of("comment", "chat_session", "issue", "squad", "agent", "agent_runtime", "member")) {
            db.update("DELETE FROM " + table + " WHERE workspace_id=?", workspace);
        }
        db.update("DELETE FROM workspace WHERE id=?", workspace);
        db.update("DELETE FROM \"user\" WHERE id=?", user);
    }

    private UUID runtime(String status, int ageSeconds) {
        UUID id = UUID.randomUUID();
        db.update("""
                INSERT INTO agent_runtime (id,workspace_id,owner_id,provider,runtime_mode,name,status,last_seen_at)
                VALUES (?, ?, ?, 'codex', 'local', ?, ?, now() - make_interval(secs=>?))
                """, id, workspace, user, "runtime-" + id, status, ageSeconds);
        runtimes.add(id);
        return id;
    }

    private UUID agent(UUID runtime) {
        UUID id = UUID.randomUUID();
        db.update("INSERT INTO agent(id,name,workspace_id,owner_id,runtime_id,runtime_mode) VALUES (?,?,?,?,?,'local')",
                id, "agent-" + id, workspace, user, runtime);
        return id;
    }

    private UUID issue() {
        UUID id = UUID.randomUUID();
        db.update("""
                INSERT INTO issue(id,workspace_id,number,title,status,creator_type,creator_id)
                VALUES (?,?,?,'Recover work','in_progress','member',?)
                """, id, workspace, ++number, user);
        return id;
    }

    private UUID task(UUID agent, UUID issue, String status, int maxAttempts) {
        UUID id = UUID.randomUUID();
        db.update("""
                INSERT INTO agent_task_queue(id,agent_id,runtime_id,issue_id,status,max_attempts,originator_user_id,
                  accountable_user_id,created_at,dispatched_at,started_at,completed_at)
                SELECT ?,id,runtime_id,?,?,?,?,?,now()-interval '6 hours',
                  CASE WHEN ? IN ('dispatched','running') THEN now()-interval '10 minutes' END,
                  CASE WHEN ?='running' THEN now()-interval '5 hours' END,
                  CASE WHEN ? IN ('failed','completed','cancelled') THEN now() END
                FROM agent WHERE id=?
                """, id, issue, status, maxAttempts, user, user, status, status, status, agent);
        return id;
    }

    private String status(UUID id) {
        return db.queryForObject("SELECT status FROM agent_runtime WHERE id=?", String.class, id);
    }

    private int count(String sql, Object... args) {
        return db.queryForObject(sql, Integer.class, args);
    }

    private void parallel(Runnable first, Runnable second) throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> a = pool.submit(first);
            Future<?> b = pool.submit(second);
            a.get(60, TimeUnit.SECONDS);
            b.get(60, TimeUnit.SECONDS);
        }
    }

    @Test
    void schedulesAndLivenessGraceMatchTheDaemon() throws Exception {
        ReplicaJob work = jobs.stream().filter(j -> j.name().equals("runtime-sweeper")).findFirst().orElseThrow();
        assertThat(work.interval()).isEqualTo(Duration.ofSeconds(30)).isEqualTo(work.initialDelay());
        assertThat(jobs).filteredOn(j -> j.name().equals("runtime-gc")).extracting(ReplicaJob::interval)
                .containsExactly(Duration.ofHours(1));
        assertThat(jobs).filteredOn(j -> j.name().equals("delegated-failure-recovery")).extracting(ReplicaJob::interval)
                .containsExactly(Duration.ofMinutes(5));
        UUID expired = runtime("online", 300);
        UUID fresh = runtime("online", 5);
        UUID inGrace = task(agent(expired), issue(), "running", 2);
        work.action().run();
        assertThat(status(expired)).isEqualTo("offline");
        assertThat(status(fresh)).isEqualTo("online");
        assertThat(queue.getTask(inGrace).status()).isEqualTo("running");
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MULTICA_TEST_REDIS_URL", matches = ".+")
    void redisBatchKeepsLiveRuntimesAndExpiresOnlyMissingKeys() throws Exception {
        UUID first = runtime("online", 300);
        UUID last = runtime("online", 300);
        UUID lost = runtime("online", 300);
        assertThat(stores.isUsingRedis()).isTrue();
        stores.recordHeartbeat(first);
        stores.recordHeartbeat(last);
        assertThat(stores.liveRuntimeIds(List.of(first, lost, last))).containsExactlyInAnyOrder(first, last);
        parallel(workers::markOffline, workers::markOffline);
        assertThat(status(first)).isEqualTo("online");
        assertThat(status(last)).isEqualTo("online");
        assertThat(status(lost)).isEqualTo("offline");
        assertThat(stores.isAlive(first)).isTrue();
    }

    @Test
    void offlineFailureRetriesOnceAndReconnectExpiresOnlyWhileStillOffline() throws Exception {
        UUID rt = runtime("offline", 20000);
        UUID issue = issue();
        UUID failed = task(agent(rt), issue, "running", 2);
        parallel(() -> recovery.failOffline(10800), () -> recovery.failOffline(10800));
        assertThat(queue.getTask(failed).failureReason()).isEqualTo("runtime_offline");
        UUID child = db.queryForObject("SELECT id FROM agent_task_queue WHERE parent_task_id=?", UUID.class, failed);
        TaskRecord retry = queue.getTask(child);
        assertThat(retry.attempt()).isEqualTo(2);
        assertThat(retry.status()).isEqualTo("deferred");
        assertThat(retry.originatorUserId()).isEqualTo(user);
        assertThat(retry.fireAt()).isNotNull();
        db.update("UPDATE agent_task_queue SET fire_at=now()-interval '4 hours' WHERE id=?", child);
        db.update("UPDATE agent_runtime SET status='online' WHERE id=?", rt);
        recovery.expireReconnectRetries(10800);
        assertThat(queue.getTask(child).status()).isEqualTo("deferred");
        db.update("UPDATE agent_runtime SET status='offline' WHERE id=?", rt);
        recovery.expireReconnectRetries(10800);
        assertThat(queue.getTask(child).failureReason()).isEqualTo("runtime_reconnect_timeout");
        assertThat(db.queryForObject("SELECT status FROM issue WHERE id=?", String.class, issue)).isEqualTo("todo");
        assertThat(count("SELECT count(*) FROM comment WHERE source_task_id=? AND author_type='agent'", child)).isOne();
        assertThat(count("SELECT count(*) FROM comment WHERE source_task_id=?", failed)).isZero();
    }

    @Test
    void undeliveredPrecedesStaleAndFreshLeasesRemainIntact() {
        UUID rt = runtime("online", 0);
        UUID a = agent(rt);
        UUID lost = task(a, issue(), "dispatched", 2);
        UUID stale = task(a, issue(), "dispatched", 1);
        UUID preparing = task(a, issue(), "dispatched", 2);
        UUID running = task(a, issue(), "running", 2);
        db.update("UPDATE agent_task_queue SET first_dispatched_at=now()-interval '30 minutes' WHERE id IN (?,?)", lost, preparing);
        db.update("UPDATE agent_task_queue SET prepare_lease_expires_at=now()+interval '10 minutes' WHERE id=?", preparing);
        recovery.failUndelivered(10800);
        recovery.failStale(10800);
        assertThat(queue.getTask(lost).error()).isEqualTo("task could not be delivered to its runtime");
        assertThat(count("SELECT count(*) FROM agent_task_queue WHERE parent_task_id=? AND status='queued'", lost)).isOne();
        assertThat(queue.getTask(stale).error()).isEqualTo("task timed out");
        assertThat(queue.getTask(preparing).status()).isEqualTo("dispatched");
        assertThat(queue.getTask(running).status()).isEqualTo("running");
    }

    @Test
    void queueExpiryExcludesWakeupsAndLiveBacklogsAndMuseRequiresConfirmation() {
        UUID offline = agent(runtime("offline", 20000));
        UUID wakeup = task(offline, issue(), "queued", 2);
        UUID expired = task(offline, issue(), "queued", 2);
        UUID active = task(agent(runtime("online", 0)), issue(), "queued", 2);
        UUID muse = task(offline, issue(), "running", 2);
        db.update("UPDATE agent_task_queue SET context=jsonb_build_object('wakeup_id', gen_random_uuid()) WHERE id=?", wakeup);
        db.update("UPDATE agent_task_queue SET result=jsonb_build_object('process_cleanup_capability','museapp-process-cleanup-v1') WHERE id=?", muse);
        recovery.failOffline(10800);
        recovery.expireQueued(10800);
        assertThat(queue.getTask(wakeup).status()).isEqualTo("queued");
        assertThat(queue.getTask(active).status()).isEqualTo("queued");
        assertThat(queue.getTask(expired).failureReason()).isEqualTo("queued_expired");
        assertThat(queue.getTask(muse).failureReason()).isEqualTo("cleanup_unconfirmed");
        assertThat(count("SELECT count(*) FROM agent_task_queue WHERE parent_task_id IN (?,?)", muse, expired)).isZero();
    }

    private void awaitBlockedByCurrentTransaction(Future<?> sweep) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline && !sweep.isDone()) {
            int waiting = count("""
                    SELECT count(*) FROM pg_locks WHERE NOT granted
                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
                    """);
            if (waiting > 0) return;
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        throw new AssertionError("The concurrent sweep never waited on the fixture row");
    }

    @Test
    void staleWriteRechecksHeartbeatAfterWaitingForRegistration() throws Exception {
        UUID id = runtime("online", 400);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> sweep = new TransactionTemplate(transactions).execute(status -> {
                db.queryForObject("SELECT id FROM agent_runtime WHERE id=? FOR UPDATE", UUID.class, id);
                Future<?> future = pool.submit(workers::markOffline);
                awaitBlockedByCurrentTransaction(future);
                db.update("UPDATE agent_runtime SET last_seen_at=now() WHERE id=?", id);
                return future;
            });
            sweep.get(60, TimeUnit.SECONDS);
        }
        assertThat(status(id)).isEqualTo("online");
    }

    @Test
    void gcPermitsEnqueueKeyShareWhileWaitingForAgentAndRechecksArchive() throws Exception {
        UUID rt = runtime("offline", 8 * 86400);
        UUID a = agent(rt);
        db.update("UPDATE agent SET archived_at=now() WHERE id=?", a);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> sweep = new TransactionTemplate(transactions).execute(status -> {
                db.queryForObject("SELECT id FROM agent WHERE id=? FOR UPDATE", UUID.class, a);
                Future<?> future = pool.submit(gc::sweep);
                awaitBlockedByCurrentTransaction(future);
                // Match lock_task_owner_rows while GC waits for the agent. FOR UPDATE would deadlock.
                db.queryForObject("SELECT id FROM agent_runtime WHERE id=? FOR KEY SHARE NOWAIT", UUID.class, rt);
                db.update("UPDATE agent SET archived_at=NULL WHERE id=?", a);
                return future;
            });
            sweep.get(60, TimeUnit.SECONDS);
        }
        assertThat(status(rt)).isEqualTo("offline");
        assertThat(db.queryForObject("SELECT runtime_id FROM agent WHERE id=?", UUID.class, a)).isEqualTo(rt);
    }

    @Test
    void gcLeavesRecentAndBusyRuntimesAndPreservesTerminalHistory() throws Exception {
        UUID old = runtime("offline", 8 * 86400);
        UUID recent = runtime("offline", 6 * 86400);
        UUID busy = runtime("offline", 8 * 86400);
        UUID active = runtime("offline", 8 * 86400);
        UUID oldAgent = agent(old);
        UUID busyAgent = agent(busy);
        agent(active);
        UUID history = task(oldAgent, issue(), "completed", 1);
        UUID running = task(busyAgent, issue(), "running", 1);
        db.update("UPDATE agent SET archived_at=now() WHERE id IN (?,?)", oldAgent, busyAgent);
        parallel(gc::sweep, gc::sweep);
        assertThat(count("SELECT count(*) FROM agent_runtime WHERE id=?", old)).isZero();
        assertThat(status(recent)).isEqualTo("offline");
        assertThat(status(busy)).isEqualTo("offline");
        assertThat(status(active)).isEqualTo("offline");
        assertThat(queue.getTask(history).runtimeId()).isNull();
        assertThat(queue.getTask(running).status()).isEqualTo("running");
        assertThat(count("SELECT count(*) FROM agent WHERE id=? AND runtime_id IS NULL", oldAgent)).isOne();
    }

    private UUID cancelledChat(boolean hasTranscript) {
        UUID a = agent(runtime("online", 0));
        UUID session = UUID.randomUUID();
        db.update("INSERT INTO chat_session(id,workspace_id,agent_id,creator_id) VALUES (?,?,?,?)", session, workspace, a, user);
        UUID task = task(a, null, "cancelled", 1);
        db.update("""
                UPDATE agent_task_queue SET chat_session_id=?, initiator_user_id=?,chat_input_task_id=id,
                started_at=now()-interval '10 minutes', chat_finalize_deferred_at=now()-interval '2 minutes' WHERE id=?
                """, session, user, task);
        db.update("INSERT INTO chat_message(chat_session_id,task_id,role,content) VALUES (?,?,'user','draft')", session, task);
        if (hasTranscript) db.update("INSERT INTO task_message(task_id,seq,type) VALUES (?,1,'text')", task);
        return task;
    }

    @Test
    void deferredChatClaimIsAtomicAndPreservesDraftAttachmentsOrTranscript() throws Exception {
        UUID empty = cancelledChat(false);
        UUID started = cancelledChat(true);
        UUID hiddenInput = cancelledChat(false);
        db.update("UPDATE chat_message SET message_kind='wakeup' WHERE task_id=?", hiddenInput);
        UUID wakeup = cancelledChat(false);
        db.update("UPDATE agent_task_queue SET context=jsonb_build_object('wakeup_id',gen_random_uuid()) WHERE id=?", wakeup);
        UUID attachment = UUID.randomUUID();
        db.update("""
                INSERT INTO attachment(id,workspace_id,chat_message_id,uploader_type,uploader_id,url,filename,size_bytes,content_type)
                SELECT ?,?,id,'member',?,'local','local.txt',12,'text/plain' FROM chat_message WHERE task_id=?
                """, attachment, workspace, user, empty);
        parallel(chats::finalizeDeferred, () -> chats.finalizeTask(empty));
        chats.finalizeTask(started);
        assertThat(count("SELECT count(*) FROM chat_draft_restore WHERE task_id=? AND content='draft' AND ?=ANY(attachment_ids)", empty, attachment)).isOne();
        assertThat(count("SELECT count(*) FROM attachment WHERE id=? AND chat_message_id IS NULL", attachment)).isOne();
        assertThat(count("SELECT count(*) FROM chat_message WHERE task_id=?", empty)).isZero();
        assertThat(count("SELECT count(*) FROM chat_message WHERE task_id=? AND role='assistant' AND content='Stopped.'", started)).isOne();
        assertThat(count("SELECT count(*) FROM chat_draft_restore WHERE task_id IN (?,?)", started, wakeup)).isZero();
        assertThat(count("SELECT count(*) FROM chat_message WHERE task_id=? AND role='user'", wakeup)).isOne();
        assertThat(count("SELECT count(*) FROM chat_draft_restore WHERE task_id=?", hiddenInput)).isZero();
        assertThat(count("SELECT count(*) FROM chat_message WHERE task_id=? AND role='assistant' AND content='Stopped.'", hiddenInput)).isOne();
        assertThat(queue.getTask(empty).chatFinalizeDeferredAt()).isNull();
    }

    private UUID delegatedTask(UUID coordinator, UUID issue) {
        UUID source = task(coordinator, issue, "completed", 1);
        UUID failed = task(agent(runtime("offline", 30000)), issue, "failed", 1);
        db.update("""
                UPDATE agent_task_queue SET delegated_from_task_id=?, failure_reason='timeout',
                error='diagnostic text' WHERE id=?
                """, source, failed);
        return failed;
    }

    @Test
    void concurrentDelegatedReplayExhaustsOnceAndNotifiesOnlyTheAccountableMember() throws Exception {
        UUID issue = issue();
        UUID coordinator = agent(runtime("online", 0));
        UUID failed = delegatedTask(coordinator, issue);
        parallel(() -> delegated.recover(failed), () -> delegated.recover(failed));
        UUID comment = db.queryForObject("SELECT id FROM comment WHERE source_task_id=? AND type='progress_update'", UUID.class, failed);
        for (int i = 1; i <= 3; i++) {
            UUID queued = db.queryForObject("""
                    SELECT id FROM agent_task_queue WHERE trigger_evidence_kind='delegated_failure' AND
                      trigger_evidence_ref_id=? AND status='queued' AND agent_id=?
                    """, UUID.class, failed, coordinator);
            TaskRecord next = queue.getTask(queued);
            assertThat(next.triggerCommentId()).isEqualTo(comment);
            assertThat(next.delegatedFromTaskId()).isEqualTo(failed);
            assertThat(next.originatorUserId()).isEqualTo(user);
            assertThat(next.accountableUserId()).isEqualTo(user);
            assertThat(next.triggerSummary()).doesNotContain("diagnostic text");
            db.update("UPDATE agent_task_queue SET status='failed',completed_at=now() WHERE id=?", queued);
            parallel(delegated::sweep, delegated::sweep);
        }
        assertThat(count("SELECT count(*) FROM agent_task_queue WHERE trigger_evidence_ref_id=?", failed)).isEqualTo(3);
        assertThat(count("SELECT count(*) FROM comment WHERE id=? AND recovery_settled_at IS NOT NULL", comment)).isOne();
        assertThat(count("SELECT count(*) FROM comment WHERE source_task_id=? AND type='system'", failed)).isOne();
        assertThat(count("SELECT count(*) FROM inbox_item WHERE issue_id=? AND recipient_id=? AND severity='action_required'", issue, user)).isOne();
    }

    @Test
    void backlogDefersRecoveryAndReopenCoalescesWithPendingCoordinator() {
        UUID issue = issue();
        UUID coordinator = agent(runtime("online", 0));
        UUID failed = delegatedTask(coordinator, issue);
        UUID root = UUID.randomUUID();
        db.update("""
                INSERT INTO comment(id,issue_id,workspace_id,author_type,author_id,content)
                VALUES (?,?,?,'member',?,'Current thread')
                """, root, issue, workspace, user);
        db.update("UPDATE agent_task_queue SET trigger_comment_id=? WHERE id=?", root, failed);
        db.update("UPDATE issue SET status='backlog' WHERE id=?", issue);
        delegated.recover(failed);
        assertThat(count("SELECT count(*) FROM agent_task_queue WHERE trigger_evidence_ref_id=?", failed)).isZero();
        UUID queued = task(coordinator, issue, "queued", 1);
        db.update("UPDATE agent_task_queue SET trigger_comment_id=? WHERE id=?", root, queued);
        UUID unrelated = task(coordinator, issue, "queued", 1);
        db.update("UPDATE issue SET status='todo' WHERE id=?", issue);
        delegated.sweep();
        UUID comment = db.queryForObject("SELECT id FROM comment WHERE source_task_id=?", UUID.class, failed);
        assertThat(queue.getTask(queued).triggerCommentId()).isEqualTo(comment);
        assertThat(queue.getTask(queued).coalescedCommentIds()).contains(root);
        assertThat(queue.getTask(unrelated).triggerCommentId()).isNull();
        assertThat(count("SELECT count(*) FROM agent_task_queue WHERE trigger_evidence_ref_id=?", failed)).isZero();
    }

    private String daemon(UUID rt) {
        String token = DaemonRuntimeCatalog.generateDaemonToken();
        String daemon = "runtime-" + rt;
        db.update("UPDATE agent_runtime SET daemon_id=? WHERE id=?", daemon, rt);
        db.update("""
                INSERT INTO daemon_token(token_hash,workspace_id,owner_id,daemon_id,expires_at)
                VALUES (?,?,?,?,now()+interval '1 hour')
                """, AccountPolicy.hash(token), workspace, user, daemon);
        return token;
    }

    private JsonNode post(String token, String path, Map<String, Object> body, int status) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/daemon/" + path))
                    .header("Content-Type", "application/json").header("Authorization", "Bearer " + token)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body))).build();
            var result = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(result.statusCode()).isEqualTo(status);
            return json.readTree(result.body());
        }
    }

    private List<WorkspaceEvent> taskEvents(String type, UUID id) {
        return capture.events.stream().filter(e -> e.workspaceId().equals(workspace) && e.type().equals(type)
                && id.toString().equals(e.payload().get("task_id"))).toList();
    }

    @Test
    void liveDaemonFailureAndRepeatedOrphanRecoveryPublishOncePerTransition() throws Exception {
        UUID rt = runtime("online", 0);
        String token = daemon(rt);
        String other = daemon(runtime("online", 0));
        UUID a = agent(rt);
        UUID issue = issue();
        UUID coordinator = agent(runtime("online", 0));
        UUID source = task(coordinator, issue, "completed", 2);
        UUID failed = task(a, issue, "running", 2);
        db.update("UPDATE agent_task_queue SET delegated_from_task_id=? WHERE id=?", source, failed);
        String path = "tasks/" + failed + "/fail";
        Map<String, Object> failure = Map.of("failure_reason", "iteration_limit", "error", "Task stopped");
        post(other, path, failure, 404);
        assertThat(queue.getTask(failed).status()).isEqualTo("running");
        assertThat(post(token, path, failure, 200).path("status").asText()).isEqualTo("failed");
        post(token, path, failure, 200);
        UUID resumed = db.queryForObject("SELECT id FROM agent_task_queue WHERE trigger_evidence_ref_id=?", UUID.class, failed);
        assertThat(queue.getTask(resumed).delegatedFromTaskId()).isEqualTo(failed);
        assertThat(taskEvents("task:failed", failed)).hasSize(1);
        assertThat(taskEvents("task:queued", resumed)).hasSize(1);

        UUID orphan = task(a, issue(), "running", 2);
        UUID exhausted = task(a, issue(), "running", 1);
        db.update("UPDATE agent_task_queue SET delegated_from_task_id=? WHERE id=?", source, exhausted);
        String recover = "runtimes/" + rt + "/recover-orphans";
        post(other, recover, Map.of(), 404);
        JsonNode report = post(token, recover, Map.of(), 200);
        assertThat(report.path("orphaned").asInt()).isEqualTo(2);
        assertThat(report.path("retried").asInt()).isOne();
        assertThat(post(token, recover, Map.of(), 200).path("orphaned").asInt(-1)).isZero();
        UUID child = db.queryForObject("SELECT id FROM agent_task_queue WHERE parent_task_id=?", UUID.class, orphan);
        assertThat(taskEvents("task:queued", child)).hasSize(1);
        assertThat(taskEvents("task:failed", orphan)).singleElement().satisfies(event ->
                assertThat(event.payload()).containsEntry("retry_pending", true).doesNotContainKey("error"));
        assertThat(taskEvents("task:failed", exhausted)).hasSize(1);
        assertThat(count("SELECT count(*) FROM comment WHERE source_task_id=? AND type='progress_update'", exhausted)).isOne();
        assertThat(count("SELECT count(*) FROM comment WHERE source_task_id=?", orphan)).isZero();
    }

    @Test
    void liveNetworkRetryDefersLastAttemptAndSuppressesPrematureDelegation() throws Exception {
        UUID rt = runtime("online", 0);
        UUID issue = issue();
        UUID source = task(agent(runtime("online", 0)), issue, "completed", 1);
        UUID task = task(agent(rt), issue, "running", 2);
        db.update("UPDATE agent_task_queue SET delegated_from_task_id=?,attempt=2 WHERE id=?", source, task);
        String token = daemon(rt);
        post(token, "tasks/" + task + "/fail", Map.of("error", "network failure",
                "failure_reason", "agent_error.provider_network"), 200);
        UUID child = db.queryForObject("SELECT id FROM agent_task_queue WHERE parent_task_id=?", UUID.class, task);
        TaskRecord row = queue.getTask(child);
        assertThat(row.status()).isEqualTo("deferred");
        assertThat(row.maxAttempts()).isEqualTo(3);
        assertThat(row.attempt()).isEqualTo(3);
        assertThat(row.fireAt()).isNotNull();
        assertThat(taskEvents("task:queued", child)).isEmpty();
        assertThat(taskEvents("task:failed", task)).singleElement().satisfies(e ->
                assertThat(e.payload()).containsEntry("retry_pending", true).doesNotContainKey("error"));
        assertThat(count("SELECT count(*) FROM comment WHERE source_task_id=?", task)).isZero();
    }

    private UUID chatTask(UUID agent, UUID session, UUID owner) {
        UUID task = task(agent, null, "running", 1);
        db.update("UPDATE agent_task_queue SET chat_session_id=?,chat_input_task_id=COALESCE(?,id) WHERE id=?",
                session, owner, task);
        return task;
    }

    @Test
    void restrictedTranscriptPublishesInOrderWithRedactionAndPrivateRecipient() throws Exception {
        UUID rt = runtime("online", 0);
        UUID a = agent(rt);
        UUID session = UUID.randomUUID();
        db.update("UPDATE agent SET tool_details_visibility='restricted' WHERE id=?", a);
        db.update("INSERT INTO chat_session(id,workspace_id,agent_id,creator_id,title) VALUES (?,?,?,?,'Active chat')",
                session, workspace, a, user);
        UUID task = chatTask(a, session, null);
        String token = daemon(rt);
        String path = "tasks/" + task + "/";
        Map<String, Object> batch = Map.of("messages", List.of(
                Map.of("seq", 2, "type", "tool_result", "tool", "fixture", "call_id", "call-1", "idempotency_key", "seq:2",
                        "input", Map.of("args", List.of("token=example")), "output", "password=fixture", "output_truncated", false),
                Map.of("seq", 1, "type", "text", "content", "Visible text", "idempotency_key", "seq:1",
                        "created_at", "2001-01-01T00:00:00Z")));
        post(token, path + "messages", Map.of("messages", List.of(Map.of("seq", 1, "type", "text",
                "idempotency_key", "é".repeat(257)))), 400);
        post(token, path + "messages", batch, 200);
        post(token, path + "messages", batch, 200);
        var published = taskEvents("task:message", task);
        assertThat(published).hasSize(2);
        assertThat(count("SELECT count(DISTINCT created_at) FROM task_message WHERE task_id=?", task)).isOne();
        assertThat(published.getFirst().payload()).containsEntry("content", "Visible text").containsEntry("seq", 1);
        assertThat(published.getLast().payload()).containsEntry("seq", 2).containsEntry("output_truncated", false)
                .containsEntry("output", "[REDACTED CREDENTIAL]").containsEntry("call_id", "call-1")
                .containsEntry("input", Map.of("args", List.of("[REDACTED CREDENTIAL]")));
        for (var event : published) {
            assertThat(event.actorType()).isEqualTo("system");
            assertThat(event.actorId()).isNull();
            assertThat(event.memberPrivateUserId()).isEqualTo(user);
            assertThat(event.payload()).doesNotContainKeys("id", "issue_id");
        }
        assertThat(count("SELECT count(*) FROM task_message WHERE task_id=? AND output='[REDACTED CREDENTIAL]'", task)).isOne();
        Map<String, Object> reply = Map.of("output", "Answer\n\n```quick-actions\n[]\n```");
        post(token, path + "complete", reply, 200);
        post(token, path + "complete", reply, 200);
        assertThat(taskEvents("chat:done", task)).singleElement().satisfies(event -> {
            assertThat(event.memberPrivateUserId()).isEqualTo(user);
            assertThat(event.actorType()).isEqualTo("system");
            assertThat(event.payload()).containsEntry("content", "Answer").containsKeys("message_id", "created_at")
                    .containsEntry("notification", Map.of("workspace_id", workspace.toString(), "title", "Active chat"));
        });
        assertThat(taskEvents("task:completed", task)).singleElement().satisfies(event ->
                assertThat(event.memberPrivateUserId()).isEqualTo(user));
    }

    @Test
    void silentWakeupUsesOriginalInputOnRetryAndOrdinaryEmptyCompletionIsVisible() throws Exception {
        UUID rt = runtime("online", 0);
        UUID a = agent(rt);
        UUID session = UUID.randomUUID();
        db.update("INSERT INTO chat_session(id,workspace_id,agent_id,creator_id) VALUES (?,?,?,?)", session, workspace, a, user);
        String token = daemon(rt);
        for (boolean checked : List.of(true, false)) {
            UUID root = task(a, null, "failed", 1);
            UUID turn = chatTask(a, session, root);
            db.update("UPDATE agent_task_queue SET retry_of_task_id=? WHERE id=?", root, turn);
            UUID wakeup = UUID.randomUUID();
            db.update("""
                    INSERT INTO chat_wakeup(id,workspace_id,chat_session_id,agent_id,requester_id,title,instruction,
                        kind,interval_seconds,next_eval_at,expires_at,last_task_id,last_checkin_task_id)
                    VALUES (?,?,?,?,?,'Recheck','Synthetic check','check',600,now(),now()+interval '1 hour',?,?)
                    """, wakeup, workspace, session, a, user, root, checked ? root : null);
            db.update("""
                    INSERT INTO chat_message(chat_session_id,task_id,role,content,message_kind,wakeup_id)
                    VALUES (?,?,'user','Hidden input','wakeup',?)
                    """, session, root, wakeup);
            post(token, "tasks/" + turn + "/complete", Map.of("output", checked ? "A quiet check" : ""), 200);
            assertThat(count("SELECT count(*) FROM chat_message WHERE task_id IN (?,?)", turn, root)).isZero();
            assertThat(taskEvents("chat:done", turn)).singleElement().satisfies(event -> {
                assertThat(event.memberPrivateUserId()).isEqualTo(user);
                assertThat(event.payload()).doesNotContainKeys("message_id", "content", "notification");
            });
        }
        UUID direct = chatTask(a, session, null);
        db.update("INSERT INTO chat_message(chat_session_id,task_id,role,content) VALUES (?,?,'user','hello')", session, direct);
        post(token, "tasks/" + direct + "/complete", Map.of("output", ""), 200);
        assertThat(taskEvents("chat:done", direct)).singleElement().satisfies(event ->
                assertThat(event.payload()).containsEntry("message_kind", "no_response").doesNotContainKey("notification"));
    }

    @Test
    void privateDocumentMessagesUseOwnerAndDeletedDocumentFallsBackToOriginator() throws Exception {
        UUID rt = runtime("online", 0);
        UUID a = agent(rt);
        String token = daemon(rt);
        UUID doc = UUID.randomUUID();
        UUID owner = UUID.randomUUID();
        db.update("""
                INSERT INTO doc(id,workspace_id,created_by_type,created_by_id,updated_by_type,updated_by_id,visibility,owner_id)
                VALUES (?,?,'member',?,'member',?,'private',?)
                """, doc, workspace, owner, owner, owner);
        UUID task = task(a, null, "running", 1);
        db.update("UPDATE agent_task_queue SET doc_id=?,context=jsonb_build_object('type','doc_comment','workspace_id',?::uuid) WHERE id=?",
                doc, workspace, task);
        String path = "tasks/" + task + "/messages";
        for (int seq = 1; seq <= 3; seq++) {
            post(token, path, Map.of("messages", List.of(Map.of("seq", seq, "type", "text", "content", "private"))), 200);
            if (seq == 1) db.update("DELETE FROM doc WHERE id=?", doc);
            if (seq == 2) db.update("UPDATE agent_task_queue SET originator_user_id=NULL WHERE id=?", task);
        }
        assertThat(taskEvents("task:message", task)).extracting(WorkspaceEvent::memberPrivateUserId)
                .containsExactly(owner, user);
        assertThat(count("SELECT count(*) FROM task_message WHERE task_id=?", task)).isEqualTo(3);
    }
}
