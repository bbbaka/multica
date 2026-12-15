package ai.multica.server.tasks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * MUL-9501 row-lock interleaving integration tests verifying that concurrent {@code enqueueChatTask}
 * (locking {@code chat_session -> agent FOR UPDATE -> lock_task_owner_rows FOR KEY SHARE}) and
 * {@code lockAgentRuntimeForClaimDelivery} ({@code FOR NO KEY UPDATE} on {@code agent_runtime -> agent})
 * never deadlock with PostgreSQL {@code 40P01}.
 */
@SpringBootTest(properties = {
    "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
    "REDIS_URL=",
    "MULTICA_CLOUD_URL=",
    "JWT_SECRET=task-queue-concurrency-test-secret",
    "ACCESS_ALLOWED_EMAILS=",
    "MULTICA_JAVA_DOMAIN_LISTENERS=false",
    "spring.datasource.hikari.maximum-pool-size=20"
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Timeout(value = 3, unit = TimeUnit.MINUTES)
class TaskQueueConcurrencyTest {

    @Autowired private TaskQueueService taskQueueService;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private PlatformTransactionManager transactionManager;

    private TransactionTemplate newTx;
    private UUID workspace;
    private UUID ownerUser;
    private UUID runtime;
    private UUID agent;
    private List<UUID> chatSessions;

    @BeforeEach
    void setUp() {
        newTx = new TransactionTemplate(transactionManager);
        newTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);

        workspace = UUID.randomUUID();
        ownerUser = UUID.randomUUID();
        runtime = UUID.randomUUID();
        agent = UUID.randomUUID();
        chatSessions = new ArrayList<>();

        newTx.executeWithoutResult(tx -> {
            jdbc.update(
                    "INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'MUL-9501', ?, 'LCK')",
                    workspace,
                    "lock-" + workspace);
            jdbc.update(
                    "INSERT INTO \"user\" (id, name, email) VALUES (?, 'Owner', ?)",
                    ownerUser,
                    ownerUser + "@example.test");
            jdbc.update(
                    "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')",
                    workspace,
                    ownerUser);
            jdbc.update(
                    """
                    INSERT INTO agent_runtime (id, workspace_id, name, runtime_mode, provider, status, owner_id)
                    VALUES (?, ?, 'Lock Runtime', 'local', 'claude', 'online', ?)
                    """,
                    runtime,
                    workspace,
                    ownerUser);
            jdbc.update(
                    """
                    INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status)
                    VALUES (?, ?, 'Lock Agent', 'local', ?, ?, 'idle')
                    """,
                    agent,
                    workspace,
                    runtime,
                    ownerUser);
            for (int i = 0; i < 12; i++) {
                UUID sessionId = UUID.randomUUID();
                jdbc.update(
                        "INSERT INTO chat_session (id, workspace_id, agent_id, creator_id, status) VALUES (?, ?, ?, ?, 'active')",
                        sessionId,
                        workspace,
                        agent,
                        ownerUser);
                chatSessions.add(sessionId);
            }
        });
    }

    @AfterEach
    void tearDown() {
        newTx.executeWithoutResult(tx -> {
            jdbc.execute("SET LOCAL multica.workspace_teardown = 'on'");
            jdbc.update("DELETE FROM agent_task_queue WHERE agent_id = ?", agent);
            jdbc.update("DELETE FROM issue WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM squad WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM chat_session WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent_runtime WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM member WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM search_index_change WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM workspace WHERE id = ?", workspace);
            jdbc.update("DELETE FROM \"user\" WHERE id = ?", ownerUser);
        });
    }

    @Test
    void workflowRevisionSurvivesConcurrentReplayAndAnOccupiedSlot() throws Exception {
        UUID squad = jdbc.queryForObject("""
                INSERT INTO squad (workspace_id, name, leader_id, creator_id) VALUES (?, 'Team', ?, ?) RETURNING id
                """, UUID.class, workspace, agent, ownerUser);
        UUID issue = jdbc.queryForObject("""
                INSERT INTO issue (workspace_id, title, status, number, creator_type, creator_id, assignee_type, assignee_id)
                VALUES (?, 'Next step', 'in_review', 1, 'member', ?, 'squad', ?) RETURNING id
                """, UUID.class, workspace, ownerUser, squad);
        var pending = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.directAssign(workspace, issue, agent, "none", ownerUser));
        var request = new IssueTaskEnqueueRequest(workspace, issue, agent, "none", RunOrigin.DERIVED,
                ownerUser, null, List.of(), false, true, squad, "Check the result.", "in_review", 2L,
                false, false, null, null, false);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Boolean>> attempts = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                attempts.add(pool.submit(() -> {
                    start.await();
                    try {
                        taskQueueService.enqueueIssueTask(request);
                        return true;
                    } catch (DuplicatePendingTaskException replay) {
                        return false;
                    }
                }));
            }
            start.countDown();
            int accepted = 0;
            for (Future<Boolean> attempt : attempts) {
                if (attempt.get()) accepted++;
            }
            assertThat(accepted).isOne();
        }

        String stage = """
                SELECT status FROM agent_task_queue WHERE issue_id=? AND is_leader_task AND squad_id=?
                  AND workflow_step='in_review' AND context->>'workflow_handoff_revision'='2'
                  AND handoff_note='Check the result.' AND fire_at<=now()
                """;
        assertThat(jdbc.queryForList(stage, String.class, issue, squad)).containsExactly("deferred");
        jdbc.update("UPDATE agent_task_queue SET status='completed' WHERE id=?", pending.id());
        assertThat(taskQueueService.promoteDueTasks(runtime)).extracting(TaskRecord::workflowStep)
                .containsExactly("in_review");
        assertThat(jdbc.queryForList(stage, String.class, issue, squad)).containsExactly("queued");

        jdbc.update("UPDATE agent_task_queue SET status='completed', workflow_step='done' WHERE issue_id=?", issue);
        assertThatThrownBy(() -> taskQueueService.enqueueIssueTask(request))
                .isInstanceOf(DuplicatePendingTaskException.class);
        var revisit = new IssueTaskEnqueueRequest(workspace, issue, agent, "none", RunOrigin.DERIVED,
                ownerUser, null, List.of(), false, true, squad, null, "in_review", 4L,
                false, false, null, null, false);
        taskQueueService.enqueueIssueTask(revisit);
        assertThat(jdbc.queryForList("""
                SELECT context->>'workflow_handoff_revision' FROM agent_task_queue
                WHERE issue_id=? AND status='queued' AND squad_id=?
                """, String.class, issue, squad)).containsExactly("4");
    }

    @Test
    void forcedReverseOrderInterleavingBetweenEnqueueChatTaskAndClaimDeliveryProducesZero40P01Deadlock()
            throws Exception {
        UUID chatSession = chatSessions.get(0);
        CountDownLatch runtimeLocked = new CountDownLatch(1);
        AtomicReference<Integer> claimGatePid = new AtomicReference<>();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<TaskRecord> enqueueFuture = newTx.execute(barrierTx -> {
                // Hold FOR UPDATE on workspace so enqueueChatTask acquires chat_session + agent FOR UPDATE
                // and then pauses inside lock_task_owner_rows on workspace FOR KEY SHARE, right BEFORE
                // locking agent_runtime FOR KEY SHARE.
                Integer barrierPid = jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
                jdbc.queryForObject(
                        "SELECT id FROM workspace WHERE id = ? FOR UPDATE", UUID.class, workspace);

                Future<TaskRecord> send = executor.submit(() -> taskQueueService.enqueueChatTask(
                        ChatTaskEnqueueRequest.directSend(workspace, chatSession, agent, ownerUser)));

                // Wait until enqueueChatTask is blocked on our workspace FOR UPDATE lock (so it already holds agent FOR UPDATE).
                waitForBlockedWaiter(barrierPid, send);

                // Now start the claim-delivery gate in reverse order:
                // 1) lockAgentRuntimeForClaimDelivery (FOR NO KEY UPDATE on agent_runtime)
                // 2) lock agent FOR UPDATE (which blocks behind send's agent FOR UPDATE!).
                Future<UUID> claimGate = executor.submit(() -> newTx.execute(claimTx -> {
                    claimGatePid.set(jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class));
                    UUID lockedRuntime = taskQueueService.lockAgentRuntimeForClaimDelivery(runtime);
                    runtimeLocked.countDown();
                    UUID lockedAgent = jdbc.queryForObject(
                            "SELECT id FROM agent WHERE id = ? FOR UPDATE", UUID.class, agent);
                    assertThat(lockedAgent).isEqualTo(agent);
                    return lockedRuntime;
                }));

                try {
                    assertThat(runtimeLocked.await(30, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted waiting for claim delivery runtime lock", e);
                }
                // Wait until claimGate's Postgres backend is actively blocked on agent FOR UPDATE behind send.
                waitForPidBlocked(claimGatePid.get(), claimGate);

                // Commit barrierTx to release workspace FOR UPDATE:
                // send must immediately acquire agent_runtime FOR KEY SHARE despite claimGate holding
                // agent_runtime FOR NO KEY UPDATE, commit, and unblock claimGate with zero 40P01!
                return new CombinedFuture(send, claimGate).unwrapAfterBarrier(executor);
            });

            TaskRecord created = enqueueFuture.get();
            assertThat(created.status()).isEqualTo("queued");
            assertThat(created.chatSessionId()).isEqualTo(chatSession);
        }
    }

    @Test
    void concurrentMultiSessionEnqueuesAndClaimDeliveryGatesCompleteWithZero40P01Deadlock() throws Exception {
        AtomicReference<Throwable> deadlockOrError = new AtomicReference<>();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (UUID sessionId : chatSessions) {
                futures.add(executor.submit(() -> {
                    try {
                        TaskRecord task = taskQueueService.enqueueChatTask(
                                ChatTaskEnqueueRequest.directSend(workspace, sessionId, agent, ownerUser));
                        assertThat(task.status()).isEqualTo("queued");
                    } catch (Throwable t) {
                        deadlockOrError.compareAndSet(null, t);
                    }
                }));
            }
            for (int i = 0; i < 12; i++) {
                futures.add(executor.submit(() -> {
                    try {
                        newTx.executeWithoutResult(tx -> {
                            taskQueueService.lockAgentRuntimeForClaimDelivery(runtime);
                            jdbc.queryForObject("SELECT id FROM agent WHERE id = ? FOR UPDATE", UUID.class, agent);
                        });
                    } catch (Throwable t) {
                        deadlockOrError.compareAndSet(null, t);
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        }

        if (deadlockOrError.get() != null) {
            Throwable err = deadlockOrError.get();
            assertThat(findSqlState(err)).isNotEqualTo("40P01");
            throw new AssertionError("Unexpected error during concurrent chat enqueue vs claim delivery", err);
        }
        Integer queuedCount = jdbc.queryForObject(
                "SELECT count(*) FROM agent_task_queue WHERE agent_id = ? AND status = 'queued'",
                Integer.class,
                agent);
        assertThat(queuedCount).isEqualTo(chatSessions.size());
    }

    private void waitForBlockedWaiter(Integer blockerPid, Future<?> waiter) {
        while (true) {
            Boolean blocked = jdbc.queryForObject(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND ? = ANY(pg_blocking_pids(pid)))",
                    Boolean.class,
                    blockerPid);
            if (Boolean.TRUE.equals(blocked)) {
                return;
            }
            if (waiter.isDone() || Thread.currentThread().isInterrupted()) {
                throw new AssertionError("Expected enqueue transaction to block on workspace lock");
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
    }

    private void waitForPidBlocked(Integer waiterPid, Future<?> waiter) {
        while (true) {
            Boolean waiting = jdbc.queryForObject(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = ? AND NOT granted)",
                    Boolean.class,
                    waiterPid);
            if (Boolean.TRUE.equals(waiting)) {
                return;
            }
            if (waiter.isDone() || Thread.currentThread().isInterrupted()) {
                throw new AssertionError("Expected claim delivery gate backend pid " + waiterPid + " to block on agent lock");
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
    }

    private static String findSqlState(Throwable error) {
        Throwable cursor = error;
        while (cursor != null) {
            if (cursor instanceof SQLException sqlEx) {
                return sqlEx.getSQLState();
            }
            cursor = cursor.getCause();
        }
        return null;
    }

    private record CombinedFuture(Future<TaskRecord> send, Future<UUID> claimGate) {
        Future<TaskRecord> unwrapAfterBarrier(java.util.concurrent.ExecutorService executor) {
            return executor.submit(() -> {
                TaskRecord task = send.get();
                UUID rt = claimGate.get();
                assertThat(rt).isNotNull();
                return task;
            });
        }
    }
}
