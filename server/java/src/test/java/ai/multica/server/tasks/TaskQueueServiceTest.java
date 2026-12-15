package ai.multica.server.tasks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.telemetry.MemberDelegations;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {
    "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
    "REDIS_URL=",
    "MULTICA_CLOUD_URL=",
    "JWT_SECRET=task-queue-service-test-secret",
    "ACCESS_ALLOWED_EMAILS=",
    "MULTICA_JAVA_DOMAIN_LISTENERS=false"
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Import(TaskQueueServiceTest.EventCaptureConfig.class)
class TaskQueueServiceTest {

    @TestConfiguration
    static class EventCaptureConfig {
        // Enable the ledger independently of the network worker.
        @Bean
        @Primary
        MemberDelegations activeLedger(JdbcClient jdbc, PlatformTransactionManager manager) {
            return new MemberDelegations(jdbc, manager,
                    new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true"));
        }

        @Bean
        CapturedEvents capturedEvents() {
            return new CapturedEvents();
        }
    }

    static class CapturedEvents {
        private final List<Object> all = new CopyOnWriteArrayList<>();

        @EventListener
        public void onWorkspaceEvent(WorkspaceEvent event) {
            all.add(event);
        }

        @EventListener
        public void onDaemonWakeup(DaemonWakeupEvent event) {
            all.add(event);
        }

        void clear() {
            all.clear();
        }

        List<Object> forWorkspaceOrRuntime(UUID workspaceId, UUID... runtimeIds) {
            SetHolder runtimes = new SetHolder(runtimeIds);
            List<Object> filtered = new ArrayList<>();
            for (Object item : all) {
                if (item instanceof WorkspaceEvent we && workspaceId.equals(we.workspaceId())) {
                    filtered.add(we);
                } else if (item instanceof DaemonWakeupEvent dwe && runtimes.contains(dwe.runtimeId())) {
                    filtered.add(dwe);
                }
            }
            return filtered;
        }

        private record SetHolder(UUID[] ids) {
            boolean contains(UUID candidate) {
                if (candidate == null) return false;
                for (UUID id : ids) {
                    if (candidate.equals(id)) return true;
                }
                return false;
            }
        }
    }

    @Autowired private TaskQueueService taskQueueService;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private TransactionTemplate transactions;
    @Autowired private CapturedEvents capturedEvents;

    private UUID workspace;
    private UUID ownerUser;
    private UUID memberUser;
    private UUID outsiderUser;
    private UUID runtimeA;
    private UUID runtimeB;
    private UUID agentA;
    private UUID agentB;
    private UUID publicProject;
    private UUID privateProject;

    @BeforeEach
    void setUp() {
        workspace = UUID.randomUUID();
        ownerUser = UUID.randomUUID();
        memberUser = UUID.randomUUID();
        outsiderUser = UUID.randomUUID();
        runtimeA = UUID.randomUUID();
        runtimeB = UUID.randomUUID();
        agentA = UUID.randomUUID();
        agentB = UUID.randomUUID();
        publicProject = UUID.randomUUID();
        privateProject = UUID.randomUUID();
        capturedEvents.clear();

        transactions.executeWithoutResult(tx -> {
            jdbc.update(
                    "INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Tasks WS', ?, 'TSK')",
                    workspace,
                    "tasks-" + workspace);
            jdbc.update(
                    "INSERT INTO \"user\" (id, name, email) VALUES (?, 'Owner', ?), (?, 'Member', ?), (?, 'Outsider', ?)",
                    ownerUser,
                    ownerUser + "@example.test",
                    memberUser,
                    memberUser + "@example.test",
                    outsiderUser,
                    outsiderUser + "@example.test");
            jdbc.update(
                    "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner'), (?, ?, 'member'), (?, ?, 'member')",
                    workspace,
                    ownerUser,
                    workspace,
                    memberUser,
                    workspace,
                    outsiderUser);
            jdbc.update(
                    "INSERT INTO project (id, workspace_id, title, visibility) VALUES (?, ?, 'Public', 'workspace'), (?, ?, 'Secret', 'private')",
                    publicProject,
                    workspace,
                    privateProject,
                    workspace);
            jdbc.update(
                    "INSERT INTO project_member (project_id, workspace_id, user_id) VALUES (?, ?, ?), (?, ?, ?)",
                    privateProject,
                    workspace,
                    ownerUser,
                    privateProject,
                    workspace,
                    memberUser);
            jdbc.update(
                    """
                    INSERT INTO agent_runtime (id, workspace_id, name, runtime_mode, provider, status, owner_id)
                    VALUES (?, ?, 'Runtime A', 'cloud', 'isolated_test', 'online', ?),
                           (?, ?, 'Runtime B', 'cloud', 'isolated_test', 'online', ?)
                    """,
                    runtimeA,
                    workspace,
                    ownerUser,
                    runtimeB,
                    workspace,
                    ownerUser);
            jdbc.update(
                    """
                    INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status)
                    VALUES (?, ?, 'Agent A', 'cloud', ?, ?, 'idle'),
                           (?, ?, 'Agent B', 'cloud', ?, ?, 'idle')
                    """,
                    agentA,
                    workspace,
                    runtimeA,
                    ownerUser,
                    agentB,
                    workspace,
                    runtimeB,
                    ownerUser);
        });
    }

    @AfterEach
    void tearDown() {
        transactions.executeWithoutResult(tx -> {
            jdbc.execute("SET LOCAL multica.workspace_teardown = 'on'");
            jdbc.update("DELETE FROM chat_draft_restore WHERE chat_session_id IN (SELECT id FROM chat_session WHERE workspace_id = ?)", workspace);
            jdbc.update("DELETE FROM chat_task_supplement WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM chat_message WHERE chat_session_id IN (SELECT id FROM chat_session WHERE workspace_id = ?)", workspace);
            jdbc.update("DELETE FROM attachment WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent_task_queue WHERE agent_id IN (?, ?)", agentA, agentB);
            jdbc.update("DELETE FROM autopilot_run WHERE autopilot_id IN (SELECT id FROM autopilot WHERE workspace_id = ?)", workspace);
            jdbc.update("DELETE FROM autopilot_trigger WHERE autopilot_id IN (SELECT id FROM autopilot WHERE workspace_id = ?)", workspace);
            jdbc.update("DELETE FROM autopilot_rule_version WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM autopilot WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM doc_comment WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM doc WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM chat_session WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM activity_log WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM inbox_item WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM issue_blocker WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM comment WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM issue WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM project_member WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM project WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM squad WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent_runtime WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM notification_preference WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM member_delegation_day WHERE user_id IN (?,?,?)", ownerUser, memberUser, outsiderUser);
            jdbc.update("DELETE FROM member WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM search_index_change WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM workspace WHERE id = ?", workspace);
            jdbc.update("DELETE FROM \"user\" WHERE id IN (?, ?, ?)", ownerUser, memberUser, outsiderUser);
        });
    }

    private UUID createIssue(int number, String title, String priority, UUID projectId, String triageState) {
        return jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, project_id, number, position,
                                   creator_type, creator_id, assignee_type, assignee_id, triage_state)
                VALUES (?, ?, 'todo', ?, ?, ?, ?, 'member', ?, 'agent', ?, ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                title,
                priority,
                projectId,
                number,
                number,
                ownerUser,
                agentA,
                triageState);
    }

    private UUID createComment(UUID issueId, UUID parentId, String authorType, UUID authorId, String content, UUID sourceTaskId) {
        return jdbc.queryForObject(
                """
                INSERT INTO comment (workspace_id, issue_id, parent_id, author_type, author_id, content, source_task_id)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                issueId,
                parentId,
                authorType,
                authorId,
                content,
                sourceTaskId);
    }

    private List<LocalDate> delegationDays(UUID user) {
        return jdbc.queryForList("SELECT activity_date FROM member_delegation_day WHERE user_id=? ORDER BY activity_date",
                LocalDate.class, user);
    }

    @Test
    void delegationUsesTheOriginalActionDayAndNeverCountsInheritedIdentities() {
        var inherited = createIssue(41, "Inherited", "medium", publicProject, null);
        var task = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.directAssign(workspace, inherited, agentA, "medium", null));
        assertThat(task.originatorUserId()).isEqualTo(ownerUser);
        assertThat(delegationDays(ownerUser)).isEmpty();

        var session = jdbc.queryForObject("""
                INSERT INTO chat_session(workspace_id, agent_id, creator_id) VALUES (?,?,?) RETURNING id
                """, UUID.class, workspace, agentB, memberUser);
        taskQueueService.enqueueChatWakeup(ChatTaskEnqueueRequest.standard(workspace, session, agentB, memberUser));
        assertThat(delegationDays(memberUser)).isEmpty();

        var mentioned = createIssue(42, "Mention", "medium", publicProject, null);
        var comment = createComment(mentioned, null, "member", memberUser, "Please review", null);
        jdbc.update("UPDATE comment SET created_at='2025-01-03 00:01:00+04' WHERE id=?", comment);
        taskQueueService.enqueueIssueTask(IssueTaskEnqueueRequest.mention(workspace, mentioned, agentA, "medium", comment));
        assertThat(delegationDays(memberUser)).containsExactly(LocalDate.of(2025, 1, 2));
        assertThat(delegationDays(ownerUser)).isEmpty();
        var now = jdbc.queryForObject("SELECT (now() AT TIME ZONE 'UTC')::date", LocalDate.class);
        for (int number : List.of(43, 44)) {
            var assigned = createIssue(number, "Explicit", "medium", publicProject, null);
            taskQueueService.enqueueIssueTask(
                    IssueTaskEnqueueRequest.directAssign(workspace, assigned, agentA, "medium", ownerUser));
        }
        assertThat(delegationDays(ownerUser)).containsExactly(now);
    }

    @Test
    void commentMergeReplacesAuthorityAtomicallyAndOnlyPublishesAfterCommit() {
        var issue = createIssue(45, "Review", "high", privateProject, null);
        var root = createComment(issue, null, "member", ownerUser, "Start", null);
        var original = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.mention(workspace, issue, agentA, "high", root));
        jdbc.update("""
                UPDATE agent_task_queue SET runtime_connected_apps='[{"toolkit_slug":"old"}]',
                    runtime_mcp_overlay='{"old":true}' WHERE id=?
                """, original.id());
        var snapshot = taskQueueService.getTask(original.id());
        capturedEvents.clear();

        var outsider = createComment(issue, root, "member", outsiderUser, "Outside project", null);
        assertThatThrownBy(() -> taskQueueService.enqueueCommentTask(
                IssueTaskEnqueueRequest.mention(workspace, issue, agentA, "high", outsider), false))
                .isInstanceOf(ProjectAccessDeniedException.class);
        jdbc.update("UPDATE workspace SET attribution_fail_closed=true WHERE id=?", workspace);
        var orphan = createComment(issue, root, "agent", agentB, "No source task", null);
        assertThatThrownBy(() -> taskQueueService.enqueueCommentTask(
                IssueTaskEnqueueRequest.mention(workspace, issue, agentA, "high", orphan), false))
                .isInstanceOf(AttributionFailClosedException.class);
        assertThat(taskQueueService.getTask(original.id())).isEqualTo(snapshot);
        assertThat(delegationDays(outsiderUser)).isEmpty();

        var next = createComment(issue, root, "member", memberUser, "Updated\nrequest", null);
        jdbc.update("UPDATE comment SET created_at='2025-02-02 23:00:00-02' WHERE id=?", next);
        var request = IssueTaskEnqueueRequest.mention(workspace, issue, agentA, "high", next);
        transactions.executeWithoutResult(tx -> {
            assertThat(taskQueueService.enqueueCommentTask(request, false))
                    .isEqualTo(TaskQueueService.CommentDispatch.COALESCED);
            tx.setRollbackOnly();
        });
        assertThat(taskQueueService.getTask(original.id())).isEqualTo(snapshot);
        assertThat(delegationDays(memberUser)).isEmpty();
        assertThat(capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA)).isEmpty();

        transactions.executeWithoutResult(tx -> {
            assertThat(taskQueueService.enqueueCommentTask(request, false))
                    .isEqualTo(TaskQueueService.CommentDispatch.COALESCED);
            assertThat(capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA)).isEmpty();
        });
        var merged = taskQueueService.getTask(original.id());
        assertThat(merged.triggerCommentId()).isEqualTo(next);
        assertThat(merged.triggerSummary()).isEqualTo("Updated request");
        assertThat(merged.coalescedCommentIds()).containsExactly(root);
        assertThat(merged.originatorUserId()).isEqualTo(memberUser);
        assertThat(merged.accountableUserId()).isEqualTo(memberUser);
        assertThat(merged.triggerEvidenceRefId()).isEqualTo(next);
        assertThat(merged.runtimeMcpOverlay()).isNull();
        assertThat(merged.runtimeConnectedApps()).isNull();
        assertThat(delegationDays(memberUser)).containsExactly(LocalDate.of(2025, 2, 3));
        assertThat(capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA)).singleElement()
                .isInstanceOfSatisfying(WorkspaceEvent.class, event -> {
                    assertThat(event.type()).isEqualTo("task:coalesced");
                    assertThat(event.payload()).containsEntry("task_id", original.id().toString());
                });
    }

    @Test
    void activeLeaderRegistersAnUndeliveredReplyExactlyOnceWithoutRestampingTheClaim() {
        var issue = createIssue(46, "Report back", "medium", publicProject, null);
        var root = createComment(issue, null, "member", ownerUser, "Start", null);
        var task = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.mention(workspace, issue, agentA, "medium", root));
        jdbc.update("""
                UPDATE agent_task_queue SET status='dispatched', dispatched_at=now(),
                    delivered_comment_ids=ARRAY[?::uuid] WHERE id=?
                """, root, task.id());
        var reply = createComment(issue, root, "agent", agentB, "Finished", null);
        var request = IssueTaskEnqueueRequest.mention(workspace, issue, agentA, "medium", reply);
        capturedEvents.clear();
        for (int i = 0; i < 2; i++) {
            assertThat(taskQueueService.enqueueCommentTask(request, true))
                    .isEqualTo(TaskQueueService.CommentDispatch.DEFERRED);
        }
        var claimed = taskQueueService.getTask(task.id());
        assertThat(claimed.triggerCommentId()).isEqualTo(root);
        assertThat(claimed.triggerEvidenceRefId()).isEqualTo(root);
        assertThat(claimed.originatorUserId()).isEqualTo(ownerUser);
        assertThat(claimed.deliveredCommentIds()).containsExactly(root);
        assertThat(claimed.coalescedCommentIds()).containsExactly(reply);
        assertThat(capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA)).isEmpty();
    }

    @Test
    void enqueueIssueTaskMapsPrioritiesMintsUuidV7OrdersEventsAndRejectsDuplicatePendingSlot() {
        assertThat(TaskQueueService.priorityToInt("urgent")).isEqualTo(4);
        assertThat(TaskQueueService.priorityToInt("high")).isEqualTo(3);
        assertThat(TaskQueueService.priorityToInt("medium")).isEqualTo(2);
        assertThat(TaskQueueService.priorityToInt("low")).isEqualTo(1);
        assertThat(TaskQueueService.priorityToInt("none")).isZero();
        assertThat(TaskQueueService.priorityToInt(null)).isZero();

        UUID issueId = createIssue(1, "Urgent issue", "urgent", publicProject, null);
        capturedEvents.clear();

        TaskRecord created = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.directAssign(workspace, issueId, agentA, "urgent", memberUser));

        assertThat(created.id().version()).isEqualTo(7);
        assertThat(created.status()).isEqualTo("queued");
        assertThat(created.priority()).isEqualTo(4);
        assertThat(created.originatorUserId()).isEqualTo(memberUser);
        assertThat(created.accountableUserId()).isEqualTo(memberUser);
        assertThat(created.originatorSource()).isEqualTo(TaskAttribution.SOURCE_DIRECT_HUMAN);
        assertThat(created.workflowStep()).isEqualTo("todo");

        List<Object> ordered = capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA);
        assertThat(ordered).hasSize(2);
        assertThat(ordered.get(0)).isInstanceOf(WorkspaceEvent.class);
        WorkspaceEvent wsEvent = (WorkspaceEvent) ordered.get(0);
        assertThat(wsEvent.type()).isEqualTo("task:queued");
        assertThat(wsEvent.payload()).containsEntry("task_id", created.id().toString());
        assertThat(ordered.get(1)).isInstanceOf(DaemonWakeupEvent.class);
        DaemonWakeupEvent wakeup = (DaemonWakeupEvent) ordered.get(1);
        assertThat(wakeup.kind()).isEqualTo(DaemonWakeupEvent.KIND_TASK_AVAILABLE);
        assertThat(wakeup.runtimeId()).isEqualTo(runtimeA);
        assertThat(wakeup.taskId()).isEqualTo(created.id());

        // Second pending run in the same (issue, agent, assignment thread) slot must raise DuplicatePendingTaskException.
        assertThatThrownBy(() -> taskQueueService.enqueueIssueTask(
                        IssueTaskEnqueueRequest.directAssign(workspace, issueId, agentA, "high", memberUser)))
                .isInstanceOf(DuplicatePendingTaskException.class)
                .hasMessage("a pending task for this issue and agent already exists")
                .satisfies(ex -> assertThat(((DuplicatePendingTaskException) ex).httpStatus()).isEqualTo(409));
    }

    @Test
    void triageAndBlockerGuardsRejectDerivedRunsWhileAllowingNamedMentions() {
        UUID triageIssue = createIssue(2, "Triage item", "medium", publicProject, "pending");

        assertThatThrownBy(() -> taskQueueService.enqueueIssueTask(
                        IssueTaskEnqueueRequest.directAssign(workspace, triageIssue, agentA, "medium", memberUser)))
                .isInstanceOf(IssueInTriageException.class)
                .satisfies(ex -> {
                    IssueInTriageException t = (IssueInTriageException) ex;
                    assertThat(t.httpStatus()).isEqualTo(403);
                    assertThat(t.errorCode()).isEqualTo("issue_in_triage");
                });

        UUID mentionComment = createComment(triageIssue, null, "member", memberUser, "Hey @AgentA check this", null);
        TaskRecord namedRun = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.mention(workspace, triageIssue, agentA, "high", mentionComment));
        assertThat(namedRun.status()).isEqualTo("queued");
        assertThat(namedRun.priority()).isEqualTo(3);
        assertThat(namedRun.triggerSummary()).isEqualTo("Hey @AgentA check this");

        UUID blockerIssue = createIssue(3, "Open blocker", "high", publicProject, null);
        UUID blockedIssue = createIssue(4, "Blocked work", "medium", publicProject, null);
        jdbc.update(
                "INSERT INTO issue_blocker (workspace_id, issue_id, blocker_issue_id, created_by_type, created_by_id) VALUES (?, ?, ?, 'member', ?)",
                workspace,
                blockedIssue,
                blockerIssue,
                ownerUser);

        assertThatThrownBy(() -> taskQueueService.enqueueIssueTask(
                        IssueTaskEnqueueRequest.directAssign(workspace, blockedIssue, agentA, "medium", memberUser)))
                .isInstanceOf(IssueHasBlockersException.class);
    }

    @Test
    void attributionFailClosedAndPrivateProjectAccessAreEnforced() {
        UUID unattributedIssue = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, project_id, number, position, creator_type, creator_id)
                VALUES (?, 'Agent orphan issue', 'todo', 'low', ?, 5, 5, 'agent', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                publicProject,
                agentB);

        // With attribution_fail_closed = false (default), falls back to agent owner.
        TaskRecord fallbackTask = taskQueueService.enqueueIssueTask(
                new IssueTaskEnqueueRequest(
                        workspace,
                        unattributedIssue,
                        agentA,
                        "low",
                        RunOrigin.DERIVED,
                        null,
                        null,
                        List.of(),
                        false,
                        false,
                        null,
                        null,
                        null,
                        null,
                        false,
                        false,
                        null,
                        null,
                        false));
        assertThat(fallbackTask.originatorSource()).isEqualTo(TaskAttribution.SOURCE_OWNER_FALLBACK);
        assertThat(fallbackTask.originatorUserId()).isNull();
        assertThat(fallbackTask.accountableUserId()).isEqualTo(ownerUser);

        taskQueueService.cancelTasksForIssue(unattributedIssue);

        // Flip workspace attribution_fail_closed = true: owner fallback is now rejected.
        jdbc.update("UPDATE workspace SET attribution_fail_closed = true WHERE id = ?", workspace);
        assertThatThrownBy(() -> taskQueueService.enqueueIssueTask(
                        new IssueTaskEnqueueRequest(
                                workspace,
                                unattributedIssue,
                                agentA,
                                "low",
                                RunOrigin.DERIVED,
                                null,
                                null,
                                List.of(),
                                false,
                                false,
                                null,
                                null,
                                null,
                                null,
                                false,
                                false,
                                null,
                                null,
                                false)))
                .isInstanceOf(AttributionFailClosedException.class);
        jdbc.update("UPDATE workspace SET attribution_fail_closed = false WHERE id = ?", workspace);

        // Private project guard: outsiderUser is a workspace member but NOT in privateProject.
        UUID privateIssue = createIssue(6, "Confidential", "high", privateProject, null);
        assertThatThrownBy(() -> taskQueueService.enqueueIssueTask(
                        IssueTaskEnqueueRequest.directAssign(workspace, privateIssue, agentA, "high", outsiderUser)))
                .isInstanceOf(ProjectAccessDeniedException.class);

        // memberUser and agentA's owner (ownerUser) are both in privateProject -> succeeds.
        TaskRecord allowed = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.directAssign(workspace, privateIssue, agentA, "high", memberUser));
        assertThat(allowed.status()).isEqualTo("queued");
    }

    @Test
    void enqueueChatDocAndAutopilotTasksIncludingDocThreadCoalescing() {
        // 1. Chat enqueue
        UUID chatSession = jdbc.queryForObject(
                "INSERT INTO chat_session (workspace_id, agent_id, creator_id, status) VALUES (?, ?, ?, 'active') RETURNING id",
                UUID.class,
                workspace,
                agentA,
                memberUser);
        TaskRecord chatTask = taskQueueService.enqueueChatTask(
                ChatTaskEnqueueRequest.standard(workspace, chatSession, agentA, memberUser));
        assertThat(chatTask.id().version()).isEqualTo(7);
        assertThat(chatTask.priority()).isEqualTo(2);
        assertThat(chatTask.chatSessionId()).isEqualTo(chatSession);
        assertThat(delegationDays(memberUser)).hasSize(1);

        // 2. Doc comment enqueue + coalescing on second comment in same thread
        UUID docId = jdbc.queryForObject(
                """
                INSERT INTO doc (workspace_id, title, visibility, owner_id, created_by_type, created_by_id, updated_by_type, updated_by_id)
                VALUES (?, 'Architecture Spec', 'workspace', ?, 'member', ?, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                ownerUser,
                ownerUser,
                ownerUser);
        UUID rootDocComment = jdbc.queryForObject(
                """
                INSERT INTO doc_comment (workspace_id, doc_id, anchor_quote, content, author_type, author_id)
                VALUES (?, ?, 'intro', 'First question for @AgentA', 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                docId,
                ownerUser);
        UUID replyDocComment = jdbc.queryForObject(
                """
                INSERT INTO doc_comment (workspace_id, doc_id, parent_id, anchor_quote, content, author_type, author_id)
                VALUES (?, ?, ?, 'intro', 'Follow-up from member', 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                docId,
                rootDocComment,
                memberUser);

        jdbc.update("UPDATE doc_comment SET created_at='2025-01-01 06:00:00+00' WHERE id=?", rootDocComment);
        jdbc.update("UPDATE doc_comment SET created_at='2025-01-02 06:00:00+00' WHERE id=?", replyDocComment);
        DocEnqueueResult firstDoc = taskQueueService.enqueueDocTask(
                new DocTaskEnqueueRequest(workspace, docId, rootDocComment, agentA));
        assertThat(firstDoc.merged()).isFalse();
        assertThat(firstDoc.task().priority()).isEqualTo(3);
        assertThat(firstDoc.task().docCommentId()).isEqualTo(rootDocComment);
        assertThat(firstDoc.task().originatorUserId()).isEqualTo(ownerUser);

        capturedEvents.clear();
        DocEnqueueResult secondDoc = taskQueueService.enqueueDocTask(
                new DocTaskEnqueueRequest(workspace, docId, replyDocComment, agentA));
        assertThat(secondDoc.merged()).isTrue();
        assertThat(secondDoc.task().id()).isEqualTo(firstDoc.task().id());
        assertThat(secondDoc.task().docCommentId()).isEqualTo(replyDocComment);
        assertThat(secondDoc.task().originatorUserId()).isEqualTo(memberUser);
        assertThat(delegationDays(ownerUser)).containsExactly(LocalDate.of(2025, 1, 1));
        assertThat(delegationDays(memberUser)).contains(LocalDate.of(2025, 1, 2));
        assertThat(capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA))
                .anySatisfy(ev -> assertThat(ev).isInstanceOf(WorkspaceEvent.class)
                        .extracting(e -> ((WorkspaceEvent) e).type())
                        .isEqualTo("task:coalesced"));

        // 3. Autopilot run_only enqueue
        UUID autopilotId = jdbc.queryForObject(
                """
                INSERT INTO autopilot (workspace_id, title, description, assignee_type, assignee_id, execution_mode, status, created_by_type, created_by_id)
                VALUES (?, 'Nightly Sweep', 'Check health', 'agent', ?, 'run_only', 'active', 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                agentB,
                ownerUser);
        UUID triggerId = jdbc.queryForObject(
                """
                INSERT INTO autopilot_trigger (autopilot_id, kind, enabled, created_by_type, created_by_id, published_by_type, published_by_id)
                VALUES (?, 'schedule', true, 'member', ?, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                autopilotId,
                memberUser,
                memberUser);
        UUID runId = jdbc.queryForObject(
                """
                INSERT INTO autopilot_run (autopilot_id, trigger_id, source, status)
                VALUES (?, ?, 'schedule', 'running')
                RETURNING id
                """,
                UUID.class,
                autopilotId,
                triggerId);

        jdbc.update("DELETE FROM member_delegation_day WHERE user_id=?", memberUser);
        TaskRecord autopilotTask = taskQueueService.enqueueAutopilotTask(
                new AutopilotTaskEnqueueRequest(
                        workspace, autopilotId, runId, triggerId, agentB, null, "Nightly Sweep"));
        assertThat(autopilotTask.status()).isEqualTo("queued");
        assertThat(autopilotTask.priority()).isZero();
        assertThat(autopilotTask.originatorSource()).isEqualTo(TaskAttribution.SOURCE_TRIGGER_OWNER);
        assertThat(autopilotTask.originatorUserId()).isEqualTo(memberUser);
        assertThat(delegationDays(memberUser)).isEmpty();
        assertThat(jdbc.queryForObject("SELECT task_id FROM autopilot_run WHERE id = ?", UUID.class, runId))
                .isEqualTo(autopilotTask.id());
    }

    @Test
    void cancelTaskHandlesStandardCancelIdempotencyCasEditRemoveAndAgentStatusRefresh() {
        UUID issueId = createIssue(7, "Cancel target", "medium", publicProject, null);
        TaskRecord runningTask = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.directAssign(workspace, issueId, agentA, "medium", ownerUser));

        // Simulate daemon claiming & starting task so agent.status is 'working'.
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'running', dispatched_at = now(), started_at = now() WHERE id = ?",
                runningTask.id());
        jdbc.update("UPDATE agent SET status = 'working' WHERE id = ?", agentA);
        capturedEvents.clear();

        CancelTaskResult cancelled = taskQueueService.cancelTask(
                runningTask.id(), new TaskCancellationActor("member", memberUser, "Member"));
        assertThat(cancelled.task().status()).isEqualTo("cancelled");
        assertThat(cancelled.task().cancelledByType()).isEqualTo("member");
        assertThat(cancelled.task().cancelledById()).isEqualTo(memberUser);
        assertThat(jdbc.queryForObject("SELECT status FROM agent WHERE id = ?", String.class, agentA))
                .isEqualTo("idle");

        List<Object> events = capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA);
        assertThat(events)
                .filteredOn(WorkspaceEvent.class::isInstance)
                .map(e -> ((WorkspaceEvent) e).type())
                .contains("agent:status", "activity:created", "task:cancelled");
        assertThat(events)
                .filteredOn(DaemonWakeupEvent.class::isInstance)
                .map(e -> ((DaemonWakeupEvent) e).kind())
                .contains(DaemonWakeupEvent.KIND_TASK_TERMINAL, DaemonWakeupEvent.KIND_RUNTIME_MAY_HAVE_WORK);

        // Idempotent second cancel emits no extra events.
        capturedEvents.clear();
        CancelTaskResult secondCancel = taskQueueService.cancelTask(
                runningTask.id(), new TaskCancellationActor("member", memberUser, "Member"));
        assertThat(secondCancel.task().status()).isEqualTo("cancelled");
        assertThat(capturedEvents.forWorkspaceOrRuntime(workspace, runtimeA)).isEmpty();

        // CAS queued chat task edit + 409 when already dispatched.
        UUID chatSession = jdbc.queryForObject(
                "INSERT INTO chat_session (workspace_id, agent_id, creator_id, status) VALUES (?, ?, ?, 'active') RETURNING id",
                UUID.class,
                workspace,
                agentA,
                memberUser);
        TaskRecord queuedChat = taskQueueService.enqueueChatTask(
                ChatTaskEnqueueRequest.standard(workspace, chatSession, agentA, memberUser));
        UUID userMsgId = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO chat_message (id, chat_session_id, role, content, task_id) VALUES (?, ?, 'user', 'Draft prompt', ?)",
                userMsgId,
                chatSession,
                queuedChat.id());

        CancelTaskResult casEdited = taskQueueService.cancelTask(
                queuedChat.id(),
                CancelTaskOptions.queuedCas(
                        new TaskCancellationActor("member", memberUser, "Member"),
                        chatSession,
                        CancelTaskOptions.QUEUE_ACTION_EDIT));
        assertThat(casEdited.task().status()).isEqualTo("cancelled");
        assertThat(casEdited.cancelledChatMessage()).isNotNull();
        assertThat(casEdited.cancelledChatMessage().restoreToInput()).isTrue();
        assertThat(casEdited.cancelledChatMessage().content()).isEqualTo("Draft prompt");
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM chat_draft_restore WHERE id = ? AND chat_session_id = ?",
                        Integer.class,
                        userMsgId,
                        chatSession))
                .isEqualTo(1);

        // Dispatched chat task fails CAS cancel with 409 task_no_longer_queued.
        TaskRecord dispatchedChat = taskQueueService.enqueueChatTask(
                ChatTaskEnqueueRequest.standard(workspace, chatSession, agentA, memberUser));
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'dispatched', dispatched_at = now() WHERE id = ?",
                dispatchedChat.id());
        assertThatThrownBy(() -> taskQueueService.cancelTask(
                        dispatchedChat.id(),
                        CancelTaskOptions.queuedCas(
                                new TaskCancellationActor("member", memberUser, "Member"),
                                chatSession,
                                CancelTaskOptions.QUEUE_ACTION_REMOVE)))
                .isInstanceOf(TaskNoLongerQueuedException.class)
                .satisfies(ex -> assertThat(((TaskNoLongerQueuedException) ex).errorCode())
                        .isEqualTo("task_no_longer_queued"));
    }

    @Test
    void rerunClearsOnlyNonExecutingTasksInThreadPromotesSurvivingTriggerAndForcesFreshSession() {
        UUID issueId = createIssue(8, "Rerun target", "high", publicProject, null);
        UUID c1 = createComment(issueId, null, "member", ownerUser, "Original comment", null);
        UUID c2 = createComment(issueId, c1, "member", memberUser, "Newer surviving reply", null);

        // Completed historical task whose original trigger comment c1 gets soft-deleted.
        TaskRecord oldCompleted = taskQueueService.enqueueIssueTask(new IssueTaskEnqueueRequest(
                workspace,
                issueId,
                agentA,
                "high",
                RunOrigin.NAMED,
                null,
                c1,
                List.of(c2),
                true,
                false,
                null,
                null,
                null,
                null,
                false,
                false,
                null,
                null,
                false));
        jdbc.update("UPDATE agent_task_queue SET status = 'completed', completed_at = now() WHERE id = ?", oldCompleted.id());
        jdbc.update("UPDATE comment SET deleted_at = now() WHERE id = ?", c1);

        // Create a running task in a DIFFERENT thread (assignment level) AND a queued task in c1's thread.
        TaskRecord assignmentRunning = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.directAssign(workspace, issueId, agentA, "medium", ownerUser));
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'running', dispatched_at = now(), started_at = now() WHERE id = ?",
                assignmentRunning.id());

        TaskRecord pendingInThread = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.mention(workspace, issueId, agentA, "medium", c2));
        assertThat(pendingInThread.status()).isEqualTo("queued");

        RerunTaskResult rerun = taskQueueService.rerunIssueOrTask(
                workspace, issueId, oldCompleted.id(), memberUser, true, id -> true);

        assertThat(rerun.httpStatus()).isEqualTo(202);
        assertThat(rerun.clearedPendingTasks()).extracting(TaskRecord::id).containsExactly(pendingInThread.id());
        assertThat(rerun.task().forceFreshSession()).isTrue();
        assertThat(rerun.task().rerunOfTaskId()).isEqualTo(oldCompleted.id());
        assertThat(rerun.task().triggerCommentId()).isEqualTo(c2);
        assertThat(rerun.task().contextJson()).contains("\"fresh_rerun\": true");

        // Running task in assignment thread was NOT cancelled.
        assertThat(taskQueueService.getTask(assignmentRunning.id()).status()).isEqualTo("running");
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM activity_log WHERE issue_id = ? AND action = 'task_rerun'",
                        Integer.class,
                        issueId))
                .isEqualTo(1);
    }

    @Test
    void reassignQueuedIssueTaskSupportsDirectAssignUpdateThreadCoalesceAnd409Guards() {
        // 1. Direct-assign queued task -> creates replacement on agentB and updates issue assignee to agentB.
        UUID issueId = createIssue(9, "Reassign target", "high", publicProject, null);
        TaskRecord sourceDirect = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.directAssign(workspace, issueId, agentA, "high", ownerUser));

        ReassignTaskResult directReassign = taskQueueService.reassignQueuedIssueTask(
                workspace,
                issueId,
                sourceDirect.id(),
                agentB,
                new TaskCancellationActor("member", ownerUser, "Owner"));

        assertThat(directReassign.coalesced()).isFalse();
        assertThat(directReassign.issueAssigneeUpdated()).isTrue();
        assertThat(directReassign.cancelledTask().status()).isEqualTo("cancelled");
        assertThat(directReassign.cancelledTask().contextJson())
                .contains(directReassign.replacementTask().id().toString())
                .contains(agentB.toString());
        assertThat(directReassign.replacementTask().agentId()).isEqualTo(agentB);
        assertThat(directReassign.replacementTask().status()).isEqualTo("queued");
        assertThat(jdbc.queryForObject("SELECT assignee_id FROM issue WHERE id = ?", UUID.class, issueId))
                .isEqualTo(agentB);

        // 2. Comment-triggered queued task reassigned when agentB already has a queued task in same thread -> coalesces!
        UUID rootComment = createComment(issueId, null, "member", ownerUser, "Thread root for B", null);
        UUID secondComment = createComment(issueId, rootComment, "member", memberUser, "Reply initially for A", null);

        TaskRecord agentBQueued = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.mention(workspace, issueId, agentB, "medium", rootComment));
        TaskRecord agentAQueued = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.mention(workspace, issueId, agentA, "medium", secondComment));

        ReassignTaskResult coalesced = taskQueueService.reassignQueuedIssueTask(
                workspace,
                issueId,
                agentAQueued.id(),
                agentB,
                new TaskCancellationActor("member", memberUser, "Member"));

        assertThat(coalesced.coalesced()).isTrue();
        assertThat(coalesced.issueAssigneeUpdated()).isFalse();
        assertThat(coalesced.replacementTask().id()).isEqualTo(agentBQueued.id());
        assertThat(coalesced.replacementTask().triggerCommentId()).isEqualTo(secondComment);
        assertThat(coalesced.replacementTask().coalescedCommentIds()).contains(rootComment);

        // 3. Target agent already holds a DISPATCHED task in that thread -> 409 target_already_pending.
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'dispatched', dispatched_at = now() WHERE id = ?",
                agentBQueued.id());
        TaskRecord anotherForA = taskQueueService.enqueueIssueTask(
                IssueTaskEnqueueRequest.mention(workspace, issueId, agentA, "medium", secondComment));
        assertThatThrownBy(() -> taskQueueService.reassignQueuedIssueTask(
                        workspace,
                        issueId,
                        anotherForA.id(),
                        agentB,
                        new TaskCancellationActor("member", memberUser, "Member")))
                .isInstanceOf(TargetAlreadyPendingException.class)
                .satisfies(ex -> assertThat(((TargetAlreadyPendingException) ex).errorCode())
                        .isEqualTo("target_already_pending"));

        // 4. Source task already running -> 409 task_no_longer_queued.
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'running', dispatched_at = now(), started_at = now() WHERE id = ?",
                anotherForA.id());
        assertThatThrownBy(() -> taskQueueService.reassignQueuedIssueTask(
                        workspace,
                        issueId,
                        anotherForA.id(),
                        agentB,
                        new TaskCancellationActor("member", memberUser, "Member")))
                .isInstanceOf(TaskNoLongerQueuedException.class)
                .satisfies(ex -> assertThat(((TaskNoLongerQueuedException) ex).errorCode())
                        .isEqualTo("task_no_longer_queued"));
    }
}
