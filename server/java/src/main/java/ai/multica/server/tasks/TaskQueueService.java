package ai.multica.server.tasks;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.RuntimeOverlaySealer.SealedOverlay;
import ai.multica.server.tasks.TaskAttributionResolver.AgentRow;
import ai.multica.server.tasks.TaskAttributionResolver.CommentRow;
import ai.multica.server.tasks.TaskAttributionResolver.DocCommentRow;
import ai.multica.server.tasks.TaskAttributionResolver.IssueRow;
import ai.multica.server.telemetry.MemberDelegations;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Core task queue lifecycle service managing issue, chat, document, and autopilot task enqueues,
 * cancellations (standard, CAS queue edit/remove, and bulk cascades), manual reruns, and atomic
 * queued-task reassignments while enforcing MUL-9501 row lock ordering.
 */
@Service
public class TaskQueueService {
    public static final int TRIGGER_SUMMARY_MAX_RUNES = 200;

    private static final String CREATE_WAKEUP_TASK = SqlcQueries.load("wakeup.sql").statement("CreateWakeupTask");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");
    private static final SqlcQueries CHAT_CANCEL_SQL = SqlcQueries.load("chat_cancel.sql");
    private static final SqlcQueries CHAT_SUPPLEMENT_SQL = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries DOC_TASK_SQL = SqlcQueries.load("doc_task.sql");
    private static final SqlcQueries AUTOPILOT_SQL = SqlcQueries.load("autopilot.sql");
    private static final SqlcQueries RUNTIME_SQL = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries BLOCKER_SQL = SqlcQueries.load("issue_blocker.sql");
    private static final SqlcQueries GITHUB_SQL = SqlcQueries.load("github.sql");
    private static final SqlcQueries TASK_CLEANUP_SQL = SqlcQueries.load("task_cleanup.sql");
    private static final SqlcQueries TASK_TOKEN_SQL = SqlcQueries.load("task_token.sql");
    private static final SqlcQueries ATTACHMENT_SQL = SqlcQueries.load("attachment.sql");
    private static final SqlcQueries ACTIVITY_SQL = SqlcQueries.load("activity.sql");
    private static final SqlcQueries ISSUE_SQL = SqlcQueries.load("issue.sql");
    private static final SqlcQueries INBOX_SQL = SqlcQueries.load("inbox.sql");

    private static final String GET_AGENT = AGENT_SQL.statement("GetAgent", "id");
    private static final String GET_AGENT_FOR_CLAIM_UPDATE = AGENT_SQL.statement("GetAgentForClaimUpdate", "id");
    private static final String GET_AGENT_TASK = AGENT_SQL.statement("GetAgentTask", "id");
    private static final String HAS_PENDING_IN_THREAD =
            AGENT_SQL.statement("HasPendingTaskForIssueAndAgentInThread", "issue_id", "agent_id");
    private static final String HAS_ACTIVE_IN_THREAD =
            AGENT_SQL.statement("HasActiveTaskForIssueAndAgentInThread", "issue_id", "agent_id");
    private static final String MERGE_COMMENT_INTO_PENDING_TASK = AGENT_SQL.statement("MergeCommentIntoPendingTask");
    private static final String REGISTER_PLANNED_COMMENT = AGENT_SQL.statement("RegisterPlannedCommentForActiveTask");
    private static final String CREATE_AGENT_TASK = AGENT_SQL.statement("CreateAgentTask");
    private static final SqlcQueries HANDOFF_SQL = SqlcQueries.load("workflow_handoff.sql");
    private static final String LOCK_HANDOFF = HANDOFF_SQL.statement("LockWorkflowSquadHandoff");
    private static final String GET_HANDOFF = HANDOFF_SQL.statement("GetWorkflowSquadHandoffTask");
    private static final String CANCEL_SUPERSEDED_DEFERRED =
            AGENT_SQL.statement("CancelSupersededDeferredRetriesForRuntimes");
    private static final String PROMOTE_DEFERRED_FOR_RUNTIME =
            AGENT_SQL.statement("PromoteDueDeferredTasksForRuntime");
    private static final String CREATE_DEFERRED_CHANNEL_ISSUE_TASK =
            AGENT_SQL.statement("CreateDeferredChannelIssueTask");
    private static final String CANCEL_AGENT_TASK = AGENT_SQL.statement("CancelAgentTask", "id");
    private static final SqlcQueries SOURCE_SQL = SqlcQueries.load("source_context.sql");
    private static final String GET_PENDING_BY_TASK =
            SOURCE_SQL.statement("GetPendingIssueSourceContextByOriginTask");
    private static final String TRANSFER_PENDING_TASK =
            SOURCE_SQL.statement("TransferPendingIssueSourceContextTask");
    private static final String LOCK_AGENT_FOR_TASK_ENQUEUE = AGENT_SQL.statement("LockAgentForTaskEnqueue", "id");
    private static final String CREATE_MANUAL_QUICK_CREATE_RETRY =
            AGENT_SQL.statement("CreateManualQuickCreateRetryTask");
    private static final String CREATE_QUICK_CREATE_TASK = AGENT_SQL.statement("CreateQuickCreateTask");
    private static final String CANCEL_AGENT_TASK_BY_USER = AGENT_SQL.statement("CancelAgentTaskByUser", "id");
    private static final String CANCEL_AGENT_TASK_WITH_REASON = AGENT_SQL.statement("CancelAgentTaskWithReason");
    private static final String CANCEL_QUEUED_AGENT_TASK = AGENT_SQL.statement("CancelQueuedAgentTask");
    private static final String CANCEL_AGENT_TASKS_BY_ISSUE = AGENT_SQL.statement("CancelAgentTasksByIssue", "issue_id");
    private static final String CANCEL_PENDING_TASKS_IN_THREAD =
            AGENT_SQL.statement("CancelPendingTasksByIssueAndAgentInThread", "issue_id", "agent_id");
    private static final String CANCEL_AGENT_TASKS_BY_AGENT = AGENT_SQL.statement("CancelAgentTasksByAgent", "agent_id");
    private static final String REFRESH_AGENT_STATUS = AGENT_SQL.statement("RefreshAgentStatusFromTasks", "agent_id");
    private static final String LOCK_TASK_CLAIM_GENERATION = AGENT_SQL.statement("LockTaskClaimGeneration");
    private static final String SETTLE_DELEGATED_FAILURE_RECOVERIES =
            AGENT_SQL.statement("SettleDelegatedFailureRecoveriesForTask");
    private static final String MARK_CHAT_FINALIZE_DEFERRED =
            AGENT_SQL.statement("MarkChatFinalizeDeferred", "id");
    private static final String LOCK_QUEUED_ISSUE_TASK_FOR_REASSIGN =
            AGENT_SQL.statement("LockQueuedIssueTaskForReassign");
    private static final String MERGE_REASSIGNED_COMMENTS_INTO_QUEUED_TASK =
            AGENT_SQL.statement("MergeReassignedCommentsIntoQueuedTask");
    private static final String CANCEL_QUEUED_ISSUE_TASK_FOR_REASSIGN =
            AGENT_SQL.statement("CancelQueuedIssueTaskForReassign");

    private static final String LOCK_CHAT_SESSION_FOR_ENQUEUE =
            CHAT_SQL.statement("LockChatSessionForEnqueue", "id");
    private static final String LOCK_CHAT_SESSION_FOR_RUNTIME_BIND =
            CHAT_SQL.statement("LockChatSessionForRuntimeBind", "id");
    private static final String LOCK_CHAT_SESSION_FOR_TASK =
            CHAT_SQL.statement("LockChatSessionForTask", "task_id");
    private static final String CREATE_CHAT_TASK = CHAT_SQL.statement("CreateChatTask");
    private static final String ADVANCE_CANCELLED_CHAT_SESSION_POINTER =
            CHAT_SQL.statement("AdvanceCancelledChatSessionPointer");
    private static final String CREATE_CHAT_MESSAGE =
            CHAT_SQL.statement("CreateChatMessage", "chat_session_id", "role", "content");
    private static final String REANCHOR_NEXT_QUEUED_DIRECT_CHAT_INPUT =
            CHAT_SQL.statement("ReanchorNextQueuedDirectChatInput", "chat_session_id");
    private static final String TASK_HAS_CHANNEL_INGESTED_MESSAGES =
            CHAT_SQL.statement("TaskHasChannelIngestedMessages", "task_id");
    private static final String DELETE_USER_CHAT_MESSAGE_BY_TASK =
            CHAT_SQL.statement("DeleteUserChatMessageByTask", "task_id");
    private static final String RELEASE_ONBOARDING_KICKOFF_FROM_TASK =
            CHAT_SQL.statement("ReleaseOnboardingKickoffFromTask", "task_id");
    private static final String CREATE_CHAT_DRAFT_RESTORE =
            CHAT_SQL.statement("CreateChatDraftRestore", "id", "chat_session_id", "task_id", "content", "attachment_ids");

    private static final String HAS_TASK_MESSAGES = CHAT_CANCEL_SQL.statement("HasTaskMessages", "task_id");
    private static final String HAS_CHAT_TASK_ASSISTANT_OUTCOME =
            CHAT_SUPPLEMENT_SQL.statement("HasChatTaskAssistantOutcome", "task_id");
    private static final String LOCK_UNDELIVERED_CHAT_SUPPLEMENTS =
            CHAT_SUPPLEMENT_SQL.statement("LockUndeliveredChatTaskSupplements");
    private static final String REQUEUE_CHAT_TASK_SUPPLEMENT =
            CHAT_SUPPLEMENT_SQL.statement("RequeueChatTaskSupplement");
    private static final String WITHDRAW_CHAT_SUPPLEMENTS_BY_AGENT =
            CHAT_SUPPLEMENT_SQL.statement("WithdrawChatTaskSupplementsByAgent", "agent_id");

    private static final String SETTLE_TERMINAL_TASK_SUPPLEMENTS =
            SUPPLEMENT_SQL.statement("SettleTerminalTaskSupplements");

    private static final String CREATE_DOC_COMMENT_TASK = DOC_TASK_SQL.statement("CreateDocCommentTask");
    private static final String GET_QUEUED_DOC_THREAD_TASK_FOR_UPDATE =
            DOC_TASK_SQL.statement("GetQueuedDocThreadTaskForUpdate");
    private static final String MERGE_DOC_COMMENT_INTO_QUEUED_TASK =
            DOC_TASK_SQL.statement("MergeDocCommentIntoQueuedTask");
    private static final String CANCEL_AGENT_TASKS_BY_DOC =
            DOC_TASK_SQL.statement("CancelAgentTasksByDoc", "doc_id");

    private static final String CREATE_AUTOPILOT_TASK = AUTOPILOT_SQL.statement("CreateAutopilotTask");
    private static final String UPDATE_AUTOPILOT_RUN_RUNNING =
            AUTOPILOT_SQL.statement("UpdateAutopilotRunRunning", "id", "task_id");

    private static final String LOCK_RUNTIME_FOR_CLAIM_DELIVERY =
            RUNTIME_SQL.statement("LockAgentRuntimeForClaimDelivery", "id");
    private static final String LOCK_RUNTIME_FOR_ACCESS_CHANGE =
            RUNTIME_SQL.statement("LockAgentRuntimeForAccessChange", "id");

    private static final String GET_ISSUE_RUN_ADMISSION = BLOCKER_SQL.statement("GetIssueRunAdmission");
    private static final String ACKNOWLEDGE_ISSUE_BLOCKER_RELEASE =
            BLOCKER_SQL.statement("AcknowledgeIssueBlockerRelease");

    private static final String GET_ISSUE_REVIEW_HEAD_SHA =
            GITHUB_SQL.statement("GetIssueReviewHeadSha", "issue_id");

    private static final String MARK_PI_PROCESS_CLEANUP_PENDING =
            TASK_CLEANUP_SQL.statement("MarkPiTaskProcessCleanupPending");
    private static final String DELETE_TASK_TOKENS_BY_TASK =
            TASK_TOKEN_SQL.statement("DeleteTaskTokensByTask", "task_id");
    private static final String DETACH_ATTACHMENTS_FROM_USER_CHAT_MESSAGE =
            ATTACHMENT_SQL.statement("DetachAttachmentsFromUserChatMessageByTask", "task_id");

    private static final String CREATE_ACTIVITY =
            ACTIVITY_SQL.statement("CreateActivity", "workspace_id", "issue_id", "actor_type", "actor_id", "action", "details");
    private static final String LOCK_ISSUE_FOR_ASSIGNEE_REASSIGN =
            ISSUE_SQL.statement("LockIssueForAssigneeReassign");
    private static final String UPDATE_ISSUE_ASSIGNEE_TO_AGENT =
            ISSUE_SQL.statement("UpdateIssueAssigneeToAgent");
    private static final String ARCHIVE_INBOX_BY_ISSUE =
            INBOX_SQL.statement("ArchiveInboxByIssue", "workspace_id", "recipient_type", "recipient_id", "issue_id");

    private static final Set<String> PENDING_SLOT_INDEXES = Set.of(
            "idx_one_pending_task_per_issue_agent",
            "idx_one_pending_task_per_issue_agent_v2",
            "idx_one_pending_task_per_issue_agent_thread");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ApplicationEventPublisher events;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final ObjectMapper json;
    private final TaskAttributionResolver attributionResolver;
    private final MemberDelegations delegations;
    private final RuntimeOverlaySealer overlaySealer;

    @Autowired
    public TaskQueueService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ApplicationEventPublisher events,
            TaskWakeupBroadcaster wakeupBroadcaster,
            ObjectMapper json,
            MemberDelegations delegations,
            @Autowired(required = false) RuntimeOverlaySealer overlaySealer) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.events = events;
        this.wakeupBroadcaster = wakeupBroadcaster;
        this.json = json;
        this.attributionResolver = new TaskAttributionResolver(jdbc);
        this.delegations = delegations;
        this.overlaySealer = overlaySealer;
    }

    public void recordHumanDelegation(UUID member, Instant actedAt) {
        delegations.record(member, actedAt);
    }

    private void recordHumanDelegation(TaskAttribution attribution) {
        if (attribution.humanAction()) {
            recordHumanDelegation(attribution.originatorUserId(), attribution.humanActedAt());
        }
    }

    public static int priorityToInt(String priority) {
        if (priority == null) {
            return 0;
        }
        return switch (priority.strip().toLowerCase()) {
            case "urgent" -> 4;
            case "high" -> 3;
            case "medium" -> 2;
            case "low" -> 1;
            default -> 0;
        };
    }

    public static String truncateForSummary(String text, int maxCodePoints) {
        if (text == null) {
            return "";
        }
        String normalized = text.replace('\n', ' ').replace('\r', ' ').replace('\t', ' ').strip();
        if (normalized.isEmpty()) {
            return "";
        }
        int codePoints = normalized.codePointCount(0, normalized.length());
        if (codePoints <= maxCodePoints) {
            return normalized;
        }
        int endIndex = normalized.offsetByCodePoints(0, maxCodePoints);
        return normalized.substring(0, endIndex) + "\u2026";
    }

    /**
     * MUL-9501 claim delivery runtime lock: acquires {@code FOR NO KEY UPDATE} on
     * {@code agent_runtime} so concurrent {@code FOR KEY SHARE} task inserts holding {@code agent}
     * never deadlock when the claim gate subsequently locks {@code agent}.
     */
    public UUID lockAgentRuntimeForClaimDelivery(UUID runtimeId) {
        if (runtimeId == null) {
            throw new TaskValidationException("runtime_id is required");
        }
        return jdbc.sql(LOCK_RUNTIME_FOR_CLAIM_DELIVERY)
                .param("id", runtimeId)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("runtime not found"));
    }

    /**
     * MUL-9501 runtime access-change lock: acquires {@code FOR NO KEY UPDATE} on
     * {@code agent_runtime} before locking bound {@code agent} rows.
     */
    public UUID lockAgentRuntimeForAccessChange(UUID runtimeId) {
        if (runtimeId == null) {
            throw new TaskValidationException("runtime_id is required");
        }
        return jdbc.sql(LOCK_RUNTIME_FOR_ACCESS_CHANGE)
                .param("id", runtimeId)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("runtime not found"));
    }

    public TaskRecord getTask(UUID taskId) {
        if (taskId == null) {
            throw new TaskValidationException("task_id is required");
        }
        return jdbc.sql(GET_AGENT_TASK)
                .param("id", taskId)
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("task not found"));
    }

    // =========================================================================
    // 1. Enqueue Paths (MUL-9501 Lock Order: agent -> lock_task_owner_rows)
    // =========================================================================

    /** Resolve the run identity inside the same transaction that consumes wakeup inputs. */
    public TaskAttribution resolveWakeupAttribution(
            UUID workspaceId, UUID issueId, UUID agentId, UUID creatorId, UUID sourceTaskId, UUID wakeupId) {
        IssueRow issue = loadIssueInWorkspace(workspaceId, issueId);
        AgentRow agent = loadAvailableAgentInWorkspace(workspaceId, agentId);
        TaskAttribution principal = creatorId == null
                ? attributionResolver.resolveForIssueTask(workspaceId, issue, agent, null, null, false)
                : new TaskAttribution(creatorId, creatorId, TaskAttribution.SOURCE_TRIGGER_OWNER,
                        null, null, sourceTaskId, null);
        attributionResolver.guardRunProjectAccess(workspaceId, issue.projectId(), principal, agent.ownerId());
        return new TaskAttribution(principal.originatorUserId(), principal.accountableUserId(),
                principal.source(), "issue_wakeup", wakeupId, principal.delegatedFromTaskId(), principal.ruleVersionId());
    }

    /** The caller holds the agent, owner rows, issue and rule locks, in that order. */
    public TaskRecord createWakeupTask(
            IssueTaskEnqueueRequest request, TaskAttribution attribution, String summary, String context) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("A wakeup must be queued with its receipt");
        }
        UUID workspaceId = request.workspaceId();
        IssueRow issue = loadIssueInWorkspace(workspaceId, request.issueId());
        AgentRow agent = loadAvailableAgentInWorkspace(workspaceId, request.agentId());
        attributionResolver.guardRunProjectAccess(workspaceId, issue.projectId(), attribution, agent.ownerId());
        UUID usage = request.squadId();
        if (usage == null && attribution.delegatedFromTaskId() != null) {
            usage = jdbc.sql("SELECT usage_squad_id FROM agent_task_queue WHERE id=? AND issue_id=?")
                    .params(attribution.delegatedFromTaskId(), issue.id()).query(UUID.class).optional().orElse(null);
        }
        if (usage == null && !TaskAttribution.SOURCE_TRIGGER_OWNER.equals(attribution.source())) {
            usage = attributionResolver.resolveInheritedSquadId(workspaceId, issue, null, null);
        }
        SealedOverlay overlay = sealRuntimeOverlay(workspaceId, attribution, agent);
        TaskRecord task = bindIssueEnqueueParams(jdbc.sql(CREATE_WAKEUP_TASK), UuidV7.next(), agent, issue.id(),
                        priorityToInt(issue.priority()), request, usage, resolveIssueReviewHeadSha(issue.id()),
                        summary, attribution, overlay)
                .param("wakeup_context", context, Types.OTHER)
                .query((rs, i) -> TaskRecord.fromResultSet(rs)).single();
        publishQueuedTaskPostCommit(workspaceId, task);
        return task;
    }

    /** Preserve the failed delegation's human attribution when resuming the coordinator. */
    public TaskRecord createDelegatedRecoveryTask(
            IssueTaskEnqueueRequest request, TaskAttribution attribution, String summary, UUID sourceTaskId) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Recovery must be queued under the failed task lock");
        }
        UUID workspaceId = request.workspaceId();
        AgentRow agent = lockAvailableAgentForEnqueue(request.agentId(), workspaceId);
        IssueRow issue = loadIssueInWorkspace(workspaceId, request.issueId());
        attributionResolver.guardRunProjectAccess(workspaceId, issue.projectId(), attribution, agent.ownerId());
        UUID usage = request.squadId();
        if (usage == null) {
            usage = jdbc.sql("SELECT usage_squad_id FROM agent_task_queue WHERE id=? AND issue_id=?")
                    .params(sourceTaskId, issue.id()).query(UUID.class).optional().orElse(null);
        }
        if (usage == null) usage = attributionResolver.resolveInheritedSquadId(workspaceId, issue, null, null);
        SealedOverlay overlay = sealRuntimeOverlay(workspaceId, attribution, agent);
        TaskRecord task = bindIssueEnqueueParams(jdbc.sql(CREATE_AGENT_TASK), UuidV7.next(), agent, issue.id(),
                        priorityToInt(issue.priority()), request, usage, resolveIssueReviewHeadSha(issue.id()),
                        summary, attribution, overlay)
                .param("workflow_step", null, Types.VARCHAR)
                .param("workflow_handoff_revision", null, Types.BIGINT)
                .param("fresh_rerun", false)
                .param("fire_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                .query((rs, i) -> TaskRecord.fromResultSet(rs)).single();
        publishQueuedTaskPostCommit(workspaceId, task);
        return task;
    }

    public enum CommentDispatch { QUEUED, COALESCED, DEFERRED }

    public CommentDispatch enqueueCommentTask(IssueTaskEnqueueRequest req, boolean nonLeaderAgentReply) {
        if (req.triggerCommentId() == null) {
            throw new TaskValidationException("comment dispatch requires a trigger comment");
        }
        String headSha = resolveIssueReviewHeadSha(req.issueId());
        boolean pending = threadQuery(HAS_PENDING_IN_THREAD, req)
                .param("head_sha", headSha, Types.VARCHAR)
                .query(Boolean.class).single();
        boolean lostRace = false;
        for (int attempt = 0; attempt < 4; attempt++) {
            if (pending) {
                if (mergePendingComment(req, headSha)) {
                    return CommentDispatch.COALESCED;
                }
                // An insert loser can predate the claim receipt. Register the undelivered
                // input for reconciliation without changing the running task's authority.
                boolean deferred = lostRace || nonLeaderAgentReply
                        ? registerPlannedComment(req, headSha)
                        : threadQuery(HAS_ACTIVE_IN_THREAD, req).query(Boolean.class).single();
                if (deferred) {
                    return CommentDispatch.DEFERRED;
                }
            }
            try {
                enqueueIssueTask(req);
                return CommentDispatch.QUEUED;
            } catch (DuplicatePendingTaskException conflict) {
                pending = true;
                lostRace = true;
            }
        }
        throw new TaskQueueException(500, "internal_error", "Comment dispatch did not converge");
    }

    private boolean registerPlannedComment(IssueTaskEnqueueRequest req, String headSha) {
        return jdbc.sql(REGISTER_PLANNED_COMMENT)
                .param("issue_id", req.issueId())
                .param("agent_id", req.agentId())
                .param("comment_id", req.triggerCommentId())
                .param("head_sha", headSha, Types.VARCHAR)
                .query((rs, i) -> rs.getObject("id", UUID.class)).optional().isPresent();
    }

    // An active task can carry an obligation across a head change without claiming
    // it was delivered. Queued work still has to match the current review head.
    public boolean propagateUncoveredComment(IssueTaskEnqueueRequest req) {
        String headSha = resolveIssueReviewHeadSha(req.issueId());
        for (int attempt = 0; attempt < 3; attempt++) {
            if (registerPlannedComment(req, null) || mergePendingComment(req, headSha)) {
                return true;
            }
            try {
                enqueueIssueTask(req);
                return true;
            } catch (DuplicatePendingTaskException conflict) {
                // A new task acquired the slot. Try its planned-input list.
            }
        }
        return false;
    }

    private JdbcClient.StatementSpec threadQuery(String sql, IssueTaskEnqueueRequest req) {
        return jdbc.sql(sql)
                .param("issue_id", req.issueId())
                .param("agent_id", req.agentId())
                .param("thread_comment_id", req.triggerCommentId(), Types.OTHER);
    }

    private boolean mergePendingComment(IssueTaskEnqueueRequest req, String headSha) {
        IssueRow issue = loadIssueInWorkspace(req.workspaceId(), req.issueId());
        AgentRow agent = loadAvailableAgentInWorkspace(req.workspaceId(), req.agentId());
        TaskAttribution attribution = attributionResolver.resolveForMergedComment(
                req.workspaceId(), req.triggerCommentId(), req.isMention(), agent);
        attributionResolver.guardRunProjectAccess(req.workspaceId(), issue.projectId(), attribution, agent.ownerId());
        SealedOverlay overlay = sealRuntimeOverlay(req.workspaceId(), attribution, agent);
        TaskRecord merged = executeCommentMerge(
                jdbc.sql(MERGE_COMMENT_INTO_PENDING_TASK)
                        .param("issue_id", issue.id())
                        .param("agent_id", agent.id())
                        .param("new_trigger_comment_id", req.triggerCommentId(), Types.OTHER)
                        .param("new_leader_squad_id", req.isLeaderTask() ? req.squadId() : null, Types.OTHER),
                buildCommentTriggerSummary(req.workspaceId(), req.triggerCommentId()), attribution, overlay, headSha);
        if (merged == null) {
            return false;
        }
        recordHumanDelegation(attribution);
        runPostCommit(() -> publishTaskEvent("task:coalesced", req.workspaceId(), merged, Map.of()));
        return true;
    }

    private TaskRecord executeCommentMerge(
            JdbcClient.StatementSpec statement, String summary, TaskAttribution attribution,
            SealedOverlay overlay, String headSha) {
        return statement.param("new_trigger_summary", summary, Types.VARCHAR)
                .param("new_originator_user_id", attribution.originatorUserId(), Types.OTHER)
                .param("new_accountable_user_id", attribution.accountableUserId(), Types.OTHER)
                .param("new_originator_source", attribution.source(), Types.VARCHAR)
                .param("new_delegated_from_task_id", attribution.delegatedFromTaskId(), Types.OTHER)
                .param("new_rule_version_id", attribution.ruleVersionId(), Types.OTHER)
                .param("new_trigger_evidence_kind", attribution.evidenceKind(), Types.VARCHAR)
                .param("new_trigger_evidence_ref_id", attribution.evidenceRefId(), Types.OTHER)
                .param("new_runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                .param("new_runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                .param("head_sha", headSha, Types.VARCHAR)
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .optional().orElse(null);
    }

    public TaskRecord enqueueIssueTask(IssueTaskEnqueueRequest req) {
        if (req.workspaceId() == null || req.issueId() == null || req.agentId() == null) {
            throw new TaskValidationException("workspace_id, issue_id, and agent_id are required");
        }
        RunOrigin origin = req.origin() != null ? req.origin() : RunOrigin.DERIVED;
        if (origin == RunOrigin.DERIVED) {
            guardIssueNotInTriage(req.issueId());
        }

        IssueRow issue = loadIssueInWorkspace(req.workspaceId(), req.issueId());
        AgentRow agent = loadAvailableAgentInWorkspace(req.workspaceId(), req.agentId());
        TaskAttribution attribution = attributionResolver.resolveForIssueTask(
                req.workspaceId(), issue, agent, req.actorUserId(), req.triggerCommentId(), req.isMention());
        attributionResolver.guardRunProjectAccess(req.workspaceId(), issue.projectId(), attribution, agent.ownerId());
        SealedOverlay overlay = sealRuntimeOverlay(req.workspaceId(), attribution, agent);

        String headSha = resolveIssueReviewHeadSha(issue.id());
        UUID usageSquadId = attributionResolver.resolveInheritedSquadId(
                req.workspaceId(), issue, req.squadId(), req.triggerCommentId());
        String triggerSummary = buildCommentTriggerSummary(req.workspaceId(), req.triggerCommentId());
        int priority = priorityToInt(req.priority() != null ? req.priority() : issue.priority());
        UUID taskId = UuidV7.next();

        TaskRecord created;
        try {
            created = transactions.execute(tx -> {
                // MUL-9501: lock agent row BEFORE lock_task_owner_rows takes FOR KEY SHARE on workspace/issue/runtime.
                OffsetDateTime workflowDue = req.workflowHandoffRevision() == null ? null : reserveWorkflowHandoff(req);
                AgentRow lockedAgent = lockAvailableAgentForEnqueue(agent.id(), req.workspaceId());
                TaskRecord row;
                if (req.deferredChannelMedia()) {
                    OffsetDateTime fireAt = OffsetDateTime.ofInstant(
                            req.fireAt() != null ? req.fireAt() : Instant.now().plusSeconds(30), ZoneOffset.UTC);
                    row = bindIssueEnqueueParams(
                                    jdbc.sql(CREATE_DEFERRED_CHANNEL_ISSUE_TASK),
                                    taskId,
                                    lockedAgent,
                                    issue.id(),
                                    priority,
                                    req,
                                    usageSquadId,
                                    headSha,
                                    triggerSummary,
                                    attribution,
                                    overlay)
                            .param("fire_at", fireAt, Types.TIMESTAMP_WITH_TIMEZONE)
                            .query((rs, i) -> TaskRecord.fromResultSet(rs))
                            .optional()
                            .orElseThrow(() -> new TaskNotFoundException("issue, agent, or workspace is gone"));
                } else {
                    OffsetDateTime fireAt = req.fireAt() == null
                            ? workflowDue
                            : OffsetDateTime.ofInstant(req.fireAt(), ZoneOffset.UTC);
                    row = bindIssueEnqueueParams(
                                    jdbc.sql(CREATE_AGENT_TASK),
                                    taskId,
                                    lockedAgent,
                                    issue.id(),
                                    priority,
                                    req,
                                    usageSquadId,
                                    headSha,
                                    triggerSummary,
                                    attribution,
                                    overlay)
                            .param("workflow_step", req.workflowStep(), Types.VARCHAR)
                            .param("workflow_handoff_revision", req.workflowHandoffRevision(), Types.BIGINT)
                            .param("fresh_rerun", req.freshRerun(), Types.BOOLEAN)
                            .param("fire_at", fireAt, Types.TIMESTAMP_WITH_TIMEZONE)
                            .query((rs, i) -> TaskRecord.fromResultSet(rs))
                            .optional()
                            .orElseThrow(() -> new TaskNotFoundException("issue, agent, or workspace is gone"));
                }
                if (origin == RunOrigin.DERIVED) {
                    jdbc.sql(ACKNOWLEDGE_ISSUE_BLOCKER_RELEASE)
                            .param("task_id", row.id())
                            .update();
                }
                return row;
            });
        } catch (DataAccessException e) {
            if (isPendingSlotUniqueViolation(e)) {
                throw new DuplicatePendingTaskException(e);
            }
            throw e;
        }

        recordHumanDelegation(attribution);
        if (req.workflowHandoffRevision() != null) {
            publishWorkflowHandoff(req.workspaceId(), created);
        } else if ("queued".equals(created.status())) {
            publishQueuedTaskPostCommit(req.workspaceId(), created);
        }
        return created;
    }

    private OffsetDateTime reserveWorkflowHandoff(IssueTaskEnqueueRequest req) {
        if (!req.isLeaderTask() || req.squadId() == null || req.workflowStep() == null || req.deferredChannelMedia()) {
            throw new TaskValidationException("a workflow squad handoff requires a leader and a step");
        }
        // Serialize one issue before taking the regular enqueue locks. A replay is covered
        // even after the original run completes or advances its own bound step.
        OffsetDateTime due = jdbc.sql(LOCK_HANDOFF).param("issue_id", req.issueId())
                .query((rs, i) -> rs.getObject("locked_at", OffsetDateTime.class)).single();
        if (jdbc.sql(GET_HANDOFF).param("issue_id", req.issueId()).param("agent_id", req.agentId())
                .param("squad_id", req.squadId()).param("issue_revision", req.workflowHandoffRevision())
                .query(UUID.class).optional().isPresent()) {
            throw new DuplicatePendingTaskException();
        }
        return due;
    }

    public List<TaskRecord> promoteDueTasks(UUID runtime) {
        jdbc.sql(CANCEL_SUPERSEDED_DEFERRED)
                .param("runtime_ids", new SqlArrayValue("uuid", new Object[]{runtime}))
                .query((rs, i) -> rs.getObject("id", UUID.class)).list();
        try {
            return jdbc.sql(PROMOTE_DEFERRED_FOR_RUNTIME).param("runtime_id", runtime)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs)).list();
        } catch (DataAccessException e) {
            if (isPendingSlotUniqueViolation(e)) return List.of();
            throw e;
        }
    }

    private void publishWorkflowHandoff(UUID workspace, TaskRecord created) {
        publishQueuedTaskPostCommit(workspace, created);
        runPostCommit(() -> {
            try {
                for (TaskRecord promoted : promoteDueTasks(created.runtimeId())) {
                    publishQueuedTaskPostCommit(workspace, promoted);
                }
            } catch (DataAccessException e) {
                // The next daemon claim also promotes due stages, including after restarts.
                System.getLogger(getClass().getName()).log(System.Logger.Level.WARNING,
                        "Deferred workflow task promotion pending for " + created.id(), e);
            }
        });
    }

    public TaskRecord enqueueQuickCreateTask(QuickCreateTaskEnqueueRequest req) {
        UUID workspaceId = req.workspaceId();
        AgentRow agent = loadAvailableAgentInWorkspace(workspaceId, req.agentId());
        TaskAttribution attribution = attributionResolver.applyAttributionFallback(
                workspaceId, TaskAttribution.directHuman(req.requesterId(), null, null), agent);
        attributionResolver.guardRunProjectAccess(workspaceId, req.projectId(), attribution, agent.ownerId());
        if (req.parentIssueId() != null) {
            IssueRow parent = loadIssueInWorkspace(workspaceId, req.parentIssueId());
            attributionResolver.guardRunProjectAccess(workspaceId, parent.projectId(), attribution, agent.ownerId());
        }
        SealedOverlay overlay = sealRuntimeOverlay(workspaceId, attribution, agent);
        // Queue priority is independent of the requested issue priority stored in context.
        TaskRecord created = jdbc.sql(CREATE_QUICK_CREATE_TASK)
                .param("id", UuidV7.next())
                .param("agent_id", agent.id())
                .param("runtime_id", agent.runtimeId())
                .param("priority", priorityToInt("high"))
                .param("context", req.contextJson(json), Types.OTHER)
                .param("usage_squad_id", req.squadId(), Types.OTHER)
                .param("originator_user_id", req.requesterId())
                .param("accountable_user_id", attribution.accountableUserId(), Types.OTHER)
                .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                .param("originator_source", attribution.source(), Types.VARCHAR)
                .param("trigger_evidence_kind", attribution.evidenceKind(), Types.VARCHAR)
                .param("trigger_evidence_ref_id", attribution.evidenceRefId(), Types.OTHER)
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .optional().orElseThrow(() -> new TaskNotFoundException("agent or workspace is gone"));
        recordHumanDelegation(attribution);
        publishQueuedTaskPostCommit(workspaceId, created);
        return created;
    }

    public Optional<TaskRecord> retrySourceContextTask(
            UUID workspaceId, UUID requesterId, UUID agentId, UUID previousId, UUID captureId) {
        AgentRow agent = loadAvailableAgentInWorkspace(workspaceId, agentId);
        SealedOverlay overlay = sealRuntimeOverlay(workspaceId, TaskAttribution.directHuman(requesterId, null, null), agent);
        TaskRecord child = transactions.execute(tx -> {
            // Only one retry can own this capture. Lock it before resolving the agent's current route.
            UUID pending = jdbc.sql(GET_PENDING_BY_TASK)
                    .param("workspace_id", workspaceId)
                    .param("origin_task_id", previousId)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional().orElse(null);
            if (!captureId.equals(pending)) return null;
            jdbc.sql(LOCK_AGENT_FOR_TASK_ENQUEUE).param("id", agentId).query(UUID.class).single();
            TaskRecord created = jdbc.sql(CREATE_MANUAL_QUICK_CREATE_RETRY)
                    .param("actor_user_id", requesterId)
                    .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                    .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                    .param("new_task_id", UuidV7.next())
                    .param("source_task_id", previousId)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional().orElse(null);
            if (created == null) return null;
            jdbc.sql(TRANSFER_PENDING_TASK)
                    .param("workspace_id", workspaceId)
                    .param("id", captureId)
                    .param("old_task_id", previousId)
                    .param("new_task_id", created.id())
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();
            return created;
        });
        if (child != null) publishQueuedTaskPostCommit(workspaceId, child);
        return Optional.ofNullable(child);
    }

    public TaskRecord enqueueChatTask(ChatTaskEnqueueRequest req) {
        return enqueueChatTask(req, true);
    }

    public TaskRecord enqueueChatWakeup(ChatTaskEnqueueRequest req) {
        return enqueueChatTask(req, false);
    }

    private TaskRecord enqueueChatTask(ChatTaskEnqueueRequest req, boolean humanAction) {
        if (req.workspaceId() == null || req.chatSessionId() == null || req.agentId() == null) {
            throw new TaskValidationException("workspace_id, chat_session_id, and agent_id are required");
        }
        AgentRow agent = loadAvailableAgentInWorkspace(req.workspaceId(), req.agentId());
        TaskAttribution rawAttr = req.initiatorUserId() != null
                ? TaskAttribution.directHuman(
                        req.initiatorUserId(), TaskAttribution.EVIDENCE_CHAT_SESSION, req.chatSessionId())
                : TaskAttribution.unattributed();
        TaskAttribution attribution = attributionResolver.applyAttributionFallback(req.workspaceId(), rawAttr, agent);
        SealedOverlay overlay = sealRuntimeOverlay(req.workspaceId(), attribution, agent);

        int priority = req.priorityOverride() != null ? req.priorityOverride() : 2;
        UUID taskId = UuidV7.next();
        OffsetDateTime fireAt = req.fireAt() == null ? null : OffsetDateTime.ofInstant(req.fireAt(), ZoneOffset.UTC);

        TaskRecord created = transactions.execute(tx -> {
            // MUL-9501: chat_session lock -> agent FOR UPDATE -> CreateChatTask (lock_task_owner_rows FOR KEY SHARE).
            if (req.lockSessionForRuntimeBind()) {
                UUID lockedSession = jdbc.sql(LOCK_CHAT_SESSION_FOR_RUNTIME_BIND)
                        .param("id", req.chatSessionId())
                        .query(UUID.class)
                        .optional()
                        .orElseThrow(() -> new TaskNotFoundException("chat session not found"));
                verifyLockedChatSessionActive(lockedSession, req.workspaceId());
            } else {
                ChatSessionHeader session = jdbc.sql(LOCK_CHAT_SESSION_FOR_ENQUEUE)
                        .param("id", req.chatSessionId())
                        .query((rs, i) -> new ChatSessionHeader(
                                rs.getObject("id", UUID.class),
                                rs.getObject("workspace_id", UUID.class),
                                rs.getString("status")))
                        .optional()
                        .orElseThrow(() -> new TaskNotFoundException("chat session not found"));
                if (!req.workspaceId().equals(session.workspaceId())) {
                    throw new TaskNotFoundException("chat session not found");
                }
                if (!"active".equals(session.status())) {
                    throw new TaskValidationException("chat session is not active");
                }
            }

            AgentRow lockedAgent = lockAvailableAgentForEnqueue(agent.id(), req.workspaceId());
            return jdbc.sql(CREATE_CHAT_TASK)
                    .param("id", taskId, Types.OTHER)
                    .param("agent_id", lockedAgent.id())
                    .param("runtime_id", lockedAgent.runtimeId(), Types.OTHER)
                    .param("priority", priority)
                    .param("chat_session_id", req.chatSessionId(), Types.OTHER)
                    .param("initiator_user_id", req.initiatorUserId(), Types.OTHER)
                    .param("originator_user_id", attribution.originatorUserId(), Types.OTHER)
                    .param("accountable_user_id", attribution.accountableUserId(), Types.OTHER)
                    .param("force_fresh_session", req.forceFreshSession(), Types.BOOLEAN)
                    .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                    .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                    .param("originator_source", attribution.source(), Types.VARCHAR)
                    .param("trigger_evidence_kind", attribution.evidenceKind(), Types.VARCHAR)
                    .param("trigger_evidence_ref_id", attribution.evidenceRefId(), Types.OTHER)
                    .param("fire_at", fireAt, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("channel_context_revision", req.channelContextRevision(), Types.BIGINT)
                    .param("context", req.contextJson(), Types.OTHER)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> new TaskNotFoundException("agent or workspace is gone"));
        });

        if (humanAction) recordHumanDelegation(attribution);
        if ("queued".equals(created.status())) {
            publishQueuedTaskPostCommit(req.workspaceId(), created);
        }
        return created;
    }

    public DocEnqueueResult enqueueDocTask(DocTaskEnqueueRequest req) {
        if (req.workspaceId() == null || req.docId() == null || req.docCommentId() == null || req.agentId() == null) {
            throw new TaskValidationException("workspace_id, doc_id, doc_comment_id, and agent_id are required");
        }
        verifyDocInWorkspace(req.workspaceId(), req.docId());
        DocCommentRow comment = loadDocCommentInWorkspace(req.workspaceId(), req.docId(), req.docCommentId());
        AgentRow agent = loadAvailableAgentInWorkspace(req.workspaceId(), req.agentId());

        UUID threadId = comment.parentId() != null ? comment.parentId() : comment.id();
        TaskAttribution attribution = attributionResolver.resolveForDocComment(req.workspaceId(), comment, agent);
        SealedOverlay overlay = sealRuntimeOverlay(req.workspaceId(), attribution, agent);

        String summary = truncateForSummary(comment.content(), TRIGGER_SUMMARY_MAX_RUNES);
        String triggerSummary = summary.isEmpty() ? null : summary;
        String contextJson = toJsonString(Map.of("type", "doc_comment", "workspace_id", req.workspaceId().toString()));

        DocEnqueueResult result = transactions.execute(tx -> {
            // MUL-9501: lock agent row first, serializing concurrent doc comments for the same agent.
            AgentRow lockedAgent = lockAvailableAgentForEnqueue(agent.id(), req.workspaceId());
            TaskRecord existingQueued = jdbc.sql(GET_QUEUED_DOC_THREAD_TASK_FOR_UPDATE)
                    .param("doc_id", req.docId())
                    .param("doc_thread_id", threadId)
                    .param("agent_id", lockedAgent.id())
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElse(null);
            if (existingQueued != null) {
                TaskRecord merged = jdbc.sql(MERGE_DOC_COMMENT_INTO_QUEUED_TASK)
                        .param("id", existingQueued.id())
                        .param("doc_comment_id", comment.id())
                        .param("trigger_summary", triggerSummary, Types.VARCHAR)
                        .param("originator_user_id", attribution.originatorUserId(), Types.OTHER)
                        .param("accountable_user_id", attribution.accountableUserId(), Types.OTHER)
                        .param("originator_source", attribution.source(), Types.VARCHAR)
                        .param("delegated_from_task_id", attribution.delegatedFromTaskId(), Types.OTHER)
                        .param("trigger_evidence_kind", attribution.evidenceKind(), Types.VARCHAR)
                        .param("trigger_evidence_ref_id", attribution.evidenceRefId(), Types.OTHER)
                        .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                        .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .single();
                return new DocEnqueueResult(merged, true);
            }
            TaskRecord created = jdbc.sql(CREATE_DOC_COMMENT_TASK)
                    .param("id", UuidV7.next())
                    .param("agent_id", lockedAgent.id())
                    .param("priority", priorityToInt("high"))
                    .param("context", contextJson, Types.OTHER)
                    .param("trigger_summary", triggerSummary, Types.VARCHAR)
                    .param("doc_id", req.docId())
                    .param("doc_thread_id", threadId)
                    .param("doc_comment_id", comment.id())
                    .param("originator_user_id", attribution.originatorUserId(), Types.OTHER)
                    .param("accountable_user_id", attribution.accountableUserId(), Types.OTHER)
                    .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                    .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                    .param("originator_source", attribution.source(), Types.VARCHAR)
                    .param("delegated_from_task_id", attribution.delegatedFromTaskId(), Types.OTHER)
                    .param("trigger_evidence_kind", attribution.evidenceKind(), Types.VARCHAR)
                    .param("trigger_evidence_ref_id", attribution.evidenceRefId(), Types.OTHER)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> new TaskNotFoundException("agent or workspace is gone"));
            return new DocEnqueueResult(created, false);
        });

        recordHumanDelegation(attribution);
        if (result.merged()) {
            runPostCommit(() -> publishTaskEvent("task:coalesced", req.workspaceId(), result.task(), Map.of()));
        } else {
            publishQueuedTaskPostCommit(req.workspaceId(), result.task());
        }
        return result;
    }

    public TaskRecord enqueueAutopilotTask(AutopilotTaskEnqueueRequest req) {
        if (req.workspaceId() == null
                || req.autopilotId() == null
                || req.autopilotRunId() == null
                || req.agentId() == null) {
            throw new TaskValidationException(
                    "workspace_id, autopilot_id, autopilot_run_id, and agent_id are required");
        }
        AgentRow agent = loadAvailableAgentInWorkspace(req.workspaceId(), req.agentId());
        TaskAttribution attribution = attributionResolver.resolveForAutopilotTask(
                req.workspaceId(), req.autopilotId(), req.autopilotRunId(), req.triggerId(), req.actorUserId(), agent);
        String summary = truncateForSummary(req.autopilotTitle(), TRIGGER_SUMMARY_MAX_RUNES);
        String triggerSummary = summary.isEmpty() ? null : summary;
        UUID taskId = UuidV7.next();

        TaskRecord created = transactions.execute(tx -> {
            AgentRow lockedAgent = lockAvailableAgentForEnqueue(agent.id(), req.workspaceId());
            TaskRecord row = jdbc.sql(CREATE_AUTOPILOT_TASK)
                    .param("id", taskId, Types.OTHER)
                    .param("agent_id", lockedAgent.id())
                    .param("runtime_id", lockedAgent.runtimeId(), Types.OTHER)
                    .param("priority", 0)
                    .param("autopilot_run_id", req.autopilotRunId(), Types.OTHER)
                    .param("trigger_summary", triggerSummary, Types.VARCHAR)
                    .param("originator_user_id", attribution.originatorUserId(), Types.OTHER)
                    .param("accountable_user_id", attribution.accountableUserId(), Types.OTHER)
                    .param("rule_version_id", attribution.ruleVersionId(), Types.OTHER)
                    .param("originator_source", attribution.source(), Types.VARCHAR)
                    .param("trigger_evidence_kind", attribution.evidenceKind(), Types.VARCHAR)
                    .param("trigger_evidence_ref_id", attribution.evidenceRefId(), Types.OTHER)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> new TaskNotFoundException("agent or workspace is gone"));
            jdbc.sql(UPDATE_AUTOPILOT_RUN_RUNNING)
                    .param("id", req.autopilotRunId())
                    .param("task_id", row.id())
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();
            return row;
        });

        recordHumanDelegation(attribution);
        publishQueuedTaskPostCommit(req.workspaceId(), created);
        return created;
    }

    // =========================================================================
    // 2. Cancellation Paths (Single, CAS Queue Edit/Remove, Issue/Doc/Agent)
    // =========================================================================

    public CancelTaskResult cancelTask(UUID taskId, TaskCancellationActor actor) {
        return cancelTask(taskId, CancelTaskOptions.standard(actor));
    }

    public CancelTaskResult cancelTask(UUID taskId, CancelTaskOptions options) {
        if (taskId == null) {
            throw new TaskValidationException("task_id is required");
        }
        CancelTaskOptions opts = options != null ? options : CancelTaskOptions.standard(TaskCancellationActor.SYSTEM);
        TaskCancellationActor actor = opts.actor() != null ? opts.actor() : TaskCancellationActor.SYSTEM;

        if (opts.queuedOnly()) {
            return cancelQueuedChatTaskCas(taskId, opts, actor);
        }

        record CancelTxOutcome(
                TaskRecord task,
                boolean transitioned,
                List<TaskRecord> requeuedSupplements) {}

        CancelTxOutcome txOutcome = transactions.execute(tx -> {
            // Serialize against chat session deletion/finalization when linked to a chat session.
            jdbc.sql(LOCK_CHAT_SESSION_FOR_TASK).param("task_id", taskId).query(UUID.class).optional();

            if (opts.claimRuntimeId() != null && opts.claimDispatchedAt() != null) {
                OptionalClaimLock locked = jdbc.sql(LOCK_TASK_CLAIM_GENERATION)
                        .param("task_id", taskId)
                        .param("runtime_id", opts.claimRuntimeId())
                        .param("dispatched_at", OffsetDateTime.ofInstant(opts.claimDispatchedAt(), ZoneOffset.UTC),
                                Types.TIMESTAMP_WITH_TIMEZONE)
                        .query((rs, i) -> new OptionalClaimLock(rs.getObject("id", UUID.class)))
                        .optional()
                        .orElse(null);
                if (locked == null) {
                    TaskRecord current = getTask(taskId);
                    return new CancelTxOutcome(current, false, List.of());
                }
            }

            TaskRecord cancelled;
            if (actor.isUserInitiated()) {
                cancelled = jdbc.sql(CANCEL_AGENT_TASK_BY_USER)
                        .param("id", taskId)
                        .param("cancelled_by_type", actor.normalizedType())
                        .param("cancelled_by_id", actor.normalizedId(), Types.OTHER)
                        .param("cancelled_by_name", actor.normalizedName(), Types.VARCHAR)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
            } else if (opts.refusalReason() != null && !opts.refusalReason().isBlank()) {
                String message = opts.refusalMessage() != null ? opts.refusalMessage() : opts.refusalReason();
                cancelled = jdbc.sql(CANCEL_AGENT_TASK_WITH_REASON)
                        .param("id", taskId)
                        .param("failure_reason", opts.refusalReason())
                        .param("error", message)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
            } else {
                cancelled = jdbc.sql(CANCEL_AGENT_TASK)
                        .param("id", taskId)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
            }

            if (cancelled == null) {
                TaskRecord existing = getTask(taskId);
                return new CancelTxOutcome(existing, false, List.of());
            }

            jdbc.sql(MARK_PI_PROCESS_CLEANUP_PENDING).param("id", cancelled.id()).update();
            List<TaskRecord> requeued = settleTerminalTaskStateInTx(cancelled);
            if (cancelled.chatSessionId() != null) {
                jdbc.sql(ADVANCE_CANCELLED_CHAT_SESSION_POINTER)
                        .param("task_id", cancelled.id())
                        .update();
            }
            return new CancelTxOutcome(cancelled, true, requeued);
        });

        if (!txOutcome.transitioned()) {
            return new CancelTaskResult(txOutcome.task(), null);
        }

        TaskRecord cancelled = txOutcome.task();
        deleteTaskTokensBestEffort(cancelled.id());

        CancelledChatMessageResult chatResult = null;
        if (cancelled.chatSessionId() != null) {
            chatResult = finalizeCancelledChatMessage(cancelled, opts.clientSupportsDraftRestore());
        }

        UUID workspaceId = resolveTaskWorkspaceId(cancelled);
        Long issueRevision = resolveIssueRevision(cancelled.issueId());

        TaskRecord finalTask = getTask(cancelled.id());
        runPostCommit(() -> {
            for (TaskRecord supplementTask : txOutcome.requeuedSupplements()) {
                UUID suppWorkspace = resolveTaskWorkspaceId(supplementTask);
                if (suppWorkspace != null) {
                    publishTaskEvent("task:queued", suppWorkspace, supplementTask, Map.of());
                }
                wakeupBroadcaster.notifyTaskAvailable(
                        supplementTask.runtimeId(), supplementTask.agentId(), supplementTask.id());
            }
            reconcileAgentStatus(finalTask.agentId());
            if (finalTask.issueId() != null && actor.isUserInitiated() && workspaceId != null) {
                recordIssueActivity(
                        workspaceId,
                        finalTask.issueId(),
                        actor.normalizedType(),
                        actor.normalizedId(),
                        "task_cancelled",
                        Map.of("task_id", finalTask.id().toString(), "agent_id", finalTask.agentId().toString()));
            }
            if (workspaceId != null) {
                Map<String, Object> extra = issueRevision != null && issueRevision > 0
                        ? Map.of("issue_revision", issueRevision)
                        : Map.of();
                publishTaskEvent("task:cancelled", workspaceId, finalTask, extra);
            }
            notifyTaskFinished(finalTask);
        });

        return new CancelTaskResult(finalTask, chatResult);
    }

    private CancelTaskResult cancelQueuedChatTaskCas(
            UUID taskId, CancelTaskOptions opts, TaskCancellationActor actor) {
        if (opts.expectedChatSessionId() == null) {
            throw new TaskValidationException("chat_session_id is required when expected_status is queued");
        }
        String action = opts.queueAction() == null || opts.queueAction().isBlank()
                ? CancelTaskOptions.QUEUE_ACTION_EDIT
                : opts.queueAction();
        if (!CancelTaskOptions.QUEUE_ACTION_EDIT.equals(action)
                && !CancelTaskOptions.QUEUE_ACTION_REMOVE.equals(action)) {
            throw new TaskValidationException("queue_action must be edit or remove");
        }

        record CasOutcome(TaskRecord task, CancelledChatMessageResult chatMessage) {}

        CasOutcome outcome = transactions.execute(tx -> {
            jdbc.sql(LOCK_CHAT_SESSION_FOR_TASK).param("task_id", taskId).query(UUID.class).optional();
            TaskRecord cancelled = jdbc.sql(CANCEL_QUEUED_AGENT_TASK)
                    .param("id", taskId)
                    .param("chat_session_id", opts.expectedChatSessionId())
                    .param("cancelled_by_type", actor.normalizedType())
                    .param("cancelled_by_id", actor.normalizedId(), Types.OTHER)
                    .param("cancelled_by_name", actor.normalizedName(), Types.VARCHAR)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElseThrow(TaskNoLongerQueuedException::new);

            settleTerminalTaskStateInTx(cancelled);
            CancelledChatMessageResult settledChat = settleQueuedChatInputInTx(
                    cancelled, CancelTaskOptions.QUEUE_ACTION_EDIT.equals(action));
            return new CasOutcome(cancelled, settledChat);
        });

        deleteTaskTokensBestEffort(outcome.task().id());
        UUID workspaceId = resolveTaskWorkspaceId(outcome.task());
        runPostCommit(() -> {
            reconcileAgentStatus(outcome.task().agentId());
            if (workspaceId != null) {
                publishTaskEvent("task:cancelled", workspaceId, outcome.task(), Map.of());
            }
            notifyTaskFinished(outcome.task());
        });
        return new CancelTaskResult(outcome.task(), outcome.chatMessage());
    }

    /**
     * Cancels non-executing pending tasks ({@code queued}, {@code dispatched}, {@code deferred})
     * for {@code (issueId, agentId)} in the specified comment thread, leaving {@code running} and
     * {@code waiting_local_directory} tasks untouched.
     */
    public List<TaskRecord> cancelPendingTasksForIssue(UUID issueId, UUID agentId, UUID threadCommentId) {
        if (issueId == null || agentId == null) {
            throw new TaskValidationException("issue_id and agent_id are required");
        }
        List<TaskRecord> cancelled = transactions.execute(tx -> {
            List<TaskRecord> rows = jdbc.sql(CANCEL_PENDING_TASKS_IN_THREAD)
                    .param("issue_id", issueId)
                    .param("agent_id", agentId)
                    .param("thread_comment_id", threadCommentId, Types.OTHER)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();
            settleBulkCancelledTasksInTx(rows);
            return rows;
        });
        afterBulkCancel(cancelled);
        return cancelled;
    }

    /** Cancels every active task linked to an issue (used during issue deletion cleanup). */
    public List<TaskRecord> cancelTasksForIssue(UUID issueId) {
        if (issueId == null) {
            throw new TaskValidationException("issue_id is required");
        }
        List<TaskRecord> cancelled = transactions.execute(tx -> {
            List<TaskRecord> rows = jdbc.sql(CANCEL_AGENT_TASKS_BY_ISSUE)
                    .param("issue_id", issueId)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();
            settleBulkCancelledTasksInTx(rows);
            return rows;
        });
        afterBulkCancel(cancelled);
        return cancelled;
    }

    /** Cancels every active task linked to a document (used during document deletion cleanup). */
    public List<TaskRecord> cancelTasksForDoc(UUID docId) {
        if (docId == null) {
            throw new TaskValidationException("doc_id is required");
        }
        List<TaskRecord> cancelled = transactions.execute(tx -> {
            List<TaskRecord> rows = jdbc.sql(CANCEL_AGENT_TASKS_BY_DOC)
                    .param("doc_id", docId)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();
            settleBulkCancelledTasksInTx(rows);
            return rows;
        });
        afterBulkCancel(cancelled);
        return cancelled;
    }

    /** Cancels every active task belonging to an agent and reconciles the agent's status. */
    public List<TaskRecord> cancelTasksForAgent(UUID agentId) {
        if (agentId == null) {
            throw new TaskValidationException("agent_id is required");
        }
        List<TaskRecord> cancelled = transactions.execute(tx -> {
            List<TaskRecord> rows = jdbc.sql(CANCEL_AGENT_TASKS_BY_AGENT)
                    .param("agent_id", agentId)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();
            jdbc.sql(WITHDRAW_CHAT_SUPPLEMENTS_BY_AGENT).param("agent_id", agentId).update();
            settleBulkCancelledTasksInTx(rows);
            return rows;
        });
        for (TaskRecord row : cancelled) {
            deleteTaskTokensBestEffort(row.id());
        }
        runPostCommit(() -> {
            for (TaskRecord row : cancelled) {
                UUID wsId = resolveTaskWorkspaceId(row);
                if (wsId != null) {
                    publishTaskEvent("task:cancelled", wsId, row, Map.of());
                }
            }
            reconcileAgentStatus(agentId);
            notifyTasksFinished(cancelled);
        });
        return cancelled;
    }

    // =========================================================================
    // 3. Manual Rerun (202 Accepted semantics, non-executing pending clear)
    // =========================================================================

    public RerunTaskResult rerunIssueOrTask(
            UUID workspaceId, UUID issueId, UUID sourceTaskId, UUID actorUserId, boolean fresh) {
        return rerunIssueOrTask(workspaceId, issueId, sourceTaskId, actorUserId, fresh, id -> true);
    }

    public RerunTaskResult rerunIssueOrTask(
            UUID workspaceId,
            UUID issueId,
            UUID sourceTaskId,
            UUID actorUserId,
            boolean fresh,
            Predicate<UUID> canInvokeAgent) {
        if (workspaceId == null || issueId == null || actorUserId == null) {
            throw new TaskValidationException("workspace_id, issue_id, and actor_user_id are required");
        }
        IssueRow issue = loadIssueInWorkspace(workspaceId, issueId);

        UUID targetAgentId;
        boolean isLeaderTask = false;
        UUID squadId = null;
        UUID triggerCommentId = null;
        List<UUID> coalescedCommentIds = List.of();
        UUID threadAnchorCommentId = null;

        if (sourceTaskId != null) {
            TaskRecord source = getTask(sourceTaskId);
            if (!issueId.equals(source.issueId())
                    || source.chatSessionId() != null
                    || source.autopilotRunId() != null
                    || source.docId() != null) {
                throw new TaskValidationException("source task does not belong to this issue");
            }
            JsonNode ctx = parseJson(source.contextJson());
            if ("triage".equals(ctx.path("type").textValue())
                    || "quick_create".equals(ctx.path("type").textValue())) {
                throw new TaskValidationException("triage and quick-create runs cannot be rerun as issue tasks");
            }
            targetAgentId = source.agentId();
            isLeaderTask = source.isLeaderTask();
            squadId = source.squadId();
            CommentPlan plan = repairSurvivingCommentPlan(
                    workspaceId, issueId, source.triggerCommentId(), source.coalescedCommentIds());
            triggerCommentId = plan.triggerCommentId();
            coalescedCommentIds = plan.coalescedCommentIds();
            threadAnchorCommentId = triggerCommentId != null ? triggerCommentId : source.commentThreadId();
        } else {
            if (issue.triageState() != null && !issue.triageState().isEmpty()) {
                throw new IssueInTriageException();
            }
            if ("agent".equals(issue.assigneeType()) && issue.assigneeId() != null) {
                targetAgentId = issue.assigneeId();
            } else if ("squad".equals(issue.assigneeType()) && issue.assigneeId() != null) {
                UUID leaderId = jdbc.sql("SELECT leader_id FROM squad WHERE id = :id AND workspace_id = :ws")
                        .param("id", issue.assigneeId())
                        .param("ws", workspaceId)
                        .query(UUID.class)
                        .optional()
                        .orElseThrow(() -> new TaskValidationException("assigned squad has no leader agent"));
                targetAgentId = leaderId;
                isLeaderTask = true;
                squadId = issue.assigneeId();
            } else {
                throw new TaskValidationException("issue must be assigned to an agent or squad to rerun");
            }
        }

        loadAvailableAgentInWorkspace(workspaceId, targetAgentId);
        if (canInvokeAgent != null && !canInvokeAgent.test(targetAgentId)) {
            throw new InvocationNotAllowedException();
        }

        List<TaskRecord> cleared = new ArrayList<>(
                cancelPendingTasksForIssue(issueId, targetAgentId, threadAnchorCommentId));

        IssueTaskEnqueueRequest enqueueReq = new IssueTaskEnqueueRequest(
                workspaceId,
                issueId,
                targetAgentId,
                issue.priority(),
                RunOrigin.NAMED,
                actorUserId,
                triggerCommentId,
                coalescedCommentIds,
                false,
                isLeaderTask,
                squadId,
                null,
                null,
                null,
                true,
                fresh,
                sourceTaskId,
                null,
                false);

        TaskRecord created;
        try {
            created = enqueueIssueTask(enqueueReq);
        } catch (DuplicatePendingTaskException retryConflict) {
            cleared.addAll(cancelPendingTasksForIssue(issueId, targetAgentId, threadAnchorCommentId));
            created = enqueueIssueTask(enqueueReq);
        }

        TaskRecord finalCreated = created;
        runPostCommit(() -> {
            recordIssueActivity(
                    workspaceId,
                    issueId,
                    "member",
                    actorUserId,
                    "task_rerun",
                    Map.of(
                            "task_id", finalCreated.id().toString(),
                            "agent_id", finalCreated.agentId().toString(),
                            "fresh", Boolean.toString(fresh)));
            maybeAutoArchiveActorInboxOnAgentTrigger(workspaceId, issueId, actorUserId);
        });

        return new RerunTaskResult(created, List.copyOf(cleared), fresh);
    }

    // =========================================================================
    // 4. Atomic Queued Issue Task Reassignment
    // =========================================================================

    public ReassignTaskResult reassignQueuedIssueTask(
            UUID workspaceId, UUID issueId, UUID taskId, UUID targetAgentId, TaskCancellationActor actor) {
        return reassignQueuedIssueTask(workspaceId, issueId, taskId, targetAgentId, actor, id -> true);
    }

    public ReassignTaskResult reassignQueuedIssueTask(
            UUID workspaceId,
            UUID issueId,
            UUID taskId,
            UUID targetAgentId,
            TaskCancellationActor actor,
            Predicate<UUID> canInvokeAgent) {
        if (workspaceId == null || issueId == null || taskId == null || targetAgentId == null) {
            throw new TaskValidationException("workspace_id, issue_id, task_id, and target_agent_id are required");
        }
        TaskCancellationActor cancelActor = actor != null ? actor : TaskCancellationActor.SYSTEM;
        IssueRow issue = loadIssueInWorkspace(workspaceId, issueId);
        TaskRecord initial = getTask(taskId);

        validateEligibleIssueTaskForReassign(issueId, initial, targetAgentId);

        AgentRow targetAgent = jdbc.sql(GET_AGENT)
                .param("id", targetAgentId)
                .query((rs, i) -> AgentRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("target agent not found"));
        if (!workspaceId.equals(targetAgent.workspaceId()) || !"user".equals(targetAgent.kind())) {
            throw new TaskNotFoundException("target agent not found");
        }
        if (targetAgent.archivedAt() != null || targetAgent.runtimeId() == null) {
            throw new TaskValidationException("target agent is unavailable");
        }
        if (canInvokeAgent != null && !canInvokeAgent.test(targetAgentId)) {
            throw new InvocationNotAllowedException();
        }

        CommentPlan initialPlan = repairSurvivingCommentPlan(
                workspaceId, issueId, initial.triggerCommentId(), initial.coalescedCommentIds());
        boolean hasComments = initialPlan.triggerCommentId() != null || !initialPlan.coalescedCommentIds().isEmpty();
        RunOrigin origin = hasComments ? RunOrigin.NAMED : RunOrigin.DERIVED;
        if (origin == RunOrigin.DERIVED) {
            guardIssueNotInTriage(issueId);
        }

        UUID actingMemberId = "member".equals(cancelActor.normalizedType()) ? cancelActor.normalizedId() : null;
        TaskAttribution attribution = attributionResolver.resolveForIssueTask(
                workspaceId, issue, targetAgent, actingMemberId, initialPlan.triggerCommentId(), hasComments);
        attributionResolver.guardRunProjectAccess(workspaceId, issue.projectId(), attribution, targetAgent.ownerId());
        SealedOverlay overlay = sealRuntimeOverlay(workspaceId, attribution, targetAgent);

        String headSha = resolveIssueReviewHeadSha(issueId);
        String initialSummary = buildCommentTriggerSummary(workspaceId, initialPlan.triggerCommentId());

        record ReassignTxOutcome(
                TaskRecord cancelled,
                TaskRecord replacement,
                boolean coalesced,
                boolean assigneeUpdated,
                String prevAssigneeType,
                UUID prevAssigneeId) {}

        ReassignTxOutcome txOutcome;
        try {
            txOutcome = transactions.execute(tx -> {
                // Lock target agent first so MUL-9501 agent -> lock_task_owner_rows order holds.
                AgentRow lockedTarget = lockAvailableAgentForEnqueue(targetAgentId, workspaceId);

                TaskRecord lockedSource = jdbc.sql(LOCK_QUEUED_ISSUE_TASK_FOR_REASSIGN)
                        .param("id", taskId)
                        .param("issue_id", issueId)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElseThrow(() -> new TaskNotFoundException("task not found"));

                validateEligibleIssueTaskForReassign(issueId, lockedSource, targetAgentId);

                CommentPlan livePlan = repairSurvivingCommentPlan(
                        workspaceId, issueId, lockedSource.triggerCommentId(), lockedSource.coalescedCommentIds());
                String liveSummary = livePlan.triggerCommentId() != null
                        && !livePlan.triggerCommentId().equals(initialPlan.triggerCommentId())
                        ? buildCommentTriggerSummary(workspaceId, livePlan.triggerCommentId())
                        : initialSummary;

                TaskRecord merged = executeCommentMerge(
                        jdbc.sql(MERGE_REASSIGNED_COMMENTS_INTO_QUEUED_TASK)
                                .param("issue_id", issueId)
                                .param("agent_id", lockedTarget.id())
                                .param("new_trigger_comment_id", livePlan.triggerCommentId(), Types.OTHER)
                                .param("extra_comment_ids", toUuidArrayParam(livePlan.coalescedCommentIds()), Types.ARRAY),
                        liveSummary, attribution, overlay, headSha);
                boolean coalesced = merged != null;
                TaskRecord replacement = merged;
                if (replacement == null) {
                    IssueTaskEnqueueRequest createReq = new IssueTaskEnqueueRequest(
                            workspaceId,
                            issueId,
                            lockedTarget.id(),
                            null,
                            origin,
                            actingMemberId,
                            livePlan.triggerCommentId(),
                            livePlan.coalescedCommentIds(),
                            hasComments,
                            false,
                            null,
                            lockedSource.handoffNote(),
                            lockedSource.workflowStep(),
                            null,
                            lockedSource.forceFreshSession(),
                            false,
                            null,
                            null,
                            false);
                    replacement = bindIssueEnqueueParams(
                                    jdbc.sql(CREATE_AGENT_TASK),
                                    UuidV7.next(),
                                    lockedTarget,
                                    issueId,
                                    lockedSource.priority(),
                                    createReq,
                                    null,
                                    headSha,
                                    liveSummary,
                                    attribution,
                                    overlay)
                            .param("workflow_step", lockedSource.workflowStep(), Types.VARCHAR)
                            .param("workflow_handoff_revision", null, Types.BIGINT)
                            .param("fresh_rerun", false, Types.BOOLEAN)
                            .param("fire_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                            .query((rs, i) -> TaskRecord.fromResultSet(rs))
                            .optional()
                            .orElseThrow(() -> new TaskNotFoundException("issue, agent, or workspace is gone"));
                    if (origin == RunOrigin.DERIVED) {
                        jdbc.sql(ACKNOWLEDGE_ISSUE_BLOCKER_RELEASE)
                                .param("task_id", replacement.id())
                                .update();
                    }
                }

                TaskRecord cancelled = jdbc.sql(CANCEL_QUEUED_ISSUE_TASK_FOR_REASSIGN)
                        .param("id", lockedSource.id())
                        .param("cancelled_by_type", cancelActor.normalizedType())
                        .param("cancelled_by_id", cancelActor.normalizedId(), Types.OTHER)
                        .param("cancelled_by_name", cancelActor.normalizedName(), Types.VARCHAR)
                        .param("reassigned_to_task_id", replacement.id().toString())
                        .param("reassigned_to_agent_id", lockedTarget.id().toString())
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElseThrow(TaskNoLongerQueuedException::new);

                settleTerminalTaskStateInTx(cancelled);

                boolean assigneeUpdated = false;
                String prevAssigneeType = null;
                UUID prevAssigneeId = null;
                boolean isDirectAssignTask = lockedSource.triggerCommentId() == null
                        && lockedSource.coalescedCommentIds().isEmpty();
                if (isDirectAssignTask) {
                    IssueRow lockedIssue = jdbc.sql(LOCK_ISSUE_FOR_ASSIGNEE_REASSIGN)
                            .param("id", issueId)
                            .param("workspace_id", workspaceId)
                            .query((rs, i) -> IssueRow.fromResultSet(rs))
                            .optional()
                            .orElse(null);
                    if (lockedIssue != null && matchesSourceAssignee(lockedIssue, lockedSource)) {
                        prevAssigneeType = lockedIssue.assigneeType();
                        prevAssigneeId = lockedIssue.assigneeId();
                        jdbc.sql(UPDATE_ISSUE_ASSIGNEE_TO_AGENT)
                                .param("id", issueId)
                                .param("workspace_id", workspaceId)
                                .param("agent_id", lockedTarget.id())
                                .query((rs, i) -> IssueRow.fromResultSet(rs))
                                .single();
                        assigneeUpdated = true;
                    }
                }
                return new ReassignTxOutcome(
                        cancelled, replacement, coalesced, assigneeUpdated, prevAssigneeType, prevAssigneeId);
            });
        } catch (DataAccessException e) {
            if (isPendingSlotUniqueViolation(e)) {
                throw new TargetAlreadyPendingException(e);
            }
            throw e;
        }

        if (!txOutcome.coalesced()) recordHumanDelegation(attribution);
        deleteTaskTokensBestEffort(txOutcome.cancelled().id());
        Long issueRevision = resolveIssueRevision(issueId);

        runPostCommit(() -> {
            reconcileAgentStatus(txOutcome.cancelled().agentId());
            Map<String, Object> cancelExtra = issueRevision != null && issueRevision > 0
                    ? Map.of("issue_revision", issueRevision)
                    : Map.of();
            publishTaskEvent("task:cancelled", workspaceId, txOutcome.cancelled(), cancelExtra);
            notifyTaskFinished(txOutcome.cancelled());

            if (txOutcome.coalesced()) {
                publishTaskEvent("task:coalesced", workspaceId, txOutcome.replacement(), Map.of());
            } else {
                publishTaskEvent("task:queued", workspaceId, txOutcome.replacement(), Map.of());
            }
            wakeupBroadcaster.notifyTaskAvailable(
                    txOutcome.replacement().runtimeId(),
                    txOutcome.replacement().agentId(),
                    txOutcome.replacement().id());

            if (txOutcome.assigneeUpdated()) {
                Map<String, Object> issuePayload = loadIssuePayloadMap(workspaceId, issueId);
                Map<String, Object> updatedPayload = new LinkedHashMap<>();
                updatedPayload.put("issue", issuePayload);
                updatedPayload.put("assignee_changed", true);
                updatedPayload.put("prev_assignee_type", txOutcome.prevAssigneeType());
                updatedPayload.put(
                        "prev_assignee_id",
                        txOutcome.prevAssigneeId() == null ? null : txOutcome.prevAssigneeId().toString());
                events.publishEvent(new WorkspaceEvent(
                        "issue:updated",
                        workspaceId,
                        cancelActor.normalizedType(),
                        cancelActor.normalizedId(),
                        updatedPayload,
                        null));
            } else {
                recordIssueActivity(
                        workspaceId,
                        issueId,
                        cancelActor.normalizedType(),
                        cancelActor.normalizedId(),
                        "task_reassigned",
                        Map.of(
                                "task_id", txOutcome.replacement().id().toString(),
                                "from_agent_id", txOutcome.cancelled().agentId().toString(),
                                "to_agent_id", txOutcome.replacement().agentId().toString()));
            }
        });

        return new ReassignTaskResult(
                txOutcome.cancelled(),
                txOutcome.replacement(),
                txOutcome.coalesced(),
                txOutcome.assigneeUpdated());
    }

    // =========================================================================
    // 5. Agent Status Reconciliation & Internal Helpers
    // =========================================================================

    public void reconcileAgentStatus(UUID agentId) {
        if (agentId == null) {
            return;
        }
        Map<String, Object> updatedAgent = jdbc.sql(REFRESH_AGENT_STATUS)
                .param("agent_id", agentId)
                .query((rs, i) -> mapAgentStatusPayload(rs))
                .optional()
                .orElse(null);
        if (updatedAgent == null) {
            return;
        }
        UUID workspaceId = UUID.fromString(updatedAgent.get("workspace_id").toString());
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent("agent:status", workspaceId, "system", null, Map.of("agent", updatedAgent), null));
    }

    private void guardIssueNotInTriage(UUID issueId) {
        record Admission(String triageState, boolean blocked) {}
        Admission admission = jdbc.sql(GET_ISSUE_RUN_ADMISSION)
                .param("issue_id", issueId)
                .query((rs, i) -> new Admission(rs.getString("triage_state"), rs.getBoolean("blocked")))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("issue not found"));
        if (admission.triageState() != null && !admission.triageState().isEmpty()) {
            throw new IssueInTriageException();
        }
        if (admission.blocked()) {
            throw new IssueHasBlockersException();
        }
    }

    private IssueRow loadIssueInWorkspace(UUID workspaceId, UUID issueId) {
        return jdbc.sql("SELECT * FROM issue WHERE id = :id AND workspace_id = :ws")
                .param("id", issueId)
                .param("ws", workspaceId)
                .query((rs, i) -> IssueRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("issue not found"));
    }

    private AgentRow loadAvailableAgentInWorkspace(UUID workspaceId, UUID agentId) {
        AgentRow agent = jdbc.sql(GET_AGENT)
                .param("id", agentId)
                .query((rs, i) -> AgentRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("agent not found"));
        if (!workspaceId.equals(agent.workspaceId())) {
            throw new TaskNotFoundException("agent not found");
        }
        if (agent.archivedAt() != null) {
            throw new TaskValidationException("agent is archived");
        }
        if (agent.runtimeId() == null) {
            throw new TaskValidationException("agent has no runtime");
        }
        return agent;
    }

    private AgentRow lockAvailableAgentForEnqueue(UUID agentId, UUID workspaceId) {
        AgentRow locked = jdbc.sql(GET_AGENT_FOR_CLAIM_UPDATE)
                .param("id", agentId)
                .query((rs, i) -> AgentRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("agent not found"));
        if (!workspaceId.equals(locked.workspaceId())) {
            throw new TaskNotFoundException("agent not found");
        }
        if (locked.archivedAt() != null) {
            throw new TaskValidationException("agent is archived");
        }
        if (locked.runtimeId() == null) {
            throw new TaskValidationException("agent has no runtime");
        }
        return locked;
    }

    private void verifyLockedChatSessionActive(UUID chatSessionId, UUID workspaceId) {
        ChatSessionHeader header = jdbc.sql("SELECT id, workspace_id, status FROM chat_session WHERE id = :id")
                .param("id", chatSessionId)
                .query((rs, i) -> new ChatSessionHeader(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("status")))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("chat session not found"));
        if (!workspaceId.equals(header.workspaceId())) {
            throw new TaskNotFoundException("chat session not found");
        }
        if (!"active".equals(header.status())) {
            throw new TaskValidationException("chat session is not active");
        }
    }

    private void verifyDocInWorkspace(UUID workspaceId, UUID docId) {
        boolean exists = Boolean.TRUE.equals(
                jdbc.sql("SELECT EXISTS (SELECT 1 FROM doc WHERE id = :id AND workspace_id = :ws)")
                        .param("id", docId)
                        .param("ws", workspaceId)
                        .query(Boolean.class)
                        .single());
        if (!exists) {
            throw new TaskNotFoundException("doc not found");
        }
    }

    private DocCommentRow loadDocCommentInWorkspace(UUID workspaceId, UUID docId, UUID commentId) {
        return jdbc.sql("""
                SELECT id, workspace_id, doc_id, parent_id, author_type, author_id, content, source_task_id, created_at
                FROM doc_comment
                WHERE id = :id AND doc_id = :doc_id AND workspace_id = :ws
                """)
                .param("id", commentId)
                .param("doc_id", docId)
                .param("ws", workspaceId)
                .query((rs, i) -> DocCommentRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new TaskNotFoundException("doc comment not found"));
    }

    private SealedOverlay sealRuntimeOverlay(UUID workspaceId, TaskAttribution attribution, AgentRow agent) {
        if (overlaySealer == null) {
            return SealedOverlay.EMPTY;
        }
        SealedOverlay sealed = overlaySealer.buildAndSeal(
                workspaceId,
                attribution.originatorUserId(),
                agent.id(),
                agent.ownerId(),
                agent.composioToolkitAllowlist());
        return sealed != null ? sealed : SealedOverlay.EMPTY;
    }

    private String resolveIssueReviewHeadSha(UUID issueId) {
        try {
            return jdbc.sql(GET_ISSUE_REVIEW_HEAD_SHA)
                    .param("issue_id", issueId)
                    .query(String.class)
                    .optional()
                    .orElse("");
        } catch (DataAccessException ignored) {
            return "";
        }
    }

    private String buildCommentTriggerSummary(UUID workspaceId, UUID commentId) {
        if (commentId == null) {
            return null;
        }
        CommentRow comment = attributionResolver.loadCommentInWorkspace(workspaceId, commentId);
        if (comment == null) {
            return null;
        }
        String truncated = truncateForSummary(comment.content(), TRIGGER_SUMMARY_MAX_RUNES);
        return truncated.isEmpty() ? null : truncated;
    }

    private JdbcClient.StatementSpec bindIssueEnqueueParams(
            JdbcClient.StatementSpec stmt,
            UUID taskId,
            AgentRow agent,
            UUID issueId,
            int priority,
            IssueTaskEnqueueRequest req,
            UUID usageSquadId,
            String headSha,
            String triggerSummary,
            TaskAttribution attribution,
            SealedOverlay overlay) {
        return stmt.param("id", taskId, Types.OTHER)
                .param("agent_id", agent.id())
                .param("runtime_id", agent.runtimeId(), Types.OTHER)
                .param("issue_id", issueId, Types.OTHER)
                .param("priority", priority)
                .param("trigger_comment_id", req.triggerCommentId(), Types.OTHER)
                .param("coalesced_comment_ids", toUuidArrayParam(req.coalescedCommentIds()), Types.ARRAY)
                .param("trigger_summary", triggerSummary, Types.VARCHAR)
                .param("force_fresh_session", req.forceFreshSession(), Types.BOOLEAN)
                .param("is_leader_task", req.isLeaderTask(), Types.BOOLEAN)
                .param("handoff_note", req.handoffNote(), Types.VARCHAR)
                .param("squad_id", req.squadId(), Types.OTHER)
                .param("usage_squad_id", usageSquadId, Types.OTHER)
                .param("head_sha", headSha, Types.VARCHAR)
                .param("originator_user_id", attribution.originatorUserId(), Types.OTHER)
                .param("accountable_user_id", attribution.accountableUserId(), Types.OTHER)
                .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                .param("originator_source", attribution.source(), Types.VARCHAR)
                .param("delegated_from_task_id", attribution.delegatedFromTaskId(), Types.OTHER)
                .param("rule_version_id", attribution.ruleVersionId(), Types.OTHER)
                .param("rerun_of_task_id", req.rerunOfTaskId(), Types.OTHER)
                .param("trigger_evidence_kind", attribution.evidenceKind(), Types.VARCHAR)
                .param("trigger_evidence_ref_id", attribution.evidenceRefId(), Types.OTHER);
    }

    private List<TaskRecord> settleTerminalTaskStateInTx(TaskRecord task) {
        jdbc.sql(SETTLE_TERMINAL_TASK_SUPPLEMENTS)
                .param("task_ids", new SqlArrayValue("uuid", new Object[] {task.id()}))
                .update();
        if (!task.deliveredCommentIds().isEmpty()) {
            jdbc.sql(SETTLE_DELEGATED_FAILURE_RECOVERIES)
                    .param("task_id", task.id())
                    .update();
        }
        if (task.chatSessionId() != null) {
            return requeueUndeliveredChatSupplementsInTx(task);
        }
        return List.of();
    }

    private void settleBulkCancelledTasksInTx(List<TaskRecord> cancelled) {
        if (cancelled.isEmpty()) {
            return;
        }
        Object[] ids = cancelled.stream().map(TaskRecord::id).toArray();
        jdbc.sql(SETTLE_TERMINAL_TASK_SUPPLEMENTS)
                .param("task_ids", new SqlArrayValue("uuid", ids))
                .update();
        for (TaskRecord task : cancelled) {
            if (!task.deliveredCommentIds().isEmpty()) {
                jdbc.sql(SETTLE_DELEGATED_FAILURE_RECOVERIES)
                        .param("task_id", task.id())
                        .update();
            }
            if (task.chatSessionId() != null) {
                jdbc.sql(ADVANCE_CANCELLED_CHAT_SESSION_POINTER)
                        .param("task_id", task.id())
                        .update();
            }
        }
    }

    private List<TaskRecord> requeueUndeliveredChatSupplementsInTx(TaskRecord cancelledTask) {
        record PendingSupplement(UUID messageId, UUID workspaceId, UUID authorId) {}
        List<PendingSupplement> supplements = jdbc.sql(LOCK_UNDELIVERED_CHAT_SUPPLEMENTS)
                .param("task_id", cancelledTask.id())
                .query((rs, i) -> new PendingSupplement(
                        rs.getObject("message_id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("author_id", UUID.class)))
                .list();
        if (supplements.isEmpty()) {
            return List.of();
        }
        ChatSessionHeader session = jdbc.sql(LOCK_CHAT_SESSION_FOR_ENQUEUE)
                .param("id", cancelledTask.chatSessionId())
                .query((rs, i) -> new ChatSessionHeader(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("status")))
                .optional()
                .orElse(null);
        if (session == null || !"active".equals(session.status())) {
            return List.of();
        }
        AgentRow agent = jdbc.sql(GET_AGENT_FOR_CLAIM_UPDATE)
                .param("id", cancelledTask.agentId())
                .query((rs, i) -> AgentRow.fromResultSet(rs))
                .optional()
                .orElse(null);
        if (agent == null || agent.archivedAt() != null || agent.runtimeId() == null) {
            return List.of();
        }

        List<TaskRecord> created = new ArrayList<>(supplements.size());
        for (PendingSupplement supp : supplements) {
            TaskAttribution attr = TaskAttribution.directHuman(
                    supp.authorId(), TaskAttribution.EVIDENCE_CHAT_SESSION, cancelledTask.chatSessionId());
            TaskRecord nextTask = jdbc.sql(CREATE_CHAT_TASK)
                    .param("id", UuidV7.next(), Types.OTHER)
                    .param("agent_id", agent.id())
                    .param("runtime_id", agent.runtimeId(), Types.OTHER)
                    .param("priority", 3)
                    .param("chat_session_id", cancelledTask.chatSessionId(), Types.OTHER)
                    .param("initiator_user_id", supp.authorId(), Types.OTHER)
                    .param("originator_user_id", attr.originatorUserId(), Types.OTHER)
                    .param("accountable_user_id", attr.accountableUserId(), Types.OTHER)
                    .param("force_fresh_session", false, Types.BOOLEAN)
                    .param("runtime_mcp_overlay", null, Types.OTHER)
                    .param("runtime_connected_apps", null, Types.OTHER)
                    .param("originator_source", attr.source(), Types.VARCHAR)
                    .param("trigger_evidence_kind", attr.evidenceKind(), Types.VARCHAR)
                    .param("trigger_evidence_ref_id", attr.evidenceRefId(), Types.OTHER)
                    .param("fire_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("channel_context_revision", null, Types.BIGINT)
                    .param("context", null, Types.OTHER)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElse(null);
            if (nextTask != null) {
                jdbc.sql(REQUEUE_CHAT_TASK_SUPPLEMENT)
                        .param("message_id", supp.messageId())
                        .param("next_task_id", nextTask.id())
                        .update();
                created.add(nextTask);
            }
        }
        return created;
    }

    private CancelledChatMessageResult settleQueuedChatInputInTx(TaskRecord cancelled, boolean editAction) {
        UUID inputOwnerId = cancelled.chatInputTaskId() != null ? cancelled.chatInputTaskId() : cancelled.id();
        boolean channelIngested = Boolean.TRUE.equals(jdbc.sql(TASK_HAS_CHANNEL_INGESTED_MESSAGES)
                .param("task_id", inputOwnerId)
                .query(Boolean.class)
                .optional()
                .orElse(false));
        JsonNode ctx = parseJson(cancelled.contextJson());
        boolean isWakeup = ctx.hasNonNull("wakeup_id") && !ctx.path("wakeup_id").asText().isEmpty();

        if (channelIngested || isWakeup) {
            Instant assistantAt = insertStoppedChatMessageInTx(cancelled);
            if (assistantAt != null) {
                jdbc.sql(REANCHOR_NEXT_QUEUED_DIRECT_CHAT_INPUT)
                        .param("chat_session_id", cancelled.chatSessionId())
                        .param("assistant_created_at", OffsetDateTime.ofInstant(assistantAt, ZoneOffset.UTC),
                                Types.TIMESTAMP_WITH_TIMEZONE)
                        .update();
            }
            return null;
        }

        List<UUID> detachedAttachments = List.of();
        if (editAction) {
            detachedAttachments = jdbc.sql(DETACH_ATTACHMENTS_FROM_USER_CHAT_MESSAGE)
                    .param("task_id", inputOwnerId)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .list();
        }
        jdbc.sql(RELEASE_ONBOARDING_KICKOFF_FROM_TASK).param("task_id", inputOwnerId).update();
        DeletedChatMessage deleted = jdbc.sql(DELETE_USER_CHAT_MESSAGE_BY_TASK)
                .param("task_id", inputOwnerId)
                .query((rs, i) -> new DeletedChatMessage(
                        rs.getObject("id", UUID.class),
                        rs.getObject("chat_session_id", UUID.class),
                        rs.getString("content")))
                .optional()
                .orElse(null);
        if (deleted == null) {
            return null;
        }
        if (editAction) {
            jdbc.sql(CREATE_CHAT_DRAFT_RESTORE)
                    .param("id", deleted.id())
                    .param("chat_session_id", deleted.chatSessionId())
                    .param("task_id", cancelled.id())
                    .param("content", deleted.content())
                    .param("attachment_ids", new SqlArrayValue("uuid", detachedAttachments.toArray()))
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();
        }
        return new CancelledChatMessageResult(
                deleted.chatSessionId(), deleted.id(), deleted.content(), editAction, detachedAttachments);
    }

    private CancelledChatMessageResult finalizeCancelledChatMessage(
            TaskRecord cancelled, boolean clientSupportsDraftRestore) {
        return transactions.execute(tx -> {
            UUID lockedSession = jdbc.sql(LOCK_CHAT_SESSION_FOR_TASK)
                    .param("task_id", cancelled.id())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (lockedSession == null) {
                return null;
            }
            boolean hasAssistantOutcome = Boolean.TRUE.equals(jdbc.sql(HAS_CHAT_TASK_ASSISTANT_OUTCOME)
                    .param("task_id", cancelled.id())
                    .query(Boolean.class)
                    .optional()
                    .orElse(false));
            if (hasAssistantOutcome) {
                return null;
            }
            boolean hasTranscript = Boolean.TRUE.equals(jdbc.sql(HAS_TASK_MESSAGES)
                    .param("task_id", cancelled.id())
                    .query(Boolean.class)
                    .optional()
                    .orElse(false));
            UUID inputOwnerId = cancelled.chatInputTaskId() != null ? cancelled.chatInputTaskId() : cancelled.id();
            boolean channelIngested = Boolean.TRUE.equals(jdbc.sql(TASK_HAS_CHANNEL_INGESTED_MESSAGES)
                    .param("task_id", inputOwnerId)
                    .query(Boolean.class)
                    .optional()
                    .orElse(false));
            JsonNode ctx = parseJson(cancelled.contextJson());
            boolean isWakeup = ctx.hasNonNull("wakeup_id") && !ctx.path("wakeup_id").asText().isEmpty();

            if (!hasTranscript && !channelIngested && !isWakeup && clientSupportsDraftRestore) {
                if (cancelled.startedAt() != null) {
                    jdbc.sql(MARK_CHAT_FINALIZE_DEFERRED)
                            .param("id", cancelled.id())
                            .query((rs, i) -> TaskRecord.fromResultSet(rs))
                            .optional();
                    return null;
                }
                return settleQueuedChatInputInTx(cancelled, true);
            }

            Instant assistantAt = insertStoppedChatMessageInTx(cancelled);
            if (assistantAt != null) {
                jdbc.sql(REANCHOR_NEXT_QUEUED_DIRECT_CHAT_INPUT)
                        .param("chat_session_id", cancelled.chatSessionId())
                        .param("assistant_created_at", OffsetDateTime.ofInstant(assistantAt, ZoneOffset.UTC),
                                Types.TIMESTAMP_WITH_TIMEZONE)
                        .update();
            }
            return null;
        });
    }

    private Instant insertStoppedChatMessageInTx(TaskRecord cancelled) {
        return jdbc.sql(CREATE_CHAT_MESSAGE)
                .param("chat_session_id", cancelled.chatSessionId())
                .param("role", "assistant")
                .param("content", "Stopped.")
                .param("task_id", cancelled.id(), Types.OTHER)
                .param("failure_reason", null, Types.VARCHAR)
                .param("elapsed_ms", null, Types.BIGINT)
                .param("message_kind", "message", Types.VARCHAR)
                .param("quick_actions", "[]", Types.OTHER)
                .param("channel_media_pending_secs", null, Types.DOUBLE)
                .param("channel_ingested", false, Types.BOOLEAN)
                .param("channel_context_revision", cancelled.channelContextRevision(), Types.BIGINT)
                .param("id", UuidV7.next(), Types.OTHER)
                .param("wakeup_id", null, Types.OTHER)
                .query((rs, i) -> rs.getTimestamp("created_at").toInstant())
                .optional()
                .orElse(null);
    }

    private void afterBulkCancel(List<TaskRecord> cancelled) {
        if (cancelled.isEmpty()) {
            return;
        }
        for (TaskRecord row : cancelled) {
            deleteTaskTokensBestEffort(row.id());
        }
        LinkedHashSet<UUID> distinctAgents = new LinkedHashSet<>();
        for (TaskRecord row : cancelled) {
            distinctAgents.add(row.agentId());
        }
        runPostCommit(() -> {
            for (TaskRecord row : cancelled) {
                UUID wsId = resolveTaskWorkspaceId(row);
                if (wsId != null) {
                    publishTaskEvent("task:cancelled", wsId, row, Map.of());
                }
            }
            for (UUID agentId : distinctAgents) {
                reconcileAgentStatus(agentId);
            }
            notifyTasksFinished(cancelled);
        });
    }

    private void deleteTaskTokensBestEffort(UUID taskId) {
        try {
            jdbc.sql(DELETE_TASK_TOKENS_BY_TASK).param("task_id", taskId).update();
        } catch (DataAccessException ignored) {
            // Token revocation cleanup is best-effort after commit.
        }
    }

    private void notifyTaskFinished(TaskRecord task) {
        if (task.runtimeId() == null) {
            return;
        }
        wakeupBroadcaster.notifyTaskTerminal(task.runtimeId(), task.agentId(), task.id());
        wakeupBroadcaster.notifyRuntimeMayHaveWork(task.runtimeId());
    }

    private void notifyTasksFinished(List<TaskRecord> tasks) {
        LinkedHashSet<UUID> runtimes = new LinkedHashSet<>();
        for (TaskRecord task : tasks) {
            if (task.runtimeId() != null) {
                wakeupBroadcaster.notifyTaskTerminal(task.runtimeId(), task.agentId(), task.id());
                runtimes.add(task.runtimeId());
            }
        }
        for (UUID runtimeId : runtimes) {
            wakeupBroadcaster.notifyRuntimeMayHaveWork(runtimeId);
        }
    }

    private void validateEligibleIssueTaskForReassign(UUID issueId, TaskRecord task, UUID targetAgentId) {
        JsonNode ctx = parseJson(task.contextJson());
        String ctxType = ctx.path("type").textValue();
        boolean hasWakeup = ctx.hasNonNull("wakeup_id") && !ctx.path("wakeup_id").asText().isEmpty();
        if (!issueId.equals(task.issueId())
                || task.chatSessionId() != null
                || task.autopilotRunId() != null
                || task.docId() != null
                || "quick_create".equals(ctxType)
                || "triage".equals(ctxType)
                || hasWakeup) {
            throw new TaskValidationException("only ordinary issue runs can be reassigned");
        }
        if (!"queued".equals(task.status())) {
            throw new TaskNoLongerQueuedException();
        }
        if (targetAgentId.equals(task.agentId())) {
            throw new TaskValidationException("task is already queued for this agent");
        }
    }

    private static boolean matchesSourceAssignee(IssueRow issue, TaskRecord sourceTask) {
        if ("agent".equals(issue.assigneeType()) && sourceTask.agentId().equals(issue.assigneeId())) {
            return true;
        }
        return "squad".equals(issue.assigneeType())
                && sourceTask.squadId() != null
                && sourceTask.squadId().equals(issue.assigneeId());
    }

    private CommentPlan repairSurvivingCommentPlan(
            UUID workspaceId, UUID issueId, UUID triggerCommentId, List<UUID> coalescedIds) {
        LinkedHashSet<UUID> candidates = new LinkedHashSet<>();
        if (coalescedIds != null) {
            candidates.addAll(coalescedIds);
        }
        if (triggerCommentId != null) {
            candidates.add(triggerCommentId);
        }
        if (candidates.isEmpty()) {
            return new CommentPlan(null, List.of());
        }
        List<UUID> liveOrdered = jdbc.sql("""
                SELECT id FROM comment
                WHERE workspace_id = :ws
                  AND issue_id = :issue_id
                  AND id = ANY(:ids::uuid[])
                  AND deleted_at IS NULL
                ORDER BY created_at DESC, id DESC
                """)
                .param("ws", workspaceId)
                .param("issue_id", issueId)
                .param("ids", new SqlArrayValue("uuid", candidates.toArray()))
                .query(UUID.class)
                .list();
        if (liveOrdered.isEmpty()) {
            return new CommentPlan(null, List.of());
        }
        UUID chosenTrigger = triggerCommentId != null && liveOrdered.contains(triggerCommentId)
                ? triggerCommentId
                : liveOrdered.get(0);
        List<UUID> survivingCoalesced = new ArrayList<>();
        for (UUID id : liveOrdered) {
            if (!id.equals(chosenTrigger)) {
                survivingCoalesced.add(id);
            }
        }
        return new CommentPlan(chosenTrigger, List.copyOf(survivingCoalesced));
    }

    private void maybeAutoArchiveActorInboxOnAgentTrigger(UUID workspaceId, UUID issueId, UUID actorUserId) {
        String pref = jdbc.sql("""
                SELECT preferences ->> 'auto_archive_on_agent_trigger'
                FROM notification_preference
                WHERE workspace_id = :ws AND user_id = :uid
                """)
                .param("ws", workspaceId)
                .param("uid", actorUserId)
                .query(String.class)
                .optional()
                .orElse(null);
        if ("muted".equals(pref)) {
            return;
        }
        int archived = jdbc.sql(ARCHIVE_INBOX_BY_ISSUE)
                .param("workspace_id", workspaceId)
                .param("recipient_type", "member")
                .param("recipient_id", actorUserId)
                .param("issue_id", issueId)
                .update();
        if (archived > 0) {
            events.publishEvent(new WorkspaceEvent(
                    "inbox:batch-archived",
                    workspaceId,
                    "member",
                    actorUserId,
                    Map.of("count", archived, "issue_id", issueId.toString()),
                    actorUserId));
        }
    }

    private void recordIssueActivity(
            UUID workspaceId,
            UUID issueId,
            String actorType,
            UUID actorId,
            String action,
            Map<String, Object> details) {
        String detailsJson = toJsonString(details);
        Map<String, Object> activityMap = jdbc.sql(CREATE_ACTIVITY)
                .param("workspace_id", workspaceId)
                .param("issue_id", issueId)
                .param("actor_type", actorType, Types.VARCHAR)
                .param("actor_id", actorId, Types.OTHER)
                .param("action", action)
                .param("details", detailsJson, Types.OTHER)
                .param("id", UuidV7.next(), Types.OTHER)
                .query((rs, i) -> {
                    Map<String, Object> map = new LinkedHashMap<>();
                    map.put("id", rs.getObject("id", UUID.class).toString());
                    map.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
                    map.put("issue_id", rs.getObject("issue_id", UUID.class).toString());
                    map.put("actor_type", rs.getString("actor_type"));
                    UUID actId = rs.getObject("actor_id", UUID.class);
                    map.put("actor_id", actId == null ? null : actId.toString());
                    map.put("action", rs.getString("action"));
                    map.put("details", details);
                    map.put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")));
                    return map;
                })
                .single();
        events.publishEvent(new WorkspaceEvent(
                "activity:created",
                workspaceId,
                actorType,
                actorId,
                Map.of("activity", activityMap),
                null));
    }

    /**
     * Enforces strict post-commit ordering: {@code WorkspaceEvent("task:queued")} is published
     * BEFORE {@link TaskWakeupBroadcaster#notifyTaskAvailable}.
     */
    private void publishQueuedTaskPostCommit(UUID workspaceId, TaskRecord task) {
        runPostCommit(() -> {
            publishTaskEvent("task:queued", workspaceId, task, Map.of());
            wakeupBroadcaster.notifyTaskAvailable(task.runtimeId(), task.agentId(), task.id());
        });
    }

    private void publishTaskEvent(
            String eventType, UUID workspaceId, TaskRecord task, Map<String, Object> extra) {
        if (workspaceId == null) {
            return;
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("task_id", task.id().toString());
        payload.put("agent_id", task.agentId().toString());
        payload.put("issue_id", task.issueId() == null ? "" : task.issueId().toString());
        payload.put("status", task.status());
        if (task.chatSessionId() != null) {
            payload.put("chat_session_id", task.chatSessionId().toString());
        }
        if (task.docId() != null) {
            payload.put("doc_id", task.docId().toString());
        }
        if (extra != null && !extra.isEmpty()) {
            payload.putAll(extra);
        }
        events.publishEvent(new WorkspaceEvent(eventType, workspaceId, "system", null, payload, null));
    }

    private static void runPostCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }

    private UUID resolveTaskWorkspaceId(TaskRecord task) {
        if (task.issueId() != null) {
            UUID ws = jdbc.sql("SELECT workspace_id FROM issue WHERE id = :id")
                    .param("id", task.issueId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (ws != null) {
                return ws;
            }
        }
        if (task.chatSessionId() != null) {
            UUID ws = jdbc.sql("SELECT workspace_id FROM chat_session WHERE id = :id")
                    .param("id", task.chatSessionId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (ws != null) {
                return ws;
            }
        }
        if (task.autopilotRunId() != null) {
            UUID ws = jdbc.sql("""
                    SELECT a.workspace_id FROM autopilot_run r
                    JOIN autopilot a ON a.id = r.autopilot_id
                    WHERE r.id = :id
                    """)
                    .param("id", task.autopilotRunId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (ws != null) {
                return ws;
            }
        }
        if (task.docId() != null) {
            UUID ws = jdbc.sql("SELECT workspace_id FROM doc WHERE id = :id")
                    .param("id", task.docId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (ws != null) {
                return ws;
            }
        }
        JsonNode ctx = parseJson(task.contextJson());
        String ctxWs = ctx.path("workspace_id").textValue();
        if (ctxWs != null && !ctxWs.isBlank()) {
            try {
                return UUID.fromString(ctxWs);
            } catch (IllegalArgumentException ignored) {
                // Fall back to agent workspace lookup.
            }
        }
        return jdbc.sql("SELECT workspace_id FROM agent WHERE id = :id")
                .param("id", task.agentId())
                .query(UUID.class)
                .optional()
                .orElse(null);
    }

    private Long resolveIssueRevision(UUID issueId) {
        if (issueId == null) {
            return null;
        }
        return jdbc.sql("SELECT revision FROM issue WHERE id = :id")
                .param("id", issueId)
                .query(Long.class)
                .optional()
                .orElse(null);
    }

    private Map<String, Object> loadIssuePayloadMap(UUID workspaceId, UUID issueId) {
        return jdbc.sql("""
                SELECT i.*, w.issue_prefix
                FROM issue i
                JOIN workspace w ON w.id = i.workspace_id
                WHERE i.id = :id AND i.workspace_id = :ws
                """)
                .param("id", issueId)
                .param("ws", workspaceId)
                .query((rs, row) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    String prefix = rs.getString("issue_prefix");
                    int number = rs.getInt("number");
                    m.put("id", rs.getObject("id", UUID.class).toString());
                    m.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
                    m.put("number", number);
                    m.put("identifier", (prefix == null || prefix.isEmpty() ? "" : prefix + "-") + number);
                    m.put("title", rs.getString("title"));
                    m.put("description", rs.getString("description"));
                    m.put("status", rs.getString("status"));
                    m.put("priority", rs.getString("priority"));
                    m.put("assignee_type", rs.getString("assignee_type"));
                    UUID assigneeId = rs.getObject("assignee_id", UUID.class);
                    m.put("assignee_id", assigneeId == null ? null : assigneeId.toString());
                    m.put("creator_type", rs.getString("creator_type"));
                    UUID creatorId = rs.getObject("creator_id", UUID.class);
                    m.put("creator_id", creatorId == null ? null : creatorId.toString());
                    UUID parentId = rs.getObject("parent_issue_id", UUID.class);
                    m.put("parent_issue_id", parentId == null ? null : parentId.toString());
                    UUID projectId = rs.getObject("project_id", UUID.class);
                    m.put("project_id", projectId == null ? null : projectId.toString());
                    m.put("revision", rs.getLong("revision"));
                    return m;
                })
                .optional()
                .orElseGet(() -> Map.of("id", issueId.toString(), "workspace_id", workspaceId.toString()));
    }

    private Map<String, Object> mapAgentStatusPayload(ResultSet rs) throws SQLException {
        Map<String, Object> map = new HashMap<>();
        map.put("id", rs.getObject("id", UUID.class).toString());
        map.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
        UUID runtimeId = rs.getObject("runtime_id", UUID.class);
        map.put("runtime_id", runtimeId == null ? "" : runtimeId.toString());
        map.put("name", rs.getString("name"));
        map.put("description", rs.getString("description"));
        map.put("avatar_url", rs.getString("avatar_url"));
        map.put("runtime_mode", rs.getString("runtime_mode"));
        map.put("runtime_config", maskGatewayToken(parseJson(rs.getString("runtime_config"))));
        map.put("visibility", rs.getString("visibility"));
        map.put("status", rs.getString("status"));
        map.put("max_concurrent_tasks", rs.getInt("max_concurrent_tasks"));
        UUID ownerId = rs.getObject("owner_id", UUID.class);
        map.put("owner_id", ownerId == null ? null : ownerId.toString());
        map.put("skills", List.of());
        map.put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")));
        map.put("updated_at", ReadContext.timestamp(rs.getTimestamp("updated_at")));
        Timestamp archivedAt = rs.getTimestamp("archived_at");
        map.put("archived_at", archivedAt == null ? null : ReadContext.timestamp(archivedAt));
        UUID archivedBy = rs.getObject("archived_by", UUID.class);
        map.put("archived_by", archivedBy == null ? null : archivedBy.toString());
        return map;
    }

    private JsonNode maskGatewayToken(JsonNode node) {
        if (node instanceof ObjectNode root && root.get("gateway") instanceof ObjectNode gw) {
            JsonNode tok = gw.get("token");
            if (tok != null && tok.isTextual() && !tok.asText().isEmpty()) {
                gw.put("token", "***");
            }
        }
        return node;
    }

    private JsonNode parseJson(String raw) {
        if (raw == null || raw.isBlank()) {
            return json.createObjectNode();
        }
        try {
            return json.readTree(raw);
        } catch (JsonProcessingException ignored) {
            return json.createObjectNode();
        }
    }

    private String toJsonString(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize JSON", e);
        }
    }

    private static Object toUuidArrayParam(List<UUID> ids) {
        Object[] arr = (ids == null || ids.isEmpty()) ? new Object[0] : ids.toArray();
        return new SqlArrayValue("uuid", arr);
    }

    private static boolean isPendingSlotUniqueViolation(Throwable error) {
        Throwable cursor = error;
        while (cursor != null) {
            if (cursor instanceof SQLException sqlEx && "23505".equals(sqlEx.getSQLState())) {
                String msg = sqlEx.getMessage();
                if (msg != null) {
                    for (String idx : PENDING_SLOT_INDEXES) {
                        if (msg.contains(idx)) {
                            return true;
                        }
                    }
                }
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private record ChatSessionHeader(UUID id, UUID workspaceId, String status) {}

    private record OptionalClaimLock(UUID id) {}

    private record DeletedChatMessage(UUID id, UUID chatSessionId, String content) {}

    private record CommentPlan(UUID triggerCommentId, List<UUID> coalescedCommentIds) {}
}
