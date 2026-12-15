package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.issues.CommentWriteService.CreateCommentBody;
import ai.multica.server.issues.CommentWriteService.CreatedCommentResult;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueDomainProjection.CommentRow;
import ai.multica.server.issues.IssueDomainProjection.CommentSupplementView;
import ai.multica.server.issues.IssueDomainProjection.CommentView;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.AttributionFailClosedException;
import ai.multica.server.tasks.CancelTaskOptions;
import ai.multica.server.tasks.CancelTaskResult;
import ai.multica.server.tasks.CancelledChatMessageResult;
import ai.multica.server.tasks.InvocationNotAllowedException;
import ai.multica.server.tasks.IssueHasBlockersException;
import ai.multica.server.tasks.IssueInTriageException;
import ai.multica.server.tasks.ProjectAccessDeniedException;
import ai.multica.server.tasks.ReassignTaskResult;
import ai.multica.server.tasks.RerunTaskResult;
import ai.multica.server.tasks.TargetAlreadyPendingException;
import ai.multica.server.tasks.TaskForbiddenException;
import ai.multica.server.tasks.TaskNoLongerQueuedException;
import ai.multica.server.tasks.TaskNotFoundException;
import ai.multica.server.tasks.TaskQueueException;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskValidationException;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements quick-action execution, issue & task rerun, squad leader evaluation, task
 * cancellation (issue-scoped and global, including CAS queued chat cancellation), task transcript
 * purging, queued issue task reassignment, and task steering supplements + retry.
 */
@Service
class IssueTaskActionService {
    private static final Pattern DRAFT_RESTORE_CAP =
            Pattern.compile("(?U)(?:^|,)\\s*chat-cancel-draft-restore-v1\\s*(?:,|$)");

    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries TASK_MSG_SQL = SqlcQueries.load("task_message.sql");

    private static final String CREATE_TASK_SUPPLEMENT = SUPPLEMENT_SQL.statement("CreateTaskSupplement");
    private static final String GET_SUPPLEMENT_BY_REQUEST = SUPPLEMENT_SQL.statement("GetTaskSupplementByRequest");
    private static final String GET_SUPPLEMENT_CAPABILITY = SUPPLEMENT_SQL.statement("GetTaskSupplementCapability");
    private static final String RETRY_SUPPLEMENT = SUPPLEMENT_SQL.statement("RetryTaskSupplement");
    private static final String GET_SUPPLEMENT_FOR_RUN = SUPPLEMENT_SQL.statement("GetTaskSupplementForRun");
    private static final String MARK_TRANSCRIPT_PURGED =
            TASK_MSG_SQL.statement("MarkTaskTranscriptPurged");
    private static final String DELETE_TASK_MESSAGES =
            TASK_MSG_SQL.statement("DeleteTaskMessages", "task_id");
    private static final String DROP_AUTOPILOT_OUTPUT =
            TASK_MSG_SQL.statement("DropAutopilotRunOutput");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final IssueWorkflowSupport workflows;
    private final CommentWriteService commentWrites;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;

    IssueTaskActionService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            IssueWorkflowSupport workflows,
            CommentWriteService commentWrites,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.actors = actors;
        this.projection = projection;
        this.workflows = workflows;
        this.commentWrites = commentWrites;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;
    }

    record RerunInput(Boolean fresh) {}

    record SquadEvaluationInput(String outcome, String reason) {}

    record CreateSupplementInput(String content, String clientRequestId) {}

    record ReassignTaskInput(String agentId) {}

    record ReassignTaskResponse(
            ObjectNode cancelledTask,
            ObjectNode task,
            boolean coalesced,
            boolean assigneeUpdated) {}

    // =========================================================================
    // 1. POST /api/issues/{id}/quick-actions/{quickActionId}/run
    // =========================================================================

    CommentView runQuickAction(
            HttpServletRequest request, ReadContext ctx, String issueKey, String quickActionIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID qaId = IssueJsonSupport.parseUuidOrBadRequest(quickActionIdRaw, "quick action id");
        Actor actor = actors.resolveActor(request, ctx);
        UUID viewerId = actors.invokeOriginator(request, ctx).userId();

        record QuickActionRow(
                UUID id,
                String name,
                String assigneeType,
                UUID assigneeId,
                String prompt,
                String visibility,
                String status,
                UUID createdById) {}
        QuickActionRow qa = jdbc.sql("""
                SELECT id, name, assignee_type, assignee_id, prompt, visibility, status, created_by_id
                FROM quick_action
                WHERE id = ? AND workspace_id = ?
                """)
                .params(qaId, ctx.workspaceId())
                .query((rs, i) -> new QuickActionRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        rs.getString("assignee_type"),
                        rs.getObject("assignee_id", UUID.class),
                        rs.getString("prompt"),
                        rs.getString("visibility"),
                        rs.getString("status"),
                        rs.getObject("created_by_id", UUID.class)))
                .optional()
                .orElseThrow(() -> IssueApiException.notFound("quick action not found"));

        if ("private".equals(qa.visibility()) && !Objects.equals(viewerId, qa.createdById())) {
            throw IssueApiException.notFound("quick action not found");
        }
        if ("archived".equals(qa.status())) {
            throw IssueApiException.badRequest("quick action is archived");
        }

        String identifier = projection.issuePrefix(ctx.workspaceId()) + "-" + issue.number();
        String expanded = expandQuickActionPrompt(qa.prompt(), issue, identifier);

        if (qa.assigneeType() != null && !qa.assigneeType().isBlank() && qa.assigneeId() != null) {
            if ("agent".equals(qa.assigneeType())) {
                if (!actors.canInvokeAgent(request, ctx, qa.assigneeId())) {
                    throw IssueApiException.dispatchBlocked(
                            "invocation_not_allowed", "you do not have permission to invoke this agent");
                }
                String agentName = actors.actorDisplayName(ctx.workspaceId(), "agent", qa.assigneeId());
                if (agentName.isEmpty()) {
                    throw IssueApiException.dispatchBlocked("target_unavailable", "target agent is unavailable");
                }
                String mentionLink = "mention://agent/" + qa.assigneeId();
                if (!expanded.contains(mentionLink)) {
                    expanded = "[@" + agentName + "](" + mentionLink + ") " + expanded;
                }
            } else if ("squad".equals(qa.assigneeType())) {
                if (!actors.canInvokeSquad(request, ctx, qa.assigneeId())) {
                    throw IssueApiException.dispatchBlocked(
                            "invocation_not_allowed", "you do not have permission to invoke this squad");
                }
                String squadName = actors.actorDisplayName(ctx.workspaceId(), "squad", qa.assigneeId());
                if (squadName.isEmpty()) {
                    throw IssueApiException.dispatchBlocked("target_unavailable", "target squad is unavailable");
                }
                String mentionLink = "mention://squad/" + qa.assigneeId();
                if (!expanded.contains(mentionLink)) {
                    expanded = "[@" + squadName + "](" + mentionLink + ") " + expanded;
                }
            }
        }

        CreatedCommentResult created = commentWrites.createCommentInternal(
                request,
                ctx,
                issue,
                actor,
                new CreateCommentBody(expanded, "comment", null, List.of(), List.of(), List.of(), false),
                qa.id());

        jdbc.sql("""
                UPDATE quick_action
                SET use_count = use_count + 1, last_used_at = now(), updated_at = now()
                WHERE id = ? AND workspace_id = ?
                """)
                .params(qa.id(), ctx.workspaceId())
                .update();

        return created.comment();
    }

    private static String expandQuickActionPrompt(String template, IssueRow issue, String identifier) {
        if (template == null) {
            return "";
        }
        return template
                .replace("{{issue.identifier}}", identifier)
                .replace("{{issue.title}}", Objects.toString(issue.title(), ""))
                .replace("{{issue.status}}", Objects.toString(issue.status(), ""))
                .replace("{{issue.priority}}", Objects.toString(issue.priority(), ""))
                .replace("{{issue.description}}", Objects.toString(issue.description(), ""));
    }

    // =========================================================================
    // 2. POST /api/issues/{id}/rerun & POST /api/tasks/{taskId}/rerun
    // =========================================================================

    ObjectNode rerunIssue(HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        RerunInput in = IssueJsonSupport.readOptionalBody(
                request, 4_096, RerunInput.class, new RerunInput(false));
        UUID actorUserId = requireInvokingUserId(request, ctx);

        try {
            RerunTaskResult res = taskQueue.rerunIssueOrTask(
                    ctx.workspaceId(),
                    issue.id(),
                    null,
                    actorUserId,
                    Boolean.TRUE.equals(in.fresh()),
                    aid -> actors.canInvokeAgent(request, ctx, aid));
            return projection.projectTaskById(ctx, request, res.task().id());
        } catch (TaskQueueException e) {
            throw mapTaskQueueException(e);
        }
    }

    ObjectNode rerunTask(HttpServletRequest request, ReadContext ctx, String taskIdRaw) {
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        RerunInput in = IssueJsonSupport.readOptionalBody(
                request, 4_096, RerunInput.class, new RerunInput(false));
        TaskRecord source = loadVisibleTaskInWorkspace(ctx, taskId);
        if (source.issueId() == null) {
            throw IssueApiException.badRequest("only issue tasks can be rerun");
        }
        UUID actorUserId = requireInvokingUserId(request, ctx);
        try {
            RerunTaskResult res = taskQueue.rerunIssueOrTask(
                    ctx.workspaceId(),
                    source.issueId(),
                    source.id(),
                    actorUserId,
                    Boolean.TRUE.equals(in.fresh()),
                    aid -> actors.canInvokeAgent(request, ctx, aid));
            return projection.projectTaskById(ctx, request, res.task().id());
        } catch (TaskQueueException e) {
            throw mapTaskQueueException(e);
        }
    }

    // =========================================================================
    // 3. POST /api/issues/{id}/squad-evaluated
    // =========================================================================

    Map<String, Object> recordSquadEvaluated(
            HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        SquadEvaluationInput in =
                IssueJsonSupport.readBody(request, 16_384, SquadEvaluationInput.class);
        String outcome = in.outcome() == null ? "" : in.outcome().strip();
        if (!Set.of("action", "no_action", "failed").contains(outcome)) {
            throw IssueApiException.badRequest("outcome must be 'action', 'no_action', or 'failed'");
        }
        String reason = in.reason() == null ? "" : in.reason().strip();
        if (reason.codePointCount(0, reason.length()) > 2_000) {
            throw IssueApiException.badRequest("reason must be at most 2000 characters");
        }

        Actor actor = actors.resolveActor(request, ctx);
        UUID callerTaskId = actor.sourceTaskId();
        if (callerTaskId == null) {
            String headerTaskId = request.getHeader("X-Task-ID");
            if (headerTaskId == null || headerTaskId.isBlank()) {
                throw IssueApiException.badRequest("invalid task id");
            }
            callerTaskId = IssueJsonSupport.parseUuidOrBadRequest(headerTaskId, "task id");
        }

        record LeaderCheck(UUID agentId, UUID issueId, boolean isLeader, UUID squadId) {}
        LeaderCheck task = jdbc.sql("""
                SELECT t.agent_id, t.issue_id, t.is_leader_task, t.squad_id
                FROM agent_task_queue t
                JOIN agent a ON a.id = t.agent_id
                WHERE t.id = ? AND a.workspace_id = ?
                """)
                .params(callerTaskId, issue.workspaceId())
                .query((rs, i) -> new LeaderCheck(
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getBoolean("is_leader_task"),
                        rs.getObject("squad_id", UUID.class)))
                .optional()
                .orElse(null);
        if (task == null || task.issueId() == null) {
            throw IssueApiException.badRequest("task does not belong to issue");
        }
        if (!actor.isAgent() || !actor.id().equals(task.agentId())) {
            throw IssueApiException.forbidden("only the squad leader agent can record evaluations");
        }
        if (!issue.id().equals(task.issueId())) {
            throw IssueApiException.badRequest("task does not belong to issue");
        }
        if (!task.isLeader()) {
            throw IssueApiException.badRequest("task is not a squad leader task");
        }
        if (task.squadId() == null) {
            throw IssueApiException.badRequest("leader task has no squad_id");
        }

        UUID currentLeaderId = jdbc.sql("""
                SELECT leader_id FROM squad WHERE id = ? AND workspace_id = ?
                """)
                .params(task.squadId(), issue.workspaceId())
                .query(UUID.class)
                .optional()
                .orElseThrow(() -> IssueApiException.notFound("squad not found"));
        if (!actor.id().equals(currentLeaderId)) {
            throw IssueApiException.forbidden("only the squad leader agent can record evaluations");
        }

        Map<String, String> details = new LinkedHashMap<>();
        details.put("squad_id", task.squadId().toString());
        details.put("task_id", callerTaskId.toString());
        details.put("outcome", outcome);
        details.put("reason", reason);
        String rawDetails;
        try {
            rawDetails = json.writeValueAsString(details);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw IssueApiException.internal("failed to record evaluation");
        }

        UUID activityId = UuidV7.next();
        String createdAt = jdbc.sql("""
                INSERT INTO activity_log (id, workspace_id, issue_id, actor_type, actor_id, action, details)
                VALUES (:id, :ws, :issue_id, 'agent', :actor_id, 'squad_leader_evaluated', :details::jsonb)
                RETURNING created_at
                """)
                .param("id", activityId)
                .param("ws", ctx.workspaceId())
                .param("issue_id", issue.id())
                .param("actor_id", task.agentId(), Types.OTHER)
                .param("details", rawDetails)
                .query((rs, i) -> ReadContext.timestamp(rs.getTimestamp("created_at")))
                .single();

        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("type", "activity");
        entry.put("id", activityId.toString());
        entry.put("actor_type", "agent");
        entry.put("actor_id", actor.id().toString());
        entry.put("action", "squad_leader_evaluated");
        entry.put("details", details);
        entry.put("created_at", createdAt);
        actors.publishRealtimeOnly(new WorkspaceEvent(
                "activity:created",
                ctx.workspaceId(),
                "agent",
                actor.id(),
                Map.of("issue_id", issue.id().toString(), "entry", entry),
                null));

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("id", activityId.toString());
        resp.put("action", "squad_leader_evaluated");
        resp.put("created_at", createdAt);
        return resp;
    }

    // =========================================================================
    // 4. POST /api/issues/{id}/tasks/{taskId}/cancel & POST /api/tasks/{taskId}/cancel
    // =========================================================================

    ObjectNode cancelIssueTask(
            HttpServletRequest request, ReadContext ctx, String issueKey, String taskIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        TaskRecord task = loadTaskOrNotFound(taskId);
        if (!issue.id().equals(task.issueId())) {
            throw IssueApiException.notFound("task not found on this issue");
        }
        Actor actor = actors.resolveActor(request, ctx);
        requireCanStopTask(request, ctx, actor, task);
        try {
            CancelTaskResult cancelled = taskQueue.cancelTask(taskId, actors.toCancellationActor(actor));
            return projection.projectTaskById(ctx, request, cancelled.task().id());
        } catch (TaskQueueException e) {
            throw mapTaskQueueException(e);
        }
    }

    ObjectNode cancelTaskByUser(HttpServletRequest request, ReadContext ctx, String taskIdRaw) {
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        TaskRecord task = loadVisibleTaskInWorkspace(ctx, taskId);
        Actor actor = actors.resolveActor(request, ctx);
        requireCanStopTask(request, ctx, actor, task);

        String expectedStatus = request.getParameter("expected_status");
        CancelTaskOptions options;
        if (expectedStatus != null && !expectedStatus.isEmpty()) {
            if (!"queued".equals(expectedStatus)) {
                throw IssueApiException.badRequest("expected_status must be queued");
            }
            String rawChatId = request.getParameter("chat_session_id");
            if (rawChatId == null || rawChatId.isBlank()) {
                throw IssueApiException.badRequest("chat_session_id is required when expected_status is queued");
            }
            UUID expectedChatId = IssueJsonSupport.parseUuidOrBadRequest(rawChatId, "chat_session_id");
            String queueAction = request.getParameter("queue_action");
            options = CancelTaskOptions.queuedCas(
                    actors.toCancellationActor(actor), expectedChatId, queueAction);
        } else {
            String caps = request.getHeader("X-Client-Capabilities");
            boolean draftRestore = caps != null && DRAFT_RESTORE_CAP.matcher(caps).find();
            options = CancelTaskOptions.standardWithDraftRestore(
                    actors.toCancellationActor(actor), draftRestore);
        }

        try {
            CancelTaskResult res = taskQueue.cancelTask(taskId, options);
            if (res.task().autopilotRunId() != null) {
                actors.settleAutopilotRunOnTaskCancelled(ctx.workspaceId(), res.task().autopilotRunId());
            }
            ObjectNode out = projection.projectTaskById(ctx, request, res.task().id());
            CancelledChatMessageResult chatMsg = res.cancelledChatMessage();
            if (chatMsg != null) {
                ObjectNode cm = out.putObject("cancelled_chat_message");
                cm.put("chat_session_id", chatMsg.chatSessionId().toString());
                cm.put("message_id", chatMsg.messageId().toString());
                cm.put("content", Objects.toString(chatMsg.content(), ""));
                cm.put("restore_to_input", chatMsg.restoreToInput());
                var arr = cm.putArray("detached_attachment_ids");
                for (UUID aid : chatMsg.detachedAttachmentIds()) {
                    arr.add(aid.toString());
                }
            }
            return out;
        } catch (TaskNoLongerQueuedException e) {
            throw IssueApiException.conflict("task_not_queued", e.getMessage());
        } catch (TaskQueueException e) {
            throw mapTaskQueueException(e);
        }
    }

    // =========================================================================
    // 5. DELETE /api/tasks/{taskId}/messages
    // =========================================================================

    ObjectNode purgeTaskTranscript(HttpServletRequest request, ReadContext ctx, String taskIdRaw) {
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type()) || actor.userId() == null) {
            throw IssueApiException.forbidden("only workspace members can purge task transcripts");
        }
        TaskRecord task = loadVisibleTaskInWorkspace(ctx, taskId);
        if (!Set.of("completed", "failed", "cancelled").contains(task.status())) {
            throw IssueApiException.conflict("can only delete messages of a finished task");
        }

        boolean authorized = actor.isAdminOrOwner()
                || actor.userId().equals(task.initiatorUserId())
                || actor.userId().equals(task.originatorUserId())
                || actor.userId().equals(task.accountableUserId());
        if (!authorized && task.issueId() != null) {
            IssueRow issue = projection.loadRawIssueInWorkspace(ctx.workspaceId(), task.issueId());
            if (issue != null
                    && "member".equals(issue.creatorType())
                    && actor.userId().equals(issue.creatorId())) {
                authorized = true;
            }
        }
        if (!authorized && task.chatSessionId() != null) {
            UUID chatCreator = jdbc.sql("SELECT creator_id FROM chat_session WHERE id = ? AND workspace_id = ?")
                    .params(task.chatSessionId(), ctx.workspaceId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (actor.userId().equals(chatCreator)) {
                authorized = true;
            }
        }
        if (!authorized) {
            throw IssueApiException.forbidden("you do not have permission to purge this task's messages");
        }

        transactions.executeWithoutResult(tx -> {
            jdbc.sql(MARK_TRANSCRIPT_PURGED)
                    .param("id", taskId)
                    .param("purged_by", actor.userId())
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional();
            jdbc.sql(DELETE_TASK_MESSAGES).param("task_id", taskId).update();
            if (task.autopilotRunId() != null) {
                jdbc.sql(DROP_AUTOPILOT_OUTPUT).param("id", task.autopilotRunId()).update();
            }
        });

        if (task.issueId() != null) {
            actors.recordActivity(
                    ctx.workspaceId(),
                    task.issueId(),
                    "member",
                    actor.userId(),
                    "transcript_purged",
                    Map.of("task_id", taskId.toString(), "agent_id", task.agentId().toString()));
        }
        actors.publishRealtimeOnly(new WorkspaceEvent(
                "task:transcript_purged",
                ctx.workspaceId(),
                "member",
                actor.userId(),
                Map.of(
                        "task_id", taskId.toString(),
                        "issue_id", task.issueId() == null ? "" : task.issueId().toString()),
                null));

        return projection.projectTaskById(ctx, request, taskId);
    }

    // =========================================================================
    // 6. POST /api/tasks/{taskId}/reassign
    // =========================================================================

    ReassignTaskResponse reassignTask(HttpServletRequest request, ReadContext ctx, String taskIdRaw) {
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        ReassignTaskInput in = IssueJsonSupport.readBody(request, 8_192, ReassignTaskInput.class);
        if (in.agentId() == null || in.agentId().isBlank()) {
            throw IssueApiException.badRequest("agent_id is required");
        }
        UUID targetAgentId = IssueJsonSupport.parseUuidOrBadRequest(in.agentId(), "agent_id");

        TaskRecord source = loadVisibleTaskInWorkspace(ctx, taskId);
        if (source.issueId() == null) {
            throw IssueApiException.badRequest("only queued issue tasks can be reassigned");
        }
        Actor actor = actors.resolveActor(request, ctx);
        requireCanStopTask(request, ctx, actor, source);

        try {
            ReassignTaskResult res = taskQueue.reassignQueuedIssueTask(
                    ctx.workspaceId(),
                    source.issueId(),
                    source.id(),
                    targetAgentId,
                    actors.toCancellationActor(actor),
                    aid -> actors.canInvokeAgent(request, ctx, aid));
            ObjectNode cancelledNode = projection.projectTaskById(ctx, request, res.cancelledTask().id());
            ObjectNode replacementNode = projection.projectTaskById(ctx, request, res.replacementTask().id());
            return new ReassignTaskResponse(
                    cancelledNode, replacementNode, res.coalesced(), res.issueAssigneeUpdated());
        } catch (TaskQueueException e) {
            throw mapTaskQueueException(e);
        }
    }

    // =========================================================================
    // 7. POST /api/issues/{id}/tasks/{taskId}/supplements & .../retry
    // =========================================================================

    record CreatedSupplementOutcome(int httpStatus, CommentView comment) {}

    CreatedSupplementOutcome createTaskSupplement(
            HttpServletRequest request, ReadContext ctx, String issueKey, String taskIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type()) || actor.userId() == null) {
            throw IssueApiException.forbidden("only workspace members can send additional messages");
        }

        TaskRecord task = supplementTarget(request, ctx, issue, taskId);
        CreateSupplementInput in = IssueJsonSupport.readBody(
                request, IssueApiException.COMMENT_BODY_MAX_BYTES, CreateSupplementInput.class);
        String content = in.content() == null ? "" : in.content().replace("\u0000", "");
        IssueApiException.checkMaxChars("content", content, IssueApiException.COMMENT_CONTENT_MAX_CHARS);
        if (content.isBlank()) {
            throw IssueApiException.badRequest("content is required");
        }
        UUID clientReqId = IssueJsonSupport.parseUuidOrBadRequest(in.clientRequestId(), "client_request_id");

        CreatedSupplementOutcome replay = replaySupplement(request, ctx, task, actor.userId(), clientReqId);
        if (replay != null) return replay;
        if (!"running".equals(task.status())) throw turnEnded();
        boolean supportsSteering = jdbc.sql(GET_SUPPLEMENT_CAPABILITY)
                .param("task_id", taskId)
                .query((rs, n) -> "task-supplement-v1".equals(rs.getString("capability")))
                .optional().orElse(false);
        if (!supportsSteering) {
            throw IssueApiException.ofCode(412, "task_supplement_unsupported",
                    "this run does not support additional messages");
        }

        record CreatedSuppTx(
                CommentRow comment,
                long issueRevision,
                String issueUpdatedAt,
                String issueLastActivityAt,
                CommentSupplementView supplement) {}

        CreatedSuppTx txOut;
        try {
            txOut = transactions.execute(tx -> {
                WakeupWrite.bind(jdbc, "member", actor.userId(), null);
                return jdbc.sql(CREATE_TASK_SUPPLEMENT)
                        .param("task_id", taskId)
                        .param("issue_id", issue.id())
                        .param("workspace_id", ctx.workspaceId())
                        .param("author_id", actor.userId())
                        .param("content", content)
                        .param("client_request_id", clientReqId)
                        .query((rs, i) -> {
                            CommentRow c = projection.readCommentRow(rs, i);
                            CommentSupplementView s = new CommentSupplementView(
                                    rs.getObject("supplement_task_id", UUID.class).toString(),
                                    task.agentId(),
                                    rs.getString("supplement_status"),
                                    rs.getString("supplement_failure_reason"),
                                    ReadContext.timestamp(rs.getTimestamp("supplement_delivered_at")));
                            return new CreatedSuppTx(
                                    c,
                                    rs.getLong("issue_revision"),
                                    ReadContext.timestamp(rs.getTimestamp("issue_updated_at")),
                                    ReadContext.timestamp(rs.getTimestamp("issue_last_activity_at")),
                                    s);
                        })
                        .optional()
                        .orElseThrow(IssueTaskActionService::turnEnded);
            });
        } catch (DuplicateKeyException concurrent) {
            // The losing statement rolled back its comment. Only the same author can replay the winner.
            replay = replaySupplement(request, ctx, task, actor.userId(), clientReqId);
            if (replay != null) return replay;
            throw IssueApiException.conflict("client_request_id is already in use");
        }

        CommentView commentView = projection.projectComment(
                ctx.workspaceId(),
                txOut.comment(),
                request,
                txOut.issueRevision(),
                null,
                List.of(txOut.supplement()));

        Map<String, Object> createdPayload = new LinkedHashMap<>();
        createdPayload.put("comment", commentView);
        createdPayload.put("issue_title", issue.title());
        createdPayload.put("issue_revision", txOut.issueRevision());
        if (txOut.issueUpdatedAt() != null) createdPayload.put("issue_updated_at", txOut.issueUpdatedAt());
        if (txOut.issueLastActivityAt() != null) {
            createdPayload.put("issue_last_activity_at", txOut.issueLastActivityAt());
        }
        actors.publishDomainEvent(new WorkspaceEvent(
                "comment:created", ctx.workspaceId(), "member", actor.userId(), createdPayload, null));
        notifyTaskSupplement(task);
        actors.maybeAutoArchiveActorInboxOnAgentTrigger(ctx.workspaceId(), issue.id(), actor);
        return new CreatedSupplementOutcome(201, commentView);
    }

    Map<String, String> retryTaskSupplement(
            HttpServletRequest request,
            ReadContext ctx,
            String issueKey,
            String taskIdRaw,
            String commentIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        UUID commentId = IssueJsonSupport.parseUuidOrBadRequest(commentIdRaw, "comment id");
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type()) || actor.userId() == null) {
            throw IssueApiException.forbidden("only workspace members can retry additional messages");
        }

        TaskRecord task = supplementTarget(request, ctx, issue, taskId);
        boolean pending = jdbc.sql(RETRY_SUPPLEMENT)
                .param("task_id", taskId)
                .param("comment_id", commentId)
                .param("workspace_id", ctx.workspaceId())
                .param("issue_id", issue.id())
                .query((rs, n) -> true)
                .optional()
                .orElseGet(() -> jdbc.sql(GET_SUPPLEMENT_FOR_RUN)
                        .param("task_id", taskId)
                        .param("comment_id", commentId)
                        .param("workspace_id", ctx.workspaceId())
                        .query((rs, n) -> "pending".equals(rs.getString("status")))
                        .optional().orElse(false));
        if (!pending) {
            throw IssueApiException.ofCode(409, "task_supplement_not_retryable", "this message cannot be retried");
        }
        actors.publishTaskSupplementChange(ctx.workspaceId(), commentId);
        notifyTaskSupplement(task);
        return Map.of("supplement_task_id", taskId.toString(), "supplement_status", "pending");
    }

    @EventListener
    void onTaskSupplementChanged(TaskSupplementChanged event) {
        CommentRow comment = projection.loadCommentInWorkspace(event.workspaceId(), event.commentId());
        if (comment == null) return;
        CommentView projected = projection.projectComment(event.workspaceId(), comment, null, null, null, null);
        actors.publishRealtimeOnly(new WorkspaceEvent("comment:updated", event.workspaceId(), "system",
                null, Map.of("comment", projected), null));
    }

    private static IssueApiException turnEnded() {
        return IssueApiException.ofCode(409, "task_supplement_turn_ended", "this run has ended");
    }

    private TaskRecord supplementTarget(HttpServletRequest request, ReadContext ctx, IssueRow issue, UUID taskId) {
        TaskRecord task = loadTaskOrNotFound(taskId);
        if (!issue.id().equals(task.issueId())) throw IssueApiException.notFound("task not found");
        if (!actors.canInvokeAgent(request, ctx, task.agentId())) {
            throw IssueApiException.forbidden("invocation_not_allowed", "you cannot run this agent");
        }
        return task;
    }

    private CreatedSupplementOutcome replaySupplement(
            HttpServletRequest request, ReadContext ctx, TaskRecord task, UUID author, UUID requestId) {
        UUID commentId = jdbc.sql(GET_SUPPLEMENT_BY_REQUEST)
                .param("task_id", task.id())
                .param("workspace_id", ctx.workspaceId())
                .param("author_id", author)
                .param("client_request_id", requestId)
                .query((rs, i) -> rs.getObject("comment_id", UUID.class))
                .optional().orElse(null);
        if (commentId == null) return null;
        notifyTaskSupplement(task);
        CommentRow row = projection.loadCommentInWorkspace(ctx.workspaceId(), commentId);
        if (row == null) throw IssueApiException.of(500, "failed to load additional message");
        return new CreatedSupplementOutcome(
                200, projection.projectComment(ctx.workspaceId(), row, request, null, null, null));
    }

    private void notifyTaskSupplement(TaskRecord task) {
        wakeupBroadcaster.notifyTaskSupplementAvailable(
                "running".equals(task.status()) ? task.runtimeId() : null, task.id());
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    private TaskRecord loadTaskOrNotFound(UUID taskId) {
        try {
            return taskQueue.getTask(taskId);
        } catch (TaskNotFoundException e) {
            throw IssueApiException.notFound("task not found");
        }
    }

    private TaskRecord loadVisibleTaskInWorkspace(ReadContext ctx, UUID taskId) {
        TaskRecord task = loadTaskOrNotFound(taskId);
        if (task.issueId() != null) {
            IssueRow issue = projection.loadIssueById(ctx, task.issueId());
            if (issue == null) {
                throw IssueApiException.notFound("task not found");
            }
            return task;
        }
        if (task.chatSessionId() != null) {
            Boolean chatInWs = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM chat_session WHERE id = ? AND workspace_id = ?
                    )
                    """)
                    .params(task.chatSessionId(), ctx.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(chatInWs)) {
                throw IssueApiException.notFound("task not found");
            }
            return task;
        }
        if (task.autopilotRunId() != null) {
            Boolean apInWs = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM autopilot_run r
                        JOIN autopilot a ON a.id = r.autopilot_id
                        WHERE r.id = ? AND a.workspace_id = ?
                    )
                    """)
                    .params(task.autopilotRunId(), ctx.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(apInWs)) {
                throw IssueApiException.notFound("task not found");
            }
            return task;
        }
        if (task.docId() != null) {
            Boolean docInWs = jdbc.sql("SELECT EXISTS (SELECT 1 FROM doc WHERE id = ? AND workspace_id = ?)")
                    .params(task.docId(), ctx.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(docInWs)) {
                throw IssueApiException.notFound("task not found");
            }
            return task;
        }
        Boolean agentInWs = jdbc.sql("SELECT EXISTS (SELECT 1 FROM agent WHERE id = ? AND workspace_id = ?)")
                .params(task.agentId(), ctx.workspaceId())
                .query(Boolean.class)
                .single();
        if (!Boolean.TRUE.equals(agentInWs)) {
            throw IssueApiException.notFound("task not found");
        }
        return task;
    }

    private void requireCanStopTask(
            HttpServletRequest request, ReadContext ctx, Actor actor, TaskRecord task) {
        if (actor.isAdminOrOwner()) {
            return;
        }
        if (actor.isAgent() && actor.id().equals(task.agentId())) {
            return;
        }
        if (actor.userId() != null
                && (actor.userId().equals(task.initiatorUserId())
                        || actor.userId().equals(task.originatorUserId())
                        || actor.userId().equals(task.accountableUserId()))) {
            return;
        }
        if (actors.canInvokeAgent(request, ctx, task.agentId())) {
            return;
        }
        Boolean ownsAgentOrRuntime = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM agent a
                    LEFT JOIN agent_runtime r ON r.id = ?
                    WHERE a.id = ? AND (a.owner_id = ? OR r.owner_id = ?)
                )
                """)
                .params(task.runtimeId(), task.agentId(), actor.userId(), actor.userId())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(ownsAgentOrRuntime)) {
            return;
        }
        throw IssueApiException.forbidden("you do not have permission to stop or modify this task");
    }

    private UUID requireInvokingUserId(HttpServletRequest request, ReadContext ctx) {
        var orig = actors.invokeOriginator(request, ctx);
        if (!orig.allowed() || orig.userId() == null) {
            throw IssueApiException.forbidden("a human originator is required");
        }
        return orig.userId();
    }

    private static IssueApiException mapTaskQueueException(TaskQueueException e) {
        if (e instanceof InvocationNotAllowedException) {
            return IssueApiException.dispatchBlocked("invocation_not_allowed", e.getMessage());
        }
        if (e instanceof IssueInTriageException) {
            return IssueApiException.dispatchBlocked("issue_in_triage", e.getMessage());
        }
        if (e instanceof IssueHasBlockersException) {
            return IssueApiException.dispatchBlocked("issue_blocked", e.getMessage());
        }
        if (e instanceof AttributionFailClosedException) {
            return IssueApiException.dispatchBlocked("attribution_blocked", e.getMessage());
        }
        if (e instanceof ProjectAccessDeniedException) {
            return IssueApiException.dispatchBlocked("project_access_blocked", e.getMessage());
        }
        if (e instanceof TargetAlreadyPendingException || e instanceof TaskNoLongerQueuedException) {
            return IssueApiException.conflict(e.getMessage());
        }
        if (e instanceof TaskNotFoundException) {
            return IssueApiException.notFound(e.getMessage());
        }
        if (e instanceof TaskForbiddenException) {
            return IssueApiException.forbidden(e.getMessage());
        }
        if (e instanceof TaskValidationException) {
            return IssueApiException.badRequest(e.getMessage());
        }
        return IssueApiException.of(e.httpStatus(), e.getMessage());
    }
}
