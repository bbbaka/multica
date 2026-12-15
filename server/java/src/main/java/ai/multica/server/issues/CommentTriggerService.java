package ai.multica.server.issues;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.events.MentionParser;
import ai.multica.server.events.MentionParser.Mention;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueActorSupport.InvokeOriginator;
import ai.multica.server.issues.IssueDomainProjection.CommentRow;
import ai.multica.server.issues.IssueDomainProjection.CommentTriggerOutcome;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.AttributionFailClosedException;
import ai.multica.server.tasks.DuplicatePendingTaskException;
import ai.multica.server.tasks.IssueHasBlockersException;
import ai.multica.server.tasks.IssueInTriageException;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.ProjectAccessDeniedException;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskQueueException;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Computes and dispatches agent/squad triggers and steering supplements for issue comments, and
 * serves {@code POST /api/issues/{id}/comments/trigger-preview} and {@code POST /api/issues/preview-trigger}.
 */
@Service
class CommentTriggerService {
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final String LOCK_TASK_FOR_SUPPLEMENT_BIND =
            SUPPLEMENT_SQL.statement("LockTaskForSupplementBind");
    private static final String BIND_COMMENT_TASK_SUPPLEMENT =
            SUPPLEMENT_SQL.statement("BindCommentTaskSupplement");
    private static final int MAX_AGENT_BINDINGS_PER_TURN = 6;
    private static final int MAX_BINDINGS_PER_AGENT = 3;

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final IssueActorSupport actors;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final ApplicationEventPublisher events;
    private final AvatarUrls avatars;

    CommentTriggerService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            IssueActorSupport actors,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster,
            ApplicationEventPublisher events,
            AvatarUrls avatars) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.actors = actors;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;
        this.events = events;
        this.avatars = avatars;
    }

    record TriggerPreviewAgent(
            String id,
            String name,
            @JsonInclude(JsonInclude.Include.NON_NULL) String avatarUrl,
            String source,
            String reason) {}

    record CommentTriggerPreviewResponse(
            List<TriggerPreviewAgent> agents,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) List<CommentTriggerOutcome> blocked) {}

    record IssueTriggerPreviewResponse(
            boolean willTrigger,
            @JsonInclude(JsonInclude.Include.NON_NULL) TriggerPreviewAgent agent,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String blockedReasonCode,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String blockedError) {}

    record CandidateAgent(
            UUID id,
            String name,
            String avatarUrl,
            UUID runtimeId,
            String runtimeStatus,
            UUID ownerId,
            boolean archived,
            boolean onMentionEnabled,
            boolean onAssignEnabled) {}

    record TriggerCandidate(CandidateAgent agent, String source, UUID squadId, boolean explicitMention) {}

    record MentionTarget(
            String targetType, String targetId, UUID execAgentId, String blockedStatus, String blockedReasonCode) {}

    record ComputedPlan(List<TriggerCandidate> triggers, List<MentionTarget> explicitTargets) {}

    static boolean isNoteComment(String content) {
        if (content == null) {
            return false;
        }
        String trimmed = content.stripLeading();
        if (trimmed.isEmpty()) {
            return false;
        }
        int ws = -1;
        for (int i = 0; i < trimmed.length(); i++) {
            if (Character.isWhitespace(trimmed.charAt(i))) {
                ws = i;
                break;
            }
        }
        String firstToken = ws >= 0 ? trimmed.substring(0, ws) : trimmed;
        return "/note".equalsIgnoreCase(firstToken);
    }

    CommentTriggerPreviewResponse previewCommentTriggers(
            HttpServletRequest request,
            ReadContext ctx,
            IssueRow issue,
            String content,
            UUID parentId,
            UUID editingCommentId) {
        Actor actor = actors.resolveActor(request, ctx);
        if (actor.isGuest() || isNoteComment(content)) {
            return new CommentTriggerPreviewResponse(List.of(), List.of());
        }
        CommentRow parent = parentId == null ? null : loadCommentHeader(issue.workspaceId(), issue.id(), parentId);
        ComputedPlan plan = computeTriggers(request, ctx, issue, content, parent, actor, editingCommentId);

        List<TriggerPreviewAgent> agents = plan.triggers().stream()
                .map(t -> new TriggerPreviewAgent(
                        t.agent().id().toString(),
                        t.agent().name(),
                        avatars.resolve(t.agent().avatarUrl()),
                        t.source(),
                        reasonForSource(t.source())))
                .toList();
        List<CommentTriggerOutcome> blocked = plan.explicitTargets().stream()
                .filter(t -> t.execAgentId() == null && "blocked".equals(t.blockedStatus()))
                .map(t -> new CommentTriggerOutcome(t.targetType(), t.targetId(), "blocked", t.blockedReasonCode()))
                .toList();
        return new CommentTriggerPreviewResponse(agents, blocked);
    }

    IssueTriggerPreviewResponse previewIssueTrigger(
            HttpServletRequest request,
            ReadContext ctx,
            String status,
            String assigneeType,
            String assigneeIdRaw,
            String projectIdRaw) {
        if (assigneeType == null || assigneeType.isBlank() || assigneeIdRaw == null || assigneeIdRaw.isBlank()) {
            return new IssueTriggerPreviewResponse(false, null, "", "");
        }
        if ("member".equals(assigneeType)) {
            return new IssueTriggerPreviewResponse(false, null, "", "");
        }
        UUID assigneeId = IssueJsonSupport.parseUuidOrBadRequest(assigneeIdRaw, "assignee_id");
        if (projectIdRaw != null && !projectIdRaw.isBlank()) {
            UUID pid = IssueJsonSupport.parseUuidOrBadRequest(projectIdRaw, "project_id");
            if (!IssueDomainProjection.isProjectVisible(ctx, pid)) {
                return new IssueTriggerPreviewResponse(
                        false, null, "project_access_blocked", "project not found");
            }
        }
        String st = (status == null || status.isBlank()) ? "todo" : status.strip();
        if ("backlog".equals(st) || "done".equals(st) || "cancelled".equals(st)) {
            return new IssueTriggerPreviewResponse(false, null, "", "");
        }

        UUID targetAgentId = assigneeId;
        if ("squad".equals(assigneeType)) {
            targetAgentId = jdbc.sql("""
                    SELECT leader_id FROM squad
                    WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                    """)
                    .params(assigneeId, ctx.workspaceId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (targetAgentId == null) {
                return new IssueTriggerPreviewResponse(
                        false, null, "target_unavailable", "squad not found or archived");
            }
        } else if (!"agent".equals(assigneeType)) {
            throw IssueApiException.badRequest("assignee_type must be member, agent, or squad");
        }

        CandidateAgent agent = loadCandidateAgent(ctx.workspaceId(), targetAgentId);
        if (agent == null || agent.archived()) {
            return new IssueTriggerPreviewResponse(false, null, "target_unavailable", "agent is unavailable");
        }
        if (!actors.canInvokeAgent(request, ctx, agent.id())) {
            return new IssueTriggerPreviewResponse(
                    false, null, "invocation_not_allowed", "you do not have permission to invoke this agent");
        }
        if (agent.runtimeId() == null) {
            return new IssueTriggerPreviewResponse(
                    false, null, "runtime_unusable", "agent has no runtime bound");
        }
        if (!agent.onAssignEnabled()) {
            return new IssueTriggerPreviewResponse(false, null, "", "");
        }
        TriggerPreviewAgent previewAgent = new TriggerPreviewAgent(
                agent.id().toString(),
                agent.name(),
                avatars.resolve(agent.avatarUrl()),
                "issue_assignee",
                reasonForSource("issue_assignee"));
        return new IssueTriggerPreviewResponse(true, previewAgent, "", "");
    }

    List<CommentTriggerOutcome> dispatchForComment(
            HttpServletRequest request,
            ReadContext ctx,
            IssueRow issue,
            CommentRow comment,
            CommentRow parent,
            Actor actor,
            Set<UUID> suppressAgentIds,
            List<UUID> steerTaskIds,
            boolean steerAll) {
        if (actor.isGuest() || isNoteComment(comment.content())) {
            return List.of();
        }
        ComputedPlan plan = computeTriggers(request, ctx, issue, comment.content(), parent, actor, comment.id());
        List<TriggerCandidate> filtered = plan.triggers().stream()
                .filter(t -> suppressAgentIds == null || !suppressAgentIds.contains(t.agent().id()))
                .toList();

        Map<UUID, DispatchResult> resultsByAgent = new HashMap<>();
        List<TriggerCandidate> toEnqueue = new ArrayList<>();
        for (TriggerCandidate candidate : filtered) {
            DispatchResult steered = trySteerRunningTask(
                    ctx, issue, comment, actor, candidate, steerTaskIds, steerAll);
            if (steered != null) {
                resultsByAgent.put(candidate.agent().id(), steered);
            } else {
                toEnqueue.add(candidate);
            }
        }

        InvokeOriginator originator = actors.invokeOriginator(request, ctx);
        UUID actorUserId = "member".equals(actor.type()) ? actor.userId() : null;

        for (TriggerCandidate candidate : toEnqueue) {
            DispatchResult res = enqueueOrCoalesceCommentTask(issue, comment, candidate, actorUserId);
            resultsByAgent.put(candidate.agent().id(), res);
        }

        // Build per-explicit-mention outcomes.
        List<CommentTriggerOutcome> outcomes = new ArrayList<>();
        for (MentionTarget mt : plan.explicitTargets()) {
            if (mt.execAgentId() == null) {
                if (mt.blockedStatus() != null) {
                    outcomes.add(new CommentTriggerOutcome(
                            mt.targetType(), mt.targetId(), mt.blockedStatus(), mt.blockedReasonCode()));
                }
                continue;
            }
            if (suppressAgentIds != null && suppressAgentIds.contains(mt.execAgentId())) {
                continue;
            }
            DispatchResult exec = resultsByAgent.get(mt.execAgentId());
            if (exec != null) {
                outcomes.add(new CommentTriggerOutcome(
                        mt.targetType(), mt.targetId(), exec.status(), exec.reasonCode()));
            }
        }

        boolean anyTriggered = resultsByAgent.values().stream()
                .anyMatch(r -> !"blocked".equals(r.status()));
        if (anyTriggered && originator.allowed()) {
            actors.maybeAutoArchiveActorInboxOnAgentTrigger(issue.workspaceId(), issue.id(), actor);
        }
        return outcomes;
    }

    private record DispatchResult(String status, String reasonCode) {}

    private DispatchResult trySteerRunningTask(
            ReadContext ctx,
            IssueRow issue,
            CommentRow comment,
            Actor actor,
            TriggerCandidate candidate,
            List<UUID> steerTaskIds,
            boolean steerAll) {
        boolean wantsSteer = steerAll || (steerTaskIds != null && !steerTaskIds.isEmpty());
        if (!wantsSteer) {
            return null;
        }
        List<UUID> candidateTasks = new ArrayList<>();
        if (steerTaskIds != null && !steerTaskIds.isEmpty()) {
            candidateTasks.addAll(steerTaskIds);
        } else if (steerAll) {
            List<UUID> running = jdbc.sql("""
                    SELECT t.id
                    FROM agent_task_queue t
                    JOIN task_supplement_capability cap ON cap.task_id = t.id
                    WHERE t.issue_id = ? AND t.agent_id = ? AND t.status = 'running'
                      AND cap.capability = 'task-supplement-v1'
                    ORDER BY t.started_at DESC NULLS LAST, t.created_at DESC
                    LIMIT 1
                    """)
                    .params(issue.id(), candidate.agent().id())
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .list();
            candidateTasks.addAll(running);
        }
        if (candidateTasks.isEmpty()) {
            return null;
        }

        for (UUID taskId : candidateTasks) {
            record BoundSupp(UUID commentId, UUID taskId, UUID runtimeId) {}
            UUID deterministicReqId = UUID.nameUUIDFromBytes(
                    ("comment:" + comment.id() + ":" + taskId).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            BoundSupp bound = transactions.execute(tx -> {
                jdbc.sql(LOCK_TASK_FOR_SUPPLEMENT_BIND)
                        .param("task_id", taskId)
                        .query(UUID.class)
                        .optional();
                return jdbc.sql(BIND_COMMENT_TASK_SUPPLEMENT)
                        .param("task_id", taskId)
                        .param("issue_id", issue.id())
                        .param("agent_id", candidate.agent().id())
                        .param("workspace_id", ctx.workspaceId())
                        .param("required_leader_squad_id", candidate.squadId(), Types.OTHER)
                        .param("author_type", actor.type())
                        .param("author_id", actor.id())
                        .param("max_agent_bindings", MAX_AGENT_BINDINGS_PER_TURN)
                        .param("max_bindings_per_agent", MAX_BINDINGS_PER_AGENT)
                        .param("comment_id", comment.id())
                        .param("client_request_id", deterministicReqId)
                        .query((rs, i) -> new BoundSupp(
                                rs.getObject("comment_id", UUID.class),
                                rs.getObject("task_id", UUID.class),
                                rs.getObject("runtime_id", UUID.class)))
                        .optional()
                        .orElse(null);
            });
            if (bound != null) {
                IssueActorSupport.runPostCommit(() -> {
                    actors.publishRealtimeOnly(new WorkspaceEvent(
                            "task:supplement_created",
                            ctx.workspaceId(),
                            actor.type(),
                            actor.id(),
                            Map.of(
                                    "task_id", bound.taskId().toString(),
                                    "comment_id", comment.id().toString(),
                                    "issue_id", issue.id().toString(),
                                    "status", "pending"),
                            null));
                    if (bound.runtimeId() != null) {
                        wakeupBroadcaster.notifyTaskAvailable(
                                bound.runtimeId(), candidate.agent().id(), bound.taskId());
                    }
                });
                return new DispatchResult("coalesced", "steered");
            }
        }
        return null;
    }

    private DispatchResult enqueueOrCoalesceCommentTask(
            IssueRow issue, CommentRow comment, TriggerCandidate candidate, UUID actorUserId) {
        RunOrigin origin = candidate.explicitMention() ? RunOrigin.NAMED : RunOrigin.DERIVED;
        boolean isLeader = candidate.squadId() != null;
        try {
            taskQueue.enqueueIssueTask(new IssueTaskEnqueueRequest(
                    issue.workspaceId(),
                    issue.id(),
                    candidate.agent().id(),
                    issue.priority(),
                    origin,
                    actorUserId,
                    comment.id(),
                    List.of(),
                    candidate.explicitMention(),
                    isLeader,
                    candidate.squadId(),
                    null,
                    issue.status(),
                    null,
                    false,
                    false,
                    null,
                    null,
                    false));
            return new DispatchResult("queued", "ok");
        } catch (DuplicatePendingTaskException dup) {
            return coalesceOrDeferDuplicateComment(issue, comment, candidate);
        } catch (IssueInTriageException e) {
            return new DispatchResult("blocked", "issue_in_triage");
        } catch (IssueHasBlockersException e) {
            return new DispatchResult("blocked", "issue_blocked");
        } catch (AttributionFailClosedException e) {
            return new DispatchResult("blocked", "attribution_blocked");
        } catch (ProjectAccessDeniedException e) {
            return new DispatchResult("blocked", "project_access_blocked");
        } catch (TaskQueueException e) {
            return new DispatchResult("blocked", "target_unavailable");
        }
    }

    private DispatchResult coalesceOrDeferDuplicateComment(
            IssueRow issue, CommentRow comment, TriggerCandidate candidate) {
        UUID threadRoot = resolveThreadRootId(issue.workspaceId(), issue.id(), comment);
        record MergedTask(UUID id) {}
        MergedTask merged = jdbc.sql("""
                UPDATE agent_task_queue
                SET coalesced_comment_ids = CASE
                        WHEN :comment_id::uuid = ANY(coalesced_comment_ids)
                          OR trigger_comment_id = :comment_id::uuid
                        THEN coalesced_comment_ids
                        ELSE array_append(coalesced_comment_ids, :comment_id::uuid)
                    END,
                    trigger_comment_id = COALESCE(trigger_comment_id, :comment_id::uuid)
                WHERE id = (
                    SELECT t.id
                    FROM agent_task_queue t
                    WHERE t.issue_id = :issue_id
                      AND t.agent_id = :agent_id
                      AND t.status = 'queued'
                      AND (t.comment_thread_id IS NULL OR t.comment_thread_id = :thread_id::uuid)
                    ORDER BY t.created_at ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                RETURNING id
                """)
                .param("comment_id", comment.id())
                .param("issue_id", issue.id())
                .param("agent_id", candidate.agent().id())
                .param("thread_id", threadRoot, Types.OTHER)
                .query((rs, i) -> new MergedTask(rs.getObject("id", UUID.class)))
                .optional()
                .orElse(null);
        if (merged != null) {
            IssueActorSupport.runPostCommit(() -> actors.publishRealtimeOnly(new WorkspaceEvent(
                    "task:coalesced",
                    issue.workspaceId(),
                    "system",
                    null,
                    Map.of(
                            "task_id", merged.id().toString(),
                            "agent_id", candidate.agent().id().toString(),
                            "issue_id", issue.id().toString(),
                            "status", "queued"),
                    null)));
            return new DispatchResult("coalesced", "ok");
        }
        return new DispatchResult("deferred", "already_active");
    }

    private UUID resolveThreadRootId(UUID workspaceId, UUID issueId, CommentRow comment) {
        if (comment.parentId() == null) {
            return comment.id();
        }
        UUID cur = comment.parentId();
        Set<UUID> visited = new HashSet<>();
        visited.add(comment.id());
        while (cur != null && visited.add(cur)) {
            UUID nextParent = jdbc.sql("""
                    SELECT parent_id FROM comment
                    WHERE id = ? AND issue_id = ? AND workspace_id = ?
                    """)
                    .params(cur, issueId, workspaceId)
                    .query((rs, i) -> rs.getObject("parent_id", UUID.class))
                    .optional()
                    .orElse(null);
            if (nextParent == null) {
                return cur;
            }
            cur = nextParent;
        }
        return comment.id();
    }

    private ComputedPlan computeTriggers(
            HttpServletRequest request,
            ReadContext ctx,
            IssueRow issue,
            String content,
            CommentRow parent,
            Actor actor,
            UUID currentCommentId) {
        List<Mention> mentions = MentionParser.parse(content == null ? "" : content);
        Map<UUID, TriggerCandidate> byAgentId = new LinkedHashMap<>();
        List<MentionTarget> explicitTargets = new ArrayList<>();
        boolean hasExplicitAgentOrSquad = false;

        for (Mention m : mentions) {
            if ("agent".equals(m.type())) {
                hasExplicitAgentOrSquad = true;
                UUID agentId = ReadContext.parseId(m.id());
                if (agentId == null) {
                    explicitTargets.add(new MentionTarget("agent", m.id(), null, "blocked", "target_unavailable"));
                    continue;
                }
                if (actor.isAgent() && agentId.equals(actor.id()) && isSelfMentionOnSameIssue(actor, issue.id())) {
                    explicitTargets.add(new MentionTarget("agent", m.id(), null, "deferred", "self_mention"));
                    continue;
                }
                CandidateAgent agent = loadCandidateAgent(issue.workspaceId(), agentId);
                String blockReason = checkExplicitAgentBlock(request, ctx, agent, true);
                if (blockReason != null) {
                    explicitTargets.add(new MentionTarget("agent", m.id(), null, "blocked", blockReason));
                    continue;
                }
                UUID ledSquadId = assignedSquadLedBy(issue, agentId);
                byAgentId.putIfAbsent(
                        agentId, new TriggerCandidate(agent, "mention_agent", ledSquadId, true));
                explicitTargets.add(new MentionTarget("agent", m.id(), agentId, null, null));
            } else if ("squad".equals(m.type())) {
                hasExplicitAgentOrSquad = true;
                UUID squadId = ReadContext.parseId(m.id());
                if (squadId == null) {
                    explicitTargets.add(new MentionTarget("squad", m.id(), null, "blocked", "target_unavailable"));
                    continue;
                }
                UUID leaderId = jdbc.sql("""
                        SELECT leader_id FROM squad
                        WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                        """)
                        .params(squadId, issue.workspaceId())
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
                if (leaderId == null) {
                    explicitTargets.add(new MentionTarget("squad", m.id(), null, "blocked", "target_unavailable"));
                    continue;
                }
                if (actor.isAgent() && leaderId.equals(actor.id()) && isSelfMentionOnSameIssue(actor, issue.id())) {
                    explicitTargets.add(new MentionTarget("squad", m.id(), null, "deferred", "self_mention"));
                    continue;
                }
                CandidateAgent leader = loadCandidateAgent(issue.workspaceId(), leaderId);
                String blockReason = checkExplicitAgentBlock(request, ctx, leader, true);
                if (blockReason != null) {
                    explicitTargets.add(new MentionTarget("squad", m.id(), null, "blocked", blockReason));
                    continue;
                }
                byAgentId.put(
                        leaderId,
                        new TriggerCandidate(leader, "mention_squad_leader", squadId, true));
                explicitTargets.add(new MentionTarget("squad", m.id(), leaderId, null, null));
            } else if ("all".equals(m.type()) && !actor.isAgent()) {
                // Human @all triggers invokable workspace agents that have on_mention enabled.
                List<UUID> allAgents = jdbc.sql("""
                        SELECT id FROM agent
                        WHERE workspace_id = ? AND kind = 'user' AND archived_at IS NULL AND runtime_id IS NOT NULL
                        ORDER BY created_at ASC
                        """)
                        .param(issue.workspaceId())
                        .query((rs, i) -> rs.getObject("id", UUID.class))
                        .list();
                Set<UUID> invokable = actors.invokableAgentIds(request, ctx, allAgents);
                for (UUID aid : allAgents) {
                    if (!invokable.contains(aid)) {
                        continue;
                    }
                    CandidateAgent agent = loadCandidateAgent(issue.workspaceId(), aid);
                    if (agent != null && !agent.archived() && agent.onMentionEnabled() && agent.runtimeId() != null) {
                        byAgentId.putIfAbsent(aid, new TriggerCandidate(agent, "mention_agent", null, true));
                    }
                }
            }
        }

        if (!byAgentId.isEmpty()) {
            return new ComputedPlan(new ArrayList<>(byAgentId.values()), explicitTargets);
        }

        // If a human explicitly mentioned an agent/squad or @member and all explicit agent targets were refused,
        // do not silently wake an unrelated fallback agent; for an agent author, fall back so handoffs do not stall.
        boolean hasMemberMention = mentions.stream().anyMatch(m -> "member".equals(m.type()));
        if ("member".equals(actor.type()) && (hasExplicitAgentOrSquad || hasMemberMention)) {
            return new ComputedPlan(List.of(), explicitTargets);
        }

        // 1. Reply to an agent-authored parent comment wakes that parent's agent.
        if (parent != null && "agent".equals(parent.authorType()) && parent.authorId() != null) {
            if (!actor.isAgent() || !parent.authorId().equals(actor.id())) {
                CandidateAgent parentAgent = loadCandidateAgent(issue.workspaceId(), parent.authorId());
                if (isFallbackRunnable(request, ctx, parentAgent)) {
                    UUID squadId = resolveLeaderSquadFromTask(issue.workspaceId(), parent.sourceTaskId(), parentAgent.id());
                    return new ComputedPlan(
                            List.of(new TriggerCandidate(parentAgent, "thread_parent", squadId, false)),
                            explicitTargets);
                }
            }
        }

        // 2. Reply inside a member-rooted thread continues with the root's explicit @agent/@squad owner.
        if ("member".equals(actor.type()) && parent != null) {
            CommentRow root = findThreadRootRow(issue.workspaceId(), issue.id(), parent);
            if (root != null
                    && "member".equals(root.authorType())
                    && !Objects.equals(root.id(), currentCommentId)) {
                TriggerCandidate rootOwner = resolveRootExplicitMentionOwner(request, ctx, issue, root);
                if (rootOwner != null) {
                    return new ComputedPlan(List.of(rootOwner), explicitTargets);
                }
            }
        }

        // 3. Fallback to the issue's current agent or squad assignee (unless in triage or closed/backlog).
        if ((issue.triageState() == null || issue.triageState().isEmpty())
                && issue.assigneeType() != null
                && issue.assigneeId() != null
                && !"done".equals(issue.status())
                && !"cancelled".equals(issue.status())
                && !"backlog".equals(issue.status())) {
            if ("agent".equals(issue.assigneeType())) {
                if (!actor.isAgent() || !issue.assigneeId().equals(actor.id())) {
                    CandidateAgent assignee = loadCandidateAgent(issue.workspaceId(), issue.assigneeId());
                    if (isFallbackRunnable(request, ctx, assignee)) {
                        return new ComputedPlan(
                                List.of(new TriggerCandidate(assignee, "issue_assignee", null, false)),
                                explicitTargets);
                    }
                }
            } else if ("squad".equals(issue.assigneeType())) {
                UUID leaderId = jdbc.sql("""
                        SELECT leader_id FROM squad
                        WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                        """)
                        .params(issue.assigneeId(), issue.workspaceId())
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
                if (leaderId != null && (!actor.isAgent() || !leaderId.equals(actor.id()))) {
                    CandidateAgent leader = loadCandidateAgent(issue.workspaceId(), leaderId);
                    if (isFallbackRunnable(request, ctx, leader)) {
                        return new ComputedPlan(
                                List.of(new TriggerCandidate(
                                        leader, "issue_assignee", issue.assigneeId(), false)),
                                explicitTargets);
                    }
                }
            }
        }

        return new ComputedPlan(List.of(), explicitTargets);
    }

    private TriggerCandidate resolveRootExplicitMentionOwner(
            HttpServletRequest request, ReadContext ctx, IssueRow issue, CommentRow root) {
        for (Mention m : MentionParser.parse(root.content())) {
            if ("agent".equals(m.type())) {
                UUID aid = ReadContext.parseId(m.id());
                if (aid == null) return null;
                CandidateAgent agent = loadCandidateAgent(issue.workspaceId(), aid);
                return isFallbackRunnable(request, ctx, agent)
                        ? new TriggerCandidate(agent, "conversation_continuation", null, false)
                        : null;
            } else if ("squad".equals(m.type())) {
                UUID sid = ReadContext.parseId(m.id());
                if (sid == null) return null;
                UUID leaderId = jdbc.sql("""
                        SELECT leader_id FROM squad
                        WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                        """)
                        .params(sid, issue.workspaceId())
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
                if (leaderId == null) return null;
                CandidateAgent leader = loadCandidateAgent(issue.workspaceId(), leaderId);
                return isFallbackRunnable(request, ctx, leader)
                        ? new TriggerCandidate(leader, "conversation_continuation", sid, false)
                        : null;
            }
        }
        return null;
    }

    private boolean isSelfMentionOnSameIssue(Actor actor, UUID issueId) {
        if (actor.sourceTaskId() == null) {
            return false;
        }
        UUID taskIssueId = jdbc.sql("SELECT issue_id FROM agent_task_queue WHERE id = ?")
                .param(actor.sourceTaskId())
                .query((rs, i) -> rs.getObject("issue_id", UUID.class))
                .optional()
                .orElse(null);
        return issueId.equals(taskIssueId);
    }

    private UUID assignedSquadLedBy(IssueRow issue, UUID agentId) {
        if (!"squad".equals(issue.assigneeType()) || issue.assigneeId() == null) {
            return null;
        }
        UUID leader = jdbc.sql("""
                SELECT leader_id FROM squad
                WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                """)
                .params(issue.assigneeId(), issue.workspaceId())
                .query(UUID.class)
                .optional()
                .orElse(null);
        return agentId.equals(leader) ? issue.assigneeId() : null;
    }

    private UUID resolveLeaderSquadFromTask(UUID workspaceId, UUID sourceTaskId, UUID agentId) {
        if (sourceTaskId == null) {
            return null;
        }
        return jdbc.sql("""
                SELECT s.id
                FROM agent_task_queue t
                JOIN squad s ON s.id = t.squad_id AND s.workspace_id = ?
                WHERE t.id = ? AND t.is_leader_task = TRUE AND s.archived_at IS NULL AND s.leader_id = ?
                """)
                .params(workspaceId, sourceTaskId, agentId)
                .query(UUID.class)
                .optional()
                .orElse(null);
    }

    private String checkExplicitAgentBlock(
            HttpServletRequest request, ReadContext ctx, CandidateAgent agent, boolean requireOnMention) {
        if (agent == null || agent.archived()) {
            return "target_unavailable";
        }
        if (!actors.canInvokeAgent(request, ctx, agent.id())) {
            return "invocation_not_allowed";
        }
        if (requireOnMention && !agent.onMentionEnabled()) {
            return "target_unavailable";
        }
        if (agent.runtimeId() == null) {
            return "runtime_unusable";
        }
        return null;
    }

    private boolean isFallbackRunnable(HttpServletRequest request, ReadContext ctx, CandidateAgent agent) {
        return agent != null
                && !agent.archived()
                && agent.runtimeId() != null
                && actors.canInvokeAgent(request, ctx, agent.id());
    }

    private CandidateAgent loadCandidateAgent(UUID workspaceId, UUID agentId) {
        if (agentId == null) {
            return null;
        }
        try {
            return jdbc.sql("""
                    SELECT a.id, a.name, a.avatar_url, a.runtime_id, r.status AS runtime_status,
                           a.owner_id, (a.archived_at IS NOT NULL) AS archived,
                           COALESCE((a.runtime_config->'triggers'->>'on_mention')::boolean, TRUE) AS on_mention,
                           COALESCE((a.runtime_config->'triggers'->>'on_assign')::boolean, TRUE) AS on_assign
                    FROM agent a
                    LEFT JOIN agent_runtime r ON r.id = a.runtime_id
                    WHERE a.id = ? AND a.workspace_id = ? AND a.kind = 'user'
                    """)
                    .params(agentId, workspaceId)
                    .query((rs, i) -> new CandidateAgent(
                            rs.getObject("id", UUID.class),
                            rs.getString("name"),
                            rs.getString("avatar_url"),
                            rs.getObject("runtime_id", UUID.class),
                            rs.getString("runtime_status"),
                            rs.getObject("owner_id", UUID.class),
                            rs.getBoolean("archived"),
                            rs.getBoolean("on_mention"),
                            rs.getBoolean("on_assign")))
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            return null;
        }
    }

    private CommentRow loadCommentHeader(UUID workspaceId, UUID issueId, UUID commentId) {
        return jdbc.sql("""
                SELECT * FROM comment
                WHERE id = ? AND issue_id = ? AND workspace_id = ?
                """)
                .params(commentId, issueId, workspaceId)
                .query((rs, i) -> new CommentRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getString("author_type"),
                        rs.getObject("author_id", UUID.class),
                        rs.getString("content"),
                        rs.getString("type"),
                        rs.getObject("parent_id", UUID.class),
                        rs.getTimestamp("created_at"),
                        ReadContext.timestamp(rs.getTimestamp("created_at")),
                        ReadContext.timestamp(rs.getTimestamp("updated_at")),
                        rs.getLong("revision"),
                        ReadContext.timestamp(rs.getTimestamp("resolved_at")),
                        rs.getString("resolved_by_type"),
                        rs.getObject("resolved_by_id", UUID.class),
                        ReadContext.timestamp(rs.getTimestamp("pinned_at")),
                        rs.getString("pinned_by_type"),
                        rs.getObject("pinned_by_id", UUID.class),
                        rs.getObject("source_task_id", UUID.class),
                        ReadContext.timestamp(rs.getTimestamp("deleted_at")),
                        rs.getObject("quick_action_id", UUID.class),
                        rs.getString("actor_source"),
                        rs.getString("actor_source_label")))
                .optional()
                .orElse(null);
    }

    private CommentRow findThreadRootRow(UUID workspaceId, UUID issueId, CommentRow start) {
        CommentRow cur = start;
        Set<UUID> seen = new LinkedHashSet<>();
        while (cur != null && seen.add(cur.id())) {
            if (cur.parentId() == null) {
                return cur;
            }
            cur = loadCommentHeader(workspaceId, issueId, cur.parentId());
        }
        return start;
    }

    private static String reasonForSource(String source) {
        return switch (source) {
            case "issue_assignee" -> "Current issue assignment will trigger this agent.";
            case "mention_agent" -> "This agent was mentioned in the comment.";
            case "mention_squad_leader" -> "A mentioned squad will trigger its leader.";
            case "thread_parent" -> "This reply will trigger the parent comment's author.";
            case "conversation_continuation" -> "This follow-up will continue the recent agent conversation.";
            default -> "This comment will trigger this agent.";
        };
    }
}
