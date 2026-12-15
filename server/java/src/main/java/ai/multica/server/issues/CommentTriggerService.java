package ai.multica.server.issues;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.crypto.DataKeyException;
import ai.multica.server.events.MentionParser;
import ai.multica.server.events.MentionParser.Mention;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueActorSupport.InvokeOriginator;
import ai.multica.server.issues.IssueDomainProjection.CommentRow;
import ai.multica.server.issues.IssueDomainProjection.CommentTriggerOutcome;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.AgentRuntimeReadiness;
import ai.multica.server.tasks.AttributionFailClosedException;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.ProjectAccessDeniedException;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskQueueException;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/** Resolves comment triggers for previews, writes and completion replay. */
@Service
class CommentTriggerService {
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final String LOCK_TASK_FOR_SUPPLEMENT_BIND =
            SUPPLEMENT_SQL.statement("LockTaskForSupplementBind");
    private static final String BIND_COMMENT_TASK_SUPPLEMENT =
            SUPPLEMENT_SQL.statement("BindCommentTaskSupplement");
    private static final String LATEST_ROLE =
            SqlcQueries.load("agent.sql").statement("GetLatestTaskRoleForIssueAndAgent", "issue_id", "agent_id");
    private static final String CONVERSATION_OWNERS =
            SqlcQueries.load("conversation_root.sql").statement("ListConversationRootOwners");
    private static final SqlcQueries ACTIVITY_SQL = SqlcQueries.load("activity.sql");
    private static final String LIST_RECENT_SQUAD_HANDOFFS =
            ACTIVITY_SQL.statement("ListRecentSquadHandoffs");
    private static final String COUNT_SQUAD_MEMBER_HANDOFFS_SINCE =
            ACTIVITY_SQL.statement("CountSquadMemberHandoffsSince");
    private static final String IS_SQUAD_MEMBER =
            SqlcQueries.load("squad.sql").statement("IsSquadMember", "squad_id", "member_type", "member_id");
    private static final int MAX_AGENT_BINDINGS_PER_TURN = 6;
    private static final int MAX_BINDINGS_PER_AGENT = 3;
    private static final int SQUAD_HANDOFF_HISTORY_LIMIT = 50;
    private static final int SQUAD_HANDOFF_ROUND_LIMIT = 3;
    private static final int SQUAD_HANDOFF_DAILY_LIMIT = 20;
    private static final String SQUAD_HANDOFF_ACTION = "squad_handoff";

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final IssueActorSupport actors;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final AgentRuntimeReadiness readiness;
    private final TriggerNotices notices;
    private final AvatarUrls avatars;
    private final ObjectMapper json;

    CommentTriggerService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            IssueActorSupport actors,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster,
            AgentRuntimeReadiness readiness,
            TriggerNotices notices,
            AvatarUrls avatars) {
        this(jdbc, transactions, actors, taskQueue, wakeupBroadcaster, readiness, notices, avatars, new ObjectMapper());
    }

    @Autowired
    CommentTriggerService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            IssueActorSupport actors,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster,
            AgentRuntimeReadiness readiness,
            TriggerNotices notices,
            AvatarUrls avatars,
            ObjectMapper json) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.actors = actors;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;
        this.readiness = readiness;
        this.notices = notices;
        this.avatars = avatars;
        this.json = json;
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

    record CandidateAgent(
            UUID id,
            String name,
            String avatarUrl,
            UUID runtimeId,
            UUID ownerId,
            boolean archived) {}

    private record TriggerActor(String type, UUID id, UUID sourceTaskId, InvokeOriginator originator) {
        static TriggerActor from(Actor actor, InvokeOriginator originator) {
            return new TriggerActor(actor.type(), actor.id(), actor.sourceTaskId(), originator);
        }

        boolean isAgent() {
            return "agent".equals(type);
        }
    }

    record TriggerCandidate(CandidateAgent agent, String source, UUID squadId, boolean explicitMention) {}

    record MentionTarget(
            String targetType, String targetId, UUID execAgentId, String blockedStatus, String blockedReasonCode) {}

    record SquadHandoffAuthor(UUID squadId, UUID leaderId, UUID agentId, boolean isLeader) {}

    record SquadHandoffRecord(String kind, String toType, UUID toId, int round, String reason, UUID agentId) {}

    record ComputedPlan(
            List<TriggerCandidate> triggers,
            List<MentionTarget> explicitTargets,
            Map<UUID, String> notices,
            SquadHandoffAuthor handoffAuthor,
            List<SquadHandoffRecord> handoffRecords) {
        ComputedPlan(List<TriggerCandidate> triggers, List<MentionTarget> explicitTargets) {
            this(triggers, explicitTargets, Map.of(), null, new ArrayList<>());
        }

        ComputedPlan(List<TriggerCandidate> triggers, List<MentionTarget> explicitTargets, Map<UUID, String> notices) {
            this(triggers, explicitTargets, notices, null, new ArrayList<>());
        }
    }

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
        if (editingCommentId != null) {
            CommentRow editing = loadCommentHeader(issue.workspaceId(), issue.id(), editingCommentId);
            if (editing == null) {
                throw IssueApiException.badRequest("invalid editing comment");
            }
            if (parentId != null && !parentId.equals(editing.parentId())) {
                throw IssueApiException.badRequest("parent_id does not match editing comment");
            }
            parentId = editing.parentId();
        }
        CommentRow parent = parentId == null ? null : loadCommentHeader(issue.workspaceId(), issue.id(), parentId);
        if (parentId != null && parent == null) {
            throw IssueApiException.badRequest("invalid parent comment");
        }
        Actor actor = actors.resolveActor(request, ctx);
        content = content == null ? "" : content.replace("\u0000", "");
        if (content.isEmpty() || actor.isGuest() || isNoteComment(content)) {
            return new CommentTriggerPreviewResponse(List.of(), List.of());
        }
        ComputedPlan plan = computeTriggers(TriggerActor.from(actor, actors.invokeOriginator(request, ctx)),
                issue, content, parent, editingCommentId);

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
        InvokeOriginator originator = actors.invokeOriginator(request, ctx);
        ComputedPlan plan = computeTriggers(TriggerActor.from(actor, originator),
                issue, comment.content(), parent, comment.id());
        plan.notices().values().forEach(message -> notices.post(issue, null, message));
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
        if (!resultsByAgent.isEmpty()) {
            actors.publishTaskSupplementChange(ctx.workspaceId(), comment.id());
        }


        for (TriggerCandidate candidate : toEnqueue) {
            DispatchResult res = enqueueOrCoalesceCommentTask(issue, comment, candidate);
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

        if (commentMentionsAllRefused(plan.explicitTargets(), outcomes, resultsByAgent)) {
            List<Mention> mentions = MentionParser.parse(comment.content() == null ? "" : comment.content());
            List<SquadHandoffRecord> fallbackRecords = new ArrayList<>();
            TriggerActor triggerActor = TriggerActor.from(actor, originator);
            List<TriggerCandidate> fallback = agentCommentFallbackTriggers(
                    triggerActor, issue, parent, mentions, plan.handoffAuthor(), fallbackRecords);
            plan.handoffRecords().addAll(fallbackRecords);
            List<TriggerCandidate> filteredFallback = fallback.stream()
                    .filter(t -> !resultsByAgent.containsKey(t.agent().id()))
                    .filter(t -> suppressAgentIds == null || !suppressAgentIds.contains(t.agent().id()))
                    .toList();
            boolean fallbackSteered = false;
            List<TriggerCandidate> fallbackToEnqueue = new ArrayList<>();
            for (TriggerCandidate candidate : filteredFallback) {
                DispatchResult steered = trySteerRunningTask(
                        ctx, issue, comment, actor, candidate, steerTaskIds, steerAll);
                if (steered != null) {
                    resultsByAgent.put(candidate.agent().id(), steered);
                    fallbackSteered = true;
                } else {
                    fallbackToEnqueue.add(candidate);
                }
            }
            if (fallbackSteered) {
                actors.publishTaskSupplementChange(ctx.workspaceId(), comment.id());
            }
            for (TriggerCandidate candidate : fallbackToEnqueue) {
                resultsByAgent.put(candidate.agent().id(), enqueueOrCoalesceCommentTask(issue, comment, candidate));
            }
        }

        recordSquadHandoffs(issue, comment, plan.handoffAuthor(), plan.handoffRecords(), resultsByAgent);

        boolean anyTriggered = resultsByAgent.values().stream()
                .anyMatch(r -> !"blocked".equals(r.status()));
        if (anyTriggered && originator.allowed()) {
            actors.maybeAutoArchiveActorInboxOnAgentTrigger(issue.workspaceId(), issue.id(), actor);
        }
        notices.mentionsDenied(issue, comment, outcomes);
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
                        .param("client_request_id", comment.id())
                        .query((rs, i) -> new BoundSupp(
                                rs.getObject("comment_id", UUID.class),
                                rs.getObject("task_id", UUID.class),
                                rs.getObject("runtime_id", UUID.class)))
                        .optional()
                        .orElse(null);
            });
            if (bound != null) {
                wakeupBroadcaster.notifyTaskSupplementAvailable(bound.runtimeId(), bound.taskId());
                return new DispatchResult("steered", "steered");
            }
        }
        return null;
    }

    private DispatchResult enqueueOrCoalesceCommentTask(
            IssueRow issue, CommentRow comment, TriggerCandidate candidate) {
        return dispatch(commentRequest(issue, comment, candidate), nonLeaderReply(comment, candidate));
    }

    private static boolean nonLeaderReply(CommentRow comment, TriggerCandidate candidate) {
        return candidate.squadId() != null && !candidate.explicitMention()
                && "agent".equals(comment.authorType()) && !candidate.agent().id().equals(comment.authorId());
    }

    private static IssueTaskEnqueueRequest commentRequest(
            IssueRow issue, CommentRow comment, TriggerCandidate candidate) {
        boolean named = !"issue_assignee".equals(candidate.source());
        boolean isLeader = candidate.squadId() != null;
        return new IssueTaskEnqueueRequest(
                issue.workspaceId(),
                issue.id(),
                candidate.agent().id(),
                issue.priority(),
                named ? RunOrigin.NAMED : RunOrigin.DERIVED,
                null,
                comment.id(),
                List.of(),
                named,
                isLeader,
                candidate.squadId(),
                null,
                issue.status(),
                null,
                false,
                false,
                null,
                null,
                false);
    }

    private DispatchResult dispatch(IssueTaskEnqueueRequest request, boolean nonLeaderReply) {
        try {
            var dispatch = taskQueue.enqueueCommentTask(request, nonLeaderReply);
            String code = dispatch.name().toLowerCase(Locale.ROOT);
            return new DispatchResult(code, code);
        } catch (AttributionFailClosedException e) {
            return new DispatchResult("blocked", "attribution_blocked");
        } catch (ProjectAccessDeniedException e) {
            return new DispatchResult("blocked", "project_access_blocked");
        } catch (TaskQueueException | DataAccessException | DataKeyException e) {
            return new DispatchResult("blocked", "internal_error");
        }
    }

    boolean replay(IssueRow issue, CommentRow comment, CommentRow parent, UUID agent, boolean accepted) {
        var actor = new TriggerActor(comment.authorType(), comment.authorId(), comment.sourceTaskId(),
                actors.replayOriginator(comment));
        if (!actor.originator().allowed()) {
            return false;
        }
        ComputedPlan plan = computeTriggers(actor, issue, comment.content(), parent, comment.id());
        TriggerCandidate candidate = plan.triggers().stream()
                .filter(c -> agent.equals(c.agent().id()))
                .filter(c -> !actor.isAgent() || c.explicitMention() || (accepted && nonLeaderReply(comment, c)))
                .findFirst().orElse(null);
        // An accepted worker-to-leader reply may also mention a different agent.
        if (candidate == null && accepted && actor.isAgent() && !plan.explicitTargets().isEmpty()) {
            List<Mention> mentions = MentionParser.parse(comment.content() == null ? "" : comment.content());
            SquadHandoffAuthor handoffAuthor = directSquadHandoffAuthor(actor, issue);
            candidate = agentCommentFallbackTriggers(actor, issue, parent, mentions, handoffAuthor, new ArrayList<>())
                    .stream()
                    .filter(c -> agent.equals(c.agent().id()) && nonLeaderReply(comment, c))
                    .findFirst().orElse(null);
        }
        if (candidate == null) {
            return false;
        }
        IssueTaskEnqueueRequest request = commentRequest(issue, comment, candidate);
        DispatchResult result = dispatch(request, nonLeaderReply(comment, candidate));
        if (!"blocked".equals(result.status())) {
            return true;
        }
        return "internal_error".equals(result.reasonCode()) && taskQueue.propagateUncoveredComment(request);
    }

    private ComputedPlan computeTriggers(
            TriggerActor actor,
            IssueRow issue,
            String content,
            CommentRow parent,
            UUID currentCommentId) {
        List<Mention> mentions = MentionParser.parse(content == null ? "" : content);
        SquadHandoffAuthor handoffAuthor = directSquadHandoffAuthor(actor, issue);
        List<SquadHandoffRecord> handoffRecords = new ArrayList<>();
        Map<UUID, TriggerCandidate> byAgentId = new LinkedHashMap<>();
        List<MentionTarget> explicitTargets = new ArrayList<>();
        Map<UUID, String> runtimeNotices = new LinkedHashMap<>();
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
                String blockReason = checkExplicitAgentBlock(actor, issue.workspaceId(), agent, "invocation_not_allowed", runtimeNotices);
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
                String blockReason = checkExplicitAgentBlock(actor, issue.workspaceId(), leader, "target_unavailable", runtimeNotices);
                if (blockReason != null) {
                    explicitTargets.add(new MentionTarget("squad", m.id(), null, "blocked", blockReason));
                    continue;
                }
                byAgentId.put(
                        leaderId,
                        new TriggerCandidate(leader, "mention_squad_leader", squadId, true));
                explicitTargets.add(new MentionTarget("squad", m.id(), leaderId, null, null));
            }
        }

        // @all is a notification. Only explicit agent and squad mentions schedule work.
        if (hasExplicitAgentOrSquad) {
            List<TriggerCandidate> resolved = new ArrayList<>(byAgentId.values());
            if (handoffAuthor != null) {
                resolved = applyDirectSquadHandoff(
                        actor, issue, handoffAuthor, resolved, explicitTargets, handoffRecords);
            }
            return new ComputedPlan(resolved, explicitTargets, runtimeNotices, handoffAuthor, handoffRecords);
        }
        if ("member".equals(actor.type())
                && mentions.stream().anyMatch(m -> "member".equals(m.type()) || "all".equals(m.type()))) {
            return new ComputedPlan(List.of(), explicitTargets, Map.of(), handoffAuthor, handoffRecords);
        }
        if (!"member".equals(actor.type())) {
            List<TriggerCandidate> agentFallback = agentCommentFallbackTriggers(
                    actor, issue, parent, mentions, handoffAuthor, handoffRecords);
            return new ComputedPlan(agentFallback, explicitTargets, Map.of(), handoffAuthor, handoffRecords);
        }
        return fallbackTriggers(actor, issue, parent, currentCommentId, explicitTargets);
    }

    private List<TriggerCandidate> agentCommentFallbackTriggers(
            TriggerActor actor,
            IssueRow issue,
            CommentRow parent,
            List<Mention> mentions,
            SquadHandoffAuthor handoffAuthor,
            List<SquadHandoffRecord> handoffRecords) {
        if ("member".equals(actor.type())) {
            return List.of();
        }
        UUID workspace = issue.workspaceId();
        if (actor.isAgent() && parent != null && "agent".equals(parent.authorType()) && parent.deletedAt() == null) {
            UUID historicalSquad = historicalLeaderSquadFromTask(parent.sourceTaskId(), parent.authorId());
            if (isGuestLeaderReply(actor, issue, parent, historicalSquad)) {
                UUID activeGuestSquad = resolveLeaderSquadFromTask(workspace, parent.sourceTaskId(), parent.authorId());
                if (activeGuestSquad == null) {
                    return List.of();
                }
                CandidateAgent guestLeader = loadCandidateAgent(workspace, parent.authorId());
                return isFallbackRunnable(actor, workspace, guestLeader)
                        ? List.of(new TriggerCandidate(guestLeader, "thread_parent", activeGuestSquad, false))
                        : List.of();
            }
        }
        boolean memberHandoff = handoffAuthor != null && !handoffAuthor.isLeader();
        if (memberHandoff) {
            UUID humanId = firstMemberMention(mentions);
            if (humanId != null) {
                handoffRecords.add(new SquadHandoffRecord("human", "member", humanId, 0, "", null));
                return List.of();
            }
        }
        TriggerCandidate assignedLeader = routeAssignedSquadLeaderFallback(actor, issue);
        if (assignedLeader != null) {
            if (memberHandoff) {
                handoffRecords.add(new SquadHandoffRecord(
                        "leader", "agent", assignedLeader.agent().id(), 0, "", assignedLeader.agent().id()));
            }
            return List.of(assignedLeader);
        }
        return List.of();
    }

    private TriggerCandidate routeAssignedSquadLeaderFallback(TriggerActor actor, IssueRow issue) {
        if (issue.triageState() != null || issue.assigneeId() == null || !"squad".equals(issue.assigneeType())) {
            return null;
        }
        UUID workspace = issue.workspaceId();
        UUID squad = issue.assigneeId();
        UUID agentId = squadLeader(workspace, squad);
        if (actor.isAgent() && actor.id().equals(agentId) && suppressLeader(issue.id(), agentId, squad)) {
            return null;
        }
        CandidateAgent agent = loadCandidateAgent(workspace, agentId);
        return isFallbackRunnable(actor, workspace, agent)
                ? new TriggerCandidate(agent, "issue_assignee", squad, false)
                : null;
    }

    private SquadHandoffAuthor directSquadHandoffAuthor(TriggerActor actor, IssueRow issue) {
        if (!actor.isAgent()
                || actor.sourceTaskId() == null
                || !"squad".equals(issue.assigneeType())
                || issue.assigneeId() == null) {
            return null;
        }
        record SquadContext(UUID id, UUID leaderId, String handoffMode, boolean archived) {}
        SquadContext squad = jdbc.sql("""
                SELECT id, leader_id, handoff_mode, (archived_at IS NOT NULL) AS archived
                FROM squad
                WHERE id = ? AND workspace_id = ?
                """)
                .params(issue.assigneeId(), issue.workspaceId())
                .query((rs, i) -> new SquadContext(
                        rs.getObject("id", UUID.class),
                        rs.getObject("leader_id", UUID.class),
                        rs.getString("handoff_mode"),
                        rs.getBoolean("archived")))
                .optional()
                .orElse(null);
        if (squad == null || squad.archived() || !"direct".equals(squad.handoffMode())) {
            return null;
        }
        record AuthorTask(UUID agentId, UUID issueId, boolean isLeaderTask, UUID squadId) {}
        AuthorTask task = jdbc.sql("""
                SELECT agent_id, issue_id, is_leader_task, squad_id
                FROM agent_task_queue
                WHERE id = ?
                """)
                .param(actor.sourceTaskId())
                .query((rs, i) -> new AuthorTask(
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getBoolean("is_leader_task"),
                        rs.getObject("squad_id", UUID.class)))
                .optional()
                .orElse(null);
        if (task == null
                || task.agentId() == null
                || !task.agentId().equals(actor.id())
                || !issue.id().equals(task.issueId())) {
            return null;
        }
        if (task.agentId().equals(squad.leaderId())) {
            if (!task.isLeaderTask() || !squad.id().equals(task.squadId())) {
                return null;
            }
            return new SquadHandoffAuthor(squad.id(), squad.leaderId(), task.agentId(), true);
        }
        if (task.isLeaderTask() || !isSquadAgentMember(squad.id(), squad.leaderId(), task.agentId())) {
            return null;
        }
        return new SquadHandoffAuthor(squad.id(), squad.leaderId(), task.agentId(), false);
    }

    private boolean isSquadAgentMember(UUID squadId, UUID leaderId, UUID agentId) {
        if (agentId == null || agentId.equals(leaderId)) {
            return false;
        }
        return Boolean.TRUE.equals(jdbc.sql(IS_SQUAD_MEMBER)
                .param("squad_id", squadId)
                .param("member_type", "agent")
                .param("member_id", agentId)
                .query(Boolean.class)
                .optional()
                .orElse(false));
    }

    private record HandoffHistoryRow(UUID actorId, String detailsJson) {}

    private List<HandoffHistoryRow> loadRecentSquadHandoffs(UUID issueId) {
        return jdbc.sql(LIST_RECENT_SQUAD_HANDOFFS)
                .param("issue_id", issueId)
                .param("row_limit", SQUAD_HANDOFF_HISTORY_LIMIT)
                .query((rs, i) -> new HandoffHistoryRow(
                        rs.getObject("actor_id", UUID.class),
                        rs.getString("details")))
                .list();
    }

    private List<TriggerCandidate> applyDirectSquadHandoff(
            TriggerActor actor,
            IssueRow issue,
            SquadHandoffAuthor author,
            List<TriggerCandidate> triggers,
            List<MentionTarget> targets,
            List<SquadHandoffRecord> handoffRecords) {
        if (author.isLeader()) {
            for (TriggerCandidate trigger : triggers) {
                if (isSquadAgentMember(author.squadId(), author.leaderId(), trigger.agent().id())) {
                    handoffRecords.add(new SquadHandoffRecord(
                            "dispatch", "agent", trigger.agent().id(), 0, "", trigger.agent().id()));
                }
            }
            return triggers;
        }

        List<HandoffHistoryRow> history = null;
        long memberHandoffsToday = -1L;
        String redirect = "";
        List<TriggerCandidate> kept = new ArrayList<>(triggers.size());

        for (TriggerCandidate trigger : triggers) {
            if (!"mention_agent".equals(trigger.source())
                    || trigger.agent().id().equals(author.agentId())
                    || !isSquadAgentMember(author.squadId(), author.leaderId(), trigger.agent().id())) {
                kept.add(trigger);
                continue;
            }
            if (history == null) {
                history = loadRecentSquadHandoffs(issue.id());
            }
            int round = squadHandoffRound(history, author.agentId(), trigger.agent().id());
            String reason = "";
            if (round > SQUAD_HANDOFF_ROUND_LIMIT) {
                reason = "round_limit";
            } else {
                if (memberHandoffsToday < 0L) {
                    memberHandoffsToday = jdbc.sql(COUNT_SQUAD_MEMBER_HANDOFFS_SINCE)
                            .param(
                                    "since",
                                    Instant.now().minus(Duration.ofHours(24)).atOffset(ZoneOffset.UTC),
                                    Types.TIMESTAMP_WITH_TIMEZONE)
                            .param("issue_id", issue.id())
                            .query(Long.class)
                            .optional()
                            .orElse(0L);
                }
                if (memberHandoffsToday >= SQUAD_HANDOFF_DAILY_LIMIT) {
                    reason = "daily_limit";
                }
            }
            if (reason.isEmpty()) {
                handoffRecords.add(new SquadHandoffRecord(
                        "member", "agent", trigger.agent().id(), round, "", trigger.agent().id()));
                kept.add(trigger);
                memberHandoffsToday++;
                continue;
            }
            if (redirect.isEmpty()) {
                redirect = reason;
            }
            UUID blockedAgentId = trigger.agent().id();
            for (int i = 0; i < targets.size(); i++) {
                MentionTarget t = targets.get(i);
                if (blockedAgentId.equals(t.execAgentId())) {
                    targets.set(i, new MentionTarget(
                            t.targetType(), t.targetId(), null, "blocked", "handed_to_leader"));
                }
            }
        }

        if (redirect.isEmpty()) {
            for (TriggerCandidate trigger : kept) {
                if ("mention_agent".equals(trigger.source()) && author.leaderId().equals(trigger.agent().id())) {
                    handoffRecords.add(new SquadHandoffRecord(
                            "leader", "agent", author.leaderId(), 0, "", author.leaderId()));
                    break;
                }
            }
            return kept;
        }

        for (TriggerCandidate trigger : kept) {
            if (author.leaderId().equals(trigger.agent().id())) {
                handoffRecords.add(new SquadHandoffRecord(
                        "leader", "agent", author.leaderId(), 0, redirect, author.leaderId()));
                return kept;
            }
        }

        TriggerCandidate leader = routeAssignedSquadLeaderFallback(actor, issue);
        if (leader != null) {
            kept.add(leader);
            handoffRecords.add(new SquadHandoffRecord(
                    "leader", "agent", author.leaderId(), 0, redirect, author.leaderId()));
        }
        return kept;
    }

    private int squadHandoffRound(List<HandoffHistoryRow> history, UUID from, UUID to) {
        int round = 1;
        String fromStr = from.toString();
        String toStr = to.toString();
        for (HandoffHistoryRow row : history) {
            if (row.detailsJson() == null) {
                break;
            }
            try {
                JsonNode details = json.readTree(row.detailsJson());
                if (!"member".equals(details.path("kind").asText(""))) {
                    break;
                }
                String rowFrom = row.actorId() == null ? "" : row.actorId().toString();
                String rowTo = details.path("to_id").asText("");
                if (fromStr.equals(rowFrom) && toStr.equals(rowTo)) {
                    round++;
                } else if (!toStr.equals(rowFrom) || !fromStr.equals(rowTo)) {
                    return round;
                }
            } catch (Exception e) {
                break;
            }
        }
        return round;
    }

    private void recordSquadHandoffs(
            IssueRow issue,
            CommentRow comment,
            SquadHandoffAuthor author,
            List<SquadHandoffRecord> records,
            Map<UUID, DispatchResult> enqueued) {
        if (author == null || records == null || records.isEmpty()) {
            return;
        }
        List<HandoffHistoryRow> history;
        try {
            history = loadRecentSquadHandoffs(issue.id());
        } catch (DataAccessException e) {
            return;
        }
        String commentId = comment.id().toString();
        for (HandoffHistoryRow row : history) {
            if (row.detailsJson() == null) {
                continue;
            }
            try {
                JsonNode d = json.readTree(row.detailsJson());
                if (commentId.equals(d.path("comment_id").asText(""))) {
                    return;
                }
            } catch (Exception ignored) {
            }
        }
        for (SquadHandoffRecord rec : records) {
            if (rec.agentId() != null) {
                DispatchResult res = enqueued.get(rec.agentId());
                if (res == null || "blocked".equals(res.status())) {
                    continue;
                }
            }
            Map<String, String> details = new LinkedHashMap<>();
            details.put("squad_id", author.squadId().toString());
            details.put("comment_id", commentId);
            details.put("kind", rec.kind());
            details.put("to_type", rec.toType());
            details.put("to_id", rec.toId().toString());
            if (rec.round() > 1) {
                details.put("round", Integer.toString(rec.round()));
            }
            if (rec.reason() != null && !rec.reason().isEmpty()) {
                details.put("reason", rec.reason());
            }
            actors.recordActivity(
                    issue.workspaceId(), issue.id(), "agent", author.agentId(), SQUAD_HANDOFF_ACTION, details);
        }
    }

    private static UUID firstMemberMention(List<Mention> mentions) {
        for (Mention m : mentions) {
            if (!"member".equals(m.type())) {
                continue;
            }
            UUID parsed = ReadContext.parseId(m.id());
            if (parsed != null) {
                return parsed;
            }
        }
        return null;
    }

    private static boolean commentMentionsAllRefused(
            List<MentionTarget> targets,
            List<CommentTriggerOutcome> outcomes,
            Map<UUID, DispatchResult> enqueued) {
        if (targets.isEmpty() || outcomes.size() != targets.size()) {
            return false;
        }
        for (DispatchResult res : enqueued.values()) {
            if (!"blocked".equals(res.status())) {
                return false;
            }
        }
        for (CommentTriggerOutcome outcome : outcomes) {
            if (!"blocked".equals(outcome.status())) {
                return false;
            }
        }
        return true;
    }

    private ComputedPlan fallbackTriggers(
            TriggerActor actor, IssueRow issue, CommentRow parent, UUID currentCommentId,
            List<MentionTarget> explicitTargets) {
        UUID workspace = issue.workspaceId();
        var none = new ComputedPlan(List.of(), explicitTargets);
        if (parent != null && "agent".equals(parent.authorType()) && parent.deletedAt() == null) {
            UUID squad = resolveLeaderSquadFromTask(workspace, parent.sourceTaskId(), parent.authorId());
            if (!actor.isAgent() || isGuestLeaderReply(actor, issue, parent, squad)) {
                CandidateAgent agent = loadCandidateAgent(workspace, parent.authorId());
                return isFallbackRunnable(actor, workspace, agent)
                        ? new ComputedPlan(List.of(new TriggerCandidate(agent, "thread_parent", squad, false)), explicitTargets)
                        : none;
            }
        }
        if ("member".equals(actor.type()) && parent != null) {
            CommentRow root = findThreadRootRow(workspace, issue.id(), parent);
            if (root != null && "member".equals(root.authorType())) {
                return new ComputedPlan(conversationOwners(actor, issue, root, currentCommentId), explicitTargets);
            }
            if ("member".equals(parent.authorType()) || parent.deletedAt() != null) {
                return none;
            }
        }
        if (issue.triageState() != null || issue.assigneeId() == null) {
            return none;
        }
        UUID squad = null;
        UUID agentId = issue.assigneeId();
        if ("squad".equals(issue.assigneeType())) {
            squad = issue.assigneeId();
            agentId = squadLeader(workspace, squad);
            if (actor.isAgent() && actor.id().equals(agentId) && suppressLeader(issue.id(), agentId, squad)) {
                return none;
            }
        } else if (actor.isAgent() || !"agent".equals(issue.assigneeType())) {
            return none;
        }
        CandidateAgent agent = loadCandidateAgent(workspace, agentId);
        return isFallbackRunnable(actor, workspace, agent)
                ? new ComputedPlan(List.of(new TriggerCandidate(agent, "issue_assignee", squad, false)), explicitTargets)
                : none;
    }

    private boolean isGuestLeaderReply(TriggerActor actor, IssueRow issue, CommentRow parent, UUID squad) {
        if (squad == null || actor.sourceTaskId() == null
                || ("squad".equals(issue.assigneeType()) && squad.equals(issue.assigneeId()))) {
            return false;
        }
        return jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM agent_task_queue
                    WHERE id = :task AND agent_id = :author AND issue_id = :issue AND NOT is_leader_task
                      AND (trigger_comment_id = :parent OR :parent = ANY(coalesced_comment_ids))
                )
                """).param("task", actor.sourceTaskId()).param("author", actor.id())
                .param("issue", issue.id()).param("parent", parent.id()).query(Boolean.class).single();
    }

    private boolean suppressLeader(UUID issue, UUID agent, UUID squad) {
        return jdbc.sql(LATEST_ROLE).param("issue_id", issue).param("agent_id", agent)
                .query((rs, i) -> rs.getBoolean("is_leader_task") || !squad.equals(rs.getObject("squad_id", UUID.class)))
                .optional().orElse(false);
    }

    private UUID squadLeader(UUID workspace, UUID squad) {
        if (squad == null) return null;
        return jdbc.sql("SELECT leader_id FROM squad WHERE id = ? AND workspace_id = ? AND archived_at IS NULL")
                .params(squad, workspace).query(UUID.class).optional().orElse(null);
    }

    private List<TriggerCandidate> conversationOwners(
            TriggerActor actor, IssueRow issue, CommentRow root, UUID editing) {
        UUID workspace = issue.workspaceId();
        for (Mention mention : MentionParser.parse(root.content())) {
            if (!"agent".equals(mention.type()) && !"squad".equals(mention.type())) {
                continue;
            }
            UUID target = ReadContext.parseId(mention.id());
            UUID squad = "squad".equals(mention.type()) ? target : null;
            UUID agentId = squad == null ? target : squadLeader(workspace, squad);
            CandidateAgent agent = loadCandidateAgent(workspace, agentId);
            return isFallbackRunnable(actor, workspace, agent)
                    ? List.of(new TriggerCandidate(agent, "conversation_continuation", squad, false))
                    : List.of();
        }
        if (root.id().equals(editing)) {
            return List.of();
        }
        // The shared query includes delivered supplements and excludes wakeup-only ancestry.
        record Owner(UUID agent, UUID squad) {}
        var owners = jdbc.sql(CONVERSATION_OWNERS).param("issue_id", issue.id()).param("trigger_comment_id", root.id())
                .query((rs, i) -> new Owner(rs.getObject("agent_id", UUID.class), rs.getObject("squad_id", UUID.class)))
                .list();
        var result = new ArrayList<TriggerCandidate>();
        for (Owner owner : owners) {
            CandidateAgent agent = loadCandidateAgent(workspace, owner.agent());
            if (isFallbackRunnable(actor, workspace, agent)) {
                UUID squad = squadLeader(workspace, owner.squad()) != null ? owner.squad() : null;
                result.add(new TriggerCandidate(agent, "conversation_continuation", squad, false));
            }
        }
        return result;
    }

    private boolean isSelfMentionOnSameIssue(TriggerActor actor, UUID issueId) {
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

    private UUID historicalLeaderSquadFromTask(UUID sourceTaskId, UUID authorId) {
        if (sourceTaskId == null || authorId == null) {
            return null;
        }
        return jdbc.sql("""
                SELECT squad_id
                FROM agent_task_queue
                WHERE id = ? AND is_leader_task = TRUE AND squad_id IS NOT NULL AND agent_id = ?
                """)
                .params(sourceTaskId, authorId)
                .query(UUID.class)
                .optional()
                .orElse(null);
    }

    private UUID resolveLeaderSquadFromTask(UUID workspaceId, UUID sourceTaskId, UUID agentId) {
        if (sourceTaskId == null) {
            return null;
        }
        return jdbc.sql("""
                SELECT s.id
                FROM agent_task_queue t
                JOIN squad s ON s.id = t.squad_id AND s.workspace_id = ?
                WHERE t.id = ? AND t.is_leader_task = TRUE AND s.archived_at IS NULL AND s.leader_id = ? AND t.agent_id = s.leader_id
                """)
                .params(workspaceId, sourceTaskId, agentId)
                .query(UUID.class)
                .optional()
                .orElse(null);
    }

    private boolean canInvoke(TriggerActor actor, UUID workspace, UUID agent) {
        return actor.originator().allowed()
                && actors.invokableAgentIdsForUser(workspace, actor.originator().userId(), List.of(agent)).contains(agent);
    }

    private String checkExplicitAgentBlock(
            TriggerActor actor, UUID workspace, CandidateAgent agent, String missingReason,
            Map<UUID, String> runtimeNotices) {
        if (agent == null) {
            return missingReason;
        }
        if (agent.archived()) {
            return "target_unavailable";
        }
        if (!canInvoke(actor, workspace, agent.id())) {
            return "invocation_not_allowed";
        }
        var verdict = readiness.evaluate(workspace, agent.ownerId(), agent.runtimeId());
        if (!verdict.blocked()) return null;
        String notice = TriggerNotices.runtimeNotice(agent.name(), verdict);
        if (notice != null) runtimeNotices.putIfAbsent(agent.id(), notice);
        return verdict.reasonCode();
    }

    private boolean isFallbackRunnable(TriggerActor actor, UUID workspace, CandidateAgent agent) {
        return agent != null
                && !agent.archived()
                && agent.runtimeId() != null
                && canInvoke(actor, workspace, agent.id());
    }

    private CandidateAgent loadCandidateAgent(UUID workspaceId, UUID agentId) {
        if (agentId == null) {
            return null;
        }
        try {
            return jdbc.sql("""
                    SELECT a.id, a.name, a.avatar_url, a.runtime_id,
                           a.owner_id, (a.archived_at IS NOT NULL) AS archived
                    FROM agent a
                    WHERE a.id = ? AND a.workspace_id = ? AND a.kind = 'user'
                    """)
                    .params(agentId, workspaceId)
                    .query((rs, i) -> new CandidateAgent(
                            rs.getObject("id", UUID.class),
                            rs.getString("name"),
                            rs.getString("avatar_url"),
                            rs.getObject("runtime_id", UUID.class),
                            rs.getObject("owner_id", UUID.class),
                            rs.getBoolean("archived")))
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
