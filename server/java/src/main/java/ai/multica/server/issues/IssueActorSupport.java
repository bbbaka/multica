package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.events.DomainEventListeners;
import ai.multica.server.events.MentionParser;
import ai.multica.server.events.MentionParser.Mention;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskCancellationActor;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Types;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Resolves caller actor identity, invocation/runtime permissions, guest mention guards, issue
 * deletion authorization, and post-commit domain event / activity / inbox / autopilot effects.
 */
@Service
class IssueActorSupport {
    private static final Logger LOG = LoggerFactory.getLogger(IssueActorSupport.class);

    private static final String CALLER_TASK =
            SqlcQueries.load("agent.sql").statement("GetAgentTaskInWorkspace", "task", "workspace");
    private static final String TARGETS_BY_AGENTS =
            SqlcQueries.load("agent_invocation_target.sql").statement("ListAgentInvocationTargetsByAgentIDs");
    private static final String CREATE_ACTIVITY = SqlcQueries.load("activity.sql")
            .statement("CreateActivity", "workspace_id", "issue_id", "actor_type", "actor_id", "action", "details");
    private static final String GET_PREFS = SqlcQueries.load("notification_preference.sql")
            .statement("GetNotificationPreference", "workspace_id", "user_id");
    private static final String ARCHIVE_INBOX = SqlcQueries.load("inbox.sql")
            .statement("ArchiveInboxByIssue", "workspace_id", "recipient_type", "recipient_id", "issue_id");
    private static final String GET_AUTOPILOT_RUN_BY_ISSUE =
            SqlcQueries.load("autopilot.sql").statement("GetAutopilotRunByIssue", "issue_id");
    private static final String FAIL_AUTOPILOT_RUNS_BY_ISSUE =
            SqlcQueries.load("autopilot.sql").statement("FailAutopilotRunsByIssue", "issue_id");

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;
    private final DomainEventListeners domainListeners;
    private final boolean domainListenerBeanActive;

    @Autowired
    IssueActorSupport(
            JdbcClient jdbc,
            ObjectMapper json,
            ApplicationEventPublisher events,
            PlatformTransactionManager transactionManager,
            @Autowired(required = false) DomainEventListeners activeDomainListeners) {
        this.jdbc = jdbc;
        this.json = json;
        this.events = events;
        this.domainListenerBeanActive = activeDomainListeners != null;
        this.domainListeners = activeDomainListeners != null
                ? activeDomainListeners
                : new DomainEventListeners(jdbc, transactionManager, events, json);
    }

    record Actor(
            String type,
            UUID id,
            UUID userId,
            UUID workspaceId,
            String role,
            UUID sourceTaskId,
            String actorSource,
            String actorSourceLabel,
            TaskActor taskActor) {

        boolean isGuest() {
            return "guest".equals(role);
        }

        boolean isAdminOrOwner() {
            return "owner".equals(role) || "admin".equals(role);
        }

        boolean isAgent() {
            return "agent".equals(type);
        }
    }

    record InvokeOriginator(boolean allowed, UUID userId) {}

    Actor resolveActor(HttpServletRequest request, ReadContext ctx) {
        TaskActor task = TaskActor.from(request);
        if (task != null) {
            return new Actor(
                    "agent",
                    task.agentId(),
                    ctx.userId(),
                    ctx.workspaceId(),
                    ctx.role(),
                    task.taskId(),
                    null,
                    null,
                    task);
        }
        String actorSource = null;
        String actorSourceLabel = null;
        if (request.getAttribute(Authentication.MCP_AUTH) instanceof Authentication.McpPrincipal mcp) {
            actorSource = "mcp";
            actorSourceLabel = mcp.name();
        }
        return new Actor(
                "member",
                ctx.userId(),
                ctx.userId(),
                ctx.workspaceId(),
                ctx.role(),
                null,
                actorSource,
                actorSourceLabel,
                null);
    }

    TaskCancellationActor toCancellationActor(Actor actor) {
        String name = actorDisplayName(actor.workspaceId(), actor.type(), actor.id());
        return new TaskCancellationActor(actor.type(), actor.id(), name);
    }

    String actorDisplayName(UUID workspaceId, String type, UUID id) {
        if (id == null) {
            return "";
        }
        try {
            return switch (type) {
                case "agent" -> jdbc.sql("SELECT name FROM agent WHERE workspace_id = ? AND id = ?")
                        .params(workspaceId, id)
                        .query(String.class)
                        .optional()
                        .orElse("");
                case "squad" -> jdbc.sql("SELECT name FROM squad WHERE workspace_id = ? AND id = ?")
                        .params(workspaceId, id)
                        .query(String.class)
                        .optional()
                        .orElse("");
                case "member" -> jdbc.sql("SELECT COALESCE(NULLIF(name, ''), email) FROM \"user\" WHERE id = ?")
                        .param(id)
                        .query(String.class)
                        .optional()
                        .orElse("");
                default -> "";
            };
        } catch (DataAccessException e) {
            return "";
        }
    }

    InvokeOriginator invokeOriginator(HttpServletRequest request, ReadContext ctx) {
        if ("guest".equals(ctx.role())) {
            return new InvokeOriginator(false, null);
        }
        TaskActor task = TaskActor.from(request);
        if (task == null) {
            if (ctx.userId() == null) {
                return new InvokeOriginator(false, null);
            }
            return new InvokeOriginator(isActiveNonGuestMember(ctx.workspaceId(), ctx.userId()), ctx.userId());
        }
        if (!ctx.workspaceId().equals(task.workspaceId())) {
            return new InvokeOriginator(false, null);
        }
        record Caller(UUID agentId, String status, UUID originatorUserId) {}
        Caller source = jdbc.sql(CALLER_TASK)
                .param("task", task.taskId())
                .param("workspace", ctx.workspaceId())
                .query((rs, i) -> new Caller(
                        rs.getObject("agent_id", UUID.class),
                        rs.getString("status"),
                        rs.getObject("originator_user_id", UUID.class)))
                .optional()
                .orElse(null);
        if (source == null || !source.agentId().equals(task.agentId())) {
            return new InvokeOriginator(false, null);
        }
        if ("completed".equals(source.status())
                || "failed".equals(source.status())
                || "cancelled".equals(source.status())) {
            return new InvokeOriginator(false, null);
        }
        if (source.originatorUserId() != null) {
            if (!isActiveNonGuestMember(ctx.workspaceId(), source.originatorUserId())) {
                return new InvokeOriginator(false, null);
            }
            return new InvokeOriginator(true, source.originatorUserId());
        }
        // Unattributed agent runs can still invoke workspace-wide public agents.
        return new InvokeOriginator(true, null);
    }

    boolean isActiveNonGuestMember(UUID workspaceId, UUID userId) {
        if (workspaceId == null || userId == null) {
            return false;
        }
        return Boolean.TRUE.equals(jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM member
                    WHERE workspace_id = ? AND user_id = ? AND role IN ('owner', 'admin', 'member')
                )
                """)
                .params(workspaceId, userId)
                .query(Boolean.class)
                .single());
    }

    boolean canInvokeAgent(HttpServletRequest request, ReadContext ctx, UUID agentId) {
        if (agentId == null) {
            return false;
        }
        return invokableAgentIds(request, ctx, List.of(agentId)).contains(agentId);
    }

    Set<UUID> invokableAgentIds(HttpServletRequest request, ReadContext ctx, Collection<UUID> candidateIds) {
        if (candidateIds == null || candidateIds.isEmpty()) {
            return Set.of();
        }
        InvokeOriginator originator = invokeOriginator(request, ctx);
        if (!originator.allowed()) {
            return Set.of();
        }
        return invokableAgentIdsForUser(ctx.workspaceId(), originator.userId(), candidateIds);
    }

    Set<UUID> invokableAgentIdsForUser(UUID workspaceId, UUID userId, Collection<UUID> candidateIds) {
        if (candidateIds == null || candidateIds.isEmpty()) {
            return Set.of();
        }
        record AgentPerm(UUID id, UUID ownerId, String permissionMode) {}
        List<AgentPerm> agents = jdbc.sql("""
                SELECT id, owner_id, permission_mode
                FROM agent
                WHERE workspace_id = ? AND kind = 'user' AND archived_at IS NULL AND id = ANY(?::uuid[])
                """)
                .params(workspaceId, new SqlArrayValue("uuid", candidateIds.toArray()))
                .query((rs, i) -> new AgentPerm(
                        rs.getObject("id", UUID.class),
                        rs.getObject("owner_id", UUID.class),
                        rs.getString("permission_mode")))
                .list();
        Set<UUID> allowed = new HashSet<>();
        Set<UUID> shared = new HashSet<>();
        for (AgentPerm agent : agents) {
            if (userId != null && userId.equals(agent.ownerId())) {
                allowed.add(agent.id());
            } else if ("everyone".equals(agent.permissionMode())) {
                allowed.add(agent.id());
            } else if ("public_to".equals(agent.permissionMode())) {
                shared.add(agent.id());
            }
        }
        if (!shared.isEmpty()) {
            record Target(UUID agentId, String targetType, UUID targetId) {}
            List<Target> targets = jdbc.sql(TARGETS_BY_AGENTS)
                    .param("agent_ids", new SqlArrayValue("uuid", shared.toArray()))
                    .query((rs, i) -> new Target(
                            rs.getObject("agent_id", UUID.class),
                            rs.getString("target_type"),
                            rs.getObject("target_id", UUID.class)))
                    .list();
            for (Target target : targets) {
                if ("workspace".equals(target.targetType())
                        || (userId != null
                                && "member".equals(target.targetType())
                                && userId.equals(target.targetId()))) {
                    allowed.add(target.agentId());
                }
            }
        }
        return allowed;
    }

    boolean canInvokeSquad(HttpServletRequest request, ReadContext ctx, UUID squadId) {
        if (squadId == null) {
            return false;
        }
        UUID leaderId = jdbc.sql("""
                SELECT s.leader_id
                FROM squad s
                WHERE s.id = ? AND s.workspace_id = ? AND s.archived_at IS NULL
                """)
                .params(squadId, ctx.workspaceId())
                .query(UUID.class)
                .optional()
                .orElse(null);
        return leaderId != null && canInvokeAgent(request, ctx, leaderId);
    }

    record RuntimeAccessCheck(UUID runtimeId, String status, boolean allowed, String blockReasonCode, String blockError) {}

    RuntimeAccessCheck checkRuntimeForQuickCreate(HttpServletRequest request, ReadContext ctx, UUID runtimeId) {
        if (runtimeId == null) {
            return new RuntimeAccessCheck(null, null, false, "agent_runtime_required", "agent_runtime_id is required");
        }
        InvokeOriginator originator = invokeOriginator(request, ctx);
        if (!originator.allowed() || originator.userId() == null) {
            return new RuntimeAccessCheck(
                    runtimeId, null, false, "runtime_access_denied", "you do not have permission to use this runtime");
        }
        record RuntimeRow(
                UUID id,
                UUID ownerId,
                String visibility,
                String status,
                UUID profileId,
                boolean sharedWithCaller) {}
        RuntimeRow row = jdbc.sql("""
                SELECT id, owner_id, visibility, status, profile_id, (?::uuid = ANY(shared_with)) AS shared_with_caller
                FROM agent_runtime
                WHERE id = ? AND workspace_id = ?
                """)
                .params(originator.userId(), runtimeId, ctx.workspaceId())
                .query((rs, i) -> new RuntimeRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("owner_id", UUID.class),
                        rs.getString("visibility"),
                        rs.getString("status"),
                        rs.getObject("profile_id", UUID.class),
                        rs.getBoolean("shared_with_caller")))
                .optional()
                .orElse(null);
        if (row == null) {
            return new RuntimeAccessCheck(runtimeId, null, false, "target_unavailable", "agent runtime not found");
        }
        boolean canUse = originator.userId().equals(row.ownerId())
                || "public".equals(row.visibility())
                || ("private".equals(row.visibility()) && row.sharedWithCaller());
        if (!canUse) {
            return new RuntimeAccessCheck(
                    runtimeId,
                    row.status(),
                    false,
                    "runtime_access_denied",
                    "you do not have permission to use this runtime");
        }
        if (row.profileId() != null) {
            Boolean profileExists = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM custom_runtime_profile
                        WHERE id = ? AND workspace_id = ?
                    )
                    """)
                    .params(row.profileId(), ctx.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(profileExists)) {
                return new RuntimeAccessCheck(
                        runtimeId, row.status(), false, "runtime_profile_missing", "custom runtime profile is missing");
            }
        }
        if ("offline".equals(row.status())) {
            return new RuntimeAccessCheck(runtimeId, row.status(), false, "runtime_offline", "agent runtime is offline");
        }
        if (!"online".equals(row.status())) {
            return new RuntimeAccessCheck(
                    runtimeId, row.status(), false, "runtime_unusable", "agent runtime is not available");
        }
        return new RuntimeAccessCheck(runtimeId, row.status(), true, null, null);
    }

    void refuseGuestMention(Actor actor, String content) {
        if (!actor.isGuest() || content == null || content.isEmpty()) {
            return;
        }
        for (Mention mention : MentionParser.parse(content)) {
            if ("agent".equals(mention.type()) || "squad".equals(mention.type()) || "all".equals(mention.type())) {
                throw IssueApiException.forbidden("guests cannot mention agents, squads, or @all");
            }
        }
    }

    void requireIssueDeletion(Actor actor, String issueCreatorType, UUID issueCreatorId) {
        if (actor.isAdminOrOwner()) {
            return;
        }
        if ("member".equals(actor.type())
                && "member".equals(issueCreatorType)
                && actor.userId() != null
                && actor.userId().equals(issueCreatorId)) {
            return;
        }
        throw IssueApiException.forbidden("only the issue creator or a workspace admin can delete this issue");
    }

    /**
     * Publishes a workspace event post-commit and ensures domain side effects (subscribers,
     * activity log, inbox notifications, unread markers) execute even when the conditional
     * {@code DomainEventListeners} bean is disabled in standalone tests.
     */
    void publishDomainEvent(WorkspaceEvent event) {
        WorkspaceEvent.publish(events, event);
        if (!domainListenerBeanActive) {
            runPostCommit(() -> {
                domainListeners.handleSubscribers(event);
                domainListeners.handleActivity(event);
                domainListeners.handleNotifications(event);
                domainListeners.handleIssueUnread(event);
            });
        }
    }

    void publishRealtimeOnly(WorkspaceEvent event) {
        WorkspaceEvent.publish(events, event);
    }

    void publishTaskSupplementChange(UUID workspaceId, UUID commentId) {
        events.publishEvent(new TaskSupplementChanged(workspaceId, commentId));
    }

    void recordActivity(UUID workspaceId, UUID issueId, String actorType, UUID actorId, String action, Map<String, ?> details) {
        runPostCommit(() -> {
            try {
                Map<String, ?> safeDetails = details == null ? Map.of() : details;
                String rawDetails = json.writeValueAsString(safeDetails);
                UUID activityId = UuidV7.next();
                WorkspaceEvent activityEvent = jdbc.sql(CREATE_ACTIVITY)
                        .param("id", activityId)
                        .param("workspace_id", workspaceId)
                        .param("issue_id", issueId)
                        .param("actor_type", actorType)
                        .param("actor_id", actorId, Types.OTHER)
                        .param("action", action)
                        .param("details", rawDetails, Types.OTHER)
                        .query((rs, i) -> {
                            Map<String, Object> entry = new LinkedHashMap<>();
                            entry.put("id", rs.getObject("id", UUID.class).toString());
                            entry.put("type", "activity");
                            entry.put("actor_type", actorType);
                            entry.put("actor_id", actorId == null ? null : actorId.toString());
                            entry.put("action", action);
                            entry.put("details", safeDetails);
                            entry.put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")));
                            return new WorkspaceEvent(
                                    "activity:created",
                                    workspaceId,
                                    actorType,
                                    actorId,
                                    Map.of("issue_id", issueId.toString(), "entry", entry),
                                    null);
                        })
                        .single();
                events.publishEvent(activityEvent);
            } catch (DataAccessException | JsonProcessingException e) {
                LOG.warn("Failed to record issue activity for action={}: {}", action, e.getMessage());
            }
        });
    }

    void maybeAutoArchiveActorInboxOnAgentTrigger(UUID workspaceId, UUID issueId, Actor actor) {
        if (!"member".equals(actor.type()) || actor.userId() == null) {
            return;
        }
        runPostCommit(() -> {
            try {
                String pref = notificationPreference(workspaceId, actor.userId(), "auto_archive_on_status_change");
                if ("none".equals(pref)) {
                    return;
                }
                int archived = jdbc.sql(ARCHIVE_INBOX)
                        .param("workspace_id", workspaceId)
                        .param("recipient_type", "member")
                        .param("recipient_id", actor.userId())
                        .param("issue_id", issueId)
                        .update();
                if (archived > 0) {
                    events.publishEvent(new WorkspaceEvent(
                            "inbox:batch-archived",
                            workspaceId,
                            "",
                            null,
                            Map.of(
                                    "recipient_id", actor.userId().toString(),
                                    "count", archived,
                                    "issue_id", issueId.toString(),
                                    "reason", "actor_acted"),
                            actor.userId()));
                }
            } catch (DataAccessException e) {
                LOG.warn("Failed to auto-archive inbox on agent trigger: {}", e.getMessage());
            }
        });
    }

    private String notificationPreference(UUID workspaceId, UUID userId, String key) {
        try {
            String raw = jdbc.sql(GET_PREFS)
                    .param("workspace_id", workspaceId)
                    .param("user_id", userId)
                    .query((rs, i) -> rs.getString("preferences"))
                    .optional()
                    .orElse("{}");
            JsonNode node = json.readTree(raw);
            return node.isObject() ? node.path(key).asText("") : "";
        } catch (DataAccessException | JsonProcessingException e) {
            return "";
        }
    }

    void failAutopilotRunsBeforeIssueDelete(UUID workspaceId, UUID issueId) {
        try {
            List<Map<String, Object>> failedRuns = jdbc.sql(FAIL_AUTOPILOT_RUNS_BY_ISSUE)
                    .param("issue_id", issueId)
                    .query((rs, i) -> {
                        Map<String, Object> run = new LinkedHashMap<>();
                        run.put("id", rs.getObject("id", UUID.class).toString());
                        run.put("autopilot_id", rs.getObject("autopilot_id", UUID.class).toString());
                        run.put("status", rs.getString("status"));
                        run.put("failure_reason", rs.getString("failure_reason"));
                        return run;
                    })
                    .list();
            if (!failedRuns.isEmpty()) {
                runPostCommit(() -> {
                    for (Map<String, Object> run : failedRuns) {
                        events.publishEvent(new WorkspaceEvent(
                                "autopilot:run_failed",
                                workspaceId,
                                "system",
                                null,
                                Map.of("run", run, "autopilot_id", run.get("autopilot_id")),
                                null));
                    }
                });
            }
        } catch (DataAccessException e) {
            LOG.warn("Failed to fail autopilot runs for deleted issue {}: {}", issueId, e.getMessage());
        }
    }

    void settleAutopilotRunForTerminalIssueStatus(UUID workspaceId, UUID issueId, String statusCategory) {
        if (!"done".equals(statusCategory) && !"cancelled".equals(statusCategory)) {
            return;
        }
        runPostCommit(() -> {
            try {
                record ActiveRun(UUID id, UUID autopilotId) {}
                ActiveRun active = jdbc.sql(GET_AUTOPILOT_RUN_BY_ISSUE)
                        .param("issue_id", issueId)
                        .query((rs, i) -> new ActiveRun(
                                rs.getObject("id", UUID.class),
                                rs.getObject("autopilot_id", UUID.class)))
                        .optional()
                        .orElse(null);
                if (active == null) {
                    return;
                }
                if ("done".equals(statusCategory)) {
                    jdbc.sql("""
                            UPDATE autopilot_run
                            SET status = 'completed', completed_at = now()
                            WHERE id = ? AND status IN ('issue_created', 'running')
                            """)
                            .param(active.id())
                            .update();
                    events.publishEvent(new WorkspaceEvent(
                            "autopilot:run_completed",
                            workspaceId,
                            "system",
                            null,
                            Map.of("autopilot_id", active.autopilotId().toString(), "run_id", active.id().toString()),
                            null));
                } else {
                    jdbc.sql("""
                            UPDATE autopilot_run
                            SET status = 'failed', completed_at = now(), failure_reason = 'linked issue was cancelled'
                            WHERE id = ? AND status IN ('issue_created', 'running')
                            """)
                            .param(active.id())
                            .update();
                    events.publishEvent(new WorkspaceEvent(
                            "autopilot:run_failed",
                            workspaceId,
                            "system",
                            null,
                            Map.of("autopilot_id", active.autopilotId().toString(), "run_id", active.id().toString()),
                            null));
                }
            } catch (DataAccessException e) {
                LOG.warn("Failed to settle autopilot run on issue {} status {}: {}", issueId, statusCategory, e.getMessage());
            }
        });
    }

    void settleAutopilotRunOnTaskCancelled(UUID workspaceId, UUID autopilotRunId) {
        if (autopilotRunId == null || workspaceId == null) {
            return;
        }
        runPostCommit(() -> {
            try {
                UUID autopilotId = jdbc.sql("""
                        UPDATE autopilot_run
                        SET status = 'cancelled', completed_at = now(), failure_reason = 'cancelled by user'
                        WHERE id = ? AND status IN ('pending', 'issue_created', 'running')
                        RETURNING autopilot_id
                        """)
                        .param(autopilotRunId)
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
                if (autopilotId != null) {
                    events.publishEvent(new WorkspaceEvent(
                            "autopilot:run_failed",
                            workspaceId,
                            "system",
                            null,
                            Map.of("autopilot_id", autopilotId.toString(), "run_id", autopilotRunId.toString()),
                            null));
                }
            } catch (DataAccessException e) {
                LOG.warn("Failed to settle autopilot run {} after task cancel: {}", autopilotRunId, e.getMessage());
            }
        });
    }

    static void runPostCommit(Runnable action) {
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
}
