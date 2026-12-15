package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueActorSupport.InvokeOriginator;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskQueueException;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements issue wakeup rules (event, at, every, cron, conditions, check-in, trigger, runs,
 * workspace summaries & paused banner), system wakeups ({@code child_done} workspace defaults &
 * per-issue rules), closed-issue wakeup stopping, and post-commit child-event processing.
 */
@Service
class IssueWakeupSupport {
    static final String SYSTEM_RULE_CHILD_DONE = "child_done";
    static final String CHILD_DONE_DEFAULT_INSTRUCTION =
            "Every sub-issue in scope is now closed. Review their outcomes and either advance this parent issue or close it.";

    private static final int INSTRUCTION_MAX_CHARS = 8_192;
    private static final int NOTE_MAX_CHARS = 2_000;
    private static final long MIN_INTERVAL_SECONDS = 60L;
    private static final long MAX_INTERVAL_SECONDS = 30L * 86_400L;
    private static final long MIN_EXPIRY_SECONDS = 60L;
    private static final long MAX_EXPIRY_SECONDS = 90L * 86_400L;
    private static final int MAX_FIRES_CAP = 500;

    private static final Set<String> VALID_WAKEUP_EVENTS = Set.of(
            "comment.created",
            "comment.updated",
            "comment.resolved",
            "issue.status_changed",
            "issue.assigned",
            "issue.updated",
            "sub_issue.created",
            "sub_issue.completed",
            "pull_request.opened",
            "pull_request.updated",
            "pull_request.merged",
            "pull_request.closed",
            "task.completed",
            "task.failed",
            "task.cancelled");

    private static final JsonMapper STRICT_DISALLOW_UNKNOWN = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private static final SqlcQueries WAKEUP_SQL = SqlcQueries.load("wakeup.sql");
    private static final SqlcQueries WORKSPACE_WAKEUP_SQL = SqlcQueries.load("workspace_wakeup.sql");
    private static final SqlcQueries SYSTEM_WAKEUP_SQL = SqlcQueries.load("system_wakeup.sql");

    private static final String LIST_WORKSPACE_WAKEUPS = WORKSPACE_WAKEUP_SQL.statement("ListWorkspaceWakeups");
    private static final String LIST_ISSUE_WAKEUPS = WAKEUP_SQL.statement("ListIssueWakeups");
    private static final String LIST_WAKEUP_SUMMARY_ROWS = WAKEUP_SQL.statement("ListWorkspaceWakeupSummaryRows");
    private static final String LIST_PAUSED_WAKEUPS = WAKEUP_SQL.statement("ListPausedWakeupIssues");
    private static final String GET_ISSUE_WAKEUP = WAKEUP_SQL.statement("GetIssueWakeup");
    private static final String LOCK_ISSUE_WAKEUP = WAKEUP_SQL.statement("LockIssueWakeup");
    private static final String LOCK_WAKEUP_ISSUE = WAKEUP_SQL.statement("LockWakeupIssue");
    private static final String LOCK_WAKEUP_SOURCE_TASK = WAKEUP_SQL.statement("LockWakeupSourceTask");
    private static final String CREATE_ISSUE_WAKEUP = WAKEUP_SQL.statement("CreateIssueWakeup");
    private static final String CANCEL_UNSTARTED_WAKEUP_TASKS = WAKEUP_SQL.statement("CancelUnstartedWakeupTasks");
    private static final String DISABLE_ISSUE_WAKEUPS = WAKEUP_SQL.statement("DisableIssueWakeups");
    private static final String CANCEL_UNSTARTED_ISSUE_WAKEUP_TASKS =
            WAKEUP_SQL.statement("CancelUnstartedIssueWakeupTasks");
    private static final String DISCARD_WAKEUP_RECEIPTS = WAKEUP_SQL.statement("DiscardWakeupReceipts");
    private static final String RECORD_WAKEUP_RECEIPT = WAKEUP_SQL.statement("RecordWakeupReceipt");
    private static final String CONSUME_WAKEUP_RECEIPTS = WAKEUP_SQL.statement("ConsumeWakeupReceipts");
    private static final String DELETE_WAKEUP_RECEIPTS = WAKEUP_SQL.statement("DeleteIssueWakeupReceipts");
    private static final String DELETE_WAKEUP = WAKEUP_SQL.statement("DeleteIssueWakeup");
    private static final String LIST_WAKEUP_RUNS = WAKEUP_SQL.statement("ListWakeupRuns");

    private static final String GET_SYSTEM_WAKEUP = SYSTEM_WAKEUP_SQL.statement("GetSystemWakeup");
    private static final String CREATE_SYSTEM_WAKEUP = SYSTEM_WAKEUP_SQL.statement("CreateSystemWakeup");
    private static final String CUSTOMIZE_SYSTEM_WAKEUP = SYSTEM_WAKEUP_SQL.statement("CustomizeSystemWakeup");
    private static final String APPLY_SYSTEM_WAKEUP_DEFAULT = SYSTEM_WAKEUP_SQL.statement("ApplySystemWakeupDefault");
    private static final String COUNT_CUSTOMIZED_SYSTEM_WAKEUPS =
            SYSTEM_WAKEUP_SQL.statement("CountCustomizedSystemWakeups");
    private static final String MERGE_WORKSPACE_SETTINGS = SYSTEM_WAKEUP_SQL.statement("MergeWorkspaceSettings");
    private static final String CLAIM_CHILD_EVENTS = SYSTEM_WAKEUP_SQL.statement("ClaimChildEvents");
    private static final String FINISH_CHILD_EVENTS = SYSTEM_WAKEUP_SQL.statement("FinishChildEvents");
    private static final String LIST_CHILD_CONDITION_WAKEUPS = SYSTEM_WAKEUP_SQL.statement("ListChildConditionWakeups");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final IssueWorkflowSupport workflows;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;

    IssueWakeupSupport(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            IssueWorkflowSupport workflows,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.actors = actors;
        this.projection = projection;
        this.workflows = workflows;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;
    }

    // =========================================================================
    // Request / Response Records
    // =========================================================================

    record WakeupConditionInput(
            String type,
            String field,
            String equals,
            Boolean anyValue,
            Integer stage,
            String event,
            String conclusion,
            String issueId) {}

    record WakeupInput(
            String agentId,
            String parentCommentId,
            String instruction,
            String kind,
            String mode,
            List<String> eventTypes,
            String filterAgentId,
            String filterTaskId,
            String filterActorType,
            String filterActorId,
            Long intervalSeconds,
            String cronExpression,
            String timezone,
            String fireAt,
            String expiresAt,
            Long expirySeconds,
            String onTimeout,
            WakeupConditionInput condition,
            Integer maxFires) {}

    record WakeupEnableInput(String fireAt) {}

    record WakeupInstructionInput(String instruction, String expectedInstruction, Long revision) {}

    record WakeupCheckinInput(String note) {}

    record SystemWakeupInput(Boolean enabled, String instruction) {}

    record PausedWakeupView(String issueId, String id, String agentId, String pausedReason) {}

    record WakeupRunView(
            String id,
            String status,
            String createdAt,
            String startedAt,
            String completedAt,
            String checkinNote,
            List<String> triggers,
            boolean commented) {}

    record WorkspaceSystemWakeupView(
            String rule, boolean enabled, String instruction, String builtinInstruction, long customized) {}

    record SystemWakeupTargetView(String type, String id, String name) {}

    record IssueSystemWakeupView(
            String id,
            long revision,
            String rule,
            boolean enabled,
            String instruction,
            String defaultInstruction,
            boolean customized,
            String pausedReason,
            boolean staged,
            Integer stage,
            int total,
            int remaining,
            List<String> waiting,
            SystemWakeupTargetView target,
            String blocked,
            boolean workspaceDefault) {}

    // =========================================================================
    // Closed-Issue Wakeup Stop & Child Event Processing
    // =========================================================================

    record CancelledWakeupTask(UUID taskId, UUID agentId, UUID runtimeId, UUID issueId) {}

    List<CancelledWakeupTask> stopClosedIssueWakeupsInTx(UUID workspaceId, UUID issueId, String statusKey) {
        if (!workflows.isTerminalStatus(workspaceId, statusKey)) {
            return List.of();
        }
        jdbc.sql(DISABLE_ISSUE_WAKEUPS).param("issue_id", issueId).update();
        return jdbc.sql(CANCEL_UNSTARTED_ISSUE_WAKEUP_TASKS)
                .param("issue_id", issueId)
                .query((rs, i) -> new CancelledWakeupTask(
                        rs.getObject("id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("issue_id", UUID.class)))
                .list();
    }

    void broadcastCancelledWakeupTasksPostCommit(UUID workspaceId, List<CancelledWakeupTask> cancelled) {
        if (cancelled == null || cancelled.isEmpty()) {
            return;
        }
        IssueActorSupport.runPostCommit(() -> {
            Set<UUID> agents = new LinkedHashSet<>();
            for (CancelledWakeupTask t : cancelled) {
                agents.add(t.agentId());
                actors.publishRealtimeOnly(new WorkspaceEvent(
                        "task:cancelled",
                        workspaceId,
                        "system",
                        null,
                        Map.of(
                                "task_id", t.taskId().toString(),
                                "agent_id", t.agentId().toString(),
                                "issue_id", t.issueId() == null ? "" : t.issueId().toString(),
                                "status", "cancelled"),
                        null));
                if (t.runtimeId() != null) {
                    wakeupBroadcaster.notifyTaskTerminal(t.runtimeId(), t.agentId(), t.taskId());
                }
            }
            for (UUID agentId : agents) {
                taskQueue.reconcileAgentStatus(agentId);
            }
            publishWakeupsChanged(workspaceId, cancelled.getFirst().issueId());
        });
    }

    void processChildEventsPostCommit(UUID workspaceId, UUID parentIssueId) {
        if (parentIssueId == null) {
            return;
        }
        IssueActorSupport.runPostCommit(() -> processChildEventsNow(workspaceId, parentIssueId));
    }

    void processChildEventsNow(UUID workspaceId, UUID parentIssueId) {
        try {
            List<UUID> claimedIds = transactions.execute(tx -> {
                List<UUID> ids = jdbc.sql(CLAIM_CHILD_EVENTS)
                        .param("parent_id", parentIssueId)
                        .query((rs, i) -> rs.getObject("id", UUID.class))
                        .list();
                if (ids.isEmpty()) {
                    return List.<UUID>of();
                }
                IssueRow parent = projection.loadRawIssueInWorkspace(workspaceId, parentIssueId);
                if (parent != null && !workflows.isTerminalStatus(workspaceId, parent.status())) {
                    ensureChildDoneSystemWakeupRowInTx(parent);
                    evaluateChildDoneWakeupsInTx(parent);
                }
                jdbc.sql(FINISH_CHILD_EVENTS)
                        .param("ids", new SqlArrayValue("uuid", ids.toArray()))
                        .update();
                return ids;
            });
            if (claimedIds != null && !claimedIds.isEmpty()) {
                dispatchPendingChildWakeupsBestEffort(workspaceId, parentIssueId);
            }
        } catch (Exception ignored) {
            // Stale child events remain claimable by background sweep if immediate processing fails.
        }
    }

    private void ensureChildDoneSystemWakeupRowInTx(IssueRow parent) {
        UUID existing = jdbc.sql("SELECT id FROM issue_wakeup WHERE issue_id = ? AND system_rule = ?")
                .params(parent.id(), SYSTEM_RULE_CHILD_DONE)
                .query(UUID.class)
                .optional()
                .orElse(null);
        if (existing != null) {
            return;
        }
        SystemDefaultSettings defaults = loadWorkspaceSystemDefaults(parent.workspaceId());
        jdbc.sql(CREATE_SYSTEM_WAKEUP)
                .param("id", UuidV7.next())
                .param("workspace_id", parent.workspaceId())
                .param("issue_id", parent.id())
                .param("event_types", new SqlArrayValue("text", new Object[] {"sub_issue.completed"}))
                .param("condition", "{\"type\":\"children_done\"}", Types.OTHER)
                .param("condition_state", "{}", Types.OTHER)
                .param("enabled", defaults.enabled())
                .param("system_rule", SYSTEM_RULE_CHILD_DONE)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .optional();
    }

    private void evaluateChildDoneWakeupsInTx(IssueRow parent) {
        List<ChildSummary> children = loadChildSummaries(parent.workspaceId(), parent.id());
        if (children.isEmpty()) {
            return;
        }
        boolean anyOpen = children.stream().anyMatch(c -> !c.closed());
        if (anyOpen) {
            return;
        }
        record RuleRow(UUID id, long revision, String systemRule) {}
        List<RuleRow> rules = jdbc.sql(LIST_CHILD_CONDITION_WAKEUPS)
                .param("issue_id", parent.id())
                .query((rs, i) -> new RuleRow(
                        rs.getObject("id", UUID.class),
                        rs.getLong("revision"),
                        rs.getString("system_rule")))
                .list();
        for (RuleRow rule : rules) {
            jdbc.sql(RECORD_WAKEUP_RECEIPT)
                    .param("id", UuidV7.next())
                    .param("wakeup_id", rule.id())
                    .param("revision", rule.revision())
                    .param("event_key", "children_done:" + children.size())
                    .param("event_type", "condition.met")
                    .param("payload", "{\"condition\":\"children_done\"}", Types.OTHER)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional();
        }
    }

    private void dispatchPendingChildWakeupsBestEffort(UUID workspaceId, UUID parentIssueId) {
        IssueRow parent = projection.loadRawIssueInWorkspace(workspaceId, parentIssueId);
        if (parent == null || workflows.isTerminalStatus(workspaceId, parent.status())) {
            return;
        }
        if ("backlog".equals(workflows.effectiveBuiltInStatus(workspaceId, parent.status()))) {
            return;
        }
        record PendingRule(UUID id, UUID agentId, UUID createdBy, String instruction, String systemRule, String mode, long revision) {}
        List<PendingRule> rules = jdbc.sql("""
                SELECT w.id, w.agent_id, w.created_by, w.instruction, w.system_rule, w.mode, w.revision
                FROM issue_wakeup w
                WHERE w.issue_id = ? AND w.enabled = TRUE
                  AND EXISTS (
                      SELECT 1 FROM issue_wakeup_receipt r
                      WHERE r.wakeup_id = w.id AND r.revision = w.revision AND r.processed_at IS NULL
                  )
                """)
                .param(parentIssueId)
                .query((rs, i) -> new PendingRule(
                        rs.getObject("id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("created_by", UUID.class),
                        rs.getString("instruction"),
                        rs.getString("system_rule"),
                        rs.getString("mode"),
                        rs.getLong("revision")))
                .list();
        for (PendingRule rule : rules) {
            UUID targetAgent = rule.agentId();
            boolean isLeader = false;
            UUID squadId = null;
            if (rule.systemRule() != null) {
                if ("agent".equals(parent.assigneeType()) && parent.assigneeId() != null) {
                    targetAgent = parent.assigneeId();
                } else if ("squad".equals(parent.assigneeType()) && parent.assigneeId() != null) {
                    targetAgent = workflows.resolveAssigneeAgentId(workspaceId, "squad", parent.assigneeId());
                    isLeader = true;
                    squadId = parent.assigneeId();
                }
            }
            if (targetAgent == null) {
                continue;
            }
            SystemDefaultSettings defaults = loadWorkspaceSystemDefaults(workspaceId);
            String note = (rule.instruction() != null && !rule.instruction().isBlank())
                    ? rule.instruction()
                    : (rule.systemRule() != null
                            ? (defaults.instruction().isEmpty() ? CHILD_DONE_DEFAULT_INSTRUCTION : defaults.instruction())
                            : "");
            try {
                TaskRecord task = enqueueWakeupRun(
                        workspaceId,
                        parent,
                        rule.id(),
                        rule.systemRule(),
                        targetAgent,
                        rule.createdBy(),
                        isLeader,
                        squadId,
                        note,
                        List.of("condition.met"));
                consumeRuleReceiptsAndAdvance(rule.id(), rule.revision(), "once".equals(rule.mode()), task.id());
                publishWakeupsChanged(workspaceId, parent.id());
            } catch (Exception ignored) {
                // Best-effort post-commit dispatch.
            }
        }
    }

    // =========================================================================
    // Workspace-Level Wakeup Reads
    // =========================================================================

    JsonNode listWorkspaceWakeups(HttpServletRequest request, ReadContext ctx) {
        String scope = paramOrDefault(request, "scope", "active");
        String kind = paramOrDefault(request, "kind", "all");
        if (!Set.of("active", "all", "paused", "disabled", "ended").contains(scope)) {
            throw IssueApiException.badRequest("invalid wakeup scope");
        }
        if (!Set.of("all", "event", "at", "recurring").contains(kind)) {
            throw IssueApiException.badRequest("invalid wakeup kind");
        }
        int offset = parseIntParam(request, "offset", 0, 0, 1_000_000);
        int limit = parseIntParam(request, "limit", 50, 1, 100);
        String source = paramOrDefault(request, "source", "");
        if (!source.isEmpty() && !Set.of("member", "agent", "system").contains(source)) {
            throw IssueApiException.badRequest("invalid wakeup source");
        }
        String search = paramOrDefault(request, "search", "").strip();
        if (search.length() > 256) {
            throw IssueApiException.badRequest("search too long");
        }
        String agentIdRaw = paramOrDefault(request, "agent_id", "");
        String agentId = "";
        if (!agentIdRaw.isEmpty()) {
            agentId = IssueJsonSupport.parseUuidOrBadRequest(agentIdRaw, "agent id").toString();
        }

        Set<UUID> accessibleAgents = accessibleAgentIds(request, ctx);
        InvokeOriginator originator = actors.invokeOriginator(request, ctx);
        UUID managerId = originator.allowed() ? originator.userId() : null;
        boolean isAdmin = managerId != null && isWorkspaceAdmin(ctx.workspaceId(), managerId);

        String rawResult = jdbc.sql(LIST_WORKSPACE_WAKEUPS)
                .param("workspace_id", ctx.workspaceId())
                .param("agent_ids", new SqlArrayValue("uuid", accessibleAgents.toArray()))
                .param("member_id", managerId, Types.OTHER)
                .param("is_admin", isAdmin)
                .param("hidden_project_ids", hiddenProjectsArray(ctx), Types.ARRAY)
                .param("scope", scope)
                .param("kind", kind)
                .param("source", source)
                .param("agent_id", agentId)
                .param("search", search)
                .param("page_limit", limit)
                .param("page_offset", offset)
                .query(String.class)
                .single();
        try {
            return json.readTree(rawResult);
        } catch (JsonProcessingException e) {
            throw IssueApiException.internal("could not load wakeups");
        }
    }

    List<PausedWakeupView> listPausedWakeups(ReadContext ctx) {
        return jdbc.sql(LIST_PAUSED_WAKEUPS)
                .param("workspace_id", ctx.workspaceId())
                .param("hidden_project_ids", hiddenProjectsArray(ctx), Types.ARRAY)
                .query((rs, i) -> new PausedWakeupView(
                        rs.getObject("issue_id", UUID.class).toString(),
                        rs.getObject("id", UUID.class).toString(),
                        uuidStrOrEmpty(rs.getObject("agent_id", UUID.class)),
                        Objects.toString(rs.getString("paused_reason"), "")))
                .list();
    }

    List<ObjectNode> listWorkspaceWakeupSummaries(HttpServletRequest request, ReadContext ctx) {
        Set<UUID> accessibleAgents = accessibleAgentIds(request, ctx);
        return jdbc.sql(LIST_WAKEUP_SUMMARY_ROWS)
                .param("workspace_id", ctx.workspaceId())
                .param("agent_ids", new SqlArrayValue("uuid", accessibleAgents.toArray()))
                .param("hidden_project_ids", hiddenProjectsArray(ctx), Types.ARRAY)
                .query((rs, i) -> mapWakeupSummaryRow(rs))
                .list();
    }

    List<ObjectNode> listIssueWakeups(HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        Set<UUID> accessibleAgents = accessibleAgentIds(request, ctx);
        return jdbc.sql(LIST_ISSUE_WAKEUPS)
                .param("workspace_id", ctx.workspaceId())
                .param("issue_id", issue.id())
                .param("agent_ids", new SqlArrayValue("uuid", accessibleAgents.toArray()))
                .query((rs, i) -> mapIssueWakeupListRow(rs))
                .list();
    }

    List<WakeupRunView> listIssueWakeupRuns(ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        UUID wakeupIssueId = jdbc.sql(GET_ISSUE_WAKEUP)
                .param("id", wakeupId)
                .param("workspace_id", issue.workspaceId())
                .query((rs, i) -> rs.getObject("issue_id", UUID.class))
                .optional()
                .orElse(null);
        if (!issue.id().equals(wakeupIssueId)) {
            throw IssueApiException.notFound("wakeup not found");
        }
        return jdbc.sql(LIST_WAKEUP_RUNS)
                .param("wakeup_id", wakeupId.toString())
                .param("issue_id", issue.id())
                .query((rs, i) -> new WakeupRunView(
                        rs.getObject("id", UUID.class).toString(),
                        rs.getString("status"),
                        ReadContext.timestamp(rs.getTimestamp("created_at")),
                        ReadContext.timestamp(rs.getTimestamp("started_at")),
                        ReadContext.timestamp(rs.getTimestamp("completed_at")),
                        Objects.toString(rs.getString("checkin_note"), ""),
                        readTextArray(rs.getArray("triggers")),
                        rs.getBoolean("commented")))
                .list();
    }

    // =========================================================================
    // Issue Wakeup Mutations (Create, Update, Enable, Disable, Instruction, Delete, CheckIn, Trigger)
    // =========================================================================

    ObjectNode saveWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        WakeupInput in = readStrictJson(request, 32_768, WakeupInput.class, "invalid wakeup body");
        Actor actor = actors.resolveActor(request, ctx);
        UUID existingId = wakeupIdRaw == null ? null : IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");

        InvokeOriginator originator = actors.invokeOriginator(request, ctx);
        if (!originator.allowed() || originator.userId() == null) {
            throw IssueApiException.forbidden("a human originator is required");
        }
        UUID memberId = originator.userId();

        String rawAgentId = (in.agentId() == null || in.agentId().isBlank()) && actor.isAgent()
                ? actor.id().toString()
                : in.agentId();
        if (rawAgentId == null || rawAgentId.isBlank()) {
            throw IssueApiException.badRequest("agent_id is required");
        }
        UUID agentId = IssueJsonSupport.parseUuidOrBadRequest(rawAgentId, "agent_id");
        verifyAgentExistsAndInvokable(ctx.workspaceId(), memberId, agentId);

        ValidatedWakeup validated = validateWakeupInput(ctx, issue, in);

        ObjectNode saved = transactions.execute(tx -> {
            IssueRow lockedIssue = lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            if (workflows.isTerminalStatus(lockedIssue.workspaceId(), lockedIssue.status())) {
                throw IssueApiException.conflict("cannot schedule a wakeup on a closed issue");
            }
            if (actor.isAgent() && actor.sourceTaskId() != null) {
                lockSourceTaskOrThrow(actor.sourceTaskId(), issue.id());
            }

            if (existingId == null) {
                long activeCount = jdbc.sql("""
                        SELECT count(*) FROM issue_wakeup
                        WHERE issue_id = ? AND enabled = TRUE AND system_rule IS NULL
                        """)
                        .param(issue.id())
                        .query(Long.class)
                        .single();
                if (activeCount >= 20) {
                    throw IssueApiException.badRequest(
                            "wakeup_capacity_exceeded", "an issue can have at most 20 active wakeups");
                }
                UUID newId = UuidV7.next();
                ObjectNode created = jdbc.sql(CREATE_ISSUE_WAKEUP)
                        .param("id", newId)
                        .param("workspace_id", issue.workspaceId())
                        .param("issue_id", issue.id())
                        .param("agent_id", agentId)
                        .param("created_by", memberId)
                        .param("source_task_id", actor.isAgent() ? actor.sourceTaskId() : null, Types.OTHER)
                        .param("parent_comment_id", validated.parentCommentId(), Types.OTHER)
                        .param("instruction", validated.instruction())
                        .param("kind", validated.kind())
                        .param("mode", validated.mode())
                        .param("event_types", new SqlArrayValue("text", validated.eventTypes().toArray()))
                        .param("filter_agent_id", validated.filterAgentId(), Types.OTHER)
                        .param("filter_task_id", validated.filterTaskId(), Types.OTHER)
                        .param("filter_actor_type", validated.filterActorType(), Types.VARCHAR)
                        .param("filter_actor_id", validated.filterActorId(), Types.OTHER)
                        .param("interval_seconds", validated.intervalSeconds(), Types.BIGINT)
                        .param("cron_expression", validated.cronExpression(), Types.VARCHAR)
                        .param("timezone", validated.timezone())
                        .param("next_fire_at", toOffset(validated.nextFireAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("expires_at", toOffset(validated.expiresAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("expiry_seconds", validated.expirySeconds(), Types.BIGINT)
                        .param("on_timeout", validated.onTimeout(), Types.VARCHAR)
                        .param("condition", validated.conditionJson(), Types.OTHER)
                        .param("max_fires", validated.maxFires(), Types.INTEGER)
                        .query((rs, i) -> mapWakeupRow(rs))
                        .single();
                if (validated.conditionStateJson() != null) {
                    jdbc.sql("UPDATE issue_wakeup SET condition_state = ?::jsonb WHERE id = ?")
                            .params(validated.conditionStateJson(), newId)
                            .update();
                }
                return created;
            }

            StoredWakeup existing = lockWakeupForIssue(issue, existingId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            List<CancelledWakeupTask> cancelledTasks = cancelUnstartedTasksForWakeupInTx(existingId);
            jdbc.sql(DISCARD_WAKEUP_RECEIPTS).param("id", existingId).update();

            ObjectNode updated = jdbc.sql("""
                    UPDATE issue_wakeup
                    SET agent_id = :agent_id,
                        parent_comment_id = :parent_comment_id,
                        instruction = :instruction,
                        kind = :kind,
                        mode = :mode,
                        event_types = :event_types,
                        filter_agent_id = :filter_agent_id,
                        filter_task_id = :filter_task_id,
                        filter_actor_type = :filter_actor_type,
                        filter_actor_id = :filter_actor_id,
                        interval_seconds = :interval_seconds,
                        cron_expression = :cron_expression,
                        timezone = :timezone,
                        next_fire_at = :next_fire_at,
                        expires_at = :expires_at,
                        expiry_seconds = :expiry_seconds,
                        on_timeout = :on_timeout,
                        condition = :condition,
                        condition_state = COALESCE(:condition_state, '{}'::jsonb),
                        max_fires = :max_fires,
                        fire_count = 0,
                        enabled = TRUE,
                        disabled_at = NULL,
                        paused_reason = NULL,
                        timed_out_at = NULL,
                        last_error = NULL,
                        revision = revision + 1,
                        updated_at = clock_timestamp()
                    WHERE id = :id
                    RETURNING *
                    """)
                    .param("id", existingId)
                    .param("agent_id", agentId)
                    .param("parent_comment_id", validated.parentCommentId(), Types.OTHER)
                    .param("instruction", validated.instruction())
                    .param("kind", validated.kind())
                    .param("mode", validated.mode())
                    .param("event_types", new SqlArrayValue("text", validated.eventTypes().toArray()))
                    .param("filter_agent_id", validated.filterAgentId(), Types.OTHER)
                    .param("filter_task_id", validated.filterTaskId(), Types.OTHER)
                    .param("filter_actor_type", validated.filterActorType(), Types.VARCHAR)
                    .param("filter_actor_id", validated.filterActorId(), Types.OTHER)
                    .param("interval_seconds", validated.intervalSeconds(), Types.BIGINT)
                    .param("cron_expression", validated.cronExpression(), Types.VARCHAR)
                    .param("timezone", validated.timezone())
                    .param("next_fire_at", toOffset(validated.nextFireAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("expires_at", toOffset(validated.expiresAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("expiry_seconds", validated.expirySeconds(), Types.BIGINT)
                    .param("on_timeout", validated.onTimeout(), Types.VARCHAR)
                    .param("condition", validated.conditionJson(), Types.OTHER)
                    .param("condition_state", validated.conditionStateJson(), Types.OTHER)
                    .param("max_fires", validated.maxFires(), Types.INTEGER)
                    .query((rs, i) -> mapWakeupRow(rs))
                    .single();
            broadcastCancelledWakeupTasksPostCommit(issue.workspaceId(), cancelledTasks);
            return updated;
        });

        publishWakeupsChanged(issue.workspaceId(), issue.id());
        return saved;
    }

    ObjectNode disableWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        UUID memberId = requireHumanOriginator(request, ctx);

        record DisableTx(ObjectNode node, List<CancelledWakeupTask> cancelled) {}
        DisableTx out = transactions.execute(tx -> {
            StoredWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            List<CancelledWakeupTask> cancelled = cancelUnstartedTasksForWakeupInTx(wakeupId);
            jdbc.sql(DISCARD_WAKEUP_RECEIPTS).param("id", wakeupId).update();
            ObjectNode updated = jdbc.sql("""
                    UPDATE issue_wakeup
                    SET enabled = FALSE,
                        disabled_at = COALESCE(disabled_at, clock_timestamp()),
                        next_fire_at = NULL,
                        revision = revision + 1,
                        updated_at = clock_timestamp()
                    WHERE id = ?
                    RETURNING *
                    """)
                    .param(wakeupId)
                    .query((rs, i) -> mapWakeupRow(rs))
                    .single();
            return new DisableTx(updated, cancelled);
        });
        broadcastCancelledWakeupTasksPostCommit(issue.workspaceId(), out.cancelled());
        publishWakeupsChanged(issue.workspaceId(), issue.id());
        return out.node();
    }

    ObjectNode enableWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        WakeupEnableInput in = readOptionalStrictJson(
                request, 1_024, WakeupEnableInput.class, new WakeupEnableInput(null), "invalid enable body");
        UUID memberId = requireHumanOriginator(request, ctx);

        ObjectNode enabled = transactions.execute(tx -> {
            IssueRow lockedIssue = lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            if (workflows.isTerminalStatus(lockedIssue.workspaceId(), lockedIssue.status())) {
                throw IssueApiException.conflict("cannot enable a wakeup on a closed issue");
            }
            StoredWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            verifyAgentExistsAndInvokable(issue.workspaceId(), memberId, existing.agentId());

            Instant now = Instant.now();
            Instant nextFireAt = computeRearmNextFireAt(existing, in.fireAt(), now);
            Instant expiresAt = existing.expirySeconds() != null && existing.expirySeconds() > 0
                    ? now.plusSeconds(existing.expirySeconds())
                    : existing.expiresAt();
            if (expiresAt != null && !expiresAt.isAfter(now)) {
                expiresAt = null;
            }
            jdbc.sql(DISCARD_WAKEUP_RECEIPTS).param("id", wakeupId).update();
            return jdbc.sql("""
                    UPDATE issue_wakeup
                    SET enabled = TRUE,
                        disabled_at = NULL,
                        paused_reason = NULL,
                        timed_out_at = NULL,
                        last_error = NULL,
                        fire_count = 0,
                        next_fire_at = :next_fire_at,
                        expires_at = :expires_at,
                        revision = revision + 1,
                        updated_at = clock_timestamp()
                    WHERE id = :id
                    RETURNING *
                    """)
                    .param("id", wakeupId)
                    .param("next_fire_at", toOffset(nextFireAt), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("expires_at", toOffset(expiresAt), Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> mapWakeupRow(rs))
                    .single();
        });
        publishWakeupsChanged(issue.workspaceId(), issue.id());
        return enabled;
    }

    void editInstruction(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        WakeupInstructionInput in =
                readStrictJson(request, 160_000, WakeupInstructionInput.class, "invalid instruction body");
        String instruction = in.instruction() == null ? "" : in.instruction().strip();
        if (instruction.isEmpty()) {
            throw IssueApiException.badRequest("instruction is required");
        }
        if (instruction.codePointCount(0, instruction.length()) > INSTRUCTION_MAX_CHARS) {
            throw IssueApiException.badRequest("instruction must be at most " + INSTRUCTION_MAX_CHARS + " characters");
        }
        UUID memberId = requireHumanOriginator(request, ctx);

        transactions.executeWithoutResult(tx -> {
            StoredWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            if ((in.revision() != null && existing.revision() != in.revision())
                    || (in.expectedInstruction() != null
                            && !Objects.equals(existing.instruction(), in.expectedInstruction()))) {
                throw IssueApiException.conflict("wakeup changed; refresh and retry");
            }
            jdbc.sql("""
                    UPDATE issue_wakeup
                    SET instruction = ?, updated_at = clock_timestamp()
                    WHERE id = ?
                    """)
                    .params(instruction, wakeupId)
                    .update();
        });
        publishWakeupsChanged(issue.workspaceId(), issue.id());
    }

    void deleteWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        UUID memberId = requireHumanOriginator(request, ctx);

        List<CancelledWakeupTask> cancelled = transactions.execute(tx -> {
            StoredWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            List<CancelledWakeupTask> tasks = cancelUnstartedTasksForWakeupInTx(wakeupId);
            jdbc.sql(DELETE_WAKEUP_RECEIPTS).param("id", wakeupId).update();
            jdbc.sql(DELETE_WAKEUP).param("id", wakeupId).param("issue_id", issue.id()).update();
            return tasks;
        });
        broadcastCancelledWakeupTasksPostCommit(issue.workspaceId(), cancelled);
        publishWakeupsChanged(issue.workspaceId(), issue.id());
    }

    void checkInWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        WakeupCheckinInput in = readOptionalStrictJson(
                request, 8_192, WakeupCheckinInput.class, new WakeupCheckinInput(""), "invalid check-in body");
        String note = in.note() == null ? "" : in.note().strip();
        if (note.codePointCount(0, note.length()) > NOTE_MAX_CHARS) {
            throw IssueApiException.badRequest("note must be at most " + NOTE_MAX_CHARS + " characters");
        }
        Actor actor = actors.resolveActor(request, ctx);
        if (!actor.isAgent() || actor.sourceTaskId() == null) {
            throw IssueApiException.forbidden("only the run a wakeup started can check in");
        }

        transactions.executeWithoutResult(tx -> {
            StoredWakeup existing = lockWakeupForIssue(issue, wakeupId);
            if (existing.systemRule() != null) {
                throw IssueApiException.forbidden("only the run a wakeup started can check in");
            }
            record TaskCheck(UUID agentId, UUID issueId, String context) {}
            TaskCheck taskRow = jdbc.sql("""
                    SELECT agent_id, issue_id, context::text AS context
                    FROM agent_task_queue
                    WHERE id = ?
                    FOR UPDATE
                    """)
                    .param(actor.sourceTaskId())
                    .query((rs, i) -> new TaskCheck(
                            rs.getObject("agent_id", UUID.class),
                            rs.getObject("issue_id", UUID.class),
                            rs.getString("context")))
                    .optional()
                    .orElse(null);
            if (taskRow == null
                    || !actor.id().equals(taskRow.agentId())
                    || !issue.id().equals(taskRow.issueId())) {
                throw IssueApiException.forbidden("only the run a wakeup started can check in");
            }
            JsonNode ctxNode = parseJsonObject(taskRow.context());
            if (!wakeupId.toString().equals(ctxNode.path("wakeup_id").asText(""))) {
                throw IssueApiException.forbidden("only the run a wakeup started can check in");
            }
            ObjectNode checkinObj = json.createObjectNode();
            checkinObj.put("note", note);
            checkinObj.put("at", Instant.now().toString());
            String patch = json.createObjectNode().set("wakeup_checkin", checkinObj).toString();
            jdbc.sql("""
                    UPDATE agent_task_queue
                    SET context = COALESCE(context, '{}'::jsonb) || ?::jsonb
                    WHERE id = ?
                    """)
                    .params(patch, actor.sourceTaskId())
                    .update();
        });
        publishWakeupsChanged(issue.workspaceId(), issue.id());
    }

    void triggerWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        UUID memberId = requireHumanOriginator(request, ctx);
        Actor actor = actors.resolveActor(request, ctx);

        record TriggerPlan(StoredWakeup wakeup, IssueRow lockedIssue, UUID receiptId) {}
        TriggerPlan plan = transactions.execute(tx -> {
            IssueRow lockedIssue = lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            if (workflows.isTerminalStatus(lockedIssue.workspaceId(), lockedIssue.status())) {
                throw IssueApiException.conflict("cannot trigger a wakeup on a closed issue");
            }
            StoredWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            UUID targetAgent = resolveWakeupTargetAgent(lockedIssue, existing);
            if (targetAgent == null) {
                throw IssueApiException.badRequest("wakeup has no target agent");
            }
            verifyAgentExistsAndInvokable(issue.workspaceId(), memberId, targetAgent);

            UUID receiptId = UuidV7.next();
            jdbc.sql(RECORD_WAKEUP_RECEIPT)
                    .param("id", receiptId)
                    .param("wakeup_id", wakeupId)
                    .param("revision", existing.revision())
                    .param("event_key", "manual:" + receiptId)
                    .param("event_type", "wakeup.manual")
                    .param("payload", "{\"triggered_by\":\"" + memberId + "\"}", Types.OTHER)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional();
            return new TriggerPlan(existing, lockedIssue, receiptId);
        });

        // Dispatch immediately so callers see the queued wakeup run right away.
        StoredWakeup w = plan.wakeup();
        UUID targetAgent = resolveWakeupTargetAgent(plan.lockedIssue(), w);
        boolean isLeader = w.systemRule() != null && "squad".equals(plan.lockedIssue().assigneeType());
        UUID squadId = isLeader ? plan.lockedIssue().assigneeId() : null;
        String instruction = w.instruction();
        if ((instruction == null || instruction.isBlank()) && w.systemRule() != null) {
            SystemDefaultSettings defaults = loadWorkspaceSystemDefaults(issue.workspaceId());
            instruction = defaults.instruction().isEmpty() ? CHILD_DONE_DEFAULT_INSTRUCTION : defaults.instruction();
        }
        try {
            TaskRecord created = enqueueWakeupRun(
                    issue.workspaceId(),
                    plan.lockedIssue(),
                    w.id(),
                    w.systemRule(),
                    targetAgent,
                    memberId,
                    isLeader,
                    squadId,
                    instruction,
                    List.of("wakeup.manual"));
            transactions.executeWithoutResult(tx -> {
                jdbc.sql(CONSUME_WAKEUP_RECEIPTS)
                        .param("task_id", created.id())
                        .param("ids", new SqlArrayValue("uuid", new Object[] {plan.receiptId()}))
                        .update();
                jdbc.sql("""
                        UPDATE issue_wakeup
                        SET last_task_id = ?, fire_count = fire_count + 1, last_error = NULL, updated_at = clock_timestamp()
                        WHERE id = ?
                        """)
                        .params(created.id(), w.id())
                        .update();
            });
        } catch (TaskQueueException e) {
            throw mapWakeupDispatchException(e);
        }

        actors.maybeAutoArchiveActorInboxOnAgentTrigger(issue.workspaceId(), issue.id(), actor);
        publishWakeupsChanged(issue.workspaceId(), issue.id());
    }

    // =========================================================================
    // System Wakeups (Workspace Defaults & Per-Issue child_done Rule)
    // =========================================================================

    List<WorkspaceSystemWakeupView> listWorkspaceSystemWakeups(ReadContext ctx) {
        SystemDefaultSettings defaults = loadWorkspaceSystemDefaults(ctx.workspaceId());
        long customized = jdbc.sql(COUNT_CUSTOMIZED_SYSTEM_WAKEUPS)
                .param("workspace_id", ctx.workspaceId())
                .param("system_rule", SYSTEM_RULE_CHILD_DONE)
                .query(Long.class)
                .single();
        return List.of(new WorkspaceSystemWakeupView(
                SYSTEM_RULE_CHILD_DONE,
                defaults.enabled(),
                defaults.instruction(),
                CHILD_DONE_DEFAULT_INSTRUCTION,
                customized));
    }

    List<WorkspaceSystemWakeupView> updateWorkspaceSystemWakeup(
            HttpServletRequest request, ReadContext ctx, String rule) {
        if (!SYSTEM_RULE_CHILD_DONE.equals(rule)) {
            throw IssueApiException.notFound("system wakeup not found");
        }
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type())) {
            throw IssueApiException.forbidden("only members can change system wakeups");
        }
        if (!actor.isAdminOrOwner()) {
            throw IssueApiException.forbidden("only owners and admins can change workspace defaults");
        }
        SystemWakeupInput in =
                readStrictJson(request, 16_384, SystemWakeupInput.class, "invalid system wakeup body");

        SystemDefaultSettings current = loadWorkspaceSystemDefaults(ctx.workspaceId());
        boolean nextEnabled = in.enabled() != null ? in.enabled() : current.enabled();
        String nextInstruction = in.instruction() != null ? in.instruction().strip() : current.instruction();
        if (nextInstruction.codePointCount(0, nextInstruction.length()) > INSTRUCTION_MAX_CHARS) {
            throw IssueApiException.badRequest(
                    "instruction must be at most " + INSTRUCTION_MAX_CHARS + " characters");
        }

        transactions.executeWithoutResult(tx -> {
            ObjectNode patch = json.createObjectNode();
            patch.put("system_wakeup_child_done", nextEnabled);
            patch.put("system_wakeup_child_done_instruction", nextInstruction);

            jdbc.sql(MERGE_WORKSPACE_SETTINGS)
                    .param("id", ctx.workspaceId())
                    .param("patch", patch.toString(), Types.OTHER)
                    .update();

            if (in.enabled() != null) {
                jdbc.sql(APPLY_SYSTEM_WAKEUP_DEFAULT)
                        .param("workspace_id", ctx.workspaceId())
                        .param("system_rule", SYSTEM_RULE_CHILD_DONE)
                        .param("enabled", nextEnabled)
                        .query((rs, i) -> rs.getObject("id", UUID.class))
                        .list();
            }
        });
        publishWakeupsChanged(ctx.workspaceId(), null);
        return listWorkspaceSystemWakeups(ctx);
    }

    List<IssueSystemWakeupView> listIssueSystemWakeups(ReadContext ctx, String issueKey) {
        IssueRow parent = projection.loadIssueOrThrow(ctx, issueKey);
        IssueSystemWakeupView view = buildChildDoneIssueSystemWakeupView(ctx, parent);
        return view == null ? List.of() : List.of(view);
    }

    List<IssueSystemWakeupView> updateIssueSystemWakeup(
            HttpServletRequest request, ReadContext ctx, String issueKey, String rule) {
        IssueRow parent = projection.loadIssueOrThrow(ctx, issueKey);
        if (!SYSTEM_RULE_CHILD_DONE.equals(rule)) {
            throw IssueApiException.notFound("system wakeup not found");
        }
        SystemWakeupInput in =
                readStrictJson(request, 16_384, SystemWakeupInput.class, "invalid system wakeup body");
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type())) {
            throw IssueApiException.forbidden("only members can change system wakeups");
        }
        if (in.instruction() != null
                && in.instruction().strip().codePointCount(0, in.instruction().strip().length())
                        > INSTRUCTION_MAX_CHARS) {
            throw IssueApiException.badRequest(
                    "instruction must be at most " + INSTRUCTION_MAX_CHARS + " characters");
        }

        transactions.executeWithoutResult(tx -> {
            ensureChildDoneSystemWakeupRowInTx(parent);
            record ExistingSys(UUID id, boolean enabled, String instruction) {}
            ExistingSys sys = jdbc.sql(GET_SYSTEM_WAKEUP)
                    .param("issue_id", parent.id())
                    .param("system_rule", SYSTEM_RULE_CHILD_DONE)
                    .query((rs, i) -> new ExistingSys(
                            rs.getObject("id", UUID.class),
                            rs.getBoolean("enabled"),
                            rs.getString("instruction")))
                    .single();
            boolean nextEnabled = in.enabled() != null ? in.enabled() : sys.enabled();
            String nextInstruction =
                    in.instruction() != null ? in.instruction().strip() : Objects.toString(sys.instruction(), "");
            jdbc.sql(CUSTOMIZE_SYSTEM_WAKEUP)
                    .param("id", sys.id())
                    .param("enabled", nextEnabled)
                    .param("instruction", nextInstruction)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();
        });

        publishWakeupsChanged(parent.workspaceId(), parent.id());
        return listIssueSystemWakeups(ctx, issueKey);
    }

    // =========================================================================
    // Internal Helpers, Validation & Cron Evaluation
    // =========================================================================

    private record ChildSummary(UUID id, int number, UUID projectId, String status, Integer stage, boolean closed) {}

    private List<ChildSummary> loadChildSummaries(UUID workspaceId, UUID parentId) {
        Map<String, String> categories = workflows.loadStatusCategoryCache(workspaceId);
        return jdbc.sql("""
                SELECT id, number, project_id, status, stage
                FROM issue
                WHERE parent_issue_id = ? AND workspace_id = ?
                ORDER BY position ASC, created_at ASC
                """)
                .params(parentId, workspaceId)
                .query((rs, i) -> {
                    String st = rs.getString("status");
                    String cat = categories.getOrDefault(st, "unstarted");
                    boolean closed = "done".equals(cat) || "closed".equals(cat);
                    return new ChildSummary(
                            rs.getObject("id", UUID.class),
                            rs.getInt("number"),
                            rs.getObject("project_id", UUID.class),
                            st,
                            rs.getObject("stage", Integer.class),
                            closed);
                })
                .list();
    }

    private IssueSystemWakeupView buildChildDoneIssueSystemWakeupView(ReadContext ctx, IssueRow parent) {
        if (workflows.isTerminalStatus(parent.workspaceId(), parent.status())) {
            return null;
        }
        List<ChildSummary> visibleChildren = loadChildSummaries(parent.workspaceId(), parent.id()).stream()
                .filter(c -> IssueDomainProjection.isProjectVisible(ctx, c.projectId()))
                .toList();
        if (visibleChildren.isEmpty()) {
            return null;
        }
        List<ChildSummary> openChildren = new ArrayList<>();
        Integer lowestOpenStage = null;
        for (ChildSummary c : visibleChildren) {
            if (c.closed()) {
                continue;
            }
            openChildren.add(c);
            if (c.stage() != null && (lowestOpenStage == null || c.stage() < lowestOpenStage)) {
                lowestOpenStage = c.stage();
            }
        }
        if (openChildren.isEmpty()) {
            return null;
        }

        boolean staged = lowestOpenStage != null;
        int total = 0;
        for (ChildSummary c : visibleChildren) {
            if (staged && !Objects.equals(c.stage(), lowestOpenStage)) {
                continue;
            }
            total++;
        }
        int remaining = 0;
        List<String> waiting = new ArrayList<>();
        String prefix = projection.issuePrefix(parent.workspaceId());
        for (ChildSummary c : openChildren) {
            if (staged && !Objects.equals(c.stage(), lowestOpenStage)) {
                continue;
            }
            remaining++;
            if (waiting.size() < 5) {
                waiting.add(prefix + "-" + c.number());
            }
        }

        SystemDefaultSettings defaults = loadWorkspaceSystemDefaults(parent.workspaceId());
        String defaultInstruction =
                defaults.instruction().isEmpty() ? CHILD_DONE_DEFAULT_INSTRUCTION : defaults.instruction();

        String ruleId = "";
        long revision = 0L;
        boolean enabled = defaults.enabled();
        String instruction = "";
        boolean customized = false;
        String pausedReason = null;

        record SysRow(
                UUID id,
                long revision,
                boolean enabled,
                String instruction,
                Timestamp customizedAt,
                String pausedReason) {}
        SysRow row = jdbc.sql(GET_SYSTEM_WAKEUP)
                .param("issue_id", parent.id())
                .param("system_rule", SYSTEM_RULE_CHILD_DONE)
                .query((rs, i) -> new SysRow(
                        rs.getObject("id", UUID.class),
                        rs.getLong("revision"),
                        rs.getBoolean("enabled"),
                        rs.getString("instruction"),
                        rs.getTimestamp("customized_at"),
                        rs.getString("paused_reason")))
                .optional()
                .orElse(null);
        if (row != null) {
            ruleId = row.id().toString();
            revision = row.revision();
            enabled = row.enabled();
            instruction = Objects.toString(row.instruction(), "");
            customized = row.customizedAt() != null;
            pausedReason = row.pausedReason();
        }

        String blocked = "";
        SystemWakeupTargetView target = null;
        if (parent.assigneeType() == null || parent.assigneeId() == null) {
            blocked = "no_assignee";
        } else if ("member".equals(parent.assigneeType())) {
            blocked = "member_assignee";
            String name = actors.actorDisplayName(parent.workspaceId(), "member", parent.assigneeId());
            if (!name.isEmpty()) {
                target = new SystemWakeupTargetView("member", parent.assigneeId().toString(), name);
            }
        } else if ("agent".equals(parent.assigneeType())) {
            String name = actors.actorDisplayName(parent.workspaceId(), "agent", parent.assigneeId());
            if (!name.isEmpty()) {
                target = new SystemWakeupTargetView("agent", parent.assigneeId().toString(), name);
            }
        } else if ("squad".equals(parent.assigneeType())) {
            String name = actors.actorDisplayName(parent.workspaceId(), "squad", parent.assigneeId());
            if (!name.isEmpty()) {
                target = new SystemWakeupTargetView("squad", parent.assigneeId().toString(), name);
            }
        }
        if (blocked.isEmpty()
                && "backlog".equals(workflows.effectiveBuiltInStatus(parent.workspaceId(), parent.status()))) {
            blocked = "backlog";
        }
        if (blocked.isEmpty() && target == null) {
            blocked = "no_assignee";
        }

        return new IssueSystemWakeupView(
                ruleId,
                revision,
                SYSTEM_RULE_CHILD_DONE,
                enabled,
                instruction,
                defaultInstruction,
                customized,
                pausedReason,
                staged,
                lowestOpenStage,
                total,
                remaining,
                waiting,
                target,
                blocked,
                defaults.enabled());
    }

    private record SystemDefaultSettings(boolean enabled, String instruction) {}

    private SystemDefaultSettings loadWorkspaceSystemDefaults(UUID workspaceId) {
        String rawSettings = jdbc.sql("SELECT settings::text FROM workspace WHERE id = ?")
                .param(workspaceId)
                .query(String.class)
                .optional()
                .orElse("{}");
        JsonNode root = parseJsonObject(rawSettings);
        if (root.has("system_wakeup_child_done") || root.has("system_wakeup_child_done_instruction")) {
            boolean enabled = !root.has("system_wakeup_child_done")
                    || root.path("system_wakeup_child_done").asBoolean(true);
            String instruction = root.path("system_wakeup_child_done_instruction").asText("").strip();
            return new SystemDefaultSettings(enabled, instruction);
        }
        JsonNode cd = root.path("system_wakeups").path(SYSTEM_RULE_CHILD_DONE);
        boolean enabled = !cd.has("enabled") || cd.path("enabled").asBoolean(true);
        String instruction = cd.path("instruction").asText("").strip();
        return new SystemDefaultSettings(enabled, instruction);
    }

    private record ValidatedWakeup(
            UUID parentCommentId,
            String instruction,
            String kind,
            String mode,
            List<String> eventTypes,
            UUID filterAgentId,
            UUID filterTaskId,
            String filterActorType,
            UUID filterActorId,
            Long intervalSeconds,
            String cronExpression,
            String timezone,
            Instant nextFireAt,
            Instant expiresAt,
            Long expirySeconds,
            String onTimeout,
            String conditionJson,
            String conditionStateJson,
            Integer maxFires) {}

    private ValidatedWakeup validateWakeupInput(ReadContext ctx, IssueRow issue, WakeupInput in) {
        String instruction = in.instruction() == null ? "" : in.instruction().strip();
        if (instruction.isEmpty()) {
            throw IssueApiException.badRequest("instruction is required");
        }
        if (instruction.codePointCount(0, instruction.length()) > INSTRUCTION_MAX_CHARS) {
            throw IssueApiException.badRequest("instruction must be at most " + INSTRUCTION_MAX_CHARS + " characters");
        }

        String kind = in.kind() == null ? "" : in.kind().strip();
        if (!Set.of("event", "at", "every", "cron").contains(kind)) {
            throw IssueApiException.badRequest("kind must be event, at, every, or cron");
        }

        String mode = in.mode() == null || in.mode().isBlank()
                ? ("at".equals(kind) ? "once" : "continuous")
                : in.mode().strip();
        if (!Set.of("once", "continuous").contains(mode)) {
            throw IssueApiException.badRequest("mode must be once or continuous");
        }
        if ("at".equals(kind) && !"once".equals(mode)) {
            throw IssueApiException.badRequest("kind 'at' only supports mode 'once'");
        }
        if (("every".equals(kind) || "cron".equals(kind)) && !"continuous".equals(mode)) {
            throw IssueApiException.badRequest("recurring wakeups must use mode 'continuous'");
        }

        String tzStr = (in.timezone() == null || in.timezone().isBlank()) ? "UTC" : in.timezone().strip();
        ZoneId zoneId;
        try {
            zoneId = ZoneId.of(tzStr);
        } catch (Exception e) {
            throw IssueApiException.badRequest("invalid timezone");
        }

        UUID parentCommentId = null;
        if (in.parentCommentId() != null && !in.parentCommentId().isBlank()) {
            parentCommentId = IssueJsonSupport.parseUuidOrBadRequest(in.parentCommentId(), "parent_comment_id");
            Boolean commentOk = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM comment
                        WHERE id = ? AND issue_id = ? AND workspace_id = ? AND deleted_at IS NULL
                    )
                    """)
                    .params(parentCommentId, issue.id(), issue.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(commentOk)) {
                throw IssueApiException.badRequest("parent_comment_id not found on this issue");
            }
        }

        Instant now = Instant.now();
        List<String> eventTypes = new ArrayList<>();
        Long intervalSeconds = null;
        String cronExpression = null;
        Instant nextFireAt = null;

        String conditionJson = null;
        String conditionStateJson = null;
        if (in.condition() != null) {
            ValidatedCondition vc = validateCondition(ctx, issue, in.condition());
            conditionJson = vc.conditionJson();
            conditionStateJson = vc.baselineStateJson();
            eventTypes.addAll(vc.derivedEvents());
        }

        switch (kind) {
            case "event" -> {
                if (in.eventTypes() != null) {
                    for (String ev : in.eventTypes()) {
                        if (ev == null || !VALID_WAKEUP_EVENTS.contains(ev.strip())) {
                            throw IssueApiException.badRequest("unsupported wakeup event_type: " + ev);
                        }
                        if (!eventTypes.contains(ev.strip())) {
                            eventTypes.add(ev.strip());
                        }
                    }
                }
                if (eventTypes.isEmpty()) {
                    throw IssueApiException.badRequest("event_types or condition is required for event wakeups");
                }
            }
            case "at" -> {
                if (in.fireAt() == null || in.fireAt().isBlank()) {
                    throw IssueApiException.badRequest("fire_at is required for 'at' wakeups");
                }
                nextFireAt = parseRfc3339(in.fireAt(), "fire_at");
                if (!nextFireAt.isAfter(now)) {
                    throw IssueApiException.badRequest("fire_at must be in the future");
                }
            }
            case "every" -> {
                if (in.intervalSeconds() == null
                        || in.intervalSeconds() < MIN_INTERVAL_SECONDS
                        || in.intervalSeconds() > MAX_INTERVAL_SECONDS) {
                    throw IssueApiException.badRequest("interval_seconds must be between 60 and 2592000");
                }
                intervalSeconds = in.intervalSeconds();
                nextFireAt = now.plusSeconds(intervalSeconds);
            }
            case "cron" -> {
                if (in.cronExpression() == null || in.cronExpression().isBlank()) {
                    throw IssueApiException.badRequest("cron_expression is required for 'cron' wakeups");
                }
                cronExpression = in.cronExpression().strip();
                CronSchedule cron = CronSchedule.parse(cronExpression);
                nextFireAt = cron.nextAfter(now, zoneId);
            }
            default -> throw IssueApiException.badRequest("invalid wakeup kind");
        }

        UUID filterAgentId = IssueJsonSupport.parseOptionalUuid(in.filterAgentId(), "filter_agent_id");
        UUID filterTaskId = IssueJsonSupport.parseOptionalUuid(in.filterTaskId(), "filter_task_id");
        String filterActorType =
                (in.filterActorType() == null || in.filterActorType().isBlank()) ? null : in.filterActorType().strip();
        UUID filterActorId = IssueJsonSupport.parseOptionalUuid(in.filterActorId(), "filter_actor_id");
        if (filterActorType != null && !Set.of("member", "agent").contains(filterActorType)) {
            throw IssueApiException.badRequest("filter_actor_type must be member or agent");
        }
        if ((filterActorType == null) != (filterActorId == null)) {
            throw IssueApiException.badRequest("filter_actor_type and filter_actor_id must be provided together");
        }

        Instant expiresAt = null;
        Long expirySeconds = null;
        if (in.expiresAt() != null && !in.expiresAt().isBlank() && in.expirySeconds() != null) {
            throw IssueApiException.badRequest("specify either expires_at or expiry_seconds, not both");
        }
        if (in.expiresAt() != null && !in.expiresAt().isBlank()) {
            expiresAt = parseRfc3339(in.expiresAt(), "expires_at");
            if (!expiresAt.isAfter(now)) {
                throw IssueApiException.badRequest("expires_at must be in the future");
            }
            long diff = Duration.between(now, expiresAt).getSeconds();
            if (diff < MIN_EXPIRY_SECONDS || diff > MAX_EXPIRY_SECONDS) {
                throw IssueApiException.badRequest("expires_at must be between 1 minute and 90 days from now");
            }
        } else if (in.expirySeconds() != null) {
            if (in.expirySeconds() < MIN_EXPIRY_SECONDS || in.expirySeconds() > MAX_EXPIRY_SECONDS) {
                throw IssueApiException.badRequest("expiry_seconds must be between 60 and 7776000");
            }
            expirySeconds = in.expirySeconds();
            expiresAt = now.plusSeconds(expirySeconds);
        }

        String onTimeout = (in.onTimeout() == null || in.onTimeout().isBlank()) ? null : in.onTimeout().strip();
        if (onTimeout != null && !Set.of("stop", "wake").contains(onTimeout)) {
            throw IssueApiException.badRequest("on_timeout must be stop or wake");
        }
        if (expiresAt != null && onTimeout == null) {
            onTimeout = "stop";
        }

        Integer maxFires = in.maxFires();
        if (maxFires != null && (maxFires < 1 || maxFires > MAX_FIRES_CAP)) {
            throw IssueApiException.badRequest("max_fires must be between 1 and " + MAX_FIRES_CAP);
        }

        return new ValidatedWakeup(
                parentCommentId,
                instruction,
                kind,
                mode,
                eventTypes,
                filterAgentId,
                filterTaskId,
                filterActorType,
                filterActorId,
                intervalSeconds,
                cronExpression,
                tzStr,
                nextFireAt,
                expiresAt,
                expirySeconds,
                onTimeout,
                conditionJson,
                conditionStateJson,
                maxFires);
    }

    private record ValidatedCondition(String conditionJson, String baselineStateJson, List<String> derivedEvents) {}

    private ValidatedCondition validateCondition(ReadContext ctx, IssueRow issue, WakeupConditionInput cond) {
        String type = cond.type() == null ? "" : cond.type().strip();
        ObjectNode node = json.createObjectNode().put("type", type);
        ObjectNode baseline = json.createObjectNode();
        List<String> derived = new ArrayList<>();

        switch (type) {
            case "issue_field" -> {
                String field = cond.field() == null ? "" : cond.field().strip();
                if (!Set.of("status", "assignee", "priority").contains(field)) {
                    throw IssueApiException.badRequest("condition field must be status, assignee, or priority");
                }
                node.put("field", field);
                if (Boolean.TRUE.equals(cond.anyValue())) {
                    node.put("any_value", true);
                } else {
                    if (cond.equals() == null || cond.equals().isBlank()) {
                        throw IssueApiException.badRequest("condition equals or any_value is required");
                    }
                    node.put("equals", cond.equals().strip());
                }
                String currentVal = switch (field) {
                    case "status" -> issue.status();
                    case "priority" -> issue.priority();
                    case "assignee" -> issue.assigneeId() == null ? "" : issue.assigneeId().toString();
                    default -> "";
                };
                baseline.put("value", currentVal);
                derived.add(switch (field) {
                    case "status" -> "issue.status_changed";
                    case "assignee" -> "issue.assigned";
                    default -> "issue.updated";
                });
            }
            case "children_done" -> {
                if (cond.stage() != null) {
                    node.put("stage", cond.stage());
                }
                derived.add("sub_issue.completed");
            }
            case "pull_request" -> {
                String event = cond.event() == null ? "" : cond.event().strip();
                if (!Set.of("opened", "merged", "closed", "checks_finished", "conflicts").contains(event)) {
                    throw IssueApiException.badRequest("invalid pull_request condition event");
                }
                node.put("event", event);
                if (cond.conclusion() != null && !cond.conclusion().isBlank()) {
                    node.put("conclusion", cond.conclusion().strip());
                }
                derived.addAll(List.of(
                        "pull_request.opened",
                        "pull_request.updated",
                        "pull_request.merged",
                        "pull_request.closed"));
            }
            case "other_issue" -> {
                UUID otherId = IssueJsonSupport.parseUuidOrBadRequest(cond.issueId(), "condition.issue_id");
                if (otherId.equals(issue.id())) {
                    throw IssueApiException.badRequest("other_issue condition must reference a different issue");
                }
                IssueRow other = projection.loadIssueById(ctx, otherId);
                if (other == null) {
                    throw IssueApiException.badRequest("condition target issue not found");
                }
                node.put("issue_id", otherId.toString());
                String event = (cond.event() == null || cond.event().isBlank()) ? "done" : cond.event().strip();
                if (!Set.of("done", "closed", "status_changed").contains(event)) {
                    throw IssueApiException.badRequest("invalid other_issue condition event");
                }
                node.put("event", event);
                baseline.put("status", other.status());
            }
            default -> throw IssueApiException.badRequest("unsupported condition type");
        }
        return new ValidatedCondition(node.toString(), baseline.toString(), derived);
    }

    private Instant computeRearmNextFireAt(StoredWakeup w, String fireAtOverride, Instant now) {
        return switch (w.kind()) {
            case "event" -> null;
            case "at" -> {
                Instant target = (fireAtOverride != null && !fireAtOverride.isBlank())
                        ? parseRfc3339(fireAtOverride, "fire_at")
                        : w.nextFireAt();
                if (target == null || !target.isAfter(now)) {
                    throw IssueApiException.badRequest("fire_at must be in the future to re-enable an 'at' wakeup");
                }
                yield target;
            }
            case "every" -> now.plusSeconds(w.intervalSeconds() == null ? 60L : w.intervalSeconds());
            case "cron" -> CronSchedule.parse(w.cronExpression()).nextAfter(now, ZoneId.of(w.timezone()));
            default -> null;
        };
    }

    private TaskRecord enqueueWakeupRun(
            UUID workspaceId,
            IssueRow issue,
            UUID wakeupId,
            String systemRule,
            UUID targetAgentId,
            UUID originatorUserId,
            boolean isLeaderTask,
            UUID squadId,
            String instruction,
            List<String> eventTypes) {
        TaskRecord created = taskQueue.enqueueIssueTask(new IssueTaskEnqueueRequest(
                workspaceId,
                issue.id(),
                targetAgentId,
                issue.priority(),
                RunOrigin.NAMED,
                originatorUserId,
                null,
                List.of(),
                false,
                isLeaderTask,
                squadId,
                instruction,
                issue.status(),
                null,
                false,
                false,
                null,
                null,
                false));

        ObjectNode wakeupCtx = json.createObjectNode().put("wakeup_id", wakeupId.toString());
        if (systemRule != null && !systemRule.isEmpty()) {
            wakeupCtx.put("wakeup_system", systemRule);
        }
        ObjectNode evidence = wakeupCtx.putObject("wakeup_evidence");
        ArrayNode facts = evidence.putArray("facts");
        for (String ev : eventTypes) {
            facts.addObject().put("event_type", ev);
        }
        jdbc.sql("""
                UPDATE agent_task_queue
                SET context = COALESCE(context, '{}'::jsonb) || ?::jsonb
                WHERE id = ?
                """)
                .params(wakeupCtx.toString(), created.id())
                .update();
        return taskQueue.getTask(created.id());
    }

    private void consumeRuleReceiptsAndAdvance(UUID wakeupId, long revision, boolean onceMode, UUID taskId) {
        jdbc.sql("""
                UPDATE issue_wakeup_receipt
                SET task_id = ?, processed_at = now()
                WHERE wakeup_id = ? AND revision = ? AND processed_at IS NULL
                """)
                .params(taskId, wakeupId, revision)
                .update();
        jdbc.sql("""
                UPDATE issue_wakeup
                SET enabled = CASE WHEN ? THEN FALSE ELSE enabled END,
                    last_task_id = ?,
                    fire_count = fire_count + 1,
                    last_error = NULL,
                    updated_at = clock_timestamp()
                WHERE id = ?
                """)
                .params(!onceMode ? false : true, taskId, wakeupId)
                .update();
    }

    private record StoredWakeup(
            UUID id,
            UUID workspaceId,
            UUID issueId,
            UUID agentId,
            UUID createdBy,
            String kind,
            String mode,
            Long intervalSeconds,
            String cronExpression,
            String timezone,
            Instant nextFireAt,
            Instant expiresAt,
            Long expirySeconds,
            String instruction,
            String systemRule,
            long revision) {}

    private StoredWakeup lockWakeupForIssue(IssueRow issue, UUID wakeupId) {
        StoredWakeup row = jdbc.sql(LOCK_ISSUE_WAKEUP)
                .param("id", wakeupId)
                .query((rs, i) -> new StoredWakeup(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("created_by", UUID.class),
                        rs.getString("kind"),
                        rs.getString("mode"),
                        rs.getObject("interval_seconds", Long.class),
                        rs.getString("cron_expression"),
                        rs.getString("timezone"),
                        toInstant(rs.getTimestamp("next_fire_at")),
                        toInstant(rs.getTimestamp("expires_at")),
                        rs.getObject("expiry_seconds", Long.class),
                        rs.getString("instruction"),
                        rs.getString("system_rule"),
                        rs.getLong("revision")))
                .optional()
                .orElse(null);
        if (row == null || !issue.id().equals(row.issueId()) || !issue.workspaceId().equals(row.workspaceId())) {
            throw IssueApiException.notFound("wakeup not found");
        }
        return row;
    }

    private IssueRow lockWakeupIssueOrThrow(UUID workspaceId, UUID issueId) {
        IssueRow locked = jdbc.sql(LOCK_WAKEUP_ISSUE)
                .param("id", issueId)
                .query(projection::readIssueRow)
                .optional()
                .orElse(null);
        if (locked == null || !workspaceId.equals(locked.workspaceId())) {
            throw IssueApiException.notFound("issue not found");
        }
        return locked;
    }

    private void lockSourceTaskOrThrow(UUID sourceTaskId, UUID issueId) {
        try {
            UUID locked = jdbc.sql(LOCK_WAKEUP_SOURCE_TASK)
                    .param("id", sourceTaskId)
                    .param("issue_id", issueId)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional()
                    .orElse(null);
            if (locked == null) {
                throw IssueApiException.forbidden("source task does not belong to this issue");
            }
        } catch (DataAccessException e) {
            throw IssueApiException.conflict("wakeup_source_busy", "source run is changing; retry registration");
        }
    }

    private List<CancelledWakeupTask> cancelUnstartedTasksForWakeupInTx(UUID wakeupId) {
        return jdbc.sql(CANCEL_UNSTARTED_WAKEUP_TASKS)
                .param("wakeup_id", wakeupId.toString())
                .query((rs, i) -> new CancelledWakeupTask(
                        rs.getObject("id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("issue_id", UUID.class)))
                .list();
    }

    private void requireCanManageWakeup(UUID workspaceId, UUID memberId, StoredWakeup w) {
        if (w.systemRule() != null) {
            if (!actors.isActiveNonGuestMember(workspaceId, memberId)) {
                throw IssueApiException.forbidden("wakeup permission denied");
            }
            return;
        }
        if (memberId != null && (memberId.equals(w.createdBy()) || isWorkspaceAdmin(workspaceId, memberId))) {
            return;
        }
        throw IssueApiException.forbidden("wakeup permission denied");
    }

    private UUID resolveWakeupTargetAgent(IssueRow issue, StoredWakeup w) {
        if (w.systemRule() != null) {
            return workflows.resolveAssigneeAgentId(issue.workspaceId(), issue.assigneeType(), issue.assigneeId());
        }
        return w.agentId();
    }

    private UUID requireHumanOriginator(HttpServletRequest request, ReadContext ctx) {
        InvokeOriginator originator = actors.invokeOriginator(request, ctx);
        if (!originator.allowed() || originator.userId() == null) {
            throw IssueApiException.forbidden("a human originator is required");
        }
        return originator.userId();
    }

    private void verifyAgentExistsAndInvokable(UUID workspaceId, UUID memberId, UUID agentId) {
        Boolean exists = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM agent
                    WHERE id = ? AND workspace_id = ? AND kind = 'user' AND archived_at IS NULL
                )
                """)
                .params(agentId, workspaceId)
                .query(Boolean.class)
                .single();
        if (!Boolean.TRUE.equals(exists)) {
            throw IssueApiException.badRequest("agent not found or archived");
        }
        if (!actors.invokableAgentIdsForUser(workspaceId, memberId, List.of(agentId)).contains(agentId)) {
            throw IssueApiException.forbidden("wakeup_agent_not_invocable", "you do not have permission to invoke this agent");
        }
    }

    private boolean isWorkspaceAdmin(UUID workspaceId, UUID userId) {
        return Boolean.TRUE.equals(jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM member
                    WHERE workspace_id = ? AND user_id = ? AND role IN ('owner', 'admin')
                )
                """)
                .params(workspaceId, userId)
                .query(Boolean.class)
                .single());
    }

    private Set<UUID> accessibleAgentIds(HttpServletRequest request, ReadContext ctx) {
        Actor actor = actors.resolveActor(request, ctx);
        Set<UUID> out = new HashSet<>();
        if (actor.isAgent() && actor.id() != null) {
            out.add(actor.id());
        }
        UUID viewer = actor.userId();
        List<UUID> rows = jdbc.sql("""
                SELECT a.id
                FROM agent a
                WHERE a.workspace_id = :ws
                  AND a.archived_at IS NULL
                  AND (
                      a.visibility = 'workspace'
                      OR (:viewer::uuid IS NOT NULL AND a.owner_id = :viewer::uuid)
                      OR (a.permission_mode = 'public_to' AND EXISTS (
                          SELECT 1 FROM agent_invocation_target t
                          WHERE t.agent_id = a.id
                            AND (t.target_type = 'workspace'
                                 OR (:viewer::uuid IS NOT NULL AND t.target_type = 'member' AND t.target_id = :viewer::uuid))
                      ))
                  )
                """)
                .param("ws", ctx.workspaceId())
                .param("viewer", viewer, Types.OTHER)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .list();
        out.addAll(rows);
        return out;
    }

    private void publishWakeupsChanged(UUID workspaceId, UUID issueId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        if (issueId != null) {
            payload.put("issue_id", issueId.toString());
        }
        actors.publishRealtimeOnly(
                new WorkspaceEvent("issue:wakeups_changed", workspaceId, "system", null, payload, null));
    }

    private static IssueApiException mapWakeupDispatchException(TaskQueueException e) {
        int st = e.httpStatus();
        if (st == 403) {
            return IssueApiException.forbidden("wakeup_agent_not_invocable", e.getMessage());
        }
        if (st == 409) {
            return IssueApiException.conflict(e.getMessage());
        }
        return IssueApiException.badRequest(e.getMessage());
    }

    private ObjectNode mapWakeupRow(ResultSet rs) throws SQLException {
        ObjectNode node = json.createObjectNode();
        node.put("id", uuidStrOrEmpty(rs.getObject("id", UUID.class)));
        node.put("workspace_id", uuidStrOrEmpty(rs.getObject("workspace_id", UUID.class)));
        node.put("issue_id", uuidStrOrEmpty(rs.getObject("issue_id", UUID.class)));
        putUuidOrNull(node, "agent_id", rs.getObject("agent_id", UUID.class));
        putUuidOrNull(node, "created_by", rs.getObject("created_by", UUID.class));
        putUuidOrNull(node, "source_task_id", rs.getObject("source_task_id", UUID.class));
        putUuidOrNull(node, "parent_comment_id", rs.getObject("parent_comment_id", UUID.class));
        node.put("instruction", Objects.toString(rs.getString("instruction"), ""));
        node.put("kind", Objects.toString(rs.getString("kind"), ""));
        node.put("mode", Objects.toString(rs.getString("mode"), ""));
        ArrayNode eventsArr = node.putArray("event_types");
        for (String ev : readTextArray(rs.getArray("event_types"))) {
            eventsArr.add(ev);
        }
        putUuidOrNull(node, "filter_agent_id", rs.getObject("filter_agent_id", UUID.class));
        putUuidOrNull(node, "filter_task_id", rs.getObject("filter_task_id", UUID.class));
        putStringOrNull(node, "filter_actor_type", rs.getString("filter_actor_type"));
        putUuidOrNull(node, "filter_actor_id", rs.getObject("filter_actor_id", UUID.class));
        putLongOrNull(node, "interval_seconds", rs.getObject("interval_seconds", Long.class));
        putStringOrNull(node, "cron_expression", rs.getString("cron_expression"));
        node.put("timezone", Objects.toString(rs.getString("timezone"), "UTC"));
        putStringOrNull(node, "next_fire_at", ReadContext.timestamp(rs.getTimestamp("next_fire_at")));
        node.put("enabled", rs.getBoolean("enabled"));
        putStringOrNull(node, "disabled_at", ReadContext.timestamp(rs.getTimestamp("disabled_at")));
        node.put("revision", rs.getLong("revision"));
        putUuidOrNull(node, "last_task_id", rs.getObject("last_task_id", UUID.class));
        putStringOrNull(node, "last_error", rs.getString("last_error"));
        node.put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")));
        node.put("updated_at", ReadContext.timestamp(rs.getTimestamp("updated_at")));
        putStringOrNull(node, "expires_at", ReadContext.timestamp(rs.getTimestamp("expires_at")));
        putLongOrNull(node, "expiry_seconds", rs.getObject("expiry_seconds", Long.class));
        putStringOrNull(node, "on_timeout", rs.getString("on_timeout"));
        putStringOrNull(node, "timed_out_at", ReadContext.timestamp(rs.getTimestamp("timed_out_at")));
        node.set("condition", parseJsonOrNullNode(rs.getString("condition")));
        putIntOrNull(node, "max_fires", rs.getObject("max_fires", Integer.class));
        node.put("fire_count", rs.getInt("fire_count"));
        putStringOrNull(node, "paused_reason", rs.getString("paused_reason"));
        return node;
    }

    private ObjectNode mapIssueWakeupListRow(ResultSet rs) throws SQLException {
        ObjectNode node = mapWakeupRow(rs);
        node.put("agent_name", Objects.toString(rs.getString("agent_name"), ""));
        putStringOrNull(node, "filter_agent_name", rs.getString("filter_agent_name"));
        node.put("filter_actor_name", Objects.toString(rs.getString("filter_actor_name"), ""));
        putStringOrNull(node, "last_task_status", rs.getString("last_task_status"));
        node.put("created_by_agent", rs.getBoolean("created_by_agent"));
        putStringOrNull(node, "created_by_name", rs.getString("created_by_name"));
        putUuidOrNull(node, "source_agent_id", rs.getObject("source_agent_id", UUID.class));
        putStringOrNull(node, "source_agent_name", rs.getString("source_agent_name"));
        return node;
    }

    private ObjectNode mapWakeupSummaryRow(ResultSet rs) throws SQLException {
        ObjectNode node = json.createObjectNode();
        node.put("issue_id", uuidStrOrEmpty(rs.getObject("issue_id", UUID.class)));
        node.put("id", uuidStrOrEmpty(rs.getObject("id", UUID.class)));
        putUuidOrNull(node, "agent_id", rs.getObject("agent_id", UUID.class));
        node.put("agent_name", Objects.toString(rs.getString("agent_name"), ""));
        node.put("kind", Objects.toString(rs.getString("kind"), ""));
        node.put("mode", Objects.toString(rs.getString("mode"), ""));
        ArrayNode eventsArr = node.putArray("event_types");
        for (String ev : readTextArray(rs.getArray("event_types"))) {
            eventsArr.add(ev);
        }
        putStringOrNull(node, "filter_actor_type", rs.getString("filter_actor_type"));
        putUuidOrNull(node, "filter_actor_id", rs.getObject("filter_actor_id", UUID.class));
        node.put("filter_actor_name", Objects.toString(rs.getString("filter_actor_name"), ""));
        putUuidOrNull(node, "filter_task_id", rs.getObject("filter_task_id", UUID.class));
        putStringOrNull(node, "filter_agent_name", rs.getString("filter_agent_name"));
        putLongOrNull(node, "interval_seconds", rs.getObject("interval_seconds", Long.class));
        putStringOrNull(node, "cron_expression", rs.getString("cron_expression"));
        node.put("timezone", Objects.toString(rs.getString("timezone"), "UTC"));
        putStringOrNull(node, "next_fire_at", ReadContext.timestamp(rs.getTimestamp("next_fire_at")));
        putStringOrNull(node, "expires_at", ReadContext.timestamp(rs.getTimestamp("expires_at")));
        node.set("condition", parseJsonOrNullNode(rs.getString("condition")));
        node.put("active_count", rs.getLong("active_count"));
        node.put("event_count", rs.getLong("event_count"));
        return node;
    }

    private JsonNode parseJsonObject(String raw) {
        if (raw == null || raw.isBlank()) {
            return json.createObjectNode();
        }
        try {
            JsonNode n = json.readTree(raw);
            return n != null && n.isObject() ? n : json.createObjectNode();
        } catch (JsonProcessingException e) {
            return json.createObjectNode();
        }
    }

    private JsonNode parseJsonOrNullNode(String raw) {
        if (raw == null || raw.isBlank()) {
            return json.nullNode();
        }
        try {
            return json.readTree(raw);
        } catch (JsonProcessingException e) {
            return json.nullNode();
        }
    }

    private static <T> T readStrictJson(
            HttpServletRequest request, int maxBytes, Class<T> type, String errorMessage) {
        byte[] raw = IssueJsonSupport.readBoundedBytes(request, maxBytes, errorMessage);
        if (raw.length == 0) {
            throw IssueApiException.badRequest(errorMessage);
        }
        try {
            return STRICT_DISALLOW_UNKNOWN.readerFor(type).readValue(raw);
        } catch (IOException e) {
            throw IssueApiException.badRequest(errorMessage);
        }
    }

    private static <T> T readOptionalStrictJson(
            HttpServletRequest request, int maxBytes, Class<T> type, T fallback, String errorMessage) {
        byte[] raw = IssueJsonSupport.readBoundedBytes(request, maxBytes, errorMessage);
        if (new String(raw, java.nio.charset.StandardCharsets.UTF_8).strip().isEmpty()) {
            return fallback;
        }
        try {
            return STRICT_DISALLOW_UNKNOWN.readerFor(type).readValue(raw);
        } catch (IOException e) {
            throw IssueApiException.badRequest(errorMessage);
        }
    }

    private static Instant parseRfc3339(String raw, String fieldName) {
        try {
            return OffsetDateTime.parse(raw.strip()).toInstant();
        } catch (DateTimeParseException e) {
            throw IssueApiException.badRequest("invalid " + fieldName);
        }
    }

    private static OffsetDateTime toOffset(Instant ts) {
        return ts == null ? null : OffsetDateTime.ofInstant(ts, ZoneOffset.UTC);
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    private static Object hiddenProjectsArray(ReadContext ctx) {
        return ctx.hiddenProjectIds().isEmpty()
                ? null
                : new SqlArrayValue("uuid", ctx.hiddenProjectIds().toArray());
    }

    private static String paramOrDefault(HttpServletRequest req, String name, String def) {
        String v = req.getParameter(name);
        return (v == null || v.isEmpty()) ? def : v;
    }

    private static int parseIntParam(HttpServletRequest req, String name, int def, int min, int max) {
        String raw = req.getParameter(name);
        if (raw == null || raw.isEmpty()) {
            return def;
        }
        try {
            int val = Integer.parseInt(raw);
            if (val < min || val > max) {
                throw IssueApiException.badRequest("invalid pagination");
            }
            return val;
        } catch (NumberFormatException e) {
            throw IssueApiException.badRequest("invalid pagination");
        }
    }

    private static List<String> readTextArray(Array arr) throws SQLException {
        if (arr == null) {
            return List.of();
        }
        Object raw = arr.getArray();
        if (!(raw instanceof Object[] items) || items.length == 0) {
            return List.of();
        }
        List<String> out = new ArrayList<>(items.length);
        for (Object item : items) {
            if (item != null) {
                out.add(item.toString());
            }
        }
        return out;
    }

    private static String uuidStrOrEmpty(UUID id) {
        return id == null ? "" : id.toString();
    }

    private static void putUuidOrNull(ObjectNode node, String key, UUID id) {
        if (id == null) node.putNull(key);
        else node.put(key, id.toString());
    }

    private static void putStringOrNull(ObjectNode node, String key, String val) {
        if (val == null) node.putNull(key);
        else node.put(key, val);
    }

    private static void putLongOrNull(ObjectNode node, String key, Long val) {
        if (val == null) node.putNull(key);
        else node.put(key, val);
    }

    private static void putIntOrNull(ObjectNode node, String key, Integer val) {
        if (val == null) node.putNull(key);
        else node.put(key, val);
    }

    /**
     * Standard 5-field cron evaluator ({@code minute hour day-of-month month day-of-week}).
     */
    static final class CronSchedule {
        private final BitSet minutes;
        private final BitSet hours;
        private final BitSet daysOfMonth;
        private final BitSet months;
        private final BitSet daysOfWeek;
        private final boolean domWildcard;
        private final boolean dowWildcard;

        private CronSchedule(
                BitSet minutes,
                BitSet hours,
                BitSet daysOfMonth,
                BitSet months,
                BitSet daysOfWeek,
                boolean domWildcard,
                boolean dowWildcard) {
            this.minutes = minutes;
            this.hours = hours;
            this.daysOfMonth = daysOfMonth;
            this.months = months;
            this.daysOfWeek = daysOfWeek;
            this.domWildcard = domWildcard;
            this.dowWildcard = dowWildcard;
        }

        static CronSchedule parse(String expr) {
            if (expr == null) {
                throw IssueApiException.badRequest("invalid cron_expression");
            }
            String[] parts = expr.strip().split("\\s+");
            if (parts.length != 5) {
                throw IssueApiException.badRequest("cron_expression must have 5 fields");
            }
            BitSet mins = parseField(parts[0], 0, 59, false);
            BitSet hrs = parseField(parts[1], 0, 23, false);
            BitSet dom = parseField(parts[2], 1, 31, false);
            BitSet mos = parseField(parts[3], 1, 12, false);
            BitSet dow = parseField(parts[4], 0, 7, true);
            return new CronSchedule(
                    mins, hrs, dom, mos, dow, "*".equals(parts[2]), "*".equals(parts[4]));
        }

        Instant nextAfter(Instant after, ZoneId zone) {
            ZonedDateTime cur = ZonedDateTime.ofInstant(after, zone)
                    .truncatedTo(ChronoUnit.MINUTES)
                    .plusMinutes(1);
            ZonedDateTime limit = cur.plusYears(4);
            while (cur.isBefore(limit)) {
                if (!months.get(cur.getMonthValue())) {
                    cur = cur.plusMonths(1).withDayOfMonth(1).withHour(0).withMinute(0);
                    continue;
                }
                if (!matchesDay(cur)) {
                    cur = cur.plusDays(1).withHour(0).withMinute(0);
                    continue;
                }
                if (!hours.get(cur.getHour())) {
                    cur = cur.plusHours(1).withMinute(0);
                    continue;
                }
                if (!minutes.get(cur.getMinute())) {
                    cur = cur.plusMinutes(1);
                    continue;
                }
                return cur.toInstant();
            }
            throw IssueApiException.badRequest("cron_expression has no occurrence within 4 years");
        }

        private boolean matchesDay(ZonedDateTime dt) {
            boolean domMatch = daysOfMonth.get(dt.getDayOfMonth());
            int dowVal = dt.getDayOfWeek().getValue() % 7; // Sunday = 0, Monday = 1 .. Saturday = 6
            boolean dowMatch = daysOfWeek.get(dowVal);
            if (domWildcard && dowWildcard) {
                return true;
            }
            if (domWildcard) {
                return dowMatch;
            }
            if (dowWildcard) {
                return domMatch;
            }
            return domMatch || dowMatch;
        }

        private static BitSet parseField(String field, int min, int max, boolean mapSevenToZero) {
            BitSet bits = new BitSet(max + 1);
            for (String segment : field.split(",")) {
                if (segment.isEmpty()) {
                    throw IssueApiException.badRequest("invalid cron_expression");
                }
                int step = 1;
                String rangePart = segment;
                int slash = segment.indexOf('/');
                if (slash >= 0) {
                    rangePart = segment.substring(0, slash);
                    try {
                        step = Integer.parseInt(segment.substring(slash + 1));
                    } catch (NumberFormatException e) {
                        throw IssueApiException.badRequest("invalid cron_expression");
                    }
                    if (step <= 0) {
                        throw IssueApiException.badRequest("invalid cron_expression");
                    }
                }
                int start;
                int end;
                if ("*".equals(rangePart)) {
                    start = min;
                    end = max;
                } else {
                    int dash = rangePart.indexOf('-');
                    try {
                        if (dash >= 0) {
                            start = Integer.parseInt(rangePart.substring(0, dash));
                            end = Integer.parseInt(rangePart.substring(dash + 1));
                        } else {
                            start = Integer.parseInt(rangePart);
                            end = slash >= 0 ? max : start;
                        }
                    } catch (NumberFormatException e) {
                        throw IssueApiException.badRequest("invalid cron_expression");
                    }
                }
                if (start < min || end > max || start > end) {
                    throw IssueApiException.badRequest("invalid cron_expression");
                }
                for (int v = start; v <= end; v += step) {
                    bits.set(mapSevenToZero && v == 7 ? 0 : v);
                }
            }
            if (bits.isEmpty()) {
                throw IssueApiException.badRequest("invalid cron_expression");
            }
            return bits;
        }
    }
}
