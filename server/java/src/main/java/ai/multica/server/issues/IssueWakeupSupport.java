package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.autopilots.CronEvaluator;
import ai.multica.server.channels.GitHubSnapshotRefresh;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueActorSupport.InvokeOriginator;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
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
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionCallback;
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
            "Sub-issues of this issue have closed; the trigger facts list each stage and which one is next. "
            + "If a later stage is waiting, check that its dependencies are met, then move its sub-issues out of backlog so they start. "
            + "If a sub-issue in the closed stages was cancelled rather than finished, decide whether its work is still needed before advancing. "
            + "When every sub-issue is closed, bring their results together on this issue and move it forward, or mark it ready for review when nothing remains.";

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(IssueWakeupSupport.class);
    private static final int INSTRUCTION_MAX_BYTES = 12_000;
    private static final int SYSTEM_INSTRUCTION_MAX_BYTES = 4_000;
    private static final int NOTE_MAX_CHARS = 500;
    private static final long MAX_SECONDS = 31_536_000L;
    private static final Set<String> VALID_WAKEUP_EVENTS = Set.of(
            "task.queued", "task.dispatched", "task.started", "task.deferred", "task.waiting_local_directory",
            "task.completed", "task.failed", "task.cancelled", "issue.updated", "issue.status_changed",
            "issue.assignee_changed", "issue.parent_changed", "issue.project_changed", "issue.labels_changed",
            "issue.properties_changed", "issue.metadata_changed", "comment.created", "comment.updated",
            "comment.deleted", "comment.resolved", "comment.unresolved", "reaction.added", "reaction.removed",
            "attachment.attached", "attachment.detached");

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
    private static final String DELETE_WAKEUP_RECEIPTS = WAKEUP_SQL.statement("DeleteIssueWakeupReceipts");
    private static final String DELETE_WAKEUP = WAKEUP_SQL.statement("DeleteIssueWakeup");
    private static final String LIST_WAKEUP_RUNS = WAKEUP_SQL.statement("ListWakeupRuns");

    private static final String GET_SYSTEM_WAKEUP = SYSTEM_WAKEUP_SQL.statement("GetSystemWakeup");
    private static final String CUSTOMIZE_SYSTEM_WAKEUP = SYSTEM_WAKEUP_SQL.statement("CustomizeSystemWakeup");
    private static final String APPLY_SYSTEM_WAKEUP_DEFAULT = SYSTEM_WAKEUP_SQL.statement("ApplySystemWakeupDefault");
    private static final String COUNT_CUSTOMIZED_SYSTEM_WAKEUPS =
            SYSTEM_WAKEUP_SQL.statement("CountCustomizedSystemWakeups");
    private static final String MERGE_WORKSPACE_SETTINGS = SYSTEM_WAKEUP_SQL.statement("MergeWorkspaceSettings");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final IssueWorkflowSupport workflows;
    private final IssueChildEvents childEvents;
    private final IssueWakeupDispatcher dispatcher;
    private final WakeupConditions conditions;
    private final WakeupTimeline timeline;
    private final GitHubSnapshotRefresh snapshots;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;

    IssueWakeupSupport(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            IssueWorkflowSupport workflows,
            IssueChildEvents childEvents,
            IssueWakeupDispatcher dispatcher,
            WakeupConditions conditions,
            WakeupTimeline timeline,
            GitHubSnapshotRefresh snapshots,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.actors = actors;
        this.projection = projection;
        this.workflows = workflows;
        this.childEvents = childEvents;
        this.dispatcher = dispatcher;
        this.conditions = conditions;
        this.timeline = timeline;
        this.snapshots = snapshots;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;
    }

    // =========================================================================
    // Request / Response Records
    // =========================================================================

    record WakeupConditionInput(String type, String field, JsonNode value, String assigneeType, String assigneeId,
            String labelId, String propertyId, Integer stage, Boolean eachStage, String event, String issueId,
            String state, String identifier) {}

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
            String at,
            long afterSeconds,
            String expiresAt,
            long expiresInSeconds,
            String onTimeout,
            WakeupConditionInput condition,
            Integer maxFires) {}

    record WakeupEnableInput(long revision, String at, boolean rearm) {}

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
            childEvents.process(workspaceId, parentIssueId);
        } catch (RuntimeException e) {
            LOG.warn("Sub-issue events for {} deferred to the scheduler", parentIssueId, e);
        }
    }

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

        ObjectNode saved = registration(tx -> {
            IssueRow lockedIssue = lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            if (workflows.isTerminalStatus(lockedIssue.workspaceId(), lockedIssue.status())) {
                throw IssueApiException.badRequest("invalid wakeup: issue is closed");
            }
            if (actor.isAgent() && actor.sourceTaskId() != null) {
                lockSourceTaskOrThrow(actor.sourceTaskId(), issue.id());
            }

            verifyAgentExistsAndInvokable(issue.workspaceId(), memberId, agentId);
            ValidatedWakeup validated = validateWakeupInput(ctx, lockedIssue, in);
            if (existingId != null) {
                IssueWakeup existing = lockWakeupForIssue(issue, existingId);
                requireCanManageWakeup(issue.workspaceId(), memberId, existing);
                broadcastCancelledWakeupTasksPostCommit(issue.workspaceId(), cancelUnstartedTasksForWakeupInTx(existingId));
                jdbc.sql(DISCARD_WAKEUP_RECEIPTS).param("id", existingId).update();
            }

            ObjectNode updated = jdbc.sql(existingId == null ? CREATE_ISSUE_WAKEUP : """
                    UPDATE issue_wakeup
                    SET agent_id = :agent_id, created_by = :created_by, source_task_id = :source_task_id, last_task_id = NULL,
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
                        condition_state = '',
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
                    .param("id", existingId == null ? UuidV7.next() : existingId)
                    .param("issue_id", issue.id())
                    .param("workspace_id", issue.workspaceId())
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
                    .param("created_by", memberId)
                    .param("source_task_id", actor.isAgent() ? actor.sourceTaskId() : null, Types.OTHER)
                    .param("max_fires", validated.maxFires(), Types.INTEGER)
                    .query((rs, i) -> mapWakeupRow(rs))
                    .single();
            return registered(updated, actor, memberId, existingId == null ? "wakeup_created" : null);
        });

        publishWakeupsChanged(issue.workspaceId(), issue.id());
        snapshots.onIssueWakeup(issue.id(), saved.path("condition"));
        return saved;
    }

    private ObjectNode registration(TransactionCallback<ObjectNode> save) {
        try {
            return transactions.execute(save);
        } catch (DataAccessException e) {
            if (e.getMostSpecificCause() instanceof SQLException sql) {
                if ("55P03".equals(sql.getSQLState())) {
                    throw IssueApiException.conflict("wakeup_source_busy", "source run is changing; retry registration");
                }
                // guard_issue_wakeup_capacity serializes concurrent admission across the workspace.
                if ("23514".equals(sql.getSQLState())) {
                    for (var limit : List.of("An issue can have at most 32 enabled wakeups",
                            "A workspace can have at most 1000 enabled wakeups")) {
                        if (sql.getMessage().contains(limit)) throw IssueApiException.badRequest("wakeup_capacity_exceeded", limit);
                    }
                }
            }
            throw e;
        }
    }

    private IssueWakeup readRule(UUID id) {
        return jdbc.sql(WAKEUP_SQL.statement("LocklessWakeup")).param("id", id).query(IssueWakeup::read).single();
    }

    private ObjectNode registered(ObjectNode row, Actor actor, UUID member, String action) {
        UUID id = UUID.fromString(row.path("id").asText());
        var rule = readRule(id);
        Instant now = databaseTime();
        if ("checks_finished".equals(row.path("condition").path("event").asText())) {
            conditions.baseline(rule, now);
            rule = readRule(id);
        }
        if (action != null) {
            boolean agent = actor.isAgent() && actor.sourceTaskId() != null;
            timeline.note(rule, action, agent ? "agent" : "member", agent ? actor.id() : member, Map.of());
        }
        if (row.hasNonNull("filter_task_id")) {
            UUID taskId = UUID.fromString(row.path("filter_task_id").asText());
            TaskRecord task = jdbc.sql(LOCK_WAKEUP_SOURCE_TASK).param("id", taskId).param("issue_id", rule.issue())
                    .query((rs, i) -> TaskRecord.fromResultSet(rs)).optional()
                    .orElseThrow(() -> IssueApiException.badRequest("run does not belong to this issue"));
            if (rule.filterAgent() != null && !task.agentId().equals(rule.filterAgent())) {
                throw IssueApiException.badRequest("run and agent filters disagree");
            }
            String event = "task." + task.status();
            if (Set.of("completed", "failed", "cancelled").contains(task.status()) && rule.events().contains(event)) {
                String key = taskId + ":" + task.status();
                ObjectNode payload = json.createObjectNode().put("event_id", key).put("event_type", event).put("version", 1)
                        .put("observed_at", now.toString()).put("registration_snapshot", true)
                        .put("workspace_id", rule.workspace().toString()).put("issue_id", rule.issue().toString())
                        .put("task_id", taskId.toString()).put("source_task_id", taskId.toString()).put("status", task.status())
                        .put("agent_id", task.agentId().toString()).put("actor_type", "agent").put("actor_id", task.agentId().toString());
                payload.put("occurred_at", Objects.toString(task.completedAt(), null));
                putUuidOrNull(payload, "retry_of_task_id", task.retryOfTaskId());
                putUuidOrNull(payload, "rerun_of_task_id", task.rerunOfTaskId());
                rule.record(jdbc, key, event, payload);
                if (rule.once()) jdbc.sql("UPDATE issue_wakeup SET enabled=false WHERE id=?").param(id).update();
            }
        }
        return jdbc.sql(WAKEUP_SQL.statement("LocklessWakeup")).param("id", id).query((rs, i) -> mapWakeupRow(rs)).single();
    }

    ObjectNode disableWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        UUID memberId = requireHumanOriginator(request, ctx);

        record DisableTx(ObjectNode node, List<CancelledWakeupTask> cancelled) {}
        DisableTx out = transactions.execute(tx -> {
            lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            IssueWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            List<CancelledWakeupTask> cancelled = cancelUnstartedTasksForWakeupInTx(wakeupId);
            jdbc.sql(DISCARD_WAKEUP_RECEIPTS).param("id", wakeupId).update();
            boolean wasEnabled = existing.enabled();
            ObjectNode updated = jdbc.sql("""
                    UPDATE issue_wakeup
                    SET enabled = FALSE,
                        disabled_at = COALESCE(disabled_at, clock_timestamp()),
                        updated_at = clock_timestamp()
                    WHERE id = ?
                    RETURNING *
                    """)
                    .param(wakeupId)
                    .query((rs, i) -> mapWakeupRow(rs))
                    .single();
            if (wasEnabled) timeline.note(readRule(wakeupId), "wakeup_disabled", "member", memberId, Map.of());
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
                request, 1_024, WakeupEnableInput.class, new WakeupEnableInput(0, null, false), "invalid enable body");
        UUID memberId = requireHumanOriginator(request, ctx);

        if (in.revision() < 1) throw IssueApiException.badRequest("revision is required");
        Actor actor = actors.resolveActor(request, ctx);
        ObjectNode enabled = registration(tx -> {
            IssueRow lockedIssue = lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            if (workflows.isTerminalStatus(lockedIssue.workspaceId(), lockedIssue.status())) {
                throw IssueApiException.badRequest("invalid wakeup: issue is closed");
            }
            IssueWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            verifyAgentExistsAndInvokable(issue.workspaceId(), memberId, existing.agent());
            if (existing.revision() != in.revision()) throw IssueApiException.conflict("wakeup changed; refresh and retry");
            if (existing.enabled()) {
                if (in.rearm() || in.at() != null) throw IssueApiException.conflict("wakeup changed; refresh and retry");
                return jdbc.sql(LOCK_ISSUE_WAKEUP).param("id", wakeupId).query((rs,i) -> mapWakeupRow(rs)).single();
            }
            if (in.at() != null && !"at".equals(existing.kind())) {
                throw IssueApiException.badRequest("only single-time wakeups accept a new time");
            }
            if (existing.once() && (existing.disabled() == null || existing.lastTask() != null)) {
                if (!in.rearm()) throw IssueApiException.badRequest("consumed one-shot requires explicit rearm");
                if (jdbc.sql("""
                        SELECT EXISTS(SELECT 1 FROM agent_task_queue WHERE issue_id=? AND context->>'wakeup_id'=?
                            AND status IN ('queued','deferred','dispatched','running','waiting_local_directory'))
                        """).params(issue.id(), wakeupId.toString()).query(Boolean.class).single()) {
                    throw IssueApiException.conflict("previous run is still active");
                }
            }
            Instant now = databaseTime();
            Instant nextFireAt = existing.condition() != null ? now : computeRearmNextFireAt(existing, in.at(), now);
            Instant expiresAt = existing.expirySeconds() != null && existing.expirySeconds() > 0
                    ? now.plusSeconds(existing.expirySeconds())
                    : existing.expires();
            if (expiresAt != null && !expiresAt.isAfter(now)) {
                throw IssueApiException.badRequest("expires_at must be in the future and within one year");
            }
            broadcastCancelledWakeupTasksPostCommit(issue.workspaceId(), cancelUnstartedTasksForWakeupInTx(wakeupId));
            jdbc.sql(DISCARD_WAKEUP_RECEIPTS).param("id", wakeupId).update();
            ObjectNode row = jdbc.sql("""
                    UPDATE issue_wakeup
                    SET enabled = TRUE, condition_state='', last_task_id=NULL, created_by=:creator, source_task_id=:source,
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
                    .param("creator", memberId)
                    .param("source", actor.isAgent() ? actor.sourceTaskId() : null, Types.OTHER)
                    .param("next_fire_at", toOffset(nextFireAt), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("expires_at", toOffset(expiresAt), Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> mapWakeupRow(rs))
                    .single();
            return registered(row, actor, memberId, "wakeup_enabled");
        });
        publishWakeupsChanged(issue.workspaceId(), issue.id());
        snapshots.onIssueWakeup(issue.id(), enabled.path("condition"));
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
        if (instruction.getBytes(StandardCharsets.UTF_8).length > INSTRUCTION_MAX_BYTES) {
            throw IssueApiException.badRequest("instruction must be at most " + INSTRUCTION_MAX_BYTES + " bytes");
        }
        UUID memberId = requireHumanOriginator(request, ctx);

        transactions.executeWithoutResult(tx -> {
            lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            IssueWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            verifyAgentExistsAndInvokable(issue.workspaceId(), memberId, existing.agent());
            if (in.revision() == null || in.revision() < 1) throw IssueApiException.badRequest("revision is required");
            if (existing.revision() != in.revision() || !Objects.equals(existing.instruction(), in.expectedInstruction())) {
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
            lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            IssueWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            List<CancelledWakeupTask> tasks = cancelUnstartedTasksForWakeupInTx(wakeupId);
            timeline.note(readRule(wakeupId), "wakeup_deleted", "member", memberId, Map.of());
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
        if (note.isEmpty() || note.codePointCount(0, note.length()) > NOTE_MAX_CHARS) {
            throw IssueApiException.badRequest("note must contain 1–" + NOTE_MAX_CHARS + " characters");
        }
        Actor actor = actors.resolveActor(request, ctx);
        if (!actor.isAgent() || actor.sourceTaskId() == null) {
            throw IssueApiException.forbidden("only the run a wakeup started can check in");
        }

        transactions.executeWithoutResult(tx -> {
            record TaskCheck(UUID agentId, UUID issueId, String context, String status) {}
            TaskCheck taskRow = jdbc.sql("""
                    SELECT agent_id, issue_id, context::text AS context, status
                    FROM agent_task_queue
                    WHERE id = ?
                    FOR UPDATE
                    """)
                    .param(actor.sourceTaskId())
                    .query((rs, i) -> new TaskCheck(
                            rs.getObject("agent_id", UUID.class),
                            rs.getObject("issue_id", UUID.class),
                            rs.getString("context"), rs.getString("status")))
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
            if (!"running".equals(taskRow.status())) throw IssueApiException.conflict("only a running check can check in");
            var rule = jdbc.sql(WAKEUP_SQL.statement("LocklessWakeup")).param("id", wakeupId).query(IssueWakeup::read)
                    .optional().filter(w -> issue.id().equals(w.issue()) && issue.workspaceId().equals(w.workspace()))
                    .orElseThrow(() -> IssueApiException.notFound("wakeup not found"));
            if (!rule.scheduled()) throw IssueApiException.badRequest("check-ins are for scheduled checks; post a comment instead");
            ObjectNode checkinObj = json.createObjectNode();
            checkinObj.put("note", note);
            checkinObj.put("at", databaseTime().truncatedTo(ChronoUnit.SECONDS).toString());
            String patch = json.createObjectNode().set("wakeup_checkin", checkinObj).toString();
            jdbc.sql("""
                    UPDATE agent_task_queue
                    SET context = COALESCE(context, '{}'::jsonb) || ?::jsonb
                    WHERE id = ?
                    """)
                    .params(patch, actor.sourceTaskId())
                    .update();
            timeline.note(rule, "wakeup_checkin", "agent", actor.id(), Map.of("note", note, "task_id", actor.sourceTaskId()));
        });
        publishWakeupsChanged(issue.workspaceId(), issue.id());
    }

    void triggerWakeup(HttpServletRequest request, ReadContext ctx, String issueKey, String wakeupIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID wakeupId = IssueJsonSupport.parseUuidOrBadRequest(wakeupIdRaw, "wakeup id");
        UUID memberId = requireHumanOriginator(request, ctx);
        Actor actor = actors.resolveActor(request, ctx);

        IssueWakeup rule = transactions.execute(tx -> {
            IssueRow lockedIssue = lockWakeupIssueOrThrow(issue.workspaceId(), issue.id());
            if (workflows.isTerminalStatus(lockedIssue.workspaceId(), lockedIssue.status())) {
                throw IssueApiException.badRequest("issue is closed");
            }
            IssueWakeup existing = lockWakeupForIssue(issue, wakeupId);
            requireCanManageWakeup(issue.workspaceId(), memberId, existing);
            var w = existing;
            if (w.disabled() != null) throw IssueApiException.badRequest("turn the wakeup on first");
            verifyAgentExistsAndInvokable(issue.workspaceId(), memberId, w.agent());
            String key = "manual:" + UuidV7.next();
            w.record(jdbc, key, "wakeup.manual", json.createObjectNode().put("event_id", key)
                    .put("requested_at", databaseTime().truncatedTo(ChronoUnit.SECONDS).toString())
                    .put("actor_type", "member").put("actor_id", memberId.toString()));
            return w;
        });
        dispatcher.immediate(rule);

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
        if (nextInstruction.getBytes(StandardCharsets.UTF_8).length > SYSTEM_INSTRUCTION_MAX_BYTES) {
            throw IssueApiException.badRequest(
                    "instruction must be at most " + SYSTEM_INSTRUCTION_MAX_BYTES + " bytes");
        }

        transactions.executeWithoutResult(tx -> {
            ObjectNode patch = json.createObjectNode();
            if (in.enabled() != null) patch.put("system_wakeup_child_done", nextEnabled);
            if (in.instruction() != null) patch.put("system_wakeup_child_done_instruction", nextInstruction);

            jdbc.sql(MERGE_WORKSPACE_SETTINGS)
                    .param("id", ctx.workspaceId())
                    .param("patch", patch.toString(), Types.OTHER)
                    .update();

            if (in.enabled() != null) {
                jdbc.sql(APPLY_SYSTEM_WAKEUP_DEFAULT)
                        .param("workspace_id", ctx.workspaceId())
                        .param("system_rule", SYSTEM_RULE_CHILD_DONE)
                        .param("enabled", nextEnabled)
                        .query(IssueWakeup::read).list().forEach(this::applyChildRule);
            }
        });
        publishWakeupsChanged(ctx.workspaceId(), null);
        return listWorkspaceSystemWakeups(ctx);
    }

    private void applyChildRule(IssueWakeup rule) {
        if (rule.enabled()) {
            conditions.saveState(rule.id(), conditions.baselineChildren(rule.workspace(), rule.issue(), false), null);
        } else {
            jdbc.sql(DISCARD_WAKEUP_RECEIPTS).param("id", rule.id()).update();
            broadcastCancelledWakeupTasksPostCommit(rule.workspace(), cancelUnstartedTasksForWakeupInTx(rule.id()));
        }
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
                && in.instruction().strip().getBytes(StandardCharsets.UTF_8).length > SYSTEM_INSTRUCTION_MAX_BYTES) {
            throw IssueApiException.badRequest(
                    "instruction must be at most " + SYSTEM_INSTRUCTION_MAX_BYTES + " bytes");
        }

        transactions.executeWithoutResult(tx -> {
            lockWakeupIssueOrThrow(parent.workspaceId(), parent.id());
            childEvents.ensure(parent);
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
            lockWakeupForIssue(parent, sys.id());
            jdbc.sql(CUSTOMIZE_SYSTEM_WAKEUP)
                    .param("id", sys.id())
                    .param("enabled", nextEnabled)
                    .param("instruction", nextInstruction)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();
            if (!nextEnabled || !sys.enabled()) applyChildRule(readRule(sys.id()));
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
            Integer maxFires) {}

    private ValidatedWakeup validateWakeupInput(ReadContext ctx, IssueRow issue, WakeupInput in) {
        String instruction = in.instruction() == null ? "" : in.instruction().strip();
        if (instruction.isEmpty()) {
            throw IssueApiException.badRequest("instruction is required");
        }
        if (instruction.getBytes(StandardCharsets.UTF_8).length > INSTRUCTION_MAX_BYTES) {
            throw IssueApiException.badRequest("instruction must be at most " + INSTRUCTION_MAX_BYTES + " bytes");
        }

        String kind = in.kind() == null ? "" : in.kind().strip();
        if (!Set.of("event", "at", "every", "cron").contains(kind)) {
            throw IssueApiException.badRequest("kind must be event, at, every, or cron");
        }

        String mode = in.mode() == null || in.mode().isBlank()
                ? (Set.of("every", "cron").contains(kind) ? "continuous" : "once")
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
        try {
            ZoneId.of(tzStr);
        } catch (Exception e) {
            throw IssueApiException.badRequest("invalid timezone");
        }

        UUID parentCommentId = null;
        if (in.parentCommentId() != null && !in.parentCommentId().isBlank()) {
            parentCommentId = IssueJsonSupport.parseUuidOrBadRequest(in.parentCommentId(), "parent_comment_id");
            Boolean commentOk = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM comment
                        WHERE id = ? AND issue_id = ? AND deleted_at IS NULL
                    )
                    """)
                    .params(parentCommentId, issue.id())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(commentOk)) {
                throw IssueApiException.badRequest("parent_comment_id not found on this issue");
            }
        }

        Instant now = databaseTime();
        List<String> eventTypes = new ArrayList<>();
        Long intervalSeconds = null;
        String cronExpression = null;
        Instant nextFireAt = null;

        String conditionJson = null;
        boolean hasCron = in.cronExpression() != null && !in.cronExpression().isEmpty();
        boolean hasInterval = in.intervalSeconds() != null && in.intervalSeconds() != 0;
        boolean hasTime = in.at() != null || in.afterSeconds() != 0;
        boolean events = in.eventTypes() != null && !in.eventTypes().isEmpty();
        if (in.condition() != null && !"event".equals(kind)) throw IssueApiException.badRequest("conditions use kind event");

        switch (kind) {
            case "event" -> {
                if (hasTime || hasInterval || hasCron) throw IssueApiException.badRequest("event wakeups cannot contain a schedule");
                if (in.condition() != null) {
                    if (events) throw IssueApiException.badRequest("a condition cannot be combined with events or filters");
                    conditionJson = validateCondition(issue, in.condition(), eventTypes).toString();
                    nextFireAt = now;
                } else {
                    if (!events || in.eventTypes().size() > VALID_WAKEUP_EVENTS.size()) {
                        throw IssueApiException.badRequest("select at least one supported event");
                    }
                    for (String event : in.eventTypes()) {
                        if (event == null || !VALID_WAKEUP_EVENTS.contains(event)) {
                            throw IssueApiException.badRequest("unsupported event: " + event);
                        }
                        eventTypes.add(event);
                    }
                }
            }
            case "at" -> {
                if ((in.at() == null) == (in.afterSeconds() == 0) || in.afterSeconds() < 0 || in.afterSeconds() > MAX_SECONDS) {
                    throw IssueApiException.badRequest("provide at or after_seconds (1–31536000)");
                }
                if (hasInterval || hasCron) throw IssueApiException.badRequest("incompatible schedule fields");
                nextFireAt = in.at() == null ? now.plusSeconds(in.afterSeconds()) : parseRfc3339(in.at(), "at");
            }
            case "every" -> {
                if (!hasInterval || in.intervalSeconds() < 60 || in.intervalSeconds() > MAX_SECONDS || hasCron || hasTime) {
                    throw IssueApiException.badRequest("every requires continuous mode and interval_seconds between 60 and 31536000");
                }
                intervalSeconds = in.intervalSeconds();
                nextFireAt = now.plusSeconds(intervalSeconds);
            }
            case "cron" -> {
                if (!hasCron || hasTime || hasInterval) throw IssueApiException.badRequest("cron requires continuous mode without other schedule fields");
                cronExpression = in.cronExpression().strip();
                nextFireAt = nextCron(cronExpression, tzStr, now);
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

        boolean filters = filterActorId != null || filterAgentId != null || filterTaskId != null;
        if (!"event".equals(kind) && (events || filters)) throw IssueApiException.badRequest("time wakeup cannot contain event filters");
        if (conditionJson != null && filters) throw IssueApiException.badRequest("a condition cannot be combined with events or filters");
        if (filterActorId != null && (filterAgentId != null || filterTaskId != null
                || eventTypes.stream().anyMatch(ev -> ev.startsWith("task.")))) {
            throw IssueApiException.badRequest("choose an actor filter or agent/run filters");
        }
        if (filterTaskId != null && eventTypes.stream().anyMatch(ev -> !ev.startsWith("task."))) {
            throw IssueApiException.badRequest("task filter requires task events");
        }
        if (filterAgentId != null && filterTaskId == null && eventTypes.stream().noneMatch(ev -> ev.startsWith("task."))) {
            filterActorType = "agent";
            filterActorId = filterAgentId;
            filterAgentId = null;
        }
        if ((filterActorId != null && !validAssignee(ctx.workspaceId(), filterActorType, filterActorId))
                || (filterAgentId != null && !validAssignee(ctx.workspaceId(), "agent", filterAgentId))) {
            throw IssueApiException.forbidden("wakeup permission denied");
        }
        Instant expiresAt = null;
        Long expirySeconds = null;
        boolean deadline = in.expiresAt() != null || in.expiresInSeconds() != 0;
        String onTimeout = in.onTimeout() == null || in.onTimeout().isBlank() ? null : in.onTimeout();
        if (onTimeout != null && !Set.of("end", "wake").contains(onTimeout)) throw IssueApiException.badRequest("on_timeout must be end or wake");
        if ("at".equals(kind) && (deadline || onTimeout != null)) throw IssueApiException.badRequest("a single-time wakeup takes no deadline");
        if (in.expiresAt() != null && in.expiresInSeconds() != 0) throw IssueApiException.badRequest("provide expires_at or expires_in_seconds, not both");
        if (!deadline && onTimeout != null) throw IssueApiException.badRequest("on_timeout requires a deadline");
        if ("wake".equals(onTimeout) && !"event".equals(kind)) throw IssueApiException.badRequest("only event wakeups can wake the target on timeout");
        if (deadline && onTimeout == null) onTimeout = "end";
        if (in.expiresAt() != null) {
            expiresAt = parseRfc3339(in.expiresAt(), "expires_at");
            if (!expiresAt.isAfter(now) || expiresAt.isAfter(now.plusSeconds(MAX_SECONDS))) {
                throw IssueApiException.badRequest("expires_at must be in the future and within one year");
            }
        } else if (in.expiresInSeconds() != 0) {
            if (in.expiresInSeconds() < 60 || in.expiresInSeconds() > MAX_SECONDS) {
                throw IssueApiException.badRequest("expires_in_seconds must be between 60 and 31536000");
            }
            expirySeconds = in.expiresInSeconds();
            expiresAt = now.plusSeconds(expirySeconds);
        }
        Integer maxFires = in.maxFires();
        if (maxFires != null && maxFires == 0) maxFires = null;
        if (maxFires != null && (maxFires < 1 || maxFires > 1000 || !"continuous".equals(mode))) {
            throw IssueApiException.badRequest("max_fires must be 1–1000 on a repeating rule");
        }
        if (maxFires == null && "event".equals(kind) && "continuous".equals(mode)) maxFires = 20;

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
                maxFires);
    }

    private boolean validAssignee(UUID workspace, String type, UUID id) {
        String query = switch (Objects.toString(type, "")) {
            case "member" -> "SELECT EXISTS(SELECT 1 FROM member WHERE workspace_id=? AND user_id=?)";
            case "agent" -> "SELECT EXISTS(SELECT 1 FROM agent WHERE workspace_id=? AND id=?)";
            case "squad" -> "SELECT EXISTS(SELECT 1 FROM squad WHERE workspace_id=? AND id=?)";
            default -> throw IssueApiException.badRequest("assignee_type must be member, agent or squad");
        };
        return jdbc.sql(query).params(workspace, id).query(Boolean.class).single();
    }

    private ObjectNode validateCondition(IssueRow issue, WakeupConditionInput c, List<String> hints) {
        ObjectNode out = json.createObjectNode().put("type", c.type());
        UUID workspace = issue.workspaceId();
        switch (Objects.toString(c.type(), "")) {
            case "issue_field" -> {
                out.put("field", c.field());
                switch (Objects.toString(c.field(), "")) {
                    case "status" -> {
                        if (c.value() == null || !c.value().isTextual() || c.value().asText().isEmpty()) {
                            throw IssueApiException.badRequest("status value must be a status key");
                        }
                        if (!IssueWorkflowSupport.CANONICAL_STATUSES.contains(c.value().asText())
                                && !jdbc.sql("SELECT EXISTS(SELECT 1 FROM issue_status WHERE workspace_id=? AND key=?)")
                                .params(workspace, c.value().asText()).query(Boolean.class).single()) {
                            throw IssueApiException.badRequest("unknown status");
                        }
                        out.set("value", c.value());
                        hints.add("issue.status_changed");
                    }
                    case "assignee" -> {
                        UUID id = IssueJsonSupport.parseUuidOrBadRequest(c.assigneeId(), "assignee_id");
                        if (!validAssignee(workspace, c.assigneeType(), id)) throw IssueApiException.badRequest("unknown assignee");
                        out.put("assignee_type", c.assigneeType()).put("assignee_id", id.toString());
                        hints.add("issue.assignee_changed");
                    }
                    case "label" -> {
                        UUID id = IssueJsonSupport.parseUuidOrBadRequest(c.labelId(), "label_id");
                        if (!jdbc.sql("SELECT EXISTS(SELECT 1 FROM issue_label WHERE workspace_id=? AND id=?)")
                                .params(workspace, id).query(Boolean.class).single()) throw IssueApiException.badRequest("unknown label");
                        out.put("label_id", id.toString());
                        hints.add("issue.labels_changed");
                    }
                    case "property" -> {
                        UUID id = IssueJsonSupport.parseUuidOrBadRequest(c.propertyId(), "property_id");
                        if (!jdbc.sql("SELECT EXISTS(SELECT 1 FROM issue_property WHERE workspace_id=? AND id=? AND archived_at IS NULL)")
                                .params(workspace, id).query(Boolean.class).single()) throw IssueApiException.badRequest("unknown property");
                        if (c.value() == null || c.value().isNull()
                                || WakeupEvidence.canonical(c.value()).getBytes(StandardCharsets.UTF_8).length > 1024) {
                            throw IssueApiException.badRequest("property value must be a JSON value within 1 KB");
                        }
                        out.put("property_id", id.toString()).set("value", c.value());
                        hints.add("issue.properties_changed");
                    }
                    default -> throw IssueApiException.badRequest("field must be status, assignee, label or property");
                }
            }
            case "children_done" -> {
                if (Boolean.TRUE.equals(c.eachStage())) throw IssueApiException.badRequest("each_stage is reserved for the platform's sub-issue rule");
                if (c.stage() != null) {
                    if (c.stage() < 1 || c.stage() > 1000) throw IssueApiException.badRequest("stage must be a positive number");
                    out.put("stage", c.stage());
                }
            }
            case "pull_request" -> {
                if (!Set.of("checks_finished", "merged", "conflicts").contains(Objects.toString(c.event(), ""))) {
                    throw IssueApiException.badRequest("event must be checks_finished, merged or conflicts");
                }
                out.put("event", c.event());
            }
            case "other_issue" -> {
                UUID id = IssueJsonSupport.parseUuidOrBadRequest(c.issueId(), "issue_id");
                if (id.equals(issue.id())) throw IssueApiException.badRequest("watch another issue, not this one");
                if (!Set.of("done", "ended", "in_review", "blocked").contains(Objects.toString(c.state(), ""))) {
                    throw IssueApiException.badRequest("state must be done, ended, in_review or blocked");
                }
                String identifier = jdbc.sql("""
                        SELECT w.issue_prefix||'-'||i.number FROM issue i JOIN workspace w ON w.id=i.workspace_id
                        WHERE i.workspace_id=? AND i.id=?
                        """).params(workspace, id).query(String.class).optional()
                        .orElseThrow(() -> IssueApiException.badRequest("unknown issue"));
                out.put("issue_id", id.toString()).put("state", c.state()).put("identifier", identifier);
            }
            default -> throw IssueApiException.badRequest("type must be issue_field, children_done, pull_request or other_issue");
        }
        return out;
    }

    private static Instant nextCron(String expression, String timezone, Instant now) {
        try {
            return CronEvaluator.nextOccurrenceAfterUtc(expression, timezone, now)
                    .orElseThrow(() -> IssueApiException.badRequest("cron must have a future occurrence"));
        } catch (IllegalArgumentException e) {
            throw IssueApiException.badRequest("cron must have a future occurrence");
        }
    }

    private Instant computeRearmNextFireAt(IssueWakeup w, String fireAtOverride, Instant now) {
        return switch (w.kind()) {
            case "event" -> null;
            case "at" -> {
                Instant target = (fireAtOverride != null && !fireAtOverride.isBlank())
                        ? parseRfc3339(fireAtOverride, "fire_at")
                        : w.next();
                if (target == null || !target.isAfter(now)) {
                    throw IssueApiException.badRequest("fire_at must be in the future to re-enable an 'at' wakeup");
                }
                yield target;
            }
            case "every" -> now.plusSeconds(w.interval() == null ? 60L : w.interval());
            case "cron" -> nextCron(w.cron(), w.timezone(), now);
            default -> null;
        };
    }

    private IssueWakeup lockWakeupForIssue(IssueRow issue, UUID wakeupId) {
        return jdbc.sql(LOCK_ISSUE_WAKEUP).param("id", wakeupId).query(IssueWakeup::read).optional()
                .filter(w -> issue.id().equals(w.issue()) && issue.workspaceId().equals(w.workspace()))
                .orElseThrow(() -> IssueApiException.notFound("wakeup not found"));
    }

    private IssueRow lockWakeupIssueOrThrow(UUID workspaceId, UUID issueId) {
        jdbc.sql("SELECT id FROM workspace WHERE id=? FOR KEY SHARE").param(workspaceId).query(UUID.class)
                .optional().orElseThrow(() -> IssueApiException.notFound("wakeup not found"));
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

    private void requireCanManageWakeup(UUID workspaceId, UUID memberId, IssueWakeup w) {
        if (w.systemRule() != null) throw IssueApiException.forbidden("wakeup permission denied");
        if (memberId != null && (memberId.equals(w.creator()) || isWorkspaceAdmin(workspaceId, memberId))) {
            return;
        }
        throw IssueApiException.forbidden("wakeup permission denied");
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
                    WHERE id = ? AND workspace_id = ? AND kind = 'user' AND archived_at IS NULL AND runtime_id IS NOT NULL
                )
                """)
                .params(agentId, workspaceId)
                .query(Boolean.class)
                .single();
        if (!Boolean.TRUE.equals(exists)) {
            throw IssueApiException.forbidden("wakeup_agent_not_invocable", "wakeup permission denied: the agent cannot be run");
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

    private Instant databaseTime() {
        return jdbc.sql("SELECT now()").query(Timestamp.class).single().toInstant();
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

}
