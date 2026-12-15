package ai.multica.server.autopilots;

import ai.multica.server.autopilots.AutopilotAccessSupport.MemberInfo;
import ai.multica.server.autopilots.AutopilotAccessSupport.SubscriberCandidate;
import ai.multica.server.autopilots.AutopilotAccessSupport.SubscriberInput;
import ai.multica.server.autopilots.AutopilotModels.AutopilotCollaboratorRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotCollaboratorView;
import ai.multica.server.autopilots.AutopilotModels.AutopilotListRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotQuotaUsageView;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRunRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRunView;
import ai.multica.server.autopilots.AutopilotModels.AutopilotSubscriberRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotTriggerRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotTriggerView;
import ai.multica.server.autopilots.AutopilotModels.AutopilotView;
import ai.multica.server.autopilots.AutopilotModels.WebhookEventFilter;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Array;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Service handling autopilot CRUD, rule-version tracking, cron preview, quota usage,
 * collaborators, triggers, webhook token/secret management, and run history queries.
 */
@Service
public class AutopilotService {
    public static final int MAX_DESCRIPTION_RUNES = 65_536;

    private static final SqlcQueries AUTOPILOT_SQL = SqlcQueries.load("autopilot.sql");

    private static final String LIST_AUTOPILOTS = AUTOPILOT_SQL.statement("ListAutopilots", "workspace_id");
    private static final String LOCK_AUTOPILOT_FOR_UPDATE =
            AUTOPILOT_SQL.statement("LockAutopilotForUpdate", "id", "workspace_id");
    private static final String CREATE_AUTOPILOT = AUTOPILOT_SQL.statement(
            "CreateAutopilot",
            "workspace_id",
            "title",
            "assignee_type",
            "assignee_id",
            "status",
            "execution_mode",
            "created_by_type",
            "created_by_id");
    private static final String UPDATE_AUTOPILOT = AUTOPILOT_SQL.statement("UpdateAutopilot", "id");
    private static final String ARCHIVE_AUTOPILOT = AUTOPILOT_SQL.statement("ArchiveAutopilot", "id");
    private static final String CREATE_RULE_VERSION = AUTOPILOT_SQL.statement("CreateAutopilotRuleVersion");

    private static final String LIST_TRIGGERS = AUTOPILOT_SQL.statement("ListAutopilotTriggers", "autopilot_id");
    private static final String GET_TRIGGER = AUTOPILOT_SQL.statement("GetAutopilotTrigger", "id");
    private static final String CREATE_TRIGGER =
            AUTOPILOT_SQL.statement("CreateAutopilotTrigger", "autopilot_id", "kind", "enabled");
    private static final String UPDATE_TRIGGER = AUTOPILOT_SQL.statement("UpdateAutopilotTrigger", "id");
    private static final String DELETE_TRIGGER = AUTOPILOT_SQL.statement("DeleteAutopilotTrigger", "id");
    private static final String SET_TRIGGER_PUBLISHER =
            AUTOPILOT_SQL.statement("SetAutopilotTriggerPublisher", "id", "published_by_type", "published_by_id");
    private static final String SET_TRIGGERS_PUBLISHER_BY_AUTOPILOT = AUTOPILOT_SQL.statement(
            "SetAutopilotTriggerPublishersByAutopilot", "autopilot_id", "published_by_type", "published_by_id");
    private static final String ROTATE_WEBHOOK_TOKEN =
            AUTOPILOT_SQL.statement("RotateAutopilotTriggerWebhookToken", "id", "webhook_token");
    private static final String SET_SIGNING_SECRET =
            AUTOPILOT_SQL.statement("SetAutopilotTriggerSigningSecret", "id");

    private static final String LIST_RUNS =
            AUTOPILOT_SQL.statement("ListAutopilotRuns", "autopilot_id", "limit", "offset");
    private static final String COUNT_RUNS = AUTOPILOT_SQL.statement("CountAutopilotRuns", "autopilot_id");
    private static final String GET_RUN = AUTOPILOT_SQL.statement("GetAutopilotRun", "id");

    private static final String LIST_SUBSCRIBERS =
            AUTOPILOT_SQL.statement("ListAutopilotSubscribers", "autopilot_id");
    private static final String LIST_SUBSCRIBERS_BATCH =
            AUTOPILOT_SQL.statement("ListAutopilotSubscribersForAutopilots", "autopilot_ids");
    private static final String ADD_SUBSCRIBER =
            AUTOPILOT_SQL.statement("AddAutopilotSubscriber", "autopilot_id", "user_type", "user_id");
    private static final String DELETE_SUBSCRIBERS =
            AUTOPILOT_SQL.statement("DeleteAutopilotSubscribersForAutopilot", "autopilot_id");

    private static final String LIST_COLLABORATORS =
            AUTOPILOT_SQL.statement("ListAutopilotCollaborators", "autopilot_id");
    private static final String ADD_COLLABORATOR = AUTOPILOT_SQL.statement(
            "AddAutopilotCollaborator", "autopilot_id", "user_type", "user_id", "granted_by");
    private static final String DELETE_COLLABORATOR =
            AUTOPILOT_SQL.statement("DeleteAutopilotCollaborator", "autopilot_id", "user_type", "user_id");
    private static final String LIST_COLLABORATOR_IDS =
            AUTOPILOT_SQL.statement("ListAutopilotIDsForCollaborator", "user_id");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final AutopilotAccessSupport access;
    private final AutopilotQuotaService quotaService;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;
    private final String publicUrl;

    public AutopilotService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            AutopilotAccessSupport access,
            AutopilotQuotaService quotaService,
            ApplicationEventPublisher events,
            ObjectMapper json,
            Environment env) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.access = access;
        this.quotaService = quotaService;
        this.events = events;
        this.json = json;
        this.publicUrl = env.getProperty("MULTICA_PUBLIC_URL", "").strip();
    }

    // =========================================================================
    // 1. Autopilot List / Detail / Create / Update / Delete
    // =========================================================================

    public Map<String, Object> listAutopilots(HttpServletRequest request, ReadContext ctx, String statusParam) {
        String status = (statusParam == null || statusParam.isEmpty()) ? null : statusParam;
        List<AutopilotListRow> rows = jdbc.sql(LIST_AUTOPILOTS)
                .param("workspace_id", ctx.workspaceId())
                .param("status", status, Types.VARCHAR)
                .query((rs, i) -> {
                    AutopilotRow ap = AutopilotRow.fromResultSet(rs);
                    List<String> kinds = List.of();
                    Array sqlArr = rs.getArray("trigger_kinds");
                    if (sqlArr != null && sqlArr.getArray() instanceof String[] arr) {
                        kinds = List.of(arr);
                    }
                    return new AutopilotListRow(
                            ap,
                            kinds,
                            AutopilotModels.readInstant(rs, "next_run_at"),
                            rs.getString("last_run_status"));
                })
                .list();

        List<AutopilotListRow> visible = rows.stream()
                .filter(r -> r.autopilot().projectId() == null
                        || !ctx.hiddenProjectIds().contains(r.autopilot().projectId()))
                .toList();

        UUID actingUserId = access.resolveActingUserId(request, ctx);
        Optional<MemberInfo> callerMember = access.findMember(actingUserId, ctx.workspaceId())
                .filter(m -> !m.isGuest());
        Set<UUID> collabAutopilotIds = new HashSet<>();
        if (callerMember.isPresent()) {
            collabAutopilotIds.addAll(jdbc.sql(LIST_COLLABORATOR_IDS)
                    .param("user_id", callerMember.get().userId())
                    .query(UUID.class)
                    .list());
        }

        Map<UUID, List<AutopilotSubscriberRow>> subsByAutopilot = new HashMap<>();
        if (!visible.isEmpty()) {
            UUID[] ids = visible.stream().map(r -> r.autopilot().id()).toArray(UUID[]::new);
            List<AutopilotSubscriberRow> subs = jdbc.sql(LIST_SUBSCRIBERS_BATCH)
                    .param("autopilot_ids", new SqlArrayValue("uuid", (Object[]) ids))
                    .query((rs, i) -> AutopilotSubscriberRow.fromResultSet(rs))
                    .list();
            for (AutopilotSubscriberRow s : subs) {
                subsByAutopilot.computeIfAbsent(s.autopilotId(), k -> new ArrayList<>()).add(s);
            }
        }

        List<AutopilotView> views = new ArrayList<>(visible.size());
        for (AutopilotListRow item : visible) {
            Boolean canWrite = null;
            if (callerMember.isPresent()) {
                canWrite = access.hasOwnershipWrite(item.autopilot(), callerMember.get())
                        || collabAutopilotIds.contains(item.autopilot().id());
            }
            views.add(AutopilotView.fromRow(
                    item.autopilot(),
                    subsByAutopilot.getOrDefault(item.autopilot().id(), List.of()),
                    item.triggerKinds(),
                    item.nextRunAt(),
                    item.lastRunStatus(),
                    canWrite,
                    null));
        }

        return Map.of("autopilots", views, "total", views.size());
    }

    public Map<String, Object> getAutopilot(HttpServletRequest request, ReadContext ctx, String rawId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawId);
        List<AutopilotSubscriberRow> subs = jdbc.sql(LIST_SUBSCRIBERS)
                .param("autopilot_id", ap.id())
                .query((rs, i) -> AutopilotSubscriberRow.fromResultSet(rs))
                .list();

        UUID actingUserId = access.resolveActingUserId(request, ctx);
        Optional<MemberInfo> callerOpt = access.findMember(actingUserId, ctx.workspaceId())
                .filter(m -> !m.isGuest());
        boolean canWrite = callerOpt.map(m -> access.canMemberWrite(ap, m)).orElse(false);
        boolean canManageAccess = callerOpt.map(m -> access.hasOwnershipWrite(ap, m)).orElse(false);

        AutopilotView apView = AutopilotView.fromRow(ap, subs, null, null, null, canWrite, canManageAccess);

        List<AutopilotTriggerRow> triggers = jdbc.sql(LIST_TRIGGERS)
                .param("autopilot_id", ap.id())
                .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                .list();
        List<AutopilotTriggerView> triggerViews = triggers.stream()
                .map(t -> {
                    AutopilotTriggerView tv = AutopilotTriggerView.fromRow(t, publicUrl, json);
                    return canWrite ? tv : tv.redacted();
                })
                .toList();

        List<AutopilotCollaboratorView> collaborators = loadCollaboratorViews(ap.id());

        Map<String, Object> out = new LinkedHashMap<>(3);
        out.put("autopilot", apView);
        out.put("triggers", triggerViews);
        out.put("collaborators", collaborators);
        return out;
    }

    public AutopilotView createAutopilot(HttpServletRequest request, ReadContext ctx, JsonNode body) {
        if (body == null || !body.isObject()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }
        String title = optionalText(body, "title");
        if (title == null || title.isBlank()) {
            throw AutopilotApiException.of(400, "title is required");
        }
        String rawAssigneeId = optionalText(body, "assignee_id");
        if (rawAssigneeId == null || rawAssigneeId.isEmpty()) {
            throw AutopilotApiException.of(400, "assignee_id is required");
        }
        String executionMode = optionalText(body, "execution_mode");
        if (executionMode == null || executionMode.isEmpty()) {
            throw AutopilotApiException.of(400, "execution_mode is required");
        }
        if (!"create_issue".equals(executionMode) && !"run_only".equals(executionMode)) {
            throw AutopilotApiException.of(400, "execution_mode must be create_issue or run_only");
        }

        String description = nullableText(body, "description");
        checkDescriptionLength(description);

        String issueTitleTemplate = nullableText(body, "issue_title_template");
        if (issueTitleTemplate != null) {
            AutopilotDispatchService.validateIssueTitleTemplate(issueTitleTemplate);
        }

        MemberInfo actor = access.requireActingMemberForCreate(request, ctx);
        UUID assigneeId = AutopilotAccessSupport.parseUuidOrBadRequest(rawAssigneeId, "assignee_id");

        String rawAssigneeType = optionalText(body, "assignee_type");
        String assigneeType = (rawAssigneeType == null || rawAssigneeType.isEmpty()) ? "agent" : rawAssigneeType;
        if (!"agent".equals(assigneeType) && !"squad".equals(assigneeType)) {
            throw AutopilotApiException.of(400, "assignee_type must be agent or squad");
        }

        UUID projectId = access.parseAndValidateProject(ctx, nullableText(body, "project_id"));
        if (access.isProjectArchived(projectId, ctx.workspaceId())) {
            throw AutopilotApiException.of(409, "archived projects are read-only", "project_archived");
        }

        List<SubscriberCandidate> subscribers = parseSubscribersNode(body.get("subscribers"));

        AutopilotRow created = transactions.execute(tx -> {
            access.lockAndValidateSubscribers(subscribers, ctx.workspaceId());
            access.validateAssigneeForSave(assigneeType, assigneeId, ctx.workspaceId(), actor.userId(), true);

            AutopilotRow row = jdbc.sql(CREATE_AUTOPILOT)
                    .param("workspace_id", ctx.workspaceId())
                    .param("title", title)
                    .param("description", description, Types.VARCHAR)
                    .param("assignee_type", assigneeType)
                    .param("assignee_id", assigneeId)
                    .param("status", "active")
                    .param("execution_mode", executionMode)
                    .param("issue_title_template", issueTitleTemplate, Types.VARCHAR)
                    .param("project_id", projectId, Types.OTHER)
                    .param("created_by_type", "member")
                    .param("created_by_id", actor.userId())
                    .query((rs, i) -> AutopilotRow.fromResultSet(rs))
                    .single();

            recordRuleVersion(row, "member", actor.userId());

            for (SubscriberCandidate sub : subscribers) {
                jdbc.sql(ADD_SUBSCRIBER)
                        .param("autopilot_id", row.id())
                        .param("user_type", "member")
                        .param("user_id", sub.userId())
                        .update();
            }
            return row;
        });

        List<AutopilotSubscriberRow> savedSubs = jdbc.sql(LIST_SUBSCRIBERS)
                .param("autopilot_id", created.id())
                .query((rs, i) -> AutopilotSubscriberRow.fromResultSet(rs))
                .list();
        AutopilotView view = AutopilotView.fromRow(created, savedSubs, null, null, null, null, null);
        BusinessEvent.AUTOPILOT_CREATED.record(events, "manual");
        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(), "autopilot:created", "member", actor.userId(), Map.of("autopilot", view)));
        return view;
    }

    public AutopilotView updateAutopilot(
            HttpServletRequest request, ReadContext ctx, String rawId, JsonNode body) {
        if (body == null || !body.isObject()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }
        AutopilotRow prev = access.loadVisibleAutopilot(ctx, rawId);
        MemberInfo actor = access.requireWriteAccess(request, ctx, prev);

        String nextTitle = null;
        if (body.has("title")) {
            if (body.get("title").isNull() || !body.get("title").isTextual()) {
                throw AutopilotApiException.of(400, "title is required");
            }
            nextTitle = body.get("title").asText();
            if (nextTitle.isBlank()) {
                throw AutopilotApiException.of(400, "title is required");
            }
        }

        String nextStatusParam = null;
        String effectiveStatus = prev.status();
        if (body.has("status")) {
            if (body.get("status").isNull() || !body.get("status").isTextual()) {
                throw AutopilotApiException.of(400, "status must be active, paused or archived");
            }
            nextStatusParam = body.get("status").asText();
            if (!"active".equals(nextStatusParam)
                    && !"paused".equals(nextStatusParam)
                    && !"archived".equals(nextStatusParam)) {
                throw AutopilotApiException.of(400, "status must be active, paused or archived");
            }
            effectiveStatus = nextStatusParam;
        }

        String nextExecMode = null;
        if (body.has("execution_mode")) {
            if (body.get("execution_mode").isNull() || !body.get("execution_mode").isTextual()) {
                throw AutopilotApiException.of(400, "execution_mode must be create_issue or run_only");
            }
            nextExecMode = body.get("execution_mode").asText();
            if (!"create_issue".equals(nextExecMode) && !"run_only".equals(nextExecMode)) {
                throw AutopilotApiException.of(400, "execution_mode must be create_issue or run_only");
            }
        }

        String nextDescription = prev.description();
        if (body.has("description")) {
            nextDescription = nullableText(body, "description");
            if (nextDescription != null && !nextDescription.equals(prev.description())) {
                checkDescriptionLength(nextDescription);
            }
        }

        String nextTemplate = prev.issueTitleTemplate();
        if (body.has("issue_title_template")) {
            nextTemplate = nullableText(body, "issue_title_template");
            if (nextTemplate != null) {
                AutopilotDispatchService.validateIssueTitleTemplate(nextTemplate);
            }
        }

        UUID nextProjectId = prev.projectId();
        if (body.has("project_id")) {
            nextProjectId = access.parseAndValidateProject(ctx, nullableText(body, "project_id"));
        }

        boolean typeSent = body.has("assignee_type");
        boolean idSent = body.has("assignee_id");
        String effectiveAssigneeType = prev.assigneeType();
        UUID effectiveAssigneeId = prev.assigneeId();
        String assigneeTypeParam = null;
        if (typeSent || idSent) {
            if (typeSent) {
                if (body.get("assignee_type").isNull() || !body.get("assignee_type").isTextual()) {
                    throw AutopilotApiException.of(400, "assignee_type must be agent or squad");
                }
                String t = body.get("assignee_type").asText();
                if (!t.isEmpty()) {
                    effectiveAssigneeType = t;
                }
                if (!"agent".equals(effectiveAssigneeType) && !"squad".equals(effectiveAssigneeType)) {
                    throw AutopilotApiException.of(400, "assignee_type must be agent or squad");
                }
                assigneeTypeParam = effectiveAssigneeType;
            }
            if (idSent) {
                if (body.get("assignee_id").isNull() || !body.get("assignee_id").isTextual()) {
                    throw AutopilotApiException.of(400, "assignee_id cannot be null");
                }
                effectiveAssigneeId = AutopilotAccessSupport.parseUuidOrBadRequest(
                        body.get("assignee_id").asText(), "assignee_id");
            }
            if (typeSent && !idSent && !effectiveAssigneeType.equals(prev.assigneeType())) {
                throw AutopilotApiException.of(400, "assignee_id is required when changing assignee_type");
            }
        }

        boolean replaceSubscribers = body.has("subscribers");
        List<SubscriberCandidate> subscribers =
                replaceSubscribers ? parseSubscribersNode(body.get("subscribers")) : List.of();

        final String titleParam = nextTitle;
        final String descParam = nextDescription;
        final String aTypeParam = assigneeTypeParam;
        final UUID aIdParam = effectiveAssigneeId;
        final String statusParam = nextStatusParam;
        final String execParam = nextExecMode;
        final String tmplParam = nextTemplate;
        final UUID projParam = nextProjectId;
        final String checkType = effectiveAssigneeType;
        final String checkStatus = effectiveStatus;
        final boolean validateAssignee = typeSent || idSent || "active".equals(nextStatusParam);

        AutopilotRow updated = transactions.execute(tx -> {
            access.lockAndValidateSubscribers(subscribers, prev.workspaceId());

            boolean projectChanged = !Objects.equals(projParam, prev.projectId());
            boolean resuming = "active".equals(checkStatus) && !"active".equals(prev.status());
            if ((projectChanged || resuming) && access.isProjectArchived(projParam, prev.workspaceId())) {
                throw AutopilotApiException.of(409, "archived projects are read-only", "project_archived");
            }
            if (validateAssignee) {
                access.validateAssigneeForSave(
                        checkType, aIdParam, prev.workspaceId(), actor.userId(), "active".equals(checkStatus));
            }

            AutopilotRow locked = jdbc.sql(LOCK_AUTOPILOT_FOR_UPDATE)
                    .param("id", prev.id())
                    .param("workspace_id", prev.workspaceId())
                    .query((rs, i) -> AutopilotRow.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> AutopilotApiException.of(404, "autopilot not found"));

            if (!Objects.equals(locked.updatedAt(), prev.updatedAt())) {
                throw AutopilotApiException.of(
                        409,
                        "the autopilot changed while it was being edited; reload and try again.",
                        "autopilot_update_conflict");
            }

            AutopilotRow nextRow = jdbc.sql(UPDATE_AUTOPILOT)
                    .param("id", prev.id())
                    .param("title", titleParam, Types.VARCHAR)
                    .param("description", descParam, Types.VARCHAR)
                    .param("assignee_type", aTypeParam, Types.VARCHAR)
                    .param("assignee_id", aIdParam, Types.OTHER)
                    .param("status", statusParam, Types.VARCHAR)
                    .param("execution_mode", execParam, Types.VARCHAR)
                    .param("issue_title_template", tmplParam, Types.VARCHAR)
                    .param("project_id", projParam, Types.OTHER)
                    .query((rs, i) -> AutopilotRow.fromResultSet(rs))
                    .single();

            if (isSubstantiveAutopilotChange(prev, nextRow)) {
                recordRuleVersion(nextRow, "member", actor.userId());
                jdbc.sql(SET_TRIGGERS_PUBLISHER_BY_AUTOPILOT)
                        .param("autopilot_id", nextRow.id())
                        .param("published_by_type", "member")
                        .param("published_by_id", actor.userId())
                        .update();
            }

            if (replaceSubscribers) {
                jdbc.sql(DELETE_SUBSCRIBERS).param("autopilot_id", nextRow.id()).update();
                for (SubscriberCandidate sub : subscribers) {
                    jdbc.sql(ADD_SUBSCRIBER)
                            .param("autopilot_id", nextRow.id())
                            .param("user_type", "member")
                            .param("user_id", sub.userId())
                            .update();
                }
            }
            return nextRow;
        });

        List<AutopilotSubscriberRow> savedSubs = jdbc.sql(LIST_SUBSCRIBERS)
                .param("autopilot_id", updated.id())
                .query((rs, i) -> AutopilotSubscriberRow.fromResultSet(rs))
                .list();
        AutopilotView view = AutopilotView.fromRow(updated, savedSubs, null, null, null, null, null);
        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(), "autopilot:updated", "member", actor.userId(), Map.of("autopilot", view)));
        return view;
    }

    public void deleteAutopilot(HttpServletRequest request, ReadContext ctx, String rawId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawId);
        MemberInfo actor = access.requireWriteAccess(request, ctx, ap);

        transactions.executeWithoutResult(tx -> {
            jdbc.sql(ARCHIVE_AUTOPILOT).param("id", ap.id()).update();
            AutopilotRow archivedSnapshot = new AutopilotRow(
                    ap.id(),
                    ap.workspaceId(),
                    ap.title(),
                    ap.description(),
                    ap.projectId(),
                    ap.assigneeType(),
                    ap.assigneeId(),
                    "archived",
                    null,
                    ap.executionMode(),
                    ap.issueTitleTemplate(),
                    ap.createdByType(),
                    ap.createdById(),
                    ap.lastRunAt(),
                    ap.createdAt(),
                    ap.updatedAt());
            recordRuleVersion(archivedSnapshot, "member", actor.userId());
        });

        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:deleted",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString())));
    }

    // =========================================================================
    // 2. Cron Preview & Quota Usage
    // =========================================================================

    public Map<String, Object> cronPreview(String expr, String tz) {
        if (expr == null || expr.isEmpty()) {
            throw AutopilotApiException.of(400, "expr is required", "invalid_cron");
        }
        String timezone = (tz == null || tz.isEmpty()) ? "UTC" : tz;
        try {
            CronEvaluator.validateTimezone(timezone);
        } catch (CronEvaluator.IllegalTimezoneException e) {
            throw AutopilotApiException.of(400, e.getMessage(), "invalid_timezone");
        }
        try {
            List<Instant> occurrences = CronEvaluator.nextOccurrencesAfterUtc(expr, timezone, Instant.now(), 3);
            List<String> formatted = occurrences.stream().map(AutopilotModels::formatTimestamp).toList();
            return Map.of("next_runs", formatted);
        } catch (CronEvaluator.IllegalCronException e) {
            throw AutopilotApiException.of(400, e.getMessage(), "invalid_cron");
        }
    }

    public AutopilotQuotaUsageView getQuotaUsage(ReadContext ctx) {
        return quotaService.getQuotaUsage(ctx.workspaceId());
    }

    // =========================================================================
    // 3. Collaborators
    // =========================================================================

    public Map<String, Object> addCollaborator(
            HttpServletRequest request, ReadContext ctx, String rawAutopilotId, JsonNode body) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo actor = access.requireAccessManagement(request, ctx, ap);
        if (body == null || !body.isObject()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }
        String rawUserId = optionalText(body, "user_id");
        if (rawUserId == null || rawUserId.isEmpty()) {
            throw AutopilotApiException.of(400, "user_id is required");
        }
        UUID targetUserId = AutopilotAccessSupport.parseUuidOrBadRequest(rawUserId, "user_id");

        transactions.executeWithoutResult(tx -> {
            access.lockAndValidateSingleMember(
                    ap.workspaceId(), targetUserId, "user_id must be a member of this workspace");
            jdbc.sql(ADD_COLLABORATOR)
                    .param("autopilot_id", ap.id())
                    .param("user_type", "member")
                    .param("user_id", targetUserId)
                    .param("granted_by", actor.userId())
                    .query((rs, i) -> AutopilotCollaboratorRow.fromResultSet(rs))
                    .single();
        });

        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:updated",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString())));
        return Map.of("collaborators", loadCollaboratorViews(ap.id()));
    }

    public Map<String, Object> removeCollaborator(
            HttpServletRequest request, ReadContext ctx, String rawAutopilotId, String rawUserId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo actor = access.requireAccessManagement(request, ctx, ap);
        UUID targetUserId = AutopilotAccessSupport.parseUuidOrBadRequest(rawUserId, "user id");

        jdbc.sql(DELETE_COLLABORATOR)
                .param("autopilot_id", ap.id())
                .param("user_type", "member")
                .param("user_id", targetUserId)
                .update();

        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:updated",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString())));
        return Map.of("collaborators", loadCollaboratorViews(ap.id()));
    }

    private List<AutopilotCollaboratorView> loadCollaboratorViews(UUID autopilotId) {
        return jdbc.sql(LIST_COLLABORATORS)
                .param("autopilot_id", autopilotId)
                .query((rs, i) -> AutopilotCollaboratorRow.fromResultSet(rs))
                .list()
                .stream()
                .map(AutopilotCollaboratorView::fromRow)
                .toList();
    }

    // =========================================================================
    // 4. Triggers & Webhook Secrets
    // =========================================================================

    public AutopilotTriggerView createTrigger(
            HttpServletRequest request, ReadContext ctx, String rawAutopilotId, JsonNode body) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo actor = access.requireWriteAccess(request, ctx, ap);
        if (body == null || !body.isObject()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }

        String kind = optionalText(body, "kind");
        if (kind == null || kind.isEmpty()) {
            throw AutopilotApiException.of(400, "kind is required");
        }
        if (!"schedule".equals(kind) && !"webhook".equals(kind)) {
            throw AutopilotApiException.of(400, "kind must be schedule or webhook");
        }

        String cronExpr = nullableText(body, "cron_expression");
        String timezone = nullableText(body, "timezone");
        String label = nullableText(body, "label");
        String rawProvider = nullableText(body, "provider");
        List<WebhookEventFilter> eventFilters = parseEventFiltersNode(body.get("event_filters"));

        if ("schedule".equals(kind) && (cronExpr == null || cronExpr.isEmpty())) {
            throw AutopilotApiException.of(400, "cron_expression is required for schedule triggers");
        }
        if ("webhook".equals(kind) && timezone != null && !timezone.isEmpty()) {
            throw AutopilotApiException.of(400, "timezone is not valid for webhook triggers");
        }
        if (!"webhook".equals(kind) && !eventFilters.isEmpty()) {
            throw AutopilotApiException.of(400, "event_filters is only valid for webhook triggers");
        }
        try {
            WebhookPayloadSupport.validateWebhookEventFilters(eventFilters);
        } catch (IllegalArgumentException e) {
            throw AutopilotApiException.of(400, e.getMessage());
        }

        String provider = "generic";
        if (rawProvider != null && !rawProvider.isEmpty()) {
            if (!"webhook".equals(kind)) {
                throw AutopilotApiException.of(400, "provider is only valid for webhook triggers");
            }
            if (!"generic".equals(rawProvider) && !"github".equals(rawProvider)) {
                throw AutopilotApiException.of(400, "provider must be generic or github");
            }
            provider = rawProvider;
        }

        if (timezone != null && !timezone.isEmpty()) {
            try {
                CronEvaluator.validateTimezone(timezone);
            } catch (CronEvaluator.IllegalTimezoneException e) {
                throw AutopilotApiException.of(400, e.getMessage());
            }
        }

        AutopilotTriggerRow triggerRow;
        if ("schedule".equals(kind)) {
            String effectiveTz = (timezone == null || timezone.isEmpty()) ? "UTC" : timezone;
            Optional<Instant> nextRun;
            try {
                nextRun = CronEvaluator.nextOccurrenceAfterUtc(cronExpr, effectiveTz, Instant.now());
            } catch (IllegalArgumentException e) {
                throw AutopilotApiException.of(400, e.getMessage());
            }
            OffsetDateTime nextRunOdt =
                    nextRun.map(i -> OffsetDateTime.ofInstant(i, ZoneOffset.UTC)).orElse(null);

            triggerRow = transactions.execute(tx -> {
                AutopilotTriggerRow created = jdbc.sql(CREATE_TRIGGER)
                        .param("autopilot_id", ap.id())
                        .param("kind", "schedule")
                        .param("enabled", true)
                        .param("cron_expression", cronExpr, Types.VARCHAR)
                        .param("timezone", timezone, Types.VARCHAR)
                        .param("next_run_at", nextRunOdt, Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("webhook_token", null, Types.VARCHAR)
                        .param("label", label, Types.VARCHAR)
                        .param("provider", null, Types.VARCHAR)
                        .param("event_filters", null, Types.OTHER)
                        .param("published_by_type", "member")
                        .param("published_by_id", actor.userId())
                        .param("created_by_type", "member")
                        .param("created_by_id", actor.userId())
                        .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                        .single();
                recordRuleVersion(ap, "member", actor.userId());
                return created;
            });
        } else {
            String filtersJson = eventFilters.isEmpty() ? null : toJsonString(eventFilters);
            triggerRow = createWebhookTriggerWithRetry(ap, label, provider, filtersJson, actor.userId());
        }

        AutopilotTriggerView view = AutopilotTriggerView.fromRow(triggerRow, publicUrl, json);
        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:updated",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString(), "trigger", view.redacted())));
        return view;
    }

    private AutopilotTriggerRow createWebhookTriggerWithRetry(
            AutopilotRow ap, String label, String provider, String filtersJson, UUID publisherId) {
        DataAccessException lastErr = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            String token = WebhookPayloadSupport.generateWebhookToken();
            try {
                return transactions.execute(tx -> {
                    AutopilotTriggerRow created = jdbc.sql(CREATE_TRIGGER)
                            .param("autopilot_id", ap.id())
                            .param("kind", "webhook")
                            .param("enabled", true)
                            .param("cron_expression", null, Types.VARCHAR)
                            .param("timezone", null, Types.VARCHAR)
                            .param("next_run_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                            .param("webhook_token", token)
                            .param("label", label, Types.VARCHAR)
                            .param("provider", provider)
                            .param("event_filters", filtersJson, Types.OTHER)
                            .param("published_by_type", "member")
                            .param("published_by_id", publisherId)
                            .param("created_by_type", "member")
                            .param("created_by_id", publisherId)
                            .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                            .single();
                    recordRuleVersion(ap, "member", publisherId);
                    return created;
                });
            } catch (DataAccessException e) {
                if (AutopilotQuotaService.isUniqueViolation(e)) {
                    lastErr = e;
                    continue;
                }
                throw e;
            }
        }
        throw AutopilotApiException.of(500, "failed to create trigger");
    }

    public AutopilotTriggerView updateTrigger(
            HttpServletRequest request,
            ReadContext ctx,
            String rawAutopilotId,
            String rawTriggerId,
            JsonNode body) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo actor = access.requireWriteAccess(request, ctx, ap);
        AutopilotTriggerRow prev = loadTriggerForAutopilot(ap, rawTriggerId);
        if (body == null || !body.isObject()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }

        if (!"schedule".equals(prev.kind())) {
            if (nonNullField(body, "cron_expression")) {
                throw AutopilotApiException.of(400, "cron_expression is only valid for schedule triggers");
            }
            if (nonNullField(body, "timezone")) {
                throw AutopilotApiException.of(400, "timezone is only valid for schedule triggers");
            }
        }

        Boolean enabledParam = null;
        if (nonNullField(body, "enabled")) {
            if (!body.get("enabled").isBoolean()) {
                throw AutopilotApiException.of(400, "invalid request body");
            }
            enabledParam = body.get("enabled").asBoolean();
        }

        String cronParam = prev.cronExpression();
        if (nonNullField(body, "cron_expression")) {
            cronParam = body.get("cron_expression").asText();
            if ("schedule".equals(prev.kind()) && cronParam.isEmpty()) {
                throw AutopilotApiException.of(400, "cron_expression is required for schedule triggers");
            }
        }

        String tzParam = prev.timezone();
        if (nonNullField(body, "timezone")) {
            tzParam = body.get("timezone").asText();
            if (!tzParam.isEmpty()) {
                try {
                    CronEvaluator.validateTimezone(tzParam);
                } catch (CronEvaluator.IllegalTimezoneException e) {
                    throw AutopilotApiException.of(400, e.getMessage());
                }
            }
        }

        String labelParam = prev.label();
        if (nonNullField(body, "label")) {
            labelParam = body.get("label").asText();
        }

        String filtersParam = null;
        if (nonNullField(body, "event_filters")) {
            if (!"webhook".equals(prev.kind())) {
                throw AutopilotApiException.of(400, "event_filters is only valid for webhook triggers");
            }
            List<WebhookEventFilter> parsed = parseEventFiltersNode(body.get("event_filters"));
            try {
                WebhookPayloadSupport.validateWebhookEventFilters(parsed);
            } catch (IllegalArgumentException e) {
                throw AutopilotApiException.of(400, e.getMessage());
            }
            filtersParam = toJsonString(parsed);
        }

        Instant nextRunAt = prev.nextRunAt();
        if ("schedule".equals(prev.kind()) && cronParam != null && !cronParam.isEmpty()) {
            String effectiveTz = (tzParam == null || tzParam.isEmpty()) ? "UTC" : tzParam;
            try {
                nextRunAt = CronEvaluator.nextOccurrenceAfterUtc(cronParam, effectiveTz, Instant.now())
                        .orElse(null);
            } catch (IllegalArgumentException e) {
                throw AutopilotApiException.of(400, e.getMessage());
            }
        }

        final Boolean finalEnabled = enabledParam;
        final String finalCron = cronParam;
        final String finalTz = tzParam;
        final OffsetDateTime finalNextRun =
                nextRunAt == null ? null : OffsetDateTime.ofInstant(nextRunAt, ZoneOffset.UTC);
        final String finalLabel = labelParam;
        final String finalFilters = filtersParam;

        AutopilotTriggerRow updated = transactions.execute(tx -> {
            AutopilotTriggerRow next = jdbc.sql(UPDATE_TRIGGER)
                    .param("id", prev.id())
                    .param("enabled", finalEnabled, Types.BOOLEAN)
                    .param("cron_expression", finalCron, Types.VARCHAR)
                    .param("timezone", finalTz, Types.VARCHAR)
                    .param("next_run_at", finalNextRun, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("label", finalLabel, Types.VARCHAR)
                    .param("event_filters", finalFilters, Types.OTHER)
                    .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                    .single();

            boolean substantive = prev.enabled() != next.enabled()
                    || !Objects.equals(prev.cronExpression(), next.cronExpression())
                    || !Objects.equals(prev.timezone(), next.timezone())
                    || !Objects.equals(prev.eventFiltersJson(), next.eventFiltersJson());
            if (substantive) {
                recordRuleVersion(ap, "member", actor.userId());
                jdbc.sql(SET_TRIGGER_PUBLISHER)
                        .param("id", next.id())
                        .param("published_by_type", "member")
                        .param("published_by_id", actor.userId())
                        .update();
            }
            return next;
        });

        AutopilotTriggerView view = AutopilotTriggerView.fromRow(updated, publicUrl, json);
        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:updated",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString(), "trigger", view.redacted())));
        return view;
    }

    public void deleteTrigger(
            HttpServletRequest request, ReadContext ctx, String rawAutopilotId, String rawTriggerId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo actor = access.requireWriteAccess(request, ctx, ap);
        AutopilotTriggerRow trigger = loadTriggerForAutopilot(ap, rawTriggerId);

        transactions.executeWithoutResult(tx -> {
            jdbc.sql(DELETE_TRIGGER).param("id", trigger.id()).update();
            recordRuleVersion(ap, "member", actor.userId());
        });

        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:updated",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString(), "trigger_id", trigger.id().toString())));
    }

    public AutopilotTriggerView rotateWebhookToken(
            HttpServletRequest request, ReadContext ctx, String rawAutopilotId, String rawTriggerId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo actor = access.requireWriteAccess(request, ctx, ap);
        AutopilotTriggerRow prev = loadTriggerForAutopilot(ap, rawTriggerId);
        if (!"webhook".equals(prev.kind())) {
            throw AutopilotApiException.of(400, "trigger is not a webhook trigger");
        }

        AutopilotTriggerRow rotated = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            String token = WebhookPayloadSupport.generateWebhookToken();
            try {
                rotated = jdbc.sql(ROTATE_WEBHOOK_TOKEN)
                        .param("id", prev.id())
                        .param("webhook_token", token)
                        .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                        .single();
                break;
            } catch (DataAccessException e) {
                if (!AutopilotQuotaService.isUniqueViolation(e)) {
                    throw e;
                }
            }
        }
        if (rotated == null) {
            throw AutopilotApiException.of(500, "failed to rotate webhook token");
        }

        AutopilotTriggerView view = AutopilotTriggerView.fromRow(rotated, publicUrl, json);
        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:updated",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString(), "trigger", view.redacted())));
        return view;
    }

    public AutopilotTriggerView setSigningSecret(
            HttpServletRequest request,
            ReadContext ctx,
            String rawAutopilotId,
            String rawTriggerId,
            JsonNode body) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo actor = access.requireWriteAccess(request, ctx, ap);
        AutopilotTriggerRow prev = loadTriggerForAutopilot(ap, rawTriggerId);
        if (!"webhook".equals(prev.kind())) {
            throw AutopilotApiException.of(400, "trigger is not a webhook trigger");
        }
        if (body == null || !body.isObject()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }
        String rawSecret = optionalText(body, "signing_secret");
        String secret = rawSecret == null ? "" : rawSecret.strip();
        if (!secret.isEmpty() && secret.length() < 16) {
            throw AutopilotApiException.of(400, "signing_secret must be at least 16 characters");
        }

        AutopilotTriggerRow updated = jdbc.sql(SET_SIGNING_SECRET)
                .param("id", prev.id())
                .param("signing_secret", secret.isEmpty() ? null : secret, Types.VARCHAR)
                .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                .single();

        AutopilotTriggerView view = AutopilotTriggerView.fromRow(updated, publicUrl, json);
        events.publishEvent(new WorkspaceEvent(
                ctx.workspaceId(),
                "autopilot:updated",
                "member",
                actor.userId(),
                Map.of("autopilot_id", ap.id().toString(), "trigger", view.redacted())));
        return view;
    }

    private AutopilotTriggerRow loadTriggerForAutopilot(AutopilotRow ap, String rawTriggerId) {
        UUID triggerId = AutopilotAccessSupport.parseUuidOrBadRequest(rawTriggerId, "trigger id");
        return jdbc.sql(GET_TRIGGER)
                .param("id", triggerId)
                .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                .optional()
                .filter(t -> ap.id().equals(t.autopilotId()))
                .orElseThrow(() -> AutopilotApiException.of(404, "trigger not found"));
    }

    // =========================================================================
    // 5. Runs List & Detail
    // =========================================================================

    public Map<String, Object> listRuns(
            ReadContext ctx, String rawAutopilotId, Integer limitParam, Integer offsetParam) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        int limit = (limitParam != null && limitParam > 0) ? Math.min(100, limitParam) : 20;
        int offset = (offsetParam != null && offsetParam >= 0) ? offsetParam : 0;

        List<AutopilotRunRow> runs = jdbc.sql(LIST_RUNS)
                .param("autopilot_id", ap.id())
                .param("limit", limit)
                .param("offset", offset)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .list();
        long total = jdbc.sql(COUNT_RUNS)
                .param("autopilot_id", ap.id())
                .query(Long.class)
                .single();
        List<AutopilotRunView> views = runs.stream()
                .map(r -> AutopilotRunView.fromRow(r, false, json))
                .toList();
        return Map.of("runs", views, "total", total);
    }

    public AutopilotRunView getRun(ReadContext ctx, String rawAutopilotId, String rawRunId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        UUID runId = AutopilotAccessSupport.parseUuidOrBadRequest(rawRunId, "run id");
        AutopilotRunRow run = jdbc.sql(GET_RUN)
                .param("id", runId)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .optional()
                .filter(r -> ap.id().equals(r.autopilotId()))
                .orElseThrow(() -> AutopilotApiException.of(404, "run not found"));
        return AutopilotRunView.fromRow(run, true, json);
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    void recordRuleVersion(AutopilotRow ap, String publishedByType, UUID publishedById) {
        Map<String, Object> summary = new LinkedHashMap<>(4);
        summary.put("assignee_type", ap.assigneeType());
        summary.put("assignee_id", ap.assigneeId().toString());
        summary.put("status", ap.status());
        summary.put("execution_mode", ap.executionMode());
        jdbc.sql(CREATE_RULE_VERSION)
                .param("autopilot_id", ap.id())
                .param("workspace_id", ap.workspaceId())
                .param("published_by_type", publishedByType)
                .param("published_by_id", publishedById, Types.OTHER)
                .param("config_summary", toJsonString(summary), Types.OTHER)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .single();
    }

    private static boolean isSubstantiveAutopilotChange(AutopilotRow prev, AutopilotRow next) {
        return !Objects.equals(prev.assigneeType(), next.assigneeType())
                || !Objects.equals(prev.assigneeId(), next.assigneeId())
                || !Objects.equals(prev.status(), next.status())
                || !Objects.equals(prev.executionMode(), next.executionMode())
                || !Objects.equals(prev.description(), next.description())
                || !Objects.equals(prev.issueTitleTemplate(), next.issueTitleTemplate());
    }

    private static void checkDescriptionLength(String description) {
        if (description == null) {
            return;
        }
        int cp = description.codePointCount(0, description.length());
        if (cp > MAX_DESCRIPTION_RUNES) {
            throw AutopilotApiException.fieldTooLong("description", MAX_DESCRIPTION_RUNES, cp);
        }
    }

    private List<SubscriberCandidate> parseSubscribersNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return List.of();
        }
        if (!node.isArray()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }
        List<SubscriberInput> raw = new ArrayList<>(node.size());
        for (JsonNode item : node) {
            if (item == null || !item.isObject()) {
                throw AutopilotApiException.of(400, "invalid request body");
            }
            raw.add(new SubscriberInput(optionalText(item, "user_type"), optionalText(item, "user_id")));
        }
        return access.parseSubscribers(raw);
    }

    private List<WebhookEventFilter> parseEventFiltersNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return List.of();
        }
        if (!node.isArray()) {
            throw AutopilotApiException.of(400, "invalid request body");
        }
        try {
            return json.readerForListOf(WebhookEventFilter.class).readValue(node);
        } catch (Exception e) {
            throw AutopilotApiException.of(400, "invalid event_filters");
        }
    }

    private static boolean nonNullField(JsonNode obj, String field) {
        JsonNode child = obj.get(field);
        return child != null && !child.isNull();
    }

    private static String optionalText(JsonNode obj, String field) {
        JsonNode child = obj.get(field);
        return (child != null && child.isTextual()) ? child.asText() : null;
    }

    private static String nullableText(JsonNode obj, String field) {
        JsonNode child = obj.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (!child.isTextual()) {
            throw AutopilotApiException.of(400, "invalid " + field);
        }
        return child.asText();
    }

    private String toJsonString(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize JSON", e);
        }
    }
}
