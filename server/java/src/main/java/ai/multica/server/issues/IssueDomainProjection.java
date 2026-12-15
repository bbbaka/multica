package ai.multica.server.issues;

import static java.util.stream.Collectors.groupingBy;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.issues.AttachmentProjection.AttachmentView;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

/**
 * Loads issues by UUID or human identifier (enforcing hidden-project visibility) and projects
 * issues, comments, supplements, and agent tasks into exact Go wire JSON payloads.
 */
@Service
class IssueDomainProjection {
    static final UUID NO_PROJECT = new UUID(0, 0);
    static final Set<String> BUILT_IN_STATUSES =
            Set.of("backlog", "todo", "in_progress", "in_review", "blocked", "done", "cancelled");

    private static final SqlcQueries ISSUE_SQL = SqlcQueries.load("issue.sql");
    private static final String ISSUE_BY_ID = ISSUE_SQL.statement("GetIssueInWorkspace", "id", "workspace_id");
    private static final String ISSUE_BY_NUMBER = ISSUE_SQL.statement("GetIssueByNumber", "workspace_id", "number");
    private static final String ISSUE_ORIGINALS = ISSUE_SQL.statement("ListIssueRefsInWorkspace");
    private static final String LABELS_FOR_ISSUES =
            SqlcQueries.load("issue_label.sql").statement("ListLabelsForIssues");
    private static final String ISSUE_BLOCKERS =
            SqlcQueries.load("issue_blocker.sql").statement("ListIssueBlockers");
    private static final String STATUS_ENTRIES =
            SqlcQueries.load("issue_status.sql").statement("ListIssueStatusEntries");
    private static final String COMMENT_BY_ID =
            SqlcQueries.load("comment.sql").statement("GetCommentInWorkspace", "id", "workspace_id");
    private static final String COMMENT_REACTIONS =
            SqlcQueries.load("reaction.sql").statement("ListReactionsByCommentIDs", "comment_ids");
    private static final String SUPPLEMENTS_BY_COMMENT_IDS =
            SqlcQueries.load("supplement.sql").statement("ListTaskSupplementsByCommentIDs");
    private static final String TASK_BY_ID =
            SqlcQueries.load("agent.sql").statement("GetAgentTask", "id");
    private static final String TASK_SUPPLEMENT_METADATA =
            SqlcQueries.load("supplement.sql").statement("ListTaskSupplementMetadata");
    private static final String USERS_BY_IDS = SqlcQueries.load("user.sql").statement("GetUsersByIDs");

    private static final Set<String> PRECISE_SOURCES =
            Set.of("direct_human", "delegation", "comment_source", "trigger_owner", "rule_owner");
    private static final Pattern HOME = Pattern.compile("(?i)^(?:[a-z]:)?/(?:Users|home)/[^/]+(?:/(.*))?$");
    private static final DateTimeFormatter ACTIVITY_FMT = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd'T'HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .appendOffsetId()
            .toFormatter()
            .withZone(ZoneId.systemDefault());

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final AttachmentProjection attachments;
    private final AvatarUrls avatars;
    private final IssueActorSupport actors;

    IssueDomainProjection(
            JdbcClient jdbc,
            ObjectMapper json,
            AttachmentProjection attachments,
            AvatarUrls avatars,
            IssueActorSupport actors) {
        this.jdbc = jdbc;
        this.json = json;
        this.attachments = attachments;
        this.avatars = avatars;
        this.actors = actors;
    }

    record IssueRow(
            UUID id,
            UUID workspaceId,
            int number,
            String title,
            String description,
            String status,
            String priority,
            String assigneeType,
            UUID assigneeId,
            String creatorType,
            UUID creatorId,
            UUID requesterId,
            UUID parentIssueId,
            UUID projectId,
            BigDecimal position,
            Integer stage,
            String startDate,
            String dueDate,
            String createdAt,
            String updatedAt,
            long revision,
            @JsonInclude(JsonInclude.Include.NON_NULL) Long descriptionRevision,
            String lastActivityAt,
            JsonNode metadata,
            JsonNode properties,
            @JsonIgnore UUID duplicateOfIssueId,
            @JsonIgnore String originType,
            @JsonIgnore UUID originId,
            @JsonIgnore String triageState) {

        UUID activeDuplicateTarget() {
            return "cancelled".equals(status) ? duplicateOfIssueId : null;
        }
    }

    record IssueRefView(UUID id, String identifier, String title, String status) {}

    record IssueBlockerView(@JsonUnwrapped IssueRefView issue, String via, boolean closed) {}

    record LabelView(
            UUID id,
            UUID workspaceId,
            String resourceType,
            String name,
            String description,
            String color,
            long issueCount,
            String createdAt,
            String updatedAt) {}

    record IssueRunOutcome(
            String status,
            @JsonInclude(JsonInclude.Include.NON_NULL) String taskId,
            @JsonInclude(JsonInclude.Include.NON_NULL) String reasonCode) {}

    record IssueView(
            @JsonUnwrapped IssueRow issue,
            String identifier,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String statusCategory,
            String statusName,
            List<IssueBlockerView> blockedBy,
            int blockedCount,
            IssueRefView duplicateOf,
            @JsonInclude(JsonInclude.Include.NON_NULL) List<LabelView> labels,
            @JsonInclude(JsonInclude.Include.NON_NULL) List<AttachmentView> attachments,
            @JsonInclude(JsonInclude.Include.NON_NULL) IssueRunOutcome runOutcome) {}

    record CommentRow(
            UUID id,
            UUID workspaceId,
            UUID issueId,
            String authorType,
            UUID authorId,
            String content,
            String type,
            UUID parentId,
            Timestamp createdAtRaw,
            String createdAt,
            String updatedAt,
            long revision,
            String resolvedAt,
            String resolvedByType,
            UUID resolvedById,
            String pinnedAt,
            String pinnedByType,
            UUID pinnedById,
            UUID sourceTaskId,
            String deletedAt,
            UUID quickActionId,
            String actorSource,
            String actorSourceLabel) {}

    record ReactionView(
            UUID id, UUID commentId, String actorType, UUID actorId, String emoji, String createdAt) {}

    record CommentTriggerOutcome(String targetType, String targetId, String status, String reasonCode) {}

    record CommentSupplementView(
            String taskId,
            @JsonInclude(JsonInclude.Include.NON_NULL) UUID agentId,
            String status,
            @JsonInclude(JsonInclude.Include.NON_NULL) String failureReason,
            @JsonInclude(JsonInclude.Include.NON_NULL) String deliveredAt) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record CommentExtra(
            Long issueRevision,
            UUID sourceTaskId,
            String deletedAt,
            UUID quickActionId,
            String actorSource,
            String actorSourceLabel,
            List<CommentTriggerOutcome> triggerOutcomes,
            List<CommentSupplementView> supplements,
            String supplementTaskId,
            String supplementStatus,
            String supplementFailureReason,
            String supplementDeliveredAt) {}

    record CommentView(
            UUID id,
            UUID issueId,
            String authorType,
            UUID authorId,
            String content,
            String type,
            UUID parentId,
            String createdAt,
            String updatedAt,
            long revision,
            String resolvedAt,
            String resolvedByType,
            UUID resolvedById,
            String pinnedAt,
            String pinnedByType,
            UUID pinnedById,
            List<ReactionView> reactions,
            List<AttachmentView> attachments,
            @JsonUnwrapped CommentExtra extra) {}

    static UUID projectBucket(UUID projectId) {
        return projectId == null ? NO_PROJECT : projectId;
    }

    static boolean isProjectVisible(ReadContext ctx, UUID projectId) {
        return !ctx.hiddenProjectIds().contains(projectBucket(projectId));
    }

    IssueRow loadIssueOrThrow(ReadContext ctx, String rawKey) {
        IssueRow row = loadIssue(ctx, rawKey);
        if (row == null) {
            throw IssueApiException.notFound("issue not found");
        }
        return row;
    }

    IssueRow loadIssue(ReadContext ctx, String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            return null;
        }
        String key = rawKey.strip();
        try {
            int number = parseIssueNumber(key);
            if (number > 0) {
                String prefixPart = key.substring(0, key.lastIndexOf('-'));
                if (prefixPart.equalsIgnoreCase(ctx.issuePrefix(jdbc))) {
                    IssueRow byNum = jdbc.sql(ISSUE_BY_NUMBER)
                            .param("workspace_id", ctx.workspaceId())
                            .param("number", number)
                            .query(this::readIssueRow)
                            .optional()
                            .orElse(null);
                    if (byNum != null) {
                        return isProjectVisible(ctx, byNum.projectId()) ? byNum : null;
                    }
                }
            }
            UUID id = ReadContext.parseId(key);
            if (id == null) {
                return null;
            }
            return loadIssueById(ctx, id);
        } catch (DataAccessException e) {
            return null;
        }
    }

    IssueRow loadIssueById(ReadContext ctx, UUID id) {
        if (id == null) {
            return null;
        }
        IssueRow row = loadRawIssueInWorkspace(ctx.workspaceId(), id);
        return row != null && isProjectVisible(ctx, row.projectId()) ? row : null;
    }

    IssueRow loadRawIssueInWorkspace(UUID workspaceId, UUID id) {
        return jdbc.sql(ISSUE_BY_ID)
                .param("workspace_id", workspaceId)
                .param("id", id)
                .query(this::readIssueRow)
                .optional()
                .orElse(null);
    }

    IssueRow readIssueRow(ResultSet rs, int index) throws SQLException {
        Timestamp activity = rs.getTimestamp("last_activity_at");
        return new IssueRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getInt("number"),
                rs.getString("title"),
                rs.getString("description"),
                rs.getString("status"),
                rs.getString("priority"),
                rs.getString("assignee_type"),
                rs.getObject("assignee_id", UUID.class),
                rs.getString("creator_type"),
                rs.getObject("creator_id", UUID.class),
                rs.getObject("requester_user_id", UUID.class),
                rs.getObject("parent_issue_id", UUID.class),
                rs.getObject("project_id", UUID.class),
                BigDecimal.valueOf(rs.getDouble("position")).stripTrailingZeros(),
                rs.getObject("stage", Integer.class),
                rs.getString("start_date"),
                rs.getString("due_date"),
                ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")),
                rs.getLong("revision"),
                rs.getObject("description_revision", Long.class),
                activity == null ? null : ACTIVITY_FMT.format(activity.toInstant()),
                parseJsonMapOrEmpty(rs.getString("metadata")),
                parseJsonMapOrEmpty(rs.getString("properties")),
                rs.getObject("duplicate_of_issue_id", UUID.class),
                rs.getString("origin_type"),
                rs.getObject("origin_id", UUID.class),
                rs.getString("triage_state"));
    }

    IssueView projectIssue(
            ReadContext ctx,
            IssueRow row,
            boolean includeLabels,
            List<AttachmentView> issueAttachments,
            IssueRunOutcome runOutcome) {
        return projectIssues(ctx, List.of(row), includeLabels, issueAttachments, runOutcome)
                .getFirst();
    }

    IssueView projectIssueUnfiltered(UUID workspaceId, IssueRow row) {
        ReadContext unfiltered = new ReadContext(null, workspaceId, "member", "", "", List.of(), false);
        return projectIssue(unfiltered, row, false, null, null);
    }

    List<IssueView> projectIssues(
            ReadContext ctx,
            List<IssueRow> rows,
            boolean includeLabels,
            List<AttachmentView> singleIssueAttachments,
            IssueRunOutcome singleRunOutcome) {
        if (rows.isEmpty()) {
            return List.of();
        }
        String prefix = issuePrefix(ctx.workspaceId()) + "-";
        Set<UUID> hidden = Set.copyOf(ctx.hiddenProjectIds());
        Map<String, CustomStatus> statuses = loadCustomStatuses(ctx.workspaceId(), rows);
        Map<UUID, IssueRefView> originals = loadOriginals(ctx.workspaceId(), rows, hidden, prefix);
        Map<UUID, BlockerGroup> blockers = loadBlockers(ctx.workspaceId(), rows, hidden, prefix);
        Map<UUID, List<LabelView>> labels = includeLabels ? loadLabels(ctx.workspaceId(), rows) : null;

        List<IssueView> out = new ArrayList<>(rows.size());
        for (int i = 0; i < rows.size(); i++) {
            IssueRow row = rows.get(i);
            CustomStatus custom = statuses.get(row.status());
            BlockerGroup bg = blockers.get(row.id());
            UUID origId = row.activeDuplicateTarget();
            List<AttachmentView> att =
                    (i == 0 && singleIssueAttachments != null && !singleIssueAttachments.isEmpty())
                            ? singleIssueAttachments
                            : null;
            IssueRunOutcome outcome = i == 0 ? singleRunOutcome : null;
            out.add(new IssueView(
                    row,
                    prefix + row.number(),
                    statusCategoryWire(row.status(), custom),
                    custom == null ? "" : custom.name(),
                    bg == null ? List.of() : bg.visible,
                    bg == null ? 0 : bg.unfinishedCount,
                    origId == null ? null : originals.get(origId),
                    labels == null ? null : labels.getOrDefault(row.id(), List.of()),
                    att,
                    outcome));
        }
        return out;
    }

    String issuePrefix(UUID workspaceId) {
        try {
            return jdbc.sql("SELECT issue_prefix, name FROM workspace WHERE id = ?")
                    .param(workspaceId)
                    .query((rs, row) -> {
                        String prefix = rs.getString("issue_prefix");
                        if (prefix != null && !prefix.isEmpty()) {
                            return prefix;
                        }
                        String letters =
                                rs.getString("name").replaceAll("[^a-zA-Z]", "").toUpperCase(Locale.ROOT);
                        return letters.isEmpty() ? "WS" : letters.substring(0, Math.min(3, letters.length()));
                    })
                    .optional()
                    .orElse("WS");
        } catch (DataAccessException e) {
            return "WS";
        }
    }

    private record CustomStatus(String key, String name, String wireCategory) {}

    private static String statusCategoryWire(String statusKey, CustomStatus custom) {
        if (BUILT_IN_STATUSES.contains(statusKey)) {
            return statusKey;
        }
        return custom == null ? "" : custom.wireCategory();
    }

    private Map<String, CustomStatus> loadCustomStatuses(UUID workspaceId, List<IssueRow> rows) {
        if (rows.stream().allMatch(r -> BUILT_IN_STATUSES.contains(r.status()))) {
            return Map.of();
        }
        Map<String, CustomStatus> map = new HashMap<>();
        try {
            jdbc.sql(STATUS_ENTRIES)
                    .param("workspace_id", workspaceId)
                    .param("include_archived", true)
                    .query(rs -> {
                        String key = rs.getString("key");
                        if (!BUILT_IN_STATUSES.contains(key)) {
                            String rawCat = rs.getString("category");
                            String wireCat = switch (rawCat == null ? "" : rawCat) {
                                case "unstarted" -> "todo";
                                case "started" -> "in_progress";
                                case "closed" -> "cancelled";
                                default -> rawCat == null ? "" : rawCat;
                            };
                            map.put(key, new CustomStatus(key, rs.getString("name"), wireCat));
                        }
                    });
        } catch (DataAccessException ignored) {
            // Unresolved custom statuses omit status_category.
        }
        return map;
    }

    private Map<UUID, IssueRefView> loadOriginals(
            UUID workspaceId, List<IssueRow> rows, Set<UUID> hidden, String prefix) {
        Object[] ids = rows.stream()
                .map(IssueRow::activeDuplicateTarget)
                .filter(Objects::nonNull)
                .distinct()
                .toArray();
        if (ids.length == 0) {
            return Map.of();
        }
        Map<UUID, IssueRefView> refs = new HashMap<>();
        try {
            jdbc.sql(ISSUE_ORIGINALS)
                    .param("workspace_id", workspaceId)
                    .param("ids", new SqlArrayValue("uuid", ids))
                    .query(rs -> {
                        if (!hidden.contains(projectBucket(rs.getObject("project_id", UUID.class)))) {
                            UUID id = rs.getObject("id", UUID.class);
                            refs.put(
                                    id,
                                    new IssueRefView(
                                            id,
                                            prefix + rs.getInt("number"),
                                            rs.getString("title"),
                                            rs.getString("status")));
                        }
                    });
        } catch (DataAccessException ignored) {
            return Map.of();
        }
        return refs;
    }

    private static final class BlockerGroup {
        final List<IssueBlockerView> visible = new ArrayList<>();
        int unfinishedCount;
    }

    private Map<UUID, BlockerGroup> loadBlockers(
            UUID workspaceId, List<IssueRow> rows, Set<UUID> hidden, String prefix) {
        Map<UUID, BlockerGroup> map = new HashMap<>();
        try {
            jdbc.sql(ISSUE_BLOCKERS)
                    .param("workspace_id", workspaceId)
                    .param("issue_ids", new SqlArrayValue("uuid", rows.stream().map(IssueRow::id).toArray()))
                    .query(rs -> {
                        UUID issueId = rs.getObject("issue_id", UUID.class);
                        BlockerGroup group = map.computeIfAbsent(issueId, ignored -> new BlockerGroup());
                        boolean closed = rs.getBoolean("closed");
                        if (!closed) {
                            group.unfinishedCount++;
                        }
                        if (!hidden.contains(projectBucket(rs.getObject("project_id", UUID.class)))) {
                            IssueRefView ref = new IssueRefView(
                                    rs.getObject("id", UUID.class),
                                    prefix + rs.getInt("number"),
                                    rs.getString("title"),
                                    rs.getString("status"));
                            group.visible.add(new IssueBlockerView(ref, rs.getString("via"), closed));
                        }
                    });
        } catch (DataAccessException ignored) {
            return Map.of();
        }
        return map;
    }

    private Map<UUID, List<LabelView>> loadLabels(UUID workspaceId, List<IssueRow> rows) {
        Map<UUID, List<LabelView>> map = new HashMap<>();
        try {
            jdbc.sql(LABELS_FOR_ISSUES)
                    .param("workspace_id", workspaceId)
                    .param("issue_ids", new SqlArrayValue("uuid", rows.stream().map(IssueRow::id).toArray()))
                    .query(rs -> {
                        UUID issueId = rs.getObject("issue_id", UUID.class);
                        map.computeIfAbsent(issueId, ignored -> new ArrayList<>())
                                .add(new LabelView(
                                        rs.getObject("id", UUID.class),
                                        rs.getObject("workspace_id", UUID.class),
                                        rs.getString("resource_type"),
                                        rs.getString("name"),
                                        rs.getString("description"),
                                        rs.getString("color"),
                                        0,
                                        ReadContext.timestamp(rs.getTimestamp("created_at")),
                                        ReadContext.timestamp(rs.getTimestamp("updated_at"))));
                    });
        } catch (DataAccessException ignored) {
            return Map.of();
        }
        return map;
    }

    CommentRow loadCommentInWorkspace(UUID workspaceId, UUID commentId) {
        if (commentId == null) {
            return null;
        }
        return jdbc.sql(COMMENT_BY_ID)
                .param("id", commentId)
                .param("workspace_id", workspaceId)
                .query(this::readCommentRow)
                .optional()
                .orElse(null);
    }

    CommentRow readCommentRow(ResultSet rs, int index) throws SQLException {
        String deletedAt = ReadContext.timestamp(rs.getTimestamp("deleted_at"));
        Timestamp createdRaw = rs.getTimestamp("created_at");
        return new CommentRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("issue_id", UUID.class),
                rs.getString("author_type"),
                rs.getObject("author_id", UUID.class),
                deletedAt == null ? rs.getString("content") : "",
                rs.getString("type"),
                rs.getObject("parent_id", UUID.class),
                createdRaw,
                ReadContext.timestamp(createdRaw),
                ReadContext.timestamp(rs.getTimestamp("updated_at")),
                rs.getLong("revision"),
                ReadContext.timestamp(rs.getTimestamp("resolved_at")),
                rs.getString("resolved_by_type"),
                rs.getObject("resolved_by_id", UUID.class),
                ReadContext.timestamp(rs.getTimestamp("pinned_at")),
                rs.getString("pinned_by_type"),
                rs.getObject("pinned_by_id", UUID.class),
                rs.getObject("source_task_id", UUID.class),
                deletedAt,
                rs.getObject("quick_action_id", UUID.class),
                rs.getString("actor_source"),
                rs.getString("actor_source_label"));
    }

    CommentView projectComment(
            UUID workspaceId,
            CommentRow row,
            HttpServletRequest request,
            Long issueRevision,
            List<CommentTriggerOutcome> triggerOutcomes,
            List<CommentSupplementView> explicitSupplements) {
        List<ReactionView> reactions = row.deletedAt() == null ? loadCommentReactions(workspaceId, row.id()) : List.of();
        List<AttachmentView> files =
                row.deletedAt() == null ? attachments.byComment(workspaceId, row.id(), request) : List.of();
        List<CommentSupplementView> supplements = explicitSupplements != null
                ? explicitSupplements
                : (row.deletedAt() == null ? loadCommentSupplements(workspaceId, row.id()) : List.of());

        List<CommentSupplementView> nonEmptySupplements = supplements.isEmpty() ? null : supplements;
        CommentSupplementView firstSupp = supplements.isEmpty() ? null : supplements.getFirst();
        List<CommentTriggerOutcome> nonEmptyTriggers =
                (triggerOutcomes == null || triggerOutcomes.isEmpty()) ? null : triggerOutcomes;

        CommentExtra extra = new CommentExtra(
                issueRevision != null && issueRevision > 0 ? issueRevision : null,
                row.sourceTaskId(),
                row.deletedAt(),
                row.quickActionId(),
                row.actorSource(),
                row.actorSourceLabel(),
                nonEmptyTriggers,
                nonEmptySupplements,
                firstSupp == null ? null : firstSupp.taskId(),
                firstSupp == null ? null : firstSupp.status(),
                firstSupp == null ? null : firstSupp.failureReason(),
                firstSupp == null ? null : firstSupp.deliveredAt());

        return new CommentView(
                row.id(),
                row.issueId(),
                row.authorType(),
                row.authorId(),
                row.content(),
                row.type(),
                row.parentId(),
                row.createdAt(),
                row.updatedAt(),
                row.revision(),
                row.resolvedAt(),
                row.resolvedByType(),
                row.resolvedById(),
                row.pinnedAt(),
                row.pinnedByType(),
                row.pinnedById(),
                reactions,
                files,
                extra);
    }

    private List<ReactionView> loadCommentReactions(UUID workspaceId, UUID commentId) {
        try {
            return jdbc.sql(COMMENT_REACTIONS)
                    .param("comment_ids", new SqlArrayValue("uuid", new Object[] {commentId}))
                    .query((rs, n) -> {
                        if (!workspaceId.equals(rs.getObject("workspace_id", UUID.class))) {
                            return null;
                        }
                        return new ReactionView(
                                rs.getObject("id", UUID.class),
                                rs.getObject("comment_id", UUID.class),
                                rs.getString("actor_type"),
                                rs.getObject("actor_id", UUID.class),
                                rs.getString("emoji"),
                                ReadContext.timestamp(rs.getTimestamp("created_at")));
                    })
                    .list()
                    .stream()
                    .filter(Objects::nonNull)
                    .toList();
        } catch (DataAccessException e) {
            return List.of();
        }
    }

    List<CommentSupplementView> loadCommentSupplements(UUID workspaceId, UUID commentId) {
        try {
            return jdbc.sql(SUPPLEMENTS_BY_COMMENT_IDS)
                    .param("workspace_id", workspaceId)
                    .param("comment_ids", new SqlArrayValue("uuid", new Object[] {commentId}))
                    .query((rs, n) -> new CommentSupplementView(
                            rs.getObject("task_id", UUID.class).toString(),
                            rs.getObject("agent_id", UUID.class),
                            rs.getString("status"),
                            rs.getString("failure_reason"),
                            ReadContext.timestamp(rs.getTimestamp("delivered_at"))))
                    .list();
        } catch (DataAccessException e) {
            return List.of();
        }
    }

    ObjectNode projectTaskById(ReadContext ctx, HttpServletRequest request, UUID taskId) {
        ObjectNode node = jdbc.sql(TASK_BY_ID)
                .param("id", taskId)
                .query((rs, i) -> mapTaskNode(rs, ctx.workspaceId()))
                .optional()
                .orElseThrow(() -> IssueApiException.notFound("task not found"));
        enrichTaskAttributionUsers(List.of(node));
        hydrateTaskSupplements(ctx, request, List.of(node));
        return node;
    }

    private ObjectNode mapTaskNode(ResultSet rs, UUID workspaceId) throws SQLException {
        ObjectNode task = json.createObjectNode();
        JsonNode context = parseJsonOrNull(rs.getString("context"));
        String id = rs.getString("id");
        task.put("id", id).put("workspace_id", workspaceId.toString());
        for (String field : List.of("agent_id", "runtime_id", "issue_id", "status")) {
            String value = rs.getString(field);
            task.put(field, value == null ? "" : value);
        }
        for (String field : List.of("priority", "attempt", "max_attempts")) {
            task.put(field, rs.getInt(field));
        }
        for (String field : List.of("created_at", "dispatched_at", "started_at", "completed_at")) {
            task.put(field, ReadContext.timestamp(rs.getTimestamp(field)));
        }
        putOptional(task, "failure_reason", rs.getString("failure_reason"));
        putOptional(task, "parent_task_id", rs.getString("parent_task_id"));
        if (rs.getBoolean("is_leader_task")) {
            task.put("is_leader_task", true);
        }
        task.put("kind", determineTaskKind(rs, context));
        task.set("result", parseJsonOrNull(rs.getString("result")));
        task.put("error", rs.getString("error"));
        for (String field : List.of(
                "branch_name",
                "transcript_purged_by",
                "trigger_comment_id",
                "comment_thread_id",
                "handoff_note",
                "chat_session_id",
                "autopilot_run_id",
                "doc_id",
                "doc_thread_id",
                "doc_comment_id")) {
            putOptional(task, field, rs.getString(field));
        }
        if (rs.getString("trigger_summary") != null) {
            task.put("trigger_summary", rs.getString("trigger_summary"));
        }
        putOptional(
                task,
                "squad_id",
                rs.getString("usage_squad_id") == null ? rs.getString("squad_id") : rs.getString("usage_squad_id"));
        putOptional(task, "transcript_purged_at", ReadContext.timestamp(rs.getTimestamp("transcript_purged_at")));
        for (String field : List.of("coalesced_comment_ids", "delivered_comment_ids")) {
            var array = rs.getArray(field);
            var ids = task.putArray(field);
            if (array != null) {
                for (Object item : (Object[]) array.getArray()) {
                    if (item != null) {
                        ids.add(item.toString());
                    }
                }
            }
            if (ids.isEmpty() && "coalesced_comment_ids".equals(field)) {
                task.remove(field);
            }
        }
        String work = rs.getString("work_dir");
        String durable = rs.getString("durable_work_dir");
        putOptional(task, "work_dir", work);
        putOptional(task, "relative_work_dir", relativePath(work, workspaceId.toString(), id));
        putOptional(task, "durable_work_dir", durable);
        putOptional(task, "relative_durable_work_dir", relativePath(durable, null, null));
        putOptional(task, "wakeup_id", context.path("wakeup_id").textValue());
        putOptional(task, "wakeup_system_rule", context.path("wakeup_system").textValue());
        List<String> notes = new ArrayList<>();
        for (JsonNode joined : context.path("wakeup_joined")) {
            String note = joined.path("note").textValue();
            if (note != null && !note.isBlank()) {
                notes.add(note.strip());
            }
        }
        putOptional(task, "wakeup_joined", String.join("\n\n", notes));
        if ("cancelled".equals(rs.getString("status"))) {
            populateCancellation(rs, context, task, id);
        }
        populateAttribution(rs, task.putObject("attribution"));
        return task;
    }

    private static String determineTaskKind(ResultSet rs, JsonNode context) throws SQLException {
        if (rs.getString("chat_session_id") != null) return "chat";
        if (rs.getString("autopilot_run_id") != null) return "autopilot";
        if (rs.getString("doc_id") != null) return "doc_comment";
        if (rs.getString("issue_id") == null || "quick_create".equals(context.path("type").textValue())) {
            return "quick_create";
        }
        return rs.getString("trigger_comment_id") == null ? "direct" : "comment";
    }

    private static void populateCancellation(ResultSet rs, JsonNode context, ObjectNode task, String id)
            throws SQLException {
        if (id.equals(context.path("comment_change_cancelled_task_id").textValue())) {
            task.put("cancelled_by_comment_change", true);
        }
        if (id.equals(context.path("reassigned_cancelled_task_id").textValue())) {
            for (String field : List.of("reassigned_to_agent_id", "reassigned_to_task_id")) {
                putOptional(task, field, context.path(field).textValue());
            }
        }
        String type = rs.getString("cancelled_by_type");
        if (type != null && !type.isEmpty()) {
            ObjectNode actor = task.putObject("cancelled_by").put("type", type);
            putOptional(actor, "id", rs.getString("cancelled_by_id"));
            putOptional(actor, "name", rs.getString("cancelled_by_name"));
        }
    }

    private static void populateAttribution(ResultSet rs, ObjectNode out) throws SQLException {
        String source = rs.getString("originator_source");
        source = (source == null || source.isEmpty()) ? "unattributed" : source;
        out.put("source", source).put("precise", PRECISE_SOURCES.contains(source));
        for (String field : List.of(
                "rule_version_id", "delegated_from_task_id", "retry_of_task_id", "rerun_of_task_id")) {
            putOptional(out, field, rs.getString(field));
        }
        if (rs.getString("accountable_user_id") != null) {
            out.putObject("initiator").put("id", rs.getString("accountable_user_id"));
        }
        if (rs.getString("originator_user_id") != null) {
            out.putObject("originator").put("id", rs.getString("originator_user_id"));
        }
        String kind = rs.getString("trigger_evidence_kind");
        if (kind != null && !kind.isEmpty()) {
            String ref = rs.getString("trigger_evidence_ref_id");
            out.putObject("evidence").put("kind", kind).put("ref_id", ref == null ? "" : ref);
        }
    }

    private void enrichTaskAttributionUsers(List<ObjectNode> tasks) {
        Map<UUID, List<ObjectNode>> targets = new HashMap<>();
        for (ObjectNode task : tasks) {
            for (String role : List.of("initiator", "originator")) {
                if (task.path("attribution").get(role) instanceof ObjectNode ref) {
                    targets.computeIfAbsent(UUID.fromString(ref.get("id").textValue()), k -> new ArrayList<>())
                            .add(ref);
                }
            }
        }
        if (targets.isEmpty()) {
            return;
        }
        try {
            List<ObjectNode> users = jdbc.sql(USERS_BY_IDS)
                    .param("ids", new SqlArrayValue("uuid", targets.keySet().toArray()))
                    .query((rs, i) -> mapUserNode(rs))
                    .list();
            for (ObjectNode u : users) {
                List<ObjectNode> refs = targets.get(UUID.fromString(u.get("id").textValue()));
                if (refs != null) {
                    refs.forEach(ref -> ref.setAll(u));
                }
            }
        } catch (DataAccessException ignored) {
            // Attribution user enrichment is best-effort.
        }
    }

    private ObjectNode mapUserNode(ResultSet rs) throws SQLException {
        ObjectNode result = json.createObjectNode().put("id", rs.getString("id"));
        String name = rs.getString("name");
        putOptional(result, "name", name);
        putOptional(result, "email", rs.getString("email"));
        putOptional(result, "avatar_url", avatars.resolve(rs.getString("avatar_url")));
        String login = rs.getString("github_login");
        login = login == null ? "" : login.strip();
        putOptional(result, "github_login", login);
        String email = rs.getString("git_email");
        long githubId = rs.getLong("github_user_id");
        if ((email == null || email.isBlank()) && githubId > 0 && !login.isEmpty()) {
            email = githubId + "+" + login + "@users.noreply.github.com";
        }
        if (email != null && !email.isBlank()) {
            String gitName = rs.getString("git_name");
            gitName = (gitName == null || gitName.isBlank()) ? name : gitName;
            putOptional(result, "git_email", email.strip());
            putOptional(result, "git_name", (gitName == null || gitName.isBlank()) ? login : gitName.strip());
        }
        return result;
    }

    private void hydrateTaskSupplements(ReadContext ctx, HttpServletRequest request, List<ObjectNode> tasks) {
        Map<UUID, ObjectNode> byId = new HashMap<>();
        for (ObjectNode task : tasks) {
            byId.put(UUID.fromString(task.required("id").asText()), task);
        }
        if (byId.isEmpty()) {
            return;
        }
        try {
            record Meta(UUID taskId, String capability, UUID[] commentIds) {}
            List<Meta> metadata = jdbc.sql(TASK_SUPPLEMENT_METADATA)
                    .param("workspace_id", ctx.workspaceId())
                    .param("task_ids", new SqlArrayValue("uuid", byId.keySet().toArray()))
                    .query((rs, i) -> {
                        var arr = rs.getArray("comment_ids");
                        try {
                            return new Meta(
                                    rs.getObject("task_id", UUID.class),
                                    rs.getString("capability"),
                                    arr == null ? new UUID[0] : (UUID[]) arr.getArray());
                        } finally {
                            if (arr != null) {
                                arr.free();
                            }
                        }
                    })
                    .list();
            TaskActor taskActor = request == null ? null : TaskActor.from(request);
            Map<UUID, List<ObjectNode>> running = new HashMap<>();
            for (Meta row : metadata) {
                ObjectNode task = byId.get(row.taskId());
                if (task == null) {
                    continue;
                }
                if (row.capability() != null && !row.capability().isEmpty()) {
                    task.put("supplement_capability", row.capability());
                }
                if (row.commentIds().length > 0) {
                    var ids = task.putArray("supplement_comment_ids");
                    for (UUID cid : row.commentIds()) {
                        if (cid != null) {
                            ids.add(cid.toString());
                        }
                    }
                }
                if ("task-supplement-v1".equals(row.capability()) && "running".equals(task.path("status").asText())) {
                    UUID agentId = ReadContext.parseId(task.path("agent_id").asText());
                    if (agentId != null && (taskActor == null || !agentId.equals(taskActor.agentId()))) {
                        running.computeIfAbsent(agentId, ignored -> new ArrayList<>()).add(task);
                    }
                }
            }
            if (!running.isEmpty() && request != null && ctx.userId() != null && !"guest".equals(ctx.role())) {
                for (UUID allowedAgent : actors.invokableAgentIds(request, ctx, running.keySet())) {
                    running.get(allowedAgent).forEach(t -> t.put("can_supplement", true));
                }
            }
        } catch (DataAccessException ignored) {
            // Optional metadata hydration.
        }
    }

    private JsonNode parseJsonOrNull(String raw) throws SQLException {
        try {
            return raw == null ? json.nullNode() : json.readTree(raw);
        } catch (JsonProcessingException e) {
            throw new SQLException("Invalid JSON column", e);
        }
    }

    private JsonNode parseJsonMapOrEmpty(String raw) {
        if (raw == null || raw.isBlank()) {
            return json.createObjectNode();
        }
        try {
            JsonNode node = json.readTree(raw);
            return node != null && node.isObject() ? node : json.createObjectNode();
        } catch (JsonProcessingException e) {
            return json.createObjectNode();
        }
    }

    private static void putOptional(ObjectNode out, String field, String value) {
        if (value != null && !value.isEmpty()) {
            out.put(field, value);
        }
    }

    static int parseIssueNumber(String key) {
        int dash = key.lastIndexOf('-');
        if (dash <= 0 || dash + 1 >= key.length()) {
            return 0;
        }
        long num = 0;
        for (int i = dash + 1; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c < '0' || c > '9') {
                return 0;
            }
            num = num * 10 + (c - '0');
            if (num > Integer.MAX_VALUE) {
                return 0;
            }
        }
        return (int) num;
    }

    private static String relativePath(String raw, String workspace, String task) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        String path = raw.replace('\\', '/');
        if (workspace != null && task != null) {
            String[] parts = path.split("/", -1);
            for (int i = 0; i < parts.length - 1; i++) {
                if (matchesSegment(parts[i], workspace, true) && matchesSegment(parts[i + 1], task, false)) {
                    return String.join("/", List.of(parts).subList(i, parts.length));
                }
            }
        }
        var home = HOME.matcher(path);
        if (home.matches()) {
            return home.group(1) == null ? "" : home.group(1);
        }
        int end = path.length();
        while (end > 0 && path.charAt(end - 1) == '/') {
            end--;
        }
        return path.substring(path.lastIndexOf('/', end - 1) + 1, end);
    }

    private static boolean matchesSegment(String segment, String id, boolean workspace) {
        String compact = id.replace("-", "");
        String legacy = compact.substring(0, 8);
        String current = compact.substring(compact.length() - 12);
        String value = segment.toLowerCase(Locale.ROOT);
        return (workspace ? value.equals(id) : value.equals(current) || value.equals(legacy))
                || value.endsWith("-" + current)
                || value.endsWith("-" + legacy);
    }
}
