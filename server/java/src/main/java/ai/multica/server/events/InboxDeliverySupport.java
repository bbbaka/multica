package ai.multica.server.events;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements inbox delivery, preference mute filtering, snooze wake/join semantics, subscription
 * tier filtering, parent bubbling, project subscriber fanout, and actor/status auto-archiving.
 */
public final class InboxDeliverySupport {
    static final String SEVERITY_INFO = "info";
    static final String SEVERITY_ACTION_REQUIRED = "action_required";

    private static final SqlcQueries INBOX_SQL = SqlcQueries.load("inbox.sql");
    private static final SqlcQueries SUBSCRIBER_SQL = SqlcQueries.load("subscriber.sql");
    private static final SqlcQueries PROJECT_SUBSCRIBER_SQL = SqlcQueries.load("project_subscriber.sql");
    private static final SqlcQueries COMMENT_SQL = SqlcQueries.load("comment.sql");

    private static final String CREATE_INBOX_ITEM = INBOX_SQL.statement(
            "CreateInboxItem",
            "workspace_id",
            "recipient_type",
            "recipient_id",
            "type",
            "severity",
            "issue_id",
            "title",
            "body",
            "actor_type",
            "actor_id",
            "details");
    private static final String UNSNOOZE_INBOX_GROUP =
            INBOX_SQL.statement("UnsnoozeInboxGroup", "workspace_id", "recipient_type", "recipient_id", "issue_id");
    private static final String HAND_INBOX_RETURN_TO_ROW =
            INBOX_SQL.statement("HandInboxReturnToRow", "workspace_id", "recipient_type", "recipient_id", "issue_id");
    private static final String ARCHIVE_INBOX_BY_ISSUE =
            INBOX_SQL.statement("ArchiveInboxByIssue", "workspace_id", "recipient_type", "recipient_id", "issue_id");
    private static final String ARCHIVE_INBOX_BY_ISSUE_AND_TYPE =
            INBOX_SQL.statement("ArchiveInboxByIssueAndType", "workspace_id", "issue_id", "type");

    private static final String LIST_ISSUE_SUBSCRIBERS = SUBSCRIBER_SQL.statement("ListIssueSubscribers", "issue_id");
    private static final String LIST_PROJECT_SUBSCRIBERS_FOR_ISSUE =
            PROJECT_SUBSCRIBER_SQL.statement("ListProjectSubscribersForIssue");
    private static final String LIST_THREAD_MEMBER_AUTHORS =
            COMMENT_SQL.statement("ListThreadMemberAuthors");

    private static final Map<String, String> TYPE_GROUPS = Map.ofEntries(
            Map.entry("issue_assigned", "assignments"),
            Map.entry("unassigned", "assignments"),
            Map.entry("assignee_changed", "assignments"),
            Map.entry("status_changed", "status_changes"),
            Map.entry("new_comment", "comments"),
            Map.entry("mentioned", "mentions"),
            Map.entry("reaction_added", "reactions"),
            Map.entry("priority_changed", "updates"),
            Map.entry("due_date_changed", "updates"),
            Map.entry("start_date_changed", "updates"),
            Map.entry("children_done", "updates"),
            Map.entry("blockers_done", "updates"),
            Map.entry("task_completed", "agent_activity"),
            Map.entry("task_failed", "agent_activity"),
            Map.entry("issue_created", "new_issues"),
            Map.entry("member_joined", "system_notifications"),
            Map.entry("project_owner_joined", "system_notifications"),
            Map.entry("app_action_requested", "system_notifications"),
            Map.entry("app_action_reminder", "system_notifications"),
            Map.entry("daemon_update_available", "system_notifications"),
            Map.entry("autopilot_paused", "system_notifications"));

    private static final Set<String> MUTED_BY_DEFAULT_GROUPS = Set.of("status_changes", "squad_handoffs");
    private static final Set<String> PASSIVE_SUBSCRIBER_REASONS =
            Set.of("creator", "assignee", "commenter", "mentioned");

    private final JdbcClient jdbc;
    private final TransactionTemplate deliveryTx;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;

    public InboxDeliverySupport(
            JdbcClient jdbc,
            TransactionTemplate deliveryTx,
            ApplicationEventPublisher events,
            ObjectMapper json) {
        this.jdbc = jdbc;
        this.deliveryTx = deliveryTx;
        this.events = events;
        this.json = json;
    }

    record IssueSnapshot(
            UUID id,
            UUID workspaceId,
            UUID projectId,
            UUID parentIssueId,
            String title,
            String status,
            String priority,
            String assigneeType,
            UUID assigneeId,
            String creatorType,
            UUID creatorId,
            UUID requesterUserId,
            String originType,
            UUID originId) {}

    record DeliverParams(
            UUID workspaceId,
            String recipientType,
            UUID recipientId,
            String type,
            String severity,
            UUID issueId,
            String title,
            String body,
            String actorType,
            UUID actorId,
            Map<String, String> details) {}

    record CreatedInboxRow(
            UUID id,
            UUID workspaceId,
            String recipientType,
            UUID recipientId,
            String type,
            String severity,
            UUID issueId,
            String title,
            String body,
            String actorType,
            UUID actorId,
            String detailsJson,
            boolean read,
            boolean archived,
            Instant createdAt,
            Instant snoozedUntil,
            Instant snoozedAt) {

        static CreatedInboxRow fromResultSet(ResultSet rs) throws SQLException {
            Timestamp created = rs.getTimestamp("created_at");
            Timestamp snoozedUntil = rs.getTimestamp("snoozed_until");
            Timestamp snoozedAt = rs.getTimestamp("snoozed_at");
            return new CreatedInboxRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getString("recipient_type"),
                    rs.getObject("recipient_id", UUID.class),
                    rs.getString("type"),
                    rs.getString("severity"),
                    rs.getObject("issue_id", UUID.class),
                    rs.getString("title"),
                    rs.getString("body"),
                    rs.getString("actor_type"),
                    rs.getObject("actor_id", UUID.class),
                    rs.getString("details"),
                    rs.getBoolean("read"),
                    rs.getBoolean("archived"),
                    created == null ? Instant.now() : created.toInstant(),
                    snoozedUntil == null ? null : snoozedUntil.toInstant(),
                    snoozedAt == null ? null : snoozedAt.toInstant());
        }
    }

    private record SubscriberRow(String userType, UUID userId, String reason) {}

    private enum DeliveryTier {
        ALL,
        KEY_UPDATES,
        DELEGATED
    }

    /** Delivers a single inbox notification if recipient preferences and membership allow it. */
    public boolean deliverWakeup(UUID workspace, UUID recipient, String type, UUID issue, String title,
            Map<String, ?> facts) {
        return deliver(new DeliverParams(workspace, "member", recipient, type, SEVERITY_INFO, issue,
                title, null, "system", null, Map.of()), facts);
    }

    public boolean deliverQuickCreate(UUID workspace, UUID recipient, UUID agent, String type,
            UUID issue, String title, String body, Map<String, ?> facts) {
        return deliver(new DeliverParams(workspace, "member", recipient, type,
                issue == null ? SEVERITY_ACTION_REQUIRED : SEVERITY_INFO, issue, title, body,
                "agent", agent, Map.of()), facts);
    }

    public boolean deliverAutopilotPause(UUID workspace, UUID recipient, String title, String body, Map<String, ?> facts) {
        return deliver(new DeliverParams(workspace, "member", recipient, "autopilot_paused", "attention", null,
                title, body, "system", null, Map.of()), facts);
    }

    boolean deliver(DeliverParams params) {
        return deliver(params, null);
    }

    private boolean deliver(DeliverParams params, Map<String, ?> facts) {
        if (params.workspaceId() == null || params.recipientId() == null || params.recipientType() == null) {
            return false;
        }
        // Never self-notify the actor who triggered the event.
        if (params.actorId() != null
                && params.recipientType().equals(params.actorType())
                && params.recipientId().equals(params.actorId())) {
            return false;
        }

        Map<String, String> details = params.details() != null ? params.details() : Map.of();
        if ("member".equals(params.recipientType())) {
            Map<String, String> prefs = loadMemberPreferences(params.workspaceId(), params.recipientId());
            if (isMutedByPreferences(params.type(), details, prefs)) {
                return false;
            }
        }

        String detailsJson = toJsonString(facts == null ? details : facts);
        record DeliveredOutcome(String eventType, Map<String, Object> itemPayload) {}
        DeliveredOutcome outcome = deliveryTx.execute(tx -> {
            CreatedInboxRow row = jdbc.sql(CREATE_INBOX_ITEM)
                    .param("workspace_id", params.workspaceId())
                    .param("recipient_type", params.recipientType())
                    .param("recipient_id", params.recipientId())
                    .param("type", params.type())
                    .param("severity", params.severity() != null ? params.severity() : SEVERITY_INFO)
                    .param("issue_id", params.issueId(), Types.OTHER)
                    .param("title", params.title() != null ? params.title() : "")
                    .param("body", params.body(), Types.VARCHAR)
                    .param("actor_type", params.actorType(), Types.VARCHAR)
                    .param("actor_id", params.actorId(), Types.OTHER)
                    .param("details", detailsJson, Types.OTHER)
                    .param("id", UuidV7.next(), Types.OTHER)
                    .query((rs, i) -> CreatedInboxRow.fromResultSet(rs))
                    .optional()
                    .orElse(null);
            if (row == null) {
                return null;
            }

            Instant effectiveSnoozedUntil = row.snoozedUntil();
            Instant effectiveSnoozedAt = row.snoozedAt();
            if (effectiveSnoozedUntil != null && params.issueId() != null) {
                if (wakesSnooze(params.type(), details)) {
                    jdbc.sql(UNSNOOZE_INBOX_GROUP)
                            .param("workspace_id", params.workspaceId())
                            .param("recipient_type", params.recipientType())
                            .param("recipient_id", params.recipientId())
                            .param("issue_id", params.issueId())
                            .query((rs, i) -> rs.getObject("id", UUID.class))
                            .list();
                    effectiveSnoozedUntil = null;
                    effectiveSnoozedAt = null;
                } else {
                    jdbc.sql(HAND_INBOX_RETURN_TO_ROW)
                            .param("workspace_id", params.workspaceId())
                            .param("recipient_type", params.recipientType())
                            .param("recipient_id", params.recipientId())
                            .param("issue_id", params.issueId())
                            .param("keep_id", row.id())
                            .update();
                }
            }
            boolean stillSnoozed = effectiveSnoozedUntil != null && effectiveSnoozedUntil.isAfter(Instant.now());
            String evType = stillSnoozed ? "inbox:snoozed" : "inbox:new";
            Map<String, Object> payload =
                    buildInboxItemPayload(row, details, effectiveSnoozedUntil, effectiveSnoozedAt);
            if (facts != null) payload.put("details", facts);
            return new DeliveredOutcome(evType, payload);
        });
        if (outcome == null) {
            return false;
        }

        UUID privateRecipient = "member".equals(params.recipientType()) ? params.recipientId() : null;
        WorkspaceEvent event = new WorkspaceEvent(
                outcome.eventType(),
                params.workspaceId(),
                params.actorType() != null ? params.actorType() : "system",
                params.actorId(),
                Map.of("item", outcome.itemPayload()),
                privateRecipient);
        if (facts == null) events.publishEvent(event);
        else WorkspaceEvent.publish(events, event);
        return true;
    }

    /** Fans out an issue notification to issue subscribers, parent watchers (for status_changed), and project watchers. */
    void notifySubscribers(
            UUID workspaceId,
            UUID issueId,
            String actorType,
            UUID actorId,
            String notifType,
            String severity,
            String title,
            String body,
            Map<String, String> details,
            Set<String> excludeKeys) {
        IssueSnapshot issue = loadIssueSnapshot(workspaceId, issueId);
        if (issue == null) {
            return;
        }
        Map<String, String> safeDetails = details != null ? details : Map.of();
        Set<String> baseExcluded = new HashSet<>();
        if (excludeKeys != null) {
            baseExcluded.addAll(excludeKeys);
        }
        if (actorType != null && actorId != null) {
            baseExcluded.add(actorKey(actorType, actorId));
        }
        Set<String> deliveredKeys = new HashSet<>(baseExcluded);
        Set<String> parentExcluded = new HashSet<>(baseExcluded);

        boolean statusIsHandoff = false;
        if ("status_changed".equals(notifType)) {
            String nextStatus = safeDetails.getOrDefault("new_status", issue.status());
            statusIsHandoff = issueStatusIsHandoff(workspaceId, nextStatus, true);
        }

        Set<UUID> threadAuthors = null;
        if ("new_comment".equals(notifType) && safeDetails.containsKey("comment_id")) {
            UUID cid = parseUuidOrNull(safeDetails.get("comment_id"));
            if (cid != null) {
                threadAuthors = loadThreadMemberAuthors(workspaceId, cid);
            }
        }

        UUID issueOwnerUserId = resolveIssueOwnerUserId(issue);

        List<SubscriberRow> subscribers = jdbc.sql(LIST_ISSUE_SUBSCRIBERS)
                .param("issue_id", issueId)
                .query((rs, i) -> new SubscriberRow(
                        rs.getString("user_type"),
                        rs.getObject("user_id", UUID.class),
                        rs.getString("reason")))
                .list();

        for (SubscriberRow sub : subscribers) {
            String key = actorKey(sub.userType(), sub.userId());
            if (parentExcluded.contains(key)) {
                continue;
            }
            parentExcluded.add(key);

            if ("member".equals(sub.userType())) {
                Map<String, String> prefs = loadMemberPreferences(workspaceId, sub.userId());
                DeliveryTier tier = resolveSubscriptionTier(
                        sub.reason(),
                        prefs.get("others_issues"),
                        isSomeoneElses(issue, issueOwnerUserId, sub.userId()));
                if (!tierAllows(tier, sub.reason(), issue, notifType, safeDetails, statusIsHandoff, threadAuthors, sub.userId())) {
                    continue;
                }
            }

            if (deliver(new DeliverParams(
                    workspaceId,
                    sub.userType(),
                    sub.userId(),
                    notifType,
                    severity,
                    issueId,
                    title,
                    body,
                    actorType,
                    actorId,
                    safeDetails))) {
                deliveredKeys.add(key);
            }
        }

        // Parent issue bubbling for status_changed (one level up, matching Go notifyIssueSubscribers).
        if ("status_changed".equals(notifType) && issue.parentIssueId() != null) {
            List<SubscriberRow> parentSubscribers = jdbc.sql(LIST_ISSUE_SUBSCRIBERS)
                    .param("issue_id", issue.parentIssueId())
                    .query((rs, i) -> new SubscriberRow(
                            rs.getString("user_type"),
                            rs.getObject("user_id", UUID.class),
                            rs.getString("reason")))
                    .list();
            IssueSnapshot parentIssue = loadIssueSnapshot(workspaceId, issue.parentIssueId());
            UUID parentOwnerUserId = parentIssue != null ? resolveIssueOwnerUserId(parentIssue) : null;
            for (SubscriberRow sub : parentSubscribers) {
                String key = actorKey(sub.userType(), sub.userId());
                if (!parentExcluded.add(key)) {
                    continue;
                }
                if ("member".equals(sub.userType()) && parentIssue != null) {
                    Map<String, String> prefs = loadMemberPreferences(workspaceId, sub.userId());
                    DeliveryTier tier = resolveSubscriptionTier(
                            sub.reason(),
                            prefs.get("others_issues"),
                            isSomeoneElses(parentIssue, parentOwnerUserId, sub.userId()));
                    if (!tierAllows(tier, sub.reason(), parentIssue, notifType, safeDetails, statusIsHandoff, null, sub.userId())) {
                        continue;
                    }
                }
                if (deliver(new DeliverParams(
                        workspaceId,
                        sub.userType(),
                        sub.userId(),
                        notifType,
                        severity,
                        issueId,
                        title,
                        body,
                        actorType,
                        actorId,
                        safeDetails))) {
                    deliveredKeys.add(key);
                }
            }
        }

        // Project subscriber fanout receives DeliveryAll (explicit project watch, per inbox/tier.go).
        List<UUID> projectSubscribers = jdbc.sql(LIST_PROJECT_SUBSCRIBERS_FOR_ISSUE)
                .param("issue_id", issueId)
                .query((rs, i) -> rs.getObject("user_id", UUID.class))
                .list();
        for (UUID userId : projectSubscribers) {
            String key = actorKey("member", userId);
            if (!deliveredKeys.add(key)) {
                continue;
            }
            deliver(new DeliverParams(
                    workspaceId,
                    "member",
                    userId,
                    notifType,
                    severity,
                    issueId,
                    title,
                    body,
                    actorType,
                    actorId,
                    safeDetails));
        }
    }

    /** Archives the acting member's active inbox rows on an issue if any of {@code preferenceKeys} is enabled. */
    void archiveActorIssueInbox(UUID workspaceId, UUID issueId, UUID actorUserId, List<String> preferenceKeys) {
        if (workspaceId == null || issueId == null || actorUserId == null || preferenceKeys.isEmpty()) {
            return;
        }
        Map<String, String> prefs = loadMemberPreferences(workspaceId, actorUserId);
        boolean shouldArchive = false;
        for (String key : preferenceKeys) {
            if (!"muted".equals(prefs.get(key))) {
                shouldArchive = true;
                break;
            }
        }
        if (!shouldArchive) {
            return;
        }
        Integer count = deliveryTx.execute(tx -> jdbc.sql(ARCHIVE_INBOX_BY_ISSUE)
                .param("workspace_id", workspaceId)
                .param("recipient_type", "member")
                .param("recipient_id", actorUserId)
                .param("issue_id", issueId)
                .update());
        if (count != null && count > 0) {
            events.publishEvent(new WorkspaceEvent(
                    "inbox:batch-archived",
                    workspaceId,
                    "member",
                    actorUserId,
                    Map.of("count", count, "issue_id", issueId.toString()),
                    actorUserId));
        }
    }

    /** Archives stale {@code task_failed} inbox rows across recipients when an issue reaches a non-blocked handoff status. */
    void archiveStaleTaskFailedInbox(UUID workspaceId, UUID issueId) {
        record ArchivedRecipient(String recipientType, UUID recipientId) {}
        List<ArchivedRecipient> rows = deliveryTx.execute(tx -> jdbc.sql(ARCHIVE_INBOX_BY_ISSUE_AND_TYPE)
                .param("workspace_id", workspaceId)
                .param("issue_id", issueId)
                .param("type", "task_failed")
                .query((rs, i) -> new ArchivedRecipient(
                        rs.getString("recipient_type"),
                        rs.getObject("recipient_id", UUID.class)))
                .list());
        if (rows == null || rows.isEmpty()) {
            return;
        }
        Map<UUID, Integer> memberCounts = new LinkedHashMap<>();
        for (ArchivedRecipient r : rows) {
            if ("member".equals(r.recipientType()) && r.recipientId() != null) {
                memberCounts.merge(r.recipientId(), 1, Integer::sum);
            }
        }
        for (var entry : memberCounts.entrySet()) {
            UUID recipientId = entry.getKey();
            events.publishEvent(new WorkspaceEvent(
                    "inbox:batch-archived",
                    workspaceId,
                    "system",
                    null,
                    Map.of(
                            "count", entry.getValue(),
                            "issue_id", issueId.toString(),
                            "recipient_id", recipientId.toString(),
                            "reason", "issue_status_terminal"),
                    recipientId));
        }
    }

    boolean issueStatusIsHandoff(UUID workspaceId, String statusKey, boolean defaultOnLookupError) {
        if (statusKey == null || statusKey.isEmpty()) {
            return false;
        }
        switch (statusKey) {
            case "done", "cancelled", "in_review", "blocked" -> {
                return true;
            }
            case "backlog", "todo", "in_progress" -> {
                return false;
            }
            default -> {
                try {
                    String category = jdbc.sql("""
                            SELECT category FROM issue_status
                            WHERE workspace_id = :ws AND key = :key
                            """)
                            .param("ws", workspaceId)
                            .param("key", statusKey)
                            .query(String.class)
                            .optional()
                            .orElse(null);
                    if (category == null) {
                        return defaultOnLookupError;
                    }
                    return switch (category) {
                        case "done", "closed" -> true;
                        case "started" -> !"in_progress".equals(statusKey);
                        case "unstarted" -> false;
                        default -> defaultOnLookupError;
                    };
                } catch (DataAccessException e) {
                    return defaultOnLookupError;
                }
            }
        }
    }

    IssueSnapshot loadIssueSnapshot(UUID workspaceId, UUID issueId) {
        return jdbc.sql("SELECT * FROM issue WHERE id = :id AND workspace_id = :ws")
                .param("id", issueId)
                .param("ws", workspaceId)
                .query((rs, i) -> new IssueSnapshot(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("project_id", UUID.class),
                        rs.getObject("parent_issue_id", UUID.class),
                        rs.getString("title"),
                        rs.getString("status"),
                        rs.getString("priority"),
                        rs.getString("assignee_type"),
                        rs.getObject("assignee_id", UUID.class),
                        rs.getString("creator_type"),
                        rs.getObject("creator_id", UUID.class),
                        rs.getObject("requester_user_id", UUID.class),
                        rs.getString("origin_type"),
                        rs.getObject("origin_id", UUID.class)))
                .optional()
                .orElse(null);
    }

    Map<String, String> loadMemberPreferences(UUID workspaceId, UUID userId) {
        String raw = jdbc.sql("""
                SELECT preferences::text FROM notification_preference
                WHERE workspace_id = :ws AND user_id = :uid
                """)
                .param("ws", workspaceId)
                .param("uid", userId)
                .query(String.class)
                .optional()
                .orElse(null);
        if (raw == null || raw.isBlank()) {
            return Map.of();
        }
        try {
            Map<String, String> parsed = json.readValue(raw, new TypeReference<Map<String, String>>() {});
            return parsed != null ? parsed : Map.of();
        } catch (JsonProcessingException e) {
            return Map.of();
        }
    }

    static boolean isMutedByPreferences(String notifType, Map<String, String> details, Map<String, String> prefs) {
        String group = TYPE_GROUPS.get(notifType);
        if (group != null) {
            String setting = prefs.get(group);
            if (MUTED_BY_DEFAULT_GROUPS.contains(group)) {
                if (!"all".equals(setting)) {
                    return true;
                }
            } else if ("muted".equals(setting)) {
                return true;
            }
        }
        return isMutedSquadHandoff(details, prefs);
    }

    static boolean isMutedSquadHandoff(Map<String, String> details, Map<String, String> prefs) {
        if (details == null || details.isEmpty()) {
            return false;
        }
        boolean verboseSquadHandoffs = "all".equals(prefs.get("squad_handoffs"));
        if ("true".equals(details.get("squad_handoff"))) {
            return !verboseSquadHandoffs;
        }
        if ("true".equals(details.get("squad_result"))) {
            return verboseSquadHandoffs;
        }
        return false;
    }

    static boolean wakesSnooze(String notifType, Map<String, String> details) {
        return switch (notifType) {
            case "mentioned" -> {
                String via = details != null ? details.get("mention_via") : null;
                yield !"all".equals(via) && !"squad".equals(via);
            }
            case "issue_assigned",
                    "task_failed",
                    "app_action_requested",
                    "app_action_reminder",
                    "children_done",
                    "blockers_done" -> true;
            default -> false;
        };
    }

    private static DeliveryTier resolveSubscriptionTier(
            String reason, String othersIssuesPref, boolean someoneElses) {
        if ("delegated".equals(reason)) {
            return DeliveryTier.DELEGATED;
        }
        if (someoneElses && !"all".equals(othersIssuesPref) && PASSIVE_SUBSCRIBER_REASONS.contains(reason)) {
            return DeliveryTier.KEY_UPDATES;
        }
        return DeliveryTier.ALL;
    }

    private static boolean tierAllows(
            DeliveryTier tier,
            String reason,
            IssueSnapshot issue,
            String notifType,
            Map<String, String> details,
            boolean statusIsHandoff,
            Set<UUID> threadAuthors,
            UUID subscriberUserId) {
        return switch (tier) {
            case ALL -> true;
            case DELEGATED -> "mentioned".equals(notifType)
                    || "new_comment".equals(notifType)
                    || "task_failed".equals(notifType)
                    || ("status_changed".equals(notifType) && statusIsHandoff);
            case KEY_UPDATES -> {
                if ("mentioned".equals(notifType)) {
                    yield true;
                }
                if ("status_changed".equals(notifType) && statusIsHandoff) {
                    yield true;
                }
                if ("new_comment".equals(notifType)
                        && threadAuthors != null
                        && threadAuthors.contains(subscriberUserId)) {
                    yield true;
                }
                if ("creator".equals(reason)
                        && "squad".equals(issue.assigneeType())
                        && ("true".equals(details.get("squad_result")) || "task_failed".equals(notifType))) {
                    yield true;
                }
                yield false;
            }
        };
    }

    private UUID resolveIssueOwnerUserId(IssueSnapshot issue) {
        if (issue.assigneeId() == null) {
            return null;
        }
        if ("member".equals(issue.assigneeType())) {
            return issue.assigneeId();
        }
        if ("agent".equals(issue.assigneeType())) {
            return jdbc.sql("SELECT owner_id FROM agent WHERE id = :id")
                    .param("id", issue.assigneeId())
                    .query((rs, i) -> rs.getObject("owner_id", UUID.class))
                    .optional()
                    .orElse(null);
        }
        return null;
    }

    private static boolean isSomeoneElses(IssueSnapshot issue, UUID issueOwnerUserId, UUID userId) {
        if (issue.assigneeId() == null) {
            return false;
        }
        return !userId.equals(issueOwnerUserId);
    }

    private Set<UUID> loadThreadMemberAuthors(UUID workspaceId, UUID commentId) {
        return new HashSet<>(jdbc.sql(LIST_THREAD_MEMBER_AUTHORS)
                .param("comment_id", commentId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> rs.getObject("author_id", UUID.class))
                .list());
    }

    private Map<String, Object> buildInboxItemPayload(
            CreatedInboxRow row,
            Map<String, String> details,
            Instant effectiveSnoozedUntil,
            Instant effectiveSnoozedAt) {
        Map<String, Object> map = new HashMap<>();
        map.put("id", row.id().toString());
        map.put("workspace_id", row.workspaceId().toString());
        map.put("recipient_type", row.recipientType());
        map.put("recipient_id", row.recipientId().toString());
        map.put("type", row.type());
        map.put("severity", row.severity());
        map.put("issue_id", row.issueId() == null ? null : row.issueId().toString());
        map.put("title", row.title());
        map.put("body", row.body());
        map.put("read", row.read());
        map.put("archived", row.archived());
        map.put("actor_type", row.actorType());
        map.put("actor_id", row.actorId() == null ? null : row.actorId().toString());
        map.put("details", details);
        map.put("created_at", ReadContext.timestamp(Timestamp.from(row.createdAt())));
        if (effectiveSnoozedUntil != null) {
            map.put("snoozed_until", ReadContext.timestamp(Timestamp.from(effectiveSnoozedUntil)));
        }
        if (effectiveSnoozedAt != null) {
            map.put("snoozed_at", ReadContext.timestamp(Timestamp.from(effectiveSnoozedAt)));
        }
        return map;
    }

    static String actorKey(String type, UUID id) {
        return (type == null ? "" : type) + ":" + (id == null ? "" : id);
    }

    private static UUID parseUuidOrNull(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(raw.strip());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private String toJsonString(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize inbox details JSON", e);
        }
    }
}
