package ai.multica.server.events;

import ai.multica.server.UuidV7;
import ai.multica.server.events.InboxDeliverySupport.DeliverParams;
import ai.multica.server.events.InboxDeliverySupport.IssueSnapshot;
import ai.multica.server.events.MentionParser.Mention;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Post-commit domain event bus listeners covering:
 * <ol>
 *   <li>Subscriber auto-subscription ({@code issue_subscriber} respecting opt-out tombstones)</li>
 *   <li>Activity log writer ({@code activity_log} with UUIDv7 keys)</li>
 *   <li>Inbox notification writer, turn-boundary comment settlement, and actor auto-archive</li>
 *   <li>Issue unread marker ({@code issue_unread})</li>
 * </ol>
 *
 * <p>Gated by {@code MULTICA_JAVA_DOMAIN_LISTENERS=true} during hybrid rollout so Go and Java do
 * not double-write side effects; exposes public handler methods for direct test and standalone
 * invocation.
 */
@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_DOMAIN_LISTENERS", havingValue = "true", matchIfMissing = false)
public class DomainEventListeners {
    private static final Logger LOG = LoggerFactory.getLogger(DomainEventListeners.class);
    private static final int BODY_SUMMARY_MAX_RUNES = 200;

    private static final SqlcQueries SUBSCRIBER_SQL = SqlcQueries.load("subscriber.sql");
    private static final SqlcQueries PROJECT_SUBSCRIBER_SQL = SqlcQueries.load("project_subscriber.sql");
    private static final SqlcQueries ACTIVITY_SQL = SqlcQueries.load("activity.sql");
    private static final SqlcQueries COLLAB_SQL = SqlcQueries.load("issue_description_collab.sql");
    private static final SqlcQueries NOTIFY_CURSOR_SQL = SqlcQueries.load("issue_notify_cursor.sql");
    private static final SqlcQueries UNREAD_SQL = SqlcQueries.load("issue_unread.sql");

    private static final String ADD_ISSUE_SUBSCRIBER =
            SUBSCRIBER_SQL.statement("AddIssueSubscriber", "issue_id", "user_type", "user_id", "reason");
    private static final String LOCK_SUBSCRIBER_WRITES = SUBSCRIBER_SQL.statement("LockSubscriberWrites");
    private static final String ADD_DELEGATED_SUBSCRIBER =
            SUBSCRIBER_SQL.statement("AddDelegatedSubscriber", "issue_id", "user_id", "reason", "workspace_id");
    private static final String IS_ISSUE_SUBSCRIBER =
            SUBSCRIBER_SQL.statement("IsIssueSubscriber", "issue_id", "user_type", "user_id");
    private static final String GET_DELEGATED_SUBSCRIPTION_FACTS =
            SUBSCRIBER_SQL.statement("GetDelegatedSubscriptionFacts");
    private static final String LIST_PROJECT_SUBSCRIBERS_FOR_ISSUE =
            PROJECT_SUBSCRIBER_SQL.statement("ListProjectSubscribersForIssue");

    private static final String CREATE_ACTIVITY =
            ACTIVITY_SQL.statement("CreateActivity", "workspace_id", "issue_id", "actor_type", "actor_id", "action", "details");
    private static final String HAS_SQUAD_LEADER_NO_ACTION_EVALUATION =
            ACTIVITY_SQL.statement("HasSquadLeaderNoActionEvaluationForTask");
    private static final String HAS_RECENT_LIVE_DESCRIPTION_ACTIVITY =
            COLLAB_SQL.statement("HasRecentLiveDescriptionActivity");

    private static final String LOCK_ISSUE_NOTIFY_CURSOR = NOTIFY_CURSOR_SQL.statement("LockIssueNotifyCursor");
    private static final String GET_ISSUE_NOTIFY_CURSOR = NOTIFY_CURSOR_SQL.statement("GetIssueNotifyCursor");
    private static final String CLEAR_PENDING = NOTIFY_CURSOR_SQL.statement("ClearPendingIssueNotify");
    private static final String RECORD_PENDING_AGENT_COMMENT = NOTIFY_CURSOR_SQL.statement("RecordPendingAgentComment");
    private static final String MARK_ISSUE_COMMENT_SETTLED = NOTIFY_CURSOR_SQL.statement("MarkIssueCommentSettled");
    private static final String ISSUE_HAS_ACTIVE_WORK = NOTIFY_CURSOR_SQL.statement("IssueHasActiveWork");
    private static final String TASK_HAS_ACTIVE_DELEGATED_RECOVERY =
            NOTIFY_CURSOR_SQL.statement("TaskHasActiveDelegatedRecovery");
    private static final String LATEST_LIVE_AGENT_COMMENT_FOR_TASK =
            NOTIFY_CURSOR_SQL.statement("LatestLiveAgentCommentForTask");

    private static final String MARK_ISSUE_UNREAD_FOR_SUBSCRIBERS =
            UNREAD_SQL.statement("MarkIssueUnreadForSubscribers");

    private final JdbcClient jdbc;
    private final TransactionTemplate requiresNewTx;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;
    private final InboxDeliverySupport inboxSupport;

    @Autowired
    public DomainEventListeners(
            JdbcClient jdbc,
            PlatformTransactionManager transactionManager,
            ApplicationEventPublisher events,
            ObjectMapper json) {
        this.jdbc = jdbc;
        TransactionTemplate txTemplate = new TransactionTemplate(transactionManager);
        txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewTx = txTemplate;
        this.events = events;
        this.json = json;
        this.inboxSupport = new InboxDeliverySupport(jdbc, txTemplate, events, json);
    }

    /**
     * Spring {@link EventListener} entry point. {@link WorkspaceEvent#publish} already defers
     * emission to {@code afterCommit} when an actual transaction is active, so a plain listener
     * catches both post-commit and non-transactional domain events reliably.
     */
    @EventListener
    public void onWorkspaceEvent(WorkspaceEvent event) {
        if (event == null || event.type() == null || event.workspaceId() == null) {
            return;
        }
        runSafely("subscribers", event, this::handleSubscribers);
        runSafely("activity", event, this::handleActivity);
        runSafely("notifications", event, this::handleNotifications);
        runSafely("issue_unread", event, this::handleIssueUnread);
    }

    private void runSafely(String listenerName, WorkspaceEvent event, java.util.function.Consumer<WorkspaceEvent> fn) {
        try {
            fn.accept(event);
        } catch (RuntimeException e) {
            LOG.warn("Domain listener '{}' failed on event '{}': {}", listenerName, event.type(), e.getMessage());
        }
    }

    // =========================================================================
    // 1. Subscriber Auto-Subscription Listener
    // =========================================================================

    public void handleSubscribers(WorkspaceEvent event) {
        if (event == null || event.type() == null || event.workspaceId() == null) {
            return;
        }
        JsonNode payload = payloadTree(event);
        switch (event.type()) {
            case "issue:created" -> onIssueCreatedSubscribers(event, payload);
            case "issue:updated" -> onIssueUpdatedSubscribers(event, payload);
            case "comment:created" -> onCommentCreatedSubscribers(event, payload);
            default -> {}
        }
    }

    private void onIssueCreatedSubscribers(WorkspaceEvent event, JsonNode payload) {
        JsonNode issue = payload.path("issue");
        UUID issueId = parseUuid(issue.path("id").asText(payload.path("issue_id").asText(null)));
        if (issueId == null) {
            return;
        }
        String creatorType = textOrNull(issue, "creator_type");
        UUID creatorId = parseUuid(textOrNull(issue, "creator_id"));
        if (creatorType == null || creatorId == null) {
            IssueSnapshot snap = inboxSupport.loadIssueSnapshot(event.workspaceId(), issueId);
            if (snap != null) {
                creatorType = snap.creatorType();
                creatorId = snap.creatorId();
            }
        }
        if (isSubscribableActor(creatorType, creatorId)) {
            addIssueSubscriberAndBroadcast(
                    event.workspaceId(), issueId, creatorType, creatorId, "creator", event.actorType(), event.actorId());
        }

        String assigneeType = textOrNull(issue, "assignee_type");
        UUID assigneeId = parseUuid(textOrNull(issue, "assignee_id"));
        if (isSubscribableActor(assigneeType, assigneeId)
                && !(assigneeType.equals(creatorType) && assigneeId.equals(creatorId))) {
            addIssueSubscriberAndBroadcast(
                    event.workspaceId(),
                    issueId,
                    assigneeType,
                    assigneeId,
                    "assignee",
                    event.actorType(),
                    event.actorId());
        }

        String description = textOrNull(issue, "description");
        for (Mention mention : MentionParser.parse(description)) {
            UUID mentionedId = parseUuid(mention.id());
            if (isSubscribableActor(mention.type(), mentionedId)) {
                addIssueSubscriberAndBroadcast(
                        event.workspaceId(),
                        issueId,
                        mention.type(),
                        mentionedId,
                        "mentioned",
                        event.actorType(),
                        event.actorId());
            }
        }

        subscribeDelegatedHuman(event.workspaceId(), issueId, event.actorType(), event.actorId());
    }

    private void onIssueUpdatedSubscribers(WorkspaceEvent event, JsonNode payload) {
        JsonNode issue = payload.path("issue");
        UUID issueId = parseUuid(issue.path("id").asText(payload.path("issue_id").asText(null)));
        if (issueId == null) {
            return;
        }
        if (payload.path("assignee_changed").asBoolean(false)) {
            String assigneeType = textOrNull(issue, "assignee_type");
            UUID assigneeId = parseUuid(textOrNull(issue, "assignee_id"));
            if (isSubscribableActor(assigneeType, assigneeId)) {
                addIssueSubscriberAndBroadcast(
                        event.workspaceId(),
                        issueId,
                        assigneeType,
                        assigneeId,
                        "assignee",
                        event.actorType(),
                        event.actorId());
            }
        }
        if (payload.path("description_changed").asBoolean(false)) {
            String description = textOrNull(issue, "description");
            String prevDescription = textOrNull(payload, "prev_description");
            Set<String> seenMentions = extractSeenMentionKeys(prevDescription, payload.path("description_seen_mentions"));
            for (Mention mention : MentionParser.parse(description)) {
                String key = mention.type() + ":" + mention.id();
                if (seenMentions.contains(key)) {
                    continue;
                }
                UUID mentionedId = parseUuid(mention.id());
                if (isSubscribableActor(mention.type(), mentionedId)) {
                    addIssueSubscriberAndBroadcast(
                            event.workspaceId(),
                            issueId,
                            mention.type(),
                            mentionedId,
                            "mentioned",
                            event.actorType(),
                            event.actorId());
                }
            }
        }
    }

    private void onCommentCreatedSubscribers(WorkspaceEvent event, JsonNode payload) {
        JsonNode comment = payload.has("comment") ? payload.path("comment") : payload;
        UUID issueId = parseUuid(textOrNull(comment, "issue_id"));
        String authorType = textOrNull(comment, "author_type");
        UUID authorId = parseUuid(textOrNull(comment, "author_id"));
        if (issueId == null || "system".equals(authorType) || !isSubscribableActor(authorType, authorId)) {
            return;
        }
        addIssueSubscriberAndBroadcast(
                event.workspaceId(), issueId, authorType, authorId, "commenter", event.actorType(), event.actorId());
    }

    private void subscribeDelegatedHuman(UUID workspaceId, UUID issueId, String actorType, UUID actorId) {
        IssueSnapshot issue = inboxSupport.loadIssueSnapshot(workspaceId, issueId);
        if (issue == null || !"agent".equals(issue.creatorType()) || issue.originId() == null) {
            return;
        }
        if (!"quick_create".equals(issue.originType()) && !"agent_create".equals(issue.originType())) {
            return;
        }
        DelegatedFacts facts = loadDelegatedSubscriptionFacts(workspaceId, issue.originId());
        if (facts == null || facts.originatorUserId() == null || !"direct_human".equals(facts.rootSource())) {
            return;
        }
        String reason = "quick_create".equals(issue.originType()) ? "creator" : "delegated";
        Integer affected = requiresNewTx.execute(tx -> {
            jdbc.sql(LOCK_SUBSCRIBER_WRITES)
                    .param("workspace_id", workspaceId)
                    .param("user_id", facts.originatorUserId())
                    .query((rs, i) -> true)
                    .single();
            return jdbc.sql(ADD_DELEGATED_SUBSCRIBER)
                    .param("issue_id", issueId)
                    .param("user_id", facts.originatorUserId())
                    .param("reason", reason)
                    .param("workspace_id", workspaceId)
                    .update();
        });
        if (affected != null && affected > 0) {
            events.publishEvent(new WorkspaceEvent(
                    "subscriber:added",
                    workspaceId,
                    actorType != null ? actorType : "system",
                    actorId,
                    Map.of(
                            "issue_id", issueId.toString(),
                            "user_type", "member",
                            "user_id", facts.originatorUserId().toString(),
                            "reason", reason),
                    null));
        }
    }

    private void addIssueSubscriberAndBroadcast(
            UUID workspaceId,
            UUID issueId,
            String userType,
            UUID userId,
            String reason,
            String actorType,
            UUID actorId) {
        Integer affected = requiresNewTx.execute(tx -> jdbc.sql(ADD_ISSUE_SUBSCRIBER)
                .param("issue_id", issueId)
                .param("user_type", userType)
                .param("user_id", userId)
                .param("reason", reason)
                .update());
        if (affected != null && affected > 0) {
            events.publishEvent(new WorkspaceEvent(
                    "subscriber:added",
                    workspaceId,
                    actorType != null ? actorType : "system",
                    actorId,
                    Map.of(
                            "issue_id", issueId.toString(),
                            "user_type", userType,
                            "user_id", userId.toString(),
                            "reason", reason),
                    null));
        }
    }

    // =========================================================================
    // 2. Activity Log Writer Listener
    // =========================================================================

    public void handleActivity(WorkspaceEvent event) {
        if (event == null || event.type() == null || event.workspaceId() == null) {
            return;
        }
        JsonNode payload = payloadTree(event);
        switch (event.type()) {
            case "issue:created" -> {
                JsonNode issue = payload.path("issue");
                UUID issueId = parseUuid(issue.path("id").asText(payload.path("issue_id").asText(null)));
                if (issueId != null) {
                    writeActivity(event.workspaceId(), issueId, event.actorType(), event.actorId(), "created", Map.of());
                }
            }
            case "issue:updated" -> onIssueUpdatedActivity(event, payload);
            case "task:completed" -> onTaskTerminalActivity(event, payload, "task_completed");
            case "task:failed" -> onTaskTerminalActivity(event, payload, "task_failed");
            default -> {}
        }
    }

    private void onIssueUpdatedActivity(WorkspaceEvent event, JsonNode payload) {
        JsonNode issue = payload.path("issue");
        if (!issue.isObject()) {
            return;
        }
        UUID issueId = parseUuid(textOrNull(issue, "id"));
        if (issueId == null) {
            return;
        }
        UUID wsId = event.workspaceId();
        String actorType = event.actorType();
        UUID actorId = event.actorId();

        boolean statusChanged = payload.path("status_changed").asBoolean(false);
        boolean duplicateSuppressedStatus = recordDuplicateMarkActivities(
                wsId, issueId, actorType, actorId, issue, payload, statusChanged);

        boolean handoffSuppressedAssignee = false;
        if (statusChanged && !duplicateSuppressedStatus) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("from", nonNullText(payload, "prev_status"));
            details.put("to", nonNullText(issue, "status"));
            JsonNode handoff = payload.path("workflow_handoff");
            if (handoff.isObject() && !handoff.isEmpty()) {
                Iterator<Map.Entry<String, JsonNode>> fields = handoff.fields();
                while (fields.hasNext()) {
                    var entry = fields.next();
                    if (!entry.getValue().isNull()) {
                        String key = entry.getKey().startsWith("handoff_")
                                ? entry.getKey()
                                : "handoff_" + entry.getKey();
                        details.put(key, json.convertValue(entry.getValue(), Object.class));
                    }
                }
                handoffSuppressedAssignee = true;
            }
            if ("pr_automation".equals(textOrNull(payload, "source"))
                    || payload.path("pr_automation").asBoolean(false)) {
                details.put("source", "pr_automation");
                String prs = textOrNull(payload, "pull_requests");
                if (prs != null) {
                    details.put("pull_requests", prs);
                } else if (payload.hasNonNull("pull_requests") && !payload.get("pull_requests").isTextual()) {
                    details.put("pull_requests", json.convertValue(payload.get("pull_requests"), Object.class));
                }
            }
            writeActivity(wsId, issueId, actorType, actorId, "status_changed", details);
        }

        if (payload.path("priority_changed").asBoolean(false)) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("from", nonNullText(payload, "prev_priority"));
            details.put("to", nonNullText(issue, "priority"));
            writeActivity(wsId, issueId, actorType, actorId, "priority_changed", details);
        }

        if (payload.path("assignee_changed").asBoolean(false) && !handoffSuppressedAssignee) {
            Map<String, Object> details = new LinkedHashMap<>();
            putIfNotNull(details, "from_type", textOrNull(payload, "prev_assignee_type"));
            putIfNotNull(details, "from_id", textOrNull(payload, "prev_assignee_id"));
            putIfNotNull(details, "to_type", textOrNull(issue, "assignee_type"));
            putIfNotNull(details, "to_id", textOrNull(issue, "assignee_id"));
            writeActivity(wsId, issueId, actorType, actorId, "assignee_changed", details);
        }

        if (payload.path("start_date_changed").asBoolean(false)) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("from", nonNullText(payload, "prev_start_date"));
            details.put("to", nonNullText(issue, "start_date"));
            writeActivity(wsId, issueId, actorType, actorId, "start_date_changed", details);
        }

        if (payload.path("due_date_changed").asBoolean(false)) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("from", nonNullText(payload, "prev_due_date"));
            details.put("to", nonNullText(issue, "due_date"));
            writeActivity(wsId, issueId, actorType, actorId, "due_date_changed", details);
        }

        if (payload.path("title_changed").asBoolean(false)) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("from", nonNullText(payload, "prev_title"));
            details.put("to", nonNullText(issue, "title"));
            writeActivity(wsId, issueId, actorType, actorId, "title_changed", details);
        }

        if (payload.path("description_changed").asBoolean(false)) {
            JsonNode liveEditors = payload.path("description_live_editors");
            if (liveEditors.isArray() && !liveEditors.isEmpty()) {
                for (JsonNode editor : liveEditors) {
                    String edType = textOrNull(editor, "actor_type");
                    UUID edId = parseUuid(textOrNull(editor, "actor_id"));
                    if (edType == null || edId == null) {
                        continue;
                    }
                    boolean recent = Boolean.TRUE.equals(jdbc.sql(HAS_RECENT_LIVE_DESCRIPTION_ACTIVITY)
                            .param("issue_id", issueId)
                            .param("actor_type", edType)
                            .param("actor_id", edId)
                            .query(Boolean.class)
                            .optional()
                            .orElse(false));
                    if (!recent) {
                        writeActivity(wsId, issueId, edType, edId, "description_updated", Map.of("live", "true"));
                    }
                }
            } else {
                writeActivity(wsId, issueId, actorType, actorId, "description_updated", Map.of());
            }
        }

        if (payload.path("project_changed").asBoolean(false)) {
            UUID oldPid = parseUuid(textOrNull(payload, "prev_project_id"));
            UUID newPid = parseUuid(textOrNull(issue, "project_id"));
            Map<String, Object> details = new LinkedHashMap<>();
            if (oldPid != null) {
                details.put("from_id", oldPid.toString());
                putIfNotNull(details, "from_name", resolveProjectTitle(wsId, oldPid));
            }
            if (newPid != null) {
                details.put("to_id", newPid.toString());
                putIfNotNull(details, "to_name", resolveProjectTitle(wsId, newPid));
            }
            writeActivity(wsId, issueId, actorType, actorId, "project_changed", details);
        }

        if (payload.path("parent_changed").asBoolean(false)) {
            UUID oldParent = parseUuid(textOrNull(payload, "prev_parent_issue_id"));
            UUID newParent = parseUuid(textOrNull(issue, "parent_issue_id"));
            Map<String, Object> details = new LinkedHashMap<>();
            if (oldParent != null) {
                details.put("from_id", oldParent.toString());
                String oldIdent = resolveIssueIdentifier(wsId, oldParent);
                if (!oldIdent.isEmpty()) {
                    details.put("from_identifier", oldIdent);
                }
            }
            if (newParent != null) {
                details.put("to_id", newParent.toString());
                String newIdent = resolveIssueIdentifier(wsId, newParent);
                if (!newIdent.isEmpty()) {
                    details.put("to_identifier", newIdent);
                }
            }
            writeActivity(wsId, issueId, actorType, actorId, "parent_changed", details);
        }

        if (payload.path("stage_changed").asBoolean(false)) {
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("from", nonNullText(payload, "prev_stage"));
            details.put("to", nonNullText(issue, "stage"));
            writeActivity(wsId, issueId, actorType, actorId, "stage_changed", details);
        }

        JsonNode blockersAdded = payload.path("blockers_added");
        if (blockersAdded.isArray()) {
            for (JsonNode item : blockersAdded) {
                UUID blockerId = parseUuid(item.isTextual() ? item.asText() : textOrNull(item, "id"));
                if (blockerId != null) {
                    Map<String, Object> details = new LinkedHashMap<>();
                    details.put("blocker_id", blockerId.toString());
                    String blockerIdent = resolveIssueIdentifier(wsId, blockerId);
                    if (!blockerIdent.isEmpty()) {
                        details.put("blocker_identifier", blockerIdent);
                    }
                    writeActivity(wsId, issueId, actorType, actorId, "blocker_added", details);
                }
            }
        }

        JsonNode blockersRemoved = payload.path("blockers_removed");
        if (blockersRemoved.isArray()) {
            for (JsonNode item : blockersRemoved) {
                UUID blockerId = parseUuid(item.isTextual() ? item.asText() : textOrNull(item, "id"));
                if (blockerId != null) {
                    Map<String, Object> details = new LinkedHashMap<>();
                    details.put("blocker_id", blockerId.toString());
                    String blockerIdent = resolveIssueIdentifier(wsId, blockerId);
                    if (!blockerIdent.isEmpty()) {
                        details.put("blocker_identifier", blockerIdent);
                    }
                    writeActivity(wsId, issueId, actorType, actorId, "blocker_removed", details);
                }
            }
        }
    }

    private boolean recordDuplicateMarkActivities(
            UUID wsId,
            UUID issueId,
            String actorType,
            UUID actorId,
            JsonNode issue,
            JsonNode payload,
            boolean statusChanged) {
        UUID prevDup = parseUuid(textOrNull(payload, "prev_duplicate_of_issue_id"));
        String rawNext = textOrNull(payload, "duplicate_of_issue_id");
        if (rawNext == null) {
            rawNext = textOrNull(payload, "new_duplicate_of_issue_id");
        }
        if (rawNext == null && !payload.has("duplicate_of_issue_id")) {
            rawNext = textOrNull(issue, "duplicate_of_issue_id");
        }
        UUID nextDup = parseUuid(rawNext);
        if (Objects.equals(prevDup, nextDup)) {
            return false;
        }

        String ownIdentifier = textOrNull(issue, "identifier");
        if (ownIdentifier == null) {
            ownIdentifier = resolveIssueIdentifier(wsId, issueId);
        }
        Map<String, Object> selfDetails = Map.of(
                "duplicate_id", issueId.toString(),
                "duplicate_identifier", ownIdentifier);
        boolean wroteOwnRow = false;

        if (prevDup != null) {
            String prevIdentifier = resolveIssueIdentifier(wsId, prevDup);
            if (!prevIdentifier.isEmpty()) {
                Map<String, Object> details = new LinkedHashMap<>();
                details.put("original_id", prevDup.toString());
                details.put("original_identifier", prevIdentifier);
                if (statusChanged) {
                    putIfNotNull(details, "to", textOrNull(issue, "status"));
                }
                writeActivity(wsId, issueId, actorType, actorId, "duplicate_unmarked", details);
                writeActivity(wsId, prevDup, actorType, actorId, "duplicate_removed", selfDetails);
                wroteOwnRow = true;
            } else {
                String fallbackIdentifier = textOrNull(payload, "prev_duplicate_of_identifier");
                if (fallbackIdentifier != null) {
                    Map<String, Object> details = new LinkedHashMap<>();
                    details.put("original_id", prevDup.toString());
                    details.put("original_identifier", fallbackIdentifier);
                    details.put("reason", "original_deleted");
                    writeActivity(wsId, issueId, actorType, actorId, "duplicate_unmarked", details);
                    wroteOwnRow = true;
                }
            }
        }

        if (nextDup != null) {
            String nextIdentifier = resolveIssueIdentifier(wsId, nextDup);
            if (!nextIdentifier.isEmpty()) {
                Map<String, Object> details = new LinkedHashMap<>();
                details.put("original_id", nextDup.toString());
                details.put("original_identifier", nextIdentifier);
                writeActivity(wsId, issueId, actorType, actorId, "duplicate_marked", details);
                writeActivity(wsId, nextDup, actorType, actorId, "duplicate_added", selfDetails);
                wroteOwnRow = true;
            }
        }

        return wroteOwnRow;
    }

    private void onTaskTerminalActivity(WorkspaceEvent event, JsonNode payload, String action) {
        UUID issueId = parseUuid(textOrNull(payload, "issue_id"));
        UUID agentId = parseUuid(textOrNull(payload, "agent_id"));
        if (issueId == null) {
            return;
        }
        if (inboxSupport.loadIssueSnapshot(event.workspaceId(), issueId) == null) {
            return;
        }
        writeActivity(event.workspaceId(), issueId, "agent", agentId, action, Map.of());
    }

    private void writeActivity(
            UUID workspaceId,
            UUID issueId,
            String actorType,
            UUID actorId,
            String action,
            Map<String, Object> details) {
        String normalizedActorType = actorType == null || actorType.isBlank() ? "system" : actorType;
        String detailsJson = toJsonString(details);
        Map<String, Object> entry = requiresNewTx.execute(tx -> jdbc.sql(CREATE_ACTIVITY)
                .param("workspace_id", workspaceId)
                .param("issue_id", issueId)
                .param("actor_type", normalizedActorType, Types.VARCHAR)
                .param("actor_id", actorId, Types.OTHER)
                .param("action", action)
                .param("details", detailsJson, Types.OTHER)
                .param("id", UuidV7.next(), Types.OTHER)
                .query((rs, i) -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("type", "activity");
                    row.put("id", rs.getObject("id", UUID.class).toString());
                    row.put("actor_type", rs.getString("actor_type"));
                    UUID actId = rs.getObject("actor_id", UUID.class);
                    row.put("actor_id", actId == null ? "" : actId.toString());
                    row.put("action", rs.getString("action"));
                    row.put("details", details);
                    row.put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")));
                    return row;
                })
                .single());

        events.publishEvent(new WorkspaceEvent(
                "activity:created",
                workspaceId,
                normalizedActorType,
                actorId,
                Map.of("issue_id", issueId.toString(), "entry", entry),
                null));
    }

    // =========================================================================
    // 3. Inbox Notification Writer, Turn Settlement & Actor Auto-Archive
    // =========================================================================

    public void handleNotifications(WorkspaceEvent event) {
        if (event == null || event.type() == null || event.workspaceId() == null) {
            return;
        }
        JsonNode payload = payloadTree(event);
        switch (event.type()) {
            case "issue:created" -> onIssueCreatedNotifications(event, payload);
            case "issue:updated" -> onIssueUpdatedNotifications(event, payload);
            case "issue_labels:changed", "issue:labels_changed" -> onIssueLabelsChangedNotifications(event, payload);
            case "comment:created" -> onCommentCreatedNotifications(event, payload);
            case "issue_reaction:added" -> onIssueReactionAddedNotifications(event, payload);
            case "reaction:added" -> onCommentReactionAddedNotifications(event, payload);
            case "task:completed" -> onTaskCompletedTurnSettlement(event, payload);
            case "task:failed" -> onTaskFailedNotifications(event, payload);
            default -> {}
        }
    }

    private void onIssueCreatedNotifications(WorkspaceEvent event, JsonNode payload) {
        JsonNode issueNode = payload.path("issue");
        UUID issueId = parseUuid(issueNode.path("id").asText(payload.path("issue_id").asText(null)));
        if (issueId == null) {
            return;
        }
        IssueSnapshot issue = inboxSupport.loadIssueSnapshot(event.workspaceId(), issueId);
        if (issue == null) {
            return;
        }
        String title = issue.title() != null ? issue.title() : "";
        String description = textOrNull(issueNode, "description");
        Set<String> notified = new HashSet<>();
        if (event.actorType() != null && event.actorId() != null) {
            notified.add(InboxDeliverySupport.actorKey(event.actorType(), event.actorId()));
        }

        if (isSubscribableActor(issue.assigneeType(), issue.assigneeId())) {
            String assigneeKey = InboxDeliverySupport.actorKey(issue.assigneeType(), issue.assigneeId());
            if (notified.add(assigneeKey)) {
                inboxSupport.deliver(new DeliverParams(
                        event.workspaceId(),
                        issue.assigneeType(),
                        issue.assigneeId(),
                        "issue_assigned",
                        InboxDeliverySupport.SEVERITY_ACTION_REQUIRED,
                        issueId,
                        title,
                        truncateBody(description),
                        event.actorType(),
                        event.actorId(),
                        Map.of()));
            }
        }

        for (Mention mention : MentionParser.parse(description)) {
            UUID mentionedId = parseUuid(mention.id());
            if (!isSubscribableActor(mention.type(), mentionedId)) {
                continue;
            }
            String key = InboxDeliverySupport.actorKey(mention.type(), mentionedId);
            if (notified.add(key)) {
                inboxSupport.deliver(new DeliverParams(
                        event.workspaceId(),
                        mention.type(),
                        mentionedId,
                        "mentioned",
                        InboxDeliverySupport.SEVERITY_ACTION_REQUIRED,
                        issueId,
                        title,
                        truncateBody(description),
                        event.actorType(),
                        event.actorId(),
                        Map.of()));
            }
        }

        // Notify delegated human who originated an agent-created issue unless already watching parent.
        if ("agent".equals(issue.creatorType())
                && issue.originId() != null
                && ("quick_create".equals(issue.originType()) || "agent_create".equals(issue.originType()))) {
            DelegatedFacts facts = loadDelegatedSubscriptionFacts(event.workspaceId(), issue.originId());
            if (facts != null && facts.originatorUserId() != null && "direct_human".equals(facts.rootSource())) {
                String humanKey = InboxDeliverySupport.actorKey("member", facts.originatorUserId());
                boolean watchingParent = issue.parentIssueId() != null
                        && isActiveIssueSubscriber(issue.parentIssueId(), "member", facts.originatorUserId());
                if (!watchingParent && notified.add(humanKey)) {
                    inboxSupport.deliver(new DeliverParams(
                            event.workspaceId(),
                            "member",
                            facts.originatorUserId(),
                            "issue_created",
                            InboxDeliverySupport.SEVERITY_INFO,
                            issueId,
                            title,
                            truncateBody(description),
                            event.actorType(),
                            event.actorId(),
                            Map.of()));
                }
            }
        }

        // Notify project subscribers of the newly created issue.
        List<UUID> projectWatchers = jdbc.sql(LIST_PROJECT_SUBSCRIBERS_FOR_ISSUE)
                .param("issue_id", issueId)
                .query((rs, i) -> rs.getObject("user_id", UUID.class))
                .list();
        for (UUID watcherId : projectWatchers) {
            String watcherKey = InboxDeliverySupport.actorKey("member", watcherId);
            if (notified.add(watcherKey)) {
                inboxSupport.deliver(new DeliverParams(
                        event.workspaceId(),
                        "member",
                        watcherId,
                        "issue_created",
                        InboxDeliverySupport.SEVERITY_INFO,
                        issueId,
                        title,
                        truncateBody(description),
                        event.actorType(),
                        event.actorId(),
                        Map.of()));
            }
        }
    }

    private void onIssueUpdatedNotifications(WorkspaceEvent event, JsonNode payload) {
        JsonNode issueNode = payload.path("issue");
        if (!issueNode.isObject()) {
            return;
        }
        UUID issueId = parseUuid(textOrNull(issueNode, "id"));
        if (issueId == null) {
            return;
        }
        UUID wsId = event.workspaceId();
        String title = textOrNull(issueNode, "title") != null ? textOrNull(issueNode, "title") : "";
        List<String> autoArchiveKeys = new ArrayList<>();

        if (payload.path("assignee_changed").asBoolean(false)) {
            autoArchiveKeys.add("auto_archive_on_assignee");
            Set<String> assigneeExclude = new HashSet<>();
            String newAssigneeType = textOrNull(issueNode, "assignee_type");
            UUID newAssigneeId = parseUuid(textOrNull(issueNode, "assignee_id"));
            String prevAssigneeType = textOrNull(payload, "prev_assignee_type");
            UUID prevAssigneeId = parseUuid(textOrNull(payload, "prev_assignee_id"));

            if (isSubscribableActor(newAssigneeType, newAssigneeId)) {
                assigneeExclude.add(InboxDeliverySupport.actorKey(newAssigneeType, newAssigneeId));
                inboxSupport.deliver(new DeliverParams(
                        wsId,
                        newAssigneeType,
                        newAssigneeId,
                        "issue_assigned",
                        InboxDeliverySupport.SEVERITY_ACTION_REQUIRED,
                        issueId,
                        title,
                        null,
                        event.actorType(),
                        event.actorId(),
                        Map.of()));
            }
            if ("member".equals(prevAssigneeType)
                    && prevAssigneeId != null
                    && !prevAssigneeId.equals(newAssigneeId)) {
                assigneeExclude.add(InboxDeliverySupport.actorKey("member", prevAssigneeId));
                inboxSupport.deliver(new DeliverParams(
                        wsId,
                        "member",
                        prevAssigneeId,
                        "unassigned",
                        InboxDeliverySupport.SEVERITY_INFO,
                        issueId,
                        title,
                        null,
                        event.actorType(),
                        event.actorId(),
                        Map.of()));
            }
            Map<String, String> details = new LinkedHashMap<>();
            if (prevAssigneeType != null) details.put("old_assignee_type", prevAssigneeType);
            if (prevAssigneeId != null) details.put("old_assignee_id", prevAssigneeId.toString());
            if (newAssigneeType != null) details.put("new_assignee_type", newAssigneeType);
            if (newAssigneeId != null) details.put("new_assignee_id", newAssigneeId.toString());
            inboxSupport.notifySubscribers(
                    wsId,
                    issueId,
                    event.actorType(),
                    event.actorId(),
                    "assignee_changed",
                    InboxDeliverySupport.SEVERITY_INFO,
                    title,
                    null,
                    details,
                    assigneeExclude);
        }

        if (payload.path("status_changed").asBoolean(false)) {
            autoArchiveKeys.add("auto_archive_on_status");
            String oldStatus = textOrNull(payload, "prev_status");
            String newStatus = textOrNull(issueNode, "status");
            Map<String, String> details = new LinkedHashMap<>();
            if (oldStatus != null) details.put("old_status", oldStatus);
            if (newStatus != null) details.put("new_status", newStatus);
            inboxSupport.notifySubscribers(
                    wsId,
                    issueId,
                    event.actorType(),
                    event.actorId(),
                    "status_changed",
                    InboxDeliverySupport.SEVERITY_INFO,
                    title,
                    null,
                    details,
                    Set.of());
            if (newStatus != null
                    && !"blocked".equals(newStatus)
                    && inboxSupport.issueStatusIsHandoff(wsId, newStatus, false)) {
                inboxSupport.archiveStaleTaskFailedInbox(wsId, issueId);
            }
        }

        if (payload.path("priority_changed").asBoolean(false)) {
            autoArchiveKeys.add("auto_archive_on_priority");
            Map<String, String> details = new LinkedHashMap<>();
            if (textOrNull(payload, "prev_priority") != null) {
                details.put("old_priority", textOrNull(payload, "prev_priority"));
            }
            if (textOrNull(issueNode, "priority") != null) {
                details.put("new_priority", textOrNull(issueNode, "priority"));
            }
            inboxSupport.notifySubscribers(
                    wsId,
                    issueId,
                    event.actorType(),
                    event.actorId(),
                    "priority_changed",
                    InboxDeliverySupport.SEVERITY_INFO,
                    title,
                    null,
                    details,
                    Set.of());
        }

        if (payload.path("project_changed").asBoolean(false)) {
            autoArchiveKeys.add("auto_archive_on_project");
        }

        if (payload.path("start_date_changed").asBoolean(false)) {
            autoArchiveKeys.add("auto_archive_on_dates");
            Map<String, String> details = new LinkedHashMap<>();
            if (textOrNull(payload, "prev_start_date") != null) {
                details.put("old_start_date", textOrNull(payload, "prev_start_date"));
            }
            if (textOrNull(issueNode, "start_date") != null) {
                details.put("new_start_date", textOrNull(issueNode, "start_date"));
            }
            inboxSupport.notifySubscribers(
                    wsId,
                    issueId,
                    event.actorType(),
                    event.actorId(),
                    "start_date_changed",
                    InboxDeliverySupport.SEVERITY_INFO,
                    title,
                    null,
                    details,
                    Set.of());
        }

        if (payload.path("due_date_changed").asBoolean(false)) {
            if (!autoArchiveKeys.contains("auto_archive_on_dates")) {
                autoArchiveKeys.add("auto_archive_on_dates");
            }
            Map<String, String> details = new LinkedHashMap<>();
            if (textOrNull(payload, "prev_due_date") != null) {
                details.put("old_due_date", textOrNull(payload, "prev_due_date"));
            }
            if (textOrNull(issueNode, "due_date") != null) {
                details.put("new_due_date", textOrNull(issueNode, "due_date"));
            }
            inboxSupport.notifySubscribers(
                    wsId,
                    issueId,
                    event.actorType(),
                    event.actorId(),
                    "due_date_changed",
                    InboxDeliverySupport.SEVERITY_INFO,
                    title,
                    null,
                    details,
                    Set.of());
        }

        if (payload.path("description_changed").asBoolean(false)) {
            String description = textOrNull(issueNode, "description");
            String prevDescription = textOrNull(payload, "prev_description");
            Set<String> seen = extractSeenMentionKeys(prevDescription, payload.path("description_seen_mentions"));
            for (Mention mention : MentionParser.parse(description)) {
                String key = mention.type() + ":" + mention.id();
                if (seen.contains(key)) {
                    continue;
                }
                UUID mentionedId = parseUuid(mention.id());
                if (isSubscribableActor(mention.type(), mentionedId)) {
                    inboxSupport.deliver(new DeliverParams(
                            wsId,
                            mention.type(),
                            mentionedId,
                            "mentioned",
                            InboxDeliverySupport.SEVERITY_ACTION_REQUIRED,
                            issueId,
                            title,
                            truncateBody(description),
                            event.actorType(),
                            event.actorId(),
                            Map.of()));
                }
            }
        }

        if ("member".equals(event.actorType()) && event.actorId() != null && !autoArchiveKeys.isEmpty()) {
            inboxSupport.archiveActorIssueInbox(wsId, issueId, event.actorId(), autoArchiveKeys);
        }
    }

    private void onIssueLabelsChangedNotifications(WorkspaceEvent event, JsonNode payload) {
        if (!"member".equals(event.actorType()) || event.actorId() == null) {
            return;
        }
        UUID issueId = parseUuid(textOrNull(payload, "issue_id"));
        if (issueId != null) {
            inboxSupport.archiveActorIssueInbox(
                    event.workspaceId(), issueId, event.actorId(), List.of("auto_archive_on_labels"));
        }
    }

    private void onCommentCreatedNotifications(WorkspaceEvent event, JsonNode payload) {
        JsonNode comment = payload.has("comment") ? payload.path("comment") : payload;
        UUID commentId = parseUuid(textOrNull(comment, "id"));
        UUID issueId = parseUuid(textOrNull(comment, "issue_id"));
        String authorType = textOrNull(comment, "author_type");
        UUID authorId = parseUuid(textOrNull(comment, "author_id"));
        String commentType = textOrNull(comment, "type");
        String content = textOrNull(comment, "content");
        UUID sourceTaskId = parseUuid(textOrNull(comment, "source_task_id"));

        if (commentId == null || issueId == null || "system".equals(authorType) || "system".equals(commentType)) {
            return;
        }
        if (sourceTaskId == null && "agent".equals(authorType)) {
            sourceTaskId = jdbc.sql("SELECT source_task_id FROM comment WHERE id = :id AND workspace_id = :ws")
                    .param("id", commentId)
                    .param("ws", event.workspaceId())
                    .query((rs, i) -> rs.getObject("source_task_id", UUID.class))
                    .optional()
                    .orElse(null);
        }

        IssueSnapshot issue = inboxSupport.loadIssueSnapshot(event.workspaceId(), issueId);
        if (issue == null) {
            return;
        }
        String title = issue.title() != null ? issue.title() : "";
        String summaryBody = truncateBody(content);

        Set<String> excludeKeys = new HashSet<>();
        if (authorType != null && authorId != null) {
            excludeKeys.add(InboxDeliverySupport.actorKey(authorType, authorId));
        }

        boolean hasHumanMention = false;
        for (Mention mention : MentionParser.parse(content)) {
            if ("all".equals(mention.type())) {
                hasHumanMention = true;
                List<UUID> allMembers = jdbc.sql("""
                        SELECT user_id FROM member
                        WHERE workspace_id = :ws AND role IN ('owner', 'admin', 'member', 'guest')
                        """)
                        .param("ws", event.workspaceId())
                        .query(UUID.class)
                        .list();
                for (UUID memberId : allMembers) {
                    String key = InboxDeliverySupport.actorKey("member", memberId);
                    if (excludeKeys.add(key)) {
                        inboxSupport.deliver(new DeliverParams(
                                event.workspaceId(),
                                "member",
                                memberId,
                                "mentioned",
                                InboxDeliverySupport.SEVERITY_ACTION_REQUIRED,
                                issueId,
                                title,
                                summaryBody,
                                authorType,
                                authorId,
                                Map.of("comment_id", commentId.toString(), "mention_via", "all")));
                    }
                }
                continue;
            }
            UUID mentionedId = parseUuid(mention.id());
            if (!isSubscribableActor(mention.type(), mentionedId)) {
                continue;
            }
            if ("member".equals(mention.type())) {
                hasHumanMention = true;
            }
            String key = InboxDeliverySupport.actorKey(mention.type(), mentionedId);
            if (excludeKeys.add(key)) {
                Map<String, String> details = "member".equals(mention.type())
                        ? Map.of("comment_id", commentId.toString(), "mention_via", "member")
                        : Map.of("comment_id", commentId.toString());
                inboxSupport.deliver(new DeliverParams(
                        event.workspaceId(),
                        mention.type(),
                        mentionedId,
                        "mentioned",
                        InboxDeliverySupport.SEVERITY_ACTION_REQUIRED,
                        issueId,
                        title,
                        summaryBody,
                        authorType,
                        authorId,
                        details));
            }
        }

        boolean isAutonomousAgentComment = "agent".equals(authorType) && sourceTaskId != null && !hasHumanMention;
        if (isAutonomousAgentComment) {
            requiresNewTx.executeWithoutResult(tx -> {
                jdbc.sql(LOCK_ISSUE_NOTIFY_CURSOR).param("issue_id", issueId).query((rs, i) -> true).single();
                jdbc.sql(RECORD_PENDING_AGENT_COMMENT)
                        .param("issue_id", issueId)
                        .param("workspace_id", event.workspaceId())
                        .param("comment_id", commentId)
                        .update();
            });
            inboxSupport.notifySubscribers(
                    event.workspaceId(),
                    issueId,
                    authorType,
                    authorId,
                    "new_comment",
                    InboxDeliverySupport.SEVERITY_INFO,
                    title,
                    summaryBody,
                    Map.of("comment_id", commentId.toString(), "squad_handoff", "true"),
                    excludeKeys);
        } else {
            if (hasHumanMention) {
                requiresNewTx.executeWithoutResult(tx -> {
                    jdbc.sql(LOCK_ISSUE_NOTIFY_CURSOR).param("issue_id", issueId).query((rs, i) -> true).single();
                    jdbc.sql(MARK_ISSUE_COMMENT_SETTLED)
                            .param("issue_id", issueId)
                            .param("workspace_id", event.workspaceId())
                            .param("comment_id", commentId)
                            .update();
                });
            }
            inboxSupport.notifySubscribers(
                    event.workspaceId(),
                    issueId,
                    authorType,
                    authorId,
                    "new_comment",
                    InboxDeliverySupport.SEVERITY_INFO,
                    title,
                    summaryBody,
                    Map.of("comment_id", commentId.toString()),
                    excludeKeys);
        }

        if ("member".equals(authorType) && authorId != null) {
            inboxSupport.archiveActorIssueInbox(
                    event.workspaceId(), issueId, authorId, List.of("auto_archive_on_comment"));
        }
    }

    private void onIssueReactionAddedNotifications(WorkspaceEvent event, JsonNode payload) {
        JsonNode reaction = payload.has("reaction") ? payload.path("reaction") : payload;
        UUID issueId = parseUuid(textOrNull(reaction, "issue_id"));
        String emoji = textOrNull(reaction, "emoji");
        String actorType = textOrNull(reaction, "actor_type") != null
                ? textOrNull(reaction, "actor_type")
                : event.actorType();
        UUID actorId = parseUuid(textOrNull(reaction, "actor_id")) != null
                ? parseUuid(textOrNull(reaction, "actor_id"))
                : event.actorId();
        if (issueId == null || emoji == null) {
            return;
        }
        IssueSnapshot issue = inboxSupport.loadIssueSnapshot(event.workspaceId(), issueId);
        if (issue == null || !isSubscribableActor(issue.creatorType(), issue.creatorId())) {
            return;
        }
        inboxSupport.deliver(new DeliverParams(
                event.workspaceId(),
                issue.creatorType(),
                issue.creatorId(),
                "reaction_added",
                InboxDeliverySupport.SEVERITY_INFO,
                issueId,
                issue.title() != null ? issue.title() : "",
                emoji,
                actorType,
                actorId,
                Map.of("emoji", emoji)));
    }

    private void onCommentReactionAddedNotifications(WorkspaceEvent event, JsonNode payload) {
        JsonNode reaction = payload.has("reaction") ? payload.path("reaction") : payload;
        UUID commentId = parseUuid(textOrNull(reaction, "comment_id"));
        String emoji = textOrNull(reaction, "emoji");
        String actorType = textOrNull(reaction, "actor_type") != null
                ? textOrNull(reaction, "actor_type")
                : event.actorType();
        UUID actorId = parseUuid(textOrNull(reaction, "actor_id")) != null
                ? parseUuid(textOrNull(reaction, "actor_id"))
                : event.actorId();
        if (commentId == null || emoji == null) {
            return;
        }
        record CommentTarget(UUID issueId, String authorType, UUID authorId, String content) {}
        CommentTarget target = jdbc.sql("""
                SELECT issue_id, author_type, author_id, content
                FROM comment WHERE id = :id AND workspace_id = :ws
                """)
                .param("id", commentId)
                .param("ws", event.workspaceId())
                .query((rs, i) -> new CommentTarget(
                        rs.getObject("issue_id", UUID.class),
                        rs.getString("author_type"),
                        rs.getObject("author_id", UUID.class),
                        rs.getString("content")))
                .optional()
                .orElse(null);
        if (target == null || !isSubscribableActor(target.authorType(), target.authorId())) {
            return;
        }
        IssueSnapshot issue = inboxSupport.loadIssueSnapshot(event.workspaceId(), target.issueId());
        String title = issue != null && issue.title() != null ? issue.title() : "";
        inboxSupport.deliver(new DeliverParams(
                event.workspaceId(),
                target.authorType(),
                target.authorId(),
                "reaction_added",
                InboxDeliverySupport.SEVERITY_INFO,
                target.issueId(),
                title,
                truncateBody(target.content()),
                actorType,
                actorId,
                Map.of("emoji", emoji, "comment_id", commentId.toString())));
    }

    private void onTaskCompletedTurnSettlement(WorkspaceEvent event, JsonNode payload) {
        UUID taskId = parseUuid(textOrNull(payload, "task_id"));
        UUID issueId = parseUuid(textOrNull(payload, "issue_id"));
        if (taskId == null || issueId == null) {
            return;
        }
        CompletedTaskMeta task = loadCompletedTaskMeta(taskId);
        if (task == null || hasWakeupCheckin(task.contextJson())) {
            return;
        }
        if (issueHasActiveWork(issueId, taskId)) {
            return;
        }
        settleTurn(event.workspaceId(), issueId, taskId, task);
    }

    boolean settlePending(UUID workspaceId, UUID issueId, boolean overdue) {
        if (!overdue && issueHasActiveWork(issueId, null)) return false;
        var settled = settleTurn(workspaceId, issueId, null, null);
        if (settled == null) return false;
        markIssueUnreadAndBroadcast(issueId, "completed", settled.authorId(), settled.sourceTaskId());
        return true;
    }

    private SettledComment settleTurn(UUID workspaceId, UUID issueId, UUID taskId, CompletedTaskMeta task) {
        SettledComment settled = requiresNewTx.execute(tx -> {
            jdbc.sql(LOCK_ISSUE_NOTIFY_CURSOR).param("issue_id", issueId).query((rs, i) -> true).single();
            NotifyCursorRow cursor = jdbc.sql(GET_ISSUE_NOTIFY_CURSOR)
                    .param("issue_id", issueId)
                    .query((rs, i) -> new NotifyCursorRow(rs.getObject("last_settled_comment_id", UUID.class),
                            rs.getTimestamp("pending_since") != null, rs.getObject("pending_comment_id", UUID.class)))
                    .optional().orElse(new NotifyCursorRow(null, false, null));

            SettledComment candidate = null;
            if (cursor.pendingCommentId() != null) {
                // A deleted pending comment must not fall back to an earlier task comment.
                candidate = loadCandidateAgentComment(workspaceId, issueId, cursor.pendingCommentId());
            } else if (task != null) {
                candidate = jdbc.sql(LATEST_LIVE_AGENT_COMMENT_FOR_TASK)
                        .param("issue_id", issueId).param("workspace_id", workspaceId).param("task_id", taskId)
                        .query(DomainEventListeners::settledComment).optional().orElse(null);
                if (candidate == null && task.isLeaderTask() && task.triggerCommentId() != null) {
                    candidate = loadCandidateAgentComment(workspaceId, issueId, task.triggerCommentId());
                    if (candidate != null && candidate.authorId().equals(task.agentId())) candidate = null;
                }
            }
            if (candidate == null || containsHumanMention(candidate.content())
                    || alreadySettled(workspaceId, cursor.lastSettledCommentId(), candidate)) {
                if (cursor.pending()) jdbc.sql(CLEAR_PENDING).param("issue_id", issueId).update();
                return null;
            }
            jdbc.sql(MARK_ISSUE_COMMENT_SETTLED)
                    .param("issue_id", issueId).param("workspace_id", workspaceId).param("comment_id", candidate.id())
                    .update();
            return candidate;
        });

        if (settled != null) {
            IssueSnapshot issue = inboxSupport.loadIssueSnapshot(workspaceId, issueId);
            if (issue == null) return null;
            inboxSupport.notifySubscribers(workspaceId, issueId, "agent", settled.authorId(), "new_comment",
                    InboxDeliverySupport.SEVERITY_INFO, issue.title() != null ? issue.title() : "",
                    truncateBody(settled.content()), Map.of("comment_id", settled.id().toString(), "squad_result", "true"),
                    Set.of());
        }
        return settled;
    }

    private boolean alreadySettled(UUID workspace, UUID previous, SettledComment candidate) {
        if (previous == null) return false;
        if (candidate.id().equals(previous)) return true;
        // The cursor may have been committed later than the next comment was created.
        return jdbc.sql("""
                SELECT (created_at, id) >= (?, ?) FROM comment WHERE workspace_id=? AND id=?
                """).params(Timestamp.from(candidate.createdAt()), candidate.id(), workspace, previous)
                .query(Boolean.class).optional().orElse(false);
    }

    private static SettledComment settledComment(java.sql.ResultSet rs, int index) throws java.sql.SQLException {
        return new SettledComment(rs.getObject("id", UUID.class), rs.getObject("author_id", UUID.class),
                rs.getString("content"), rs.getTimestamp("created_at").toInstant(),
                rs.getObject("source_task_id", UUID.class));
    }

    private void onTaskFailedNotifications(WorkspaceEvent event, JsonNode payload) {
        if (payload.path("retry_pending").asBoolean(false)) {
            return;
        }
        UUID issueId = parseUuid(textOrNull(payload, "issue_id"));
        UUID taskId = parseUuid(textOrNull(payload, "task_id"));
        UUID agentId = parseUuid(textOrNull(payload, "agent_id"));
        if (issueId == null) {
            return;
        }
        IssueSnapshot issue = inboxSupport.loadIssueSnapshot(event.workspaceId(), issueId);
        if (issue == null) {
            return;
        }
        boolean hasDelegatedRecovery = taskId != null && taskHasActiveDelegatedRecovery(taskId);
        Map<String, String> details = new LinkedHashMap<>();
        if (taskId != null) {
            details.put("task_id", taskId.toString());
        }
        if (hasDelegatedRecovery) {
            details.put("squad_handoff", "true");
        }
        String title = issue.title() != null && !issue.title().isEmpty()
                ? "Task failed on " + issue.title()
                : "Task failed";
        String errorBody = truncateBody(textOrNull(payload, "error"));
        inboxSupport.notifySubscribers(
                event.workspaceId(),
                issueId,
                "agent",
                agentId,
                "task_failed",
                InboxDeliverySupport.SEVERITY_ACTION_REQUIRED,
                title,
                errorBody,
                details,
                Set.of());
    }

    // =========================================================================
    // 4. Issue Unread Marker Listener
    // =========================================================================

    public void handleIssueUnread(WorkspaceEvent event) {
        if (event == null || event.type() == null || event.workspaceId() == null) {
            return;
        }
        JsonNode payload = payloadTree(event);
        switch (event.type()) {
            case "task:completed" -> onTaskCompletedIssueUnread(event, payload);
            case "task:failed" -> onTaskFailedIssueUnread(event, payload);
            default -> {}
        }
    }

    private void onTaskCompletedIssueUnread(WorkspaceEvent event, JsonNode payload) {
        UUID issueId = parseUuid(textOrNull(payload, "issue_id"));
        UUID taskId = parseUuid(textOrNull(payload, "task_id"));
        UUID agentId = parseUuid(textOrNull(payload, "agent_id"));
        if (issueId == null || taskId == null) {
            return;
        }
        CompletedTaskMeta task = loadCompletedTaskMeta(taskId);
        if (task != null && hasWakeupCheckin(task.contextJson())) {
            return;
        }
        if (issueHasActiveWork(issueId, taskId)) {
            return;
        }

        UUID effectiveAgentId = agentId != null ? agentId : (task != null ? task.agentId() : null);
        UUID effectiveTaskId = taskId;

        // If a squad leader turn evaluated a worker's comment as no_action, attribute unread state
        // back to the worker run that actually produced the deliverable.
        if (task != null && task.isLeaderTask() && task.triggerCommentId() != null && effectiveAgentId != null) {
            boolean leaderNoAction = Boolean.TRUE.equals(jdbc.sql(HAS_SQUAD_LEADER_NO_ACTION_EVALUATION)
                    .param("issue_id", issueId)
                    .param("agent_id", effectiveAgentId)
                    .param("task_id", taskId)
                    .query(Boolean.class)
                    .optional()
                    .orElse(false));
            if (leaderNoAction) {
                record WorkerCommentOrigin(UUID authorId, UUID sourceTaskId) {}
                WorkerCommentOrigin worker = jdbc.sql("""
                        SELECT author_id, source_task_id FROM comment
                        WHERE id = :id AND workspace_id = :ws AND issue_id = :issue_id
                          AND author_type = 'agent' AND source_task_id IS NOT NULL
                        """)
                        .param("id", task.triggerCommentId())
                        .param("ws", event.workspaceId())
                        .param("issue_id", issueId)
                        .query((rs, i) -> new WorkerCommentOrigin(
                                rs.getObject("author_id", UUID.class),
                                rs.getObject("source_task_id", UUID.class)))
                        .optional()
                        .orElse(null);
                if (worker != null) {
                    effectiveAgentId = worker.authorId();
                    effectiveTaskId = worker.sourceTaskId();
                }
            }
        }

        markIssueUnreadAndBroadcast(issueId, "completed", effectiveAgentId, effectiveTaskId);
    }

    private void onTaskFailedIssueUnread(WorkspaceEvent event, JsonNode payload) {
        if (payload.path("retry_pending").asBoolean(false)) {
            return;
        }
        UUID issueId = parseUuid(textOrNull(payload, "issue_id"));
        UUID taskId = parseUuid(textOrNull(payload, "task_id"));
        UUID agentId = parseUuid(textOrNull(payload, "agent_id"));
        if (issueId == null) {
            return;
        }
        if (taskId != null && taskHasActiveDelegatedRecovery(taskId)) {
            return;
        }
        markIssueUnreadAndBroadcast(issueId, "failed", agentId, taskId);
    }

    private void markIssueUnreadAndBroadcast(UUID issueId, String outcome, UUID agentId, UUID taskId) {
        record UnreadRow(UUID workspaceId, UUID userId) {}
        List<UnreadRow> rows = requiresNewTx.execute(tx -> jdbc.sql(MARK_ISSUE_UNREAD_FOR_SUBSCRIBERS)
                .param("issue_id", issueId)
                .param("outcome", outcome)
                .param("agent_id", agentId, Types.OTHER)
                .param("task_id", taskId, Types.OTHER)
                .query((rs, i) -> new UnreadRow(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("user_id", UUID.class)))
                .list());
        if (rows == null) {
            return;
        }

        for (UnreadRow row : rows) {
            events.publishEvent(new WorkspaceEvent(
                    "issue_unread:changed",
                    row.workspaceId(),
                    "agent",
                    agentId,
                    Map.of(
                            "workspace_id", row.workspaceId().toString(),
                            "recipient_id", row.userId().toString(),
                            "issue_id", issueId.toString(),
                            "unread", true),
                    row.userId()));
        }
    }

    // =========================================================================
    // Shared Helpers
    // =========================================================================

    private DelegatedFacts loadDelegatedSubscriptionFacts(UUID workspaceId, UUID originTaskId) {
        return jdbc.sql(GET_DELEGATED_SUBSCRIPTION_FACTS)
                .param("origin_task_id", originTaskId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> new DelegatedFacts(
                        rs.getObject("originator_user_id", UUID.class),
                        rs.getString("root_source")))
                .optional()
                .orElse(null);
    }

    private boolean isActiveIssueSubscriber(UUID issueId, String userType, UUID userId) {
        return Boolean.TRUE.equals(jdbc.sql(IS_ISSUE_SUBSCRIBER)
                .param("issue_id", issueId)
                .param("user_type", userType)
                .param("user_id", userId)
                .query(Boolean.class)
                .optional()
                .orElse(false));
    }

    private CompletedTaskMeta loadCompletedTaskMeta(UUID taskId) {
        return jdbc.sql("""
                SELECT agent_id, is_leader_task, trigger_comment_id, context
                FROM agent_task_queue WHERE id = :id
                """)
                .param("id", taskId)
                .query((rs, i) -> new CompletedTaskMeta(
                        rs.getObject("agent_id", UUID.class),
                        rs.getBoolean("is_leader_task"),
                        rs.getObject("trigger_comment_id", UUID.class),
                        rs.getString("context")))
                .optional()
                .orElse(null);
    }

    private SettledComment loadCandidateAgentComment(UUID workspaceId, UUID issueId, UUID commentId) {
        return jdbc.sql("""
                SELECT id, author_id, content, created_at, source_task_id
                FROM comment
                WHERE id = :id AND workspace_id = :ws AND issue_id = :issue_id
                  AND author_type = 'agent' AND type <> 'system' AND deleted_at IS NULL
                """)
                .param("id", commentId)
                .param("ws", workspaceId)
                .param("issue_id", issueId)
                .query(DomainEventListeners::settledComment)
                .optional()
                .orElse(null);
    }

    private boolean issueHasActiveWork(UUID issueId, UUID excludeTaskId) {
        return issueHasActiveWork(jdbc, issueId, excludeTaskId);
    }

    static boolean issueHasActiveWork(JdbcClient jdbc, UUID issueId, UUID excludeTaskId) {
        return Boolean.TRUE.equals(jdbc.sql(ISSUE_HAS_ACTIVE_WORK)
                .param("issue_id", issueId)
                .param("exclude_task_id", excludeTaskId, Types.OTHER)
                .query(Boolean.class)
                .optional()
                .orElse(false));
    }

    private boolean taskHasActiveDelegatedRecovery(UUID taskId) {
        return Boolean.TRUE.equals(jdbc.sql(TASK_HAS_ACTIVE_DELEGATED_RECOVERY)
                .param("task_id", taskId)
                .query(Boolean.class)
                .optional()
                .orElse(false));
    }

    private boolean hasWakeupCheckin(String contextJson) {
        if (contextJson == null || contextJson.isBlank()) {
            return false;
        }
        try {
            JsonNode ctx = json.readTree(contextJson);
            String wakeupId = ctx.path("wakeup_id").textValue();
            JsonNode checkin = ctx.get("wakeup_checkin");
            return wakeupId != null && !wakeupId.isEmpty() && checkin != null && !checkin.isNull();
        } catch (JsonProcessingException e) {
            return false;
        }
    }

    private static boolean containsHumanMention(String content) {
        for (Mention mention : MentionParser.parse(content)) {
            if ("member".equals(mention.type()) || "all".equals(mention.type())) {
                return true;
            }
        }
        return false;
    }

    private static Set<String> extractSeenMentionKeys(String prevDescription, JsonNode seenNode) {
        Set<String> seen = new LinkedHashSet<>();
        for (Mention m : MentionParser.parse(prevDescription)) {
            seen.add(m.type() + ":" + m.id());
        }
        if (seenNode != null && seenNode.isArray()) {
            for (JsonNode item : seenNode) {
                if (item.isTextual()) {
                    seen.add(item.asText());
                } else if (item.isObject()) {
                    String type = textOrNull(item, "type");
                    String id = textOrNull(item, "id");
                    if (type != null && id != null) {
                        seen.add(type + ":" + id);
                    }
                }
            }
        }
        return seen;
    }

    private String resolveIssueIdentifier(UUID workspaceId, UUID issueId) {
        if (issueId == null) {
            return "";
        }
        return jdbc.sql("""
                SELECT CASE WHEN COALESCE(w.issue_prefix, '') = '' THEN i.number::text
                            ELSE w.issue_prefix || '-' || i.number::text END
                FROM issue i JOIN workspace w ON w.id = i.workspace_id
                WHERE i.id = :id AND i.workspace_id = :ws
                """)
                .param("id", issueId)
                .param("ws", workspaceId)
                .query(String.class)
                .optional()
                .orElse("");
    }

    private String resolveProjectTitle(UUID workspaceId, UUID projectId) {
        if (projectId == null) {
            return null;
        }
        return jdbc.sql("SELECT title FROM project WHERE id = :id AND workspace_id = :ws")
                .param("id", projectId)
                .param("ws", workspaceId)
                .query(String.class)
                .optional()
                .orElse(null);
    }

    private JsonNode payloadTree(WorkspaceEvent event) {
        if (event.payload() == null) {
            return json.createObjectNode();
        }
        return json.valueToTree(event.payload());
    }

    private String toJsonString(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize JSON", e);
        }
    }

    private static boolean isSubscribableActor(String type, UUID id) {
        return id != null && ("member".equals(type) || "agent".equals(type));
    }

    private static String textOrNull(JsonNode node, String field) {
        if (node == null || !node.isObject()) {
            return null;
        }
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        String text = child.asText();
        return text == null || text.isEmpty() ? null : text;
    }

    private static String nonNullText(JsonNode node, String field) {
        String text = textOrNull(node, field);
        return text == null ? "" : text;
    }

    private static UUID parseUuid(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(raw.strip());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static String truncateBody(String content) {
        if (content == null) {
            return null;
        }
        String normalized = content.replace('\n', ' ').replace('\r', ' ').replace('\t', ' ').strip();
        if (normalized.isEmpty()) {
            return null;
        }
        int cp = normalized.codePointCount(0, normalized.length());
        if (cp <= BODY_SUMMARY_MAX_RUNES) {
            return normalized;
        }
        int end = normalized.offsetByCodePoints(0, BODY_SUMMARY_MAX_RUNES);
        return normalized.substring(0, end) + "\u2026";
    }

    private static void putIfNotNull(Map<String, Object> map, String key, Object value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    private record DelegatedFacts(UUID originatorUserId, String rootSource) {}

    private record CompletedTaskMeta(
            UUID agentId, boolean isLeaderTask, UUID triggerCommentId, String contextJson) {}

    private record NotifyCursorRow(UUID lastSettledCommentId, boolean pending, UUID pendingCommentId) {}

    private record SettledComment(UUID id, UUID authorId, String content, Instant createdAt, UUID sourceTaskId) {}
}
