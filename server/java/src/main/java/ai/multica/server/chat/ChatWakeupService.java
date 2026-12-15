package ai.multica.server.chat;

import ai.multica.server.UuidV7;
import ai.multica.server.chat.ChatAccessSupport.TurnTaskContext;
import ai.multica.server.chat.ChatModels.ChatWakeupView;
import ai.multica.server.chat.ChatModels.SessionRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.ChatTaskEnqueueRequest;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements all user-facing and agent-turn-facing Chat Wakeup operations (11 endpoints plus
 * session-archive wakeup termination).
 */
@Service
public class ChatWakeupService {
    public static final int MAX_PER_SESSION = 10;
    public static final int MAX_PER_REQUESTER = 50;
    public static final int TITLE_MAX_RUNES = 120;
    public static final int INSTRUCTION_MAX_RUNES = 4000;
    public static final int NOTE_MAX_RUNES = 500;
    public static final long MIN_CHECK_INTERVAL_SECONDS = 600L;
    public static final long MAX_CHECKS = 100L;
    private static final Duration DEFAULT_EXPIRY = Duration.ofHours(24);
    private static final Duration MAX_WAIT_EXPIRY = Duration.ofDays(7).plusMinutes(1);
    private static final Duration MAX_REMINDER = Duration.ofDays(30);

    private static final Set<String> BUILT_IN_STATUSES =
            Set.of("triage", "backlog", "todo", "in_progress", "in_review", "done", "blocked", "cancelled");
    private static final Set<String> CONDITION_FIELDS = Set.of(
            "type", "issue_id", "identifier", "state", "status", "stage",
            "repo", "number", "event", "task_id", "author_id", "author_name", "since");

    private static final SqlcQueries WAKEUP_SQL = SqlcQueries.load("chat_wakeup.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");

    private static final String LIST_FOR_OWNER = WAKEUP_SQL.statement("ListChatWakeupsForSessionOwner");
    private static final String LIST_FOR_SESSION = WAKEUP_SQL.statement("ListChatWakeupsForSession");
    private static final String GET_IN_SESSION = WAKEUP_SQL.statement("GetChatWakeupInSession");
    private static final String LOCK_IN_SESSION = WAKEUP_SQL.statement("LockChatWakeupInSession");
    private static final String CREATE_WAKEUP = WAKEUP_SQL.statement("CreateChatWakeup");
    private static final String UPDATE_CONFIG = WAKEUP_SQL.statement("UpdateChatWakeupConfig");
    private static final String END_WAKEUP = WAKEUP_SQL.statement("EndChatWakeup");
    private static final String END_FOR_SESSION = WAKEUP_SQL.statement("EndActiveChatWakeupsForSession");
    private static final String CHECK_IN_WAKEUP = WAKEUP_SQL.statement("CheckInChatWakeup");
    private static final String COUNT_ACTIVE_SESSION =
            WAKEUP_SQL.statement("CountActiveChatWakeupsForSession", "chat_session_id");
    private static final String COUNT_ACTIVE_REQUESTER =
            WAKEUP_SQL.statement("CountActiveChatWakeupsForRequester");
    private static final String GET_WAKEUP_TASK_STATUS = WAKEUP_SQL.statement("GetChatWakeupTaskStatus");
    private static final String RECORD_WAKEUP_RETRY = WAKEUP_SQL.statement("RecordChatWakeupRetry");
    private static final String LOCK_SESSION_FOR_ENQUEUE =
            CHAT_SQL.statement("LockChatSessionForEnqueue", "id");
    private static final String SET_INPUT_OWNER_SELF =
            CHAT_SQL.statement("SetChatTaskInputOwnerSelf", "id");

    private static final String TURN_GATE_MSG = "chat wakeups are only managed from within a chat turn";
    private static final String NON_CHAT_TURN_MSG =
            "this task is not a chat turn; use `multica issue wakeup` for issue work";

    private record WakeupPlan(
            String kind,
            String conditionJson,
            Long intervalSeconds,
            Instant fireAt,
            Instant nextEvalAt,
            Instant expiresAt) {}

    private record WakeupRow(
            UUID id,
            UUID workspaceId,
            UUID chatSessionId,
            String chatSessionTitle,
            UUID agentId,
            UUID requesterId,
            UUID sourceTaskId,
            UUID sourceMessageId,
            String title,
            String instruction,
            String kind,
            String conditionJson,
            String conditionState,
            Long intervalSeconds,
            Timestamp fireAt,
            Timestamp nextEvalAt,
            Timestamp expiresAt,
            String status,
            String endReason,
            Timestamp endedAt,
            int checkCount,
            String lastCheckNote,
            Timestamp lastCheckedAt,
            UUID lastTaskId,
            String lastTaskStatus,
            Timestamp lastFiredAt,
            String lastError,
            Timestamp createdAt,
            Timestamp updatedAt) {}

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ChatAccessSupport access;
    private final TaskQueueService taskQueueService;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;

    public ChatWakeupService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ChatAccessSupport access,
            TaskQueueService taskQueueService,
            ApplicationEventPublisher events,
            ObjectMapper json) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.access = access;
        this.taskQueueService = taskQueueService;
        this.events = events;
        this.json = json;
    }

    public List<ChatWakeupView> listMyWakeups(HttpServletRequest request, ReadContext ctx) {
        access.requireChatOwnerAccess(request, ctx);
        return jdbc.sql(LIST_FOR_OWNER)
                .param("workspace_id", ctx.workspaceId())
                .param("owner_id", ctx.userId())
                .query((rs, i) -> toView(mapWakeupRow(rs, true, true)))
                .list();
    }

    public List<ChatWakeupView> listSessionWakeups(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();
        return jdbc.sql(LIST_FOR_SESSION)
                .param("chat_session_id", session.id())
                .query((rs, i) -> toView(mapWakeupRow(rs, false, true)))
                .list();
    }

    public ChatWakeupView rescheduleSessionWakeup(
            HttpServletRequest request,
            ReadContext ctx,
            String rawSessionId,
            String rawWakeupId,
            JsonNode body) {
        AuthorizedWakeup target = authorizeSessionWakeupForUser(request, ctx, rawSessionId, rawWakeupId);
        Instant at = parseOptionalTime(body, "at");
        long intervalSeconds = parseOptionalLong(body, "interval_seconds");
        Instant expiresAt = parseOptionalTime(body, "expires_at");
        Instant now = Instant.now();

        WakeupRow updated = transactions.execute(tx -> {
            WakeupRow current = jdbc.sql(LOCK_IN_SESSION)
                    .param("id", target.wakeupId())
                    .param("chat_session_id", target.sessionId())
                    .query((rs, i) -> mapWakeupRow(rs, false, false))
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(404, "chat wakeup not found"));
            if (!"active".equals(current.status())) {
                throw ChatApiException.of(409, "this wakeup has already ended");
            }

            WakeupPlan plan = switch (current.kind()) {
                case "at" -> {
                    if (at == null || intervalSeconds != 0 || expiresAt != null) {
                        throw ChatApiException.of(400, "a reminder takes a new time and nothing else");
                    }
                    yield planInput(null, at, 0L, 0L, null, 0L, now);
                }
                case "check" -> {
                    if (at != null || (intervalSeconds == 0 && expiresAt == null)) {
                        throw ChatApiException.of(400, "a check takes a new interval, a new deadline, or both");
                    }
                    long effectiveInterval = intervalSeconds != 0
                            ? intervalSeconds
                            : (current.intervalSeconds() == null ? 0L : current.intervalSeconds());
                    Instant effectiveExpires = expiresAt != null
                            ? expiresAt
                            : current.expiresAt().toInstant();
                    yield planInput(null, null, 0L, effectiveInterval, effectiveExpires, 0L, now);
                }
                case "condition" -> {
                    if (at != null || intervalSeconds != 0 || expiresAt == null) {
                        throw ChatApiException.of(400, "a condition takes a new deadline and nothing else");
                    }
                    yield planInput(current.conditionJson(), null, 0L, 0L, expiresAt, 0L, now);
                }
                default -> throw ChatApiException.of(400, "this wakeup's timing cannot be changed");
            };

            Instant nextEval = plan.nextEvalAt();
            if ("condition".equals(current.kind())
                    || ("check".equals(current.kind()) && intervalSeconds == 0)) {
                nextEval = current.nextEvalAt().toInstant();
                if (nextEval.isAfter(plan.expiresAt())) {
                    nextEval = plan.expiresAt();
                }
            }

            return jdbc.sql(UPDATE_CONFIG)
                    .param("id", current.id())
                    .param("title", current.title())
                    .param("instruction", current.instruction())
                    .param("condition", current.conditionJson(), Types.OTHER)
                    .param("condition_state", current.conditionState() == null ? "" : current.conditionState())
                    .param("interval_seconds", plan.intervalSeconds(), Types.BIGINT)
                    .param("fire_at", toOffsetDateTime(plan.fireAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("next_eval_at", toOffsetDateTime(nextEval), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("expires_at", toOffsetDateTime(plan.expiresAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> mapWakeupRow(rs, false, false))
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(409, "this wakeup has already ended"));
        });

        publishWakeupChanged(ctx.workspaceId(), target.sessionOwnerId(), updated);
        return toView(updated);
    }

    public ChatWakeupView cancelSessionWakeup(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, String rawWakeupId) {
        AuthorizedWakeup target = authorizeSessionWakeupForUser(request, ctx, rawSessionId, rawWakeupId);
        return endWakeup(
                ctx.workspaceId(),
                target.sessionOwnerId(),
                target.sessionId(),
                target.wakeupId(),
                "cancelled",
                "cancelled_by_user");
    }

    public ChatWakeupView retrySessionWakeup(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, String rawWakeupId) {
        AuthorizedWakeup target = authorizeSessionWakeupForUser(request, ctx, rawSessionId, rawWakeupId);
        WakeupRow current = jdbc.sql(GET_IN_SESSION)
                .param("id", target.wakeupId())
                .param("chat_session_id", target.sessionId())
                .query((rs, i) -> mapWakeupRow(rs, false, false))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "chat wakeup not found"));

        if ((!"fired".equals(current.status()) && !"expired".equals(current.status()))
                || current.lastTaskId() == null) {
            throw ChatApiException.of(400, "only a wakeup whose turn failed can be retried");
        }
        String taskStatus = jdbc.sql(GET_WAKEUP_TASK_STATUS)
                .param("chat_session_id", current.chatSessionId())
                .param("task_id", current.lastTaskId())
                .query(String.class)
                .optional()
                .orElse("");
        if (!"failed".equals(taskStatus) && !"cancelled".equals(taskStatus)) {
            throw ChatApiException.of(400, "only a wakeup whose turn failed can be retried");
        }

        SessionRow session = jdbc.sql("SELECT * FROM chat_session WHERE id = ? AND workspace_id = ?")
                .params(current.chatSessionId(), ctx.workspaceId())
                .query((rs, i) -> ChatAccessSupport.mapSessionRow(rs))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "chat session not found"));
        if (!"active".equals(session.status())) {
            throw ChatApiException.of(400, "chat session is archived");
        }
        ChatModels.AgentRow agent = access.loadAgentInWorkspace(ctx.workspaceId(), session.agentId());
        var readiness = access.checkAgentReadiness(agent);
        if (!readiness.ready()) {
            throw ChatApiException.dispatchBlocked(409, readiness.code(), readiness.message());
        }
        if (!access.memberMayInvokeAgent(ctx.workspaceId(), current.requesterId(), agent)) {
            throw ChatApiException.dispatchBlocked(
                    403, "invocation_not_allowed", "you do not have permission to invoke this agent");
        }

        TaskRecord enqueued = taskQueueService.enqueueChatTask(
                ChatTaskEnqueueRequest.standard(
                        ctx.workspaceId(), session.id(), agent.id(), current.requesterId()));

        UUID messageId = UuidV7.next();
        WakeupRow retried = transactions.execute(tx -> {
            jdbc.sql(SET_INPUT_OWNER_SELF).param("id", enqueued.id()).query((rs, i) -> true).optional();
            jdbc.sql("""
                    INSERT INTO chat_message (id, chat_session_id, role, content, task_id, message_kind, wakeup_id)
                    VALUES (?, ?, 'user', ?, ?, 'wakeup', ?)
                    """)
                    .params(messageId, session.id(), current.instruction(), enqueued.id(), current.id())
                    .update();
            jdbc.sql("UPDATE chat_session SET updated_at = now() WHERE id = ?")
                    .param(session.id())
                    .update();
            return jdbc.sql(RECORD_WAKEUP_RETRY)
                    .param("id", current.id())
                    .param("task_id", enqueued.id())
                    .query((rs, i) -> mapWakeupRow(rs, false, false))
                    .single();
        });

        publishWakeupChanged(ctx.workspaceId(), session.creatorId(), retried);
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:message",
                        ctx.workspaceId(),
                        "member",
                        current.requesterId(),
                        Map.of(
                                "chat_session_id", session.id().toString(),
                                "message_id", messageId.toString(),
                                "role", "user",
                                "content", "",
                                "task_id", enqueued.id().toString(),
                                "message_kind", "wakeup",
                                "wakeup_id", current.id().toString(),
                                "created_at", ChatModels.formatRfc3339(Instant.now())),
                        session.creatorId()));
        return toView(retried);
    }

    // ── Agent-Facing Chat Turn Wakeups (/api/chat/wakeups) ──────────────────

    public List<ChatWakeupView> listTurnWakeups(HttpServletRequest request, ReadContext ctx) {
        TurnTaskContext turn = access.requireChatTurnTask(request, ctx, TURN_GATE_MSG, NON_CHAT_TURN_MSG);
        return jdbc.sql(LIST_FOR_SESSION)
                .param("chat_session_id", turn.chatSessionId())
                .query((rs, i) -> toView(mapWakeupRow(rs, false, true)))
                .list();
    }

    public ChatWakeupView createTurnWakeup(
            HttpServletRequest request, ReadContext ctx, JsonNode body) {
        TurnTaskContext turn = access.requireChatTurnTask(request, ctx, TURN_GATE_MSG, NON_CHAT_TURN_MSG);
        if (!"active".equals(turn.session().status())) {
            throw ChatApiException.of(400, "this conversation is archived");
        }
        NormalizedText text = normalizeTitleAndInstruction(body);
        Instant now = Instant.now();
        WakeupPlan rawPlan = parseAndPlanBody(body, now);
        UUID requesterId = turn.initiatorUserId() != null
                ? turn.initiatorUserId()
                : (turn.originatorUserId() != null ? turn.originatorUserId() : turn.session().creatorId());

        WakeupRow created = transactions.execute(tx -> {
            record LockedHeader(String status) {}
            LockedHeader locked = jdbc.sql(LOCK_SESSION_FOR_ENQUEUE)
                    .param("id", turn.chatSessionId())
                    .query((rs, i) -> new LockedHeader(rs.getString("status")))
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(400, "this conversation no longer exists"));
            if (!"active".equals(locked.status())) {
                throw ChatApiException.of(400, "this conversation is archived");
            }

            long sessionActive = jdbc.sql(COUNT_ACTIVE_SESSION)
                    .param("chat_session_id", turn.chatSessionId())
                    .query(Long.class)
                    .single();
            if (sessionActive >= MAX_PER_SESSION) {
                throw ChatApiException.withCode(
                        400,
                        "chat_wakeup_limit",
                        "this conversation already has " + sessionActive + " active wakeups");
            }

            long requesterActive = jdbc.sql(COUNT_ACTIVE_REQUESTER)
                    .param("workspace_id", ctx.workspaceId())
                    .param("requester_id", requesterId)
                    .query(Long.class)
                    .single();
            if (requesterActive >= MAX_PER_REQUESTER) {
                throw ChatApiException.withCode(
                        400,
                        "chat_wakeup_limit",
                        "this person already has " + requesterActive + " active wakeups across their conversations");
            }

            String conditionJson = rawPlan.conditionJson();
            if ("condition".equals(rawPlan.kind())) {
                ChatModels.AgentRow agent = access.loadAgentInWorkspace(ctx.workspaceId(), turn.session().agentId());
                conditionJson = validateAndNormalizeCondition(
                        ctx.workspaceId(), turn.chatSessionId(), requesterId, agent.ownerId(), conditionJson, now);
            }

            UUID sourceMsgId = resolveSourceMessageId(turn);
            return jdbc.sql(CREATE_WAKEUP)
                    .param("id", UuidV7.next())
                    .param("workspace_id", ctx.workspaceId())
                    .param("chat_session_id", turn.chatSessionId())
                    .param("agent_id", turn.session().agentId())
                    .param("requester_id", requesterId)
                    .param("source_task_id", turn.taskId(), Types.OTHER)
                    .param("source_message_id", sourceMsgId, Types.OTHER)
                    .param("title", text.title())
                    .param("instruction", text.instruction())
                    .param("kind", rawPlan.kind())
                    .param("condition", conditionJson, Types.OTHER)
                    .param("interval_seconds", rawPlan.intervalSeconds(), Types.BIGINT)
                    .param("fire_at", toOffsetDateTime(rawPlan.fireAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("next_eval_at", toOffsetDateTime(rawPlan.nextEvalAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("expires_at", toOffsetDateTime(rawPlan.expiresAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> mapWakeupRow(rs, false, false))
                    .single();
        });

        publishWakeupChanged(ctx.workspaceId(), turn.session().creatorId(), created);
        return toView(created);
    }

    public ChatWakeupView updateTurnWakeup(
            HttpServletRequest request, ReadContext ctx, String rawWakeupId, JsonNode body) {
        TurnTaskContext turn = access.requireChatTurnTask(request, ctx, TURN_GATE_MSG, NON_CHAT_TURN_MSG);
        UUID wakeupId = ChatAccessSupport.parseUuidOr400(rawWakeupId, "wakeup id");
        if (!"active".equals(turn.session().status())) {
            throw ChatApiException.of(400, "this conversation is archived");
        }
        NormalizedText text = normalizeTitleAndInstruction(body);
        Instant now = Instant.now();
        WakeupPlan rawPlan = parseAndPlanBody(body, now);

        WakeupRow updated = transactions.execute(tx -> {
            WakeupRow current = jdbc.sql(LOCK_IN_SESSION)
                    .param("id", wakeupId)
                    .param("chat_session_id", turn.chatSessionId())
                    .query((rs, i) -> mapWakeupRow(rs, false, false))
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(404, "chat wakeup not found"));
            if (!"active".equals(current.status())) {
                throw ChatApiException.of(409, "this wakeup has already ended");
            }
            if (!rawPlan.kind().equals(current.kind())) {
                throw ChatApiException.of(
                        400,
                        "a wakeup cannot change between condition, time and check; cancel it and create a new one");
            }

            String conditionJson = rawPlan.conditionJson();
            if ("condition".equals(rawPlan.kind())) {
                ChatModels.AgentRow agent = access.loadAgentInWorkspace(ctx.workspaceId(), current.agentId());
                conditionJson = validateAndNormalizeCondition(
                        ctx.workspaceId(), turn.chatSessionId(), current.requesterId(), agent.ownerId(), conditionJson, now);
            }

            return jdbc.sql(UPDATE_CONFIG)
                    .param("id", wakeupId)
                    .param("title", text.title())
                    .param("instruction", text.instruction())
                    .param("condition", conditionJson, Types.OTHER)
                    .param("condition_state", "")
                    .param("interval_seconds", rawPlan.intervalSeconds(), Types.BIGINT)
                    .param("fire_at", toOffsetDateTime(rawPlan.fireAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("next_eval_at", toOffsetDateTime(rawPlan.nextEvalAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("expires_at", toOffsetDateTime(rawPlan.expiresAt()), Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> mapWakeupRow(rs, false, false))
                    .single();
        });

        publishWakeupChanged(ctx.workspaceId(), turn.session().creatorId(), updated);
        return toView(updated);
    }

    public ChatWakeupView cancelTurnWakeup(
            HttpServletRequest request, ReadContext ctx, String rawWakeupId) {
        TurnTaskContext turn = access.requireChatTurnTask(request, ctx, TURN_GATE_MSG, NON_CHAT_TURN_MSG);
        UUID wakeupId = ChatAccessSupport.parseUuidOr400(rawWakeupId, "wakeup id");
        return endWakeup(
                ctx.workspaceId(),
                turn.session().creatorId(),
                turn.chatSessionId(),
                wakeupId,
                "cancelled",
                "cancelled_by_agent");
    }

    public ChatWakeupView checkInTurnWakeup(
            HttpServletRequest request, ReadContext ctx, String rawWakeupId, JsonNode body) {
        TurnTaskContext turn = access.requireChatTurnTask(request, ctx, TURN_GATE_MSG, NON_CHAT_TURN_MSG);
        UUID wakeupId = ChatAccessSupport.parseUuidOr400(rawWakeupId, "wakeup id");
        String note = body == null ? "" : body.path("note").asText("").strip();
        if (note.isEmpty() || ChatModels.runeCount(note) > NOTE_MAX_RUNES) {
            throw ChatApiException.of(400, "--note is required and limited to 500 characters");
        }

        WakeupRow current = jdbc.sql(GET_IN_SESSION)
                .param("id", wakeupId)
                .param("chat_session_id", turn.chatSessionId())
                .query((rs, i) -> mapWakeupRow(rs, false, false))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "chat wakeup not found"));
        if (!"check".equals(current.kind())) {
            throw ChatApiException.of(400, "only a check (--every) can check in; reply to the user instead");
        }
        UUID inputOwner = turn.chatInputTaskId() != null ? turn.chatInputTaskId() : turn.taskId();
        if (current.lastTaskId() == null
                || (!current.lastTaskId().equals(turn.taskId()) && !current.lastTaskId().equals(inputOwner))) {
            throw ChatApiException.of(400, "check in only from the turn this wakeup started");
        }
        if ("expired".equals(current.status())) {
            throw ChatApiException.of(
                    409,
                    "this is the wakeup's last turn because it reached its deadline; tell the user where things stand");
        }

        WakeupRow updated = jdbc.sql(CHECK_IN_WAKEUP)
                .param("id", wakeupId)
                .param("note", note)
                .param("task_id", turn.taskId())
                .query((rs, i) -> mapWakeupRow(rs, false, false))
                .single();
        publishWakeupChanged(ctx.workspaceId(), turn.session().creatorId(), updated);
        return toView(updated);
    }

    public ChatWakeupView finishTurnWakeup(
            HttpServletRequest request, ReadContext ctx, String rawWakeupId) {
        TurnTaskContext turn = access.requireChatTurnTask(request, ctx, TURN_GATE_MSG, NON_CHAT_TURN_MSG);
        UUID wakeupId = ChatAccessSupport.parseUuidOr400(rawWakeupId, "wakeup id");
        return endWakeup(
                ctx.workspaceId(),
                turn.session().creatorId(),
                turn.chatSessionId(),
                wakeupId,
                "fired",
                "finished");
    }

    public void endForArchivedSession(UUID workspaceId, UUID sessionOwnerId, UUID sessionId) {
        List<WakeupRow> ended = jdbc.sql(END_FOR_SESSION)
                .param("chat_session_id", sessionId)
                .param("end_reason", "session_archived")
                .query((rs, i) -> mapWakeupRow(rs, false, false))
                .list();
        for (WakeupRow row : ended) {
            publishWakeupChanged(workspaceId, sessionOwnerId, row);
        }
    }

    // ── Internal Validation & Helpers ───────────────────────────────────────

    private record AuthorizedWakeup(UUID sessionId, UUID wakeupId, UUID sessionOwnerId) {}

    private AuthorizedWakeup authorizeSessionWakeupForUser(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, String rawWakeupId) {
        UUID sessionId = ChatAccessSupport.parseUuidOr400(rawSessionId, "chat session id");
        UUID wakeupId = ChatAccessSupport.parseUuidOr400(rawWakeupId, "wakeup id");
        access.requireChatOwnerAccess(request, ctx);

        record RequesterCheck(UUID requesterId, UUID sessionCreatorId) {}
        RequesterCheck match = jdbc.sql("""
                SELECT w.requester_id, s.creator_id AS session_creator_id
                FROM chat_wakeup w
                JOIN chat_session s ON s.id = w.chat_session_id
                WHERE w.id = ? AND w.chat_session_id = ? AND w.workspace_id = ?
                """)
                .params(wakeupId, sessionId, ctx.workspaceId())
                .query((rs, i) -> new RequesterCheck(
                        rs.getObject("requester_id", UUID.class),
                        rs.getObject("session_creator_id", UUID.class)))
                .optional()
                .orElse(null);

        if (match != null && ctx.userId().equals(match.requesterId())) {
            return new AuthorizedWakeup(sessionId, wakeupId, match.sessionCreatorId());
        }
        SessionRow gated = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();
        return new AuthorizedWakeup(gated.id(), wakeupId, gated.creatorId());
    }

    private ChatWakeupView endWakeup(
            UUID workspaceId,
            UUID sessionOwnerId,
            UUID sessionId,
            UUID wakeupId,
            String endStatus,
            String endReason) {
        WakeupRow current = jdbc.sql(GET_IN_SESSION)
                .param("id", wakeupId)
                .param("chat_session_id", sessionId)
                .query((rs, i) -> mapWakeupRow(rs, false, false))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "chat wakeup not found"));
        if (!"active".equals(current.status())) {
            return toView(current);
        }
        WakeupRow ended = jdbc.sql(END_WAKEUP)
                .param("id", wakeupId)
                .param("status", endStatus)
                .param("end_reason", endReason)
                .param("last_error", null, Types.VARCHAR)
                .query((rs, i) -> mapWakeupRow(rs, false, false))
                .optional()
                .orElse(current);
        if (!"active".equals(ended.status())) {
            publishWakeupChanged(workspaceId, sessionOwnerId, ended);
        }
        return toView(ended);
    }

    private record NormalizedText(String title, String instruction) {}

    private static NormalizedText normalizeTitleAndInstruction(JsonNode body) {
        if (body == null || !body.isObject()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        String rawTitle = body.path("title").asText("");
        String title = rawTitle.strip().replaceAll("\\s+", " ");
        String instruction = body.path("instruction").asText("").strip();
        if (title.isEmpty()) {
            throw ChatApiException.of(400, "--title is required");
        }
        if (ChatModels.runeCount(title) > TITLE_MAX_RUNES) {
            throw ChatApiException.of(400, "--title is limited to 120 characters");
        }
        if (instruction.isEmpty()) {
            throw ChatApiException.of(400, "--instruction is required");
        }
        if (ChatModels.runeCount(instruction) > INSTRUCTION_MAX_RUNES) {
            throw ChatApiException.of(400, "--instruction is limited to 4000 characters");
        }
        return new NormalizedText(title, instruction);
    }

    private WakeupPlan parseAndPlanBody(JsonNode body, Instant now) {
        JsonNode condNode = body.get("condition");
        String condJson = null;
        if (condNode != null && !condNode.isNull()) {
            if (!condNode.isObject()) {
                throw ChatApiException.of(400, "unreadable condition");
            }
            try {
                condJson = json.writeValueAsString(condNode);
            } catch (JsonProcessingException e) {
                throw ChatApiException.of(400, "unreadable condition");
            }
        }
        Instant at = parseOptionalTime(body, "at");
        long afterSeconds = parseOptionalLong(body, "after_seconds");
        long intervalSeconds = parseOptionalLong(body, "interval_seconds");
        Instant expiresAt = parseOptionalTime(body, "expires_at");
        long expiresInSeconds = parseOptionalLong(body, "expires_in_seconds");
        return planInput(condJson, at, afterSeconds, intervalSeconds, expiresAt, expiresInSeconds, now);
    }

    private static WakeupPlan planInput(
            String conditionJson,
            Instant at,
            long afterSeconds,
            long intervalSeconds,
            Instant expiresAt,
            long expiresInSeconds,
            Instant now) {
        boolean hasCondition = conditionJson != null && !conditionJson.isEmpty();
        boolean hasReminder = at != null || afterSeconds != 0L;
        boolean hasCheck = intervalSeconds != 0L;
        int setCount = (hasCondition ? 1 : 0) + (hasReminder ? 1 : 0) + (hasCheck ? 1 : 0);
        if (setCount != 1) {
            throw ChatApiException.of(
                    400,
                    "give exactly one of: a condition (--until-*), a time (--at or --after), or a check interval (--every)");
        }
        if (at != null && afterSeconds != 0L) {
            throw ChatApiException.of(400, "use --at or --after, not both");
        }
        if (expiresAt != null && expiresInSeconds != 0L) {
            throw ChatApiException.of(400, "use --expires-at or --expires-in, not both");
        }

        Instant deadline = now.plus(DEFAULT_EXPIRY);
        if (expiresAt != null) {
            deadline = expiresAt;
        } else if (expiresInSeconds < 0L) {
            throw ChatApiException.of(400, "--expires-in must be positive");
        } else if (expiresInSeconds > 0L) {
            deadline = now.plusSeconds(expiresInSeconds);
        }

        if (hasReminder) {
            if (expiresAt != null || expiresInSeconds != 0L) {
                throw ChatApiException.of(
                        400,
                        "a reminder ends when it fires; --expires-* applies to conditions and checks");
            }
            Instant fireAt = at != null ? at : now.plusSeconds(afterSeconds);
            if (afterSeconds < 0L || !fireAt.isAfter(now)) {
                throw ChatApiException.of(400, "the reminder time must be in the future");
            }
            if (Duration.between(now, fireAt).compareTo(MAX_REMINDER) > 0) {
                throw ChatApiException.of(400, "a reminder can be at most 30 days out");
            }
            return new WakeupPlan("at", null, null, fireAt, fireAt, fireAt);
        }

        if (!deadline.isAfter(now)) {
            throw ChatApiException.of(400, "the deadline must be in the future");
        }
        if (Duration.between(now, deadline).compareTo(MAX_WAIT_EXPIRY) > 0) {
            throw ChatApiException.of(400, "a wait can last at most 7 days");
        }

        if (hasCheck) {
            if (intervalSeconds < MIN_CHECK_INTERVAL_SECONDS) {
                throw ChatApiException.of(400, "checks run at most every 10 minutes");
            }
            long checks = Duration.between(now, deadline).getSeconds() / intervalSeconds;
            if (checks > MAX_CHECKS) {
                throw ChatApiException.of(
                        400, "a wakeup checks at most 100 times, so use a longer interval or an earlier deadline");
            }
            Instant nextEval = now.plusSeconds(intervalSeconds);
            if (nextEval.isAfter(deadline)) {
                nextEval = deadline;
            }
            return new WakeupPlan("check", null, intervalSeconds, null, nextEval, deadline);
        }

        return new WakeupPlan("condition", conditionJson, null, null, now, deadline);
    }

    private String validateAndNormalizeCondition(
            UUID workspaceId,
            UUID chatSessionId,
            UUID requesterId,
            UUID agentOwnerId,
            String rawConditionJson,
            Instant now) {
        JsonNode node;
        try {
            node = json.readTree(rawConditionJson);
        } catch (JsonProcessingException e) {
            throw ChatApiException.of(400, "unreadable condition");
        }
        if (node == null || !node.isObject()) {
            throw ChatApiException.of(400, "unreadable condition");
        }
        var fields = node.fieldNames();
        while (fields.hasNext()) {
            String f = fields.next();
            if (!CONDITION_FIELDS.contains(f)) {
                throw ChatApiException.of(400, "unreadable condition");
            }
        }

        String type = node.path("type").asText("");
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("type", type);

        switch (type) {
            case "issue" -> {
                IssueInfo issue = resolveConditionIssue(workspaceId, requesterId, agentOwnerId, node.path("issue_id").asText(""));
                out.put("issue_id", issue.id().toString());
                out.put("identifier", issue.identifier());
                String state = node.path("state").asText("");
                String status = node.path("status").asText("");
                if (!state.isEmpty() && !status.isEmpty()) {
                    throw ChatApiException.of(400, "use state or status, not both");
                }
                if (!status.isEmpty()) {
                    if (!BUILT_IN_STATUSES.contains(status)) {
                        Boolean exists = jdbc.sql("""
                                SELECT EXISTS (SELECT 1 FROM issue_status WHERE workspace_id = ? AND key = ?)
                                """)
                                .params(workspaceId, status)
                                .query(Boolean.class)
                                .single();
                        if (!Boolean.TRUE.equals(exists)) {
                            throw ChatApiException.of(400, "unknown status");
                        }
                    }
                    out.put("status", status);
                } else if (Set.of("done", "ended", "in_review", "blocked").contains(state)) {
                    out.put("state", state);
                } else {
                    throw ChatApiException.of(
                            400, "state must be done, ended, in_review or blocked, or pass a status key");
                }
            }
            case "children_done" -> {
                IssueInfo issue = resolveConditionIssue(workspaceId, requesterId, agentOwnerId, node.path("issue_id").asText(""));
                out.put("issue_id", issue.id().toString());
                out.put("identifier", issue.identifier());
                if (node.has("stage") && !node.get("stage").isNull()) {
                    if (!node.get("stage").isIntegralNumber()) {
                        throw ChatApiException.of(400, "stage must be a positive number");
                    }
                    int stage = node.get("stage").asInt();
                    if (stage < 1 || stage > 1000) {
                        throw ChatApiException.of(400, "stage must be a positive number");
                    }
                    out.put("stage", stage);
                }
            }
            case "issue_reply" -> {
                IssueInfo issue = resolveConditionIssue(workspaceId, requesterId, agentOwnerId, node.path("issue_id").asText(""));
                out.put("issue_id", issue.id().toString());
                out.put("identifier", issue.identifier());
                String rawAuthor = node.path("author_id").asText("");
                if (!rawAuthor.isEmpty()) {
                    UUID authorId = ReadContext.parseId(rawAuthor);
                    if (authorId == null) {
                        throw ChatApiException.of(400, "author_id must be a member's user id");
                    }
                    String authorName = jdbc.sql("""
                            SELECT u.name FROM member m
                            JOIN "user" u ON u.id = m.user_id
                            WHERE m.workspace_id = ? AND m.user_id = ?
                            """)
                            .params(workspaceId, authorId)
                            .query(String.class)
                            .optional()
                            .orElseThrow(() -> ChatApiException.of(400, "author_id is not a member of this workspace"));
                    out.put("author_id", authorId.toString());
                    if (authorName != null && !authorName.isEmpty()) {
                        out.put("author_name", authorName);
                    }
                }
                out.put("since", ChatModels.formatRfc3339Nano(now));
            }
            case "run" -> {
                UUID taskId = ReadContext.parseId(node.path("task_id").asText(""));
                if (taskId == null) {
                    throw ChatApiException.of(400, "task_id must be a UUID");
                }
                record RunTarget(UUID issueId, UUID chatSessionId) {}
                RunTarget target = jdbc.sql("""
                        SELECT t.issue_id, t.chat_session_id
                        FROM agent_task_queue t
                        JOIN agent a ON a.id = t.agent_id
                        WHERE t.id = ? AND a.workspace_id = ?
                        """)
                        .params(taskId, workspaceId)
                        .query((rs, i) -> new RunTarget(
                                rs.getObject("issue_id", UUID.class),
                                rs.getObject("chat_session_id", UUID.class)))
                        .optional()
                        .orElseThrow(() -> ChatApiException.of(400, "unknown run"));
                if (target.chatSessionId() != null && !chatSessionId.equals(target.chatSessionId())) {
                    throw ChatApiException.of(400, "cannot watch another conversation's run");
                }
                if (target.issueId() != null) {
                    resolveConditionIssue(workspaceId, requesterId, agentOwnerId, target.issueId().toString());
                }
                out.put("task_id", taskId.toString());
            }
            case "pull_request" -> {
                String repo = node.path("repo").asText("").strip();
                int slash = repo.indexOf('/');
                if (slash <= 0 || slash == repo.length() - 1 || repo.indexOf('/', slash + 1) >= 0) {
                    throw ChatApiException.of(400, "repo must be owner/name");
                }
                String owner = repo.substring(0, slash);
                String name = repo.substring(slash + 1);
                int prNum = node.path("number").asInt(0);
                if (prNum <= 0) {
                    throw ChatApiException.of(400, "number must be a pull request number");
                }
                String event = node.path("event").asText("");
                if (!Set.of("merged", "closed", "checks_finished").contains(event)) {
                    throw ChatApiException.of(400, "event must be merged, closed or checks_finished");
                }
                Boolean exists = jdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM github_pull_request
                            WHERE workspace_id = ?
                              AND lower(repo_owner) = lower(?)
                              AND lower(repo_name) = lower(?)
                              AND pr_number = ?
                        )
                        """)
                        .params(workspaceId, owner, name, prNum)
                        .query(Boolean.class)
                        .single();
                if (!Boolean.TRUE.equals(exists)) {
                    throw ChatApiException.of(
                            400, "this workspace has no pull request " + owner + "/" + name + "#" + prNum);
                }
                out.put("repo", owner + "/" + name);
                out.put("number", prNum);
                out.put("event", event);
            }
            default -> throw ChatApiException.of(
                    400, "type must be issue, children_done, pull_request, run or issue_reply");
        }

        try {
            return json.writeValueAsString(out);
        } catch (JsonProcessingException e) {
            throw ChatApiException.of(400, "unreadable condition");
        }
    }

    private record IssueInfo(UUID id, String identifier, UUID projectId) {}

    private IssueInfo resolveConditionIssue(
            UUID workspaceId, UUID requesterId, UUID agentOwnerId, String rawIssueId) {
        UUID issueId = ReadContext.parseId(rawIssueId);
        if (issueId == null) {
            throw ChatApiException.of(400, "issue_id must be a UUID");
        }
        IssueInfo info = jdbc.sql("""
                SELECT i.id, (ws.issue_prefix || '-' || i.number) AS identifier, i.project_id
                FROM issue i
                JOIN workspace ws ON ws.id = i.workspace_id
                WHERE i.workspace_id = ? AND i.id = ?
                """)
                .params(workspaceId, issueId)
                .query((rs, i) -> new IssueInfo(
                        rs.getObject("id", UUID.class),
                        rs.getString("identifier"),
                        rs.getObject("project_id", UUID.class)))
                .optional()
                .orElseThrow(() -> ChatApiException.of(400, "unknown issue"));

        if (info.projectId() != null) {
            String visibility = jdbc.sql("SELECT visibility FROM project WHERE id = ? AND workspace_id = ?")
                    .params(info.projectId(), workspaceId)
                    .query(String.class)
                    .optional()
                    .orElse("workspace");
            if ("private".equals(visibility)) {
                boolean requesterCanSee = access.userCanSeePrivateProject(workspaceId, info.projectId(), requesterId);
                boolean ownerCanSee = agentOwnerId == null
                        || access.userCanSeePrivateProject(workspaceId, info.projectId(), agentOwnerId);
                if (!requesterCanSee || !ownerCanSee) {
                    throw ChatApiException.of(
                            400,
                            "this is in a private project that the person who asked, or this agent's owner, cannot see");
                }
            }
        }
        return info;
    }

    private UUID resolveSourceMessageId(TurnTaskContext turn) {
        UUID inputOwner = turn.chatInputTaskId() != null ? turn.chatInputTaskId() : turn.taskId();
        record InputRow(UUID id, String kind, UUID wakeupId) {}
        List<InputRow> rows = jdbc.sql("""
                SELECT id, message_kind AS kind, wakeup_id
                FROM chat_message
                WHERE task_id = ? AND role = 'user'
                ORDER BY created_at ASC, id ASC
                """)
                .param(inputOwner)
                .query((rs, i) -> new InputRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("kind"),
                        rs.getObject("wakeup_id", UUID.class)))
                .list();
        for (InputRow row : rows) {
            if ("onboarding_kickoff".equals(row.kind())) {
                continue;
            }
            if ("wakeup".equals(row.kind())) {
                if (row.wakeupId() != null) {
                    UUID inherited = jdbc.sql("SELECT source_message_id FROM chat_wakeup WHERE id = ?")
                            .param(row.wakeupId())
                            .query((rs, i) -> rs.getObject("source_message_id", UUID.class))
                            .optional()
                            .orElse(null);
                    if (inherited != null) {
                        return inherited;
                    }
                }
                continue;
            }
            return row.id();
        }
        return null;
    }

    private void publishWakeupChanged(UUID workspaceId, UUID sessionOwnerId, WakeupRow row) {
        Map<String, Object> payload = new LinkedHashMap<>(3);
        payload.put("chat_session_id", row.chatSessionId().toString());
        payload.put("wakeup_id", row.id().toString());
        payload.put("status", row.status());
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:wakeup_changed",
                        workspaceId,
                        "system",
                        null,
                        payload,
                        sessionOwnerId));
    }

    private static Instant parseOptionalTime(JsonNode body, String field) {
        if (body == null || !body.has(field) || body.get(field).isNull()) {
            return null;
        }
        JsonNode node = body.get(field);
        if (!node.isTextual() || node.asText().isBlank()) {
            throw ChatApiException.of(400, "invalid " + field);
        }
        try {
            return OffsetDateTime.parse(node.asText().strip()).toInstant();
        } catch (DateTimeParseException e) {
            throw ChatApiException.of(400, "invalid " + field);
        }
    }

    private static long parseOptionalLong(JsonNode body, String field) {
        if (body == null || !body.has(field) || body.get(field).isNull()) {
            return 0L;
        }
        JsonNode node = body.get(field);
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw ChatApiException.of(400, "invalid " + field);
        }
        return node.longValue();
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    private static WakeupRow mapWakeupRow(
            ResultSet rs, boolean hasSessionTitle, boolean hasLastTaskStatus) throws SQLException {
        long intervalVal = rs.getLong("interval_seconds");
        Long intervalBoxed = rs.wasNull() ? null : intervalVal;
        return new WakeupRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("chat_session_id", UUID.class),
                hasSessionTitle ? rs.getString("chat_session_title") : null,
                rs.getObject("agent_id", UUID.class),
                rs.getObject("requester_id", UUID.class),
                rs.getObject("source_task_id", UUID.class),
                rs.getObject("source_message_id", UUID.class),
                rs.getString("title"),
                rs.getString("instruction"),
                rs.getString("kind"),
                rs.getString("condition"),
                rs.getString("condition_state"),
                intervalBoxed,
                rs.getTimestamp("fire_at"),
                rs.getTimestamp("next_eval_at"),
                rs.getTimestamp("expires_at"),
                rs.getString("status"),
                rs.getString("end_reason"),
                rs.getTimestamp("ended_at"),
                rs.getInt("check_count"),
                rs.getString("last_check_note"),
                rs.getTimestamp("last_checked_at"),
                rs.getObject("last_task_id", UUID.class),
                hasLastTaskStatus ? rs.getString("last_task_status") : null,
                rs.getTimestamp("last_fired_at"),
                rs.getString("last_error"),
                rs.getTimestamp("created_at"),
                rs.getTimestamp("updated_at"));
    }

    private static ChatWakeupView toView(WakeupRow row) {
        return new ChatWakeupView(
                row.id().toString(),
                row.chatSessionId().toString(),
                row.chatSessionTitle(),
                row.agentId().toString(),
                row.title(),
                row.instruction(),
                row.kind(),
                row.conditionJson(),
                row.intervalSeconds(),
                ChatModels.formatRfc3339OrNull(row.fireAt()),
                ChatModels.formatRfc3339(row.nextEvalAt()),
                ChatModels.formatRfc3339(row.expiresAt()),
                row.status(),
                row.endReason(),
                ChatModels.formatRfc3339OrNull(row.endedAt()),
                row.checkCount(),
                row.lastCheckNote(),
                ChatModels.formatRfc3339OrNull(row.lastCheckedAt()),
                row.lastTaskId() == null ? null : row.lastTaskId().toString(),
                row.lastTaskStatus(),
                ChatModels.formatRfc3339OrNull(row.lastFiredAt()),
                row.lastError(),
                row.sourceMessageId() == null ? null : row.sourceMessageId().toString(),
                row.sourceTaskId() == null ? null : row.sourceTaskId().toString(),
                ChatModels.formatRfc3339(row.createdAt()),
                ChatModels.formatRfc3339(row.updatedAt()));
    }
}
