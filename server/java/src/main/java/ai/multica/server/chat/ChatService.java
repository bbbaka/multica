package ai.multica.server.chat;

import ai.multica.server.DatabaseReads.Business;
import ai.multica.server.DatabaseReads;
import ai.multica.server.UuidV7;
import ai.multica.server.channels.SlackChatHistory;
import ai.multica.server.chat.ChatAccessSupport.GatedSession;
import ai.multica.server.chat.ChatAccessSupport.ResolvedActor;
import ai.multica.server.chat.ChatAccessSupport.TurnTaskContext;
import ai.multica.server.chat.ChatModels.AgentRow;
import ai.multica.server.chat.ChatModels.AttachmentView;
import ai.multica.server.chat.ChatModels.ChannelSourceView;
import ai.multica.server.chat.ChatModels.ChatChannelHistoryView;
import ai.multica.server.chat.ChatModels.ChatChannelMessageView;
import ai.multica.server.chat.ChatModels.ChatDraftRestoreItemView;
import ai.multica.server.chat.ChatModels.ChatLastMessageView;
import ai.multica.server.chat.ChatModels.ChatMessagePageView;
import ai.multica.server.chat.ChatModels.ChatMessageView;
import ai.multica.server.chat.ChatModels.ChatSessionView;
import ai.multica.server.chat.ChatModels.ChatSubmissionView;
import ai.multica.server.chat.ChatModels.MessagePageCursor;
import ai.multica.server.chat.ChatModels.PendingChatTaskSummaryView;
import ai.multica.server.chat.ChatModels.QueuedChatTaskItemView;
import ai.multica.server.chat.ChatModels.QuickActionPillView;
import ai.multica.server.chat.ChatModels.SessionPendingTaskView;
import ai.multica.server.chat.ChatModels.SessionRow;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.CancelTaskOptions;
import ai.multica.server.tasks.ChatTaskEnqueueRequest;
import ai.multica.server.tasks.TaskCancellationActor;
import ai.multica.server.tasks.TaskNoLongerQueuedException;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.function.Function;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Core service implementing Chat session lifecycle, message send (idempotent {@code submission_id}
 * SHA-256 receipts, steering supplements, attachment linking, fallback title initialization),
 * transcript reads & cursor paging, pending/queued task controls, draft restores, Mika onboarding,
 * quick-actions regeneration, and task-token {@code /api/chat/history} & {@code /api/chat/thread}.
 */
@Service
public class ChatService {
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries SUBMISSION_SQL = SqlcQueries.load("chat_submission.sql");
    private static final SqlcQueries CHANNEL_SQL = SqlcQueries.load("channel.sql");
    private static final SqlcQueries ATTACHMENT_SQL = SqlcQueries.load("attachment.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries TASK_MESSAGE_SQL = SqlcQueries.load("task_message.sql");

    private static final String CREATE_SESSION = CHAT_SQL.statement(
            "CreateChatSession", "workspace_id", "agent_id", "creator_id", "title", "is_agent_intro");
    private static final String MARK_EXPLICITLY_CREATED =
            CHAT_SQL.statement("MarkChatSessionExplicitlyCreated", "id");
    private static final String LIST_ACTIVE_SESSIONS =
            CHAT_SQL.statement("ListChatSessionsByCreator", "workspace_id", "creator_id");
    private static final String LIST_ALL_SESSIONS =
            CHAT_SQL.statement("ListAllChatSessionsByCreator", "workspace_id", "creator_id");
    private static final String UPDATE_SESSION_TITLE =
            CHAT_SQL.statement("UpdateChatSessionTitle", "id", "title");
    private static final String UPDATE_SESSION_PROJECT =
            CHAT_SQL.statement("UpdateChatSessionProject");
    private static final String SET_SESSION_PINNED =
            CHAT_SQL.statement("SetChatSessionPinned", "id");
    private static final String SET_SESSION_ARCHIVED =
            CHAT_SQL.statement("SetChatSessionArchived", "id");
    private static final String MARK_SESSION_READ =
            CHAT_SQL.statement("MarkChatSessionRead", "id");
    private static final String LOCK_FOR_DELETE =
            CHAT_SQL.statement("LockChatSessionForDelete", "id");
    private static final String LOCK_FOR_RUNTIME_BIND =
            CHAT_SQL.statement("LockChatSessionForRuntimeBind", "id");
    private static final String DELETE_SESSION =
            CHAT_SQL.statement("DeleteChatSession", "id", "workspace_id");
    private static final String TOUCH_SESSION =
            CHAT_SQL.statement("TouchChatSession", "id");
    private static final String HAS_USER_MESSAGE =
            CHAT_SQL.statement("ChatSessionHasUserMessage", "chat_session_id");
    private static final String CREATE_MIKA_OPENING =
            CHAT_SQL.statement("CreateMikaOnboardingOpening");
    private static final String ADOPT_ORPHAN_KICKOFF =
            CHAT_SQL.statement("AdoptOrphanOnboardingKickoff", "chat_session_id", "task_id");
    private static final String INIT_SESSION_TITLE =
            CHAT_SQL.statement("InitializeChatSessionTitle");
    private static final String INIT_MEDIA_TITLE =
            CHAT_SQL.statement("InitializeChatSessionMediaTitle");
    private static final String HAS_PENDING_TURN =
            CHAT_SQL.statement("HasPendingChatTurnForSession", "chat_session_id");
    private static final String HAS_ACTIVE_TASK =
            CHAT_SQL.statement("HasActiveChatTaskForSession", "chat_session_id");
    private static final String SET_INPUT_OWNER_SELF =
            CHAT_SQL.statement("SetChatTaskInputOwnerSelf", "id");
    private static final String LIST_MESSAGES =
            CHAT_SQL.statement("ListChatMessages", "chat_session_id");
    private static final String LIST_MESSAGES_PAGE =
            CHAT_SQL.statement("ListChatMessagesPage", "chat_session_id", "page_limit");
    private static final String LIST_MESSAGES_CHANNEL_CTX =
            CHAT_SQL.statement("ListChatMessagesPageForChannelContext");
    private static final String LIST_PENDING_FOR_SESSION =
            CHAT_SQL.statement("ListPendingChatTasksForSession", "chat_session_id");
    private static final String PRIORITIZE_QUEUED_TASK =
            CHAT_SQL.statement("PrioritizeQueuedChatTask");
    private static final String LIST_PENDING_BY_CREATOR =
            CHAT_SQL.statement("ListPendingChatTasksByCreator", "workspace_id", "creator_id");
    private static final String HAS_PENDING_BY_CREATOR =
            CHAT_SQL.statement("HasPendingChatTasksByCreator");
    private static final String LIST_DRAFT_RESTORES =
            CHAT_SQL.statement("ListChatDraftRestoresBySession", "chat_session_id");
    private static final String DELETE_DRAFT_RESTORE =
            CHAT_SQL.statement("DeleteChatDraftRestore", "id", "chat_session_id");
    private static final String GET_LATEST_ASSISTANT_MSG =
            CHAT_SQL.statement("GetLatestAssistantChatMessageForSession", "chat_session_id");

    private static final String LOCK_RUNNING_FOR_SUPPLEMENT =
            SUPPLEMENT_SQL.statement("LockRunningChatTaskForSupplement");
    private static final String CREATE_SUPPLEMENT =
            SUPPLEMENT_SQL.statement("CreateChatTaskSupplement");

    private static final String GET_SUBMISSION_RECEIPT = SUBMISSION_SQL.statement(
            "GetChatSubmissionReceipt",
            "chat_session_id",
            "workspace_id",
            "initiator_user_id",
            "actor_type",
            "actor_id",
            "submission_id");
    private static final String CREATE_SUBMISSION_RECEIPT = SUBMISSION_SQL.statement(
            "CreateChatSubmissionReceipt",
            "chat_session_id",
            "workspace_id",
            "initiator_user_id",
            "actor_type",
            "actor_id",
            "submission_id",
            "request_fingerprint",
            "response");

    private static final String LIST_CHANNEL_BINDINGS =
            CHANNEL_SQL.statement("ListChannelChatSessionBindingsBySessions");
    private static final String GET_CHANNEL_BINDING_ANY =
            CHANNEL_SQL.statement("GetChannelChatSessionBindingBySessionAny", "chat_session_id");
    private static final String GET_CHANNEL_CTX_GEN =
            CHANNEL_SQL.statement("GetChannelChatContextGeneration");
    private static final String DELETE_CHANNEL_BINDING_BY_SESSION =
            CHANNEL_SQL.statement("DeleteChannelChatSessionBindingBySession");

    private static final String LINK_ATTACHMENTS_TO_MSG =
            ATTACHMENT_SQL.statement("LinkAttachmentsToChatMessage");
    private static final String PURGE_CHAT_SESSION_TASK_CONTENT =
            TASK_MESSAGE_SQL.statement("PurgeChatSessionTaskContent");
    private static final String CANCEL_TASKS_BY_CHAT_SESSION =
            AGENT_SQL.statement("CancelAgentTasksByChatSession", "chat_session_id");
    private static final String REFRESH_AGENT_STATUS =
            AGENT_SQL.statement("RefreshAgentStatusFromTasks", "agent_id");

    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;
    private final TransactionTemplate transactions;
    private final ChatAccessSupport access;
    private final SlackChatHistory slack;
    private final ChatWakeupService wakeupService;
    private final TaskQueueService taskQueueService;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;
    private final String llmApiKey;
    private final String llmBaseUrl;
    private final String llmDefaultModel;
    private final Semaphore quickActionsSemaphore = new Semaphore(16);
    private final Set<UUID> quickActionsInFlight = ConcurrentHashMap.newKeySet();

    public ChatService(
            JdbcClient jdbc,
            DatabaseReads databaseReads,
            TransactionTemplate transactions,
            ChatAccessSupport access,
            SlackChatHistory slack,
            ChatWakeupService wakeupService,
            TaskQueueService taskQueueService,
            TaskWakeupBroadcaster wakeupBroadcaster,
            ApplicationEventPublisher events,
            ObjectMapper json,
            Environment env) {
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
        this.transactions = transactions;
        this.access = access;
        this.slack = slack;
        this.wakeupService = wakeupService;
        this.taskQueueService = taskQueueService;
        this.wakeupBroadcaster = wakeupBroadcaster;
        this.events = events;
        this.json = json;
        this.llmApiKey = env.getProperty("MULTICA_LLM_API_KEY", "").strip();
        String baseUrl = env.getProperty("MULTICA_LLM_BASE_URL", "https://api.openai.com/v1").strip();
        this.llmBaseUrl = baseUrl.replaceFirst("/+$", "");
        this.llmDefaultModel = env.getProperty("MULTICA_LLM_DEFAULT_MODEL", "gpt-4.1-mini").strip();
    }

    // ── Route 1 & 2: Agent Task-Token Channel History & Thread ──────────────

    public ChatChannelHistoryView getChannelHistory(HttpServletRequest request, ReadContext ctx) {
        TurnTaskContext turn = access.requireChatTurnTask(
                request,
                ctx,
                "chat history is only available from within an agent task",
                "this task is not a chat task");

        String beforeRaw = request.getParameter("before");
        int requested = historyLimit(request);
        var remote = slack.read(ctx.workspaceId(), turn, false, null, beforeRaw, requested);
        if (remote != null) return remote;
        int limit = requested == 0 ? 30 : requested;

        OffsetDateTime beforeTs = null;
        UUID beforeId = null;
        if (beforeRaw != null && beforeRaw.contains("|")) {
            int pipe = beforeRaw.indexOf('|');
            try {
                UUID id = ReadContext.parseId(beforeRaw.substring(pipe + 1));
                if (id != null) {
                    beforeTs = OffsetDateTime.parse(beforeRaw.substring(0, pipe));
                    beforeId = id;
                }
            } catch (DateTimeParseException ignored) {
                // The transcript API treats malformed or stale cursors as the latest page.
            }
        }

        List<RawMessageRow> rows;
        if (turn.channelContextRevision() != null) {
            rows = jdbc.sql(LIST_MESSAGES_CHANNEL_CTX)
                    .param("chat_session_id", turn.chatSessionId())
                    .param("channel_context_revision", turn.channelContextRevision())
                    .param("before_created_at", beforeTs, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("before_id", beforeId, Types.OTHER)
                    .param("page_limit", limit + 2)
                    .query((rs, i) -> mapMessageRow(rs))
                    .list();
        } else {
            rows = jdbc.sql(LIST_MESSAGES_PAGE)
                    .param("chat_session_id", turn.chatSessionId())
                    .param("before_created_at", beforeTs, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("before_id", beforeId, Types.OTHER)
                    .param("page_limit", limit + 2)
                    .query((rs, i) -> mapMessageRow(rs))
                    .list();
        }

        List<RawMessageRow> filtered = rows.stream()
                .filter(m -> !"onboarding_kickoff".equals(m.messageKind()))
                .toList();
        boolean hasMore = filtered.size() > limit;
        List<RawMessageRow> page = new ArrayList<>(hasMore ? filtered.subList(0, limit) : filtered);
        String nextCursor = null;
        if (page.size() == limit) {
            RawMessageRow oldest = page.get(page.size() - 1);
            nextCursor = ChatModels.formatRfc3339Nano(oldest.createdAt().toInstant()) + "|" + oldest.id();
        }
        Collections.reverse(page);

        String channelType = resolveSessionChannelType(turn.chatSessionId());
        List<ChatChannelMessageView> messages = page.stream()
                .map(m -> new ChatChannelMessageView(
                        m.id().toString(),
                        "assistant".equals(m.role()) ? "Bot" : "User",
                        null,
                        "assistant".equals(m.role()) ? "assistant" : "user",
                        "wakeup".equals(m.messageKind()) ? "" : m.content(),
                        ChatModels.formatRfc3339Nano(m.createdAt().toInstant()),
                        null,
                        0,
                        null))
                .toList();

        return new ChatChannelHistoryView(null, null, null, channelType, null, messages, nextCursor, null);
    }

    public ChatChannelHistoryView getChatThread(HttpServletRequest request, ReadContext ctx) {
        TurnTaskContext turn = access.requireChatTurnTask(
                request,
                ctx,
                "chat history is only available from within an agent task",
                "this task is not a chat task");
        var remote = slack.read(ctx.workspaceId(), turn, true, request.getParameter("id"),
                request.getParameter("before"), historyLimit(request));
        if (remote != null) return remote;
        String channelType = slack.configured() ? resolveSessionChannelType(turn.chatSessionId()) : "";
        String note = !slack.configured()
                ? "No chat channel integration is configured on this server."
                : noHistoryNote(channelType);
        return new ChatChannelHistoryView(null, null, null, channelType, null, List.of(), null, note);
    }

    private static int historyLimit(HttpServletRequest request) {
        try {
            return Math.clamp(Integer.parseInt(request.getParameter("limit")), 0, 50);
        } catch (NumberFormatException missing) {
            return 0;
        }
    }

    // ── Routes 4 & 5: Pending Chat Tasks ────────────────────────────────────

    public Map<String, Object> listPendingTasks(HttpServletRequest request, ReadContext ctx) {
        access.requireChatOwnerAccess(request, ctx);
        ResolvedActor actor = access.resolveActor(request, ctx);
        Set<UUID> allowed = access.accessibleUserAgentIds(ctx, actor);
        if (allowed.isEmpty()) {
            return Map.of("tasks", List.of());
        }
        record PendingRow(UUID taskId, String status, UUID chatSessionId, UUID agentId) {}
        List<PendingChatTaskSummaryView> tasks = jdbc.sql(LIST_PENDING_BY_CREATOR)
                .param("workspace_id", ctx.workspaceId())
                .param("creator_id", ctx.userId())
                .query((rs, i) -> new PendingRow(
                        rs.getObject("task_id", UUID.class),
                        rs.getString("status"),
                        rs.getObject("chat_session_id", UUID.class),
                        rs.getObject("agent_id", UUID.class)))
                .list()
                .stream()
                .filter(r -> allowed.contains(r.agentId()))
                .map(r -> new PendingChatTaskSummaryView(
                        r.taskId().toString(), r.status(), r.chatSessionId().toString()))
                .toList();
        return Map.of("tasks", tasks);
    }

    public Map<String, Object> hasPendingTasks(HttpServletRequest request, ReadContext ctx) {
        access.requireChatOwnerAccess(request, ctx);
        ResolvedActor actor = access.resolveActor(request, ctx);
        Set<UUID> allowed = access.accessibleUserAgentIds(ctx, actor);
        if (allowed.isEmpty()) {
            return Map.of("has_pending", false);
        }
        Boolean hasPending = jdbc.sql(HAS_PENDING_BY_CREATOR)
                .param("workspace_id", ctx.workspaceId())
                .param("creator_id", ctx.userId())
                .param("agent_ids", new SqlArrayValue("uuid", allowed.toArray()))
                .query(Boolean.class)
                .single();
        return Map.of("has_pending", Boolean.TRUE.equals(hasPending));
    }

    // ── Routes 6–13: Chat Session CRUD, Archive, Pin, Read ──────────────────

    public ChatSessionView createSession(
            HttpServletRequest request, ReadContext ctx, JsonNode body) {
        access.requireChatOwnerAccess(request, ctx);
        if (body == null || !body.isObject()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        String rawAgentId = body.path("agent_id").asText("");
        if (rawAgentId.isEmpty()) {
            throw ChatApiException.of(400, "agent_id is required");
        }
        UUID agentId = ChatAccessSupport.parseUuidOr400(rawAgentId, "agent_id");
        String title = body.has("title") && !body.get("title").isNull()
                ? body.get("title").asText("")
                : "";
        UUID projectId = null;
        if (body.has("project_id") && !body.get("project_id").isNull()) {
            String rawPid = body.get("project_id").asText("").strip();
            if (!rawPid.isEmpty()) {
                projectId = ChatAccessSupport.parseUuidOr400(rawPid, "project_id");
            }
        }

        AgentRow agent = access.loadAgentInWorkspace(ctx.workspaceId(), agentId);
        if (agent.archivedAt() != null) {
            throw ChatApiException.of(400, "agent is archived");
        }
        if (!access.canInvokeAgent(request, ctx, agent)) {
            throw ChatApiException.of(403, "you do not have access to this agent");
        }
        access.requireChatProjectVisible(ctx, projectId, agent.ownerId());

        final UUID finalProjectId = projectId;
        SessionRow created = transactions.execute(tx -> {
            UUID lockedWs = jdbc.sql("SELECT id FROM workspace WHERE id = ? FOR KEY SHARE")
                    .param(ctx.workspaceId())
                    .query(UUID.class)
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(404, "workspace not found"));
            if (finalProjectId != null) {
                jdbc.sql("SELECT id FROM project WHERE id = ? AND workspace_id = ? FOR KEY SHARE")
                        .params(finalProjectId, lockedWs)
                        .query(UUID.class)
                        .optional()
                        .orElseThrow(() -> ChatApiException.of(404, "project not found"));
            }
            SessionRow inserted = jdbc.sql(CREATE_SESSION)
                    .param("id", UuidV7.next(), Types.OTHER)
                    .param("workspace_id", ctx.workspaceId())
                    .param("agent_id", agent.id())
                    .param("creator_id", ctx.userId())
                    .param("title", title)
                    .param("is_agent_intro", false)
                    .param("project_id", finalProjectId, Types.OTHER)
                    .query((rs, i) -> ChatAccessSupport.mapSessionRow(rs))
                    .single();
            return jdbc.sql(MARK_EXPLICITLY_CREATED)
                    .param("id", inserted.id())
                    .query((rs, i) -> ChatAccessSupport.mapSessionRow(rs))
                    .single();
        });

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:session_created",
                        ctx.workspaceId(),
                        "member",
                        ctx.userId(),
                        Map.of(
                                "workspace_id", ctx.workspaceId().toString(),
                                "chat_session_id", created.id().toString(),
                                "agent_id", created.agentId().toString(),
                                "creator_id", created.creatorId().toString(),
                                "title", created.title()),
                        ctx.userId()));

        return toSingleSessionView(created, null);
    }

    public List<ChatSessionView> listSessions(HttpServletRequest request, ReadContext ctx) {
        access.requireChatOwnerAccess(request, ctx);
        ResolvedActor actor = access.resolveActor(request, ctx);
        Set<UUID> allowed = access.accessibleUserAgentIds(ctx, actor);
        if (allowed.isEmpty()) {
            return List.of();
        }
        String statusParam = request.getParameter("status");
        String sql = "all".equals(statusParam) ? LIST_ALL_SESSIONS : LIST_ACTIVE_SESSIONS;

        record ListedRow(SessionRow session, int unreadCount, ChatLastMessageView lastMessage) {}
        Function<JdbcClient, List<ListedRow>> query = db -> db.sql(sql)
                .param("workspace_id", ctx.workspaceId())
                .param("creator_id", ctx.userId())
                .query((rs, i) -> {
                    SessionRow s = ChatAccessSupport.mapSessionRow(rs);
                    int unread = rs.getInt("unread_count");
                    ChatLastMessageView lm = ChatModels.buildLastMessage(
                            rs.getTimestamp("last_message_at"),
                            rs.getString("last_message_content"),
                            rs.getString("last_message_role"),
                            rs.getString("last_message_failure_reason"),
                            rs.getString("last_message_kind"));
                    return new ListedRow(s, unread, lm);
                })
                .list();
        List<ListedRow> rows = ("all".equals(statusParam)
                ? databaseReads.read(Business.CHAT_SESSION_LIST, query) : query.apply(jdbc)).stream()
                .filter(r -> allowed.contains(r.session().agentId()))
                .toList();

        Map<UUID, ChannelBindingInfo> bindings = loadChannelBindings(
                rows.stream().map(r -> r.session().id()).toList());

        List<ChatSessionView> out = new ArrayList<>(rows.size());
        for (ListedRow r : rows) {
            SessionRow s = r.session();
            ChannelBindingInfo b = bindings.get(s.id());
            out.add(new ChatSessionView(
                    s.id().toString(),
                    s.workspaceId().toString(),
                    s.agentId().toString(),
                    s.creatorId().toString(),
                    s.projectId() == null ? null : s.projectId().toString(),
                    s.title(),
                    s.status(),
                    r.unreadCount() > 0,
                    r.unreadCount(),
                    r.lastMessage(),
                    s.pinnedAt() != null,
                    b == null ? null : b.source(),
                    b == null ? null : b.currentRoute(),
                    ChatModels.formatRfc3339(s.createdAt()),
                    ChatModels.formatRfc3339(s.updatedAt())));
        }
        return out;
    }

    public ChatSessionView getSession(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();
        return toSingleSessionView(session, loadChannelBindings(List.of(session.id())).get(session.id()));
    }

    public ChatSessionView updateSession(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, JsonNode body) {
        if (body == null || !body.isObject()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        boolean hasTitle = body.has("title") && !body.get("title").isNull();
        boolean hasProject = body.has("project_id");
        if (hasTitle == hasProject) {
            throw ChatApiException.of(400, "exactly one of title or project_id is required");
        }

        GatedSession gated = access.gatePublicChatSessionForUser(request, ctx, rawSessionId);
        SessionRow updated;
        Map<String, Object> eventPayload = new LinkedHashMap<>();
        eventPayload.put("chat_session_id", gated.session().id().toString());

        if (hasTitle) {
            if (!body.get("title").isTextual()) {
                throw ChatApiException.of(400, "invalid request body");
            }
            String title = body.get("title").asText().strip();
            if (title.isEmpty()) {
                throw ChatApiException.of(400, "title is required");
            }
            if (ChatModels.runeCount(title) > ChatModels.SESSION_TITLE_MAX_RUNES) {
                throw ChatApiException.of(400, "title is too long");
            }
            updated = jdbc.sql(UPDATE_SESSION_TITLE)
                    .param("id", gated.session().id())
                    .param("title", title)
                    .query((rs, i) -> ChatAccessSupport.mapSessionRow(rs))
                    .single();
        } else {
            JsonNode projectNode = body.get("project_id");
            final UUID targetProjectId;
            if (projectNode.isNull()) {
                targetProjectId = null;
            } else if (projectNode.isTextual()) {
                String trimmed = projectNode.asText().strip();
                targetProjectId = trimmed.isEmpty()
                        ? null
                        : ChatAccessSupport.parseUuidOr400(trimmed, "project_id");
            } else {
                throw ChatApiException.of(400, "invalid project_id");
            }
            if (targetProjectId != null) {
                access.requireChatProjectVisible(ctx, targetProjectId, gated.agent().ownerId());
            }
            updated = transactions.execute(tx -> {
                if (targetProjectId != null) {
                    jdbc.sql("SELECT id FROM project WHERE id = ? AND workspace_id = ? FOR KEY SHARE")
                            .params(targetProjectId, ctx.workspaceId())
                            .query(UUID.class)
                            .optional()
                            .orElseThrow(() -> ChatApiException.of(404, "project not found"));
                }
                return jdbc.sql(UPDATE_SESSION_PROJECT)
                        .param("id", gated.session().id())
                        .param("workspace_id", ctx.workspaceId())
                        .param("project_id", targetProjectId, Types.OTHER)
                        .query((rs, i) -> ChatAccessSupport.mapSessionRow(rs))
                        .single();
            });
            eventPayload.put("project_id", updated.projectId() == null ? null : updated.projectId().toString());
        }

        eventPayload.put("title", updated.title());
        eventPayload.put("updated_at", ChatModels.formatRfc3339(updated.updatedAt()));
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:session_updated",
                        ctx.workspaceId(),
                        "member",
                        ctx.userId(),
                        eventPayload,
                        ctx.userId()));

        return toSingleSessionView(updated, loadChannelBindings(List.of(updated.id())).get(updated.id()));
    }

    public void deleteSession(HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.loadChatSessionForUser(request, ctx, rawSessionId);
        record DeleteTxResult(boolean gone, List<CancelledTaskInfo> cancelled) {}

        DeleteTxResult result = transactions.execute(tx -> {
            UUID lockedId = jdbc.sql(LOCK_FOR_DELETE)
                    .param("id", session.id())
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional()
                    .orElse(null);
            if (lockedId == null) {
                return new DeleteTxResult(true, List.of());
            }

            jdbc.sql("SELECT id FROM agent WHERE id = ? FOR UPDATE")
                    .param(session.agentId())
                    .query((rs, i) -> true)
                    .optional();

            jdbc.sql("DELETE FROM chat_task_supplement WHERE chat_session_id = ?")
                    .param(session.id())
                    .update();
            jdbc.sql("""
                    DELETE FROM task_supplement_capability
                    WHERE task_id IN (SELECT id FROM agent_task_queue WHERE chat_session_id = ?)
                    """)
                    .param(session.id())
                    .update();

            List<CancelledTaskInfo> cancelled = cancelSessionTasksInTx(session.id());

            List<UUID> purgedIds = jdbc.sql(PURGE_CHAT_SESSION_TASK_CONTENT)
                    .param("chat_session_id", session.id())
                    .param("purged_by", session.creatorId())
                    .query(UUID.class)
                    .list();
            if (!purgedIds.isEmpty()) {
                jdbc.sql("DELETE FROM task_message WHERE task_id = ANY(:ids)")
                        .param("ids", new SqlArrayValue("uuid", purgedIds.toArray()))
                        .update();
            }

            jdbc.sql(DELETE_CHANNEL_BINDING_BY_SESSION)
                    .param("chat_session_id", session.id())
                    .update();
            jdbc.sql("DELETE FROM channel_outbound_card_message WHERE chat_session_id = ?")
                    .param(session.id())
                    .update();
            jdbc.sql("DELETE FROM chat_submission_receipt WHERE chat_session_id = ?")
                    .param(session.id())
                    .update();
            jdbc.sql("DELETE FROM chat_draft_restore WHERE chat_session_id = ?")
                    .param(session.id())
                    .update();
            jdbc.sql("DELETE FROM chat_wakeup WHERE chat_session_id = ?")
                    .param(session.id())
                    .update();
            jdbc.sql("DELETE FROM agent_builder_draft WHERE chat_session_id = ?")
                    .param(session.id())
                    .update();

            jdbc.sql(DELETE_SESSION)
                    .param("id", session.id())
                    .param("workspace_id", session.workspaceId())
                    .update();

            // Clean up orphan system builder agent if owned exclusively by this builder session.
            jdbc.sql("""
                    DELETE FROM agent_to_label WHERE agent_id = ?
                      AND EXISTS (
                          SELECT 1 FROM agent a
                          WHERE a.id = ? AND a.kind = 'system' AND a.system_key LIKE 'agent_builder:%'
                            AND NOT EXISTS (SELECT 1 FROM chat_session cs WHERE cs.agent_id = a.id)
                      )
                    """)
                    .params(session.agentId(), session.agentId())
                    .update();
            jdbc.sql("""
                    DELETE FROM agent a
                    WHERE a.id = ? AND a.kind = 'system' AND a.system_key LIKE 'agent_builder:%'
                      AND NOT EXISTS (SELECT 1 FROM chat_session cs WHERE cs.agent_id = a.id)
                    """)
                    .param(session.agentId())
                    .update();

            return new DeleteTxResult(false, cancelled);
        });

        if (result.gone()) {
            return;
        }

        broadcastCancelledTasksPostCommit(ctx.workspaceId(), result.cancelled());
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:session_deleted",
                        ctx.workspaceId(),
                        "member",
                        ctx.userId(),
                        Map.of("chat_session_id", session.id().toString()),
                        ctx.userId()));
    }

    public ChatSessionView setArchived(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, JsonNode body) {
        if (body == null || !body.isObject() || !body.path("archived").isBoolean()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        boolean archived = body.get("archived").booleanValue();
        GatedSession gated = access.gateChatSessionForUser(request, ctx, rawSessionId);

        record ArchiveTxResult(SessionRow updated, List<CancelledTaskInfo> cancelled) {}
        ArchiveTxResult result = transactions.execute(tx -> {
            SessionRow updated = jdbc.sql(SET_SESSION_ARCHIVED)
                    .param("id", gated.session().id())
                    .param("archived", archived)
                    .query((rs, i) -> ChatAccessSupport.mapSessionRow(rs))
                    .single();
            List<CancelledTaskInfo> cancelled = List.of();
            if (archived) {
                Boolean hasChannelBinding = jdbc.sql("""
                        SELECT EXISTS (SELECT 1 FROM channel_chat_session_binding WHERE chat_session_id = ?)
                        """)
                        .param(updated.id())
                        .query(Boolean.class)
                        .single();
                if (Boolean.TRUE.equals(hasChannelBinding)) {
                    jdbc.sql("SELECT id FROM agent WHERE id = ? FOR UPDATE")
                            .param(updated.agentId())
                            .query((rs, i) -> true)
                            .optional();
                    jdbc.sql("DELETE FROM chat_task_supplement WHERE chat_session_id = ?")
                            .param(updated.id())
                            .update();
                    cancelled = cancelSessionTasksInTx(updated.id());
                    jdbc.sql(DELETE_CHANNEL_BINDING_BY_SESSION)
                            .param("chat_session_id", updated.id())
                            .update();
                }
            }
            return new ArchiveTxResult(updated, cancelled);
        });

        broadcastCancelledTasksPostCommit(ctx.workspaceId(), result.cancelled());
        if (archived) {
            wakeupService.endForArchivedSession(ctx.workspaceId(), ctx.userId(), result.updated().id());
        }

        Map<String, Object> payload = new LinkedHashMap<>(4);
        payload.put("chat_session_id", result.updated().id().toString());
        payload.put("title", result.updated().title());
        payload.put("status", result.updated().status());
        payload.put("updated_at", ChatModels.formatRfc3339(result.updated().updatedAt()));
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:session_updated",
                        ctx.workspaceId(),
                        "member",
                        ctx.userId(),
                        payload,
                        ctx.userId()));

        return toSingleSessionView(
                result.updated(),
                loadChannelBindings(List.of(result.updated().id())).get(result.updated().id()));
    }

    public ChatSessionView setPinned(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, JsonNode body) {
        if (body == null || !body.isObject() || !body.path("pinned").isBoolean()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        boolean pinned = body.get("pinned").booleanValue();
        SessionRow session = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();
        SessionRow updated = jdbc.sql(SET_SESSION_PINNED)
                .param("id", session.id())
                .param("pinned", pinned)
                .query((rs, i) -> ChatAccessSupport.mapSessionRow(rs))
                .single();

        Map<String, Object> payload = new LinkedHashMap<>(4);
        payload.put("chat_session_id", updated.id().toString());
        payload.put("title", updated.title());
        payload.put("pinned", updated.pinnedAt() != null);
        payload.put("updated_at", ChatModels.formatRfc3339(updated.updatedAt()));
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:session_updated",
                        ctx.workspaceId(),
                        "member",
                        ctx.userId(),
                        payload,
                        ctx.userId()));

        return toSingleSessionView(
                updated, loadChannelBindings(List.of(updated.id())).get(updated.id()));
    }

    public void markRead(HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();
        jdbc.sql(MARK_SESSION_READ).param("id", session.id()).update();
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:session_read",
                        ctx.workspaceId(),
                        "member",
                        ctx.userId(),
                        Map.of("chat_session_id", session.id().toString()),
                        ctx.userId()));
    }

    // ── Route 14: Mika Onboarding ───────────────────────────────────────────

    public record MikaOnboardingOutcome(boolean started, String messageId, String createdAt) {}

    public MikaOnboardingOutcome startMikaOnboarding(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, JsonNode body) {
        if (body == null || !body.isObject()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        String language = body.path("language").asText("");
        String languageName = ChatModels.MIKA_LANGUAGES.get(language);
        if (languageName == null) {
            throw ChatApiException.of(400, "language must be en, zh, ko, or ja");
        }

        GatedSession gated = access.gatePublicChatSessionForUser(request, ctx, rawSessionId);
        SessionRow session = gated.session();
        AgentRow agent = gated.agent();
        if (!"active".equals(session.status())) {
            throw ChatApiException.of(400, "chat session is archived");
        }
        if (!"mika".equals(agent.systemKey())) {
            throw ChatApiException.of(
                    400, "onboarding can only be started with the workspace's built-in agent");
        }
        if (agent.archivedAt() != null) {
            throw ChatApiException.of(409, "chat agent is archived");
        }
        if (agent.runtimeId() == null) {
            throw ChatApiException.of(409, "chat agent has no runtime");
        }

        Boolean alreadyHasUserMsg = jdbc.sql(HAS_USER_MESSAGE)
                .param("chat_session_id", session.id())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(alreadyHasUserMsg)) {
            return new MikaOnboardingOutcome(false, null, null);
        }

        if (!access.canInvokeAgent(request, ctx, agent)) {
            throw ChatApiException.dispatchBlocked(
                    403, "invocation_not_allowed", "you do not have permission to invoke this agent");
        }

        record UserProfile(String timezone, String questionnaireJson) {}
        UserProfile profile = jdbc.sql("""
                SELECT COALESCE(timezone, '') AS timezone,
                       onboarding_questionnaire::text AS questionnaire_json
                FROM "user" WHERE id = ?
                """)
                .param(ctx.userId())
                .query((rs, i) -> new UserProfile(
                        rs.getString("timezone"),
                        rs.getString("questionnaire_json")))
                .optional()
                .orElseThrow(() -> ChatApiException.of(500, "failed to load onboarding context"));
        String workspaceName = jdbc.sql("SELECT name FROM workspace WHERE id = ?")
                .param(ctx.workspaceId())
                .query(String.class)
                .optional()
                .orElseThrow(() -> ChatApiException.of(500, "failed to load workspace context"));

        JsonNode questionnaire = null;
        if (profile.questionnaireJson() != null && !profile.questionnaireJson().isBlank()) {
            try {
                questionnaire = json.readTree(profile.questionnaireJson());
            } catch (JsonProcessingException ignored) {
            }
        }
        String opening = ChatModels.buildMikaOpening(language, agent.name(), workspaceName);
        String kickoff = ChatModels.buildMikaKickoff(
                languageName, workspaceName, profile.timezone(), questionnaire, opening);

        record OpeningRow(UUID id, String content, Timestamp createdAt) {}
        OpeningRow createdOpening = transactions.execute(tx -> {
            jdbc.sql(LOCK_FOR_RUNTIME_BIND)
                    .param("id", session.id())
                    .query(UUID.class)
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(404, "chat session not found"));
            String liveStatus = jdbc.sql("SELECT status FROM chat_session WHERE id = ?")
                    .param(session.id())
                    .query(String.class)
                    .single();
            if (!"active".equals(liveStatus)) {
                throw ChatApiException.of(400, "chat session is archived");
            }
            Boolean hasUserUnderLock = jdbc.sql(HAS_USER_MESSAGE)
                    .param("chat_session_id", session.id())
                    .query(Boolean.class)
                    .single();
            if (Boolean.TRUE.equals(hasUserUnderLock)) {
                return null;
            }
            Timestamp kickoffTs = jdbc.sql("""
                    INSERT INTO chat_message (id, chat_session_id, role, content, message_kind)
                    VALUES (?, ?, 'user', ?, 'onboarding_kickoff')
                    RETURNING created_at
                    """)
                    .params(UuidV7.next(), session.id(), kickoff)
                    .query(Timestamp.class)
                    .single();
            OpeningRow row = jdbc.sql(CREATE_MIKA_OPENING)
                    .param("id", UuidV7.next(), Types.OTHER)
                    .param("chat_session_id", session.id())
                    .param("content", opening)
                    .param("kickoff_created_at", kickoffTs)
                    .query((rs, i) -> new OpeningRow(
                            rs.getObject("id", UUID.class),
                            rs.getString("content"),
                            rs.getTimestamp("created_at")))
                    .single();
            jdbc.sql(TOUCH_SESSION).param("id", session.id()).update();
            return row;
        });

        if (createdOpening == null) {
            return new MikaOnboardingOutcome(false, null, null);
        }

        String createdAtStr = ChatModels.formatRfc3339(createdOpening.createdAt());
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:message",
                        ctx.workspaceId(),
                        "member",
                        ctx.userId(),
                        Map.of(
                                "chat_session_id", session.id().toString(),
                                "message_id", createdOpening.id().toString(),
                                "role", "assistant",
                                "content", createdOpening.content(),
                                "created_at", createdAtStr),
                        session.creatorId()));

        return new MikaOnboardingOutcome(true, createdOpening.id().toString(), createdAtStr);
    }

    // ── Route 15: Send Chat Message (Idempotency + Steer + Enqueue) ─────────

    public ChatSubmissionView sendMessage(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, JsonNode body) {
        if (body == null || !body.isObject()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        GatedSession gated = access.gatePublicChatSessionForUser(request, ctx, rawSessionId);
        SessionRow session = gated.session();
        AgentRow agent = gated.agent();
        ResolvedActor actor = access.resolveActor(request, ctx);

        String content = body.has("content") && !body.get("content").isNull()
                ? body.get("content").asText("")
                : "";
        boolean steer = body.path("steer").asBoolean(false);

        UUID submissionId = null;
        if (body.has("submission_id") && !body.get("submission_id").isNull()) {
            if (!body.get("submission_id").isTextual()) {
                throw ChatApiException.of(400, "invalid submission_id");
            }
            String rawSub = body.get("submission_id").asText().strip();
            if (!rawSub.isEmpty()) {
                submissionId = ChatAccessSupport.parseUuidOr400(rawSub, "submission_id");
            }
        }

        List<UUID> attachmentIds = new ArrayList<>();
        boolean attachmentsRequested = false;
        if (body.has("attachment_ids") && !body.get("attachment_ids").isNull()) {
            if (!body.get("attachment_ids").isArray()) {
                throw ChatApiException.of(400, "invalid request body");
            }
            for (JsonNode item : body.get("attachment_ids")) {
                if (!item.isTextual()) {
                    throw ChatApiException.of(400, "invalid attachment_id");
                }
                attachmentIds.add(ChatAccessSupport.parseUuidOr400(item.asText(), "attachment_id"));
            }
            attachmentsRequested = !attachmentIds.isEmpty();
        }

        if (content.isEmpty() && attachmentIds.isEmpty() && submissionId == null) {
            throw ChatApiException.of(400, "content is required");
        }

        byte[] fingerprint = submissionId == null
                ? null
                : computeSubmissionFingerprint(content, attachmentIds, steer);

        if (submissionId != null) {
            if (!access.canInvokeAgent(request, ctx, agent)) {
                throw ChatApiException.dispatchBlocked(
                        403, "invocation_not_allowed", "you do not have permission to invoke this agent");
            }
            ChatSubmissionView replayed = lookupSubmissionReceipt(
                    session, ctx.userId(), actor, submissionId, fingerprint);
            if (replayed != null) {
                return replayed;
            }
        }

        if (content.isEmpty() && attachmentIds.isEmpty()) {
            throw ChatApiException.of(400, "content is required");
        }
        if (!"active".equals(session.status())) {
            throw ChatApiException.of(400, "chat session is archived");
        }
        if (agent.archivedAt() != null) {
            throw ChatApiException.of(409, "chat agent is archived");
        }
        var readiness = access.checkAgentReadiness(agent);
        if (!readiness.ready()) {
            throw ChatApiException.dispatchBlocked(409, readiness.code(), readiness.message());
        }
        if (!access.canInvokeAgent(request, ctx, agent)) {
            throw ChatApiException.dispatchBlocked(
                    403, "invocation_not_allowed", "you do not have permission to invoke this agent");
        }

        final UUID finalSubmissionId = submissionId;
        final boolean finalAttachmentsRequested = attachmentsRequested;

        record SendTxOutcome(
                ChatSubmissionView response,
                boolean replayed,
                boolean steered,
                UUID runtimeId,
                UUID taskId,
                UUID messageId,
                String messageCreatedAt,
                String initialTitle) {}

        SendTxOutcome outcome = transactions.execute(tx -> {
            jdbc.sql(LOCK_FOR_RUNTIME_BIND)
                    .param("id", session.id())
                    .query(UUID.class)
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(404, "chat session not found"));
            String liveStatus = jdbc.sql("SELECT status FROM chat_session WHERE id = ?")
                    .param(session.id())
                    .query(String.class)
                    .single();
            if (!"active".equals(liveStatus)) {
                throw ChatApiException.of(400, "chat session is archived");
            }

            jdbc.sql("SELECT id FROM agent WHERE id = ? FOR UPDATE")
                    .param(agent.id())
                    .query((rs, i) -> true)
                    .optional()
                    .orElseThrow(() -> ChatApiException.of(404, "agent not found"));

            if (finalSubmissionId != null) {
                ChatSubmissionView lockedReplay = lookupSubmissionReceipt(
                        session, ctx.userId(), actor, finalSubmissionId, fingerprint);
                if (lockedReplay != null) {
                    return new SendTxOutcome(lockedReplay, true, false, null, null, null, null, null);
                }
            }

            boolean queued = Boolean.TRUE.equals(
                    jdbc.sql(HAS_PENDING_TURN)
                            .param("chat_session_id", session.id())
                            .query(Boolean.class)
                            .single());

            record SteerTarget(UUID id, UUID runtimeId, UUID chatInputTaskId, Instant createdAt) {}
            SteerTarget steeredTask = null;
            if (steer && "member".equals(actor.type()) && !content.contains("](slash://skill/")) {
                steeredTask = jdbc.sql(LOCK_RUNNING_FOR_SUPPLEMENT)
                        .param("chat_session_id", session.id())
                        .query((rs, i) -> new SteerTarget(
                                rs.getObject("id", UUID.class),
                                rs.getObject("runtime_id", UUID.class),
                                rs.getObject("chat_input_task_id", UUID.class),
                                rs.getTimestamp("created_at").toInstant()))
                        .optional()
                        .orElse(null);
            }

            final boolean isSteered = steeredTask != null;
            final UUID taskId;
            final UUID messageTaskId;
            final UUID runtimeId;
            final Instant taskCreatedAt;

            if (isSteered) {
                queued = false;
                taskId = steeredTask.id();
                messageTaskId = steeredTask.chatInputTaskId() != null
                        ? steeredTask.chatInputTaskId()
                        : steeredTask.id();
                runtimeId = steeredTask.runtimeId();
                taskCreatedAt = steeredTask.createdAt();
            } else {
                String contextJson = "{\"chat_input_actor_type\":\"" + actor.type() + "\"}";
                TaskRecord createdTask = taskQueueService.enqueueChatTask(new ChatTaskEnqueueRequest(
                        ctx.workspaceId(),
                        session.id(),
                        agent.id(),
                        ctx.userId(),
                        2,
                        false,
                        true,
                        null,
                        null,
                        contextJson));
                jdbc.sql(SET_INPUT_OWNER_SELF)
                        .param("id", createdTask.id())
                        .query((rs, i) -> true)
                        .optional();
                taskId = createdTask.id();
                messageTaskId = createdTask.id();
                runtimeId = createdTask.runtimeId();
                taskCreatedAt = createdTask.createdAt();
            }

            jdbc.sql(ADOPT_ORPHAN_KICKOFF)
                    .param("chat_session_id", session.id())
                    .param("task_id", taskId)
                    .update();

            String initialTitle = null;
            String derived = ChatModels.deriveTitle(content);
            if (!derived.isEmpty()) {
                var initialized = jdbc.sql(INIT_SESSION_TITLE)
                        .param("id", session.id())
                        .param("title", derived)
                        .query((rs, i) -> rs.getString("title"))
                        .optional();
                if (initialized.isPresent()) {
                    initialTitle = initialized.get();
                }
            }

            UUID messageId = UuidV7.next();
            Timestamp msgTs = jdbc.sql("""
                    INSERT INTO chat_message (id, chat_session_id, role, content, task_id, message_kind)
                    VALUES (?, ?, 'user', ?, ?, 'message')
                    RETURNING created_at
                    """)
                    .params(messageId, session.id(), content, messageTaskId)
                    .query(Timestamp.class)
                    .single();

            if (isSteered) {
                jdbc.sql(CREATE_SUPPLEMENT)
                        .param("task_id", taskId)
                        .param("message_id", messageId)
                        .param("chat_session_id", session.id())
                        .param("workspace_id", session.workspaceId())
                        .param("author_id", ctx.userId())
                        .update();
            }

            List<String> boundAttachmentStrings = null;
            if (finalAttachmentsRequested) {
                List<UUID> bound = jdbc.sql(LINK_ATTACHMENTS_TO_MSG)
                        .param("chat_message_id", messageId)
                        .param("chat_session_id", session.id())
                        .param("workspace_id", session.workspaceId())
                        .param("uploader_type", actor.type())
                        .param("uploader_id", actor.id())
                        .param("attachment_ids", new SqlArrayValue("uuid", attachmentIds.toArray()))
                        .query(UUID.class)
                        .list();
                boundAttachmentStrings = bound.stream().map(UUID::toString).toList();

                if (initialTitle == null && content.isBlank() && !bound.isEmpty()) {
                    String firstFilename = jdbc.sql("""
                            SELECT filename FROM attachment
                            WHERE chat_message_id = ? AND workspace_id = ?
                            ORDER BY created_at ASC LIMIT 1
                            """)
                            .params(messageId, session.workspaceId())
                            .query(String.class)
                            .optional()
                            .orElse("");
                    String fileTitle = ChatModels.deriveTitleFromFilename(firstFilename);
                    if (!fileTitle.isEmpty()) {
                        var mediaInit = jdbc.sql(INIT_MEDIA_TITLE)
                                .param("id", session.id())
                                .param("message_id", messageId)
                                .param("title", fileTitle)
                                .query((rs, i) -> rs.getString("title"))
                                .optional();
                        if (mediaInit.isPresent()) {
                            initialTitle = mediaInit.get();
                        }
                    }
                }
            }

            jdbc.sql(TOUCH_SESSION).param("id", session.id()).update();

            String msgCreatedAtStr = ChatModels.formatRfc3339(msgTs);
            String taskCreatedAtStr = ChatModels.formatRfc3339(taskCreatedAt);
            ChatSubmissionView response = new ChatSubmissionView(
                    messageId.toString(),
                    taskId.toString(),
                    true,
                    queued,
                    isSteered,
                    msgCreatedAtStr,
                    messageTaskId.toString(),
                    boundAttachmentStrings,
                    taskCreatedAtStr);

            if (finalSubmissionId != null) {
                storeSubmissionReceipt(
                        session, ctx.userId(), actor, finalSubmissionId, fingerprint, response);
            }

            return new SendTxOutcome(
                    response,
                    false,
                    isSteered,
                    runtimeId,
                    taskId,
                    messageId,
                    msgCreatedAtStr,
                    initialTitle);
        });

        if (outcome.replayed()) {
            return outcome.response();
        }

        BusinessEvent.CHAT_MESSAGE_SENT.record(events, request.getHeader("X-Client-Platform"));
        if (outcome.steered()) {
            wakeupBroadcaster.notifyTaskSupplementAvailable(outcome.runtimeId(), outcome.taskId());
        }

        Map<String, Object> msgPayload = new LinkedHashMap<>();
        msgPayload.put("chat_session_id", session.id().toString());
        msgPayload.put("message_id", outcome.messageId().toString());
        msgPayload.put("role", "user");
        msgPayload.put("content", content);
        msgPayload.put("task_id", outcome.response().messageTaskId());
        msgPayload.put("created_at", outcome.messageCreatedAt());
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:message",
                        ctx.workspaceId(),
                        actor.type(),
                        actor.id(),
                        msgPayload,
                        session.creatorId()));

        if (outcome.initialTitle() != null) {
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "chat:session_updated",
                            ctx.workspaceId(),
                            actor.type(),
                            actor.id(),
                            Map.of(
                                    "chat_session_id", session.id().toString(),
                                    "title", outcome.initialTitle(),
                                    "updated_at", outcome.messageCreatedAt()),
                            session.creatorId()));
        }

        return outcome.response();
    }

    // ── Routes 16 & 17: List Chat Messages & Cursor Page ────────────────────

    public List<ChatMessageView> listMessages(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();
        List<RawMessageRow> rows = jdbc.sql(LIST_MESSAGES)
                .param("chat_session_id", session.id())
                .query((rs, i) -> mapMessageRow(rs))
                .list()
                .stream()
                .filter(m -> !"onboarding_kickoff".equals(m.messageKind()))
                .toList();
        return hydrateMessageViews(ctx.workspaceId(), rows, request);
    }

    public ChatMessagePageView listMessagesPage(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();

        int limit = 50;
        String rawLimit = request.getParameter("limit");
        if (rawLimit != null && !rawLimit.isEmpty()) {
            try {
                limit = Integer.parseInt(rawLimit);
            } catch (NumberFormatException e) {
                throw ChatApiException.of(400, "invalid limit");
            }
            if (limit < 1 || limit > 100) {
                throw ChatApiException.of(400, "invalid limit");
            }
        }

        String rawBeforeCreatedAt = request.getParameter("before_created_at");
        String rawBeforeId = request.getParameter("before_id");
        boolean hasBeforeCreatedAt = rawBeforeCreatedAt != null && !rawBeforeCreatedAt.isEmpty();
        boolean hasBeforeId = rawBeforeId != null && !rawBeforeId.isEmpty();
        if (hasBeforeCreatedAt != hasBeforeId) {
            throw ChatApiException.of(400, "invalid cursor");
        }

        OffsetDateTime beforeTs = null;
        UUID beforeId = null;
        if (hasBeforeCreatedAt) {
            try {
                beforeTs = OffsetDateTime.parse(rawBeforeCreatedAt);
            } catch (DateTimeParseException e) {
                throw ChatApiException.of(400, "invalid cursor");
            }
            beforeId = ReadContext.parseId(rawBeforeId);
            if (beforeId == null) {
                throw ChatApiException.of(400, "invalid cursor");
            }
        }

        List<RawMessageRow> fetched = jdbc.sql(LIST_MESSAGES_PAGE)
                .param("chat_session_id", session.id())
                .param("before_created_at", beforeTs, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("before_id", beforeId, Types.OTHER)
                .param("page_limit", limit + 2)
                .query((rs, i) -> mapMessageRow(rs))
                .list();

        List<RawMessageRow> filtered = fetched.stream()
                .filter(m -> !"onboarding_kickoff".equals(m.messageKind()))
                .toList();

        boolean hasMore = filtered.size() > limit;
        List<RawMessageRow> page = new ArrayList<>(hasMore ? filtered.subList(0, limit) : filtered);
        MessagePageCursor nextCursor = null;
        if (hasMore && !page.isEmpty()) {
            RawMessageRow oldest = page.get(page.size() - 1);
            nextCursor = new MessagePageCursor(
                    ChatModels.formatRfc3339Nano(oldest.createdAt().toInstant()),
                    oldest.id().toString());
        }
        Collections.reverse(page);

        return new ChatMessagePageView(
                hydrateMessageViews(ctx.workspaceId(), page, request),
                limit,
                hasMore,
                nextCursor);
    }

    // ── Route 18: Session Pending Task & Queued Follow-ups ──────────────────

    public SessionPendingTaskView getPendingTask(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        GatedSession gated = access.gatePublicChatSessionForUser(request, ctx, rawSessionId);
        SessionRow session = gated.session();
        ResolvedActor actor = access.resolveActor(request, ctx);

        record PendingRow(
                UUID id,
                String status,
                Timestamp createdAt,
                String waitReason,
                UUID messageId,
                String content,
                String messageKind,
                UUID wakeupId) {}

        List<PendingRow> tasks = jdbc.sql(LIST_PENDING_FOR_SESSION)
                .param("chat_session_id", session.id())
                .query((rs, i) -> new PendingRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("status"),
                        rs.getTimestamp("created_at"),
                        rs.getString("wait_reason"),
                        rs.getObject("message_id", UUID.class),
                        rs.getString("content"),
                        rs.getString("message_kind"),
                        rs.getObject("wakeup_id", UUID.class)))
                .list();

        if (tasks.isEmpty()) {
            return new SessionPendingTaskView(null, null, null, null, true, false, null);
        }

        PendingRow head = tasks.getFirst();
        List<QueuedChatTaskItemView> queuedTasks = new ArrayList<>();
        for (int i = 1; i < tasks.size(); i++) {
            PendingRow item = tasks.get(i);
            if (!"queued".equals(item.status())) {
                continue;
            }
            boolean isWakeup = "wakeup".equals(item.messageKind());
            queuedTasks.add(new QueuedChatTaskItemView(
                    item.id().toString(),
                    "queued",
                    ChatModels.formatRfc3339(item.createdAt()),
                    item.messageId() == null ? null : item.messageId().toString(),
                    isWakeup ? null : item.content(),
                    isWakeup && item.wakeupId() != null ? item.wakeupId().toString() : null));
        }

        String waitReason = "waiting_local_directory".equals(head.status()) ? head.waitReason() : null;
        boolean canSupplement = false;
        if ("running".equals(head.status()) && "member".equals(actor.type())) {
            Boolean eligible = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM task_supplement_capability cap
                        WHERE cap.task_id = ? AND cap.capability = 'task-supplement-v1'
                    ) AND NOT EXISTS (
                        SELECT 1 FROM channel_chat_session_binding b
                        WHERE b.chat_session_id = ?
                    )
                    """)
                    .params(head.id(), session.id())
                    .query(Boolean.class)
                    .single();
            if (Boolean.TRUE.equals(eligible) && access.canInvokeAgent(request, ctx, gated.agent())) {
                canSupplement = true;
            }
        }

        return new SessionPendingTaskView(
                head.id().toString(),
                head.status(),
                ChatModels.formatRfc3339(head.createdAt()),
                waitReason,
                true,
                canSupplement,
                queuedTasks.isEmpty() ? null : queuedTasks);
    }

    // ── Routes 19 & 20: Draft Restores ──────────────────────────────────────

    public Map<String, Object> listDraftRestores(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.loadChatSessionForUser(request, ctx, rawSessionId);
        record RestoreRow(
                UUID id, UUID chatSessionId, UUID taskId, String content, List<UUID> attachmentIds, Timestamp createdAt) {}

        List<RestoreRow> rows = jdbc.sql(LIST_DRAFT_RESTORES)
                .param("chat_session_id", session.id())
                .query((rs, i) -> new RestoreRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("chat_session_id", UUID.class),
                        rs.getObject("task_id", UUID.class),
                        rs.getString("content"),
                        readUuidArray(rs.getArray("attachment_ids")),
                        rs.getTimestamp("created_at")))
                .list();

        List<ChatDraftRestoreItemView> restores = rows.stream()
                .map(r -> {
                    List<AttachmentView> atts = access.attachmentsByIdsOrdered(
                            ctx.workspaceId(), r.attachmentIds(), request);
                    return new ChatDraftRestoreItemView(
                            r.id().toString(),
                            r.chatSessionId().toString(),
                            r.taskId().toString(),
                            r.content(),
                            atts.isEmpty() ? null : atts,
                            ChatModels.formatRfc3339(r.createdAt()));
                })
                .toList();
        return Map.of("restores", restores);
    }

    public void consumeDraftRestore(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, String rawRestoreId) {
        SessionRow session = access.loadChatSessionForUser(request, ctx, rawSessionId);
        UUID restoreId = ChatAccessSupport.parseUuidOr400(rawRestoreId, "draft restore id");
        jdbc.sql(DELETE_DRAFT_RESTORE)
                .param("id", restoreId)
                .param("chat_session_id", session.id())
                .update();
    }

    // ── Routes 21 & 22: Clear & Prioritize Queued Chat Tasks ────────────────

    public void clearQueuedTasks(HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = access.gatePublicChatSessionForUser(request, ctx, rawSessionId).session();
        ResolvedActor actor = access.resolveActor(request, ctx);
        TaskCancellationActor cancelActor = new TaskCancellationActor(actor.type(), actor.id(), "");

        List<UUID> targets = jdbc.sql(LIST_PENDING_FOR_SESSION)
                .param("chat_session_id", session.id())
                .query((rs, i) -> Map.entry(rs.getObject("id", UUID.class), rs.getString("status")))
                .list()
                .stream()
                .skip(1)
                .filter(e -> "queued".equals(e.getValue()))
                .map(Map.Entry::getKey)
                .toList();

        for (UUID taskId : targets) {
            try {
                taskQueueService.cancelTask(
                        taskId,
                        CancelTaskOptions.queuedChatCas(
                                cancelActor, session.id(), CancelTaskOptions.QUEUE_ACTION_REMOVE));
            } catch (TaskNoLongerQueuedException ignored) {
                // Concurrent claim or cancellation moved the task out of queue.
            }
        }
    }

    public Map<String, String> prioritizeQueuedTask(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, String rawTaskId) {
        GatedSession gated = access.gatePublicChatSessionForUser(request, ctx, rawSessionId);
        UUID taskId = ChatAccessSupport.parseUuidOr400(rawTaskId, "task id");

        record PrioritizedRow(UUID taskId, UUID activeTaskId) {}
        PrioritizedRow updated = transactions.execute(tx -> {
            jdbc.sql("SELECT id FROM agent WHERE id = ? FOR UPDATE")
                    .param(gated.session().agentId())
                    .query((rs, i) -> true)
                    .optional();
            return jdbc.sql(PRIORITIZE_QUEUED_TASK)
                    .param("id", taskId)
                    .param("chat_session_id", gated.session().id())
                    .query((rs, i) -> new PrioritizedRow(
                            rs.getObject("task_id", UUID.class),
                            rs.getObject("active_task_id", UUID.class)))
                    .optional()
                    .orElse(null);
        });

        if (updated == null) {
            record TaskState(String status, UUID chatSessionId) {}
            TaskState existing = jdbc.sql("SELECT status, chat_session_id FROM agent_task_queue WHERE id = ?")
                    .param(taskId)
                    .query((rs, i) -> new TaskState(
                            rs.getString("status"),
                            rs.getObject("chat_session_id", UUID.class)))
                    .optional()
                    .orElse(null);
            if (existing != null
                    && "queued".equals(existing.status())
                    && gated.session().id().equals(existing.chatSessionId())) {
                throw ChatApiException.of(409, "there is no active reply to replace");
            }
            throw ChatApiException.of(409, "task is no longer queued");
        }

        TaskRecord refreshed = taskQueueService.getTask(updated.taskId());
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "task:queued",
                        ctx.workspaceId(),
                        "system",
                        null,
                        Map.of(
                                "task_id", refreshed.id().toString(),
                                "agent_id", refreshed.agentId().toString(),
                                "status", refreshed.status(),
                                "chat_session_id", gated.session().id().toString()),
                        null));
        wakeupBroadcaster.notifyTaskAvailable(
                refreshed.runtimeId(), refreshed.agentId(), refreshed.id());

        return Map.of(
                "task_id", updated.taskId().toString(),
                "active_task_id", updated.activeTaskId().toString());
    }

    // ── Route 23: Regenerate Chat Quick Actions ─────────────────────────────

    public Map<String, String> regenerateQuickActions(
            HttpServletRequest request, ReadContext ctx, String rawSessionId, JsonNode body) {
        GatedSession gated = access.gatePublicChatSessionForUser(request, ctx, rawSessionId);
        SessionRow session = gated.session();
        AgentRow agent = gated.agent();
        if (!"active".equals(session.status())) {
            throw ChatApiException.of(400, "chat session is archived");
        }
        if (agent.archivedAt() != null) {
            throw ChatApiException.of(409, "chat agent is archived");
        }
        if (!access.canInvokeAgent(request, ctx, agent)) {
            throw ChatApiException.dispatchBlocked(
                    403, "invocation_not_allowed", "you do not have permission to invoke this agent");
        }
        if (body == null || !body.isObject()) {
            throw ChatApiException.of(400, "invalid request body");
        }
        String rawMessageId = body.path("message_id").asText("").strip();
        if (rawMessageId.isEmpty()) {
            throw ChatApiException.of(400, "message_id is required");
        }
        UUID expectedMessageId = ChatAccessSupport.parseUuidOr400(rawMessageId, "message_id");

        if (llmApiKey.isEmpty()) {
            throw ChatApiException.withCode(
                    403,
                    "suggestions_not_available",
                    "suggestions are not available on this deployment");
        }

        record LatestAssistant(UUID id, UUID taskId, String content, String kind) {}
        LatestAssistant latest = jdbc.sql(GET_LATEST_ASSISTANT_MSG)
                .param("chat_session_id", session.id())
                .query((rs, i) -> new LatestAssistant(
                        rs.getObject("id", UUID.class),
                        rs.getObject("task_id", UUID.class),
                        rs.getString("content"),
                        rs.getString("message_kind")))
                .optional()
                .orElse(null);

        if (latest == null || !"message".equals(latest.kind()) || latest.taskId() == null) {
            throw ChatApiException.of(409, "no assistant reply to refresh yet");
        }
        if (!expectedMessageId.equals(latest.id())) {
            throw ChatApiException.of(409, "a newer reply arrived — refresh it instead");
        }
        Boolean active = jdbc.sql(HAS_ACTIVE_TASK)
                .param("chat_session_id", session.id())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(active) || !quickActionsInFlight.add(session.id())) {
            throw ChatApiException.of(409, "still working — try refreshing in a moment");
        }

        Thread.ofVirtual().start(() -> runAsyncQuickActionsGeneration(
                ctx.workspaceId(), session, latest.id(), latest.taskId(), latest.content()));

        return Map.of("message_id", latest.id().toString());
    }

    private void runAsyncQuickActionsGeneration(
            UUID workspaceId, SessionRow session, UUID messageId, UUID taskId, String assistantReply) {
        try {
            if (!quickActionsSemaphore.tryAcquire()) {
                publishQuickActionsFailure(workspaceId, session, messageId, taskId);
                return;
            }
            try {
                HttpClient client = HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(4))
                        .build();
                Map<String, Object> reqBody = Map.of(
                        "model", llmDefaultModel,
                        "temperature", 0.3,
                        "max_tokens", 512,
                        "messages", List.of(
                                Map.of("role", "system",
                                        "content", "Return JSON {\"actions\":[{\"label\":\"...\",\"prompt\":\"...\"}]} with up to 3 concise follow-up actions."),
                                Map.of("role", "user", "content", ChatModels.truncateRunes(assistantReply, 3000))));
                HttpRequest httpReq = HttpRequest.newBuilder(URI.create(llmBaseUrl + "/chat/completions"))
                        .timeout(Duration.ofSeconds(8))
                        .header("Authorization", "Bearer " + llmApiKey)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(reqBody)))
                        .build();
                HttpResponse<String> res = client.send(httpReq, HttpResponse.BodyHandlers.ofString());
                if (res.statusCode() != 200) {
                    publishQuickActionsFailure(workspaceId, session, messageId, taskId);
                    return;
                }
                JsonNode parsed = json.readTree(res.body());
                String content = parsed.path("choices").path(0).path("message").path("content").asText("");
                List<QuickActionPillView> pills = parseQuickActionPills(content);
                String storedJson = json.writeValueAsString(pills);
                jdbc.sql("UPDATE chat_message SET quick_actions = ?::jsonb WHERE id = ?")
                        .params(storedJson, messageId)
                        .update();
                WorkspaceEvent.publish(
                        events,
                        new WorkspaceEvent(
                                "chat:quick_actions",
                                workspaceId,
                                "system",
                                null,
                                Map.of(
                                        "chat_session_id", session.id().toString(),
                                        "message_id", messageId.toString(),
                                        "task_id", taskId.toString(),
                                        "quick_actions", pills,
                                        "failed", false),
                                session.creatorId()));
            } finally {
                quickActionsSemaphore.release();
            }
        } catch (Exception e) {
            publishQuickActionsFailure(workspaceId, session, messageId, taskId);
        } finally {
            quickActionsInFlight.remove(session.id());
        }
    }

    private void publishQuickActionsFailure(
            UUID workspaceId, SessionRow session, UUID messageId, UUID taskId) {
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "chat:quick_actions",
                        workspaceId,
                        "system",
                        null,
                        Map.of(
                                "chat_session_id", session.id().toString(),
                                "message_id", messageId.toString(),
                                "task_id", taskId.toString(),
                                "failed", true),
                        session.creatorId()));
    }

    private List<QuickActionPillView> parseQuickActionPills(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        try {
            JsonNode node = json.readTree(raw.strip());
            JsonNode arr = node.isArray() ? node : node.path("actions");
            if (!arr.isArray()) {
                return List.of();
            }
            List<QuickActionPillView> out = new ArrayList<>();
            for (JsonNode item : arr) {
                if (out.size() >= 3) {
                    break;
                }
                String label = ChatModels.truncateRunes(item.path("label").asText("").strip(), 80);
                String prompt = ChatModels.truncateRunes(item.path("prompt").asText("").strip(), 500);
                if (!label.isEmpty() && !prompt.isEmpty()) {
                    out.add(new QuickActionPillView(label, prompt, item.path("primary").asBoolean(false)));
                }
            }
            return out;
        } catch (JsonProcessingException e) {
            return List.of();
        }
    }

    // ── Private Helpers ─────────────────────────────────────────────────────

    private record ChannelBindingInfo(ChannelSourceView source, boolean currentRoute) {}

    private Map<UUID, ChannelBindingInfo> loadChannelBindings(List<UUID> sessionIds) {
        if (sessionIds == null || sessionIds.isEmpty()) {
            return Map.of();
        }
        Map<UUID, ChannelBindingInfo> out = new LinkedHashMap<>();
        jdbc.sql(LIST_CHANNEL_BINDINGS)
                .param("chat_session_ids", new SqlArrayValue("uuid", sessionIds.toArray()))
                .query((rs, i) -> {
                    UUID sid = rs.getObject("chat_session_id", UUID.class);
                    UUID instId = rs.getObject("installation_id", UUID.class);
                    ChannelSourceView src = new ChannelSourceView(
                            rs.getString("channel_type"),
                            instId == null ? "" : instId.toString(),
                            rs.getLong("route_revision"));
                    boolean current = rs.getTimestamp("retired_at") == null;
                    out.put(sid, new ChannelBindingInfo(src, current));
                    return true;
                })
                .list();
        return out;
    }

    private String resolveSessionChannelType(UUID chatSessionId) {
        return jdbc.sql(GET_CHANNEL_BINDING_ANY)
                .param("chat_session_id", chatSessionId)
                .query((rs, i) -> rs.getString("channel_type"))
                .optional()
                .orElse("");
    }

    private static String noHistoryNote(String channelType) {
        if (channelType == null || channelType.isEmpty()) {
            return "This conversation is not connected to a chat channel, so there is no channel history to read.";
        }
        return "This conversation is on " + channelType + ", whose backlog this server cannot read. "
                + "You can see the messages addressed to you in this session, but not the rest of the room.";
    }

    private static ChatSessionView toSingleSessionView(SessionRow s, ChannelBindingInfo binding) {
        return new ChatSessionView(
                s.id().toString(),
                s.workspaceId().toString(),
                s.agentId().toString(),
                s.creatorId().toString(),
                s.projectId() == null ? null : s.projectId().toString(),
                s.title(),
                s.status(),
                false,
                0,
                null,
                s.pinnedAt() != null,
                binding == null ? null : binding.source(),
                binding == null ? null : binding.currentRoute(),
                ChatModels.formatRfc3339(s.createdAt()),
                ChatModels.formatRfc3339(s.updatedAt()));
    }

    private byte[] computeSubmissionFingerprint(
            String content, List<UUID> attachmentIds, boolean steer) {
        List<String> sortedUnique = attachmentIds.stream()
                .map(UUID::toString)
                .sorted()
                .distinct()
                .toList();
        Map<String, Object> canonical = new LinkedHashMap<>(3);
        canonical.put("content", content);
        canonical.put("attachment_ids", sortedUnique);
        if (steer) {
            canonical.put("steer", true);
        }
        try {
            byte[] payload = json.writeValueAsBytes(canonical);
            return MessageDigest.getInstance("SHA-256").digest(payload);
        } catch (JsonProcessingException | NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private ChatSubmissionView lookupSubmissionReceipt(
            SessionRow session,
            UUID initiatorUserId,
            ResolvedActor actor,
            UUID submissionId,
            byte[] expectedFingerprint) {
        record ReceiptRow(byte[] fingerprint, String responseJson) {}
        ReceiptRow receipt = jdbc.sql(GET_SUBMISSION_RECEIPT)
                .param("chat_session_id", session.id())
                .param("workspace_id", session.workspaceId())
                .param("initiator_user_id", initiatorUserId)
                .param("actor_type", actor.type())
                .param("actor_id", actor.id())
                .param("submission_id", submissionId)
                .query((rs, i) -> new ReceiptRow(
                        rs.getBytes("request_fingerprint"),
                        rs.getString("response")))
                .optional()
                .orElse(null);
        if (receipt == null) {
            return null;
        }
        if (!Arrays.equals(receipt.fingerprint(), expectedFingerprint)) {
            throw ChatApiException.of(
                    409, "submission_id was already accepted with a different payload");
        }
        try {
            return json.readValue(receipt.responseJson(), ChatSubmissionView.class);
        } catch (JsonProcessingException e) {
            throw ChatApiException.of(500, "failed to decode submission receipt");
        }
    }

    private void storeSubmissionReceipt(
            SessionRow session,
            UUID initiatorUserId,
            ResolvedActor actor,
            UUID submissionId,
            byte[] fingerprint,
            ChatSubmissionView response) {
        try {
            byte[] responseBytes = json.writeValueAsBytes(response);
            jdbc.sql("""
                    INSERT INTO chat_submission_receipt (
                        chat_session_id, workspace_id, initiator_user_id, actor_type, actor_id,
                        submission_id, request_fingerprint, response
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?::jsonb)
                    """)
                    .params(
                            session.id(),
                            session.workspaceId(),
                            initiatorUserId,
                            actor.type(),
                            actor.id(),
                            submissionId,
                            fingerprint,
                            new String(responseBytes, StandardCharsets.UTF_8))
                    .update();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private record CancelledTaskInfo(UUID id, UUID agentId, UUID runtimeId, UUID chatSessionId) {}

    private List<CancelledTaskInfo> cancelSessionTasksInTx(UUID chatSessionId) {
        List<CancelledTaskInfo> cancelled = jdbc.sql(CANCEL_TASKS_BY_CHAT_SESSION)
                .param("chat_session_id", chatSessionId)
                .query((rs, i) -> new CancelledTaskInfo(
                        rs.getObject("id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("chat_session_id", UUID.class)))
                .list();
        Set<UUID> touchedAgents = new LinkedHashSet<>();
        for (CancelledTaskInfo t : cancelled) {
            touchedAgents.add(t.agentId());
            jdbc.sql("DELETE FROM task_token WHERE task_id = ?").param(t.id()).update();
        }
        for (UUID agentId : touchedAgents) {
            jdbc.sql(REFRESH_AGENT_STATUS).param("agent_id", agentId).query((rs, i) -> true).optional();
        }
        return cancelled;
    }

    private void broadcastCancelledTasksPostCommit(
            UUID workspaceId, List<CancelledTaskInfo> cancelled) {
        if (cancelled == null || cancelled.isEmpty()) {
            return;
        }
        Runnable action = () -> {
            for (CancelledTaskInfo t : cancelled) {
                Map<String, Object> payload = new LinkedHashMap<>(4);
                payload.put("task_id", t.id().toString());
                payload.put("agent_id", t.agentId().toString());
                payload.put("status", "cancelled");
                if (t.chatSessionId() != null) {
                    payload.put("chat_session_id", t.chatSessionId().toString());
                }
                events.publishEvent(
                        new WorkspaceEvent("task:cancelled", workspaceId, "system", null, payload, null));
                wakeupBroadcaster.notifyTaskTerminal(t.runtimeId(), t.agentId(), t.id());
            }
        };
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }

    private record RawMessageRow(
            UUID id,
            UUID chatSessionId,
            String role,
            String content,
            UUID taskId,
            Timestamp createdAt,
            String failureReason,
            Long elapsedMs,
            String messageKind,
            String quickActionsJson,
            UUID wakeupId) {}

    private static RawMessageRow mapMessageRow(ResultSet rs) throws SQLException {
        long elapsed = rs.getLong("elapsed_ms");
        Long elapsedBoxed = rs.wasNull() ? null : elapsed;
        return new RawMessageRow(
                rs.getObject("id", UUID.class),
                rs.getObject("chat_session_id", UUID.class),
                rs.getString("role"),
                rs.getString("content"),
                rs.getObject("task_id", UUID.class),
                rs.getTimestamp("created_at"),
                rs.getString("failure_reason"),
                elapsedBoxed,
                rs.getString("message_kind"),
                rs.getString("quick_actions"),
                rs.getObject("wakeup_id", UUID.class));
    }

    private List<ChatMessageView> hydrateMessageViews(
            UUID workspaceId, List<RawMessageRow> rows, HttpServletRequest request) {
        if (rows.isEmpty()) {
            return List.of();
        }
        Map<UUID, List<AttachmentView>> attachmentsByMsg = access.attachmentsByChatMessages(
                workspaceId, rows.stream().map(RawMessageRow::id).toList(), request);

        List<ChatMessageView> views = new ArrayList<>(rows.size());
        for (RawMessageRow row : rows) {
            List<QuickActionPillView> pills = null;
            if (row.quickActionsJson() != null && !row.quickActionsJson().isBlank()) {
                try {
                    pills = json.readValue(
                            row.quickActionsJson(),
                            new TypeReference<List<QuickActionPillView>>() {});
                } catch (JsonProcessingException ignored) {
                }
            }
            String kind = (row.messageKind() == null || row.messageKind().isEmpty())
                    ? "message"
                    : row.messageKind();
            String safeContent = "wakeup".equals(kind) ? "" : row.content();
            List<AttachmentView> atts = attachmentsByMsg.get(row.id());
            views.add(new ChatMessageView(
                    row.id().toString(),
                    row.chatSessionId().toString(),
                    row.role(),
                    safeContent,
                    row.taskId() == null ? null : row.taskId().toString(),
                    ChatModels.formatRfc3339(row.createdAt()),
                    row.failureReason(),
                    row.elapsedMs(),
                    kind,
                    pills,
                    row.wakeupId() == null ? null : row.wakeupId().toString(),
                    atts));
        }
        return views;
    }

    private static List<UUID> readUuidArray(Array sqlArray) throws SQLException {
        if (sqlArray == null) {
            return List.of();
        }
        Object raw = sqlArray.getArray();
        if (!(raw instanceof Object[] items) || items.length == 0) {
            return List.of();
        }
        List<UUID> out = new ArrayList<>(items.length);
        for (Object item : items) {
            if (item instanceof UUID u) {
                out.add(u);
            } else if (item != null) {
                UUID parsed = ReadContext.parseId(item.toString());
                if (parsed != null) {
                    out.add(parsed);
                }
            }
        }
        return List.copyOf(out);
    }
}
