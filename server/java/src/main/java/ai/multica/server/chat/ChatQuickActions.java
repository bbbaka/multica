package ai.multica.server.chat;

import ai.multica.server.chat.ChatModels.QuickActionPillView;
import ai.multica.server.chat.ChatQuickActionText.Message;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.event.TransactionalEventListener;

@Service
public final class ChatQuickActions {
    private static final Logger LOG = LoggerFactory.getLogger(ChatQuickActions.class);
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final String TARGET = CHAT.statement("GetChatMessageByTaskAssistant", "task");
    private static final String UPDATE = CHAT.statement("SetChatMessageQuickActionsByTask", "task", "actions");
    private static final String HISTORY = CHAT.statement("ListChatMessagesPage", "session", "limit");
    private static final String LATEST = CHAT.statement("GetLatestAssistantChatMessageForSession", "session");
    private static final String ACTIVE = CHAT.statement("HasActiveChatTaskForSession", "session");
    private static final String BUSY = "still working — try refreshing in a moment";
    private final Set<UUID> inFlight = ConcurrentHashMap.newKeySet();
    private final Semaphore capacity = new Semaphore(16);
    private final ChatQuickActionClient client;
    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;

    ChatQuickActions(ChatQuickActionClient client, JdbcClient jdbc, ApplicationEventPublisher events, ObjectMapper json) {
        this.client = client;
        this.jdbc = jdbc;
        this.events = events;
        this.json = json;
    }

    public boolean eligible(TaskRecord task, String content, boolean channelOrigin) {
        // Legacy tasks have no input owner. Go checks channel provenance only for owned inputs.
        return client.enabled() && task.chatSessionId() != null && content != null && !content.isBlank()
                && (task.chatInputTaskId() == null || !channelOrigin);
    }

    private record Turn(UUID workspace, UUID session, UUID owner, UUID task, UUID inputOwner) {}

    public void scheduleAfterReply(UUID workspace, UUID owner, TaskRecord task) {
        events.publishEvent(new Turn(workspace, task.chatSessionId(), owner, task.id(),
                task.chatInputTaskId() == null ? task.id() : task.chatInputTaskId()));
    }

    @TransactionalEventListener(fallbackExecution = true)
    void onReply(Turn turn) {
        start(turn, false);
    }

    UUID refresh(UUID workspace, UUID session, UUID owner, UUID expected) {
        if (!client.enabled()) {
            throw ChatApiException.withCode(403, "suggestions_not_available",
                    "suggestions are not available on this deployment");
        }
        Target latest = jdbc.sql(LATEST).param("session", session).query(ChatQuickActions::target).optional().orElse(null);
        if (latest == null || !"message".equals(latest.message().kind()) || latest.message().task() == null) {
            throw ChatApiException.of(409, "no assistant reply to refresh yet");
        }
        if (!expected.equals(latest.id())) throw ChatApiException.of(409, "a newer reply arrived — refresh it instead");
        if (inFlight.contains(session) || jdbc.sql(ACTIVE).param("session", session).query(Boolean.class).single()) {
            throw ChatApiException.of(409, BUSY);
        }
        UUID task = latest.message().task();
        UUID inputOwner = jdbc.sql("""
                SELECT COALESCE(chat_input_task_id,id) FROM agent_task_queue WHERE id=? AND chat_session_id=?
                """).params(task, session).query(UUID.class).optional()
                .orElseThrow(() -> ChatApiException.of(500, "failed to regenerate quick actions"));
        start(new Turn(workspace, session, owner, task, inputOwner), true);
        return latest.id();
    }

    private void start(Turn turn, boolean refresh) {
        if (!inFlight.add(turn.session())) {
            if (refresh) throw ChatApiException.of(409, BUSY);
            resolve(turn, List.of(), false);
            return;
        }
        if (!capacity.tryAcquire()) {
            inFlight.remove(turn.session());
            resolve(turn, List.of(), false);
            return;
        }
        Thread.ofVirtual().name("chat-quick-actions").start(() -> {
            try {
                generate(turn, refresh);
            } catch (RuntimeException failure) {
                LOG.warn("Could not resolve chat suggestions for task {} ({})",
                        turn.task(), failure.getClass().getSimpleName());
            } finally {
                capacity.release();
                inFlight.remove(turn.session());
            }
        });
    }

    private record Target(UUID id, UUID session, OffsetDateTime created, Message message) {}

    private static Message message(ResultSet rs, int row) throws SQLException {
        return new Message(rs.getObject("task_id", UUID.class), rs.getString("role"), rs.getString("message_kind"),
                rs.getString("content"), rs.getString("quick_actions"));
    }

    private static Target target(ResultSet rs, int row) throws SQLException {
        return new Target(rs.getObject("id", UUID.class), rs.getObject("chat_session_id", UUID.class),
                rs.getObject("created_at", OffsetDateTime.class), message(rs, row));
    }

    private Target current(Turn turn) {
        return jdbc.sql(TARGET).param("task", turn.task()).query(ChatQuickActions::target)
                .optional().filter(item -> item.session().equals(turn.session())).orElse(null);
    }

    private void generate(Turn turn, boolean refresh) {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        Target target = current(turn);
        if (target == null) return;
        if (!"message".equals(target.message().kind()) || target.message().content().isBlank()) {
            resolve(turn, List.of(), false);
            return;
        }
        var page = jdbc.sql(HISTORY).param("session", turn.session()).param("limit", 12)
                .param("before_created_at", target.created(), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("before_id", target.id(), Types.OTHER).query(ChatQuickActions::message).list();
        String prompt = ChatQuickActionText.prompt(page, target.message(), turn.inputOwner());
        String raw;
        try {
            raw = client.generate(prompt, deadline);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return;
        } catch (IOException | RuntimeException failure) {
            resolve(turn, List.of(), refresh);
            return;
        }
        resolve(turn, ChatQuickActionText.parse(raw), false);
    }

    private void resolve(Turn turn, List<QuickActionPillView> actions, boolean failed) {
        // An empty response or a failed refresh resolves the pending indicator without erasing prior actions.
        Target saved;
        if (actions.isEmpty()) {
            saved = current(turn);
        } else {
            try {
                saved = jdbc.sql(UPDATE).param("task", turn.task())
                        .param("actions", json.writeValueAsString(actions), Types.OTHER)
                        .query(ChatQuickActions::target).optional().orElse(null);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException("Could not encode chat suggestions", e);
            }
        }
        if (saved == null || !turn.session().equals(saved.session())) return;
        var payload = new LinkedHashMap<String, Object>();
        payload.put("chat_session_id", turn.session().toString());
        payload.put("task_id", turn.task().toString());
        payload.put("message_id", saved.id().toString());
        payload.put("quick_actions", storedActions(saved.message()));
        if (failed) payload.put("failed", true);
        events.publishEvent(new WorkspaceEvent("chat:quick_actions", turn.workspace(), "system", null,
                payload, turn.owner()));
    }

    private List<QuickActionPillView> storedActions(Message row) {
        if (row.previous() == null) return List.of();
        try {
            var stored = json.readValue(row.previous(), new TypeReference<List<QuickActionPillView>>() {});
            return stored == null ? List.of() : stored;
        } catch (JsonProcessingException malformed) {
            return List.of();
        }
    }
}
