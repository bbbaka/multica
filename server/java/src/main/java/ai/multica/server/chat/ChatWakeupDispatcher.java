package ai.multica.server.chat;

import ai.multica.server.UuidV7;
import ai.multica.server.channels.GitHubSnapshotRefresh;
import ai.multica.server.chat.ChatWakeupService.WakeupRow;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.ChatTaskEnqueueRequest;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.workers.CronJob;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Scheduled chat turns and human retries share the same input ownership and queue transaction. */
@Component
public final class ChatWakeupDispatcher {
    private static final Logger LOG = LoggerFactory.getLogger(ChatWakeupDispatcher.class);
    private static final SqlcQueries WAKEUPS = SqlcQueries.load("chat_wakeup.sql");
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final SqlcQueries CHANNEL = SqlcQueries.load("channel.sql");
    private static final RowMapper<WakeupRow> ROW = (rs, i) -> ChatWakeupService.mapWakeupRow(rs, false, false);
    private static final String FORBIDDEN = "the person who asked can no longer run this agent";
    private static final String HIDDEN =
            "what this wakeup watched moved to a private project the person who asked, or the agent's owner, cannot see";
    private static final String UNAVAILABLE = "the agent could not run: it is archived or has no runtime";
    private static final String CANNOT_RETRY = "only a wakeup whose report failed can be retried";
    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ChatAccessSupport access;
    private final ChatWakeupConditions conditions;
    private final GitHubSnapshotRefresh refresh;
    private final TaskQueueService tasks;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;

    ChatWakeupDispatcher(JdbcClient jdbc, TransactionTemplate transactions, ChatAccessSupport access,
            ChatWakeupConditions conditions, GitHubSnapshotRefresh refresh, TaskQueueService tasks,
            ApplicationEventPublisher events, ObjectMapper json) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.access = access;
        this.conditions = conditions;
        this.refresh = refresh;
        this.tasks = tasks;
        this.events = events;
        this.json = json;
    }

    @Bean
    CronJob chatWakeupJob() {
        return CronJob.global("chat_wakeup_dispatch", Duration.ofSeconds(30), Duration.ZERO,
                CronJob.Policy.seconds(45, 60, 10), run -> {
                    for (UUID id : jdbc.sql(WAKEUPS.statement("ListDueChatWakeupIDs"))
                            .param("row_limit", 100).query(UUID.class).list()) {
                        if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                        try {
                            process(id);
                        } catch (RuntimeException e) {
                            LOG.warn("Unable to dispatch chat wakeup {} ({})", id, e.getClass().getSimpleName());
                            // A failure in one condition must not starve unrelated conversations.
                            jdbc.sql(WAKEUPS.statement("DeferChatWakeup")).param("id", id)
                                    .param("last_error", "The wakeup could not be evaluated. Retrying shortly.")
                                    .param("next_eval_at", Timestamp.from(Instant.now().plusSeconds(60))).update();
                        }
                    }
                    return CronJob.Result.rows(0);
                });
    }

    WakeupRow registered(WakeupRow row, UUID owner) {
        if (!"condition".equals(row.kind())) return row;
        JsonNode condition = conditions.parse(row.conditionJson());
        if (!conditions.visible(row.workspaceId(), row.requesterId(), owner, condition)) {
            throw ChatApiException.of(400,
                    "this is in a private project that the person who asked, or this agent's owner, cannot see");
        }
        if ("pull_request".equals(condition.path("type").asText())
                && "checks_finished".equals(condition.path("event").asText())) {
            var initial = conditions.evaluate(row.workspaceId(), condition);
            evaluateLater(row, initial.fingerprint(), row.nextEvalAt().toInstant(), null);
            refresh.onChatWakeup(row.workspaceId(), condition);
            return read(row.id(), false);
        }
        return row;
    }

    public boolean checkClaim(TaskRecord task, UUID workspaceId) {
        if (task.chatSessionId() == null) return true;
        record Input(UUID session, UUID wakeup) {}
        UUID input = task.chatInputTaskId() == null ? task.id() : task.chatInputTaskId();
        Input msg = jdbc.sql(WAKEUPS.statement("GetChatWakeupInputForTask", "input")).param("input", input)
                .query((rs, i) -> new Input(rs.getObject("chat_session_id", UUID.class), rs.getObject("wakeup_id", UUID.class)))
                .optional().orElse(null);
        if (msg == null) return true;
        if (msg.wakeup() == null || !task.chatSessionId().equals(msg.session())) return false;
        var w = read(msg.wakeup(), false);
        if (w == null || !w.workspaceId().equals(workspaceId) || !w.agentId().equals(task.agentId())
                || !w.chatSessionId().equals(msg.session())) return false;
        var agent = access.loadAgentInWorkspace(workspaceId, w.agentId());
        return access.memberMayInvokeAgent(workspaceId, w.requesterId(), agent)
                && conditions.visible(workspaceId, w.requesterId(), agent.ownerId(), conditions.parse(w.conditionJson()));
    }

    private WakeupRow read(UUID id, boolean lock) {
        return jdbc.sql(WAKEUPS.statement(lock ? "LockChatWakeup" : "GetChatWakeup", "id"))
                .param("id", id).query(ROW).optional().orElse(null);
    }

    private String lastStatus(WakeupRow row) {
        if (row.lastTaskId() == null) return null;
        return jdbc.sql(WAKEUPS.statement("GetChatWakeupTaskStatus"))
                .param("chat_session_id", row.chatSessionId()).param("task_id", row.lastTaskId())
                .query(String.class).optional().orElse(null);
    }

    private void evaluateLater(WakeupRow row, String state, Instant next, String error) {
        jdbc.sql(WAKEUPS.statement("SetChatWakeupEvaluation"))
                .param("id", row.id()).param("condition_state", state).param("last_error", error, Types.VARCHAR)
                .param("next_eval_at", Timestamp.from(next)).update();
    }

    private record Decision(WakeupRow row, String reason, Map<String, Object> observed, boolean retry) {}

    void process(UUID id) {
        var decision = transactions.execute(tx -> decide(read(id, true), Instant.now()));
        if (decision != null) fire(decision);
    }

    private Decision decide(WakeupRow w, Instant now) {
        if (w == null || !"active".equals(w.status()) || w.nextEvalAt().toInstant().isAfter(now)) return null;
        if ("at".equals(w.kind())) return new Decision(w, "time", Map.of(), false);
        JsonNode condition = conditions.parse(w.conditionJson());
        if ("condition".equals(w.kind())) {
            var agent = access.loadAgentInWorkspace(w.workspaceId(), w.agentId());
            if (!conditions.visible(w.workspaceId(), w.requesterId(), agent.ownerId(), condition)) {
                end(w, "failed", "access_lost", HIDDEN);
                return null;
            }
        } else {
            String status = lastStatus(w);
            if (status != null && !ChatWakeupConditions.terminal(status)) {
                evaluateLater(w, w.conditionState(), now.plusSeconds(60), w.lastError());
                return null;
            }
        }
        if (!now.isBefore(w.expiresAt().toInstant())) return new Decision(w, "expired", Map.of(), false);
        if ("check".equals(w.kind())) return new Decision(w, "check", Map.of(), false);
        var result = conditions.evaluate(w.workspaceId(), condition);
        boolean changed = result.met() && !result.fingerprint().equals(w.conditionState());
        evaluateLater(w, changed ? w.conditionState() : result.fingerprint(), next(w, now, 30), result.pending());
        return changed ? new Decision(read(w.id(), false), "condition", result.data(), false) : null;
    }

    private static Instant next(WakeupRow w, Instant now, long seconds) {
        Instant next = now.plusSeconds(seconds);
        return next.isAfter(w.expiresAt().toInstant()) ? w.expiresAt().toInstant() : next;
    }

    WakeupRow retry(UUID session, UUID id) {
        var row = read(id, false);
        if (row == null || !session.equals(row.chatSessionId())) throw ChatApiException.of(404, "chat wakeup not found");
        if (!Set.of("fired", "expired").contains(row.status()) || row.lastTaskId() == null) {
            throw ChatApiException.of(400, CANNOT_RETRY);
        }
        String reason = "expired".equals(row.status()) ? "expired" : "at".equals(row.kind()) ? "time" : row.kind();
        return fire(new Decision(row, reason, Map.of(), true));
    }

    private record Session(UUID owner, UUID agent, String status) {}

    private WakeupRow fire(Decision d) {
        WakeupRow snapshot = d.row();
        return transactions.execute(tx -> {
            WakeupRow w = read(snapshot.id(), true);
            if (w == null) {
                if (d.retry()) throw ChatApiException.of(404, "chat wakeup not found");
                return null;
            }
            // A reschedule, cancellation or another dispatcher may have won during evaluation.
            if (!snapshot.updatedAt().equals(w.updatedAt()) || (!d.retry() && !"active".equals(w.status()))) return w;
            if (d.retry()) {
                String status = lastStatus(w);
                if (status != null && !Set.of("failed", "cancelled").contains(status)) {
                    throw ChatApiException.of(400, CANNOT_RETRY);
                }
            }
            Session session = jdbc.sql(CHAT.statement("LockChatSessionForEnqueue", "id")).param("id", w.chatSessionId())
                    .query((rs, i) -> new Session(rs.getObject("creator_id", UUID.class),
                            rs.getObject("agent_id", UUID.class), rs.getString("status"))).optional().orElse(null);
            if (session == null) {
                if (d.retry()) throw ChatApiException.of(404, "chat session not found");
                jdbc.sql(WAKEUPS.statement("DeleteChatWakeup", "id")).param("id", w.id()).update();
                return null;
            }
            if (!"active".equals(session.status())) {
                if (d.retry()) throw ChatApiException.of(400, "this conversation is archived");
                return end(w, "cancelled", "session_archived", null);
            }
            // Keep the session -> agent -> channel binding -> context generation lock order.
            if (!w.agentId().equals(session.agent()) || jdbc.sql("""
                    SELECT id FROM agent WHERE id=? AND workspace_id=? AND runtime_id IS NOT NULL
                      AND archived_at IS NULL FOR UPDATE
                    """).params(w.agentId(), w.workspaceId()).query(UUID.class).optional().isEmpty()) {
                return refuse(d, "dispatch_failed", UNAVAILABLE);
            }
            var agent = access.loadAgentInWorkspace(w.workspaceId(), w.agentId());
            if (!access.memberMayInvokeAgent(w.workspaceId(), w.requesterId(), agent)) {
                return refuse(d, "permission_revoked", FORBIDDEN);
            }
            JsonNode condition = conditions.parse(w.conditionJson());
            if (!conditions.visible(w.workspaceId(), w.requesterId(), agent.ownerId(), condition)) {
                return refuse(d, "access_lost", HIDDEN);
            }
            String source = w.sourceMessageId() == null ? null : jdbc.sql("""
                    SELECT content FROM chat_message WHERE id=? AND chat_session_id=?
                    """).params(w.sourceMessageId(), w.chatSessionId()).query(String.class).optional().orElse(null);
            String content = ChatWakeupInput.build(w, d.reason(), d.retry(), condition, d.observed(), source, json);
            UUID task = enqueue(w, content);
            WakeupRow result = record(d, task);
            changed(result, session.owner(), task);
            return result;
        });
    }

    private UUID enqueue(WakeupRow w, String content) {
        UUID session = w.chatSessionId();
        Long revision = jdbc.sql(CHANNEL.statement("LockChannelChatSessionBindingForContext", "id"))
                .param("id", session).query((rs, i) -> rs.getLong("context_revision")).optional().orElse(null);
        boolean fresh = revision != null && jdbc.sql(CHANNEL.statement("LockChannelChatContextGenerationByRevision"))
                .param("chat_session_id", session).param("revision", revision)
                .query((rs, i) -> rs.getBoolean("pending_fresh")).single();
        var task = tasks.enqueueChatWakeup(new ChatTaskEnqueueRequest(w.workspaceId(), session, w.agentId(),
                w.requesterId(), 2, fresh, false, null, revision, null));
        boolean deliver = w.sourceTaskId() != null && jdbc.sql(CHANNEL.statement("CopyChannelTaskDelivery"))
                .param("child_task_id", task.id()).param("parent_task_id", w.sourceTaskId()).update() > 0;
        jdbc.sql(CHAT.statement("SetChatTaskInputOwnerSelf", "id")).param("id", task.id())
                .query((rs, i) -> true).single();
        jdbc.sql("""
                INSERT INTO chat_message (id, chat_session_id, role, content, task_id, message_kind, wakeup_id,
                                          channel_ingested, channel_context_revision)
                VALUES (:id, :session, 'user', :content, :task, 'wakeup', :wakeup, :channel, :revision)
                """).param("id", UuidV7.next()).param("session", session).param("content", content)
                .param("task", task.id()).param("wakeup", w.id()).param("channel", deliver)
                .param("revision", revision, Types.BIGINT).update();
        if (fresh) {
            for (String name : List.of("ClearChannelChatContextPendingFresh", "ClearChannelChatSessionPendingFreshForRevision")) {
                jdbc.sql(CHANNEL.statement(name)).param("chat_session_id", session).param("revision", revision).update();
            }
        }
        jdbc.sql(CHAT.statement("TouchChatSession", "id")).param("id", session).update();
        return task.id();
    }

    private WakeupRow record(Decision d, UUID task) {
        WakeupRow w = d.row();
        if (d.retry()) {
            return jdbc.sql(WAKEUPS.statement("RecordChatWakeupRetry")).param("id", w.id())
                    .param("task_id", task).query(ROW).single();
        }
        boolean check = "check".equals(d.reason());
        Instant now = Instant.now();
        String status = check ? "" : "expired".equals(d.reason()) ? "expired" : "fired";
        return jdbc.sql(WAKEUPS.statement("RecordChatWakeupFire")).param("id", w.id()).param("task_id", task)
                .param("end_status", status).param("end_reason", check ? "" : d.reason())
                .param("next_eval_at", Timestamp.from(check ? next(w, now, w.intervalSeconds()) : now))
                .query(ROW).single();
    }

    private WakeupRow refuse(Decision d, String reason, String error) {
        if (d.retry()) throw ChatApiException.of(400, error);
        return end(d.row(), "failed", reason, error);
    }

    private WakeupRow end(WakeupRow w, String status, String reason, String error) {
        var row = jdbc.sql(WAKEUPS.statement("EndChatWakeup")).param("id", w.id()).param("status", status)
                .param("end_reason", reason).param("last_error", error, Types.VARCHAR).query(ROW).single();
        jdbc.sql("SELECT creator_id FROM chat_session WHERE id=? AND workspace_id=?")
                .params(row.chatSessionId(), row.workspaceId()).query(UUID.class).optional()
                .ifPresent(owner -> changed(row, owner, null));
        return row;
    }

    void changed(WakeupRow row, UUID owner, UUID task) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("chat_session_id", row.chatSessionId().toString());
        payload.put("wakeup_id", row.id().toString());
        payload.put("status", row.status());
        if (task != null) payload.put("task_id", task.toString());
        WorkspaceEvent.publish(events,
                new WorkspaceEvent("chat:wakeup_changed", row.workspaceId(), "system", null, payload, owner));
    }
}
