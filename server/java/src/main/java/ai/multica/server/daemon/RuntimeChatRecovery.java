package ai.multica.server.daemon;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.TaskAttribution;
import ai.multica.server.tasks.TaskRecord;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** The daemon acknowledgement and sweeper must compete for the same marker inside the settlement transaction. */
@Component
final class RuntimeChatRecovery {
    private static final SqlcQueries AGENT = SqlcQueries.load("agent.sql");
    private static final SqlcQueries WAKEUPS = SqlcQueries.load("chat_wakeup.sql");
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final SqlcQueries SUPPLEMENT = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries CANCEL = SqlcQueries.load("chat_cancel.sql");
    private static final SqlcQueries ATTACHMENT = SqlcQueries.load("attachment.sql");
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final RuntimeRecoveryEvents events;

    RuntimeChatRecovery(JdbcClient jdbc, PlatformTransactionManager manager, RuntimeRecoveryEvents events) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.events = events;
    }

    void finalizeDeferred() {
        List<UUID> ids = jdbc.sql(AGENT.statement("ListChatFinalizeDeferredExpired"))
                .param("grace_secs", 60.0).param("max_per_tick", 100)
                .query((rs, i) -> rs.getObject("id", UUID.class)).list();
        for (UUID id : ids) RuntimeWorkers.stage("chat cancellation", () -> finalizeTask(id));
    }

    void finalizeTask(UUID id) {
        List<TaskRecord> queued = tx.execute(status -> {
            // Session deletion locks the session before its tasks. Draft restores have no FK.
            UUID session = jdbc.sql(CHAT.statement("LockChatSessionForTask", "id")).param("id", id)
                    .query(UUID.class).optional().orElse(null);
            TaskRecord task = jdbc.sql(AGENT.statement("ClaimChatFinalizeDeferred", "id")).param("id", id)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
            if (session == null || task == null || !session.equals(task.chatSessionId())) return List.of();
            List<TaskRecord> requeued = requeueSupplements(task);
            if (jdbc.sql(SUPPLEMENT.statement("HasChatTaskAssistantOutcome", "id")).param("id", id)
                    .query(Boolean.class).single()) return requeued;
            UUID input = task.chatInputTaskId() == null ? id : task.chatInputTaskId();
            boolean transcript = jdbc.sql(CANCEL.statement("HasTaskMessages", "id")).param("id", id)
                    .query(Boolean.class).single();
            boolean ingested = jdbc.sql(CHAT.statement("TaskHasChannelIngestedMessages", "id")).param("id", input)
                    .query(Boolean.class).single();
            boolean wakeup = jdbc.sql(WAKEUPS.statement("GetChatWakeupInputForTask", "input")).param("input", input)
                    .query((rs, i) -> task.chatSessionId().equals(rs.getObject("chat_session_id", UUID.class)))
                    .optional().orElse(false);
            if (transcript || ingested || wakeup) {
                stopped(task);
            } else if (!jdbc.sql("SELECT context->>'wakeup_id' IS NOT NULL FROM agent_task_queue WHERE id = ?")
                    .param(id).query(Boolean.class).single()) {
                restore(task, input);
            }
            return requeued;
        });
        queued.forEach(events::queued);
    }

    private void restore(TaskRecord task, UUID input) {
        // A wakeup or another session's message cannot be restored into the user's draft.
        if (!jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM chat_message
                WHERE task_id = ? AND chat_session_id = ? AND role = 'user'
                  AND message_kind NOT IN ('wakeup','onboarding_kickoff'))
                """).params(input, task.chatSessionId()).query(Boolean.class).single()) return;
        List<UUID> attachments = jdbc.sql(ATTACHMENT.statement("DetachAttachmentsFromUserChatMessageByTask", "id"))
                .param("id", input).query((rs, i) -> rs.getObject("id", UUID.class)).list();
        jdbc.sql(CHAT.statement("ReleaseOnboardingKickoffFromTask", "id")).param("id", input).update();
        record Deleted(UUID id, UUID session, String content) {}
        Deleted deleted = jdbc.sql(CHAT.statement("DeleteUserChatMessageByTask", "id")).param("id", input)
                .query((rs, i) -> new Deleted(rs.getObject("id", UUID.class),
                        rs.getObject("chat_session_id", UUID.class), rs.getString("content"))).optional().orElse(null);
        if (deleted == null || !task.chatSessionId().equals(deleted.session())) {
            throw new IllegalStateException("Cancelled chat input changed during restore");
        }
        jdbc.sql(CHAT.statement("CreateChatDraftRestore", "id", "session", "task", "content", "attachments"))
                .param("id", deleted.id()).param("session", deleted.session()).param("task", task.id())
                .param("content", deleted.content()).param("attachments", new SqlArrayValue("uuid", attachments.toArray()))
                .query((rs, i) -> rs.getObject("id", UUID.class)).single();
        events.publish("chat:cancel_finalized", task, Map.of("outcome", "restored", "message_id", deleted.id().toString()));
    }

    private void stopped(TaskRecord task) {
        Long elapsed = task.createdAt() == null || task.completedAt() == null ? null :
                Math.max(0L, Duration.between(task.createdAt(), task.completedAt()).toMillis());
        UUID message = UuidV7.next();
        var created = jdbc.sql(CHAT.statement("CreateChatMessage", "session", "role", "content"))
                .param("id", message).param("session", task.chatSessionId()).param("role", "assistant")
                .param("content", "Stopped.").param("task_id", task.id())
                .param("failure_reason", task.failureReason(), Types.VARCHAR).param("elapsed_ms", elapsed, Types.BIGINT)
                .param("message_kind", "message").param("quick_actions", "[]", Types.OTHER)
                .param("channel_media_pending_secs", null, Types.DOUBLE).param("channel_ingested", false)
                .param("channel_context_revision", task.channelContextRevision(), Types.BIGINT)
                .param("wakeup_id", null, Types.OTHER)
                .query((rs, i) -> rs.getTimestamp("created_at")).single();
        jdbc.sql(CHAT.statement("ReanchorNextQueuedDirectChatInput", "session"))
                .param("session", task.chatSessionId()).param("assistant_created_at", created).update();
        var payload = new LinkedHashMap<String, Object>();
        payload.put("outcome", "stopped");
        payload.put("message_id", message.toString());
        payload.put("content", "Stopped.");
        payload.put("message_kind", "message");
        payload.put("created_at", created.toInstant().toString());
        if (elapsed != null) payload.put("elapsed_ms", elapsed);
        events.publish("chat:cancel_finalized", task, payload);
    }

    List<TaskRecord> requeueSupplements(TaskRecord task) {
        if (task.chatSessionId() == null) return List.of();
        record Pending(UUID message, UUID author) {}
        var pending = jdbc.sql(SUPPLEMENT.statement("LockUndeliveredChatTaskSupplements")).param("task_id", task.id())
                .query((rs, i) -> new Pending(rs.getObject("message_id", UUID.class), rs.getObject("author_id", UUID.class)))
                .list();
        List<TaskRecord> queued = new ArrayList<>();
        for (Pending item : pending) {
            UUID next = jdbc.sql(CHAT.statement("CreateChatTask"))
                    .param("id", UuidV7.next()).param("agent_id", task.agentId()).param("runtime_id", task.runtimeId())
                    .param("priority", 3).param("chat_session_id", task.chatSessionId())
                    .param("initiator_user_id", item.author()).param("originator_user_id", item.author())
                    .param("accountable_user_id", item.author()).param("force_fresh_session", false)
                    .param("runtime_mcp_overlay", task.runtimeMcpOverlay(), Types.OTHER)
                    .param("runtime_connected_apps", task.runtimeConnectedApps(), Types.OTHER)
                    .param("originator_source", "direct_human").param("trigger_evidence_kind", TaskAttribution.EVIDENCE_CHAT_SESSION)
                    .param("trigger_evidence_ref_id", task.chatSessionId())
                    .param("fire_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("channel_context_revision", null, Types.BIGINT)
                    .param("context", "{\"chat_input_actor_type\":\"member\"}", Types.OTHER)
                    .query((rs, i) -> rs.getObject("id", UUID.class)).single();
            queued.add(jdbc.sql(CHAT.statement("SetChatTaskInputOwnerSelf", "id")).param("id", next)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs)).single());
            jdbc.sql(SUPPLEMENT.statement("RequeueChatTaskSupplement")).param("message_id", item.message())
                    .param("next_task_id", next).update();
        }
        return queued;
    }
}
