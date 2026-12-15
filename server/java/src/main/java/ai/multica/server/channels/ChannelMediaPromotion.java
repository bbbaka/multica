package ai.multica.server.channels;

import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import java.util.LinkedHashMap;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Runs after media binding has committed. The deadline sweeper may already have won the update. */
@Component
final class ChannelMediaPromotion {
    private static final String PROMOTE_CHAT = SqlcQueries.load("chat.sql").statement("PromoteChannelChatTasksIfMediaReady");
    private static final String PROMOTE_ISSUE = SqlcQueries.load("agent.sql").statement("PromoteDeferredChannelIssueTask", "id");
    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;
    private final TaskWakeupBroadcaster wakeups;

    ChannelMediaPromotion(JdbcClient jdbc, ApplicationEventPublisher events, TaskWakeupBroadcaster wakeups) {
        this.jdbc = jdbc;
        this.events = events;
        this.wakeups = wakeups;
    }

    void ready(UUID workspace, ChannelRouter.Outcome result) {
        if (result.issueTask() != null && jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM chat_message m
                  JOIN chat_session s ON s.id=m.chat_session_id AND s.workspace_id=?
                  WHERE m.id=? AND s.id=? AND m.channel_media_pending_until IS NULL)
                """).params(workspace, result.message(), result.session()).query(Boolean.class).single()) {
            jdbc.sql(PROMOTE_ISSUE).param("id", result.issueTask())
                    .query((rs, i) -> TaskRecord.fromResultSet(rs)).optional().ifPresent(task -> queued(workspace, task));
        }
        jdbc.sql(PROMOTE_CHAT).param("chat_session_id", result.session())
                .query((rs, i) -> TaskRecord.fromResultSet(rs)).list().forEach(task -> queued(workspace, task));
    }

    private void queued(UUID workspace, TaskRecord task) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("task_id", task.id().toString());
        payload.put("agent_id", task.agentId().toString());
        payload.put("status", task.status());
        payload.put("issue_id", task.issueId() == null ? "" : task.issueId().toString());
        if (task.chatSessionId() != null) payload.put("chat_session_id", task.chatSessionId().toString());
        WorkspaceEvent.publish(events, new WorkspaceEvent("task:queued", workspace, "system", null, payload, null));
        Runnable wake = () -> wakeups.notifyTaskAvailable(task.runtimeId(), task.agentId(), task.id());
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            wake.run();
        } else {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { wake.run(); }
            });
        }
    }
}
