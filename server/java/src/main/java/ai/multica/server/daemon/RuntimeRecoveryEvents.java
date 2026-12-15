package ai.multica.server.daemon;

import ai.multica.server.channels.delivery.ChannelReplyPending;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Recovery notifications run after the transaction creating or settling the task commits. */
@Component
final class RuntimeRecoveryEvents {
    private final JdbcClient jdbc;
    private final RuntimeRedisStores stores;
    private final ApplicationEventPublisher events;
    private final TaskWakeupBroadcaster wakeups;

    RuntimeRecoveryEvents(JdbcClient jdbc, RuntimeRedisStores stores, ApplicationEventPublisher events,
            TaskWakeupBroadcaster wakeups) {
        this.jdbc = jdbc;
        this.stores = stores;
        this.events = events;
        this.wakeups = wakeups;
    }

    void queued(TaskRecord task) {
        if (!"queued".equals(task.status())) return;
        publish("task:queued", task, Map.of());
        stores.bumpClaimVersion(task.runtimeId());
        wakeups.notifyTaskAvailable(task.runtimeId(), task.agentId(), task.id());
    }

    void failed(TaskRecord task, boolean retry) {
        var extra = new LinkedHashMap<String, Object>();
        extra.put("failure_reason", task.failureReason());
        extra.put("retry_pending", retry);
        // The sweep statements set a fixed diagnostic, never a daemon-provided transcript.
        if (!retry && task.error() != null && !task.error().isEmpty()) extra.put("error", task.error());
        publish("task:failed", task, extra);
        if (task.runtimeId() != null) {
            stores.forgetReclaimHint(task.runtimeId(), task.id());
            stores.bumpClaimVersion(task.runtimeId());
            wakeups.notifyTaskTerminal(task.runtimeId(), task.agentId(), task.id());
        }
    }

    void publish(String type, TaskRecord task, Map<String, Object> extra) {
        UUID workspace = jdbc.sql("SELECT workspace_id FROM agent WHERE id=:agent").param("agent", task.agentId())
                .query(UUID.class).optional().orElse(null);
        if (workspace == null) return;
        if (task.chatSessionId() != null && "task:failed".equals(type) && Boolean.FALSE.equals(extra.get("retry_pending"))) {
            events.publishEvent(new ChannelReplyPending(workspace, task.id()));
        }
        TaskAudience audience = TaskAudience.resolve(jdbc, task, workspace);
        if (!audience.allowed()) return;
        var payload = new LinkedHashMap<>(extra);
        payload.put("task_id", task.id().toString());
        payload.put("agent_id", task.agentId().toString());
        payload.put("status", task.status());
        if (task.runtimeId() != null) payload.put("runtime_id", task.runtimeId().toString());
        if (task.issueId() != null) payload.put("issue_id", task.issueId().toString());
        if (task.chatSessionId() != null) payload.put("chat_session_id", task.chatSessionId().toString());
        if (task.docId() != null) payload.put("doc_id", task.docId().toString());
        if (task.triggerCommentId() != null) payload.put("trigger_comment_id", task.triggerCommentId().toString());
        WorkspaceEvent.publish(events, new WorkspaceEvent(type, workspace, "system", null, payload, audience.recipient()));
    }
}
