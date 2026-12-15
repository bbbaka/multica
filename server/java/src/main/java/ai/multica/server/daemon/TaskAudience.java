package ai.multica.server.daemon;

import ai.multica.server.tasks.TaskRecord;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Preserve the private recipient on every daemon task event, including recovery. */
record TaskAudience(boolean allowed, UUID recipient) {
    private static TaskAudience owner(UUID owner) {
        return new TaskAudience(owner != null, owner);
    }

    static TaskAudience resolve(JdbcClient jdbc, TaskRecord task, UUID workspace) {
        if (task.chatSessionId() != null) {
            return TaskAudience.owner(jdbc.sql("""
                    SELECT creator_id FROM chat_session
                    WHERE id=:id AND workspace_id=:workspace AND agent_id=:agent
                    """)
                    .param("id", task.chatSessionId()).param("workspace", workspace).param("agent", task.agentId())
                    .query(UUID.class).optional().orElse(null));
        }
        if (task.docId() != null) {
            return jdbc.sql("SELECT visibility, owner_id FROM doc WHERE id=:id AND workspace_id=:workspace")
                    .param("id", task.docId()).param("workspace", workspace)
                    .query((rs,i) -> "private".equals(rs.getString("visibility"))
                            ? TaskAudience.owner(rs.getObject("owner_id", UUID.class)) : new TaskAudience(true, null))
                    .optional().orElseGet(() -> TaskAudience.owner(task.originatorUserId()));
        }
        return new TaskAudience(true, null);
    }
}
