package ai.multica.server.reads;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Bind the authenticated writer for PostgreSQL wakeup triggers within the current transaction. */
public final class WakeupWrite {
    private WakeupWrite() {}

    /** Issue handoff delivers its own run, so capture skips this agent's issue subscriptions. */
    public static void handedTo(JdbcClient jdbc, UUID agentId) {
        if (agentId != null) jdbc.sql("SELECT set_config('multica.handed_to_agent', ?, true)")
                .param(agentId.toString()).query(String.class).single();
    }

    public static void bind(JdbcClient jdbc, String type, UUID actorId, UUID taskId) {
        jdbc.sql("""
                SELECT set_config('multica.actor_type', ?, true), set_config('multica.actor_id', ?, true),
                       set_config('multica.source_task_id', ?, true)
                """).params(type, actorId == null ? "" : actorId.toString(), taskId == null ? "" : taskId.toString())
                .query((rs, i) -> true).single();
    }
}
