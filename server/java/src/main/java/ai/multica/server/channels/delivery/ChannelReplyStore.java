package ai.multica.server.channels.delivery;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.redact.Redact;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
final class ChannelReplyStore {
    private static final SqlcQueries CHANNEL = SqlcQueries.load("channel.sql");
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final String FRAGMENTS = SqlcQueries.load("task_message.sql").statement("ListTaskReplyFragments", "task");
    private static final int LEASE_SECONDS = 30;
    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;

    ChannelReplyStore(JdbcClient jdbc, TransactionTemplate transactions) {
        this.jdbc = jdbc;
        this.transactions = transactions;
    }

    record Target(UUID workspace, UUID session, UUID task, UUID turn, int depth, String status, String routeChat,
                  UUID installation, UUID binding, long route, String platform, String chat, boolean group,
                  UUID message, String content) {
        @Override public String toString() { return platform + "/" + task; }
    }

    record Lease(Target target, UUID token, String state, String previous, int sent) {}
    record Attachment(UUID id, String filename, String contentType) {}
    private record Turn(UUID id, int depth) {}

    Optional<Target> resolve(UUID workspace, UUID task) {
        // Only the task's frozen delivery can select a destination. Never trust a client or event payload.
        var route = jdbc.sql("""
                SELECT i.workspace_id, s.id AS session_id, t.status, d.installation_id, d.binding_id, d.route_revision,
                       d.channel_type, d.channel_chat_id AS route_chat,
                       COALESCE(NULLIF(d.config->>'chat_id',''), NULLIF(d.config->>'channel_id',''),
                           d.channel_chat_id) AS channel_chat_id, d.chat_type, m.id AS message_id, m.content
                FROM channel_task_delivery d
                JOIN agent_task_queue t ON t.id=d.task_id
                JOIN channel_chat_session_binding b ON b.id=d.binding_id AND b.chat_session_id=t.chat_session_id
                    AND b.installation_id=d.installation_id AND b.route_revision=d.route_revision
                    AND b.channel_chat_id=d.channel_chat_id AND b.channel_type=d.channel_type
                JOIN channel_installation i ON i.id=d.installation_id AND i.channel_type=d.channel_type
                    AND i.agent_id=t.agent_id AND i.status='active'
                JOIN chat_session s ON s.id=t.chat_session_id AND s.workspace_id=i.workspace_id AND s.agent_id=t.agent_id
                JOIN agent a ON a.id=t.agent_id AND a.workspace_id=i.workspace_id AND a.archived_at IS NULL
                JOIN workspace w ON w.id=i.workspace_id
                LEFT JOIN LATERAL (
                    SELECT id,content FROM chat_message WHERE chat_session_id=s.id AND task_id=t.id AND role='assistant'
                    ORDER BY created_at DESC, id DESC LIMIT 1
                ) m ON t.status='completed'
                WHERE d.task_id=:task AND (:workspace::uuid IS NULL OR w.id=:workspace)
                  AND NOT EXISTS (SELECT 1 FROM agent_task_queue child WHERE child.retry_of_task_id=t.id)
                """).param("task", task).param("workspace", workspace).query((rs, row) ->
                new Target(rs.getObject("workspace_id", UUID.class), rs.getObject("session_id", UUID.class), task,
                        null, 0, rs.getString("status"), rs.getString("route_chat"), rs.getObject("installation_id", UUID.class),
                        rs.getObject("binding_id", UUID.class), rs.getLong("route_revision"), rs.getString("channel_type"),
                        rs.getString("channel_chat_id"), "group".equals(rs.getString("chat_type")),
                        rs.getObject("message_id", UUID.class), rs.getString("content"))).optional();
        if (route.isEmpty()) return Optional.empty();
        Turn turn = jdbc.sql(CHANNEL.statement("GetChannelReplyTurn", "task")).param("task", task)
                .query((rs, row) -> new Turn(rs.getObject("turn_id", UUID.class), rs.getInt("attempt_depth"))).single();
        if (turn.id() == null) return Optional.empty();
        return route.map(r -> new Target(r.workspace(), r.session(), task, turn.id(), turn.depth(), r.status(), r.routeChat(),
                r.installation(), r.binding(), r.route(), r.platform(), r.chat(), r.group(), r.message(), r.content()));
    }

    String partialText(Target target) {
        record Fragment(boolean text, String body) {}
        var items = jdbc.sql(FRAGMENTS).param("task", target.task())
                .query((rs, i) -> new Fragment("text".equals(rs.getString("type")), rs.getString("content"))).list();
        boolean breakBefore = false;
        StringBuilder result = new StringBuilder();
        for (Fragment item : items) {
            if (!item.text()) {
                breakBefore = true;
                continue;
            }
            if (item.body().isEmpty()) continue;
            if (breakBefore && !result.isEmpty() && result.charAt(result.length() - 1) != '\n'
                    && !item.body().startsWith("\n")) result.append("\n\n");
            result.append(item.body());
            if (result.length() >= 3500) break;
            breakBefore = false;
        }
        return Redact.text(result.toString());
    }

    List<Attachment> attachments(Target target) {
        if (target.message() == null) return List.of();
        // The position is persisted as chunks_sent. Timestamps can tie when files are bound together.
        return jdbc.sql("""
                SELECT id,filename,content_type FROM attachment
                WHERE chat_message_id=:message AND workspace_id=:workspace ORDER BY created_at, id
                """)
                .param("message", target.message()).param("workspace", target.workspace())
                .query((rs, i) -> new Attachment(rs.getObject("id", UUID.class), rs.getString("filename"),
                        rs.getString("content_type"))).list();
    }

    void reserve(Target t) {
        if (!Set.of("completed", "failed", "cancelled").contains(t.status())) return;
        // Keep an active streaming lease intact. Its current send can still return a placeholder
        // that the terminal worker must edit. A later retry takes over its parent's turn.
        jdbc.sql("""
                INSERT INTO channel_reply_delivery AS r (turn_id,task_id,attempt_depth,binding_id,installation_id,
                    channel_type,chat_id,phase,send_state)
                VALUES (?,?,?,?,?,?,?,'terminal','none')
                ON CONFLICT (turn_id) DO UPDATE
                SET task_id=excluded.task_id, attempt_depth=excluded.attempt_depth, phase='terminal', updated_at=now()
                WHERE r.phase <> 'settled' AND r.binding_id=excluded.binding_id
                  AND r.installation_id=excluded.installation_id AND r.attempt_depth <= excluded.attempt_depth
                  AND (r.phase <> 'terminal' OR r.task_id <> excluded.task_id)
                """).params(t.turn(), t.task(), t.depth(), t.binding(), t.installation(), t.platform(), t.routeChat()).update();
    }

    List<UUID> recoverable(Set<UUID> connections) {
        return jdbc.sql("""
                SELECT r.task_id FROM channel_reply_delivery r JOIN agent_task_queue t ON t.id=r.task_id
                JOIN channel_task_delivery d ON d.task_id=r.task_id AND d.binding_id=r.binding_id
                    AND d.installation_id=r.installation_id AND d.channel_type=r.channel_type
                JOIN channel_chat_session_binding b ON b.id=d.binding_id AND b.chat_session_id=t.chat_session_id
                    AND b.installation_id=d.installation_id AND b.route_revision=d.route_revision
                    AND b.channel_chat_id=d.channel_chat_id AND b.channel_type=d.channel_type
                JOIN channel_installation i ON i.id=r.installation_id AND i.status='active'
                    AND i.agent_id=t.agent_id AND i.channel_type=d.channel_type
                JOIN chat_session s ON s.id=t.chat_session_id AND s.workspace_id=i.workspace_id AND s.agent_id=t.agent_id
                JOIN agent a ON a.id=t.agent_id AND a.workspace_id=i.workspace_id AND a.archived_at IS NULL
                JOIN workspace w ON w.id=i.workspace_id
                WHERE (r.phase='terminal' OR (r.phase='streaming' AND t.completed_at <= now()-interval '2 minutes'))
                  AND t.status IN ('completed','failed','cancelled')
                  AND (r.channel_type <> 'wecom' OR r.installation_id = ANY(:connections))
                  AND (r.owner_token IS NULL OR r.owner_expires_at <= now())
                  AND NOT EXISTS (SELECT 1 FROM agent_task_queue child WHERE child.retry_of_task_id=t.id)
                ORDER BY r.updated_at, r.turn_id LIMIT 64
                """).param("connections", new SqlArrayValue("uuid", connections.toArray())).query(UUID.class).list();
    }

    Optional<Lease> acquire(Target target, boolean terminal) {
        UUID token = UuidV7.next();
        return jdbc.sql(CHANNEL.statement("AcquireChannelReplyDelivery"))
                .param("turn_id", target.turn()).param("task_id", target.task()).param("attempt_depth", target.depth())
                .param("binding_id", target.binding()).param("installation_id", target.installation())
                .param("channel_type", target.platform()).param("chat_id", target.routeChat())
                .param("phase", terminal ? "terminal" : "streaming").param("owner_token", token)
                .param("lease_seconds", LEASE_SECONDS)
                .query((rs, i) -> new Lease(target, token, rs.getString("send_state"), rs.getString("message_id"),
                        rs.getInt("chunks_sent"))).optional();
    }

    boolean closed(Target target) {
        return jdbc.sql(CHANNEL.statement("GetChannelReplyDelivery", "turn")).param("turn", target.turn())
                .query((rs, i) -> rs.getString("phase").equals("settled")
                        || rs.getInt("attempt_depth") > target.depth()).optional().orElse(false);
    }

    boolean deliveryStarted(Target target) {
        return jdbc.sql("""
                SELECT phase='settled' OR send_state <> 'none' OR chunks_sent > 0
                FROM channel_reply_delivery WHERE turn_id=?
                """).param(target.turn()).query(Boolean.class).optional().orElse(false);
    }

    void interrupted(Lease lease) {
        jdbc.sql("""
                UPDATE channel_reply_delivery SET send_state='unknown', phase='settled', settled_reason='send_result_unknown',
                    updated_at=now(), owner_token=NULL, owner_expires_at=NULL
                WHERE turn_id=? AND owner_token=? AND send_state='in_flight'
                """).params(lease.target().turn(), lease.token()).update();
    }

    boolean withinRetryBudget(Lease lease, Duration delay) {
        return jdbc.sql("""
                SELECT now() + make_interval(secs => ?::double precision) <= completed_at + interval '5 minutes'
                FROM agent_task_queue WHERE id=?
                """).params(delay.toMillis() / 1000.0, lease.target().task()).query(Boolean.class).optional().orElse(false);
    }

    boolean extend(Lease lease, Duration interval) {
        return owned("RenewChannelReplyDelivery", lease).param("lease_seconds", interval.toMillis() / 1000.0).update() == 1;
    }

    boolean renew(Lease lease) {
        return extend(lease, Duration.ofSeconds(LEASE_SECONDS));
    }

    boolean markSending(Lease lease) {
        return owned("MarkChannelReplyDeliverySending", lease).update() == 1;
    }

    boolean placeholder(Lease lease, String message) {
        return owned("RecordChannelReplyDeliveryPlaceholder", lease, "message")
                .param("message", message).update() == 1;
    }

    boolean record(Lease lease, String message, int chunks) {
        Target t = lease.target();
        String key = "telegram".equals(t.platform()) ? t.chat() + ":" + message : message;
        return Boolean.TRUE.equals(transactions.execute(tx -> {
            if (owned("RecordChannelReplyDeliveryChunk", lease)
                    .param("message_id", message).param("chunks_sent", chunks).update() != 1) return false;
            jdbc.sql(CHANNEL.statement("RecordChannelOutboundMessage"))
                    .param("outbound_installation_id", t.installation()).param("outbound_channel_type", t.platform())
                    .param("outbound_message_id", key).param("outbound_binding_id", t.binding())
                    .param("outbound_route_revision", t.route()).param("outbound_task_id", t.task())
                    .param("outbound_kind", "task_reply").update();
            if (t.message() != null) {
                var ids = jdbc.sql("""
                        SELECT channel_message_id FROM channel_outbound_message
                        WHERE installation_id=? AND binding_id=? AND route_revision=? AND task_id=? AND outbound_kind='task_reply'
                        ORDER BY created_at, channel_message_id
                        """).params(t.installation(), t.binding(), t.route(), t.task()).query(String.class).list();
                jdbc.sql(CHAT.statement("SetChatMessageChannelOutboundProvenanceByTask"))
                        .param("task_id", t.task()).param("channel_type", t.platform())
                        .param("installation_id", t.installation()).param("channel_chat_id", t.chat())
                        .param("message_ids", new SqlArrayValue("text", ids.toArray())).update();
            }
            return true;
        }));
    }

    void unknown(Lease lease) {
        // A provider response may outlive the lease. A stale response must not change a successor's send.
        jdbc.sql("""
                UPDATE channel_reply_delivery SET send_state='unknown', updated_at=now()
                WHERE turn_id=? AND owner_token=? AND send_state='in_flight'
                """).params(lease.target().turn(), lease.token()).update();
    }

    void reset(Lease lease) {
        owned("ResetChannelReplyDeliverySend", lease).update();
    }

    void release(Lease lease) {
        owned("ReleaseChannelReplyDelivery", lease).update();
    }

    void settle(Lease lease, String reason) {
        owned("SettleChannelReplyDelivery", lease, "reason").param("reason", reason).update();
    }

    private JdbcClient.StatementSpec owned(String name, Lease lease, String... tail) {
        String[] params = tail.length == 0 ? new String[]{"turn_id", "owner_token"}
                : new String[]{"turn_id", "owner_token", tail[0]};
        return jdbc.sql(CHANNEL.statement(name, params)).param("turn_id", lease.target().turn())
                .param("owner_token", lease.token());
    }
}
