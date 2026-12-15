package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;

/** Stream request IDs are scoped to one live connection. Never reuse them on another replica or after reconnect. */
final class WecomStreams {
    private record Open(UUID input, UUID session, String request, String stream, String chat, Instant at) {
        @Override public String toString() { return "WeCom activity for " + input; }
    }
    private final JdbcClient jdbc;
    private final UUID installation;
    private final ChannelSocket socket;
    private final BooleanSupplier owner;
    private final Map<UUID, Open> live = new ConcurrentHashMap<>();

    WecomStreams(JdbcClient jdbc, UUID installation, ChannelSocket socket, BooleanSupplier owner) {
        this.jdbc = jdbc;
        this.installation = installation;
        this.socket = socket;
        this.owner = owner;
    }

    void open(String request, String chat, UUID session, UUID message) throws InterruptedException {
        if (live.size() >= 1024 || request.isBlank() || !owner.getAsBoolean()) return;
        // Coalesced messages share a round only while both inputs are unsealed in the same generation.
        for (var previous : live.values()) {
            if (!previous.session().equals(session)) continue;
            if (jdbc.sql("""
                    SELECT EXISTS (SELECT 1 FROM chat_message a JOIN chat_message b ON a.chat_session_id=b.chat_session_id
                      AND a.channel_context_revision=b.channel_context_revision
                      WHERE a.id=? AND b.id=? AND a.task_id IS NULL AND b.task_id IS NULL)
                    """).params(previous.input(), message).query(Boolean.class).single()) return;
        }
        var stream = new Open(message, session, request, UUID.randomUUID().toString(), chat, Instant.now());
        if (live.putIfAbsent(message, stream) != null) return;
        try {
            write(stream, "<think></think>", false);
        } catch (DeliveryException failed) {
            // A missing acknowledgement does not tell us whether the opening frame landed.
            if (failed.kind() != Kind.UNKNOWN) live.remove(message, stream);
        }
    }

    String finish(UUID task, String chat, String text) throws DeliveryException, InterruptedException {
        if (live.isEmpty() || text.isBlank()) return null;
        var inputs = jdbc.sql("""
                SELECT m.id FROM chat_message m
                  JOIN agent_task_queue t ON t.chat_session_id=m.chat_session_id AND m.task_id=COALESCE(t.chat_input_task_id,t.id)
                  JOIN channel_task_delivery d ON d.task_id=t.id
                  JOIN channel_chat_session_binding b ON b.id=d.binding_id AND b.chat_session_id=t.chat_session_id
                    AND b.installation_id=d.installation_id AND b.route_revision=d.route_revision
                  WHERE t.id=? AND d.installation_id=? AND d.channel_type='wecom' AND m.role='user' AND m.channel_ingested
                  ORDER BY m.created_at,m.id
                """).params(task, installation).query(UUID.class).list();
        String body = text.replaceAll("(?i)<(?=/?think>)", "<\u200b");
        if (body.getBytes(StandardCharsets.UTF_8).length > 20480) return null;
        for (UUID id : inputs) {
            var stream = live.get(id);
            if (stream == null || !chat.equals(stream.chat()) || !live.remove(id, stream)) continue;
            try {
                return write(stream, body, true);
            } catch (DeliveryException refused) {
                if (refused.kind() != Kind.REJECTED) throw refused;
                // The server may have expired the request. A definite refusal permits a proactive send.
                return null;
            }
        }
        return null;
    }

    private String write(Open stream, String body, boolean finish) throws DeliveryException, InterruptedException {
        if (!owner.getAsBoolean()) throw new DeliveryException(Kind.NOT_OWNER);
        return socket.wecom(stream.request(), "aibot_respond_msg", Map.of("msgtype", "stream",
                "stream", Map.of("id", stream.stream(), "finish", finish, "content", body)));
    }

    void sweep() throws InterruptedException {
        if (live.isEmpty() || !owner.getAsBoolean()) return;
        record State(UUID input, String status, boolean delivered) {}
        var states = jdbc.sql("""
                SELECT m.id, t.status,
                       EXISTS (SELECT 1 FROM channel_reply_delivery r WHERE r.turn_id=m.task_id AND r.phase='settled') AS delivered
                  FROM chat_message m
                  LEFT JOIN LATERAL (
                    SELECT status FROM agent_task_queue a
                     WHERE a.chat_session_id=m.chat_session_id AND (a.id=m.task_id OR a.chat_input_task_id=m.task_id)
                     ORDER BY a.created_at DESC, a.id DESC LIMIT 1
                  ) t ON true
                  WHERE m.id=ANY(?::uuid[])
                """).param(new SqlArrayValue("uuid", live.keySet().toArray()))
                .query((rs, i) -> new State(rs.getObject(1, UUID.class), rs.getString(2), rs.getBoolean(3))).list();
        for (State state : states) {
            Open stream = live.get(state.input());
            if (stream == null) continue;
            String notice;
            if ("cancelled".equals(state.status())) notice = "This run was cancelled.";
            else if ("failed".equals(state.status())) notice = "The agent run failed. Please try again.";
            else if (state.delivered()) notice = "The response is available in Multica.";
            else if (stream.at().plus(Duration.ofMinutes(9)).isBefore(Instant.now())) notice = "Follow this run in Multica.";
            else continue;
            if (!live.remove(state.input(), stream)) continue;
            try {
                write(stream, notice, true);
            } catch (DeliveryException ignored) {
                // Never issue another proactive message just to dismiss an expired activity indicator.
            }
        }
        live.values().removeIf(stream -> stream.at().plus(Duration.ofMinutes(10)).isBefore(Instant.now()));
    }
}
