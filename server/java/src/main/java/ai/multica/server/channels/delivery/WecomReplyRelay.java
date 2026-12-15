package ai.multica.server.channels.delivery;

import ai.multica.server.channels.delivery.ChannelReplyStore.Target;
import ai.multica.server.ws.ShardedRedisRealtimeRelay;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/** A WeCom reply can only be sent by the replica holding the installation's WebSocket. */
final class WecomReplyRelay {
    private static final DefaultRedisScript<Long> CLAIM = new DefaultRedisScript<>("""
            local v = redis.call('GET', KEYS[1])
            if not v then
              redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
              return 1
            end
            if v == ARGV[1] then return 1 end
            if v == 'settled' then return 2 end
            if v == 'lost' then return 3 end
            return 0
            """, Long.class);
    private static final DefaultRedisScript<Long> FINISH = new DefaultRedisScript<>("""
            local v = redis.call('GET', KEYS[1])
            if v ~= ARGV[1] then return 0 end
            if ARGV[2] == 'release' then return redis.call('DEL', KEYS[1]) end
            redis.call('SET', KEYS[1], 'settled', 'KEEPTTL')
            return 1
            """, Long.class);

    private final ShardedRedisRealtimeRelay relay;
    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final ChannelReplyStore store;

    WecomReplyRelay(ShardedRedisRealtimeRelay relay, StringRedisTemplate redis, ObjectMapper json, ChannelReplyStore store) {
        this.relay = relay;
        this.redis = redis;
        this.json = json;
        this.store = store;
    }

    record Request(UUID workspace, UUID session, UUID task, UUID installation) {}

    private static String eventId(UUID task) {
        return "wecom:chat:done:" + task;
    }

    boolean enabled() {
        return relay.supportsShardedRelay();
    }

    boolean forward(Target t, boolean files) {
        if (!enabled() || !"completed".equals(t.status())) return false;
        var frame = json.createObjectNode().put("kind", "reply")
                .put("installation_id", t.installation().toString()).put("chat_id", t.chat())
                .put("chat_type", t.group() ? 2 : 1).put("content", t.content() == null ? "" : t.content())
                .put("task_id", t.task().toString()).put("workspace_id", t.workspace().toString())
                .put("session_id", t.session().toString());
        if (t.message() != null) frame.put("message_id", t.message().toString());
        if (files) frame.put("carries_files", true);
        return relay.publish(eventId(t.task()), "", "wecom_outbound", t.installation().toString(), "", "", frame.toString());
    }

    Optional<Request> parse(WecomRelayFrame frame) {
        if (!enabled()) return Optional.empty();
        try {
            JsonNode envelope = json.readTree(frame.payloadJson());
            if (envelope == null || !"reply".equals(envelope.path("kind").asText())) return Optional.empty();
            UUID task = UUID.fromString(envelope.path("task_id").asText());
            UUID installation = UUID.fromString(envelope.path("installation_id").asText());
            if (!eventId(task).equals(frame.eventId()) || !installation.toString().equals(frame.scopeId())) return Optional.empty();
            // The authoritative message, target and attachments are loaded again on the receiving replica.
            return Optional.of(new Request(UUID.fromString(envelope.path("workspace_id").asText()),
                    UUID.fromString(envelope.path("session_id").asText()), task, installation));
        } catch (IllegalArgumentException | JsonProcessingException malformed) {
            return Optional.empty();
        }
    }

    Duration deliver(Target target, ChannelReplyDelivery delivery) throws InterruptedException {
        if (!enabled() || !"completed".equals(target.status())) return delivery.terminal(target);
        String id = eventId(target.task());
        String token = UUID.randomUUID().toString().replace("-", "") + "/" + id;
        String key = "wecom:outbound:claim:" + id;
        long ttl = Math.max(Duration.ofHours(1).toMillis(), 2 * relay.replayGrace().toMillis());
        Long won = redis.execute(CLAIM, List.of(key), token, Long.toString(ttl));
        if (won == null || won == 0L) return Duration.ZERO;
        if (won == 2L || won == 3L) {
            // Preserve a Go replica's decision beyond the Redis key's retention period.
            store.acquire(target, true).ifPresent(lease -> store.settle(lease, won == 2L ? "relay_settled" : "relay_lost"));
            return Duration.ZERO;
        }
        Duration wait;
        try {
            wait = delivery.terminal(target);
        } catch (InterruptedException | RuntimeException failure) {
            try {
                redis.execute(FINISH, List.of(key), token, store.deliveryStarted(target) ? "settle" : "release");
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        redis.execute(FINISH, List.of(key), token, wait.isZero() ? "settle" : "release");
        return wait;
    }
}
