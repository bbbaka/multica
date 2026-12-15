package ai.multica.server.ws;

import ai.multica.server.ws.ClientRealtimeHub.ScopeKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.function.BiConsumer;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Per-room XREADGROUP readers for Go's legacy and dual Redis relay modes. */
final class LegacyScopeReaders {
    private final StringRedisTemplate redis;
    private final ExecutorService executor;
    private final Consumer consumer;
    private final RealtimeMetrics metrics;
    private final BiConsumer<ScopeKey, Map<Object, Object>> deliver;
    private final long ttlMillis;
    private final Map<ScopeKey, Object> active = new ConcurrentHashMap<>();

    LegacyScopeReaders(StringRedisTemplate redis, ExecutorService executor, String nodeId,
            RealtimeMetrics metrics, BiConsumer<ScopeKey, Map<Object, Object>> deliver, long ttlMillis) {
        this.redis = redis;
        this.executor = executor;
        this.consumer = Consumer.from("node:" + nodeId, nodeId);
        this.metrics = metrics;
        this.deliver = deliver;
        this.ttlMillis = ttlMillis;
    }

    static String stream(ScopeKey key) {
        return "ws:scope:" + key.type() + ":" + key.id() + ":stream";
    }

    Set<ScopeKey> activeScopes() {
        return active.keySet();
    }

    static String nodes(ScopeKey key) {
        return "ws:scope:" + key.type() + ":" + key.id() + ":nodes";
    }

    // The hub serializes room changes. Never do Redis I/O under its lock.
    void roomChanged(ScopeKey key, boolean joined) {
        if (!joined) {
            active.remove(key);
            return;
        }
        Object generation = new Object();
        active.put(key, generation);
        executor.execute(() -> read(key, generation));
    }

    void heartbeat() {
        active.keySet().forEach(this::register);
    }

    private void register(ScopeKey key) {
        long now = Instant.now().getEpochSecond();
        redis.opsForZSet().removeRangeByScore(nodes(key), Double.NEGATIVE_INFINITY, now);
        redis.opsForZSet().add(nodes(key), consumer.getName(), now + 90);
    }

    private void ensureGroup(String stream, boolean repair) {
        try {
            redis.execute((RedisCallback<String>) connection -> connection.streamCommands().xGroupCreate(
                    redis.getStringSerializer().serialize(stream), consumer.getGroup(),
                    repair ? ReadOffset.from("0-0") : ReadOffset.latest(), true));
        } catch (RuntimeException error) {
            if (!hasCode(error, "BUSYGROUP")) throw error;
        }
        if (ttlMillis > 0) redis.expire(stream, Duration.ofMillis(ttlMillis));
        if (repair) metrics.recordStreamMissing();
    }

    private static boolean hasCode(Throwable error, String code) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause.getMessage() != null && cause.getMessage().contains(code)) return true;
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private void read(ScopeKey key, Object generation) {
        String stream = stream(key);
        var options = StreamReadOptions.empty().count(32).block(Duration.ofSeconds(1));
        boolean initialized = false;
        boolean repair = false;
        while (active.get(key) == generation && !Thread.currentThread().isInterrupted()) {
            try {
                if (!initialized) {
                    ensureGroup(stream, repair);
                    register(key);
                    initialized = true;
                }
                var records = redis.opsForStream().read(consumer, options,
                        StreamOffset.create(stream, ReadOffset.lastConsumed()));
                if (records == null || records.isEmpty()) continue;
                metrics.recordXRead(records.size());
                for (MapRecord<String, Object, Object> record : records) {
                    deliver.accept(key, record.getValue());
                    Long ack = redis.opsForStream().acknowledge(consumer.getGroup(), record);
                    if (ack != null && ack > 0) metrics.recordAck(ack);
                }
            } catch (RuntimeException failure) {
                if (active.get(key) != generation) break;
                if (hasCode(failure, "NOGROUP") && initialized) {
                    initialized = false;
                    repair = true;
                    continue;
                }
                metrics.recordXReadError(failure.getClass().getSimpleName());
                try {
                    Thread.sleep(500);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        if (!active.containsKey(key)) {
            try {
                redis.opsForStream().deleteConsumer(stream, consumer);
                redis.opsForZSet().remove(nodes(key), consumer.getName());
            } catch (RuntimeException ignored) {
                // The registry score and node heartbeat also expire on their own.
            }
        }
    }

    void stop() {
        active.clear();
    }
}
