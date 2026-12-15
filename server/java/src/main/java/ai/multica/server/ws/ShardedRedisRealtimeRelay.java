package ai.multica.server.ws;

import ai.multica.server.GoDuration;
import ai.multica.server.channels.delivery.WecomRelayFrame;
import ai.multica.server.ws.ClientRealtimeHub.ScopeKey;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.connection.RedisStreamCommands.XAddOptions;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Component;

/**
 * Optional Redis sharded stream publisher, bounded-replay consumer, heartbeat writer, and stream
 * retention loop matching Go's {@code ShardedStreamRelay} 9-field envelope. With Redis configured,
 * primary servers run this relay by default. Hybrid servers can opt in explicitly.
 */
@Component
public class ShardedRedisRealtimeRelay implements SmartLifecycle, DisposableBean {
    private static final Logger LOG = LoggerFactory.getLogger(ShardedRedisRealtimeRelay.class);

    private final StringRedisTemplate redis;
    private final ClientRealtimeHub hub;
    private final RealtimeMetrics metrics;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;
    private final boolean enabled;
    private final String nodeId;
    private final int shards;
    private final boolean sharded;
    private final boolean legacy;
    private final Duration readBlock;
    private LegacyScopeReaders legacyReaders;
    private final long maxLen;
    private final int xreadCount;
    private final Duration replayGrace;
    private final Duration maintenanceInterval;
    private final RelayStreamRetention retention;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService readerPool;
    private ScheduledExecutorService maintenancePool;

    public ShardedRedisRealtimeRelay(
            StringRedisTemplate redis,
            ClientRealtimeHub hub,
            RealtimeMetrics metrics,
            ObjectMapper json,
            ApplicationEventPublisher events,
            Environment env) {
        this.redis = redis;
        this.hub = hub;
        this.metrics = metrics;
        this.json = json;
        this.events = events;

        boolean hubFlag = fullHub(env);
        String redisUrl = env.getProperty("REDIS_URL", "").strip();
        String mode = env.getProperty("REALTIME_RELAY_MODE", "sharded").strip().toLowerCase(Locale.ROOT);
        if (!"dual".equals(mode) && !"legacy".equals(mode)) mode = "sharded";
        this.sharded = !"legacy".equals(mode);
        this.legacy = !"sharded".equals(mode);
        boolean clusterMode = isTruthy(env.getProperty("REDIS_CLUSTER_MODE", ""));
        if (hubFlag && clusterMode && !"sharded".equals(mode)) {
            throw new IllegalArgumentException("REDIS_CLUSTER_MODE=true requires REALTIME_RELAY_MODE=sharded");
        }

        this.enabled = hubFlag && !redisUrl.isEmpty();
        this.nodeId = this.enabled ? UlidGenerator.next() : "";
        this.shards = Math.toIntExact(positiveLong(env, "REALTIME_RELAY_SHARDS", 8));
        this.maxLen = positiveLong(env, "REALTIME_RELAY_STREAM_MAXLEN", 2000);
        this.xreadCount = Math.toIntExact(positiveLong(env, "REALTIME_RELAY_XREAD_COUNT", 128));
        this.readBlock = parseDuration(env, "REALTIME_RELAY_XREAD_BLOCK", Duration.ofSeconds(1));
        this.replayGrace = parseDuration(env, "REALTIME_RELAY_REPLAY_GRACE", Duration.ofMinutes(5));
        Duration trim = parseDuration(env, "REALTIME_RELAY_TRIM_HORIZON", replayGrace.multipliedBy(2));
        Duration ttl = parseDuration(env, "REALTIME_RELAY_STREAM_TTL", trim.plus(replayGrace));
        if (trim.compareTo(replayGrace) <= 0) trim = replayGrace.multipliedBy(2);
        if (ttl.compareTo(trim) < 0) ttl = trim.plus(replayGrace);
        Duration refresh = subinterval(env, "REALTIME_RELAY_TTL_REFRESH_INTERVAL", Duration.ofSeconds(30), ttl);
        this.maintenanceInterval = subinterval(env, "REALTIME_RELAY_MAINTENANCE_INTERVAL", Duration.ofMinutes(1), ttl);
        this.retention = new RelayStreamRetention(redis, metrics, trim, refresh,
                isTruthy(env.getProperty("REALTIME_RELAY_STREAM_TTL_ENABLED", "")) ? ttl : Duration.ZERO);

        if (this.enabled) {
            metrics.configureRelay(nodeId, mode, sharded ? shards : 0, false);
        } else {
            metrics.configureRelay("", "local", 0, false);
        }
    }

    public static boolean fullHub(Environment env) {
        return isTruthy(env.getProperty("MULTICA_JAVA_FULL_REALTIME_HUB", env.getProperty("MULTICA_JAVA_PRIMARY", "")));
    }

    public boolean isEnabled() {
        return enabled;
    }

    @Override
    public int getPhase() {
        // Stop after the HTTP server and producers, before the Redis connection factory.
        return Integer.MAX_VALUE - 16384;
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public synchronized void start() {
        if (!enabled || !running.compareAndSet(false, true)) {
            return;
        }
        readerPool = Executors.newVirtualThreadPerTaskExecutor();
        if (legacy) {
            legacyReaders = new LegacyScopeReaders(redis, readerPool, nodeId, metrics,
                    this::deliverStreamRecord, retention.ttlMillis());
            hub.observeRooms(legacyReaders::roomChanged);
        }
        writeHeartbeat();
        maintenancePool = Executors.newScheduledThreadPool(1, r ->
                Thread.ofPlatform().daemon(true).name("multica-ws-relay-maint").unstarted(r));
        maintenancePool.scheduleAtFixedRate(this::writeHeartbeat, 30, 30, TimeUnit.SECONDS);
        maintenancePool.scheduleWithFixedDelay(() -> retention.maintain(sharded ? shards : 0, legacyReaders),
                0, Math.max(1L, maintenanceInterval.toMillis()), TimeUnit.MILLISECONDS);

        for (int shard = 0; sharded && shard < shards; shard++) {
            final int shardIdx = shard;
            readerPool.submit(() -> runShardReader(shardIdx));
        }
    }

    @Override
    public void destroy() {
        stop();
    }

    @Override
    public synchronized void stop() {
        if (!running.getAndSet(false)) return;
        if (legacyReaders != null) {
            hub.observeRooms(null);
            legacyReaders.stop();
        }
        maintenancePool.shutdown();
        readerPool.shutdown();
        // Let blocking XREAD calls return and release their connections while Lettuce is still running.
        drain(readerPool);
        drain(maintenancePool);
    }

    private static void drain(ExecutorService pool) {
        try {
            if (!pool.awaitTermination(4, TimeUnit.SECONDS)) pool.shutdownNow();
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public Duration replayGrace() {
        return replayGrace;
    }

    public boolean supportsShardedRelay() {
        return enabled && sharded;
    }

    public boolean publish(
            String eventId,
            String eventType,
            String scopeType,
            String scopeId,
            String excludeWorkspaceId,
            String actorId,
            String frameJson) {
        if (!enabled) return false;
        Map<String, String> fields = new LinkedHashMap<>(9);
        fields.put("event_id", eventId);
        fields.put("event_type", eventType == null ? "" : eventType);
        fields.put("scope", scopeType);
        fields.put("scope_id", scopeId);
        fields.put("workspace_id", excludeWorkspaceId == null ? "" : excludeWorkspaceId);
        fields.put("actor_id", actorId == null ? "" : actorId);
        fields.put("created_at", Instant.now().toString());
        fields.put("node_id", nodeId);
        fields.put("payload_json", frameJson);

        boolean primary = sharded && append(UlidGenerator.shardStreamKey(scopeType, scopeId, shards), fields);
        if (legacy && !"daemon_runtime".equals(scopeType)) {
            boolean secondary = append(LegacyScopeReaders.stream(new ScopeKey(scopeType, scopeId)), fields);
            if (sharded) metrics.recordMirror(primary, secondary);
            return secondary && (!sharded || primary);
        }
        return primary;
    }

    private boolean append(String streamKey, Map<String, String> fields) {
        long startNanos = System.nanoTime();
        try {
            MapRecord<String, String, String> record = MapRecord.create(streamKey, fields);
            var rawRecord = record.serialize(
                    redis.getStringSerializer(), StringRedisSerializer.UTF_8, StringRedisSerializer.UTF_8);
            XAddOptions options = XAddOptions.maxlen(maxLen).approximateTrimming(true);
            redis.execute((RedisCallback<Void>) connection -> {
                if (connection.streamCommands().xAdd(rawRecord, options) == null) {
                    throw new IllegalStateException("Missing Redis stream record ID");
                }
                retention.appended(connection, streamKey, rawRecord.getRequiredStream());
                return null;
            });
            long lagMicros = (System.nanoTime() - startNanos) / 1_000L;
            metrics.setRedisConnected(true);
            metrics.recordXAddSuccess(lagMicros);
            return true;
        } catch (RuntimeException e) {
            metrics.recordXAddError(e.getClass().getSimpleName());
            LOG.warn("Redis realtime publish failed for event {}", fields.get("event_type"));
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private void runShardReader(int shardIndex) {
        String streamKey = "ws:relay:shard:" + shardIndex;
        long generation = retention.generation(streamKey);
        String cursor = initialReplayCursor();
        StreamReadOptions readOptions = StreamReadOptions.empty()
                .count(xreadCount)
                // The shared Lettuce command timeout is three seconds.
                .block(Duration.ofMillis(Math.clamp(readBlock.toMillis(), 1, 2000)));

        while (running.get()) {
            long current = retention.generation(streamKey);
            if (current != generation) {
                cursor = initialReplayCursor();
                generation = current;
            }
            try {
                List<MapRecord<String, Object, Object>> entries = redis.opsForStream()
                        .read(readOptions, StreamOffset.create(streamKey, ReadOffset.from(cursor)));
                metrics.setRedisConnected(true);
                if (entries == null || entries.isEmpty()) {
                    continue;
                }
                metrics.recordXRead(entries.size());
                for (MapRecord<String, Object, Object> entry : entries) {
                    cursor = entry.getId().getValue();
                    deliverStreamRecord(null, entry.getValue());
                }
            } catch (RuntimeException e) {
                if (!running.get()) {
                    break;
                }
                metrics.recordXReadError(e.getClass().getSimpleName());
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void deliverStreamRecord(ScopeKey fallback, Map<Object, Object> values) {
        if (values == null || values.isEmpty()) {
            return;
        }
        Map<String, String> strMap = new HashMap<>(values.size());
        values.forEach((k, v) -> {
            if (k != null && v != null) {
                strMap.put(k.toString(), v.toString());
            }
        });
        String eventId = strMap.getOrDefault("event_id", "");
        String scope = strMap.getOrDefault("scope", "");
        String scopeId = strMap.getOrDefault("scope_id", "");
        String excludeWorkspace = strMap.getOrDefault("workspace_id", "");
        String payloadJson = strMap.getOrDefault("payload_json", "");
        if (fallback != null) {
            if (scope.isEmpty()) scope = fallback.type();
            if (scopeId.isEmpty()) scopeId = fallback.id();
            if (!scope.equals(fallback.type()) || !scopeId.equals(fallback.id())) return;
        }
        if (scope.isEmpty() || scopeId.isEmpty() || payloadJson.isEmpty()) {
            return;
        }
        String frameWithId = injectEventId(payloadJson, eventId);
        switch (scope) {
            case "user" -> hub.sendToUser(scopeId, frameWithId, excludeWorkspace, eventId);
            case "global" -> hub.broadcastGlobal(frameWithId, eventId);
            case "wecom_outbound" -> events.publishEvent(new WecomRelayFrame(scopeId, eventId, frameWithId));
            case "daemon_runtime" -> events.publishEvent(new DaemonRelayFrame(scopeId, eventId, frameWithId));
            default -> hub.broadcastToScope(scope, scopeId, frameWithId, eventId);
        }
    }

    private String injectEventId(String frameJson, String eventId) {
        if (eventId == null || eventId.isEmpty()) {
            return frameJson;
        }
        try {
            JsonNode tree = json.readTree(frameJson);
            if (tree instanceof ObjectNode obj && !obj.has("event_id")) {
                obj.put("event_id", eventId);
                return json.writeValueAsString(obj);
            }
        } catch (JsonProcessingException ignored) {
        }
        return frameJson;
    }

    private String initialReplayCursor() {
        long minMillis = Math.max(0L, Instant.now().minus(replayGrace).toEpochMilli());
        return minMillis + "-0";
    }

    private void writeHeartbeat() {
        if (!enabled || !running.get()) {
            return;
        }
        try {
            redis.opsForValue().set(
                    "ws:node:" + nodeId + ":heartbeat",
                    Instant.now().toString(),
                    Duration.ofSeconds(90));
            if (legacyReaders != null) legacyReaders.heartbeat();
            metrics.setRedisConnected(true);
        } catch (RuntimeException e) {
            metrics.setRedisConnected(false);
        }
    }

    private static Duration subinterval(Environment env, String key, Duration fallback, Duration ttl) {
        Duration value = parseDuration(env, key, fallback);
        if (value.compareTo(ttl) < 0) return value;
        return fallback.compareTo(ttl) < 0 ? fallback : ttl.dividedBy(3);
    }

    private static boolean isTruthy(String raw) {
        if (raw == null) {
            return false;
        }
        return switch (raw.strip()) {
            case "1", "t", "T", "true", "True", "TRUE" -> true;
            default -> false;
        };
    }

    private static long positiveLong(Environment env, String key, long fallback) {
        String raw = env.getProperty(key, "").strip();
        if (raw.isEmpty()) {
            return fallback;
        }
        try {
            long val = Long.parseLong(raw);
            return val > 0 ? val : fallback;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static Duration parseDuration(Environment env, String key, Duration fallback) {
        String raw = env.getProperty(key, "").strip();
        if (raw.isEmpty()) {
            return fallback;
        }
        try {
            long nanos = GoDuration.nanos(raw.startsWith("+") ? raw.substring(1) : raw);
            return nanos > 0 ? Duration.ofNanos(nanos) : fallback;
        } catch (RuntimeException e) {
            return fallback;
        }
    }
}
