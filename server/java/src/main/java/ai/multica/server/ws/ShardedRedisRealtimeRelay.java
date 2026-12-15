package ai.multica.server.ws;

import ai.multica.server.GoDuration;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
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
 * retention loop matching Go's {@code ShardedStreamRelay} 9-field envelope. Active when
 * {@code MULTICA_JAVA_FULL_REALTIME_HUB=true} and {@code REDIS_URL} is non-empty.
 */
@Component
public class ShardedRedisRealtimeRelay implements DisposableBean {
    private static final Logger LOG = LoggerFactory.getLogger(ShardedRedisRealtimeRelay.class);

    private final StringRedisTemplate redis;
    private final ClientRealtimeHub hub;
    private final RealtimeMetrics metrics;
    private final ObjectMapper json;
    private final boolean enabled;
    private final String nodeId;
    private final int shards;
    private final long maxLen;
    private final int xreadCount;
    private final Duration replayGrace;
    private final Duration trimHorizon;
    private final boolean streamTtlEnabled;
    private final long streamTtlMillis;
    private final long ttlRefreshNanos;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Map<String, Long> lastTtlRefresh = new ConcurrentHashMap<>();
    private ExecutorService readerPool;
    private ScheduledExecutorService maintenancePool;

    public ShardedRedisRealtimeRelay(
            StringRedisTemplate redis,
            ClientRealtimeHub hub,
            RealtimeMetrics metrics,
            ObjectMapper json,
            Environment env) {
        this.redis = redis;
        this.hub = hub;
        this.metrics = metrics;
        this.json = json;

        boolean hubFlag = isTruthy(env.getProperty("MULTICA_JAVA_FULL_REALTIME_HUB", ""));
        String redisUrl = env.getProperty("REDIS_URL", "").strip();
        String mode = env.getProperty("REALTIME_RELAY_MODE", "sharded").strip().toLowerCase(Locale.ROOT);
        if (mode.isEmpty()) {
            mode = "sharded";
        }
        boolean clusterMode = isTruthy(env.getProperty("REDIS_CLUSTER_MODE", ""));
        if (hubFlag && clusterMode && !"sharded".equals(mode)) {
            throw new IllegalArgumentException("REDIS_CLUSTER_MODE=true requires REALTIME_RELAY_MODE=sharded");
        }

        this.enabled = hubFlag && !redisUrl.isEmpty();
        this.nodeId = this.enabled ? UlidGenerator.next() : "";
        this.shards = Math.toIntExact(positiveLong(env, "REALTIME_RELAY_SHARDS", 8));
        this.maxLen = positiveLong(env, "REALTIME_RELAY_STREAM_MAXLEN", 2000);
        this.xreadCount = Math.toIntExact(positiveLong(env, "REALTIME_RELAY_XREAD_COUNT", 128));
        this.replayGrace = parseDuration(env, "REALTIME_RELAY_REPLAY_GRACE", Duration.ofMinutes(5));
        Duration configuredTrim = parseDuration(env, "REALTIME_RELAY_TRIM_HORIZON", replayGrace.multipliedBy(2));
        if (configuredTrim.compareTo(replayGrace) <= 0) {
            configuredTrim = replayGrace.multipliedBy(2);
        }
        this.trimHorizon = configuredTrim;
        Duration configuredTtl = parseDuration(env, "REALTIME_RELAY_STREAM_TTL", trimHorizon.plus(replayGrace));
        if (configuredTtl.compareTo(trimHorizon) < 0) {
            configuredTtl = trimHorizon.plus(replayGrace);
        }
        this.streamTtlEnabled = isTruthy(env.getProperty("REALTIME_RELAY_STREAM_TTL_ENABLED", ""));
        this.streamTtlMillis = streamTtlEnabled ? Math.max(1L, configuredTtl.toMillis()) : 0L;
        Duration refreshInterval = parseDuration(env, "REALTIME_RELAY_TTL_REFRESH_INTERVAL", Duration.ofSeconds(30));
        if (refreshInterval.compareTo(configuredTtl) >= 0) {
            refreshInterval = configuredTtl.dividedBy(3);
        }
        this.ttlRefreshNanos = Math.max(1L, refreshInterval.toNanos());

        if (this.enabled) {
            metrics.configureRelay(nodeId, mode, shards, false);
        } else {
            metrics.configureRelay("", "local", 0, false);
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    @PostConstruct
    public void start() {
        if (!enabled || !running.compareAndSet(false, true)) {
            return;
        }
        writeHeartbeat();
        maintenancePool = Executors.newScheduledThreadPool(1, r ->
                Thread.ofPlatform().daemon(true).name("multica-ws-relay-maint").unstarted(r));
        maintenancePool.scheduleAtFixedRate(this::writeHeartbeat, 30, 30, TimeUnit.SECONDS);
        maintenancePool.scheduleAtFixedRate(this::maintainStreams, 15, 60, TimeUnit.SECONDS);

        readerPool = Executors.newVirtualThreadPerTaskExecutor();
        for (int shard = 0; shard < shards; shard++) {
            final int shardIdx = shard;
            readerPool.submit(() -> runShardReader(shardIdx));
        }
    }

    @Override
    public void destroy() {
        running.set(false);
        if (maintenancePool != null) {
            maintenancePool.shutdownNow();
        }
        if (readerPool != null) {
            readerPool.shutdownNow();
        }
    }

    public void publish(
            String eventId,
            String eventType,
            String scopeType,
            String scopeId,
            String excludeWorkspaceId,
            String actorId,
            String frameJson) {
        if (!enabled) {
            return;
        }
        String streamKey = UlidGenerator.shardStreamKey(scopeType, scopeId, shards);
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
                if (streamTtlEnabled && streamTtlMillis > 0) {
                    maybeRefreshExpiry(connection, streamKey, rawRecord.getRequiredStream());
                }
                return null;
            });
            long lagMicros = (System.nanoTime() - startNanos) / 1_000L;
            metrics.setRedisConnected(true);
            metrics.recordXAddSuccess(lagMicros);
        } catch (RuntimeException e) {
            metrics.recordXAddError(e.getClass().getSimpleName());
            LOG.warn("Sharded Redis realtime publish failed for event {}", eventType);
        }
    }

    private void maybeRefreshExpiry(
            org.springframework.data.redis.connection.RedisConnection connection,
            String streamKey,
            byte[] rawKey) {
        long now = System.nanoTime();
        Long last = lastTtlRefresh.get(streamKey);
        if (last != null && now - last < ttlRefreshNanos) {
            return;
        }
        lastTtlRefresh.put(streamKey, now);
        try {
            connection.keyCommands().pExpire(rawKey, streamTtlMillis);
        } catch (RuntimeException ignored) {
            lastTtlRefresh.remove(streamKey, now);
        }
    }

    private void runShardReader(int shardIndex) {
        String streamKey = "ws:relay:shard:" + shardIndex;
        String cursor = initialReplayCursor();
        StreamReadOptions readOptions = StreamReadOptions.empty()
                .count(xreadCount)
                .block(Duration.ofMillis(1000));

        while (running.get()) {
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
                    deliverStreamRecord(entry.getValue());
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

    private void deliverStreamRecord(Map<Object, Object> values) {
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
        if (scope.isEmpty() || payloadJson.isEmpty()) {
            return;
        }
        String frameWithId = injectEventId(payloadJson, eventId);
        switch (scope) {
            case "user" -> hub.sendToUser(scopeId, frameWithId, excludeWorkspace, eventId);
            case "global" -> hub.broadcastGlobal(frameWithId, eventId);
            case "daemon_runtime", "wecom_outbound" -> {
                // Handled by daemon/channel consumers, not client /ws sockets.
            }
            default -> hub.broadcastToScope(scope, scopeId, frameWithId, eventId);
        }
    }

    private String injectEventId(String frameJson, String eventId) {
        if (eventId == null || eventId.isEmpty() || frameJson.contains("\"event_id\"")) {
            return frameJson;
        }
        try {
            JsonNode tree = json.readTree(frameJson);
            if (tree instanceof ObjectNode obj) {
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
            metrics.setRedisConnected(true);
        } catch (RuntimeException e) {
            metrics.setRedisConnected(false);
        }
    }

    private void maintainStreams() {
        if (!enabled || !running.get()) {
            return;
        }
        long withoutTtl = 0;
        for (int i = 0; i < shards; i++) {
            String streamKey = "ws:relay:shard:" + i;
            try {
                Boolean exists = redis.hasKey(streamKey);
                if (!Boolean.TRUE.equals(exists)) {
                    metrics.observeRedisStream(streamKey, 0L, -2L);
                    continue;
                }
                if (!streamTtlEnabled) {
                    redis.persist(streamKey);
                }
                Long len = redis.opsForStream().size(streamKey);
                Long pttl = redis.getExpire(streamKey, TimeUnit.MILLISECONDS);
                long pttlVal = pttl == null ? -1L : pttl;
                if (pttlVal == -1L) {
                    withoutTtl++;
                    if (streamTtlEnabled && streamTtlMillis > 0) {
                        redis.expire(streamKey, Duration.ofMillis(streamTtlMillis));
                        pttlVal = streamTtlMillis;
                    }
                }
                metrics.observeRedisStream(streamKey, len == null ? 0L : len, pttlVal);
            } catch (RuntimeException e) {
                metrics.recordRetentionError(e.getClass().getSimpleName());
            }
        }
        metrics.setStreamsWithoutTtl(withoutTtl);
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
