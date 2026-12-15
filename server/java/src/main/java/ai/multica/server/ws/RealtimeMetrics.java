package ai.multica.server.ws;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Component;

/**
 * Lock-free operational counters for the client realtime WebSocket hub and Redis stream relay,
 * projected by {@code GET /health/realtime}.
 */
@Component
public class RealtimeMetrics {
    public record StreamObservation(long entries, long pttlMillis) {
        public Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>(2);
            m.put("entries", entries);
            m.put("pttl_millis", pttlMillis);
            return m;
        }
    }

    private final ConcurrentHashMap<String, AtomicLong> daemonRelay = new ConcurrentHashMap<>();
    private final AtomicLong daemonConnects = new AtomicLong();
    private final AtomicLong daemonDisconnects = new AtomicLong();
    private final AtomicLong daemonActive = new AtomicLong();
    private final AtomicLong daemonSent = new AtomicLong();
    private final AtomicLong daemonEvictions = new AtomicLong();
    private final AtomicLong connectsTotal = new AtomicLong();
    private final AtomicLong disconnectsTotal = new AtomicLong();
    private final AtomicLong activeConnections = new AtomicLong();
    private final AtomicLong slowEvictionsTotal = new AtomicLong();
    private final AtomicLong messagesSentTotal = new AtomicLong();
    private final AtomicLong messagesDroppedTotal = new AtomicLong();
    private final AtomicLong membershipRemovalsDroppedTotal = new AtomicLong();
    private final AtomicLong inboundTooLargeTotal = new AtomicLong();

    private final ConcurrentHashMap<String, AtomicLong> eventSent = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> subscribeTotal = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> unsubscribeTotal = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> subscribeDeniedTotal = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> scopeRooms = new ConcurrentHashMap<>();

    private final AtomicBoolean redisConnected = new AtomicBoolean(false);
    private final AtomicReference<String> nodeId = new AtomicReference<>("");
    private final AtomicReference<String> relayMode = new AtomicReference<>("local");
    private final AtomicInteger relayShards = new AtomicInteger(0);
    private final AtomicLong redisXAddTotal = new AtomicLong();
    private final AtomicLong redisXAddErrors = new AtomicLong();
    private final AtomicLong redisXReadTotal = new AtomicLong();
    private final AtomicLong redisXReadErrors = new AtomicLong();
    private final AtomicLong redisAckTotal = new AtomicLong();
    private final AtomicLong redisLastXAddLagMicros = new AtomicLong();
    private final AtomicLong redisMirrorPrimaryErrors = new AtomicLong();
    private final AtomicLong redisMirrorSecondaryErrors = new AtomicLong();
    private final AtomicLong redisMirrorDivergenceTotal = new AtomicLong();
    private final AtomicLong redisStreamTrimmedTotal = new AtomicLong();
    private final AtomicLong redisStreamMissingTotal = new AtomicLong();
    private final AtomicLong redisRetentionErrors = new AtomicLong();
    private final AtomicLong redisStreamsWithoutTtl = new AtomicLong();
    private final AtomicLong redisUsedMemoryBytes = new AtomicLong();
    private final AtomicLong redisMaxMemoryBytes = new AtomicLong();
    private final AtomicLong redisEvictedKeys = new AtomicLong();
    private final ConcurrentHashMap<String, StreamObservation> redisStreams = new ConcurrentHashMap<>();
    private final AtomicReference<String> redisLastError = new AtomicReference<>("");

    public void recordDaemonConnect() {
        daemonConnects.incrementAndGet();
        daemonActive.incrementAndGet();
    }

    public void recordDaemonDisconnect() {
        daemonDisconnects.incrementAndGet();
        daemonActive.decrementAndGet();
    }

    public void recordDaemonMessage() {
        daemonSent.incrementAndGet();
    }

    public void recordDaemonEviction() {
        daemonEvictions.incrementAndGet();
    }

    public void recordDaemonRelay(boolean runtimeGone, String counter) {
        String key = (runtimeGone ? "runtime_gone_" : "wakeup_") + counter;
        counter(daemonRelay, key).incrementAndGet();
    }

    public Map<String, Long> daemonSnapshot() {
        Map<String, Long> result = new LinkedHashMap<>();
        result.put("connects_total", daemonConnects.get());
        result.put("disconnects_total", daemonDisconnects.get());
        result.put("active_connections", daemonActive.get());
        result.put("messages_sent_total", daemonSent.get());
        result.put("slow_evictions_total", daemonEvictions.get());
        for (String prefix : new String[]{"wakeup_", "runtime_gone_"}) {
            for (String suffix : new String[]{"published_total", "publish_errors", "received_total",
                    "delivered_hit_total", "delivered_miss_total"}) {
                result.put(prefix + suffix, counter(daemonRelay, prefix + suffix).get());
            }
        }
        return result;
    }

    public void recordConnect() {
        connectsTotal.incrementAndGet();
        activeConnections.incrementAndGet();
    }

    public void recordDisconnect() {
        disconnectsTotal.incrementAndGet();
        activeConnections.decrementAndGet();
    }

    public void recordSlowEvictions(int count) {
        if (count <= 0) {
            return;
        }
        messagesDroppedTotal.addAndGet(count);
        slowEvictionsTotal.addAndGet(count);
        activeConnections.addAndGet(-count);
        disconnectsTotal.addAndGet(count);
    }

    public void addMessagesSent(long count) {
        if (count > 0) {
            messagesSentTotal.addAndGet(count);
        }
    }

    public void recordMessageDropped() {
        messagesDroppedTotal.incrementAndGet();
    }

    public void recordMembershipRemovalDropped() {
        membershipRemovalsDroppedTotal.incrementAndGet();
    }

    public void recordInboundTooLarge() {
        inboundTooLargeTotal.incrementAndGet();
    }

    public void recordEvent(String eventType) {
        if (eventType != null && !eventType.isEmpty()) {
            counter(eventSent, eventType).incrementAndGet();
        }
    }

    public void recordSubscribe(String scopeType) {
        if (scopeType != null && !scopeType.isEmpty()) {
            counter(subscribeTotal, scopeType).incrementAndGet();
        }
    }

    public void recordUnsubscribe(String scopeType) {
        if (scopeType != null && !scopeType.isEmpty()) {
            counter(unsubscribeTotal, scopeType).incrementAndGet();
        }
    }

    public void recordSubscribeDenied(String scopeType) {
        if (scopeType != null && !scopeType.isEmpty()) {
            counter(subscribeDeniedTotal, scopeType).incrementAndGet();
        }
    }

    public void incRoom(String scopeType) {
        if (scopeType != null && !scopeType.isEmpty()) {
            counter(scopeRooms, scopeType).incrementAndGet();
        }
    }

    public void decRoom(String scopeType) {
        if (scopeType != null && !scopeType.isEmpty()) {
            counter(scopeRooms, scopeType).decrementAndGet();
        }
    }

    public void configureRelay(String node, String mode, int shards, boolean connected) {
        nodeId.set(node == null ? "" : node);
        relayMode.set(mode == null ? "local" : mode);
        relayShards.set(Math.max(0, shards));
        redisConnected.set(connected);
    }

    public void setRedisConnected(boolean connected) {
        redisConnected.set(connected);
    }

    public void recordXAddSuccess(long lagMicros) {
        redisXAddTotal.incrementAndGet();
        redisLastXAddLagMicros.set(Math.max(0L, lagMicros));
    }

    public void recordXAddError(String error) {
        redisXAddErrors.incrementAndGet();
        if (error != null && !error.isEmpty()) {
            redisLastError.set(error);
        }
    }

    public void recordXRead(long count) {
        if (count > 0) {
            redisXReadTotal.addAndGet(count);
        }
    }

    public void recordXReadError(String error) {
        redisXReadErrors.incrementAndGet();
        if (error != null && !error.isEmpty()) {
            redisLastError.set(error);
        }
    }

    void recordAck(long count) {
        redisAckTotal.addAndGet(count);
    }

    void recordMirror(boolean primary, boolean secondary) {
        if (!primary) redisMirrorPrimaryErrors.incrementAndGet();
        if (!secondary) redisMirrorSecondaryErrors.incrementAndGet();
        if (primary != secondary) redisMirrorDivergenceTotal.incrementAndGet();
    }

    public void recordStreamTrimmed(long trimmed) {
        if (trimmed > 0) {
            redisStreamTrimmedTotal.addAndGet(trimmed);
        }
    }

    public void recordStreamMissing() {
        redisStreamMissingTotal.incrementAndGet();
    }

    public void recordRetentionError(String error) {
        redisRetentionErrors.incrementAndGet();
        if (error != null && !error.isEmpty()) {
            redisLastError.set(error);
        }
    }

    public void setStreamsWithoutTtl(long count) {
        redisStreamsWithoutTtl.set(Math.max(0L, count));
    }

    public void observeRedisStream(String stream, long entries, long pttlMillis) {
        redisStreams.put(stream, new StreamObservation(entries, pttlMillis));
    }

    void observeRedisServer(java.util.Properties info) {
        if (info == null) return;
        updateCounter(redisUsedMemoryBytes, info.getProperty("used_memory"));
        updateCounter(redisMaxMemoryBytes, info.getProperty("maxmemory"));
        updateCounter(redisEvictedKeys, info.getProperty("evicted_keys"));
    }

    private static void updateCounter(AtomicLong counter, String value) {
        if (value == null) return;
        try {
            counter.set(Long.parseLong(value));
        } catch (NumberFormatException ignored) {
            // Keep the last valid reading if the provider reports a different INFO format.
        }
    }

    public long activeConnections() {
        return activeConnections.get();
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("connects_total", connectsTotal.get());
        root.put("disconnects_total", disconnectsTotal.get());
        root.put("active_connections", activeConnections.get());
        root.put("slow_evictions_total", slowEvictionsTotal.get());
        root.put("messages_sent_total", messagesSentTotal.get());
        root.put("messages_dropped_total", messagesDroppedTotal.get());
        root.put("membership_removals_dropped_total", membershipRemovalsDroppedTotal.get());
        root.put("inbound_too_large_total", inboundTooLargeTotal.get());
        root.put("events_sent_by_type", snapshotMap(eventSent));
        root.put("subscribes_total", snapshotMap(subscribeTotal));
        root.put("unsubscribes_total", snapshotMap(unsubscribeTotal));
        root.put("subscribe_denied_total", snapshotMap(subscribeDeniedTotal));
        root.put("active_scope_rooms", snapshotMap(scopeRooms));

        Map<String, Object> streamsOut = new TreeMap<>();
        redisStreams.forEach((k, v) -> streamsOut.put(k, v.toMap()));

        Map<String, Object> redis = new LinkedHashMap<>();
        redis.put("connected", redisConnected.get());
        redis.put("mode", relayMode.get());
        redis.put("shards", relayShards.get());
        redis.put("node_id", nodeId.get());
        redis.put("xadd_total", redisXAddTotal.get());
        redis.put("xadd_errors", redisXAddErrors.get());
        redis.put("xread_total", redisXReadTotal.get());
        redis.put("xread_errors", redisXReadErrors.get());
        redis.put("ack_total", redisAckTotal.get());
        redis.put("last_xadd_lag_micros", redisLastXAddLagMicros.get());
        redis.put("mirror_primary_errors", redisMirrorPrimaryErrors.get());
        redis.put("mirror_secondary_errors", redisMirrorSecondaryErrors.get());
        redis.put("mirror_divergence_total", redisMirrorDivergenceTotal.get());
        redis.put("stream_trimmed_total", redisStreamTrimmedTotal.get());
        redis.put("stream_missing_total", redisStreamMissingTotal.get());
        redis.put("retention_errors", redisRetentionErrors.get());
        redis.put("streams_without_ttl", redisStreamsWithoutTtl.get());
        redis.put("used_memory_bytes", redisUsedMemoryBytes.get());
        redis.put("max_memory_bytes", redisMaxMemoryBytes.get());
        redis.put("evicted_keys", redisEvictedKeys.get());
        redis.put("streams", streamsOut);
        redis.put("last_error", redisLastError.get());
        root.put("redis", redis);

        root.put("daemonws", daemonSnapshot());
        return root;
    }

    private static AtomicLong counter(ConcurrentHashMap<String, AtomicLong> map, String key) {
        return map.computeIfAbsent(key, ignored -> new AtomicLong());
    }

    private static Map<String, Long> snapshotMap(ConcurrentHashMap<String, AtomicLong> map) {
        Map<String, Long> sorted = new TreeMap<>();
        map.forEach((k, v) -> sorted.put(k, v.get()));
        return sorted;
    }
}
