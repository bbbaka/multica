package ai.multica.server.ws;

import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;
import io.lettuce.core.XTrimArgs;
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Share the replay window and expiry policy across the sharded and per-room streams. */
final class RelayStreamRetention {
    private final StringRedisTemplate redis;
    private final RealtimeMetrics metrics;
    private final Duration trimHorizon;
    private final long ttlMillis;
    private final long refreshNanos;
    private final Map<String, Long> refreshed = new ConcurrentHashMap<>();
    private final Set<String> present = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> generations = new ConcurrentHashMap<>();

    // Only the maintenance thread walks the legacy keyspace.
    private ScanCursor cursor = ScanCursor.INITIAL;
    private final Set<String> scanned = new HashSet<>();
    private final Set<String> missingExpiry = new HashSet<>();

    RelayStreamRetention(StringRedisTemplate redis, RealtimeMetrics metrics, Duration trimHorizon,
            Duration refresh, Duration ttl) {
        this.redis = redis;
        this.metrics = metrics;
        this.trimHorizon = trimHorizon;
        this.ttlMillis = ttl.isZero() ? 0 : Math.max(1, ttl.toMillis());
        this.refreshNanos = Math.max(1, refresh.toNanos());
    }

    long ttlMillis() {
        return ttlMillis;
    }

    long generation(String stream) {
        return generations.getOrDefault(stream, 0L);
    }

    void appended(RedisConnection connection, String stream, byte[] key) {
        if (stream.startsWith("ws:relay:shard:")) present.add(stream);
        if (ttlMillis == 0) return;
        long now = System.nanoTime();
        Long last = refreshed.putIfAbsent(stream, now);
        if (last != null && (now - last < refreshNanos || !refreshed.replace(stream, last, now))) return;
        try {
            if (!Boolean.TRUE.equals(connection.keyCommands().pExpire(key, ttlMillis))) refreshed.remove(stream, now);
        } catch (RuntimeException e) {
            // XADD has already succeeded. A missing expiry can be repaired on the next sweep.
            refreshed.remove(stream, now);
            metrics.recordRetentionError(e.getClass().getSimpleName());
        }
    }

    void maintain(int shards, LegacyScopeReaders legacy) {
        Instant now = Instant.now();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        String minId = Math.max(0, now.minus(trimHorizon).toEpochMilli()) + "-0";
        int withoutTtl = 0;
        for (int i = 0; i < shards; i++) {
            if (System.nanoTime() >= deadline) return;
            String stream = "ws:relay:shard:" + i;
            try {
                if (!Boolean.TRUE.equals(redis.hasKey(stream))) {
                    if (present.remove(stream)) {
                        generations.merge(stream, 1L, Long::sum);
                        refreshed.remove(stream);
                        metrics.recordStreamMissing();
                    }
                    metrics.observeRedisStream(stream, 0, -2);
                    continue;
                }
                present.add(stream);
                long ttl = trimAndReconcile(stream, minId);
                if (ttlMillis > 0 && ttl == -1) withoutTtl++;
                Long length = redis.opsForStream().size(stream);
                metrics.observeRedisStream(stream, length == null ? 0 : length, ttl);
            } catch (RuntimeException e) {
                metrics.recordRetentionError(e.getClass().getSimpleName());
            }
        }
        if (legacy != null) {
            try {
                maintainRooms(legacy, minId, now, deadline);
            } catch (RuntimeException e) {
                metrics.recordRetentionError(e.getClass().getSimpleName());
            }
            long oldest = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(ttlMillis);
            refreshed.entrySet().removeIf(entry -> entry.getValue() < oldest);
        }
        metrics.setStreamsWithoutTtl(withoutTtl + missingExpiry.size());
        if (shards > 0 && System.nanoTime() < deadline) {
            observeServer("memory");
            observeServer("stats");
        }
    }

    private void maintainRooms(LegacyScopeReaders legacy, String minId, Instant now, long deadline) {
        Set<String> local = new HashSet<>();
        for (var scope : legacy.activeScopes()) {
            if (System.nanoTime() >= deadline) return;
            String stream = LegacyScopeReaders.stream(scope);
            local.add(stream);
            maintainRoom(stream, minId);
            redis.opsForZSet().removeRangeByScore(LegacyScopeReaders.nodes(scope),
                    Double.NEGATIVE_INFINITY, now.getEpochSecond());
        }
        // One SCAN page per pass includes idle rooms left behind by older servers.
        var serializer = redis.getStringSerializer();
        var args = new ScanArgs().match(serializer.serialize("ws:scope:*:stream")).limit(128);
        var page = execute(commands -> commands.scan(cursor, args));
        for (byte[] key : page.getKeys()) {
            if (System.nanoTime() >= deadline) return;
            String stream = serializer.deserialize(key);
            if (stream != null && !local.contains(stream)) maintainRoom(stream, minId);
        }
        cursor = page;
        if (cursor.isFinished()) {
            missingExpiry.retainAll(scanned);
            scanned.clear();
            cursor = ScanCursor.INITIAL;
        }
    }

    private void maintainRoom(String stream, String minId) {
        scanned.add(stream);
        try {
            long ttl = trimAndReconcile(stream, minId);
            if (ttlMillis > 0 && ttl == -1) missingExpiry.add(stream);
            else missingExpiry.remove(stream);
        } catch (RuntimeException e) {
            metrics.recordRetentionError(e.getClass().getSimpleName());
        }
    }

    private long trimAndReconcile(String stream, String minId) {
        byte[] key = redis.getStringSerializer().serialize(stream);
        try {
            metrics.recordStreamTrimmed(execute(commands -> commands.xtrim(key, XTrimArgs.Builder.minId(minId))));
        } catch (RuntimeException e) {
            metrics.recordRetentionError(e.getClass().getSimpleName());
        }
        Long ttl = redis.getExpire(stream, TimeUnit.MILLISECONDS);
        if (ttl == null || ttl == -2) return -2;
        if (ttlMillis == 0) {
            refreshed.remove(stream);
            if (ttl == -1) return -1;
            return Boolean.TRUE.equals(redis.persist(stream)) ? -1 : -2;
        }
        if (ttl != -1) return ttl;
        try {
            if (!Boolean.TRUE.equals(redis.expire(stream, ttlMillis, TimeUnit.MILLISECONDS))) return -2;
            refreshed.put(stream, System.nanoTime());
            return ttlMillis;
        } catch (RuntimeException e) {
            metrics.recordRetentionError(e.getClass().getSimpleName());
            return -1;
        }
    }

    // Spring Data's XTRIM overloads only support MAXLEN and its SCAN iterator may consume many pages.
    @SuppressWarnings("unchecked")
    private <T> T execute(Function<RedisClusterAsyncCommands<byte[], byte[]>, RedisFuture<T>> operation) {
        return redis.execute((RedisCallback<T>) connection -> {
            var commands = (RedisClusterAsyncCommands<byte[], byte[]>) connection.getNativeConnection();
            return LettuceFutures.awaitOrCancel(operation.apply(commands), 2, TimeUnit.SECONDS);
        });
    }

    private void observeServer(String section) {
        try {
            metrics.observeRedisServer(redis.execute((RedisCallback<java.util.Properties>)
                    connection -> connection.serverCommands().info(section)));
        } catch (RuntimeException ignored) {
            // INFO can be restricted independently of stream command access.
        }
    }
}
