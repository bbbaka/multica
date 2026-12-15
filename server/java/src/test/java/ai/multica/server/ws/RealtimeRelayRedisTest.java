package ai.multica.server.ws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import ai.multica.server.channels.delivery.WecomRelayFrame;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.mock.env.MockEnvironment;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=${MULTICA_TEST_REDIS_URL}",
        "MULTICA_JAVA_FULL_REALTIME_HUB=false", "MULTICA_JAVA_REALTIME_RELAY=false",
        "JWT_SECRET=realtime-test", "COLLAB_INTERNAL_URL=", "ACCESS_ALLOWED_EMAILS="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_REDIS_URL", matches = ".+")
class RealtimeRelayRedisTest {
    @Autowired RedisConnectionFactory factory;
    @Autowired ObjectMapper json;

    private StringRedisTemplate isolatedRedis() {
        String prefix = "test:relay:" + UUID.randomUUID() + ":";
        var keys = new StringRedisSerializer() {
            @Override public byte[] serialize(String value) {
                return super.serialize(prefix + value);
            }
            @Override public String deserialize(byte[] value) {
                String key = super.deserialize(value);
                return key != null && key.startsWith(prefix) ? key.substring(prefix.length()) : key;
            }
        };
        var redis = new StringRedisTemplate(factory);
        redis.setKeySerializer(keys);
        redis.setStringSerializer(keys);
        return redis;
    }

    @Test
    void trimsExpiredEntriesAndRepairsOnlyMissingExpiriesIncludingIdleRooms() {
        var redis = isolatedRedis();
        var metrics = new RealtimeMetrics();
        var retention = new RelayStreamRetention(redis, metrics, Duration.ofMinutes(2), Duration.ofSeconds(30),
                Duration.ofMinutes(15));
        var scope = new ClientRealtimeHub.ScopeKey("issue", UUID.randomUUID().toString());
        var legacy = mock(LegacyScopeReaders.class);
        org.mockito.Mockito.when(legacy.activeScopes()).thenReturn(Set.of(scope));
        String shard = "ws:relay:shard:0";
        String active = LegacyScopeReaders.stream(scope);
        String idle = "ws:scope:user:" + UUID.randomUUID() + ":stream";
        String nodes = LegacyScopeReaders.nodes(scope);
        String unrelated = "ws:unrelated:stream";
        try {
            for (String stream : List.of(shard, active, idle, unrelated)) {
                redis.opsForStream().add(MapRecord.create(stream, Map.of("payload", "old")).withId(RecordId.of("1-0")));
                redis.opsForStream().add(stream, Map.of("payload", "current"));
            }
            redis.expire(active, Duration.ofMinutes(5));
            redis.opsForZSet().add(nodes, "expired", 1);
            redis.opsForZSet().add(nodes, "connected", System.currentTimeMillis() / 1000 + 120);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                retention.maintain(1, legacy);
                assertThat(redis.opsForStream().size(idle)).isEqualTo(1);
            });
            assertThat(redis.opsForZSet().range(nodes, 0, -1)).containsExactly("connected");
            assertThat(redis.opsForStream().size(unrelated)).isEqualTo(2);
            assertThat(redis.getExpire(unrelated)).isEqualTo(-1);
            assertThat(redis.getExpire(active)).isBetween(1L, 300L);
            assertThat(redis.getExpire(shard)).isBetween(301L, 900L);
            assertThat(redis.getExpire(idle)).isBetween(301L, 900L);
            var status = json.valueToTree(metrics.snapshot()).get("redis");
            assertThat(status.path("stream_trimmed_total").asLong()).isEqualTo(3);
            assertThat(status.at("/streams/ws:relay:shard:0/entries").asLong()).isEqualTo(1);
            assertThat(status.path("used_memory_bytes").asLong()).isPositive();
            assertThat(status.path("retention_errors").asLong()).isZero();
            assertThat(status.path("streams_without_ttl").asLong()).isZero();

            var rollback = new RelayStreamRetention(redis, metrics, Duration.ofMinutes(2),
                    Duration.ofSeconds(30), Duration.ZERO);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                rollback.maintain(1, legacy);
                assertThat(redis.getExpire(idle)).isEqualTo(-1);
            });
            assertThat(redis.getExpire(shard)).isEqualTo(-1);
            assertThat(redis.getExpire(active)).isEqualTo(-1);
            assertThat(json.valueToTree(metrics.snapshot()).at("/redis/streams_without_ttl").asLong()).isZero();
        } finally {
            redis.delete(List.of(shard, active, idle, unrelated, nodes));
        }
    }

    @Test
    void recoversFromAnExpiredShardEvenIfItsPreviousCursorIsAheadOfTheRedisClock() throws Exception {
        var redis = isolatedRedis();
        var metrics = new RealtimeMetrics();
        var events = new LinkedBlockingQueue<Object>();
        var env = new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true")
                .withProperty("REDIS_URL", "redis://localhost:1")
                .withProperty("REALTIME_RELAY_SHARDS", "1")
                .withProperty("REALTIME_RELAY_XREAD_BLOCK", "100ms")
                .withProperty("REALTIME_RELAY_STREAM_TTL_ENABLED", "true")
                .withProperty("REALTIME_RELAY_MAINTENANCE_INTERVAL", "100ms");
        var relay = new ShardedRedisRealtimeRelay(redis, mock(ClientRealtimeHub.class), metrics, json, events::add, env);
        String stream = "ws:relay:shard:0";
        String runtime = UUID.randomUUID().toString();
        try {
            var ahead = RecordId.of((System.currentTimeMillis() + 600_000) + "-0");
            redis.opsForStream().add(MapRecord.create(stream, Map.of("scope", "daemon_runtime", "scope_id", runtime,
                    "event_id", "before", "payload_json", "{}")).withId(ahead));
            relay.start();
            assertThat(relay.isRunning()).isTrue();
            assertThat(((DaemonRelayFrame) events.poll(30, TimeUnit.SECONDS)).eventId()).isEqualTo("before");
            await().atMost(Duration.ofSeconds(30)).until(() -> redis.getExpire(stream) > 0);
            redis.delete(stream);
            await().atMost(Duration.ofSeconds(30)).until(() ->
                    json.valueToTree(metrics.snapshot()).at("/redis/stream_missing_total").asLong() == 1);
            assertThat(relay.publish("after", "daemon:pending_work", "daemon_runtime", runtime, "", "", "{}")).isTrue();
            assertThat(((DaemonRelayFrame) events.poll(30, TimeUnit.SECONDS)).eventId()).isEqualTo("after");
            assertThat(redis.getExpire(stream)).isPositive();
            relay.stop();
            assertThat(relay.isRunning()).isFalse();
            var status = json.valueToTree(metrics.snapshot()).get("redis");
            assertThat(status.path("stream_missing_total").asLong()).isEqualTo(1);
            assertThat(status.path("xread_errors").asLong()).isZero();
            assertThat(status.path("retention_errors").asLong()).isZero();
        } finally {
            relay.destroy();
            redis.delete(stream);
            redis.delete("ws:node:" + json.valueToTree(metrics.snapshot()).at("/redis/node_id").asText() + ":heartbeat");
        }
    }

    @Test
    void privateTransportsLoopBackToTheirOwnConsumersWithoutClientFrames() throws Exception {
        var redis = isolatedRedis();
        var env = new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true")
                .withProperty("REDIS_URL", "redis://localhost:1")
                .withProperty("REALTIME_RELAY_SHARDS", "1")
                .withProperty("REALTIME_RELAY_STREAM_TTL_ENABLED", "true");
        var hub = mock(ClientRealtimeHub.class);
        var events = new LinkedBlockingQueue<Object>();
        var metrics = new RealtimeMetrics();
        var relay = new ShardedRedisRealtimeRelay(redis, hub, metrics, json, events::add, env);
        String stream = "ws:relay:shard:0";
        String channel = UUID.randomUUID().toString();
        String runtime = UUID.randomUUID().toString();
        String replyId = UlidGenerator.next();
        String hintId = UlidGenerator.next();
        try {
            relay.start();
            assertThat(relay.publish(replyId, "test:reply", "wecom_outbound", channel, "", "",
                    "{\"type\":\"test:reply\",\"payload\":{\"event_id\":\"nested\"}}")).isTrue();
            assertThat(relay.publish(hintId, "daemon:pending_work", "daemon_runtime", runtime, "", "",
                    "{\"type\":\"daemon:pending_work\"}")).isTrue();
            var reply = (WecomRelayFrame) events.poll(30, TimeUnit.SECONDS);
            var hint = (DaemonRelayFrame) events.poll(30, TimeUnit.SECONDS);
            assertThat(reply.scopeId()).isEqualTo(channel);
            assertThat(reply.eventId()).isEqualTo(replyId);
            assertThat(json.readTree(reply.payloadJson()).path("event_id").asText()).isEqualTo(replyId);
            assertThat(json.readTree(reply.payloadJson()).at("/payload/event_id").asText()).isEqualTo("nested");
            assertThat(hint.scopeId()).isEqualTo(runtime);
            assertThat(hint.eventId()).isEqualTo(hintId);
            assertThat(redis.opsForStream().size(stream)).isEqualTo(2L);
            assertThat(redis.getExpire(stream)).isPositive();
            verifyNoInteractions(hub);
        } finally {
            relay.destroy();
            redis.delete(stream);
            redis.delete("ws:node:" + json.valueToTree(metrics.snapshot()).at("/redis/node_id").asText() + ":heartbeat");
        }
    }
}
