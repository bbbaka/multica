package ai.multica.server.ws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import ai.multica.server.channels.delivery.WecomRelayFrame;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisConnectionFactory;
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

    @Test
    void privateTransportsLoopBackToTheirOwnConsumersWithoutClientFrames() throws Exception {
        String prefix = "test:relay:" + UUID.randomUUID() + ":";
        var keys = new StringRedisSerializer() {
            @Override public byte[] serialize(String value) {
                return super.serialize(prefix + value);
            }
        };
        var redis = new StringRedisTemplate(factory);
        redis.setKeySerializer(keys);
        redis.setStringSerializer(keys);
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
