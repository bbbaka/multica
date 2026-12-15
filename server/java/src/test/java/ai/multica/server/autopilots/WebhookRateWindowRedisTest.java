package ai.multica.server.autopilots;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=${MULTICA_TEST_REDIS_URL}",
        "MULTICA_CLOUD_URL=", "JWT_SECRET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_REDIS_URL", matches = ".+")
class WebhookRateWindowRedisTest {
    @Autowired ApplicationContext context;
    @Autowired AutopilotQuotaService quota;
    @Autowired StringRedisTemplate redis;

    @Test
    void replicasShareOneAtomicWindowWithNanosecondGoEntries() throws Exception {
        var peer = context.getAutowireCapableBeanFactory().createBean(AutopilotQuotaService.class);
        UUID trigger = UUID.randomUUID();
        String key = "mul:webhook:rate:" + trigger;
        var barrier = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            double now = System.currentTimeMillis() * 1_000_000d;
            redis.opsForZSet().add(key, "go-live", now);
            redis.opsForZSet().add(key, "go-expired", now - 65_000_000_000d);
            var results = new ArrayList<Future<Long>>();
            for (int i = 0; i < 90; i++) {
                var caller = i % 2 == 0 ? quota : peer;
                results.add(pool.submit(() -> {
                    barrier.await();
                    return caller.webhookTriggerDelay(trigger);
                }));
            }
            barrier.countDown();
            int allowed = 0;
            for (var response : results) {
                long delay = response.get();
                if (delay == 0) allowed++;
                else assertThat(delay).isBetween(1L, 60L);
            }
            assertThat(allowed).isEqualTo(59);
            assertThat(redis.opsForZSet().zCard(key)).isEqualTo(60L);
            assertThat(redis.opsForZSet().score(key, "go-expired")).isNull();
            assertThat(redis.opsForZSet().rangeWithScores(key, 0, -1))
                    .allMatch(value -> value.getScore() > 1_000_000_000_000_000_000d);
            assertThat(redis.getExpire(key)).isBetween(1L, 120L);
        } finally {
            redis.delete(key);
        }
    }
}
