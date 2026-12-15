package ai.multica.server.workers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.workers.CronJob.Plan;
import ai.multica.server.workers.CronJob.Policy;
import ai.multica.server.workers.CronJob.Result;
import ai.multica.server.workers.CronJob.Scope;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "JWT_SECRET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class CronLeasesDatabaseTest {
    @Autowired CronLeases leases;
    @Autowired ApplicationContext context;
    @Autowired JdbcClient jdbc;
    private final String name = "test-" + UUID.randomUUID();
    private final Plan plan = new Plan(Scope.GLOBAL, Instant.parse("2026-01-01T13:00:00Z"));
    private final Policy policy = Policy.seconds(45, 60, 10, 30, 120);

    @AfterEach
    void cleanup() {
        jdbc.sql("DELETE FROM sys_cron_executions WHERE job_name=?").param(name).update();
    }

    @Test
    void workersDefaultToOff() {
        assertThat(context.getBeansOfType(CronScheduler.class)).isEmpty();
    }

    @Test
    void concurrentClaimHasOnlyOneWinnerWithUuidV7() throws Exception {
        Instant now = leases.now();
        var ready = new CountDownLatch(16);
        var start = new CountDownLatch(1);
        var attempts = new ArrayList<Future<Optional<CronLeases.Lease>>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 16; i++) {
                String runner = "runner-" + i;
                attempts.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return leases.claim(name, plan, policy, now, runner);
                }));
            }
            ready.await();
            start.countDown();
            var winners = new ArrayList<CronLeases.Lease>();
            for (var attempt : attempts) attempt.get().ifPresent(winners::add);
            assertThat(winners).singleElement().satisfies(lease -> {
                assertThat(lease.id().version()).isEqualTo(7);
                assertThat(lease.attempt()).isOne();
                assertThat(leases.heartbeat(lease, policy)).isTrue();
            });
        }
    }

    @Test
    void takeoverRotatesTokenAndFencesOldHeartbeatsAndTerminalWrites() {
        var now = leases.now();
        var first = leases.claim(name, plan, policy, now, "first").orElseThrow();
        assertThat(leases.claim(name, plan, policy, now.plusSeconds(60), "second")).isEmpty();
        var second = leases.claim(name, plan, policy, now.plusSeconds(61), "second").orElseThrow();
        assertThat(second.id()).isEqualTo(first.id());
        assertThat(second.token()).isNotEqualTo(first.token());
        assertThat(second.attempt()).isEqualTo(2);
        assertThat(leases.heartbeat(first, policy)).isFalse();
        assertThat(leases.success(first, 1, Result.rows(999))).isFalse();
        assertThat(leases.failure(first, policy, 1, "canceled", "lost")).isFalse();
        assertThat(leases.success(second, 7, new Result(42, Map.of("marker", "done")))).isTrue();
        assertThat(leases.failure(second, policy, 1, "canceled", "late")).isFalse();
        assertThat(leases.claim(name, plan, policy, now.plusSeconds(500), "late")).isEmpty();
        assertThat(jdbc.sql("SELECT result->>'marker' FROM sys_cron_executions WHERE id=? AND rows_affected=42")
                .param(first.id()).query(String.class).single()).isEqualTo("done");
    }

    @Test
    void staleClosureAndRetryDelayAreBoundedByAttemptLimit() {
        var now = leases.now();
        var first = leases.claim(name, plan, policy, now, "runner").orElseThrow();
        assertThat(leases.expire(name, now.plusSeconds(60))).isZero();
        assertThat(leases.expire(name, now.plusSeconds(61))).isOne();
        var stale = leases.latest(name, plan.scope()).orElseThrow();
        assertThat(stale.retryEligible(now)).isTrue();
        assertThat(leases.heartbeat(first, policy)).isFalse();
        var second = leases.claim(name, plan, policy, now.plusSeconds(61), "runner").orElseThrow();
        assertThat(leases.failure(second, policy, 5, "handler_error", "一".repeat(2000))).isTrue();
        var retry = leases.latest(name, plan.scope()).orElseThrow();
        assertThat(retry.retryEligible(retry.retryAt().minusMillis(1))).isFalse();
        assertThat(leases.claim(name, plan, policy, retry.retryAt().minusMillis(1), "runner")).isEmpty();
        assertThat(jdbc.sql("SELECT octet_length(error_msg) FROM sys_cron_executions WHERE id=?")
                .param(first.id()).query(Integer.class).single()).isEqualTo(3999);
        var third = leases.claim(name, plan, policy, retry.retryAt(), "runner").orElseThrow();
        assertThat(leases.failure(third, policy, 2, "handler_error", "failed")).isTrue();
        assertThat(leases.latest(name, plan.scope()).orElseThrow().retryAt()).isNull();
        assertThat(leases.claim(name, plan, policy, now.plus(Duration.ofDays(1)), "runner")).isEmpty();
    }

    @Test
    void schedulerExecutesOncePerGridAndKeepsRunningAfterOneJobFails() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var bad = CronJob.global(name + "-bad", Duration.ofDays(1), Duration.ZERO, policy,
                run -> { throw new IllegalStateException("private details"); });
        var good = CronJob.global(name, Duration.ofDays(1), Duration.ofMinutes(5), policy, run -> {
            run.heartbeat().run();
            return Result.rows(calls.incrementAndGet());
        });
        try {
            var scheduler = new CronScheduler(leases, java.util.List.of(bad, good));
            scheduler.tick();
            scheduler.tick();
            assertThat(calls.get()).isOne();
            var failure = leases.latest(bad.name(), Scope.GLOBAL).orElseThrow();
            assertThat(failure.status()).isEqualTo("FAILED");
            assertThat(failure.retryAt()).isNotNull();
            assertThat(jdbc.sql("SELECT error_msg FROM sys_cron_executions WHERE job_name=?")
                    .param(bad.name()).query(String.class).single()).doesNotContain("private details");
            var successful = leases.latest(name, Scope.GLOBAL).orElseThrow();
            assertThat(successful.time().getEpochSecond() % 86400).isZero();
            assertThat(successful.status()).isEqualTo("SUCCESS");
        } finally {
            jdbc.sql("DELETE FROM sys_cron_executions WHERE job_name=?").param(bad.name()).update();
        }
    }

    @Test
    void resultPayloadHasAnEncodedByteLimit() {
        var lease = leases.claim(name, plan, policy, leases.now(), "runner").orElseThrow();
        assertThatThrownBy(() -> leases.success(lease, 1, new Result(1, Map.of("value", "é".repeat(8192)))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(leases.success(lease, 1, Result.rows(0))).isTrue();
    }
}
