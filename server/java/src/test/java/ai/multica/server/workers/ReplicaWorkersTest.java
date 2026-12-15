package ai.multica.server.workers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ReplicaWorkersTest {
    @Test
    void rejectsDuplicateWorkerNamesAndNonPositivePeriods() {
        var job = new ReplicaJob("same", Duration.ZERO, Duration.ofSeconds(1), Duration.ofSeconds(1), () -> {});
        assertThatThrownBy(() -> new ReplicaWorkers(List.of(job, job))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReplicaJob("bad", Duration.ZERO, Duration.ZERO, Duration.ofSeconds(1), () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void deadlineAndShutdownInterruptActiveWorkWithoutConcurrentReentry() throws Exception {
        var second = new CountDownLatch(1);
        var attempts = new AtomicInteger();
        var active = new AtomicInteger();
        var maximum = new AtomicInteger();
        var workers = new ReplicaWorkers(List.of(new ReplicaJob("fixture", Duration.ZERO,
                Duration.ofMillis(1), Duration.ofMillis(100), () -> {
                    maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
                    try {
                        if (attempts.incrementAndGet() == 2) second.countDown();
                        new CountDownLatch(1).await();
                    } finally {
                        active.decrementAndGet();
                    }
                })));
        try {
            workers.start();
            workers.start();
            assertThat(second.await(15, TimeUnit.SECONDS)).isTrue();
        } finally {
            workers.stop();
        }
        assertThat(workers.isRunning()).isFalse();
        assertThat(active).hasValue(0);
        assertThat(maximum).hasValue(1);
    }
}
