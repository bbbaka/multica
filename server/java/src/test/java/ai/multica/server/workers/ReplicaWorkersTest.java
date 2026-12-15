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
        assertThatThrownBy(() -> new ReplicaJob("bad", Duration.ZERO, Duration.ofSeconds(1), Duration.ofSeconds(1), -1, () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void backfillsStopAfterTheirConfiguredNumberOfAttempts() throws Exception {
        var attempts = new AtomicInteger();
        var done = new CountDownLatch(2);
        var workers = new ReplicaWorkers(List.of(new ReplicaJob("backfill", Duration.ZERO,
                Duration.ofMillis(10), Duration.ofSeconds(5), 2, () -> {
                    done.countDown();
                    if (attempts.incrementAndGet() == 1) throw new IllegalStateException("retry");
                })));
        try {
            workers.start();
            assertThat(done.await(15, TimeUnit.SECONDS)).isTrue();
            org.awaitility.Awaitility.await().during(Duration.ofMillis(200))
                    .untilAsserted(() -> assertThat(attempts).hasValue(2));
        } finally {
            workers.stop();
        }
    }

    @Test
    void shutdownLetsAnInFlightOperationCommitWithoutStartingAnother() throws Exception {
        var started = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        var completed = new AtomicInteger();
        var workers = new ReplicaWorkers(List.of(new ReplicaJob("short", Duration.ZERO,
                Duration.ofMillis(1), Duration.ofSeconds(30), () -> {
                    started.countDown();
                    finish.await();
                    completed.incrementAndGet();
                })));
        workers.start();
        try {
            assertThat(started.await(15, TimeUnit.SECONDS)).isTrue();
            Thread stopping = Thread.startVirtualThread(workers::stop);
            org.awaitility.Awaitility.await().pollInterval(Duration.ofMillis(5)).until(() -> !workers.isRunning());
            finish.countDown();
            stopping.join();
            assertThat(completed).hasValue(1);
        } finally {
            finish.countDown();
            workers.stop();
        }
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
