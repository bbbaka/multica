package ai.multica.server.workers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_WORKERS", havingValue = "true")
final class ReplicaWorkers implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaWorkers.class);
    private final List<ReplicaJob> jobs;
    private final List<Thread> loops = new ArrayList<>();
    private volatile boolean running;

    ReplicaWorkers(List<ReplicaJob> jobs) {
        this.jobs = List.copyOf(jobs);
        if (jobs.stream().map(ReplicaJob::name).distinct().count() != jobs.size()) {
            throw new IllegalArgumentException("Duplicate replica worker name");
        }
    }

    @Override
    public synchronized void start() {
        if (running) return;
        running = true;
        for (var job : jobs) {
            loops.add(Thread.ofVirtual().name("loop-" + job.name()).start(() -> loop(job)));
        }
    }

    private void loop(ReplicaJob job) {
        Thread action = null;
        long deadline = 0;
        try {
            Thread.sleep(job.initialDelay());
            int remainingRuns = job.runLimit();
            while (running && !Thread.currentThread().isInterrupted()) {
                long start = System.nanoTime();
                deadline = start + job.timeout().toNanos();
                action = Thread.ofVirtual().name("worker-" + job.name()).start(() -> {
                    try {
                        job.action().run();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    } catch (Exception e) {
                        LOG.warn("Worker {} failed ({})", job.name(), e.getClass().getSimpleName());
                    }
                });
                if (!action.join(job.timeout())) {
                    LOG.warn("Worker {} exceeded its time budget", job.name());
                    action.interrupt();
                    // Even a task stuck inside a driver must finish before its next iteration starts.
                    action.join();
                }
                if (remainingRuns > 0 && --remainingRuns == 0) break;
                long remaining = job.interval().toNanos() - (System.nanoTime() - start);
                if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
            }
        } catch (InterruptedException stop) {
            if (action != null && action.isAlive()) {
                try {
                    // Interrupting a virtual thread in JDBC closes the socket. Let a short query finish first.
                    long drain = Math.min(deadline - System.nanoTime(), TimeUnit.SECONDS.toNanos(1));
                    if (drain <= 0 || !action.join(Duration.ofNanos(drain))) {
                        action.interrupt();
                        action.join(Duration.ofSeconds(3));
                    }
                } catch (InterruptedException ignored) {
                    action.interrupt();
                }
            }
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public synchronized void stop() {
        running = false;
        loops.forEach(Thread::interrupt);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        for (Thread loop : loops) {
            try {
                long remaining = end - System.nanoTime();
                if (remaining > 0) loop.join(Duration.ofNanos(remaining));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        loops.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 4096;
    }
}
