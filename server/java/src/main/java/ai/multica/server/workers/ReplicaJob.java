package ai.multica.server.workers;

import java.time.Duration;

/** Per-instance work. Each handler must coordinate its own database or installation leases. */
public record ReplicaJob(String name, Duration initialDelay, Duration interval, Duration timeout, int runLimit, Action action) {
    public ReplicaJob(String name, Duration initialDelay, Duration interval, Duration timeout, Action action) {
        this(name, initialDelay, interval, timeout, 0, action);
    }

    public ReplicaJob {
        if (name == null || name.isBlank() || initialDelay.isNegative() || !interval.isPositive()
                || !timeout.isPositive() || runLimit < 0 || action == null) {
            throw new IllegalArgumentException("Invalid replica job");
        }
    }

    @FunctionalInterface
    public interface Action {
        void run() throws Exception;
    }
}
