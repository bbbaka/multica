package ai.multica.server;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.metrics.IMetricsTracker;
import com.zaxxer.hikari.metrics.MetricsTrackerFactory;
import com.zaxxer.hikari.metrics.PoolStats;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class PoolActivity implements MetricsTrackerFactory, IMetricsTracker {
    private static final Logger LOG = LoggerFactory.getLogger(PoolActivity.class);
    private final LongAdder acquisitions = new LongAdder();
    private final LongAdder elapsed = new LongAdder();
    private final LongAdder timeouts = new LongAdder();

    @Override public IMetricsTracker create(String name, PoolStats stats) { return this; }

    @Override public void recordConnectionAcquiredNanos(long nanos) {
        acquisitions.increment();
        elapsed.add(nanos);
    }

    @Override public void recordConnectionTimeout() {
        timeouts.increment();
    }

    static void report(String role, HikariDataSource pool) {
        if (!(pool.getMetricsTrackerFactory() instanceof PoolActivity activity)) return;
        var stats = pool.getHikariPoolMXBean();
        if (stats == null) return;
        long count = activity.acquisitions.sumThenReset();
        long duration = activity.elapsed.sumThenReset();
        long timedOut = activity.timeouts.sumThenReset();
        int waiting = stats.getThreadsAwaitingConnection();
        boolean pressure = waiting > 0 || timedOut > 0;
        (pressure ? LOG.atWarn() : LOG.atInfo()).log(
                "db pool {} role={} max_conns={} total_conns={} acquired_conns={} idle_conns={} waiting_threads={} "
                        + "acquire_count_delta={} timeout_delta={} avg_acquire_ms={}",
                pressure ? "pressure" : "stats", role, pool.getMaximumPoolSize(), stats.getTotalConnections(),
                stats.getActiveConnections(), stats.getIdleConnections(), waiting, count, timedOut,
                count == 0 ? 0 : TimeUnit.NANOSECONDS.toMillis(duration) / count);
    }
}
