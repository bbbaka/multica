package ai.multica.server.workers;

import ai.multica.server.workers.CronJob.Plan;
import ai.multica.server.workers.CronJob.Result;
import ai.multica.server.workers.CronJob.Run;
import ai.multica.server.workers.CronLeases.Lease;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_WORKERS", havingValue = "true")
final class CronScheduler implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(CronScheduler.class);
    private final CronLeases leases;
    private final List<CronJob> jobs;
    private final String runner = "java-" + UUID.randomUUID();
    private volatile Thread loop;

    CronScheduler(CronLeases leases, List<CronJob> jobs) {
        this.leases = leases;
        this.jobs = List.copyOf(jobs);
        if (jobs.stream().map(CronJob::name).distinct().count() != jobs.size()) {
            throw new IllegalArgumentException("Duplicate cron job name");
        }
    }

    @Override
    public synchronized void start() {
        if (isRunning()) return;
        loop = Thread.ofVirtual().name("multica-scheduler").unstarted(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                long start = System.nanoTime();
                try {
                    tick();
                } catch (RuntimeException e) {
                    LOG.warn("Scheduler tick failed ({})", e.getClass().getSimpleName());
                }
                try {
                    TimeUnit.NANOSECONDS.sleep(Math.max(0, TimeUnit.SECONDS.toNanos(30) - (System.nanoTime() - start)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        loop.start();
    }

    @Override
    public synchronized void stop() {
        if (!isRunning()) return;
        loop.interrupt();
        try {
            loop.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return loop != null && loop.isAlive();
    }

    void tick() {
        Instant now = leases.now();
        for (var job : jobs) {
            if (Thread.currentThread().isInterrupted()) return;
            try {
                leases.expire(job.name(), now);
                var plans = job.planner().plans(now, scope -> leases.latest(job.name(), scope));
                for (var plan : plans) {
                    if (Thread.currentThread().isInterrupted()) return;
                    leases.claim(job.name(), plan, job.policy(), now, runner)
                            .ifPresent(lease -> run(job, plan, lease));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                LOG.warn("Scheduler job {} failed ({})", job.name(), e.getClass().getSimpleName());
            }
        }
    }

    private void run(CronJob job, Plan plan, Lease lease) {
        var policy = job.policy();
        Runnable heartbeat = () -> {
            if (Thread.currentThread().isInterrupted()) throw new CancellationException();
            if (!leases.heartbeat(lease, policy)) throw new LeaseLost();
        };
        var input = new Run(plan, lease.attempt(), runner, heartbeat);
        var task = new FutureTask<>(() -> job.handler().execute(input));
        long start = System.nanoTime();
        Thread.ofVirtual().name("cron-" + job.name()).start(task);
        String code;
        String message;
        try {
            var result = await(task, start, policy, heartbeat);
            leases.success(lease, elapsed(start), result);
            return;
        } catch (LeaseLost e) {
            return;
        } catch (TimeoutException e) {
            code = "run_timeout";
            message = "context deadline exceeded";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            code = "canceled";
            message = "context canceled";
        } catch (ExecutionException | IllegalArgumentException e) {
            Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
            if (cause instanceof LeaseLost) return;
            code = cause instanceof CancellationException || cause instanceof InterruptedException ? "canceled"
                    : cause instanceof Error ? "handler_panic" : "handler_error";
            // SQL and upstream exceptions may contain credentials or payloads.
            message = cause.getClass().getSimpleName();
        } finally {
            task.cancel(true);
        }
        if (leases.failure(lease, policy, elapsed(start), code, message)) {
            LOG.warn("Job {} attempt {} failed ({})", job.name(), lease.attempt(), code);
        }
    }

    private static Result await(FutureTask<Result> task, long start, CronJob.Policy policy, Runnable heartbeat)
            throws TimeoutException, ExecutionException, InterruptedException {
        for (;;) {
            long remaining = policy.timeout().toNanos() - (System.nanoTime() - start);
            if (remaining <= 0) throw new TimeoutException();
            try {
                return task.get(Math.min(remaining, policy.heartbeat().toNanos()), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                if (System.nanoTime() - start >= policy.timeout().toNanos()) throw e;
                try {
                    heartbeat.run();
                } catch (org.springframework.dao.DataAccessException transientFailure) {
                    LOG.warn("Scheduler heartbeat unavailable ({})", transientFailure.getClass().getSimpleName());
                }
            }
        }
    }

    private static long elapsed(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private static final class LeaseLost extends RuntimeException {}
}
