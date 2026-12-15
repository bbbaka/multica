package ai.multica.server.workers;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/** Plans and results for the shared sys_cron_executions protocol. */
public record CronJob(String name, Policy policy, Planner planner, Handler handler) {
    public record Scope(String kind, String id) {
        public static final Scope GLOBAL = new Scope("global", "global");
    }

    public record Plan(Scope scope, Instant time) {}

    public record Latest(Instant time, String status, int attempt, int maxAttempts, Instant retryAt) {
        public boolean retryEligible(Instant now) {
            return "FAILED".equals(status) && attempt < maxAttempts && (retryAt == null || !retryAt.isAfter(now));
        }
    }

    public record Policy(Duration timeout, Duration stale, Duration heartbeat, List<Duration> retryDelays) {
        public Policy {
            retryDelays = List.copyOf(retryDelays);
            if (!timeout.isPositive() || !heartbeat.isPositive() || heartbeat.compareTo(stale) >= 0
                    || retryDelays.stream().anyMatch(Duration::isNegative)) {
                throw new IllegalArgumentException("Invalid scheduler policy");
            }
        }

        public static Policy seconds(long timeout, long stale, long heartbeat, long... retries) {
            return new Policy(Duration.ofSeconds(timeout), Duration.ofSeconds(stale), Duration.ofSeconds(heartbeat),
                    Arrays.stream(retries).mapToObj(Duration::ofSeconds).toList());
        }

        int attempts() {
            return 1 + retryDelays.size();
        }
    }

    @FunctionalInterface
    public interface Planner {
        List<Plan> plans(Instant now, Function<Scope, Optional<Latest>> latest) throws Exception;
    }

    @FunctionalInterface
    public interface Handler {
        Result execute(Run run) throws Exception;
    }

    public record Run(Plan plan, int attempt, String runner, Runnable heartbeat) {}

    public record Result(long rows, Map<String, ?> details) {
        public static Result rows(long count) {
            return new Result(count, Map.of());
        }
    }

    public static CronJob global(String name, Duration cadence, Duration delay, Policy policy, Handler handler) {
        if (cadence.getSeconds() <= 0 || cadence.getNano() != 0 || delay.isNegative()) {
            throw new IllegalArgumentException("Expected a positive whole-second cadence and a non-negative delay");
        }
        return new CronJob(name, policy, (now, latest) -> {
            long eligible = now.minus(delay).getEpochSecond();
            long bucket = eligible - Math.floorMod(eligible, cadence.getSeconds());
            return List.of(new Plan(Scope.GLOBAL, Instant.ofEpochSecond(bucket)));
        }, handler);
    }
}
