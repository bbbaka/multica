package ai.multica.server.workers;

import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.CronJob.Policy;
import ai.multica.server.workers.CronJob.Result;
import ai.multica.server.workers.CronJob.Run;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

@Configuration(proxyBeanMethods = false)
class StorageJobs {
    private static final int BATCH_SIZE = 5000;
    private static final Policy PRUNE = Policy.seconds(600, 900, 30, 60, 300);
    private final JdbcClient jdbc;

    StorageJobs(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Bean
    CronJob usageRollup() {
        return CronJob.global("rollup_task_usage_hourly", Duration.ofMinutes(5), Duration.ofMinutes(5),
                Policy.seconds(1500, 1800, 30, 60, 300), run -> {
                    var details = new LinkedHashMap<String, Object>();
                    details.put("advisory_lock_id", 4246);
                    watermark(details, "watermark_before");
                    long rows = jdbc.sql("SELECT rollup_task_usage_hourly()").query(Long.class).single();
                    watermark(details, "watermark_after");
                    run.heartbeat().run();
                    return new Result(rows, details);
                });
    }

    private void watermark(Map<String, Object> details, String key) {
        jdbc.sql("SELECT watermark_at FROM task_usage_hourly_rollup_state WHERE id=1")
                .query(Timestamp.class).optional().ifPresent(value ->
                    details.put(key, value.toInstant().truncatedTo(ChronoUnit.SECONDS).toString()));
    }

    @Bean
    CronJob pruneSearchChanges() {
        String sql = SqlcQueries.load("search_index.sql").statement("PruneSearchIndexChanges");
        return CronJob.global("prune_search_index_changes", Duration.ofHours(1), Duration.ZERO, PRUNE,
                run -> prune(run, sql, true));
    }

    @Bean
    CronJob pruneMcpLogs() {
        String sql = SqlcQueries.load("mcp_call_log.sql").statement("PruneMCPCallLogs");
        return CronJob.global("prune_mcp_call_logs", Duration.ofHours(1), Duration.ZERO, PRUNE,
                run -> prune(run, sql, false));
    }

    private Result prune(Run run, String sql, boolean returnsCount) {
        var cutoff = run.plan().time().minus(Duration.ofDays(30));
        long total = 0;
        for (int i = 0; i < 200; i++) {
            var statement = jdbc.sql(sql).param("cutoff", Timestamp.from(cutoff)).param("batch_size", BATCH_SIZE);
            long rows = returnsCount ? statement.query(Long.class).single() : statement.update();
            total += rows;
            if (rows < BATCH_SIZE) break;
            run.heartbeat().run();
        }
        return new Result(total, Map.of("cutoff", cutoff.toString()));
    }
}
