package ai.multica.server.telemetry;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;

/** The outbound schema is a closed set of aggregate fields. No entity rows leave PostgreSQL. */
final class InstanceSnapshot {
    static final int MAX_BYTES = 16 * 1024;
    private static final String PART = "(0|[1-9][0-9]{0,3})";
    private static final Pattern VERSION = Pattern.compile(
            "v?" + PART + "[.]" + PART + "[.]" + PART + "(-(alpha|beta|rc)([.][1-9][0-9]{0,2})?)?");
    private static final String COUNTS = """
            WITH terminal_tasks AS (
                SELECT count(*) FILTER (WHERE status='completed') AS completed,
                       count(*) FILTER (WHERE status='failed') AS failed,
                       count(*) FILTER (WHERE status='cancelled') AS cancelled
                  FROM agent_task_queue
                 WHERE status IN ('completed','failed','cancelled')
                   AND completed_at >= :start AND completed_at < :end
            )
            SELECT (SELECT count(*) FROM workspace),
                   (SELECT count(DISTINCT user_id) FROM member),
                   (SELECT count(*) FROM agent WHERE archived_at IS NULL),
                   (SELECT count(DISTINCT daemon_id) FROM agent_runtime
                     WHERE daemon_id IS NOT NULL AND last_seen_at >= :start AND last_seen_at < :end),
                   (SELECT count(*) FROM agent_task_queue WHERE started_at >= :start AND started_at < :end),
                   completed, failed, cancelled
              FROM terminal_tasks
            """;
    private static final String ACTIVITY = """
            WITH members AS (SELECT DISTINCT user_id FROM member),
            visits AS (
                SELECT c.user_id, max(c.activity_date) AS last_day
                  FROM client_usage_daily c JOIN members m USING (user_id)
                 WHERE c.activity_date >= :day::date - 28 AND c.activity_date < :day::date
                 GROUP BY c.user_id
            ), delegations AS (
                SELECT d.user_id, max(d.activity_date) AS last_day
                  FROM member_delegation_day d JOIN members m USING (user_id)
                 WHERE d.activity_date >= :day::date - 28 AND d.activity_date < :day::date
                 GROUP BY d.user_id
            )
            SELECT (SELECT count(*) FROM visits WHERE last_day >= :day::date - 1),
                   (SELECT count(*) FROM visits WHERE last_day >= :day::date - 7),
                   (SELECT count(*) FROM visits),
                   (SELECT count(*) FROM delegations WHERE last_day >= :day::date - 1),
                   (SELECT count(*) FROM delegations WHERE last_day >= :day::date - 7),
                   (SELECT count(*) FROM delegations)
            """;

    private InstanceSnapshot() {}

    static String version(String version) {
        var clean = version.strip();
        if (!VERSION.matcher(clean).matches()) return "unknown";
        return clean.startsWith("v") ? clean : "v" + clean;
    }

    static String bucket(long count) {
        if (count <= 0) return "0";
        if (count == 1) return "1";
        if (count <= 5) return "2-5";
        if (count <= 20) return "6-20";
        if (count <= 100) return "21-100";
        return "101+";
    }

    static long tasks(long value) {
        return Math.clamp(value, 0L, 1_000_000L);
    }

    static byte[] collect(JdbcClient db, UUID instance, Instant now, String version) {
        db.sql("SET LOCAL statement_timeout = '2000ms'").update();
        var event = JsonNodeFactory.instance.objectNode()
                .put("event_name", "instance_daily_snapshot")
                .put("schema_version", 2)
                .put("instance_id", instance.toString())
                .put("occurred_at", now.truncatedTo(ChronoUnit.SECONDS).toString());
        var payload = event.putObject("payload").put("server_version", version(version));
        var end = now.atOffset(ZoneOffset.UTC);
        db.sql(COUNTS).param("start", end.minusDays(1)).param("end", end)
                .query((rs, i) -> payload
                        .put("workspace_count_bucket", bucket(rs.getLong(1)))
                        .put("human_member_count_bucket", bucket(rs.getLong(2)))
                        .put("agent_count_bucket", bucket(rs.getLong(3)))
                        .put("active_daemon_count_24h_bucket", bucket(rs.getLong(4)))
                        .put("tasks_started_24h", tasks(rs.getLong(5)))
                        .put("tasks_completed_24h", tasks(rs.getLong(6)))
                        .put("tasks_failed_24h", tasks(rs.getLong(7)))
                        .put("tasks_cancelled_24h", tasks(rs.getLong(8)))).single();
        db.sql(ACTIVITY).param("day", end.toLocalDate())
                .query((rs, i) -> payload
                        .put("visiting_member_count_1d_bucket", bucket(rs.getLong(1)))
                        .put("visiting_member_count_7d_bucket", bucket(rs.getLong(2)))
                        .put("visiting_member_count_28d_bucket", bucket(rs.getLong(3)))
                        .put("delegating_member_count_1d_bucket", bucket(rs.getLong(4)))
                        .put("delegating_member_count_7d_bucket", bucket(rs.getLong(5)))
                        .put("delegating_member_count_28d_bucket", bucket(rs.getLong(6)))).single();
        var bytes = event.toString().getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_BYTES) throw new IllegalStateException("Telemetry snapshot exceeds 16 KiB");
        return bytes;
    }
}
