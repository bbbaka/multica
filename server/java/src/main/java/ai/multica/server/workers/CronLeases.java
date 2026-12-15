package ai.multica.server.workers;

import ai.multica.server.UuidV7;
import ai.multica.server.workers.CronJob.Latest;
import ai.multica.server.workers.CronJob.Plan;
import ai.multica.server.workers.CronJob.Policy;
import ai.multica.server.workers.CronJob.Result;
import ai.multica.server.workers.CronJob.Scope;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** The database clock, unique plan key, and rotating lease token are shared with Go runners. */
@Repository
class CronLeases {
    record Lease(UUID id, UUID token, int attempt) {}

    private static final RowMapper<Lease> LEASE = (rs, index) -> new Lease(
            rs.getObject("id", UUID.class), rs.getObject("lease_token", UUID.class), rs.getInt("attempt"));
    private static final String OWNER = " WHERE id=:id AND lease_token=:token AND status='RUNNING'";
    private final JdbcClient jdbc;
    private final ObjectMapper mapper;

    CronLeases(JdbcClient jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    Instant now() {
        return jdbc.sql("SELECT now()").query(Timestamp.class).single().toInstant();
    }

    int expire(String name, Instant now) {
        return jdbc.sql("""
                UPDATE sys_cron_executions SET status='FAILED', finished_at=:now, updated_at=:now,
                    error_code='stale_timeout', error_msg='lease expired without heartbeat'
                WHERE job_name=:name AND status='RUNNING' AND stale_after < :now
                """).param("name", name).param("now", Timestamp.from(now)).update();
    }

    Optional<Latest> latest(String name, Scope scope) {
        return jdbc.sql("""
                SELECT plan_time, status, attempt, max_attempts, next_retry_at FROM sys_cron_executions
                WHERE job_name=? AND scope_kind=? AND scope_id=? ORDER BY plan_time DESC LIMIT 1
                """).params(name, scope.kind(), scope.id()).query((rs, i) -> {
            var next = rs.getTimestamp("next_retry_at");
            return new Latest(rs.getTimestamp("plan_time").toInstant(), rs.getString("status"),
                    rs.getInt("attempt"), rs.getInt("max_attempts"), next == null ? null : next.toInstant());
        }).optional();
    }

    Optional<Lease> claim(String name, Plan plan, Policy policy, Instant now, String runner) {
        // One atomic upsert. Losing claimants cannot renew a live lease or reopen a successful plan.
        return jdbc.sql("""
                INSERT INTO sys_cron_executions AS old (
                    id, job_name, scope_kind, scope_id, plan_time, status, attempt, max_attempts,
                    runner_id, lease_token, heartbeat_at, stale_after, started_at, updated_at)
                VALUES (:id,:name,:kind,:scope,:plan,'RUNNING',1,:attempts,:runner,gen_random_uuid(),
                        :now,:now::timestamptz + make_interval(secs => :stale),:now,:now)
                ON CONFLICT ON CONSTRAINT uq_sys_cron_execution DO UPDATE SET
                    status='RUNNING', attempt=old.attempt+1, runner_id=excluded.runner_id,
                    lease_token=excluded.lease_token, heartbeat_at=excluded.heartbeat_at,
                    stale_after=excluded.stale_after, started_at=excluded.started_at, updated_at=excluded.updated_at,
                    finished_at=NULL, duration_ms=NULL, next_retry_at=NULL, error_code=NULL, error_msg=NULL
                WHERE old.attempt < old.max_attempts AND (
                    (old.status='FAILED' AND (old.next_retry_at IS NULL OR old.next_retry_at <= excluded.started_at))
                    OR (old.status='RUNNING' AND old.stale_after < excluded.started_at))
                RETURNING id, lease_token, attempt
                """).param("id", UuidV7.next()).param("name", name).param("kind", plan.scope().kind())
                .param("scope", plan.scope().id()).param("plan", Timestamp.from(plan.time()))
                .param("attempts", policy.attempts()).param("runner", runner)
                .param("now", Timestamp.from(now)).param("stale", Math.max(1, policy.stale().toSeconds()))
                .query(LEASE).optional();
    }

    private JdbcClient.StatementSpec owned(String update, Lease lease) {
        return jdbc.sql(update + OWNER).param("id", lease.id()).param("token", lease.token());
    }

    boolean heartbeat(Lease lease, Policy policy) {
        return owned("""
                UPDATE sys_cron_executions SET heartbeat_at=now(), updated_at=now(),
                    stale_after=now()+make_interval(secs => :stale)
                """, lease).param("stale", Math.max(1, policy.stale().toSeconds())).update() == 1;
    }

    boolean success(Lease lease, long duration, Result result) {
        byte[] bytes;
        try {
            bytes = mapper.writeValueAsBytes(result.details());
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot encode job result", e);
        }
        if (bytes.length > 16 * 1024) throw new IllegalArgumentException("Job result exceeds 16 KiB");
        return owned("""
                UPDATE sys_cron_executions SET status='SUCCESS', finished_at=now(), updated_at=now(),
                    duration_ms=:duration, rows_affected=:rows, result=:result::jsonb, error_code=NULL, error_msg=NULL
                """, lease).param("duration", duration).param("rows", result.rows())
                .param("result", new String(bytes, StandardCharsets.UTF_8)).update() == 1;
    }

    boolean failure(Lease lease, Policy policy, long duration, String code, String message) {
        boolean retry = lease.attempt() < policy.attempts();
        long delay = retry ? policy.retryDelays().get(lease.attempt() - 1).toSeconds() : 0;
        return owned("""
                UPDATE sys_cron_executions SET status='FAILED', finished_at=now(), updated_at=now(),
                    duration_ms=:duration, error_code=:code, error_msg=:message,
                    next_retry_at=CASE WHEN :retry THEN now()+make_interval(secs => :delay) END
                """, lease).param("duration", duration).param("code", code).param("message", truncate(message))
                .param("retry", retry).param("delay", delay).update() == 1;
    }

    private static String truncate(String message) {
        var bytes = message.replace('\0', ' ').getBytes(StandardCharsets.UTF_8);
        int end = Math.min(4000, bytes.length);
        while (end < bytes.length && (bytes[end] & 0xc0) == 0x80) end--;
        return new String(bytes, 0, end, StandardCharsets.UTF_8);
    }
}
