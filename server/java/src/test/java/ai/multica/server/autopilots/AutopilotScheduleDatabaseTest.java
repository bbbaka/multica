package ai.multica.server.autopilots;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.workers.CronJob;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "MULTICA_CLOUD_URL=", "JWT_SECRET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Transactional
class AutopilotScheduleDatabaseTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired AutopilotSchedule schedule;
    private final UUID workspace = UUID.randomUUID();
    private final UUID autopilot = UUID.randomUUID();
    private final UUID trigger = UUID.randomUUID();
    private final CronJob.Scope scope = new CronJob.Scope("autopilot_trigger", trigger.toString());
    private final Instant now = Instant.parse("2026-01-12T12:11:30Z");

    @BeforeEach
    void seed() {
        jdbc.update("INSERT INTO workspace(id,name,slug) VALUES (?,'Schedule',?)", workspace, "sched-" + workspace);
        jdbc.update("""
                INSERT INTO autopilot(id,workspace_id,title,assignee_id,created_by_type,created_by_id,status)
                VALUES (?,?,'Daily report',?,'member',?,'active')
                """, autopilot, workspace, UUID.randomUUID(), UUID.randomUUID());
        jdbc.update("""
                INSERT INTO autopilot_trigger(id,autopilot_id,kind,enabled,cron_expression,timezone,created_at)
                VALUES (?,?,'schedule',true,'* * * * *','UTC','2025-03-01T00:00:00Z')
                """, trigger, autopilot);
    }

    @Test
    void longPauseCollapsesToLatestDueMinuteAndRetryKeepsTheOriginalTime() throws Exception {
        var planner = schedule.autopilotSchedule().planner();
        var latest = Instant.parse("2026-01-12T12:11:00Z");
        assertThat(planner.plans(now, key -> Optional.empty())).contains(new CronJob.Plan(scope, latest))
                .filteredOn(p -> p.scope().equals(scope)).hasSize(1);
        var retry = new CronJob.Latest(now.minusSeconds(900), "FAILED", 1, 3, now);
        assertThat(planner.plans(now, key -> key.equals(scope) ? Optional.of(retry) : Optional.empty()))
                .contains(new CronJob.Plan(scope, retry.time()));
        jdbc.update("UPDATE autopilot_trigger SET cron_expression='0 * * * *' WHERE id=?", trigger);
        assertThat(planner.plans(now, key -> Optional.empty())).noneMatch(p -> p.scope().equals(scope));
    }

    @Test
    void handlerRechecksEnabledStateAndSkipsUnavailableAgentsExactlyOnce() throws Exception {
        var run = new CronJob.Run(new CronJob.Plan(scope, now), 1, "test", () -> {});
        var handler = schedule.autopilotSchedule().handler();
        jdbc.update("UPDATE autopilot_trigger SET enabled=false WHERE id=?", trigger);
        assertThat(handler.execute(run).details().get("skipped_reason")).isEqualTo("trigger_disabled");
        jdbc.update("UPDATE autopilot_trigger SET enabled=true WHERE id=?", trigger);
        var first = handler.execute(run);
        assertThat(first.details().get("run_status")).isEqualTo("skipped");
        assertThat(handler.execute(run).details().get("run_id")).isEqualTo(first.details().get("run_id"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM autopilot_run WHERE trigger_id=? AND planned_at IS NOT NULL",
                Integer.class, trigger)).isOne();
        assertThat(jdbc.queryForObject("""
                SELECT last_fired_at IS NOT NULL AND next_run_at > last_fired_at FROM autopilot_trigger WHERE id=?
                """, Boolean.class, trigger)).isTrue();
    }

    @Test
    void crashedAttemptIsReleasedBeforeReusingItsPlan() throws Exception {
        var plan = new CronJob.Plan(scope, now);
        UUID broken = jdbc.queryForObject("""
                INSERT INTO autopilot_run(autopilot_id,trigger_id,source,status,planned_at)
                VALUES (?,?,'schedule','issue_created',?) RETURNING id
                """, UUID.class, autopilot, trigger, java.sql.Timestamp.from(now));
        var result = schedule.autopilotSchedule().handler().execute(new CronJob.Run(plan, 2, "test", () -> {}));
        assertThat(result.details().get("run_id")).isNotEqualTo(broken.toString());
        assertThat(jdbc.queryForObject("SELECT status FROM autopilot_run WHERE id=? AND planned_at IS NULL",
                String.class, broken)).isEqualTo("failed");
    }
}
