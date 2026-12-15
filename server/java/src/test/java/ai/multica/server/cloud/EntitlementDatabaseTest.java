package ai.multica.server.cloud;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = {
        "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
        "REDIS_URL=",
        "JWT_SECRET=cloud-package-test-secret",
        "ACCESS_ALLOWED_EMAILS=",
        "MULTICA_CLOUD_URL="
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class EntitlementDatabaseTest {
    @Autowired CloudClient cloudClient;
    @Autowired EntitlementClient entitlementClient;
    @Autowired SeatCapacityClient seatCapacityClient;
    @Autowired JdbcTemplate jdbc;

    @Test
    void springBeansAutowireAndAsyncTelemetryUpsertsDatabaseTables() {
        assertThat(cloudClient.enabled()).isFalse();
        assertThat(entitlementClient.enabled()).isFalse();
        assertThat(seatCapacityClient.enabled()).isFalse();

        UUID workspace = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO workspace (id, name, slug) VALUES (?, 'Cloud Telemetry', ?)",
                workspace,
                "cloud-telemetry-" + workspace);

        try {
            GateDecision enforce30 = new GateDecision(
                    new EntitlementGate(EntitlementAction.ENFORCE, 30L, null, null, null, null),
                    EntitlementReason.REFRESHED,
                    false,
                    10L,
                    42L,
                    Instant.parse("2030-01-01T00:00:00Z"));
            GateDecision degraded30 = new GateDecision(
                    new EntitlementGate(EntitlementAction.OBSERVE, 30L, null, null, null, null),
                    EntitlementReason.STALE,
                    true,
                    10L,
                    42L,
                    Instant.parse("2030-01-01T00:00:00Z"));

            // 1. Truncated dashboard range view (requested 90 > limit 30, returned 30).
            entitlementClient.recordDashboardRangeView(workspace, 90, 30, enforce30).join();
            // 2. Second truncated read for the same (workspace, day, requested, returned) increments counters.
            entitlementClient.recordDashboardRangeView(workspace, 90, 30, enforce30).join();
            // 3. Stale-downgraded read (requested 90, returned 90).
            entitlementClient.recordDashboardRangeView(workspace, 90, 90, degraded30).join();
            // 4. Non-existent workspace is safely ignored via FOR KEY SHARE OF w.
            entitlementClient.recordDashboardRangeView(UUID.randomUUID(), 90, 30, enforce30).join();

            Map<String, Object> truncatedRow = jdbc.queryForMap("""
                    SELECT view_count, observed_over_limit_count, degraded_over_limit_count, truncated_count,
                           last_limit_days, last_action, last_reason
                    FROM dashboard_range_view
                    WHERE workspace_id = ? AND requested_days = 90 AND returned_days = 30
                    """, workspace);
            assertThat(((Number) truncatedRow.get("view_count")).longValue()).isEqualTo(2L);
            assertThat(((Number) truncatedRow.get("truncated_count")).longValue()).isEqualTo(2L);
            assertThat(((Number) truncatedRow.get("observed_over_limit_count")).longValue()).isZero();
            assertThat(((Number) truncatedRow.get("degraded_over_limit_count")).longValue()).isZero();
            assertThat(((Number) truncatedRow.get("last_limit_days")).intValue()).isEqualTo(30);
            assertThat(truncatedRow.get("last_action")).isEqualTo("enforce");
            assertThat(truncatedRow.get("last_reason")).isEqualTo("refreshed");

            Map<String, Object> degradedRow = jdbc.queryForMap("""
                    SELECT view_count, degraded_over_limit_count, truncated_count, last_action, last_reason
                    FROM dashboard_range_view
                    WHERE workspace_id = ? AND requested_days = 90 AND returned_days = 90
                    """, workspace);
            assertThat(((Number) degradedRow.get("view_count")).longValue()).isEqualTo(1L);
            assertThat(((Number) degradedRow.get("degraded_over_limit_count")).longValue()).isEqualTo(1L);
            assertThat(((Number) degradedRow.get("truncated_count")).longValue()).isZero();
            assertThat(degradedRow.get("last_action")).isEqualTo("observe");
            assertThat(degradedRow.get("last_reason")).isEqualTo("stale");

            // 5. Paid-feature attempt telemetry (enforced + degraded).
            FeatureDecision enforcedFeature = new FeatureDecision(
                    EntitlementAction.ENFORCE,
                    EntitlementReason.CACHE_FRESH,
                    false,
                    10L,
                    42L,
                    Instant.parse("2030-01-01T00:00:00Z"));
            FeatureDecision degradedFeature = new FeatureDecision(
                    EntitlementAction.OBSERVE,
                    EntitlementReason.STALE,
                    true,
                    10L,
                    42L,
                    Instant.parse("2030-01-01T00:00:00Z"));
            entitlementClient.recordFeatureAttempt(
                    workspace, FeatureName.PRIVATE_PROJECTS, "create", enforcedFeature).join();
            entitlementClient.recordFeatureAttempt(
                    workspace, FeatureName.PRIVATE_PROJECTS, "add_members", degradedFeature).join();

            Map<String, Object> attemptRow = jdbc.queryForMap("""
                    SELECT observed_count, degraded_count, enforced_count, last_operation,
                           last_action, last_reason, last_policy_revision, last_subscription_version
                    FROM entitlement_feature_attempt
                    WHERE workspace_id = ? AND feature = 'private_projects'
                    """, workspace);
            assertThat(((Number) attemptRow.get("observed_count")).longValue()).isZero();
            assertThat(((Number) attemptRow.get("degraded_count")).longValue()).isEqualTo(1L);
            assertThat(((Number) attemptRow.get("enforced_count")).longValue()).isEqualTo(1L);
            assertThat(attemptRow.get("last_operation")).isEqualTo("add_members");
            assertThat(attemptRow.get("last_action")).isEqualTo("observe");
            assertThat(attemptRow.get("last_reason")).isEqualTo("stale");
            assertThat(((Number) attemptRow.get("last_policy_revision")).longValue()).isEqualTo(10L);
            assertThat(((Number) attemptRow.get("last_subscription_version")).longValue()).isEqualTo(42L);
        } finally {
            jdbc.update("DELETE FROM dashboard_range_view WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM entitlement_feature_attempt WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM workspace WHERE id = ?", workspace);
        }
    }
}
