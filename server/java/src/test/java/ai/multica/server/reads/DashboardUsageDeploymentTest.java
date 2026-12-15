package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.cloud.EntitlementAction;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.EntitlementGate;
import ai.multica.server.cloud.EntitlementReason;
import ai.multica.server.cloud.GateDecision;
import ai.multica.server.cloud.GateName;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;

class DashboardUsageDeploymentTest {
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-11-20T09:00:00Z"), ZoneOffset.UTC);

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withBean(WorkspaceAccess.class, () -> mock(WorkspaceAccess.class))
            .withBean(JdbcClient.class, () -> mock(JdbcClient.class))
            .withBean(EntitlementClient.class, () -> new EntitlementClient("", ""))
            .withUserConfiguration(DashboardUsageController.class);

    @Test
    void usageRoutesRegisterInBothCloudAndSelfHostedDeployments() {
        context.withPropertyValues("MULTICA_CLOUD_URL=https://cloud.example.test", "MULTICA_CLOUD_SERVICE_TOKEN=tok")
                .run(app -> assertThat(app).hasSingleBean(DashboardUsageController.class));
        context.withPropertyValues("MULTICA_CLOUD_URL=")
                .run(app -> assertThat(app).hasSingleBean(DashboardUsageController.class));
    }

    @Test
    void byAgentClampsEnforcedWindowAndRecordsRangeViewWhileDailyAndBySquadDoNotRecord() {
        UUID workspaceId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();

        WorkspaceAccess access = mock(WorkspaceAccess.class);
        when(access.handle(any(), any(), anyString(), anyString(), any())).thenAnswer(inv -> {
            Function<ReadContext, Object> handler = inv.getArgument(4);
            return handler.apply(new ReadContext(userId, workspaceId, "owner", "", "", List.of(), true));
        });

        JdbcClient jdbc = mock(JdbcClient.class);
        JdbcClient.StatementSpec spec = mock(JdbcClient.StatementSpec.class);
        @SuppressWarnings("unchecked")
        JdbcClient.MappedQuerySpec<Object> mapped = mock(JdbcClient.MappedQuerySpec.class);
        @SuppressWarnings("unchecked")
        JdbcClient.MappedQuerySpec<UUID> uuidMapped = mock(JdbcClient.MappedQuerySpec.class);
        when(jdbc.sql(anyString())).thenReturn(spec);
        when(spec.param(anyString(), any())).thenReturn(spec);
        when(spec.param(any())).thenReturn(spec);
        when(spec.query(UUID.class)).thenReturn(uuidMapped);
        when(uuidMapped.list()).thenReturn(List.of());
        when(spec.query(any(RowMapper.class))).thenReturn(mapped);
        when(mapped.list()).thenReturn(List.of());

        EntitlementClient entitlements = mock(EntitlementClient.class);
        when(entitlements.enabled()).thenReturn(true);
        GateDecision enforce30 = new GateDecision(
                new EntitlementGate(EntitlementAction.ENFORCE, 30L, null, null, null, null),
                EntitlementReason.CACHE_FRESH, false, 2L, 3L, null);
        when(entitlements.gate(workspaceId, GateName.DASHBOARD_HISTORY_DAYS)).thenReturn(enforce30);
        when(entitlements.recordDashboardRangeView(any(), any(Integer.class), any(Integer.class), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        DashboardUsageController controller = new DashboardUsageController(access, jdbc, entitlements, CLOCK);

        MockHttpServletRequest squadReq = new MockHttpServletRequest("GET", "/api/dashboard/usage/by-squad");
        squadReq.setAttribute(SessionTokens.USER_ID, userId);
        squadReq.setParameter("days", "90");
        squadReq.setParameter("tz", "UTC");
        var squadResp = controller.bySquad(squadReq);
        assertThat(squadResp.getStatusCode().value()).isEqualTo(200);
        assertThat(squadResp.getHeaders().getFirst("X-Dashboard-History-Limit-Days")).isEqualTo("30");
        verify(entitlements, never()).recordDashboardRangeView(any(), any(Integer.class), any(Integer.class), any());

        MockHttpServletRequest byAgentReq = new MockHttpServletRequest("GET", "/api/dashboard/usage/by-agent");
        byAgentReq.setAttribute(SessionTokens.USER_ID, userId);
        byAgentReq.setParameter("days", "90");
        byAgentReq.setParameter("tz", "UTC");
        var byAgentResp = controller.byAgent(byAgentReq);
        assertThat(byAgentResp.getStatusCode().value()).isEqualTo(200);
        assertThat(byAgentResp.getHeaders().getFirst("X-Dashboard-History-Limit-Days")).isEqualTo("30");

        ArgumentCaptor<Object> sinceCaptor = ArgumentCaptor.forClass(Object.class);
        verify(spec, org.mockito.Mockito.atLeastOnce()).param(eq("since"), sinceCaptor.capture());
        assertThat(sinceCaptor.getValue()).isEqualTo(Timestamp.from(Instant.parse("2026-10-22T00:00:00Z")));
        verify(entitlements).recordDashboardRangeView(workspaceId, 90, 30, enforce30);
    }
}
