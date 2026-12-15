package ai.multica.server.plugins;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.Cookie;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {"JWT_SECRET=synthetic-plugin-boundary", "REDIS_URL=", "MULTICA_CLOUD_URL=",
        "FF_PLUGINS_V1=false", "RATE_LIMIT_PLUGIN_API=2"})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class PluginBoundaryTest {
    @Autowired MockMvc mvc;

    @Test
    void eventDeliveryRequiresExplicitOwnershipOfTheDomainListeners() {
        var runner = new ApplicationContextRunner().withUserConfiguration(PluginEventDispatcher.class)
                .withBean(ObjectMapper.class, ObjectMapper::new)
                .withBean(PluginActionService.class, () -> mock(PluginActionService.class))
                .withBean(JdbcClient.class, () -> mock(JdbcClient.class));
        runner.run(context -> assertThat(context).doesNotHaveBean(PluginEventDispatcher.class));
        runner.withPropertyValues("MULTICA_JAVA_DOMAIN_LISTENERS=true")
                .run(context -> assertThat(context).hasSingleBean(PluginEventDispatcher.class));
        for (var pair : Map.of("task:running", "task.started", "task:completed", "task.completed",
                "task:failed", "task.failed", "issue:created", "issue.created", "comment:created", "comment.created",
                "issue:updated", "issue.updated").entrySet()) {
            var event = new WorkspaceEvent(UUID.randomUUID(), pair.getKey(), "member", UUID.randomUUID(), Map.of());
            assertThat(PluginEventDispatcher.eventTypes(event)).containsExactly(pair.getValue());
        }
    }

    @Test
    void scheduleCoalescingIncludesAllMissedOccurrencesAndTheLastInstant() {
        var end = Instant.parse("2025-01-10T00:00:00Z");
        var due = PluginScheduleJobs.latestDue("*/5 * * * *", "UTC", end.minusSeconds(2049 * 300), end);
        assertThat(due.time()).isEqualTo(end);
        assertThat(due.coalesced()).isEqualTo(2048);
        assertThat(PluginScheduleJobs.latestDue("*/5 * * * *", "UTC", end, end)).isNull();
    }

    @Test
    void publicActionsRequireAMachineBearerEvenOnUnknownPaths() throws Exception {
        for (var path : new String[]{"/v1", "/v1/context", "/v1/hooks/example", "/v1/storage/user/key"}) {
            for (var auth : new String[]{"", "Bearer mul_invalid", "Bearer mat_invalid", "Basic mpi_invalid"}) {
                mvc.perform(get(path).header("Authorization", auth).cookie(new Cookie("multica_auth", "mpi_invalid"))
                                .header("X-Request-Id", "synthetic-request").header("X-User-ID", UUID.randomUUID())
                                .header(PluginActionService.INSTALLATION_HEADER, UUID.randomUUID()))
                        .andExpect(status().isUnauthorized())
                        .andExpect(header().string("Content-Type", "application/problem+json"))
                        .andExpect(header().string("X-Request-Id", "synthetic-request"))
                        .andExpect(jsonPath("$.request_id").value("synthetic-request"))
                        .andExpect(jsonPath("$.code").value("plugin_bearer_required"));
            }
        }
        mvc.perform(get("/api/plugin-bridge/v1/context").header("Authorization", "Bearer mpi_invalid"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void actionRoutingReturnsProblemsBeforeEvaluatingTheFlag() throws Exception {
        mvc.perform(patch("/v1/storage/user/key").header("Authorization", "Bearer mpi_route"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(header().string("Allow", "DELETE, GET, PUT"))
                .andExpect(jsonPath("$.code").value("method_not_allowed"));
        mvc.perform(options("/v1/issues/one").header("Authorization", "Bearer mpi_route"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(header().string("Allow", "GET, PATCH"));
        mvc.perform(post("/v1/hooks/example").header("Authorization", "Bearer mpc_route"))
                .andExpect(status().isNotFound()).andExpect(jsonPath("$.code").value("not_found"));
        mvc.perform(options("/v1/context").header("Origin", "http://localhost:3000")
                        .header("Access-Control-Request-Method", "GET"))
                .andExpect(status().isOk());
    }

    @Test
    void withoutRedisTheFeatureGateStillAppliesAfterRepeatedRequests() throws Exception {
        for (var token : new String[]{"mpi_disabled", "mpc_disabled"}) {
            for (int i = 0; i < 3; i++) {
                mvc.perform(get("/v1/context").header("Authorization", "bEaReR  " + token))
                        .andExpect(status().isForbidden()).andExpect(jsonPath("$.code").value("plugin_api_disabled"));
            }
        }
    }

    @Test
    void limiterKeysByDigestAndAllowsTrafficOnRedisErrors() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        var env = new MockEnvironment().withProperty("REDIS_URL", "redis://localhost")
                .withProperty("RATE_LIMIT_PLUGIN_API", "2");
        var limiter = new PluginRateLimiter(redis, env);
        var req = new MockHttpServletRequest("GET", "/v1/context");
        String token = "mpi_test";
        var keys = List.of("mul:ratelimit:plugin:" + PluginCrypto.sha256Hex(token));
        when(redis.execute(org.mockito.ArgumentMatchers.<RedisScript<Long>>any(), eq(keys), eq("60")))
                .thenReturn(2L, 3L).thenThrow(new DataAccessResourceFailureException("offline"));
        assertThat(limiter.check(req, token)).isNull();
        var rejected = limiter.check(req, token);
        assertThat(rejected.getStatusCode().value()).isEqualTo(429);
        assertThat(rejected.getHeaders().getFirst("Retry-After")).isEqualTo("60");
        assertThat(rejected.getBody().code()).isEqualTo("rate_limited");
        assertThat(limiter.check(req, token)).isNull();
    }
}
