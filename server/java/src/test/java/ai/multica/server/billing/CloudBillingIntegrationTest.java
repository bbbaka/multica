package ai.multica.server.billing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.GateName;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "ACCESS_ALLOWED_EMAILS=",
        "JWT_SECRET=billing-integration-test", "FF_BILLING_WORKSPACE_SUBSCRIPTIONS=true",
        "MULTICA_CLOUD_SERVICE_TOKEN=local-cloud", "MULTICA_JAVA_DOMAIN_LISTENERS=false"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class CloudBillingIntegrationTest {
    private static final String ACCOUNT = "/api/cloud-billing/";
    private static final String SUBS = "/api/cloud-subscriptions/";
    private static final String STRIPE = "/api/webhooks/stripe";
    private static final ConcurrentLinkedQueue<Call> calls = new ConcurrentLinkedQueue<>();
    private static HttpServer upstream;
    private static volatile int responseCode = 200;
    private static volatile String responseBody = "{}";

    private record Call(String method, URI target, Headers headers, String body) {}

    @DynamicPropertySource
    static void cloud(DynamicPropertyRegistry properties) throws IOException {
        upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        upstream.createContext("/", exchange -> {
            try (exchange) {
                calls.add(new Call(exchange.getRequestMethod(), exchange.getRequestURI(), exchange.getRequestHeaders(),
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("X-Request-ID", "from-cloud");
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.getResponseHeaders().set("Set-Cookie", "ignored=true");
                if (responseCode == 302) {
                    exchange.getResponseHeaders().set("Location", "/must-not-follow");
                }
                exchange.sendResponseHeaders(responseCode, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        upstream.start();
        properties.add("MULTICA_CLOUD_URL", () -> "http://127.0.0.1:" + upstream.getAddress().getPort());
    }

    @AfterAll
    static void stop() {
        if (upstream != null) {
            upstream.stop(0);
        }
    }

    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate jdbc;
    @Autowired SessionTokens sessions;
    @Autowired ObjectMapper json;
    @MockBean EntitlementClient entitlements;

    private final UUID ws = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private String bearer;

    @BeforeEach
    void fixture() {
        calls.clear();
        responseCode = 200;
        responseBody = "{\"status\":\"open\"}";
        jdbc.update("INSERT INTO workspace (id,name,slug,issue_prefix) VALUES (?, 'Billing', ?, 'BIL')", ws, "bill-" + ws);
        bearer = member(owner, "owner");
    }

    private String member(UUID id, String role) {
        String email = id + "@example.test";
        jdbc.update("INSERT INTO \"user\" (id,name,email) VALUES (?, ?, ?)", id, role, email);
        jdbc.update("INSERT INTO member (workspace_id,user_id,role) VALUES (?, ?, ?)", ws, id, role);
        return "Bearer " + sessions.issue(id, email, role);
    }

    private MockHttpServletRequestBuilder authenticated(MockHttpServletRequestBuilder request) {
        return request.header("Authorization", bearer).header("X-User-ID", "untrusted")
                .header("X-Request-ID", "request-local").header("Cookie", "local=true");
    }

    private Call received(String method, String path, UUID user) {
        assertThat(calls).hasSize(1);
        Call call = calls.remove();
        assertThat(call.method()).isEqualTo(method);
        assertThat(call.target().toString()).isEqualTo(path);
        assertThat(call.headers().getFirst("Authorization")).isEqualTo("Bearer local-cloud");
        assertThat(call.headers().getFirst("X-User-ID")).isEqualTo(user == null ? null : user.toString());
        assertThat(call.headers().getFirst("X-Request-ID")).isEqualTo("request-local");
        assertThat(call.headers().getFirst("Accept")).isEqualTo("application/json");
        assertThat(call.headers().getFirst("Cookie")).isNull();
        return call;
    }

    @Test
    void accountReadsOnlyForwardPaginationToLists() throws Exception {
        String query = "?page=1&cursor=a%2Bb&page=2";
        for (String route : List.of("balance", "transactions", "batches", "topups", "price-tiers", "checkout-sessions/cs_123")) {
            mvc.perform(authenticated(get(URI.create(ACCOUNT + route + query))))
                    .andExpect(status().isOk()).andExpect(content().string(responseBody))
                    .andExpect(header().string("X-Request-ID", "from-cloud")).andExpect(header().doesNotExist("Set-Cookie"));
            boolean list = List.of("transactions", "batches", "topups").contains(route);
            assertThat(received("GET", "/api/v1/billing/" + route + (list ? query : ""), owner).body()).isEmpty();
        }
    }

    @Test
    void accountWritesValidateBeforeSendingAndPreserveRawCheckout() throws Exception {
        String body = "  {\"tier_id\":\"small\", \"future_field\":1}\n";
        String checkout = ACCOUNT + "checkout-sessions";
        mvc.perform(post(checkout).content(body)).andExpect(status().isUnauthorized());
        mvc.perform(authenticated(get(checkout + "/bad-id"))).andExpect(status().isBadRequest());
        for (String invalid : List.of("", "{} []", "{")) {
            mvc.perform(authenticated(post(checkout)).content(invalid)).andExpect(status().isBadRequest());
        }
        mvc.perform(authenticated(post(checkout)).content(new byte[(1 << 20) + 1]))
                .andExpect(status().isPayloadTooLarge());
        assertThat(calls).isEmpty();
        mvc.perform(authenticated(post(checkout)).content(body)).andExpect(status().isOk());
        Call call = received("POST", "/api/v1/billing/checkout-sessions", owner);
        assertThat(call.body()).isEqualTo(body);
        assertThat(call.headers().getFirst("Content-Type")).isEqualTo("application/json");
        mvc.perform(authenticated(post(ACCOUNT + "portal-sessions")).content(body)).andExpect(status().isOk());
        assertThat(received("POST", "/api/v1/billing/portal-sessions", owner).body()).isEmpty();
    }

    @Test
    void onlyWebhookRelaysUnauthenticatedCloudStatusAndPreservesStripeBytes() throws Exception {
        responseCode = 401;
        responseBody = "{\"error\":\"unauthorized upstream\"}";
        mvc.perform(authenticated(get(ACCOUNT + "balance"))).andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.error").value("Multica Cloud request failed"));
        received("GET", "/api/v1/billing/balance", owner);
        mvc.perform(post(STRIPE)).andExpect(status().isUnauthorized());
        mvc.perform(post(STRIPE).header("Stripe-Signature", "test").content(new byte[(1 << 20) + 1]))
                .andExpect(status().isPayloadTooLarge());
        assertThat(calls).isEmpty();
        String body = " { \"id\": \"evt_123\" }\r\n";
        mvc.perform(post(STRIPE).header("Stripe-Signature", "t=1,v1=fixture")
                        .header("X-Request-ID", "request-local").header("X-User-ID", owner)
                        .contentType("application/json;charset=UTF-8").content(body))
                .andExpect(status().isUnauthorized()).andExpect(content().string(responseBody));
        Call call = received("POST", "/api/v1/webhooks/stripe", null);
        assertThat(call.body()).isEqualTo(body);
        assertThat(call.headers().getFirst("Stripe-Signature")).isEqualTo("t=1,v1=fixture");
        assertThat(call.headers().getFirst("Content-Type")).isEqualTo("application/json;charset=UTF-8");
    }

    @Test
    void forwardsPaymentErrorsButDoesNotFollowRedirectsOrReturnOversizedBodies() throws Exception {
        responseBody = "{\"error\":\"payment required\"}";
        for (int code : List.of(402, 302)) {
            responseCode = code;
            mvc.perform(authenticated(get(ACCOUNT + "balance"))).andExpect(status().is(code))
                    .andExpect(content().string(responseBody)).andExpect(header().doesNotExist("Location"));
            received("GET", "/api/v1/billing/balance", owner);
        }
        responseCode = 200;
        responseBody = "a".repeat((1 << 20) + 1);
        mvc.perform(authenticated(get(ACCOUNT + "balance"))).andExpect(status().isBadGateway());
        received("GET", "/api/v1/billing/balance", owner);
    }

    @Test
    void subscriptionReadsRequireMembershipAndWritesRequireAdmin() throws Exception {
        UUID person = UUID.randomUUID();
        bearer = member(person, "member");
        mvc.perform(authenticated(get(SUBS + "summary"))).andExpect(status().isBadRequest());
        mvc.perform(authenticated(get(SUBS + "summary")).header("X-Workspace-ID", UUID.randomUUID()))
                .andExpect(status().isNotFound());
        mvc.perform(authenticated(post(SUBS + "trial")).header("X-Workspace-ID", ws)).andExpect(status().isForbidden());
        mvc.perform(authenticated(get(SUBS + "autopilot-addon/checkout-sessions/cs_1")).header("X-Workspace-ID", ws))
                .andExpect(status().isForbidden());
        assertThat(calls).isEmpty();
        for (String route : List.of("summary", "prices")) {
            mvc.perform(authenticated(get(SUBS + route)).header("X-Workspace-ID", ws)).andExpect(status().isOk());
            received("GET", "/api/v1/subscriptions/" + ws + "/" + route, person);
        }
    }

    @Test
    void checkoutUsesTrustedWorkspaceAndPayerAndKeepsHeaderSeparateFromBody() throws Exception {
        String body = """
                {"plan":"pro","interval":"month","additional_seats":2,"idempotency_key":" body-key ",
                 "customer_email":"untrusted@example.test","workspace_id":"other","untrusted":true}
                """;
        for (boolean header : List.of(false, true)) {
            var request = authenticated(post(SUBS + "checkout-sessions")).header("X-Workspace-ID", ws).content(body);
            if (header) {
                request.header("Idempotency-Key", " header-key ");
            }
            mvc.perform(request).andExpect(status().isOk());
            Call call = received("POST", "/api/v1/subscriptions/checkout-sessions", owner);
            assertThat(call.headers().getFirst("Idempotency-Key")).isEqualTo(header ? "header-key" : null);
            assertThat(json.readTree(call.body())).isEqualTo(json.readTree("""
                    {"plan":"pro","interval":"month","additional_seats":2,"idempotency_key":"body-key",
                     "customer_email":"%s@example.test","workspace_id":"%s"}
                    """.formatted(owner, ws)));
        }
    }

    private Call subscription(String route, String body, String key) throws Exception {
        var request = authenticated(post(SUBS + route)).header("X-Workspace-ID", ws).content(body);
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        mvc.perform(request).andExpect(status().isOk());
        Call call = received("POST", "/api/v1/subscriptions/" + ws + "/" + route, owner);
        assertThat(call.headers().getFirst("Idempotency-Key")).isEqualTo(key);
        return call;
    }

    @Test
    void subscriptionActionsAllowlistAndNormalizeCloudPayloads() throws Exception {
        for (String route : List.of("seats/reconcile", "trial", "portal-sessions")) {
            String key = "portal-sessions".equals(route) ? "portal" : null;
            assertThat(subscription(route, "{\"ignore\":true}", key).body()).isEmpty();
        }
        assertThat(subscription("seats/purchase-preview", "{\"additional_seats\":4,\"unknown\":0}", null).body())
                .isEqualTo("{\"additional_seats\":4}");
        assertThat(subscription("plan-changes/preview", "{\"plan\":\"business\"}", null).body())
                .isEqualTo("{\"plan\":\"business\"}");
        String seats = """
                {"additional_seats":2,"expected_current_seats":1,"expected_purchase_version":2,
                "accepted_proration_amount":0,"currency":"USD"}
                """;
        String change = """
                {"plan":"pro","expected_subscription_version":2,"quoted_at":"2025-03-01T12:00:00Z",
                "accepted_proration_amount":-10,"currency":"USD"}
                """;
        String addon = "{\"packs\":2,\"expected_unit_amount\":123,\"currency\":\"USD\"}";
        var actions = Map.of("seats/purchases", seats, "plan-changes", change, "autopilot-addon/checkout-sessions", addon);
        for (var item : actions.entrySet()) {
            String key = "test-key";
            Call call = subscription(item.getKey(), item.getValue(), key);
            ObjectNode expected = (ObjectNode) json.readTree(item.getValue());
            expected.put("currency", "usd").put("idempotency_key", key);
            assertThat(json.readTree(call.body())).isEqualTo(expected);
        }
    }

    @Test
    void badSubscriptionInputCannotReachCloud() throws Exception {
        String checkout = "{\"plan\":\"pro\",\"interval\":\"year\",\"additional_seats\":1}";
        for (String body : List.of(checkout.replace(":1", ":101"), checkout.replace(":1", ":1.2"),
                checkout.replace(":1", ":\"1\""), checkout.replace("year", "weekly"))) {
            mvc.perform(authenticated(post(SUBS + "checkout-sessions")).header("X-Workspace-ID", ws)
                    .header("Idempotency-Key", "valid").content(body)).andExpect(status().isBadRequest());
        }
        mvc.perform(authenticated(post(SUBS + "portal-sessions")).header("X-Workspace-ID", ws))
                .andExpect(status().isBadRequest());
        mvc.perform(authenticated(post(SUBS + "checkout-sessions")).header("X-Workspace-ID", ws)
                        .header("Idempotency-Key", "a".repeat(256)).content(checkout)).andExpect(status().isBadRequest());
        mvc.perform(authenticated(post(SUBS + "autopilot-addon/checkout-sessions")).header("X-Workspace-ID", ws)
                        .header("Idempotency-Key", "a".repeat(201))
                        .content("{\"packs\":1,\"expected_unit_amount\":10,\"currency\":\"USD\"}"))
                .andExpect(status().isBadRequest());
        assertThat(calls).isEmpty();
    }

    @Test
    void paidAddonRefreshesOnlyThePurchasingWorkspace() throws Exception {
        String route = "autopilot-addon/checkout-sessions/cs_1";
        for (String state : List.of("open", "paid")) {
            responseBody = "{\"status\":\"" + state + "\"}";
            mvc.perform(authenticated(get(SUBS + route)).header("X-Workspace-ID", ws))
                    .andExpect(status().isOk()).andExpect(content().string(responseBody));
            received("GET", "/api/v1/subscriptions/" + ws + "/" + route, owner);
            if ("open".equals(state)) {
                verifyNoInteractions(entitlements);
            } else {
                verify(entitlements).refreshGateNow(ws, GateName.AUTOPILOT_RUNS);
            }
        }
    }
}
