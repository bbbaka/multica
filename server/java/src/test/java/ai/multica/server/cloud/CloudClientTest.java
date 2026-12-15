package ai.multica.server.cloud;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;

class CloudClientTest {
    private final List<HttpServer> servers = new ArrayList<>();

    @AfterEach
    void stopServers() {
        for (HttpServer server : servers) {
            server.stop(0);
        }
        servers.clear();
    }

    private HttpServer startServer(HttpHandler handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", handler);
        server.start();
        servers.add(server);
        return server;
    }

    private static String urlOf(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @Test
    void disabledWhenCloudUrlIsBlank() {
        MockEnvironment env = new MockEnvironment().withProperty("MULTICA_CLOUD_URL", "   ");
        CloudClient client = new CloudClient(env);

        assertThat(client.enabled()).isFalse();
        assertThat(client.misconfigured()).isFalse();

        assertThatThrownBy(() -> client.request(CloudRequest.get("/healthz")))
                .isInstanceOf(CloudClientException.class)
                .satisfies(ex -> assertThat(((CloudClientException) ex).isDisabled()).isTrue());

        ResponseEntity<?> proxyResp = client.proxy(CloudRequest.get("/api/v1/billing/balance"));
        assertThat(proxyResp.getStatusCode().value()).isEqualTo(403);
        assertThat(proxyResp.getBody()).isEqualTo(Map.of(
                "code", "cloud_runtime_not_configured",
                "error", "Multica Cloud is not configured"));
    }

    @Test
    void misconfiguredBaseUrlsAreDetectedAndMappedTo500() {
        for (String badUrl : List.of(
                "http://%",
                "/",
                "ftp://cloud.internal",
                "https://user:pass@cloud.internal",
                "https://cloud.internal?secret=1",
                "https://cloud.internal#frag",
                "not-a-url")) {
            CloudClient client = new CloudClient(badUrl, "secret");
            assertThat(client.enabled()).as("enabled for %s", badUrl).isTrue();
            assertThat(client.misconfigured()).as("misconfigured for %s", badUrl).isTrue();

            ResponseEntity<?> proxyResp = client.proxy(CloudRequest.get("/api/v1/billing/balance"));
            assertThat(proxyResp.getStatusCode().value()).isEqualTo(500);
            assertThat(proxyResp.getBody()).isEqualTo(Map.of(
                    "code", "cloud_runtime_misconfigured",
                    "error", "Multica Cloud is misconfigured"));
        }
    }

    @Test
    void forwardsRequestStripsCallerIdentityAndStampsAuthoritativeHeaders() throws Exception {
        AtomicReference<String> receivedMethod = new AtomicReference<>();
        AtomicReference<String> receivedPath = new AtomicReference<>();
        AtomicReference<String> receivedQuery = new AtomicReference<>();
        AtomicReference<List<String>> receivedAuth = new AtomicReference<>();
        AtomicReference<List<String>> receivedUser = new AtomicReference<>();
        AtomicReference<List<String>> receivedReqId = new AtomicReference<>();
        AtomicReference<String> receivedAccept = new AtomicReference<>();
        AtomicReference<String> receivedContentType = new AtomicReference<>();
        AtomicReference<String> receivedIdempotency = new AtomicReference<>();
        AtomicReference<String> receivedBody = new AtomicReference<>();

        HttpServer server = startServer(exchange -> {
            receivedMethod.set(exchange.getRequestMethod());
            receivedPath.set(exchange.getRequestURI().getRawPath());
            receivedQuery.set(exchange.getRequestURI().getRawQuery());
            receivedAuth.set(exchange.getRequestHeaders().get("Authorization"));
            receivedUser.set(exchange.getRequestHeaders().get("X-User-ID"));
            receivedReqId.set(exchange.getRequestHeaders().get("X-Request-ID"));
            receivedAccept.set(exchange.getRequestHeaders().getFirst("Accept"));
            receivedContentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
            receivedIdempotency.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            receivedBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));

            byte[] out = "{\"status\":\"open\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("X-Request-ID", "cloud-req-456");
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(201, out.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(out);
            }
        });

        List<String> metrics = new ArrayList<>();
        CloudClient client = new CloudClient(urlOf(server) + "/base/", "  cloud-secret  ");
        client.setRecorder((op, status, secs) -> metrics.add(op + ":" + status));

        CloudResponse resp = client.request(CloudRequest.builder("POST", "/api/v1/billing/checkout-sessions")
                .queryParam("offset", "0")
                .queryParam("limit", "20")
                .body("{\"tier_id\":\"starter\"}".getBytes(StandardCharsets.UTF_8))
                .userId("01972f7e-7e8d-77ef-a13d-1b0ce3e9c001")
                .requestId("req-123")
                .header("Authorization", "Bearer forged-user-jwt")
                .header("x-user-id", "forged-user")
                .header("X-Request-Id", "forged-req")
                .header("Idempotency-Key", "idem-99")
                .build());

        assertThat(receivedMethod.get()).isEqualTo("POST");
        assertThat(receivedPath.get()).isEqualTo("/base/api/v1/billing/checkout-sessions");
        assertThat(receivedQuery.get()).isEqualTo("limit=20&offset=0");
        assertThat(receivedAuth.get()).containsExactly("Bearer cloud-secret");
        assertThat(receivedUser.get()).containsExactly("01972f7e-7e8d-77ef-a13d-1b0ce3e9c001");
        assertThat(receivedReqId.get()).containsExactly("req-123");
        assertThat(receivedAccept.get()).isEqualTo("application/json");
        assertThat(receivedContentType.get()).isEqualTo("application/json");
        assertThat(receivedIdempotency.get()).isEqualTo("idem-99");
        assertThat(receivedBody.get()).isEqualTo("{\"tier_id\":\"starter\"}");

        assertThat(resp.statusCode()).isEqualTo(201);
        assertThat(resp.firstHeader("X-Request-ID")).isEqualTo("cloud-req-456");
        assertThat(resp.bodyText()).isEqualTo("{\"status\":\"open\"}");
        assertThat(metrics).containsExactly("billing:ok");
    }

    @Test
    void omitsAuthorizationWhenServiceTokenIsEmptyAndAllowsContentTypeOverride() throws Exception {
        AtomicReference<String> receivedAuth = new AtomicReference<>();
        AtomicReference<String> receivedContentType = new AtomicReference<>();
        AtomicReference<String> receivedSig = new AtomicReference<>();

        HttpServer server = startServer(exchange -> {
            receivedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            receivedContentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
            receivedSig.set(exchange.getRequestHeaders().getFirst("Stripe-Signature"));
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });

        CloudClient client = new CloudClient(urlOf(server), "");
        CloudResponse resp = client.request(CloudRequest.builder("POST", "/api/v1/webhooks/stripe")
                .body("raw-payload".getBytes(StandardCharsets.UTF_8))
                .header("Content-Type", "application/json; charset=utf-8")
                .header("Stripe-Signature", "t=1,v1=abc")
                .header("Authorization", "Bearer attacker")
                .build());

        assertThat(resp.statusCode()).isEqualTo(204);
        assertThat(receivedAuth.get()).isNull();
        assertThat(receivedContentType.get()).isEqualTo("application/json; charset=utf-8");
        assertThat(receivedSig.get()).isEqualTo("t=1,v1=abc");
    }

    @Test
    void doesNotFollowRedirects() throws Exception {
        AtomicBoolean targetHit = new AtomicBoolean(false);
        HttpServer target = startServer(exchange -> {
            targetHit.set(true);
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        HttpServer origin = startServer(exchange -> {
            exchange.getResponseHeaders().set("Location", urlOf(target) + "/leaked");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });

        CloudClient client = new CloudClient(urlOf(origin), "cloud-secret");
        CloudResponse resp = client.request(CloudRequest.get("/api/v1/billing/balance"));

        assertThat(resp.statusCode()).isEqualTo(302);
        assertThat(targetHit.get()).isFalse();
    }

    @Test
    void timeoutAndOversizedBodyMapTo504And502() throws Exception {
        CountDownLatch unblock = new CountDownLatch(1);
        HttpServer server = startServer(new HttpHandler() {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                String path = exchange.getRequestURI().getPath();
                if ("/slow-headers".equals(path)) {
                    try {
                        unblock.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    exchange.sendResponseHeaders(200, -1);
                    exchange.close();
                    return;
                }
                if ("/slow-body".equals(path)) {
                    exchange.sendResponseHeaders(200, 0);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write("{\"part\":".getBytes(StandardCharsets.UTF_8));
                        os.flush();
                        unblock.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return;
                }
                byte[] big = "x".repeat(2048).getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, big.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(big);
                }
            }
        });

        CloudClient client = new CloudClient(urlOf(server), "secret");
        try {
            ResponseEntity<?> headerTimeout = client.proxy(CloudRequest.builder("GET", "/slow-headers")
                    .timeout(Duration.ofMillis(60))
                    .build());
            assertThat(headerTimeout.getStatusCode().value()).isEqualTo(504);
            assertThat(headerTimeout.getBody()).isEqualTo(Map.of("error", "Multica Cloud request timed out"));

            ResponseEntity<?> bodyTimeout = client.proxy(CloudRequest.builder("GET", "/slow-body")
                    .timeout(Duration.ofMillis(60))
                    .build());
            assertThat(bodyTimeout.getStatusCode().value()).isEqualTo(504);
            assertThat(bodyTimeout.getBody()).isEqualTo(Map.of("error", "Multica Cloud request timed out"));

            ResponseEntity<?> tooLarge = client.proxy(CloudRequest.builder("GET", "/large")
                    .maxResponseBodyBytes(1024)
                    .build());
            assertThat(tooLarge.getStatusCode().value()).isEqualTo(502);
            assertThat(tooLarge.getBody()).isEqualTo(Map.of("error", "Multica Cloud request failed"));
        } finally {
            unblock.countDown();
        }
    }

    @Test
    void proxyMapsUpstream401To502AndRelays402AndJsonOrTextVerbatim() throws Exception {
        HttpServer server = startServer(exchange -> {
            String path = exchange.getRequestURI().getPath();
            exchange.getResponseHeaders().set("X-Request-ID", "upstream-req-9");
            switch (path) {
                case "/unauth" -> {
                    byte[] body = "{\"error\":\"bad service token\"}".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(401, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                }
                case "/payment-required" -> {
                    byte[] body = "{\"code\":\"payment_required\",\"error\":\"card declined\"}"
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(402, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                }
                case "/plain-error" -> {
                    byte[] body = "fleet failed\n".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(502, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                }
                default -> {
                    exchange.sendResponseHeaders(204, -1);
                    exchange.close();
                }
            }
        });

        CloudClient client = new CloudClient(urlOf(server), "bad-token");

        // User-facing proxy must NOT leak Cloud 401 to browser sessions.
        ResponseEntity<?> unauthUser = client.proxy(CloudRequest.get("/unauth"));
        assertThat(unauthUser.getStatusCode().value()).isEqualTo(502);
        assertThat(unauthUser.getBody()).isEqualTo(Map.of("error", "Multica Cloud request failed"));

        // Webhook passthrough DOES relay 401 for bad Stripe-Signature.
        ResponseEntity<?> unauthWebhook = client.proxyWebhook(CloudRequest.get("/unauth"));
        assertThat(unauthWebhook.getStatusCode().value()).isEqualTo(401);
        assertThat(new String((byte[]) unauthWebhook.getBody(), StandardCharsets.UTF_8))
                .isEqualTo("{\"error\":\"bad service token\"}");

        // 402 Payment Required is relayed verbatim with X-Request-ID.
        ResponseEntity<?> payment = client.proxy(CloudRequest.get("/payment-required"));
        assertThat(payment.getStatusCode().value()).isEqualTo(402);
        assertThat(payment.getHeaders().getFirst("X-Request-ID")).isEqualTo("upstream-req-9");
        assertThat(new String((byte[]) payment.getBody(), StandardCharsets.UTF_8))
                .isEqualTo("{\"code\":\"payment_required\",\"error\":\"card declined\"}");

        // Non-JSON upstream error text is wrapped into {"error": ...}.
        ResponseEntity<?> plain = client.proxy(CloudRequest.get("/plain-error"));
        assertThat(plain.getStatusCode().value()).isEqualTo(502);
        assertThat(plain.getBody()).isEqualTo(Map.of("error", "fleet failed"));

        // Empty 204 body keeps status and has null body.
        ResponseEntity<?> empty = client.proxy(CloudRequest.get("/empty"));
        assertThat(empty.getStatusCode().value()).isEqualTo(204);
        assertThat(empty.getBody()).isNull();

        // Network failure (closed port) maps to 502.
        server.stop(0);
        ResponseEntity<?> down = client.proxy(CloudRequest.get("/unauth"));
        assertThat(down.getStatusCode().value()).isEqualTo(502);
        assertThat(down.getBody()).isEqualTo(Map.of("error", "Multica Cloud request failed"));
    }

    @Test
    void resolveRequestIdPrefersHeaderThenAttribute() {
        MockHttpServletRequest req = new MockHttpServletRequest();
        assertThat(CloudClient.resolveRequestId(req)).isEmpty();
        req.setAttribute("X-Request-ID", "attr-id");
        assertThat(CloudClient.resolveRequestId(req)).isEqualTo("attr-id");
        req.addHeader("X-Request-ID", "hdr-id");
        assertThat(CloudClient.resolveRequestId(req)).isEqualTo("hdr-id");
    }
}
