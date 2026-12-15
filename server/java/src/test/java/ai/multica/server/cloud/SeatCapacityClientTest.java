package ai.multica.server.cloud;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;

class SeatCapacityClientTest {
    private static final ObjectMapper JSON = new ObjectMapper();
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
        SeatCapacityClient client = new SeatCapacityClient("   ", "secret");
        assertThat(client.enabled()).isFalse();
        assertThat(client.misconfigured()).isFalse();
        assertThat(client.recoveryAvailable()).isFalse();

        SeatCapacityDecision decision = client.reserve(UUID.randomUUID(), UUID.randomUUID(), Instant.now());
        assertThat(decision.managed()).isFalse();
        assertThat(decision.allowed()).isTrue();
    }

    @Test
    void failsClosedWhenCloudUrlIsNonBlankAndMalformed() {
        UUID ws = UUID.randomUUID();
        UUID id = UUID.randomUUID();
        Instant expires = Instant.parse("2026-12-14T15:00:00Z");

        for (String badUrl : List.of(
                "http://%",
                "/",
                "not-a-url",
                "ftp://cloud.internal",
                "https://user:password@example.com",
                "https://example.com?query=1",
                "https://example.com#frag")) {
            SeatCapacityClient client = new SeatCapacityClient(badUrl, "secret");
            assertThat(client.enabled()).as("enabled for %s", badUrl).isTrue();
            assertThat(client.misconfigured()).as("misconfigured for %s", badUrl).isTrue();
            assertThat(client.recoveryAvailable()).as("recoveryAvailable for %s", badUrl).isFalse();

            for (Runnable op : List.<Runnable>of(
                    () -> client.reserve(ws, id, expires),
                    () -> client.claim(ws, id),
                    () -> client.consume(ws, id),
                    () -> client.confirm(ws, id, id),
                    () -> client.release(ws, id),
                    () -> client.releaseMember(ws, id),
                    () -> client.getOperation(ws, id))) {
                assertThatThrownBy(op::run)
                        .isInstanceOf(SeatCapacityException.class)
                        .satisfies(ex -> {
                            SeatCapacityException sce = (SeatCapacityException) ex;
                            assertThat(sce.isUnavailable()).isTrue();
                            ResponseEntity<Map<String, String>> resp = sce.toResponse();
                            assertThat(resp.getStatusCode().value()).isEqualTo(503);
                            assertThat(resp.getBody()).isEqualTo(Map.of(
                                    "code", "seat_capacity_unavailable",
                                    "error", "Member capacity could not be verified. Please try again."));
                        });
            }
        }
    }

    @Test
    void executesAllSevenCapacityOperationsWithExactPathsHeadersAndPayloads() throws Exception {
        UUID ws = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        UUID memberId = UUID.randomUUID();
        Instant expiresAt = Instant.parse("2026-12-14T18:30:00Z");

        record CapturedRequest(String method, String path, String auth, String contentType, JsonNode body) {}
        AtomicReference<CapturedRequest> captured = new AtomicReference<>();

        HttpServer server = startServer(exchange -> {
            byte[] rawBody = exchange.getRequestBody().readAllBytes();
            JsonNode jsonBody = rawBody.length == 0 ? null : JSON.readTree(rawBody);
            captured.set(new CapturedRequest(
                    exchange.getRequestMethod(),
                    exchange.getRequestURI().getPath(),
                    exchange.getRequestHeaders().getFirst("Authorization"),
                    exchange.getRequestHeaders().getFirst("Content-Type"),
                    jsonBody));

            byte[] out = """
                    {
                      "managed": true,
                      "allowed": true,
                      "operation": {
                        "token": "%s",
                        "workspace_id": "%s",
                        "kind": "invitation",
                        "subject_id": "%s",
                        "state": "reserved",
                        "expires_at": "2026-12-14T18:30:00Z"
                      },
                      "capacity": {
                        "purchased_seats": 10,
                        "used_seats": 4,
                        "reserved_seats": 1,
                        "version": 7
                      }
                    }
                    """.formatted(token, ws, token).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, out.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(out);
            }
        });

        SeatCapacityClient client = new SeatCapacityClient(urlOf(server) + "/base", " cloud-secret ");
        assertThat(client.enabled()).isTrue();
        assertThat(client.recoveryAvailable()).isTrue();

        String prefix = "/base/api/v1/internal/subscriptions/" + ws + "/capacity/";

        // 1. reserve
        SeatCapacityDecision res = client.reserve(ws, token, expiresAt);
        assertThat(captured.get().method()).isEqualTo("POST");
        assertThat(captured.get().path()).isEqualTo(prefix + "reserve");
        assertThat(captured.get().auth()).isEqualTo("Bearer cloud-secret");
        assertThat(captured.get().contentType()).isEqualTo("application/json");
        assertThat(captured.get().body().get("token").asText()).isEqualTo(token.toString());
        assertThat(captured.get().body().get("kind").asText()).isEqualTo("invitation");
        assertThat(captured.get().body().get("subject_id").asText()).isEqualTo(token.toString());
        assertThat(captured.get().body().get("expires_at").asText()).isEqualTo("2026-12-14T18:30:00Z");
        assertThat(res.managed()).isTrue();
        assertThat(res.allowed()).isTrue();
        assertThat(res.capacity().purchasedSeats()).isEqualTo(10);
        assertThat(res.operation().state()).isEqualTo("reserved");

        // 2. claim
        client.claim(ws, token);
        assertThat(captured.get().path()).isEqualTo(prefix + "claim");
        assertThat(captured.get().body().get("token").asText()).isEqualTo(token.toString());
        assertThat(captured.get().body().get("kind").asText()).isEqualTo("share_join");
        assertThat(captured.get().body().get("subject_id").asText()).isEqualTo(token.toString());

        // 3. consume
        client.consume(ws, token);
        assertThat(captured.get().path()).isEqualTo(prefix + "consume");
        assertThat(captured.get().body().get("token").asText()).isEqualTo(token.toString());

        // 4. confirm
        client.confirm(ws, token, memberId);
        assertThat(captured.get().path()).isEqualTo(prefix + "confirm");
        assertThat(captured.get().body().get("token").asText()).isEqualTo(token.toString());
        assertThat(captured.get().body().get("member_id").asText()).isEqualTo(memberId.toString());

        // 5. release
        client.release(ws, token);
        assertThat(captured.get().path()).isEqualTo(prefix + "release");
        assertThat(captured.get().body().get("token").asText()).isEqualTo(token.toString());

        // 6. releaseMember
        client.releaseMember(ws, memberId);
        assertThat(captured.get().path()).isEqualTo(prefix + "release-member");
        assertThat(captured.get().body().get("member_id").asText()).isEqualTo(memberId.toString());

        // 7. getOperation
        client.getOperation(ws, token);
        assertThat(captured.get().method()).isEqualTo("GET");
        assertThat(captured.get().path()).isEqualTo(prefix + "operations/" + token);
        assertThat(captured.get().contentType()).isNull();
    }

    @Test
    void mapsRateLimit429Overcommitted409Full409NotFound404RedirectAndTimeoutToExactResponses()
            throws Exception {
        AtomicBoolean redirectTargetHit = new AtomicBoolean(false);
        HttpServer redirectTarget = startServer(exchange -> {
            redirectTargetHit.set(true);
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });

        CountDownLatch stallLatch = new CountDownLatch(1);
        AtomicReference<String> mode = new AtomicReference<>("full");

        HttpServer server = startServer(exchange -> {
            switch (mode.get()) {
                case "full" -> {
                    byte[] out = "{\"managed\":true,\"allowed\":false,\"reason\":\"capacity_full\"}"
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, out.length);
                    exchange.getResponseBody().write(out);
                    exchange.close();
                }
                case "unexpected_reject" -> {
                    byte[] out = "{\"managed\":true,\"allowed\":false,\"reason\":\"invalid_state\"}"
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, out.length);
                    exchange.getResponseBody().write(out);
                    exchange.close();
                }
                case "429_proxy" -> {
                    byte[] out = "rate limited by ingress".getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Retry-After", "3");
                    exchange.sendResponseHeaders(429, out.length);
                    exchange.getResponseBody().write(out);
                    exchange.close();
                }
                case "429_scoped_no_header" -> {
                    exchange.getResponseHeaders().set("X-Multica-RateLimit-Scope", "workspace");
                    exchange.sendResponseHeaders(429, -1);
                    exchange.close();
                }
                case "409_overcommitted" -> {
                    byte[] out = "{\"code\":\"capacity_overcommitted\",\"error\":\"overcommitted\"}"
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(409, out.length);
                    exchange.getResponseBody().write(out);
                    exchange.close();
                }
                case "409_other" -> {
                    byte[] out = "{\"code\":\"other_conflict\"}".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(409, out.length);
                    exchange.getResponseBody().write(out);
                    exchange.close();
                }
                case "404" -> {
                    exchange.sendResponseHeaders(404, -1);
                    exchange.close();
                }
                case "redirect" -> {
                    exchange.getResponseHeaders().set("Location", urlOf(redirectTarget));
                    exchange.sendResponseHeaders(307, -1);
                    exchange.close();
                }
                case "timeout" -> {
                    try {
                        stallLatch.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    exchange.sendResponseHeaders(200, -1);
                    exchange.close();
                }
            }
        });

        SeatCapacityClient client = new SeatCapacityClient(
                urlOf(server),
                "secret",
                null,
                Duration.ofMillis(75),
                Clock.fixed(Instant.parse("2030-01-01T00:00:00Z"), ZoneOffset.UTC));
        UUID ws = UUID.randomUUID();
        UUID token = UUID.randomUUID();

        try {
            // 1. capacity_full -> 409 seat_capacity_full
            SeatCapacityDecision full = client.reserve(ws, token, Instant.parse("2030-01-01T01:00:00Z"));
            assertThat(full.isCapacityFull()).isTrue();
            assertThatThrownBy(full::requireReservationAllowed)
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> {
                        ResponseEntity<Map<String, String>> resp = ((SeatCapacityException) ex).toResponse();
                        assertThat(resp.getStatusCode().value()).isEqualTo(409);
                        assertThat(resp.getBody()).isEqualTo(Map.of(
                                "code", "seat_capacity_full",
                                "error", "No purchased member seats are available. Add seats in Billing before adding another member."));
                    });

            // 2. Unexpected reservation rejection reason -> 503 seat_capacity_unavailable (while consume treats as 409 full)
            mode.set("unexpected_reject");
            SeatCapacityDecision badState = client.reserve(ws, token, Instant.parse("2030-01-01T01:00:00Z"));
            assertThatThrownBy(badState::requireReservationAllowed)
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> assertThat(((SeatCapacityException) ex).toResponse().getStatusCode().value())
                            .isEqualTo(503));
            assertThatThrownBy(badState::requireAdmissionAllowed)
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> assertThat(((SeatCapacityException) ex).toResponse().getStatusCode().value())
                            .isEqualTo(409));

            // 3. 429 proxy text response with Retry-After: 3
            mode.set("429_proxy");
            assertThatThrownBy(() -> client.consume(ws, token))
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> {
                        SeatCapacityException sce = (SeatCapacityException) ex;
                        assertThat(sce.isRateLimited()).isTrue();
                        assertThat(sce.retryAfter()).isEqualTo(Duration.ofSeconds(3));
                        assertThat(sce.rateLimitScope()).isEmpty();
                        ResponseEntity<Map<String, String>> resp = sce.toResponse();
                        assertThat(resp.getStatusCode().value()).isEqualTo(429);
                        assertThat(resp.getHeaders().getFirst("Cache-Control")).isEqualTo("no-store");
                        assertThat(resp.getHeaders().getFirst("Retry-After")).isEqualTo("3");
                        assertThat(resp.getBody()).isEqualTo(Map.of(
                                "code", "seat_capacity_rate_limited",
                                "error", "Member capacity is busy. Please retry shortly."));
                    });

            // 4. 429 workspace-scoped without Retry-After clamps Retry-After response header to 1
            mode.set("429_scoped_no_header");
            assertThatThrownBy(() -> client.claim(ws, token))
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> {
                        SeatCapacityException sce = (SeatCapacityException) ex;
                        assertThat(sce.isRateLimited()).isTrue();
                        assertThat(sce.rateLimitScope()).isEqualTo("workspace");
                        ResponseEntity<Map<String, String>> resp = sce.toResponse();
                        assertThat(resp.getHeaders().getFirst("Retry-After")).isEqualTo("1");
                        assertThat(resp.getHeaders().getFirst("Cache-Control")).isEqualTo("no-store");
                    });

            // 5. 409 capacity_overcommitted -> 409 seat_capacity_overcommitted
            mode.set("409_overcommitted");
            assertThatThrownBy(() -> client.claim(ws, token))
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> {
                        SeatCapacityException sce = (SeatCapacityException) ex;
                        assertThat(sce.isCapacityOvercommitted()).isTrue();
                        ResponseEntity<Map<String, String>> resp = sce.toResponse();
                        assertThat(resp.getStatusCode().value()).isEqualTo(409);
                        assertThat(resp.getBody()).isEqualTo(Map.of(
                                "code", "seat_capacity_overcommitted",
                                "error", "Workspace members exceed purchased seats. Add enough seats or remove members before adding another member."));
                    });

            // 6. Unrelated 409 conflict fails closed to 503 seat_capacity_unavailable
            mode.set("409_other");
            assertThatThrownBy(() -> client.claim(ws, token))
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> {
                        SeatCapacityException sce = (SeatCapacityException) ex;
                        assertThat(sce.isCapacityOvercommitted()).isFalse();
                        assertThat(sce.toResponse().getStatusCode().value()).isEqualTo(503);
                    });

            // 7. 404 Not Found exposes isNotFound() for idempotent release handling and maps to 503 otherwise
            mode.set("404");
            assertThatThrownBy(() -> client.release(ws, token))
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> {
                        SeatCapacityException sce = (SeatCapacityException) ex;
                        assertThat(sce.isNotFound()).isTrue();
                        assertThat(sce.toResponse().getStatusCode().value()).isEqualTo(503);
                    });

            // 8. Redirect is NOT followed and fails closed with 503
            mode.set("redirect");
            assertThatThrownBy(() -> client.release(ws, token))
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> assertThat(((SeatCapacityException) ex).toResponse().getStatusCode().value())
                            .isEqualTo(503));
            assertThat(redirectTargetHit.get()).isFalse();

            // 9. Timeout fails closed with 503
            mode.set("timeout");
            assertThatThrownBy(() -> client.getOperation(ws, token))
                    .isInstanceOf(SeatCapacityException.class)
                    .satisfies(ex -> assertThat(((SeatCapacityException) ex).toResponse().getStatusCode().value())
                            .isEqualTo(503));
        } finally {
            stallLatch.countDown();
        }
    }

    @Test
    void parseRetryAfterSupportsSecondsAndHttpDates() {
        Instant now = Instant.parse("2030-01-01T00:00:00Z");
        assertThat(SeatCapacityClient.parseRetryAfter("7", now)).isEqualTo(Duration.ofSeconds(7));
        assertThat(SeatCapacityClient.parseRetryAfter("0", now)).isEqualTo(Duration.ZERO);
        assertThat(SeatCapacityClient.parseRetryAfter("-5", now)).isEqualTo(Duration.ZERO);
        assertThat(SeatCapacityClient.parseRetryAfter("Tue, 01 Jan 2030 00:00:07 GMT", now))
                .isEqualTo(Duration.ofSeconds(7));
        assertThat(SeatCapacityClient.parseRetryAfter("Tue, 01 Jan 2030 00:00:00 GMT", now))
                .isEqualTo(Duration.ZERO);
        assertThat(SeatCapacityClient.parseRetryAfter("not-a-date", now)).isEqualTo(Duration.ZERO);
    }
}
