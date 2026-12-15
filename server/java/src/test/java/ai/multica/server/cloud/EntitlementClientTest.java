package ai.multica.server.cloud;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class EntitlementClientTest {
    private static final String VALID_AUTOPILOT_GATE = """
            "autopilot_runs": {
              "action": "enforce",
              "limit": 23,
              "period_start": "2026-12-01T00:00:00Z",
              "period_end": "2027-01-01T00:00:00Z",
              "reset_at": "2027-01-01T00:00:00Z",
              "notifications": { "on_rejection": "first_rejection_per_period" }
            }
            """;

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

    private static void respondJson(com.sun.net.httpserver.HttpExchange exchange, int status, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String samplePolicyJson(long policyRev, long subVer, long validForSec, String action) {
        String gateBody = "off".equals(action)
                ? "\"autopilot_runs\": {\"action\": \"off\"}"
                : """
                  "autopilot_runs": {
                    "action": "%s",
                    "limit": 23,
                    "period_start": "2026-12-01T00:00:00Z",
                    "period_end": "2027-01-01T00:00:00Z",
                    "reset_at": "2027-01-01T00:00:00Z",
                    "notifications": { "on_rejection": "first_rejection_per_period" }
                  }
                  """.formatted(action);
        return """
                {
                  "schema_version": 1,
                  "policy_revision": %d,
                  "subscription_version": %d,
                  "valid_until": "2030-01-01T00:00:00Z",
                  "valid_for_seconds": %d,
                  "gates": { %s }
                }
                """.formatted(policyRev, subVer, validForSec, gateBody);
    }

    static final class MutableClock extends Clock {
        private volatile Instant now;

        MutableClock(Instant initial) {
            this.now = initial;
        }

        void advance(Duration delta) {
            this.now = this.now.plus(delta);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    static final class RecordingObserver implements EntitlementObserver {
        final List<String> cache = new CopyOnWriteArrayList<>();
        final List<String> refresh = new CopyOnWriteArrayList<>();
        final List<String> decisions = new CopyOnWriteArrayList<>();
        final AtomicInteger regressions = new AtomicInteger();

        @Override
        public void recordEntitlementCache(String outcome) {
            cache.add(outcome);
        }

        @Override
        public void recordEntitlementRefresh(String outcome, double durationSeconds) {
            refresh.add(outcome);
        }

        @Override
        public void recordEntitlementDecision(String gate, String action, String reason) {
            decisions.add(gate + "/" + action + "/" + reason);
        }

        @Override
        public void recordEntitlementVersionRegression() {
            regressions.incrementAndGet();
        }
    }

    @Test
    void disabledAndMalformedBaseUrlFailOpenWithoutNetworkIo() {
        for (String rawUrl : List.of("", "   ", "ftp://cloud.internal", "https://user:pass@cloud.internal", "http://%")) {
            EntitlementClient client = new EntitlementClient(rawUrl, "secret");
            assertThat(client.enabled()).isFalse();

            UUID ws = UUID.randomUUID();
            GateDecision gate = client.gate(ws, GateName.AUTOPILOT_RUNS);
            assertThat(gate.action()).isEqualTo(EntitlementAction.OFF);
            assertThat(gate.reason()).isEqualTo(EntitlementReason.DISABLED);

            PaidFeatureCheck featureCheck = client.checkPaidFeature(ws, FeatureName.PRIVATE_PROJECTS);
            assertThat(featureCheck.allowed()).isTrue();
            assertThat(featureCheck.decision().action()).isEqualTo(EntitlementAction.OFF);
            assertThat(featureCheck.decision().reason()).isEqualTo(EntitlementReason.DISABLED);
            assertThat(featureCheck.rejectionResponse()).isNull();
        }
    }

    @Test
    void invalidWorkspaceAndUnknownGateOrFeatureDoNotFetch() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        HttpServer server = startServer(exchange -> {
            calls.incrementAndGet();
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });

        RecordingObserver observer = new RecordingObserver();
        EntitlementClient client = new EntitlementClient(
                urlOf(server), "secret", null, null, null, 100, Clock.systemUTC(), observer, null, null);

        assertThat(client.gate(null, GateName.AUTOPILOT_RUNS).reason())
                .isEqualTo(EntitlementReason.INVALID_WORKSPACE);
        assertThat(client.gate(new UUID(0L, 0L), GateName.AUTOPILOT_RUNS).reason())
                .isEqualTo(EntitlementReason.INVALID_WORKSPACE);
        assertThat(client.gate(UUID.randomUUID(), "future_gate").reason())
                .isEqualTo(EntitlementReason.UNKNOWN_GATE);
        assertThat(client.feature(new UUID(0L, 0L), FeatureName.PRIVATE_PROJECTS).reason())
                .isEqualTo(EntitlementReason.INVALID_WORKSPACE);
        assertThat(client.feature(UUID.randomUUID(), "unknown_feature").reason())
                .isEqualTo(EntitlementReason.UNKNOWN_GATE);
        assertThat(calls.get()).isZero();
        assertThat(observer.decisions).containsExactly(
                "autopilot_runs/off/invalid_workspace",
                "autopilot_runs/off/invalid_workspace",
                "unknown/off/unknown_gate",
                "feature:private_projects/off/invalid_workspace",
                "feature:unknown/off/unknown_gate");
    }

    @Test
    void fetchesFullPolicyValidates64BitStorageOptionalGatesAndPaidFeatures() throws Exception {
        UUID workspaceId = UUID.randomUUID();
        AtomicReference<String> authHeader = new AtomicReference<>();
        AtomicReference<String> userHeader = new AtomicReference<>();
        AtomicReference<String> requestPath = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger();

        String body = """
                {
                  "schema_version": 1,
                  "policy_revision": 10,
                  "subscription_version": 42,
                  "valid_until": "2026-12-14T12:05:00Z",
                  "valid_for_seconds": 300,
                  "gates": {
                    %s,
                    "members": { "action": "enforce", "limit": 5 },
                    "guest_count": { "action": "observe", "limit": 10 },
                    "storage_bytes": { "action": "enforce", "limit": 5368709120 },
                    "dashboard_history_days": { "action": "enforce", "limit": 30, "notifications": { "on_rejection": "future_mode" } },
                    "app_tool_calls": {
                      "action": "enforce",
                      "limit": 1000,
                      "period_start": "2026-12-01T00:00:00Z",
                      "period_end": "2027-01-01T00:00:00Z",
                      "reset_at": "2027-01-01T01:00:00Z",
                      "notifications": { "on_rejection": "first_rejection_per_limit" }
                    },
                    "future_unknown_gate": "ignored"
                  },
                  "features": {
                    "private_projects": { "action": "enforce" },
                    "guests": { "action": "observe" },
                    "agent_invocation_members": { "action": "off" },
                    "runtime_member_sharing": { "action": "enforce" },
                    "team_app_accounts": { "action": "observe" }
                  }
                }
                """.formatted(VALID_AUTOPILOT_GATE);

        HttpServer server = startServer(exchange -> {
            calls.incrementAndGet();
            requestPath.set(exchange.getRequestURI().getPath());
            authHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
            userHeader.set(exchange.getRequestHeaders().getFirst("X-User-ID"));
            respondJson(exchange, 200, body);
        });

        EntitlementClient client = new EntitlementClient(urlOf(server) + "/base/", " service-token ");

        GateDecision autopilot = client.gate(workspaceId, GateName.AUTOPILOT_RUNS);
        assertThat(requestPath.get()).isEqualTo("/base/api/v1/internal/entitlement-policies/" + workspaceId);
        assertThat(authHeader.get()).isEqualTo("Bearer service-token");
        assertThat(userHeader.get()).isNull();
        assertThat(autopilot.action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(autopilot.limit()).isEqualTo(23L);
        assertThat(autopilot.reason()).isEqualTo(EntitlementReason.REFRESHED);
        assertThat(autopilot.policyRevision()).isEqualTo(10L);
        assertThat(autopilot.subscriptionVersion()).isEqualTo(42L);
        assertThat(autopilot.gate().notifications().onRejection())
                .isEqualTo(EntitlementGate.NOTIFICATION_FIRST_REJECTION_PER_PERIOD);

        // Subsequent reads for the same workspace reuse the cached snapshot without extra HTTP I/O.
        GateDecision storage = client.gate(workspaceId, GateName.STORAGE_BYTES);
        assertThat(storage.action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(storage.limit()).isEqualTo(5_368_709_120L);
        assertThat(storage.reason()).isEqualTo(EntitlementReason.CACHE_FRESH);

        GateDecision history = client.gate(workspaceId, "dashboard_history_days");
        assertThat(history.action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(history.gate().limitInt()).isEqualTo(30);
        // Unknown notification mode is dropped without invalidating the gate.
        assertThat(history.gate().notifications()).isNull();

        GateDecision appTools = client.gate(workspaceId, GateName.APP_TOOL_CALLS);
        assertThat(appTools.action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(appTools.limit()).isEqualTo(1000L);
        assertThat(appTools.gate().notifications().onRejection())
                .isEqualTo(EntitlementGate.NOTIFICATION_FIRST_REJECTION_PER_LIMIT);

        PaidFeatureCheck locked = client.checkPaidFeature(workspaceId, FeatureName.PRIVATE_PROJECTS);
        assertThat(locked.allowed()).isFalse();
        assertThat(locked.rejected()).isTrue();
        assertThat(locked.rejectionResponse().getStatusCode().value()).isEqualTo(403);
        assertThat(locked.rejectionResponse().getBody()).isEqualTo(Map.of(
                "code", "feature_locked",
                "feature", "private_projects",
                "error", "This feature is not included in the workspace's plan. Existing settings keep working; upgrade to add more."));

        PaidFeatureCheck observed = client.checkPaidFeature(workspaceId, "guests");
        assertThat(observed.allowed()).isTrue();
        assertThat(observed.decision().action()).isEqualTo(EntitlementAction.OBSERVE);
        assertThat(observed.rejectionResponse()).isNull();

        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void optionalGatesAndFeaturesFailOpenIndependentlyWithoutBreakingAutopilot() throws Exception {
        String body = """
                {
                  "schema_version": 1,
                  "policy_revision": 6,
                  "subscription_version": 1,
                  "valid_until": "2030-01-01T00:00:00Z",
                  "valid_for_seconds": 60,
                  "gates": {
                    %s,
                    "members": { "action": "enforce", "limit": "five" },
                    "dashboard_history_days": { "action": "enforce", "limit": 30.5 },
                    "app_tool_calls": { "action": "enforce", "limit": 100 },
                    "guest_count": { "action": "enforce", "limit": 10, "period_start": "2026-12-01T00:00:00Z" }
                  },
                  "features": {
                    "private_projects": { "action": "enforce" },
                    "guests": { "action": 123 },
                    "runtime_member_sharing": "enforce"
                  }
                }
                """.formatted(VALID_AUTOPILOT_GATE);

        HttpServer server = startServer(exchange -> respondJson(exchange, 200, body));
        EntitlementClient client = new EntitlementClient(urlOf(server), "");
        UUID ws = UUID.randomUUID();

        // Mandatory autopilot_runs stays enforced.
        assertThat(client.gate(ws, GateName.AUTOPILOT_RUNS).action()).isEqualTo(EntitlementAction.ENFORCE);
        // Missing optional gate -> GATE_MISSING.
        GateDecision storage = client.gate(ws, GateName.STORAGE_BYTES);
        assertThat(storage.action()).isEqualTo(EntitlementAction.OFF);
        assertThat(storage.reason()).isEqualTo(EntitlementReason.GATE_MISSING);
        assertThat(storage.policyRevision()).isEqualTo(6L);
        // Malformed optional gates -> GATE_INVALID.
        for (GateName badGate : List.of(
                GateName.MEMBERS,
                GateName.DASHBOARD_HISTORY_DAYS,
                GateName.APP_TOOL_CALLS,
                GateName.GUEST_COUNT)) {
            GateDecision d = client.gate(ws, badGate);
            assertThat(d.action()).as("%s action", badGate).isEqualTo(EntitlementAction.OFF);
            assertThat(d.reason()).as("%s reason", badGate).isEqualTo(EntitlementReason.GATE_INVALID);
        }

        // Valid feature still enforces; malformed -> FEATURE_INVALID; omitted -> FEATURE_MISSING.
        assertThat(client.feature(ws, FeatureName.PRIVATE_PROJECTS).action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(client.feature(ws, FeatureName.GUESTS).reason()).isEqualTo(EntitlementReason.FEATURE_INVALID);
        assertThat(client.feature(ws, FeatureName.RUNTIME_MEMBER_SHARING).reason())
                .isEqualTo(EntitlementReason.FEATURE_INVALID);
        assertThat(client.feature(ws, FeatureName.TEAM_APP_ACCOUNTS).reason())
                .isEqualTo(EntitlementReason.FEATURE_MISSING);
    }

    @Test
    void coldFailuresAndTopLevelSchemaViolationsFailOpen() throws Exception {
        record Case(String name, int status, String body, EntitlementReason expectedReason) {}

        String oversized = "x".repeat(EntitlementClient.MAX_RESPONSE_BODY_BYTES + 10);
        List<Case> cases = List.of(
                new Case("unauthorized", 401, "", EntitlementReason.UNAVAILABLE),
                new Case("not_found", 404, "", EntitlementReason.UNAVAILABLE),
                new Case("503_with_large_error_page", 503, oversized, EntitlementReason.UNAVAILABLE),
                new Case("200_oversized", 200, oversized, EntitlementReason.INVALID_POLICY),
                new Case("malformed_json", 200, "{", EntitlementReason.INVALID_POLICY),
                new Case("bad_schema_version", 200,
                        samplePolicyJson(1, 0, 60, "enforce").replace("\"schema_version\": 1", "\"schema_version\": 2"),
                        EntitlementReason.INVALID_POLICY),
                new Case("zero_policy_revision", 200, samplePolicyJson(0, 0, 60, "enforce"),
                        EntitlementReason.INVALID_POLICY),
                new Case("negative_subscription_version", 200, samplePolicyJson(1, -1, 60, "enforce"),
                        EntitlementReason.INVALID_POLICY),
                new Case("excessive_ttl", 200, samplePolicyJson(1, 0, 301, "enforce"),
                        EntitlementReason.INVALID_POLICY),
                new Case("zero_valid_until", 200,
                        samplePolicyJson(1, 0, 60, "enforce")
                                .replace("2030-01-01T00:00:00Z", "0001-01-01T00:00:00Z"),
                        EntitlementReason.INVALID_POLICY),
                new Case("missing_autopilot_runs", 200, """
                        {
                          "schema_version": 1,
                          "policy_revision": 1,
                          "subscription_version": 0,
                          "valid_until": "2030-01-01T00:00:00Z",
                          "valid_for_seconds": 60,
                          "gates": { "members": { "action": "enforce", "limit": 5 } }
                        }
                        """, EntitlementReason.INVALID_POLICY),
                new Case("reset_not_after_period_start", 200,
                        samplePolicyJson(1, 0, 60, "enforce")
                                .replace("\"reset_at\": \"2027-01-01T00:00:00Z\"",
                                        "\"reset_at\": \"2026-12-01T00:00:00Z\""),
                        EntitlementReason.INVALID_POLICY));

        for (Case tc : cases) {
            HttpServer server = startServer(exchange -> respondJson(exchange, tc.status(), tc.body()));
            EntitlementClient client = new EntitlementClient(urlOf(server), "");
            GateDecision decision = client.gate(UUID.randomUUID(), GateName.AUTOPILOT_RUNS);
            assertThat(decision.action()).as(tc.name()).isEqualTo(EntitlementAction.OFF);
            assertThat(decision.reason()).as(tc.name()).isEqualTo(tc.expectedReason());
        }
    }

    @Test
    void staleDowngradesEnforceToObserveRespects5sFailureBackoffAndExpiresAfter15m() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-14T09:00:00Z"));
        AtomicBoolean fail = new AtomicBoolean(false);
        AtomicInteger calls = new AtomicInteger();

        String policyJson = """
                {
                  "schema_version": 1,
                  "policy_revision": 4,
                  "subscription_version": 2,
                  "valid_until": "2030-01-01T00:00:00Z",
                  "valid_for_seconds": 10,
                  "gates": {
                    %s,
                    "guest_count": { "action": "observe", "limit": 10 }
                  },
                  "features": {
                    "private_projects": { "action": "enforce" },
                    "guests": { "action": "observe" }
                  }
                }
                """.formatted(VALID_AUTOPILOT_GATE);

        HttpServer server = startServer(exchange -> {
            calls.incrementAndGet();
            if (fail.get()) {
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
                return;
            }
            respondJson(exchange, 200, policyJson);
        });

        RecordingObserver observer = new RecordingObserver();
        EntitlementClient client = new EntitlementClient(
                urlOf(server),
                "secret",
                null,
                Duration.ofSeconds(1),
                Duration.ofMinutes(15),
                100,
                clock,
                observer,
                null,
                null);
        UUID ws = UUID.randomUUID();

        // 1. Cold fetch -> ENFORCE.
        GateDecision fresh = client.gate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(fresh.action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(fresh.downgraded()).isFalse();
        assertThat(calls.get()).isEqualTo(1);

        // 2. Cloud goes down after TTL (10s). Stale policy downgrades ENFORCE -> OBSERVE with downgraded=true!
        fail.set(true);
        clock.advance(Duration.ofSeconds(11));
        GateDecision staleGate = client.gate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(staleGate.action()).isEqualTo(EntitlementAction.OBSERVE);
        assertThat(staleGate.reason()).isEqualTo(EntitlementReason.STALE);
        assertThat(staleGate.downgraded()).isTrue();
        assertThat(staleGate.limit()).isEqualTo(23L);
        assertThat(calls.get()).isEqualTo(2);

        // Configured OBSERVE stays OBSERVE with downgraded=false; retry within 5s is suppressed!
        clock.advance(Duration.ofSeconds(2));
        GateDecision staleObserveGate = client.gate(ws, GateName.GUEST_COUNT);
        assertThat(staleObserveGate.action()).isEqualTo(EntitlementAction.OBSERVE);
        assertThat(staleObserveGate.reason()).isEqualTo(EntitlementReason.STALE);
        assertThat(staleObserveGate.downgraded()).isFalse();
        assertThat(calls.get()).isEqualTo(2); // Suppressed by 5s retryAfter backoff!

        PaidFeatureCheck staleEnforceFeature = client.checkPaidFeature(ws, FeatureName.PRIVATE_PROJECTS);
        assertThat(staleEnforceFeature.allowed()).isTrue();
        assertThat(staleEnforceFeature.decision().action()).isEqualTo(EntitlementAction.OBSERVE);
        assertThat(staleEnforceFeature.decision().downgraded()).isTrue();

        FeatureDecision staleObserveFeature = client.feature(ws, FeatureName.GUESTS);
        assertThat(staleObserveFeature.action()).isEqualTo(EntitlementAction.OBSERVE);
        assertThat(staleObserveFeature.downgraded()).isFalse();

        // 3. Past 15m staleUntil (10s fresh + 15m stale = 910s from t0; we are at t0+13s, advance 15m):
        clock.advance(Duration.ofMinutes(15));
        GateDecision expired = client.gate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(expired.action()).isEqualTo(EntitlementAction.OFF);
        assertThat(expired.reason()).isEqualTo(EntitlementReason.UNAVAILABLE);
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void versionRegressionIsRejectedDuringStaleWindowAndAcceptedAfterwards() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-14T09:00:00Z"));
        AtomicLong subVersion = new AtomicLong(5L);
        AtomicReference<String> action = new AtomicReference<>("enforce");

        HttpServer server = startServer(exchange ->
                respondJson(exchange, 200, samplePolicyJson(1, subVersion.get(), 10, action.get())));

        RecordingObserver observer = new RecordingObserver();
        EntitlementClient client = new EntitlementClient(
                urlOf(server),
                "",
                null,
                Duration.ofSeconds(1),
                Duration.ofMinutes(15),
                100,
                clock,
                observer,
                null,
                null);
        UUID ws = UUID.randomUUID();

        GateDecision initial = client.gate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(initial.subscriptionVersion()).isEqualTo(5L);
        assertThat(initial.action()).isEqualTo(EntitlementAction.ENFORCE);

        // Regress version to 4 while still inside the 15-minute stale window.
        subVersion.set(4L);
        action.set("off");
        clock.advance(Duration.ofSeconds(11));

        GateDecision regressed = client.gate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(regressed.subscriptionVersion()).isEqualTo(5L);
        assertThat(regressed.action()).isEqualTo(EntitlementAction.OBSERVE);
        assertThat(regressed.downgraded()).isTrue();
        assertThat(regressed.reason()).isEqualTo(EntitlementReason.STALE);
        assertThat(observer.regressions.get()).isEqualTo(1);

        // Once the 15-minute stale window ends, Cloud rollback to version 4 is accepted.
        clock.advance(Duration.ofMinutes(15));
        GateDecision recovered = client.gate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(recovered.subscriptionVersion()).isEqualTo(4L);
        assertThat(recovered.action()).isEqualTo(EntitlementAction.OFF);
        assertThat(recovered.reason()).isEqualTo(EntitlementReason.REFRESHED);
    }

    @Test
    void singleflightDeduplicatesConcurrentWorkspaceMissesAndBoundedLruEvictsOldest() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch requestEntered = new CountDownLatch(1);
        CountDownLatch releaseServer = new CountDownLatch(1);

        HttpServer server = startServer(exchange -> {
            if (calls.incrementAndGet() == 1) {
                requestEntered.countDown();
                try {
                    releaseServer.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            respondJson(exchange, 200, samplePolicyJson(2, 1, 60, "enforce"));
        });

        EntitlementClient client = new EntitlementClient(
                urlOf(server), "", null, Duration.ofSeconds(3), Duration.ofMinutes(15), 2, Clock.systemUTC(), null, null, null);
        UUID ws1 = UUID.randomUUID();

        int workers = 24;
        CountDownLatch startGun = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<GateDecision>> futures = new ArrayList<>(workers);
            for (int i = 0; i < workers; i++) {
                futures.add(pool.submit(() -> {
                    startGun.await();
                    return client.gate(ws1, GateName.AUTOPILOT_RUNS);
                }));
            }
            startGun.countDown();
            assertThat(requestEntered.await(2, TimeUnit.SECONDS)).isTrue();
            releaseServer.countDown();

            for (Future<GateDecision> future : futures) {
                GateDecision d = future.get(2, TimeUnit.SECONDS);
                assertThat(d.action()).isEqualTo(EntitlementAction.ENFORCE);
            }
        }
        assertThat(calls.get()).isEqualTo(1);

        // Verify bounded LRU (capacity = 2): adding ws2 and ws3 evicts ws1.
        UUID ws2 = UUID.randomUUID();
        UUID ws3 = UUID.randomUUID();
        client.gate(ws2, GateName.AUTOPILOT_RUNS);
        client.gate(ws3, GateName.AUTOPILOT_RUNS);
        assertThat(client.cacheSize()).isEqualTo(2);

        // ws2 is still cached (no HTTP call); ws1 was evicted (triggers HTTP call).
        int beforeWs2 = calls.get();
        client.gate(ws2, GateName.AUTOPILOT_RUNS);
        assertThat(calls.get()).isEqualTo(beforeWs2);

        client.gate(ws1, GateName.AUTOPILOT_RUNS);
        assertThat(calls.get()).isEqualTo(beforeWs2 + 1);
        assertThat(client.cacheSize()).isEqualTo(2);
    }

    @Test
    void refreshGateRespects5sReuseWindowWhileRefreshGateNowFetchesImmediately() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-14T09:00:00Z"));
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<String> action = new AtomicReference<>("enforce");

        HttpServer server = startServer(exchange -> {
            int n = calls.incrementAndGet();
            respondJson(exchange, 200, samplePolicyJson(5, n, 60, action.get()));
        });

        EntitlementClient client = new EntitlementClient(
                urlOf(server), "", null, Duration.ofSeconds(1), Duration.ofMinutes(15), 100, clock, null, null, null);
        UUID ws = UUID.randomUUID();

        assertThat(client.gate(ws, GateName.AUTOPILOT_RUNS).action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(calls.get()).isEqualTo(1);

        // 1s later (< 5s minForcedRefreshAge), RefreshGate reuses the young cached snapshot.
        action.set("off");
        clock.advance(Duration.ofSeconds(1));
        GateDecision reused = client.refreshGate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(reused.action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(reused.reason()).isEqualTo(EntitlementReason.CACHE_FRESH);
        assertThat(calls.get()).isEqualTo(1);

        // RefreshGateNow skips the 5s reuse window and fetches immediately.
        GateDecision immediate = client.refreshGateNow(ws, GateName.AUTOPILOT_RUNS);
        assertThat(immediate.action()).isEqualTo(EntitlementAction.OFF);
        assertThat(immediate.reason()).isEqualTo(EntitlementReason.REFRESHED);
        assertThat(calls.get()).isEqualTo(2);

        // Advance >= 5s from last receive time: RefreshGate now performs a real fetch.
        action.set("observe");
        clock.advance(Duration.ofSeconds(5));
        GateDecision forced = client.refreshGate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(forced.action()).isEqualTo(EntitlementAction.OBSERVE);
        assertThat(forced.reason()).isEqualTo(EntitlementReason.REFRESHED);
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void refreshGateFailureFallsBackToStillFreshCachedDecisionAndRedirectsOrTimeoutsFailOpen()
            throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-14T09:00:00Z"));
        AtomicBoolean fail = new AtomicBoolean(false);
        HttpServer server = startServer(exchange -> {
            if (fail.get()) {
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
                return;
            }
            respondJson(exchange, 200, samplePolicyJson(5, 1, 60, "enforce"));
        });

        EntitlementClient client = new EntitlementClient(
                urlOf(server), "", null, Duration.ofMillis(60), Duration.ofMinutes(15), 100, clock, null, null, null);
        UUID ws = UUID.randomUUID();

        assertThat(client.gate(ws, GateName.AUTOPILOT_RUNS).action()).isEqualTo(EntitlementAction.ENFORCE);
        fail.set(true);
        clock.advance(Duration.ofSeconds(6)); // Past 5s reuse window, still within 60s freshUntil

        GateDecision fallback = client.refreshGate(ws, GateName.AUTOPILOT_RUNS);
        assertThat(fallback.action()).isEqualTo(EntitlementAction.ENFORCE);
        assertThat(fallback.reason()).isEqualTo(EntitlementReason.CACHE_FRESH);

        // Redirects are never followed by EntitlementClient.
        AtomicBoolean redirectTargetHit = new AtomicBoolean(false);
        HttpServer target = startServer(exchange -> {
            redirectTargetHit.set(true);
            respondJson(exchange, 200, samplePolicyJson(1, 1, 60, "enforce"));
        });
        HttpServer redirector = startServer(exchange -> {
            exchange.getResponseHeaders().set("Location", urlOf(target));
            exchange.sendResponseHeaders(307, -1);
            exchange.close();
        });
        EntitlementClient redirectClient = new EntitlementClient(urlOf(redirector), "secret");
        GateDecision redirectDecision = redirectClient.gate(UUID.randomUUID(), GateName.AUTOPILOT_RUNS);
        assertThat(redirectDecision.action()).isEqualTo(EntitlementAction.OFF);
        assertThat(redirectDecision.reason()).isEqualTo(EntitlementReason.UNAVAILABLE);
        assertThat(redirectTargetHit.get()).isFalse();

        // Timeout fails open within independent bound.
        CountDownLatch stall = new CountDownLatch(1);
        HttpServer slowServer = startServer(exchange -> {
            try {
                stall.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        try {
            EntitlementClient slowClient = new EntitlementClient(
                    urlOf(slowServer), "", null, Duration.ofMillis(60), Duration.ofMinutes(15), 100, clock, null, null, null);
            GateDecision timedOut = slowClient.gate(UUID.randomUUID(), GateName.AUTOPILOT_RUNS);
            assertThat(timedOut.action()).isEqualTo(EntitlementAction.OFF);
            assertThat(timedOut.reason()).isEqualTo(EntitlementReason.UNAVAILABLE);
        } finally {
            stall.countDown();
        }
    }

    @Test
    void topLevelMalformedFeaturesFieldDoesNotInvalidateGates() throws Exception {
        for (var entry : List.of(
                Map.entry("null", EntitlementReason.FEATURE_MISSING),
                Map.entry("[]", EntitlementReason.FEATURE_INVALID),
                Map.entry("\"enforce\"", EntitlementReason.FEATURE_INVALID))) {
            String body = """
                    {
                      "schema_version": 1,
                      "policy_revision": 4,
                      "subscription_version": 2,
                      "valid_until": "2030-01-01T00:00:00Z",
                      "valid_for_seconds": 60,
                      "gates": { %s },
                      "features": %s
                    }
                    """.formatted(VALID_AUTOPILOT_GATE, entry.getKey());
            HttpServer server = startServer(exchange -> respondJson(exchange, 200, body));
            EntitlementClient client = new EntitlementClient(urlOf(server), "");
            UUID ws = UUID.randomUUID();

            FeatureDecision fd = client.feature(ws, FeatureName.PRIVATE_PROJECTS);
            assertThat(fd.action()).isEqualTo(EntitlementAction.OFF);
            assertThat(fd.reason()).isEqualTo(entry.getValue());
            assertThat(fd.policyRevision()).isEqualTo(4L);

            GateDecision gd = client.gate(ws, GateName.AUTOPILOT_RUNS);
            assertThat(gd.action()).isEqualTo(EntitlementAction.ENFORCE);
        }
    }

    @Test
    void dashboardRangeOutcomeClassificationMatchesGoService() {
        GateDecision off = GateDecision.off(EntitlementReason.DISABLED);
        assertThat(EntitlementClient.dashboardRangeOutcomeFor(off, 90)).isEqualTo("within");

        GateDecision enforce30 = new GateDecision(
                new EntitlementGate(EntitlementAction.ENFORCE, 30L, null, null, null, null),
                EntitlementReason.CACHE_FRESH,
                false,
                1L,
                1L,
                Instant.now());
        assertThat(EntitlementClient.dashboardRangeOutcomeFor(enforce30, 30)).isEqualTo("within");
        assertThat(EntitlementClient.dashboardRangeOutcomeFor(enforce30, 31)).isEqualTo("truncated");

        GateDecision observe30 = new GateDecision(
                new EntitlementGate(EntitlementAction.OBSERVE, 30L, null, null, null, null),
                EntitlementReason.CACHE_FRESH,
                false,
                1L,
                1L,
                Instant.now());
        assertThat(EntitlementClient.dashboardRangeOutcomeFor(observe30, 60)).isEqualTo("observed");

        GateDecision degraded30 = new GateDecision(
                new EntitlementGate(EntitlementAction.OBSERVE, 30L, null, null, null, null),
                EntitlementReason.STALE,
                true,
                1L,
                1L,
                Instant.now());
        assertThat(EntitlementClient.dashboardRangeOutcomeFor(degraded30, 60)).isEqualTo("degraded");
    }
}
