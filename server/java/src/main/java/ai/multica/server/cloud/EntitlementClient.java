package ai.multica.server.cloud;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.sql.Types;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiPredicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Fail-open Multica Cloud entitlement policy client with bounded workspace LRU caching,
 * per-workspace singleflight refresh, stale enforce-to-observe downgrade, subscription version
 * regression protection, paid-feature checks, and async dashboard range-view telemetry.
 */
@Component
public class EntitlementClient {
    private static final Logger LOG = LoggerFactory.getLogger(EntitlementClient.class);

    public static final int SCHEMA_VERSION = 1;
    public static final int MAX_DASHBOARD_HISTORY_DAYS = 365;
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(3);
    public static final int DEFAULT_MAX_ENTRIES = 10_000;
    public static final Duration DEFAULT_STALE_GRACE = Duration.ofMinutes(15);
    public static final Duration DEFAULT_FAILURE_RETRY = Duration.ofSeconds(5);
    public static final long MAX_POLICY_TTL_SECONDS = 300L;
    public static final int MAX_RESPONSE_BODY_BYTES = 64 << 10; // 64 KiB
    public static final Duration MIN_FORCED_REFRESH_AGE = Duration.ofSeconds(5);

    public static final String CODE_FEATURE_LOCKED = "feature_locked";
    public static final String MESSAGE_FEATURE_LOCKED =
            "This feature is not included in the workspace's plan. Existing settings keep working; upgrade to add more.";

    public static final String OUTCOME_WITHIN = "within";
    public static final String OUTCOME_OBSERVED = "observed";
    public static final String OUTCOME_DEGRADED = "degraded";
    public static final String OUTCOME_TRUNCATED = "truncated";

    private static final Instant GO_ZERO_INSTANT =
            OffsetDateTime.of(1, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC).toInstant();

    private static final List<GateName> OPTIONAL_GATES = List.of(
            GateName.MEMBERS,
            GateName.STORAGE_BYTES,
            GateName.DASHBOARD_HISTORY_DAYS,
            GateName.APP_TOOL_CALLS,
            GateName.GUEST_COUNT);

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private static final String RECORD_DASHBOARD_RANGE_VIEW_SQL = """
            INSERT INTO dashboard_range_view (
                workspace_id, day, requested_days, returned_days,
                view_count, observed_over_limit_count, degraded_over_limit_count, truncated_count,
                last_limit_days, last_action, last_reason,
                first_viewed_at, last_viewed_at
            )
            SELECT
                w.id, (now() AT TIME ZONE 'UTC')::date, :requested_days, :returned_days,
                1,
                CASE WHEN :outcome::text = 'observed' THEN 1 ELSE 0 END,
                CASE WHEN :outcome::text = 'degraded' THEN 1 ELSE 0 END,
                CASE WHEN :outcome::text = 'truncated' THEN 1 ELSE 0 END,
                :limit_days, :action, :reason,
                now(), now()
            FROM workspace w
            WHERE w.id = :workspace_id
            FOR KEY SHARE OF w
            ON CONFLICT (workspace_id, day, requested_days, returned_days) DO UPDATE
            SET view_count = dashboard_range_view.view_count + 1,
                observed_over_limit_count = dashboard_range_view.observed_over_limit_count + EXCLUDED.observed_over_limit_count,
                degraded_over_limit_count = dashboard_range_view.degraded_over_limit_count + EXCLUDED.degraded_over_limit_count,
                truncated_count = dashboard_range_view.truncated_count + EXCLUDED.truncated_count,
                last_limit_days = EXCLUDED.last_limit_days,
                last_action = EXCLUDED.last_action,
                last_reason = EXCLUDED.last_reason,
                last_viewed_at = now(),
                updated_at = now()
            """;

    private static final String RECORD_FEATURE_ATTEMPT_SQL = """
            INSERT INTO entitlement_feature_attempt (
                workspace_id, feature, day,
                observed_count, degraded_count, enforced_count,
                last_operation, last_action, last_reason,
                last_policy_revision, last_subscription_version,
                first_attempt_at, last_attempt_at
            ) VALUES (
                :workspace_id, :feature, (now() AT TIME ZONE 'UTC')::date,
                CASE WHEN :outcome::text = 'observed' THEN 1 ELSE 0 END,
                CASE WHEN :outcome::text = 'degraded' THEN 1 ELSE 0 END,
                CASE WHEN :outcome::text = 'enforced' THEN 1 ELSE 0 END,
                :operation, :action, :reason,
                :policy_revision, :subscription_version,
                now(), now()
            )
            ON CONFLICT (workspace_id, feature, day) DO UPDATE
            SET observed_count = entitlement_feature_attempt.observed_count + EXCLUDED.observed_count,
                degraded_count = entitlement_feature_attempt.degraded_count + EXCLUDED.degraded_count,
                enforced_count = entitlement_feature_attempt.enforced_count + EXCLUDED.enforced_count,
                last_operation = EXCLUDED.last_operation,
                last_action = EXCLUDED.last_action,
                last_reason = EXCLUDED.last_reason,
                last_policy_revision = EXCLUDED.last_policy_revision,
                last_subscription_version = EXCLUDED.last_subscription_version,
                last_attempt_at = now(),
                updated_at = now()
            """;

    private final boolean enabled;
    private final URI baseUri;
    private final String serviceToken;
    private final HttpClient httpClient;
    private final Duration requestTimeout;
    private final Duration staleGrace;
    private final Clock clock;
    private final EntitlementObserver observer;
    private final PolicyCache cache;
    private final ConcurrentHashMap<String, Flight> inflight = new ConcurrentHashMap<>();
    private final JdbcClient jdbc;
    private final TransactionTemplate newTx;

    @Autowired
    public EntitlementClient(
            Environment env,
            ObjectProvider<JdbcClient> jdbc,
            ObjectProvider<PlatformTransactionManager> transactionManager) {
        this(
                env.getProperty("MULTICA_CLOUD_URL", ""),
                env.getProperty("MULTICA_CLOUD_SERVICE_TOKEN", ""),
                CloudUrls.DEFAULT_HTTP_CLIENT,
                DEFAULT_REQUEST_TIMEOUT,
                DEFAULT_STALE_GRACE,
                DEFAULT_MAX_ENTRIES,
                Clock.systemUTC(),
                null,
                jdbc.getIfAvailable(),
                transactionManager.getIfAvailable());
    }

    public EntitlementClient(String baseUrl, String serviceToken) {
        this(
                baseUrl,
                serviceToken,
                CloudUrls.DEFAULT_HTTP_CLIENT,
                DEFAULT_REQUEST_TIMEOUT,
                DEFAULT_STALE_GRACE,
                DEFAULT_MAX_ENTRIES,
                Clock.systemUTC(),
                null,
                null,
                null);
    }

    public EntitlementClient(
            String baseUrl,
            String serviceToken,
            HttpClient httpClient,
            Duration requestTimeout,
            Duration staleGrace,
            int maxCacheEntries,
            Clock clock,
            EntitlementObserver observer,
            JdbcClient jdbc,
            PlatformTransactionManager transactionManager) {
        CloudUrls.ParsedBaseUrl parsed = CloudUrls.parseBaseUrl(baseUrl);
        if (parsed.configured() && parsed.misconfigured()) {
            LOG.error("entitlement policy client disabled by malformed Multica Cloud URL");
        }
        this.enabled = parsed.configured() && !parsed.misconfigured();
        this.baseUri = parsed.uri();
        this.serviceToken = serviceToken == null ? "" : serviceToken.strip();
        this.httpClient = buildNoRedirectClient(httpClient);
        this.requestTimeout = (requestTimeout == null || requestTimeout.isZero() || requestTimeout.isNegative())
                ? DEFAULT_REQUEST_TIMEOUT
                : requestTimeout;
        this.staleGrace = (staleGrace == null || staleGrace.isZero() || staleGrace.isNegative())
                ? DEFAULT_STALE_GRACE
                : staleGrace;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        this.observer = observer;
        this.cache = new PolicyCache(maxCacheEntries <= 0 ? DEFAULT_MAX_ENTRIES : maxCacheEntries);
        this.jdbc = jdbc;
        if (transactionManager != null) {
            TransactionTemplate tx = new TransactionTemplate(transactionManager);
            tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            this.newTx = tx;
        } else {
            this.newTx = null;
        }
    }

    private static HttpClient buildNoRedirectClient(HttpClient candidate) {
        if (candidate == null) {
            return CloudUrls.DEFAULT_HTTP_CLIENT;
        }
        if (candidate.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalArgumentException("EntitlementClient requires HttpClient with Redirect.NEVER");
        }
        return candidate;
    }

    public boolean enabled() {
        return enabled;
    }

    int cacheSize() {
        return cache.size();
    }

    public GateDecision gate(UUID workspaceId, String gateName) {
        GateName parsed = GateName.fromWire(gateName);
        if (!enabled) {
            return recordGateDecision(parsed, GateDecision.off(EntitlementReason.DISABLED));
        }
        if (CloudUrls.isNilUuid(workspaceId)) {
            return recordGateDecision(parsed, GateDecision.off(EntitlementReason.INVALID_WORKSPACE));
        }
        if (parsed == null) {
            return recordGateDecision(null, GateDecision.off(EntitlementReason.UNKNOWN_GATE));
        }
        return gateResolved(workspaceId, parsed);
    }

    public GateDecision gate(UUID workspaceId, GateName name) {
        if (!enabled) {
            return recordGateDecision(name, GateDecision.off(EntitlementReason.DISABLED));
        }
        if (CloudUrls.isNilUuid(workspaceId)) {
            return recordGateDecision(name, GateDecision.off(EntitlementReason.INVALID_WORKSPACE));
        }
        if (name == null) {
            return recordGateDecision(null, GateDecision.off(EntitlementReason.UNKNOWN_GATE));
        }
        return gateResolved(workspaceId, name);
    }

    private GateDecision gateResolved(UUID workspaceId, GateName name) {
        PolicyLookup lookup = lookupPolicy(workspaceId);
        if (!lookup.ok()) {
            return recordGateDecision(name, GateDecision.off(lookup.reason()));
        }
        return recordGateDecision(name, decisionFromEntry(lookup.entry(), name, lookup.reason(), lookup.stale()));
    }

    public GateDecision refreshGate(UUID workspaceId, String gateName) {
        GateName parsed = GateName.fromWire(gateName);
        if (!enabled || CloudUrls.isNilUuid(workspaceId) || parsed == null) {
            return gate(workspaceId, gateName);
        }
        return refreshGate(workspaceId, parsed);
    }

    public GateDecision refreshGate(UUID workspaceId, GateName name) {
        if (!enabled || CloudUrls.isNilUuid(workspaceId) || name == null) {
            return gate(workspaceId, name);
        }
        try {
            RefreshResult res = refreshShared(
                    workspaceId,
                    "force:" + workspaceId,
                    (cached, now) -> cached.hasPolicy()
                            && now.isBefore(cached.freshUntil())
                            && Duration.between(cached.receivedAt(), now).compareTo(MIN_FORCED_REFRESH_AGE) < 0);
            EntitlementReason reason = res.refreshed()
                    ? EntitlementReason.REFRESHED
                    : EntitlementReason.CACHE_FRESH;
            return recordGateDecision(name, decisionFromEntry(res.entry(), name, reason, false));
        } catch (Exception e) {
            return gate(workspaceId, name);
        }
    }

    public GateDecision refreshGateNow(UUID workspaceId, String gateName) {
        GateName parsed = GateName.fromWire(gateName);
        if (!enabled || CloudUrls.isNilUuid(workspaceId) || parsed == null) {
            return gate(workspaceId, gateName);
        }
        return refreshGateNow(workspaceId, parsed);
    }

    public GateDecision refreshGateNow(UUID workspaceId, GateName name) {
        if (!enabled || CloudUrls.isNilUuid(workspaceId) || name == null) {
            return gate(workspaceId, name);
        }
        try {
            RefreshResult res = refreshShared(
                    workspaceId,
                    "now:" + workspaceId,
                    (cached, now) -> false);
            EntitlementReason reason = res.refreshed()
                    ? EntitlementReason.REFRESHED
                    : EntitlementReason.CACHE_FRESH;
            return recordGateDecision(name, decisionFromEntry(res.entry(), name, reason, false));
        } catch (Exception e) {
            return gate(workspaceId, name);
        }
    }

    public FeatureDecision feature(UUID workspaceId, String featureName) {
        FeatureName parsed = FeatureName.fromWire(featureName);
        if (!enabled) {
            return recordFeatureDecision(parsed, FeatureDecision.off(EntitlementReason.DISABLED));
        }
        if (CloudUrls.isNilUuid(workspaceId)) {
            return recordFeatureDecision(parsed, FeatureDecision.off(EntitlementReason.INVALID_WORKSPACE));
        }
        if (parsed == null) {
            return recordFeatureDecision(null, FeatureDecision.off(EntitlementReason.UNKNOWN_GATE));
        }
        return featureResolved(workspaceId, parsed);
    }

    public FeatureDecision feature(UUID workspaceId, FeatureName name) {
        if (!enabled) {
            return recordFeatureDecision(name, FeatureDecision.off(EntitlementReason.DISABLED));
        }
        if (CloudUrls.isNilUuid(workspaceId)) {
            return recordFeatureDecision(name, FeatureDecision.off(EntitlementReason.INVALID_WORKSPACE));
        }
        if (name == null) {
            return recordFeatureDecision(null, FeatureDecision.off(EntitlementReason.UNKNOWN_GATE));
        }
        return featureResolved(workspaceId, name);
    }

    private FeatureDecision featureResolved(UUID workspaceId, FeatureName name) {
        PolicyLookup lookup = lookupPolicy(workspaceId);
        if (!lookup.ok()) {
            return recordFeatureDecision(name, FeatureDecision.off(lookup.reason()));
        }
        return recordFeatureDecision(
                name, featureDecisionFromEntry(lookup.entry(), name, lookup.reason(), lookup.stale()));
    }

    public PaidFeatureCheck checkPaidFeature(UUID workspaceId, String featureName) {
        FeatureName parsed = FeatureName.fromWire(featureName);
        FeatureDecision decision = feature(workspaceId, featureName);
        if (decision.restricted()) {
            String wireName = parsed != null ? parsed.wireValue() : (featureName == null ? "" : featureName);
            return new PaidFeatureCheck(false, parsed, decision, featureLockedResponse(wireName));
        }
        return new PaidFeatureCheck(true, parsed, decision, null);
    }

    public PaidFeatureCheck checkPaidFeature(UUID workspaceId, FeatureName name) {
        FeatureDecision decision = feature(workspaceId, name);
        if (decision.restricted()) {
            return new PaidFeatureCheck(false, name, decision, featureLockedResponse(name));
        }
        return new PaidFeatureCheck(true, name, decision, null);
    }

    public PaidFeatureCheck checkPaidFeature(UUID workspaceId, FeatureName name, String operation) {
        PaidFeatureCheck check = checkPaidFeature(workspaceId, name);
        if (check.rejected() && name != null) {
            recordFeatureAttempt(workspaceId, name, operation == null ? "" : operation, check.decision());
        }
        return check;
    }

    public static ResponseEntity<Map<String, String>> featureLockedResponse(FeatureName feature) {
        return featureLockedResponse(feature == null ? "" : feature.wireValue());
    }

    public static ResponseEntity<Map<String, String>> featureLockedResponse(String featureName) {
        Map<String, String> body = new LinkedHashMap<>(3);
        body.put("code", CODE_FEATURE_LOCKED);
        body.put("error", MESSAGE_FEATURE_LOCKED);
        body.put("feature", featureName == null ? "" : featureName);
        return ResponseEntity.status(403).contentType(MediaType.APPLICATION_JSON).body(body);
    }

    /**
     * Asynchronously records one paid-feature addition attempt (observed, degraded, or enforced)
     * into {@code entitlement_feature_attempt} with a 1s statement timeout. Best-effort only.
     */
    public CompletableFuture<Void> recordFeatureAttempt(
            UUID workspaceId,
            FeatureName feature,
            String operation,
            FeatureDecision decision) {
        if (jdbc == null || CloudUrls.isNilUuid(workspaceId) || feature == null || decision == null) {
            return CompletableFuture.completedFuture(null);
        }
        String outcome = switch (decision.action()) {
            case ENFORCE -> "enforced";
            case OBSERVE -> decision.downgraded() ? "degraded" : "observed";
            case OFF -> null;
        };
        if (outcome == null) {
            return CompletableFuture.completedFuture(null);
        }
        String op = operation == null ? "" : operation;
        CompletableFuture<Void> future = new CompletableFuture<>();
        Thread.ofVirtual().name("entitlement-feature-attempt").start(() -> {
            try {
                Runnable task = () -> {
                    if (newTx != null) {
                        jdbc.sql("SET LOCAL statement_timeout = '1000ms'").update();
                    }
                    jdbc.sql(RECORD_FEATURE_ATTEMPT_SQL)
                            .param("workspace_id", workspaceId)
                            .param("feature", feature.wireValue())
                            .param("outcome", outcome)
                            .param("operation", op)
                            .param("action", decision.action().wireValue())
                            .param("reason", decision.reason().wireValue())
                            .param("policy_revision", decision.policyRevision())
                            .param("subscription_version", decision.subscriptionVersion())
                            .update();
                };
                if (newTx != null) {
                    newTx.executeWithoutResult(status -> task.run());
                } else {
                    task.run();
                }
            } catch (Throwable t) {
                LOG.warn(
                        "entitlement feature attempt was not recorded; operation result is unchanged (workspace_id={}, feature={}, outcome={})",
                        workspaceId,
                        feature.wireValue(),
                        outcome,
                        t);
            } finally {
                future.complete(null);
            }
        });
        return future;
    }

    public static String dashboardRangeOutcomeFor(GateDecision decision, int requestedDays) {
        if (decision == null) {
            return OUTCOME_WITHIN;
        }
        Long limit = decision.gate().limit();
        if (limit == null || requestedDays <= limit) {
            return OUTCOME_WITHIN;
        }
        return switch (decision.gate().action()) {
            case ENFORCE -> OUTCOME_TRUNCATED;
            case OBSERVE -> decision.downgraded() ? OUTCOME_DEGRADED : OUTCOME_OBSERVED;
            case OFF -> OUTCOME_WITHIN;
        };
    }

    /**
     * Asynchronously records a dashboard range view into {@code dashboard_range_view} off the
     * request path with a 500ms statement timeout. Best-effort; errors are logged and ignored.
     */
    public CompletableFuture<Void> recordDashboardRangeView(
            UUID workspaceId,
            int requestedDays,
            int returnedDays,
            GateDecision decision) {
        if (jdbc == null
                || CloudUrls.isNilUuid(workspaceId)
                || requestedDays <= 0
                || returnedDays <= 0
                || decision == null) {
            return CompletableFuture.completedFuture(null);
        }

        String outcome = dashboardRangeOutcomeFor(decision, requestedDays);
        Long rawLimit = decision.gate().limit();
        Integer limitDays = (decision.gate().action() != EntitlementAction.OFF && rawLimit != null)
                ? (int) Math.min(Integer.MAX_VALUE, Math.max(Integer.MIN_VALUE, rawLimit))
                : null;
        String action = decision.gate().action().wireValue();
        String reason = decision.reason().wireValue();

        CompletableFuture<Void> future = new CompletableFuture<>();
        Thread.ofVirtual().name("dashboard-range-view").start(() -> {
            try {
                Runnable task = () -> {
                    if (newTx != null) {
                        jdbc.sql("SET LOCAL statement_timeout = '500ms'").update();
                    }
                    jdbc.sql(RECORD_DASHBOARD_RANGE_VIEW_SQL)
                            .param("workspace_id", workspaceId)
                            .param("requested_days", requestedDays)
                            .param("returned_days", returnedDays)
                            .param("outcome", outcome)
                            .param("limit_days", limitDays, Types.INTEGER)
                            .param("action", action)
                            .param("reason", reason)
                            .update();
                };
                if (newTx != null) {
                    newTx.executeWithoutResult(status -> task.run());
                } else {
                    task.run();
                }
            } catch (Throwable t) {
                LOG.warn(
                        "dashboard range view was not recorded; the response is unchanged (workspace_id={}, outcome={})",
                        workspaceId,
                        outcome,
                        t);
            } finally {
                future.complete(null);
            }
        });
        return future;
    }

    // --- Internal cache, singleflight, HTTP fetch, and schema normalization ---

    private record PolicyLookup(PolicyCache.CacheEntry entry, EntitlementReason reason, boolean stale, boolean ok) {}

    private record RefreshResult(PolicyCache.CacheEntry entry, boolean refreshed) {}

    private record FetchedPolicy(PolicyCache.PolicySnapshot snapshot, long validForSeconds) {}

    private static final class Flight {
        final CompletableFuture<RefreshResult> future = new CompletableFuture<>();
    }

    private static final class FetchException extends Exception {
        final String outcome;
        final boolean invalidPolicy;

        FetchException(String outcome, boolean invalidPolicy) {
            super("entitlement policy fetch failed: " + outcome, null, false, false);
            this.outcome = outcome;
            this.invalidPolicy = invalidPolicy;
        }
    }

    private PolicyLookup lookupPolicy(UUID workspaceId) {
        Instant now = clock.instant();
        PolicyCache.CacheEntry cached = cache.get(workspaceId);
        if (cached != null && cached.hasPolicy() && now.isBefore(cached.freshUntil())) {
            recordCache("hit");
            return new PolicyLookup(cached, EntitlementReason.CACHE_FRESH, false, true);
        }
        if (cached != null && cached.retryAfter() != null && now.isBefore(cached.retryAfter())) {
            recordCache("retry_suppressed");
            if (cached.hasPolicy() && now.isBefore(cached.staleUntil())) {
                return new PolicyLookup(cached, EntitlementReason.STALE, true, true);
            }
            return new PolicyLookup(null, EntitlementReason.UNAVAILABLE, false, false);
        }
        if (cached != null && cached.hasPolicy()) {
            recordCache("expired");
        } else {
            recordCache("miss");
        }

        try {
            RefreshResult res = refresh(workspaceId);
            EntitlementReason reason = res.refreshed()
                    ? EntitlementReason.REFRESHED
                    : EntitlementReason.CACHE_FRESH;
            return new PolicyLookup(res.entry(), reason, false, true);
        } catch (Exception err) {
            Instant afterNow = clock.instant();
            PolicyCache.CacheEntry fallback = cache.get(workspaceId);
            if (fallback != null && fallback.hasPolicy() && afterNow.isBefore(fallback.staleUntil())) {
                return new PolicyLookup(fallback, EntitlementReason.STALE, true, true);
            }
            EntitlementReason reason = EntitlementReason.UNAVAILABLE;
            if (err instanceof FetchException fe && fe.invalidPolicy) {
                reason = EntitlementReason.INVALID_POLICY;
            } else if (err instanceof PolicyCache.VersionRegressionException) {
                reason = EntitlementReason.VERSION_REGRESSION;
            }
            return new PolicyLookup(null, reason, false, false);
        }
    }

    private RefreshResult refresh(UUID workspaceId) throws Exception {
        return refreshShared(
                workspaceId,
                workspaceId.toString(),
                (cached, now) -> cached.hasPolicy() && now.isBefore(cached.freshUntil()));
    }

    private RefreshResult refreshShared(
            UUID workspaceId,
            String key,
            BiPredicate<PolicyCache.CacheEntry, Instant> reuse) throws Exception {
        return doSingleflight(key, () -> {
            Instant now = clock.instant();
            PolicyCache.CacheEntry cached = cache.get(workspaceId);
            if (cached != null) {
                if (reuse.test(cached, now)) {
                    return new RefreshResult(cached, false);
                }
                if (cached.retryAfter() != null && now.isBefore(cached.retryAfter())) {
                    throw new FetchException("retry_suppressed", false);
                }
            }

            long startNanos = System.nanoTime();
            FetchedPolicy policy;
            try {
                policy = fetch(workspaceId);
            } catch (FetchException e) {
                cache.markFailure(workspaceId, clock.instant().plus(DEFAULT_FAILURE_RETRY));
                recordRefresh(e.outcome, elapsedSeconds(startNanos));
                if ("unauthorized".equals(e.outcome)) {
                    LOG.warn("entitlement policy refresh failed (workspace_id={}, outcome=unauthorized)", workspaceId);
                } else {
                    LOG.debug("entitlement policy refresh failed (workspace_id={}, outcome={})", workspaceId, e.outcome);
                }
                throw e;
            }

            Instant receivedAt = clock.instant();
            Duration ttl = Duration.ofSeconds(policy.validForSeconds());
            PolicyCache.CacheEntry candidate = new PolicyCache.CacheEntry(
                    true,
                    policy.snapshot(),
                    receivedAt,
                    receivedAt.plus(ttl),
                    receivedAt.plus(ttl).plus(staleGrace),
                    null);

            try {
                PolicyCache.CacheEntry stored = cache.put(workspaceId, candidate, receivedAt);
                recordRefresh("ok", elapsedSeconds(startNanos));
                return new RefreshResult(stored, true);
            } catch (PolicyCache.VersionRegressionException e) {
                cache.markFailure(workspaceId, clock.instant().plus(DEFAULT_FAILURE_RETRY));
                if (observer != null) {
                    observer.recordEntitlementVersionRegression();
                }
                recordRefresh("version_regression", elapsedSeconds(startNanos));
                LOG.warn("entitlement subscription version regressed (workspace_id={})", workspaceId);
                throw e;
            }
        });
    }

    private RefreshResult doSingleflight(String key, Callable<RefreshResult> fn) throws Exception {
        AtomicBoolean leader = new AtomicBoolean(false);
        Flight flight = inflight.computeIfAbsent(key, k -> {
            leader.set(true);
            return new Flight();
        });
        if (leader.get()) {
            // Run on an isolated virtual thread so interrupting one waiting caller never aborts
            // the shared refresh for concurrent followers.
            Thread.ofVirtual().name("entitlement-refresh").start(() -> {
                RefreshResult result = null;
                Throwable failure = null;
                try {
                    result = fn.call();
                } catch (Throwable t) {
                    failure = t;
                } finally {
                    inflight.remove(key, flight);
                    if (failure != null) {
                        flight.future.completeExceptionally(failure);
                    } else {
                        flight.future.complete(result);
                    }
                }
            });
        }
        try {
            return flight.future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FetchException("interrupted", false);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            throw new RuntimeException(cause);
        }
    }

    private FetchedPolicy fetch(UUID workspaceId) throws FetchException {
        URI targetUri = CloudUrls.buildTargetUri(
                baseUri, "/api/v1/internal/entitlement-policies/" + workspaceId, null, null);

        HttpRequest.Builder builder = HttpRequest.newBuilder(targetUri)
                .timeout(requestTimeout)
                .GET()
                .setHeader("Accept", "application/json");
        CloudUrls.setServiceAuth(builder, serviceToken);

        CloudUrls.RawHttpResult raw;
        try {
            raw = CloudUrls.sendBounded(
                    httpClient, builder.build(), requestTimeout, MAX_RESPONSE_BODY_BYTES, true);
        } catch (CloudClientException e) {
            throw new FetchException(e.isTimeout() ? "timeout" : "network", false);
        }

        if (raw.statusCode() != 200) {
            throw new FetchException(statusOutcome(raw.statusCode()), false);
        }
        if (raw.bodyTooLarge()) {
            throw new FetchException("invalid_policy", true);
        }

        JsonNode root;
        try {
            root = JSON.readTree(raw.body());
        } catch (IOException e) {
            throw new FetchException("invalid_policy", true);
        }
        if (root == null || !root.isObject()) {
            throw new FetchException("invalid_policy", true);
        }
        return normalizePolicy(root);
    }

    static FetchedPolicy normalizePolicy(JsonNode root) throws FetchException {
        Integer schemaVersion = readExactInt(root, "schema_version");
        Long policyRevision = readExactLong(root, "policy_revision");
        Long subscriptionVersion = readOptionalLong(root, "subscription_version", 0L);
        Instant validUntil = readRequiredInstant(root, "valid_until");
        Long validForSeconds = readExactLong(root, "valid_for_seconds");

        if (schemaVersion == null
                || schemaVersion != SCHEMA_VERSION
                || policyRevision == null
                || policyRevision <= 0L
                || subscriptionVersion == null
                || subscriptionVersion < 0L
                || validUntil == null
                || validUntil.equals(GO_ZERO_INSTANT)
                || validForSeconds == null
                || validForSeconds <= 0L
                || validForSeconds > MAX_POLICY_TTL_SECONDS) {
            throw new FetchException("invalid_policy", true);
        }

        JsonNode gatesNode = root.get("gates");
        if (gatesNode == null || gatesNode.isNull() || !gatesNode.isObject()) {
            throw new FetchException("invalid_policy", true);
        }

        EnumMap<GateName, EntitlementGate> gates = new EnumMap<>(GateName.class);
        JsonNode autopilotNode = gatesNode.get(GateName.AUTOPILOT_RUNS.wireValue());
        if (autopilotNode == null || autopilotNode.isNull()) {
            throw new FetchException("invalid_policy", true);
        }
        EntitlementGate autopilotGate = normalizeGate(GateName.AUTOPILOT_RUNS, autopilotNode);
        if (autopilotGate == null) {
            throw new FetchException("invalid_policy", true);
        }
        gates.put(GateName.AUTOPILOT_RUNS, autopilotGate);

        EnumMap<GateName, EntitlementReason> gateReasons = new EnumMap<>(GateName.class);
        for (GateName optionalName : OPTIONAL_GATES) {
            if (!gatesNode.has(optionalName.wireValue())) {
                gates.put(optionalName, EntitlementGate.off());
                gateReasons.put(optionalName, EntitlementReason.GATE_MISSING);
                continue;
            }
            JsonNode optionalNode = gatesNode.get(optionalName.wireValue());
            EntitlementGate normalized = normalizeGate(optionalName, optionalNode);
            if (normalized == null) {
                gates.put(optionalName, EntitlementGate.off());
                gateReasons.put(optionalName, EntitlementReason.GATE_INVALID);
                continue;
            }
            gates.put(optionalName, normalized);
        }

        EnumMap<FeatureName, PolicyCache.FeatureEntry> features = normalizeFeatures(root.get("features"));
        return new FetchedPolicy(
                new PolicyCache.PolicySnapshot(
                        policyRevision,
                        subscriptionVersion,
                        validUntil,
                        gates,
                        gateReasons,
                        features),
                validForSeconds);
    }

    private static EntitlementGate normalizeGate(GateName name, JsonNode node) {
        if (node == null || !node.isObject()) {
            return null;
        }

        // Validate field wire shapes first so malformed fields reject the gate just like Go's json.Unmarshal.
        JsonNode actionNode = node.get("action");
        if (actionNode == null || !actionNode.isTextual()) {
            return null;
        }
        EntitlementAction action = EntitlementAction.fromWire(actionNode.asText());
        if (action == null) {
            return null;
        }

        Long limit = null;
        JsonNode limitNode = node.get("limit");
        if (limitNode != null && !limitNode.isNull()) {
            if (!limitNode.isIntegralNumber() || !limitNode.canConvertToLong()) {
                return null;
            }
            limit = limitNode.longValue();
        }

        Instant periodStart;
        Instant periodEnd;
        Instant resetAt;
        try {
            periodStart = readNullableInstantStrict(node, "period_start");
            periodEnd = readNullableInstantStrict(node, "period_end");
            resetAt = readNullableInstantStrict(node, "reset_at");
        } catch (IllegalArgumentException e) {
            return null;
        }

        if (action == EntitlementAction.OFF) {
            return EntitlementGate.off();
        }

        if (limit == null || limit < 0L) {
            return null;
        }

        int periodFields = (periodStart != null ? 1 : 0)
                + (periodEnd != null ? 1 : 0)
                + (resetAt != null ? 1 : 0);
        if (periodFields != 0 && periodFields != 3) {
            return null;
        }
        if ((name == GateName.AUTOPILOT_RUNS || name == GateName.APP_TOOL_CALLS) && periodFields != 3) {
            return null;
        }
        if (name == GateName.DASHBOARD_HISTORY_DAYS
                && (periodFields != 0 || limit < 1L || limit > MAX_DASHBOARD_HISTORY_DAYS)) {
            return null;
        }
        if (periodFields == 3 && (!periodStart.isBefore(periodEnd) || !periodStart.isBefore(resetAt))) {
            return null;
        }

        EntitlementGate.NotificationPolicy notifications = normalizeNotifications(node.get("notifications"));
        return new EntitlementGate(action, limit, periodStart, periodEnd, resetAt, notifications);
    }

    private static EntitlementGate.NotificationPolicy normalizeNotifications(JsonNode node) {
        if (node == null || node.isNull() || !node.isObject()) {
            return null;
        }
        JsonNode onRejectionNode = node.get("on_rejection");
        if (onRejectionNode == null || !onRejectionNode.isTextual()) {
            return null;
        }
        String mode = onRejectionNode.asText();
        return switch (mode) {
            case EntitlementGate.NOTIFICATION_FIRST_REJECTION_PER_PERIOD,
                    EntitlementGate.NOTIFICATION_FIRST_REJECTION_PER_LIMIT ->
                    new EntitlementGate.NotificationPolicy(mode);
            default -> null;
        };
    }

    private static EnumMap<FeatureName, PolicyCache.FeatureEntry> normalizeFeatures(JsonNode featuresNode) {
        EnumMap<FeatureName, PolicyCache.FeatureEntry> out = new EnumMap<>(FeatureName.class);
        boolean objectOk = featuresNode != null && featuresNode.isObject();
        for (FeatureName name : FeatureName.values()) {
            if (!objectOk) {
                EntitlementReason fallback = (featuresNode == null || featuresNode.isNull())
                        ? EntitlementReason.FEATURE_MISSING
                        : EntitlementReason.FEATURE_INVALID;
                out.put(name, new PolicyCache.FeatureEntry(EntitlementAction.OFF, fallback));
                continue;
            }
            if (!featuresNode.has(name.wireValue())) {
                out.put(name, new PolicyCache.FeatureEntry(EntitlementAction.OFF, EntitlementReason.FEATURE_MISSING));
                continue;
            }
            out.put(name, normalizeFeature(featuresNode.get(name.wireValue())));
        }
        return out;
    }

    private static PolicyCache.FeatureEntry normalizeFeature(JsonNode node) {
        if (node == null || !node.isObject()) {
            return new PolicyCache.FeatureEntry(EntitlementAction.OFF, EntitlementReason.FEATURE_INVALID);
        }
        JsonNode actionNode = node.get("action");
        if (actionNode == null || !actionNode.isTextual()) {
            return new PolicyCache.FeatureEntry(EntitlementAction.OFF, EntitlementReason.FEATURE_INVALID);
        }
        EntitlementAction action = EntitlementAction.fromWire(actionNode.asText());
        if (action == null) {
            return new PolicyCache.FeatureEntry(EntitlementAction.OFF, EntitlementReason.FEATURE_INVALID);
        }
        return new PolicyCache.FeatureEntry(action, null);
    }

    private static GateDecision decisionFromEntry(
            PolicyCache.CacheEntry entry,
            GateName name,
            EntitlementReason reason,
            boolean stale) {
        PolicyCache.PolicySnapshot snapshot = entry.policy();
        EntitlementGate gate = snapshot.gates().getOrDefault(name, EntitlementGate.off());
        EntitlementReason fallbackReason = snapshot.gateReasons().get(name);
        if (fallbackReason != null) {
            reason = fallbackReason;
        }
        boolean downgraded = stale && gate.action() == EntitlementAction.ENFORCE;
        if (downgraded) {
            gate = gate.withAction(EntitlementAction.OBSERVE);
        }
        return new GateDecision(
                gate,
                reason,
                downgraded,
                snapshot.policyRevision(),
                snapshot.subscriptionVersion(),
                snapshot.cloudValidUntil());
    }

    private static FeatureDecision featureDecisionFromEntry(
            PolicyCache.CacheEntry entry,
            FeatureName name,
            EntitlementReason reason,
            boolean stale) {
        PolicyCache.PolicySnapshot snapshot = entry.policy();
        PolicyCache.FeatureEntry feature = snapshot.features().get(name);
        if (feature == null) {
            feature = new PolicyCache.FeatureEntry(EntitlementAction.OFF, EntitlementReason.FEATURE_MISSING);
        }
        if (feature.fallbackReason() != null) {
            reason = feature.fallbackReason();
        }
        EntitlementAction action = feature.action();
        boolean downgraded = stale && action == EntitlementAction.ENFORCE;
        if (downgraded) {
            action = EntitlementAction.OBSERVE;
        }
        return new FeatureDecision(
                action,
                reason,
                downgraded,
                snapshot.policyRevision(),
                snapshot.subscriptionVersion(),
                snapshot.cloudValidUntil());
    }

    private static Integer readExactInt(JsonNode obj, String field) {
        JsonNode node = obj.get(field);
        if (node == null || !node.isIntegralNumber() || !node.canConvertToInt()) {
            return null;
        }
        return node.intValue();
    }

    private static Long readExactLong(JsonNode obj, String field) {
        JsonNode node = obj.get(field);
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong()) {
            return null;
        }
        return node.longValue();
    }

    private static Long readOptionalLong(JsonNode obj, String field, long defaultWhenMissingOrNull) {
        JsonNode node = obj.get(field);
        if (node == null || node.isNull()) {
            return defaultWhenMissingOrNull;
        }
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            return null;
        }
        return node.longValue();
    }

    private static Instant readRequiredInstant(JsonNode obj, String field) {
        JsonNode node = obj.get(field);
        if (node == null || !node.isTextual()) {
            return null;
        }
        return parseRfc3339(node.asText());
    }

    private static Instant readNullableInstantStrict(JsonNode obj, String field) {
        JsonNode node = obj.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual()) {
            throw new IllegalArgumentException("timestamp must be string");
        }
        Instant parsed = parseRfc3339(node.asText());
        if (parsed == null) {
            throw new IllegalArgumentException("invalid RFC3339 timestamp");
        }
        return parsed;
    }

    private static Instant parseRfc3339(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            return OffsetDateTime.parse(value, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static String statusOutcome(int status) {
        if (status == 401) {
            return "unauthorized";
        }
        if (status == 404) {
            return "not_found";
        }
        if (status >= 500 && status < 600) {
            return "5xx";
        }
        if (status >= 400 && status < 500) {
            return "4xx";
        }
        return "status";
    }

    private static double elapsedSeconds(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000_000.0;
    }

    private void recordCache(String outcome) {
        if (observer != null) {
            observer.recordEntitlementCache(outcome);
        }
    }

    private void recordRefresh(String outcome, double durationSeconds) {
        if (observer != null) {
            observer.recordEntitlementRefresh(outcome, durationSeconds);
        }
    }

    private GateDecision recordGateDecision(GateName name, GateDecision decision) {
        if (observer != null) {
            String label = name != null ? name.wireValue() : "unknown";
            observer.recordEntitlementDecision(
                    label, decision.gate().action().wireValue(), decision.reason().wireValue());
        }
        return decision;
    }

    private FeatureDecision recordFeatureDecision(FeatureName name, FeatureDecision decision) {
        if (observer != null) {
            String label = name != null ? "feature:" + name.wireValue() : "feature:unknown";
            observer.recordEntitlementDecision(
                    label, decision.action().wireValue(), decision.reason().wireValue());
        }
        return decision;
    }
}
