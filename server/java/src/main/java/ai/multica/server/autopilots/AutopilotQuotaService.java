package ai.multica.server.autopilots;

import ai.multica.server.UuidV7;
import ai.multica.server.autopilots.AutopilotModels.AutopilotQuotaUsageView;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRunRow;
import ai.multica.server.cloud.EntitlementAction;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.EntitlementGate;
import ai.multica.server.cloud.GateDecision;
import ai.multica.server.cloud.GateName;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Workspace-scoped autopilot run quota accounting backed by {@link EntitlementClient}
 * ({@link GateName#AUTOPILOT_RUNS}) and PostgreSQL {@code autopilot_quota_period} /
 * {@code autopilot_quota_reservation} tables, plus Redis/in-memory sliding-window
 * webhook IP rate limiters.
 */
@Service
public class AutopilotQuotaService {
    private static final SqlcQueries AUTOPILOT_SQL = SqlcQueries.load("autopilot.sql");
    private static final SqlcQueries QUOTA_SQL = SqlcQueries.load("autopilot_quota.sql");

    private static final String ENSURE_PERIOD =
            QUOTA_SQL.statement("EnsureAutopilotQuotaPeriod", "workspace_id", "period_start", "period_end");
    private static final String GET_PERIOD =
            QUOTA_SQL.statement("GetAutopilotQuotaPeriod", "workspace_id", "period_start", "period_end");
    private static final String GET_RESERVATION_BY_KEY = QUOTA_SQL.statement(
            "GetAutopilotQuotaReservationByKey", "workspace_id", "period_start", "period_end", "idempotency_key");
    private static final String CREATE_RESERVATION = QUOTA_SQL.statement(
            "CreateAutopilotQuotaReservation",
            "workspace_id",
            "period_start",
            "period_end",
            "policy_revision",
            "subscription_version",
            "source",
            "idempotency_key");
    private static final String INCREMENT_RESERVED =
            QUOTA_SQL.statement("IncrementAutopilotQuotaReserved", "workspace_id", "period_start", "period_end");
    private static final String INCREMENT_BLOCKED = QUOTA_SQL.statement("IncrementAutopilotQuotaBlocked");
    private static final String CONSUME_RESERVATION = QUOTA_SQL.statement("ConsumeAutopilotQuotaReservation");
    private static final String RELEASE_RESERVATION = QUOTA_SQL.statement("ReleaseAutopilotQuotaReservation");

    private static final String CREATE_RUN =
            AUTOPILOT_SQL.statement("CreateAutopilotRun", "autopilot_id", "source", "status");
    private static final String GET_RUN_BY_IDEMPOTENCY =
            AUTOPILOT_SQL.statement("GetAutopilotRunByIdempotencyKey", "autopilot_id", "idempotency_key");
    private static final String GET_RUN_BY_RESERVATION =
            AUTOPILOT_SQL.statement("GetAutopilotRunByQuotaReservation", "quota_reservation_id");
    private static final String UPDATE_RUN_TERMINAL_WITH_QUOTA =
            AUTOPILOT_SQL.statement("UpdateAutopilotRunTerminalWithQuota");

    private static final Set<String> VALID_SOURCES = Set.of("schedule", "manual", "webhook", "api");
    private static final Duration RATE_WINDOW = Duration.ofMinutes(1);

    private final JdbcClient jdbc;
    private final TransactionTemplate newTx;
    private final EntitlementClient entitlements;
    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;
    private final int absoluteIpLimitPerMin;
    private final int badCredentialIpLimitPerMin;
    private final List<CidrBlock> trustedProxies;
    private final ConcurrentHashMap<String, Deque<Long>> localWindows = new ConcurrentHashMap<>();

    public AutopilotQuotaService(
            JdbcClient jdbc,
            PlatformTransactionManager txManager,
            EntitlementClient entitlements,
            ObjectProvider<StringRedisTemplate> redisProvider,
            ObjectMapper json,
            Environment env) {
        this(jdbc, txManager, entitlements, redisProvider, json, env, null);
    }

    @Autowired
    public AutopilotQuotaService(
            JdbcClient jdbc,
            PlatformTransactionManager txManager,
            EntitlementClient entitlements,
            ObjectProvider<StringRedisTemplate> redisProvider,
            ObjectMapper json,
            Environment env,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        TransactionTemplate tx = new TransactionTemplate(txManager);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.newTx = tx;
        this.entitlements = entitlements;
        this.redis = env.getProperty("REDIS_URL", "").isBlank() ? null : redisProvider.getIfAvailable();
        this.json = json;
        this.events = events;
        this.absoluteIpLimitPerMin = parsePositiveInt(
                env.getProperty("WEBHOOK_ABSOLUTE_IP_RATE_LIMIT_PER_MIN"), 600);
        this.badCredentialIpLimitPerMin = parsePositiveInt(
                env.getProperty("WEBHOOK_IP_RATE_LIMIT_PER_MIN"), 30);
        String rawProxies = env.getProperty("RATE_LIMIT_TRUSTED_PROXIES", "");
        if (rawProxies.isBlank()) {
            rawProxies = env.getProperty("MULTICA_TRUSTED_PROXIES", "");
        }
        this.trustedProxies = parseTrustedProxies(rawProxies);
    }

    public record CreateRunParams(
            UUID id,
            UUID autopilotId,
            UUID triggerId,
            String source,
            String status,
            String triggerPayloadJson,
            UUID squadId,
            Instant plannedAt,
            UUID webhookDeliveryId,
            String reasonCode) {}

    public record AdmittedRun(AutopilotRunRow run, boolean reused) {}

    public static final class QuotaExceededException extends RuntimeException {
        private final long used;
        private final long reserved;
        private final long limit;
        private final Instant resetAt;

        public QuotaExceededException(long used, long reserved, long limit, Instant resetAt) {
            super("autopilot run quota exceeded");
            this.used = used;
            this.reserved = reserved;
            this.limit = limit;
            this.resetAt = resetAt;
        }

        public long used() {
            return used;
        }

        public long reserved() {
            return reserved;
        }

        public long limit() {
            return limit;
        }

        public Instant resetAt() {
            return resetAt;
        }
    }

    private static final class QuotaWouldRejectSignal extends RuntimeException {
        QuotaWouldRejectSignal() {
            super("quota would reject on cached policy", null, false, false);
        }
    }

    private record QuotaPolicy(
            EntitlementAction action,
            long limit,
            Instant periodStart,
            Instant periodEnd,
            Instant resetAt,
            long policyRevision,
            long subscriptionVersion) {}

    private record PeriodRow(long usedCount, long reservedCount, String blockedCountsJson) {
        static PeriodRow fromResultSet(ResultSet rs) throws SQLException {
            return new PeriodRow(
                    rs.getLong("used_count"),
                    rs.getLong("reserved_count"),
                    rs.getString("blocked_counts"));
        }
    }

    private record ReservationRow(UUID id, String state) {}

    // =========================================================================
    // 1. Quota Usage & Run Admission
    // =========================================================================

    public AutopilotQuotaUsageView getQuotaUsage(UUID workspaceId) {
        Optional<QuotaPolicy> policyOpt = quotaPolicy(workspaceId, false);
        if (policyOpt.isEmpty()) {
            return AutopilotQuotaUsageView.off();
        }
        QuotaPolicy policy = policyOpt.get();
        OffsetDateTime pStart = OffsetDateTime.ofInstant(policy.periodStart(), ZoneOffset.UTC);
        OffsetDateTime pEnd = OffsetDateTime.ofInstant(policy.periodEnd(), ZoneOffset.UTC);

        PeriodRow period = jdbc.sql(GET_PERIOD)
                .param("workspace_id", workspaceId)
                .param("period_start", pStart, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("period_end", pEnd, Types.TIMESTAMP_WITH_TIMEZONE)
                .query((rs, i) -> PeriodRow.fromResultSet(rs))
                .optional()
                .orElse(new PeriodRow(0L, 0L, "{}"));

        Map<String, Long> blockedCounts = new LinkedHashMap<>();
        if (period.blockedCountsJson() != null && !period.blockedCountsJson().isBlank()) {
            try {
                Map<String, Long> parsed = json.readValue(
                        period.blockedCountsJson(), new TypeReference<Map<String, Long>>() {});
                if (parsed != null) {
                    blockedCounts.putAll(parsed);
                }
            } catch (Exception ignored) {
                // Default to empty map on malformed JSON.
            }
        }

        long used = period.usedCount();
        long reserved = period.reservedCount();
        long total = used + reserved;
        Boolean reached = policy.action() == EntitlementAction.ENFORCE ? (total >= policy.limit()) : null;

        return new AutopilotQuotaUsageView(
                policy.action().wireValue(),
                used,
                reserved,
                total,
                policy.limit(),
                reached,
                AutopilotModels.formatTimestamp(policy.periodStart()),
                AutopilotModels.formatTimestamp(policy.periodEnd()),
                AutopilotModels.formatTimestamp(policy.resetAt()),
                blockedCounts);
    }

    public AdmittedRun createUnmeteredRun(
            UUID workspaceId,
            String source,
            String idempotencyKey,
            CreateRunParams params) {
        validateSource(source);
        Optional<QuotaPolicy> policyOpt = quotaPolicy(workspaceId, false);
        if (idempotencyKey != null && !idempotencyKey.isEmpty()) {
            Optional<AutopilotRunRow> existing = findRunByIdempotencyKey(params.autopilotId(), idempotencyKey);
            if (existing.isPresent()) {
                return new AdmittedRun(existing.get(), true);
            }
            if (policyOpt.isPresent()) {
                Optional<AutopilotRunRow> metered = findMeteredRunForKey(workspaceId, policyOpt.get(), idempotencyKey);
                if (metered.isPresent()) {
                    return new AdmittedRun(metered.get(), true);
                }
            }
        }
        try {
            AutopilotRunRow created = insertAutopilotRun(params, null, idempotencyKey);
            return new AdmittedRun(created, false);
        } catch (DataAccessException e) {
            if (isUniqueViolation(e) && idempotencyKey != null && !idempotencyKey.isEmpty()) {
                Optional<AutopilotRunRow> existing = findRunByIdempotencyKey(params.autopilotId(), idempotencyKey);
                if (existing.isPresent()) {
                    return new AdmittedRun(existing.get(), true);
                }
            }
            throw e;
        }
    }

    public AdmittedRun createMeteredRun(
            UUID workspaceId,
            String source,
            String idempotencyKey,
            CreateRunParams params) {
        validateSource(source);
        Optional<QuotaPolicy> policyOpt = quotaPolicy(workspaceId, false);
        if (policyOpt.isEmpty()) {
            AutopilotRunRow created = insertAutopilotRun(params, null, null);
            return new AdmittedRun(created, false);
        }
        try {
            return admitUnderPolicy(policyOpt.get(), true, workspaceId, source, idempotencyKey, params);
        } catch (QuotaWouldRejectSignal signal) {
            Optional<QuotaPolicy> refreshed = quotaPolicy(workspaceId, true);
            if (refreshed.isEmpty()) {
                AutopilotRunRow created = insertAutopilotRun(params, null, null);
                return new AdmittedRun(created, false);
            }
            return admitUnderPolicy(refreshed.get(), false, workspaceId, source, idempotencyKey, params);
        }
    }

    private record TxAdmissionOutcome(AdmittedRun admitted, QuotaExceededException rejected) {}

    private AdmittedRun admitUnderPolicy(
            QuotaPolicy policy,
            boolean refreshBeforeReject,
            UUID workspaceId,
            String source,
            String idempotencyKey,
            CreateRunParams params) {
        TxAdmissionOutcome outcome = newTx.execute(tx -> {
            OffsetDateTime pStart = OffsetDateTime.ofInstant(policy.periodStart(), ZoneOffset.UTC);
            OffsetDateTime pEnd = OffsetDateTime.ofInstant(policy.periodEnd(), ZoneOffset.UTC);

            PeriodRow period = jdbc.sql(ENSURE_PERIOD)
                    .param("workspace_id", workspaceId)
                    .param("period_start", pStart, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("period_end", pEnd, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> PeriodRow.fromResultSet(rs))
                    .single();

            if ("manual".equals(source) && idempotencyKey != null && !idempotencyKey.isEmpty()) {
                Optional<AutopilotRunRow> existingUnmetered =
                        findRunByIdempotencyKey(params.autopilotId(), idempotencyKey);
                if (existingUnmetered.isPresent()) {
                    return new TxAdmissionOutcome(new AdmittedRun(existingUnmetered.get(), true), null);
                }
            }

            Optional<ReservationRow> existingRes = jdbc.sql(GET_RESERVATION_BY_KEY)
                    .param("workspace_id", workspaceId)
                    .param("period_start", pStart, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("period_end", pEnd, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("idempotency_key", idempotencyKey)
                    .query((rs, i) -> new ReservationRow(rs.getObject("id", UUID.class), rs.getString("state")))
                    .optional();

            long reservedCount = period.reservedCount();
            if (existingRes.isPresent()) {
                ReservationRow resRow = existingRes.get();
                Optional<AutopilotRunRow> linkedRun = jdbc.sql(GET_RUN_BY_RESERVATION)
                        .param("quota_reservation_id", resRow.id())
                        .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                        .optional();
                if (linkedRun.isPresent()) {
                    return new TxAdmissionOutcome(new AdmittedRun(linkedRun.get(), true), null);
                }
                if ("reserved".equals(resRow.state())) {
                    settleQuotaReservation(resRow.id(), false);
                    reservedCount = Math.max(0L, reservedCount - 1L);
                }
            }

            boolean wouldBlock = (period.usedCount() + reservedCount) >= policy.limit();
            if (wouldBlock && policy.action() == EntitlementAction.ENFORCE) {
                if (refreshBeforeReject) {
                    tx.setRollbackOnly();
                    throw new QuotaWouldRejectSignal();
                }
                PeriodRow updatedPeriod = jdbc.sql(INCREMENT_BLOCKED)
                        .param("source", source)
                        .param("workspace_id", workspaceId)
                        .param("period_start", pStart, Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("period_end", pEnd, Types.TIMESTAMP_WITH_TIMEZONE)
                        .query((rs, i) -> PeriodRow.fromResultSet(rs))
                        .single();
                return new TxAdmissionOutcome(
                        null,
                        new QuotaExceededException(
                                updatedPeriod.usedCount(),
                                updatedPeriod.reservedCount(),
                                policy.limit(),
                                policy.resetAt()));
            }

            UUID reservationId = jdbc.sql(CREATE_RESERVATION)
                    .param("workspace_id", workspaceId)
                    .param("period_start", pStart, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("period_end", pEnd, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("policy_revision", policy.policyRevision())
                    .param("subscription_version", policy.subscriptionVersion())
                    .param("source", source)
                    .param("idempotency_key", idempotencyKey)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();

            jdbc.sql(INCREMENT_RESERVED)
                    .param("workspace_id", workspaceId)
                    .param("period_start", pStart, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("period_end", pEnd, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> rs.getObject("workspace_id", UUID.class))
                    .single();

            AutopilotRunRow run = insertAutopilotRun(params, reservationId, null);
            return new TxAdmissionOutcome(new AdmittedRun(run, false), null);
        });
        if (outcome.rejected() != null) {
            throw outcome.rejected();
        }
        return outcome.admitted();
    }

    public AutopilotRunRow insertDirectRun(CreateRunParams params) {
        return insertAutopilotRun(params, null, null);
    }

    boolean quotaEnabled() {
        return entitlements != null && entitlements.enabled();
    }

    void reconcile(Instant now) {
        var reservations = jdbc.sql(QUOTA_SQL.statement("ListRecoverableAutopilotQuotaReservations"))
                .param("terminal_created_before", java.sql.Timestamp.from(now.minus(Duration.ofMinutes(10))))
                .param("partial_created_before", java.sql.Timestamp.from(now.minus(Duration.ofHours(6))))
                .param("row_limit", 100)
                .query((rs, i) -> rs.getObject("id", UUID.class)).list();
        for (UUID id : reservations) {
            if (Thread.currentThread().isInterrupted()) return;
            var run = jdbc.sql(GET_RUN_BY_RESERVATION).param("quota_reservation_id", id)
                    .query((rs, i) -> AutopilotRunRow.fromResultSet(rs)).optional().orElse(null);
            if (run == null || Set.of("completed", "failed", "skipped").contains(run.status())) {
                settleQuotaReservation(id, run != null && "completed".equals(run.status()));
            } else if (Set.of("manual", "api").contains(run.source()) && run.issueId() == null && run.taskId() == null
                    && Set.of("pending", "issue_created", "running").contains(run.status())) {
                // This statement rechecks for an unlinked task and releases the reservation atomically.
                jdbc.sql(AUTOPILOT_SQL.statement("RecoverPartialAutopilotRun", "id"))
                        .param("id", run.id()).query(Long.class).single();
            }
        }
    }

    public void settleQuotaReservation(UUID reservationId, boolean consume) {
        if (reservationId == null) {
            return;
        }
        String sql = consume ? CONSUME_RESERVATION : RELEASE_RESERVATION;
        jdbc.sql(sql)
                .param("reservation_id", reservationId)
                .query((rs, i) -> rs.getObject("workspace_id", UUID.class))
                .optional();
    }

    public AutopilotRunRow finalizeRunTerminal(
            UUID runId,
            String terminalStatus,
            String resultJson,
            String failureReason,
            String reasonCode,
            boolean consumeQuota) {
        return jdbc.sql(UPDATE_RUN_TERMINAL_WITH_QUOTA)
                .param("terminal_status", terminalStatus)
                .param("result", resultJson, Types.OTHER)
                .param("failure_reason", failureReason, Types.VARCHAR)
                .param("reason_code", reasonCode, Types.VARCHAR)
                .param("run_id", runId)
                .param("consume", consumeQuota)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .single();
    }

    private Optional<QuotaPolicy> quotaPolicy(UUID workspaceId, boolean forceRefreshNow) {
        if (entitlements == null || workspaceId == null) {
            return Optional.empty();
        }
        GateDecision decision = forceRefreshNow
                ? entitlements.refreshGateNow(workspaceId, GateName.AUTOPILOT_RUNS)
                : entitlements.gate(workspaceId, GateName.AUTOPILOT_RUNS);
        if (decision == null) {
            return Optional.empty();
        }
        EntitlementGate gate = decision.gate();
        if (gate.action() == EntitlementAction.OFF) {
            return Optional.empty();
        }
        if ((gate.action() != EntitlementAction.OBSERVE && gate.action() != EntitlementAction.ENFORCE)
                || gate.limit() == null
                || gate.limit() < 0L
                || gate.periodStart() == null
                || gate.periodEnd() == null
                || gate.resetAt() == null
                || !gate.periodStart().isBefore(gate.periodEnd())) {
            return Optional.empty();
        }
        return Optional.of(new QuotaPolicy(
                gate.action(),
                gate.limit(),
                gate.periodStart(),
                gate.periodEnd(),
                gate.resetAt(),
                decision.policyRevision(),
                decision.subscriptionVersion()));
    }

    private Optional<AutopilotRunRow> findRunByIdempotencyKey(UUID autopilotId, String idempotencyKey) {
        return jdbc.sql(GET_RUN_BY_IDEMPOTENCY)
                .param("autopilot_id", autopilotId)
                .param("idempotency_key", idempotencyKey)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .optional();
    }

    private Optional<AutopilotRunRow> findMeteredRunForKey(
            UUID workspaceId,
            QuotaPolicy policy,
            String idempotencyKey) {
        OffsetDateTime pStart = OffsetDateTime.ofInstant(policy.periodStart(), ZoneOffset.UTC);
        OffsetDateTime pEnd = OffsetDateTime.ofInstant(policy.periodEnd(), ZoneOffset.UTC);
        Optional<ReservationRow> res = jdbc.sql(GET_RESERVATION_BY_KEY)
                .param("workspace_id", workspaceId)
                .param("period_start", pStart, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("period_end", pEnd, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("idempotency_key", idempotencyKey)
                .query((rs, i) -> new ReservationRow(rs.getObject("id", UUID.class), rs.getString("state")))
                .optional();
        if (res.isEmpty()) {
            return Optional.empty();
        }
        return jdbc.sql(GET_RUN_BY_RESERVATION)
                .param("quota_reservation_id", res.get().id())
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .optional();
    }

    private AutopilotRunRow insertAutopilotRun(
            CreateRunParams params,
            UUID quotaReservationId,
            String idempotencyKey) {
        UUID runId = params.id() != null ? params.id() : UuidV7.next();
        OffsetDateTime plannedAt = params.plannedAt() == null
                ? null
                : OffsetDateTime.ofInstant(params.plannedAt(), ZoneOffset.UTC);
        return jdbc.sql(CREATE_RUN)
                .param("autopilot_id", params.autopilotId())
                .param("trigger_id", params.triggerId(), Types.OTHER)
                .param("source", params.source())
                .param("status", params.status())
                .param("trigger_payload", params.triggerPayloadJson(), Types.OTHER)
                .param("squad_id", params.squadId(), Types.OTHER)
                .param("planned_at", plannedAt, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("webhook_delivery_id", params.webhookDeliveryId(), Types.OTHER)
                .param("quota_reservation_id", quotaReservationId, Types.OTHER)
                .param("reason_code", params.reasonCode(), Types.VARCHAR)
                .param("idempotency_key", idempotencyKey, Types.VARCHAR)
                .param("id", runId, Types.OTHER)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .single();
    }

    private static void validateSource(String source) {
        if (source == null || !VALID_SOURCES.contains(source)) {
            throw new IllegalArgumentException("invalid autopilot execution source: " + source);
        }
    }

    public static boolean isUniqueViolation(Throwable err) {
        for (Throwable cur = err; cur != null; cur = cur.getCause()) {
            if (cur instanceof SQLException sqlEx && "23505".equals(sqlEx.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    // =========================================================================
    // 2. Webhook IP Rate Limiters
    // =========================================================================

    public void enforceWebhookIpRateLimits(String ipBucket) {
        if (ipBucket == null || ipBucket.isEmpty()) {
            return;
        }
        RateCheckResult abs = slidingWindowAllow("mul:webhook:absolute-ip:" + ipBucket, absoluteIpLimitPerMin, true);
        if (!abs.allowed()) {
            if (events != null) {
                BusinessEvent.WEBHOOK_RATE_LIMITED.record(events, "absolute_ip");
            }
            throw AutopilotApiException.rateLimited(abs.retryAfterSeconds());
        }
        RateCheckResult debt = slidingWindowAllow("mul:webhook:ip:" + ipBucket, badCredentialIpLimitPerMin, false);
        if (!debt.allowed()) {
            if (events != null) {
                BusinessEvent.WEBHOOK_RATE_LIMITED.record(events, "bad_credential_ip");
            }
            throw AutopilotApiException.rateLimited(debt.retryAfterSeconds());
        }
    }

    public void chargeBadCredentialDebt(String ipBucket) {
        if (ipBucket == null || ipBucket.isEmpty()) {
            return;
        }
        slidingWindowAllow("mul:webhook:ip:" + ipBucket, badCredentialIpLimitPerMin, true);
    }

    public String extractClientIpBucket(HttpServletRequest request) {
        if (request == null) {
            return "";
        }
        String remoteHost = stripPort(request.getRemoteAddr());
        String candidate = remoteHost;
        if (!trustedProxies.isEmpty() && isTrustedProxy(remoteHost)) {
            String xff = request.getHeader("X-Forwarded-For");
            if (xff != null && !xff.isBlank()) {
                int comma = xff.indexOf(',');
                candidate = (comma >= 0 ? xff.substring(0, comma) : xff).strip();
            } else {
                String xri = request.getHeader("X-Real-IP");
                if (xri != null && !xri.isBlank()) {
                    candidate = xri.strip();
                }
            }
        }
        return normalizeIpBucket(candidate);
    }

    long webhookTriggerDelay(UUID trigger) {
        return slidingWindowAllow("mul:webhook:rate:" + trigger, 60, true).retryAfterSeconds();
    }

    // Use the same nanosecond scores and TTL as the Go limiter during rolling upgrades.
    private static final DefaultRedisScript<Long> WINDOW = new DefaultRedisScript<>("""
            local key = KEYS[1]
            redis.call('ZREMRANGEBYSCORE',key,'-inf',ARGV[2])
            if redis.call('ZCARD',key) >= tonumber(ARGV[3]) then
                local oldest = redis.call('ZRANGE',key,0,0,'WITHSCORES')
                return math.max(1, math.ceil((tonumber(oldest[2]) - tonumber(ARGV[2])) / 1000000000))
            end
            if ARGV[4] == '1' then
                redis.call('ZADD',key,ARGV[1],ARGV[5])
                redis.call('EXPIRE',key,120)
            end
            return 0
            """, Long.class);

    private record RateCheckResult(boolean allowed, long retryAfterSeconds) {}

    private RateCheckResult slidingWindowAllow(String key, int limit, boolean consume) {
        if (limit <= 0) {
            return new RateCheckResult(true, 0L);
        }
        long nowMs = System.currentTimeMillis();
        long cutoffMs = nowMs - RATE_WINDOW.toMillis();

        if (redis != null) {
            try {
                var now = Instant.now();
                long ns = now.getEpochSecond() * 1_000_000_000L + now.getNano();
                Long delay = redis.execute(WINDOW, List.of(key), Long.toString(ns),
                        Long.toString(ns - RATE_WINDOW.toNanos()), Integer.toString(limit),
                        consume ? "1" : "0", UuidV7.next().toString());
                if (delay != null) return new RateCheckResult(delay == 0L, delay);
            } catch (Exception ignored) {
                // Fall back to in-memory sliding window when Redis is unreachable.
            }
        }

        Deque<Long> window = localWindows.computeIfAbsent(key, k -> new ArrayDeque<>());
        synchronized (window) {
            while (!window.isEmpty() && window.peekFirst() <= cutoffMs) {
                window.pollFirst();
            }
            if (window.size() >= limit) {
                Long oldest = window.peekFirst();
                long waitMs = oldest == null ? 1000L : (oldest + RATE_WINDOW.toMillis()) - nowMs;
                return new RateCheckResult(false, Math.max(1L, (waitMs + 999L) / 1000L));
            }
            if (consume) {
                window.addLast(nowMs);
            }
            return new RateCheckResult(true, 0L);
        }
    }

    private boolean isTrustedProxy(String ip) {
        try {
            InetAddress addr = InetAddress.getByName(ip);
            byte[] bytes = addr.getAddress();
            for (CidrBlock block : trustedProxies) {
                if (block.matches(bytes)) {
                    return true;
                }
            }
        } catch (Exception ignored) {
            return false;
        }
        return false;
    }

    private static String stripPort(String addr) {
        if (addr == null || addr.isBlank()) {
            return "";
        }
        String s = addr.strip();
        if (s.startsWith("[")) {
            int close = s.indexOf(']');
            return close > 0 ? s.substring(1, close) : s;
        }
        int firstColon = s.indexOf(':');
        int lastColon = s.lastIndexOf(':');
        if (firstColon > 0 && firstColon == lastColon) {
            return s.substring(0, firstColon);
        }
        return s;
    }

    private static String normalizeIpBucket(String ip) {
        if (ip == null || ip.isBlank()) {
            return "";
        }
        try {
            InetAddress addr = InetAddress.getByName(ip);
            if (addr instanceof Inet6Address) {
                byte[] b = addr.getAddress();
                // Aggregate IPv6 to /64 prefix.
                return HexFormat.of().formatHex(b, 0, 8) + "::/64";
            }
            return addr.getHostAddress();
        } catch (Exception e) {
            return ip;
        }
    }

    private static int parsePositiveInt(String raw, int fallback) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            int val = Integer.parseInt(raw.strip());
            return val > 0 ? val : fallback;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private record CidrBlock(byte[] network, int prefixBits) {
        boolean matches(byte[] candidate) {
            if (candidate.length != network.length) {
                return false;
            }
            int fullBytes = prefixBits / 8;
            for (int i = 0; i < fullBytes; i++) {
                if (candidate[i] != network[i]) {
                    return false;
                }
            }
            int rem = prefixBits % 8;
            if (rem > 0) {
                int mask = (0xFF << (8 - rem)) & 0xFF;
                return (candidate[fullBytes] & mask) == (network[fullBytes] & mask);
            }
            return true;
        }
    }

    private static List<CidrBlock> parseTrustedProxies(String csv) {
        if (csv == null || csv.isBlank()) {
            return List.of();
        }
        List<CidrBlock> list = new ArrayList<>();
        for (String token : csv.split(",")) {
            String trimmed = token.strip();
            if (trimmed.isEmpty()) {
                continue;
            }
            try {
                int slash = trimmed.indexOf('/');
                String host = slash >= 0 ? trimmed.substring(0, slash) : trimmed;
                byte[] net = InetAddress.getByName(host).getAddress();
                int bits = slash >= 0 ? Integer.parseInt(trimmed.substring(slash + 1)) : net.length * 8;
                if (bits >= 0 && bits <= net.length * 8) {
                    list.add(new CidrBlock(net, bits));
                }
            } catch (Exception ignored) {
                // Ignore malformed CIDR entries.
            }
        }
        return list;
    }
}
