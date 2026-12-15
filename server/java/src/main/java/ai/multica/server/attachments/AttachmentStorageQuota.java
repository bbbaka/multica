package ai.multica.server.attachments;

import ai.multica.server.cloud.EntitlementAction;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.GateDecision;
import ai.multica.server.cloud.GateName;
import ai.multica.server.reads.SqlcQueries;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Enforces and observes the Cloud {@code storage_bytes} entitlement gate on workspace uploads
 * (MUL-9489), failing open on Cloud or 300ms sum timeouts and recording over-limit attempts.
 */
@Component
class AttachmentStorageQuota {
    private static final Logger LOG = LoggerFactory.getLogger(AttachmentStorageQuota.class);

    static final String CODE_STORAGE_LIMIT_REACHED = "storage_limit_reached";
    static final String MESSAGE_STORAGE_LIMIT_REACHED =
            "This workspace has reached its attachment storage limit. Upgrade the plan or delete attachments you no longer need.";

    private static final String SUM_WORKSPACE_BYTES_SQL =
            SqlcQueries.load("attachment.sql").statement("SumWorkspaceAttachmentBytes");
    private static final String RECORD_OVERAGE_SQL =
            SqlcQueries.load("entitlement_overage.sql").statement("RecordEntitlementLimitExceeded");

    private final JdbcClient jdbc;
    private final EntitlementClient entitlements;
    private final TransactionTemplate nestedTx;
    private final Clock clock;

    @Autowired
    AttachmentStorageQuota(
            JdbcClient jdbc,
            EntitlementClient entitlements,
            PlatformTransactionManager transactionManager) {
        this(jdbc, entitlements, transactionManager, Clock.systemUTC());
    }

    AttachmentStorageQuota(
            JdbcClient jdbc,
            EntitlementClient entitlements,
            PlatformTransactionManager transactionManager,
            Clock clock) {
        this.jdbc = jdbc;
        this.entitlements = entitlements;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        this.nestedTx = tx;
    }

    record AdmitResult(boolean admitted, long usedBytes, long limitBytes) {
        static AdmitResult allow() {
            return new AdmitResult(true, 0L, 0L);
        }

        static AdmitResult reject(long usedBytes, long limitBytes) {
            return new AdmitResult(false, usedBytes, limitBytes);
        }
    }

    AdmitResult admit(UUID workspaceId, long bytes) {
        if (entitlements == null || !entitlements.enabled() || workspaceId == null) {
            return AdmitResult.allow();
        }
        GateDecision decision = entitlements.gate(workspaceId, GateName.STORAGE_BYTES);
        if (!isGateActive(decision)) {
            return AdmitResult.allow();
        }

        OptionalLong usedOpt = sumWorkspaceBytesBounded(workspaceId);
        if (usedOpt.isEmpty()) {
            return AdmitResult.allow();
        }
        long used = usedOpt.getAsLong();
        long attempted = used + Math.max(bytes, 0L);
        long limit = decision.limit();
        if (attempted <= limit) {
            return AdmitResult.allow();
        }

        if (decision.action() == EntitlementAction.ENFORCE) {
            decision = entitlements.refreshGate(workspaceId, GateName.STORAGE_BYTES);
            if (!isGateActive(decision) || attempted <= decision.limit()) {
                return AdmitResult.allow();
            }
            limit = decision.limit();
        }

        recordOverage(workspaceId, decision.action(), limit, attempted);
        if (decision.action() == EntitlementAction.ENFORCE) {
            return AdmitResult.reject(used, limit);
        }
        return AdmitResult.allow();
    }

    static ResponseEntity<Map<String, Object>> limitReachedResponse(AdmitResult rejected, boolean includeFigures) {
        Map<String, Object> body = new LinkedHashMap<>(4);
        body.put("code", CODE_STORAGE_LIMIT_REACHED);
        body.put("error", MESSAGE_STORAGE_LIMIT_REACHED);
        if (includeFigures) {
            body.put("used_bytes", rejected.usedBytes());
            body.put("limit_bytes", rejected.limitBytes());
        }
        return ResponseEntity.status(403).contentType(MediaType.APPLICATION_JSON).body(body);
    }

    private static boolean isGateActive(GateDecision decision) {
        if (decision == null || decision.limit() == null || decision.limit() < 0L) {
            return false;
        }
        EntitlementAction action = decision.action();
        return action == EntitlementAction.OBSERVE || action == EntitlementAction.ENFORCE;
    }

    private OptionalLong sumWorkspaceBytesBounded(UUID workspaceId) {
        try {
            Long used = nestedTx.execute(status -> {
                String previousTimeout = jdbc.sql("SHOW statement_timeout").query(String.class).single();
                jdbc.sql("SET LOCAL statement_timeout = '300ms'").update();
                long sum = jdbc.sql(SUM_WORKSPACE_BYTES_SQL)
                        .param("workspace_id", workspaceId)
                        .query(Long.class)
                        .single();
                jdbc.sql("SELECT set_config('statement_timeout', ?, true)")
                        .param(previousTimeout)
                        .query(String.class)
                        .single();
                return sum;
            });
            return used == null ? OptionalLong.of(0L) : OptionalLong.of(used);
        } catch (DataAccessException | TransactionException e) {
            LOG.warn("Storage usage sum failed for workspace {}; admitting upload", workspaceId, e);
            return OptionalLong.empty();
        }
    }

    private void recordOverage(UUID workspaceId, EntitlementAction action, long limit, long attempted) {
        if (action != EntitlementAction.OBSERVE && action != EntitlementAction.ENFORCE) {
            return;
        }
        Instant now = clock.instant();
        ZonedDateTime utc = now.atZone(ZoneOffset.UTC);
        ZonedDateTime monthStart = ZonedDateTime.of(utc.getYear(), utc.getMonthValue(), 1, 0, 0, 0, 0, ZoneOffset.UTC);
        ZonedDateTime monthEnd = monthStart.plusMonths(1);
        boolean observed = action == EntitlementAction.OBSERVE;
        try {
            nestedTx.executeWithoutResult(status -> jdbc.sql(RECORD_OVERAGE_SQL)
                    .param("workspace_id", workspaceId)
                    .param("gate", GateName.STORAGE_BYTES.wireValue())
                    .param("period_start", Timestamp.from(monthStart.toInstant()))
                    .param("period_end", Timestamp.from(monthEnd.toInstant()))
                    .param("limit_value", limit)
                    .param("attempted_usage", attempted)
                    .param("observed", observed)
                    .query((rs, row) -> true)
                    .optional());
        } catch (DataAccessException | TransactionException e) {
            LOG.warn(
                    "Entitlement storage overage was not recorded; admission decision unchanged (workspace_id={})",
                    workspaceId,
                    e);
        }
    }
}
