package ai.multica.server.autopilots;

import ai.multica.server.UuidV7;
import ai.multica.server.autopilots.AutopilotAccessSupport.AgentInfo;
import ai.multica.server.autopilots.AutopilotAccessSupport.Availability;
import ai.multica.server.autopilots.AutopilotAccessSupport.LeaderLookup;
import ai.multica.server.autopilots.AutopilotAccessSupport.MemberInfo;
import ai.multica.server.autopilots.AutopilotAccessSupport.ReadinessVerdict;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRunRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRunView;
import ai.multica.server.autopilots.AutopilotModels.AutopilotSubscriberRow;
import ai.multica.server.autopilots.AutopilotModels.AutopilotTriggerRow;
import ai.multica.server.autopilots.AutopilotModels.WebhookDeliveryRow;
import ai.multica.server.autopilots.AutopilotModels.WebhookDeliveryView;
import ai.multica.server.autopilots.AutopilotModels.WebhookEnvelope;
import ai.multica.server.autopilots.AutopilotQuotaService.AdmittedRun;
import ai.multica.server.autopilots.AutopilotQuotaService.CreateRunParams;
import ai.multica.server.autopilots.AutopilotQuotaService.QuotaExceededException;
import ai.multica.server.autopilots.WebhookPayloadSupport.DedupeHeader;
import ai.multica.server.autopilots.WebhookPayloadSupport.FilterDecision;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.AutopilotTaskEnqueueRequest;
import ai.multica.server.tasks.DaemonWakeupEvent;
import ai.multica.server.tasks.DuplicatePendingTaskException;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Execution engine for manual autopilot triggers, public webhook ingress, delivery inspection,
 * delivery replay, and asynchronous durable delivery dispatch.
 */
@Service
public class AutopilotDispatchService {
    private static final Logger LOG = LoggerFactory.getLogger(AutopilotDispatchService.class);

    private static final Pattern TEMPLATE_VAR_PATTERN = Pattern.compile("\\{\\{\\s*([^{}]*?)\\s*\\}\\}");
    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter TS_MINUTE_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    private static final SqlcQueries AUTOPILOT_SQL = SqlcQueries.load("autopilot.sql");
    private static final SqlcQueries DELIVERY_SQL = SqlcQueries.load("webhook_delivery.sql");
    private static final SqlcQueries ISSUE_SQL = SqlcQueries.load("issue.sql");
    private static final SqlcQueries SUBSCRIBER_SQL = SqlcQueries.load("subscriber.sql");
    private static final SqlcQueries WORKSPACE_SQL = SqlcQueries.load("workspace.sql");

    private static final String GET_AUTOPILOT = AUTOPILOT_SQL.statement("GetAutopilot", "id");
    private static final String GET_TRIGGER = AUTOPILOT_SQL.statement("GetAutopilotTrigger", "id");
    private static final String GET_WEBHOOK_BY_TOKEN =
            AUTOPILOT_SQL.statement("GetWebhookTriggerByToken", "webhook_token");
    private static final String TOUCH_TRIGGER_FIRED = AUTOPILOT_SQL.statement("TouchAutopilotTriggerFiredAt", "id");
    private static final String UPDATE_LAST_RUN_AT = AUTOPILOT_SQL.statement("UpdateAutopilotLastRunAt", "id");
    private static final String GET_RUN = AUTOPILOT_SQL.statement("GetAutopilotRun", "id");
    private static final String GET_RUN_BY_DELIVERY =
            AUTOPILOT_SQL.statement("GetAutopilotRunByWebhookDelivery", "webhook_delivery_id");
    private static final String UPDATE_RUN_ISSUE_CREATED =
            AUTOPILOT_SQL.statement("UpdateAutopilotRunIssueCreated", "id", "issue_id");
    private static final String SET_RUN_DISPATCH_TASK =
            AUTOPILOT_SQL.statement("SetAutopilotRunDispatchTask", "id", "task_id");
    private static final String UPDATE_RUN_SKIPPED =
            AUTOPILOT_SQL.statement("UpdateAutopilotRunSkipped", "id", "failure_reason");
    private static final String LIST_SUBSCRIBERS =
            AUTOPILOT_SQL.statement("ListAutopilotSubscribers", "autopilot_id");

    private static final String CREATE_DELIVERY = DELIVERY_SQL.statement(
            "CreateWebhookDelivery",
            "workspace_id",
            "autopilot_id",
            "trigger_id",
            "provider",
            "event",
            "signature_status",
            "status",
            "selected_headers");
    private static final String GET_DELIVERY_IN_WORKSPACE =
            DELIVERY_SQL.statement("GetWebhookDeliveryInWorkspace", "id", "workspace_id");
    private static final String GET_DELIVERY_BY_DEDUPE =
            DELIVERY_SQL.statement("GetWebhookDeliveryByTriggerAndDedupe", "trigger_id", "dedupe_key");
    private static final String BUMP_DELIVERY_ATTEMPT =
            DELIVERY_SQL.statement("BumpWebhookDeliveryAttempt", "id");
    private static final String ACK_DELIVERY =
            DELIVERY_SQL.statement("AcknowledgeWebhookDelivery", "id", "response_status", "response_body");
    private static final String CLAIM_QUEUED_DELIVERY = DELIVERY_SQL.statement("ClaimQueuedWebhookDelivery");
    private static final String DEFER_CLAIMED_DELIVERY = DELIVERY_SQL.statement(
            "DeferClaimedWebhookDelivery", "id", "lease_token", "available_at");
    private static final String COMPLETE_CLAIMED_DELIVERY =
            DELIVERY_SQL.statement("CompleteClaimedWebhookDelivery", "id", "lease_token", "status");
    private static final String RETRY_CLAIMED_DELIVERY = DELIVERY_SQL.statement(
            "RetryClaimedWebhookDelivery", "id", "lease_token", "available_at", "error");
    private static final String UPDATE_DELIVERY_TERMINAL =
            DELIVERY_SQL.statement("UpdateWebhookDeliveryTerminal", "id", "status");
    private static final String LIST_DELIVERIES = DELIVERY_SQL.statement(
            "ListWebhookDeliveriesByAutopilot", "autopilot_id", "workspace_id", "limit", "offset");
    private static final String COUNT_DELIVERIES =
            DELIVERY_SQL.statement("CountWebhookDeliveriesByAutopilot", "autopilot_id", "workspace_id");
    private static final String GET_REPLAY_BY_KEY = DELIVERY_SQL.statement(
            "GetWebhookReplayByIdempotencyKey", "replayed_from_delivery_id", "replay_idempotency_key");

    private static final String INCREMENT_ISSUE_COUNTER =
            WORKSPACE_SQL.statement("IncrementIssueCounter", "id");
    private static final String CREATE_ISSUE_WITH_ORIGIN = ISSUE_SQL.statement(
            "CreateIssueWithOrigin",
            "workspace_id",
            "title",
            "description",
            "status",
            "priority",
            "assignee_type",
            "assignee_id",
            "creator_type",
            "creator_id",
            "parent_issue_id",
            "position",
            "start_date",
            "due_date",
            "number",
            "project_id");
    private static final String ADD_ISSUE_SUBSCRIBER =
            SUBSCRIBER_SQL.statement("AddIssueSubscriber", "issue_id", "user_type", "user_id", "reason");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final AutopilotAccessSupport access;
    private final AutopilotQuotaService quotaService;
    private final TaskQueueService taskQueueService;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;

    private final AtomicLong notifications = new AtomicLong();
    private final List<AtomicBoolean> activeWorkers = List.of(
            new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean());
    private final ExecutorService workers = Executors.newFixedThreadPool(activeWorkers.size(),
            Thread.ofVirtual().name("autopilot-webhook-", 0).factory());
    private volatile boolean shuttingDown = false;

    public AutopilotDispatchService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            AutopilotAccessSupport access,
            AutopilotQuotaService quotaService,
            TaskQueueService taskQueueService,
            ApplicationEventPublisher events,
            ObjectMapper json) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.access = access;
        this.quotaService = quotaService;
        this.taskQueueService = taskQueueService;
        this.events = events;
        this.json = json;
    }

    @PreDestroy
    synchronized void shutdown() {
        shuttingDown = true;
        workers.shutdown();
        try {
            if (!workers.awaitTermination(5, TimeUnit.SECONDS)) workers.shutdownNow();
        } catch (InterruptedException e) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public static void validateIssueTitleTemplate(String template) {
        if (template == null || template.isEmpty()) {
            return;
        }
        Matcher m = TEMPLATE_VAR_PATTERN.matcher(template);
        while (m.find()) {
            String name = m.group(1).strip();
            if (!"date".equals(name)) {
                throw AutopilotApiException.of(
                        400, "unknown template variable \"" + name + "\"; supported: {{date}}");
            }
        }
    }

    // =========================================================================
    // 1. Manual Trigger (POST /api/autopilots/{id}/trigger)
    // =========================================================================

    public AutopilotRunView triggerManual(
            HttpServletRequest request,
            ReadContext ctx,
            String rawAutopilotId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        MemberInfo invoker = access.requireTriggerInvoker(request, ctx, ap);
        if (!"active".equals(ap.status())) {
            throw AutopilotApiException.of(400, "autopilot is not active");
        }

        String rawKey = request.getHeader("Idempotency-Key");
        String idemKey = rawKey == null ? "" : rawKey.strip();
        if (idemKey.length() > 255) {
            throw AutopilotApiException.of(400, "Idempotency-Key is too long");
        }
        if (idemKey.isEmpty()) {
            idemKey = UUID.randomUUID().toString();
        }

        boolean metered = access.isAgentCaller(request);
        String fullKey = "manual:" + ap.id() + ":" + idemKey;

        Optional<SkipDecision> preSkip = checkPreFlightSkip(ap, invoker.userId(), null);
        if (preSkip.isPresent()) {
            AutopilotRunRow skipped = recordPreFlightSkippedRun(
                    ap, null, "manual", null, null, preSkip.get().reason(), preSkip.get().code());
            return AutopilotRunView.fromRow(skipped, true, json).withReasonCode(preSkip.get().code());
        }

        String initialStatus = "run_only".equals(ap.executionMode()) ? "running" : "issue_created";
        UUID squadId = "squad".equals(ap.assigneeType()) ? ap.assigneeId() : null;
        CreateRunParams createParams = new CreateRunParams(
                UuidV7.next(), ap.id(), null, "manual", initialStatus, null, squadId, null, null, null);

        AdmittedRun admitted;
        try {
            admitted = metered
                    ? quotaService.createMeteredRun(ap.workspaceId(), "manual", fullKey, createParams)
                    : quotaService.createUnmeteredRun(ap.workspaceId(), "manual", fullKey, createParams);
        } catch (QuotaExceededException qe) {
            throw AutopilotApiException.quotaExceeded(qe.used(), qe.reserved(), qe.limit(), qe.resetAt());
        }

        if (admitted.reused()) {
            return AutopilotRunView.fromRow(admitted.run(), true, json);
        }

        recordRunStarted(admitted.run());
        DispatchOutcome outcome = executeRunSideEffects(ap, null, "manual", admitted.run(), invoker.userId());
        return AutopilotRunView.fromRow(outcome.run(), true, json).withReasonCode(outcome.reasonCode());
    }

    // =========================================================================
    // 2. Deliveries List / Detail / Replay
    // =========================================================================

    public Map<String, Object> listDeliveries(ReadContext ctx, String rawAutopilotId, Integer limitParam, Integer offsetParam) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        int limit = (limitParam != null && limitParam > 0) ? Math.min(100, limitParam) : 20;
        int offset = (offsetParam != null && offsetParam >= 0) ? offsetParam : 0;

        List<WebhookDeliveryRow> rows = jdbc.sql(LIST_DELIVERIES)
                .param("autopilot_id", ap.id())
                .param("workspace_id", ap.workspaceId())
                .param("limit", limit)
                .param("offset", offset)
                .query((rs, i) -> WebhookDeliveryRow.fromSlimResultSet(rs))
                .list();
        long total = jdbc.sql(COUNT_DELIVERIES)
                .param("autopilot_id", ap.id())
                .param("workspace_id", ap.workspaceId())
                .query(Long.class)
                .single();
        List<WebhookDeliveryView> views = rows.stream()
                .map(r -> WebhookDeliveryView.fromRow(r, false, json))
                .toList();
        return Map.of("deliveries", views, "total", total);
    }

    public WebhookDeliveryView getDelivery(ReadContext ctx, String rawAutopilotId, String rawDeliveryId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        WebhookDeliveryRow delivery = loadDeliveryForAutopilot(ap, rawDeliveryId);
        return WebhookDeliveryView.fromRow(delivery, true, json);
    }

    public WebhookDeliveryView replayDelivery(
            HttpServletRequest request,
            ReadContext ctx,
            String rawAutopilotId,
            String rawDeliveryId) {
        AutopilotRow ap = access.loadVisibleAutopilot(ctx, rawAutopilotId);
        access.requireWriteAccess(request, ctx, ap);
        WebhookDeliveryRow original = loadDeliveryForAutopilot(ap, rawDeliveryId);

        if (WebhookPayloadSupport.DELIVERY_REJECTED.equals(original.status())
                || WebhookPayloadSupport.SIG_INVALID.equals(original.signatureStatus())) {
            throw AutopilotApiException.of(400, "cannot replay a delivery that failed signature verification");
        }
        if (original.rawBody() == null || original.rawBody().length == 0) {
            throw AutopilotApiException.of(400, "original delivery has no raw body to replay");
        }
        if (!"active".equals(ap.status())) {
            throw AutopilotApiException.of(400, "autopilot is not active");
        }

        AutopilotTriggerRow trigger = jdbc.sql(GET_TRIGGER)
                .param("id", original.triggerId())
                .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                .optional()
                .filter(t -> ap.id().equals(t.autopilotId()))
                .orElseThrow(() -> AutopilotApiException.of(404, "trigger not found"));
        if (!trigger.enabled()) {
            throw AutopilotApiException.of(400, "trigger is disabled");
        }

        Function<String, String> storedHeaders =
                WebhookPayloadSupport.headersFromSelectedJson(original.selectedHeadersJson(), json);
        WebhookEnvelope envelope;
        try {
            envelope = WebhookPayloadSupport.normalizeWebhookPayload(original.rawBody(), storedHeaders, json);
        } catch (IllegalArgumentException e) {
            throw AutopilotApiException.of(400, "stored body no longer parses: " + e.getMessage());
        }

        String rawKey = request.getHeader("Idempotency-Key");
        String idemKey = rawKey == null ? "" : rawKey.strip();
        if (idemKey.length() > 255) {
            throw AutopilotApiException.of(400, "Idempotency-Key is too long");
        }
        if (idemKey.isEmpty()) {
            idemKey = UUID.randomUUID().toString();
        }

        Optional<WebhookDeliveryRow> existingReplay = jdbc.sql(GET_REPLAY_BY_KEY)
                .param("replayed_from_delivery_id", original.id())
                .param("replay_idempotency_key", idemKey)
                .query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                .optional();
        if (existingReplay.isPresent()) {
            return WebhookDeliveryView.fromRow(existingReplay.get(), true, json);
        }

        String selectedHeaders = original.selectedHeadersJson() != null ? original.selectedHeadersJson() : "{}";
        WebhookDeliveryRow replay;
        try {
            replay = jdbc.sql(CREATE_DELIVERY)
                    .param("workspace_id", ap.workspaceId())
                    .param("autopilot_id", ap.id())
                    .param("trigger_id", original.triggerId())
                    .param("provider", original.provider())
                    .param("event", envelope.event())
                    .param("dedupe_key", null, Types.VARCHAR)
                    .param("dedupe_source", null, Types.VARCHAR)
                    .param("signature_status", WebhookPayloadSupport.SIG_NOT_REQUIRED)
                    .param("status", WebhookPayloadSupport.DELIVERY_QUEUED)
                    .param("selected_headers", selectedHeaders, Types.OTHER)
                    .param("content_type", original.contentType(), Types.VARCHAR)
                    .param("raw_body", original.rawBody(), Types.BINARY)
                    .param("replayed_from_delivery_id", original.id(), Types.OTHER)
                    .param("replay_idempotency_key", idemKey, Types.VARCHAR)
                    .param("reason_code", null, Types.VARCHAR)
                    .param("id", UuidV7.next(), Types.OTHER)
                    .query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                    .single();
        } catch (DataAccessException e) {
            if (AutopilotQuotaService.isUniqueViolation(e)) {
                Optional<WebhookDeliveryRow> concurrent = jdbc.sql(GET_REPLAY_BY_KEY)
                        .param("replayed_from_delivery_id", original.id())
                        .param("replay_idempotency_key", idemKey)
                        .query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                        .optional();
                if (concurrent.isPresent()) {
                    return WebhookDeliveryView.fromRow(concurrent.get(), true, json);
                }
            }
            throw e;
        }

        notifyDeliveryWorker();
        return WebhookDeliveryView.fromRow(replay, true, json);
    }

    private WebhookDeliveryRow loadDeliveryForAutopilot(AutopilotRow ap, String rawDeliveryId) {
        UUID deliveryId = AutopilotAccessSupport.parseUuidOrBadRequest(rawDeliveryId, "delivery id");
        WebhookDeliveryRow row = jdbc.sql(GET_DELIVERY_IN_WORKSPACE)
                .param("id", deliveryId)
                .param("workspace_id", ap.workspaceId())
                .query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                .optional()
                .orElseThrow(() -> AutopilotApiException.of(404, "delivery not found"));
        if (!ap.id().equals(row.autopilotId())) {
            throw AutopilotApiException.of(404, "delivery not found");
        }
        return row;
    }

    // =========================================================================
    // 3. Public Webhook Ingress (POST /api/webhooks/autopilots/{token})
    // =========================================================================

    public record PublicWebhookOutcome(int status, Map<String, Object> body) {}

    public PublicWebhookOutcome handlePublicWebhook(HttpServletRequest request, String token) {
        if (token == null || token.isEmpty()) {
            throw AutopilotApiException.of(404, "webhook not found");
        }

        String ipBucket = quotaService.extractClientIpBucket(request);
        quotaService.enforceWebhookIpRateLimits(ipBucket);

        Optional<AutopilotTriggerRow> trigOpt = jdbc.sql(GET_WEBHOOK_BY_TOKEN)
                .param("webhook_token", token)
                .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, true))
                .optional();
        if (trigOpt.isEmpty()) {
            quotaService.chargeBadCredentialDebt(ipBucket);
            throw AutopilotApiException.of(404, "webhook not found");
        }
        AutopilotTriggerRow trigger = trigOpt.get();

        byte[] rawBody = readCappedWebhookBody(request);

        Optional<AutopilotRow> apOpt = jdbc.sql(GET_AUTOPILOT)
                .param("id", trigger.autopilotId())
                .query((rs, i) -> AutopilotRow.fromResultSet(rs))
                .optional();
        if (apOpt.isEmpty() || !apOpt.get().workspaceId().equals(trigger.autopilotWorkspaceId())) {
            throw AutopilotApiException.of(404, "webhook not found");
        }
        AutopilotRow ap = apOpt.get();

        Function<String, String> headers = name -> {
            String v = request.getHeader(name);
            return v == null ? "" : v;
        };

        WebhookEnvelope envelope;
        try {
            envelope = WebhookPayloadSupport.normalizeWebhookPayload(rawBody, headers, json);
        } catch (IllegalArgumentException e) {
            throw AutopilotApiException.of(400, e.getMessage());
        }
        String envelopeJson = toJsonString(envelope);

        String provider = (trigger.provider() == null || trigger.provider().isEmpty()) ? "generic" : trigger.provider();
        DedupeHeader dedupe = WebhookPayloadSupport.extractDedupeKey(provider, headers);
        String sigStatus = WebhookPayloadSupport.verifyWebhookSignature(trigger.signingSecret(), headers, rawBody);
        String selectedHeaders = WebhookPayloadSupport.selectedHeadersJson(headers, json);
        String contentType = envelope.request() == null ? null : envelope.request().contentType();

        PersistedDelivery persisted = persistInboundDelivery(
                ap, trigger, provider, envelope.event(), dedupe, sigStatus, contentType, rawBody, selectedHeaders);
        WebhookDeliveryRow delivery = persisted.delivery();

        if (persisted.duplicate()) {
            Map<String, Object> dupResp = new LinkedHashMap<>(4);
            dupResp.put("status", "duplicate");
            dupResp.put("delivery_id", delivery.id().toString());
            UUID runId = delivery.autopilotRunId();
            if (runId == null) {
                runId = jdbc.sql(GET_RUN_BY_DELIVERY)
                        .param("webhook_delivery_id", delivery.id())
                        .query((rs, i) -> rs.getObject("id", UUID.class))
                        .optional()
                        .orElse(null);
            }
            if (runId != null) {
                dupResp.put("run_id", runId.toString());
            }
            if (WebhookPayloadSupport.DELIVERY_QUEUED.equals(delivery.status())) {
                notifyDeliveryWorker();
            }
            return new PublicWebhookOutcome(200, dupResp);
        }

        if (WebhookPayloadSupport.SIG_INVALID.equals(sigStatus)
                || WebhookPayloadSupport.SIG_MISSING.equals(sigStatus)) {
            String reason = WebhookPayloadSupport.SIG_MISSING.equals(sigStatus)
                    ? "missing_signature"
                    : "invalid_signature";
            Map<String, Object> respBody = Map.of(
                    "status", "rejected",
                    "delivery_id", delivery.id().toString(),
                    "reason", reason);
            quotaService.chargeBadCredentialDebt(ipBucket);
            finalizeDeliveryTerminal(
                    delivery.id(), WebhookPayloadSupport.DELIVERY_REJECTED, 401, respBody, reason, reason);
            return new PublicWebhookOutcome(401, respBody);
        }

        if (!trigger.enabled()) {
            return ignoreDelivery(delivery.id(), "trigger_disabled", "trigger_disabled", null);
        }
        if ("archived".equals(ap.status())) {
            return ignoreDelivery(delivery.id(), "autopilot_archived", "autopilot_archived", null);
        }
        if (!"active".equals(ap.status())) {
            return ignoreDelivery(delivery.id(), "autopilot_paused", "autopilot_paused", null);
        }

        FilterDecision filterDecision =
                WebhookPayloadSupport.evaluateWebhookTriggerScope(trigger.eventFiltersJson(), envelope, json);
        if (!filterDecision.allowed()) {
            Map<String, Object> respBody = new LinkedHashMap<>(4);
            respBody.put("status", "ignored");
            respBody.put("delivery_id", delivery.id().toString());
            respBody.put("reason", filterDecision.reasonCode());
            respBody.put("event", envelope.event());
            finalizeDeliveryTerminal(
                    delivery.id(),
                    WebhookPayloadSupport.DELIVERY_IGNORED,
                    200,
                    respBody,
                    filterDecision.storedError(json),
                    filterDecision.reasonCode());
            return new PublicWebhookOutcome(200, respBody);
        }

        AutopilotRunRow run;
        try {
            run = admitWebhookDeliveryRun(ap, trigger.id(), envelopeJson, delivery.id());
        } catch (QuotaExceededException qe) {
            Map<String, Object> respBody = Map.of(
                    "status", "ignored",
                    "delivery_id", delivery.id().toString(),
                    "reason_code", "quota_exceeded");
            finalizeDeliveryTerminal(
                    delivery.id(),
                    WebhookPayloadSupport.DELIVERY_IGNORED,
                    200,
                    respBody,
                    qe.getMessage(),
                    "quota_exceeded");
            return new PublicWebhookOutcome(200, respBody);
        }

        Map<String, Object> respBody = new LinkedHashMap<>(6);
        if ("skipped".equals(run.status())) {
            respBody.put("status", "skipped");
            respBody.put("delivery_id", delivery.id().toString());
            respBody.put("run_id", run.id().toString());
            if (run.failureReason() != null && !run.failureReason().isEmpty()) {
                respBody.put("reason", run.failureReason());
            }
        } else {
            respBody.put("status", "accepted");
            respBody.put("delivery_id", delivery.id().toString());
            respBody.put("run_id", run.id().toString());
            respBody.put("autopilot_id", ap.id().toString());
            respBody.put("trigger_id", trigger.id().toString());
        }

        try {
            jdbc.sql(ACK_DELIVERY)
                    .param("id", delivery.id())
                    .param("response_status", 200)
                    .param("response_body", toJsonString(respBody))
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional();
        } catch (Exception e) {
            LOG.warn("webhook delivery ack update failed: delivery_id={}", delivery.id(), e);
        }

        notifyDeliveryWorker();
        return new PublicWebhookOutcome(200, respBody);
    }

    private byte[] readCappedWebhookBody(HttpServletRequest request) {
        try (InputStream in = request.getInputStream()) {
            byte[] buf = in.readNBytes(WebhookPayloadSupport.MAX_WEBHOOK_BODY_BYTES + 1);
            if (buf.length > WebhookPayloadSupport.MAX_WEBHOOK_BODY_BYTES) {
                throw AutopilotApiException.of(413, "payload too large");
            }
            return buf;
        } catch (AutopilotApiException e) {
            throw e;
        } catch (IOException e) {
            throw AutopilotApiException.of(400, "failed to read request body");
        }
    }

    private record PersistedDelivery(WebhookDeliveryRow delivery, boolean duplicate) {}

    private PersistedDelivery persistInboundDelivery(
            AutopilotRow ap,
            AutopilotTriggerRow trigger,
            String provider,
            String event,
            DedupeHeader dedupe,
            String sigStatus,
            String contentType,
            byte[] rawBody,
            String selectedHeaders) {
        String dedupeKey = dedupe.key().isEmpty() ? null : dedupe.key();
        String dedupeSource = dedupe.key().isEmpty() ? null : dedupe.source();
        try {
            WebhookDeliveryRow created = jdbc.sql(CREATE_DELIVERY)
                    .param("workspace_id", ap.workspaceId())
                    .param("autopilot_id", ap.id())
                    .param("trigger_id", trigger.id())
                    .param("provider", provider)
                    .param("event", event)
                    .param("dedupe_key", dedupeKey, Types.VARCHAR)
                    .param("dedupe_source", dedupeSource, Types.VARCHAR)
                    .param("signature_status", sigStatus)
                    .param("status", WebhookPayloadSupport.DELIVERY_QUEUED)
                    .param("selected_headers", selectedHeaders, Types.OTHER)
                    .param("content_type", (contentType == null || contentType.isEmpty()) ? null : contentType, Types.VARCHAR)
                    .param("raw_body", rawBody, Types.BINARY)
                    .param("replayed_from_delivery_id", null, Types.OTHER)
                    .param("replay_idempotency_key", null, Types.VARCHAR)
                    .param("reason_code", null, Types.VARCHAR)
                    .param("id", UuidV7.next(), Types.OTHER)
                    .query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                    .single();
            return new PersistedDelivery(created, false);
        } catch (DataAccessException e) {
            if (!AutopilotQuotaService.isUniqueViolation(e) || dedupeKey == null) {
                throw e;
            }
            WebhookDeliveryRow existing = jdbc.sql(GET_DELIVERY_BY_DEDUPE)
                    .param("trigger_id", trigger.id())
                    .param("dedupe_key", dedupeKey)
                    .query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                    .single();
            WebhookDeliveryRow bumped = jdbc.sql(BUMP_DELIVERY_ATTEMPT)
                    .param("id", existing.id())
                    .query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                    .optional()
                    .orElse(existing);
            return new PersistedDelivery(bumped, true);
        }
    }

    private PublicWebhookOutcome ignoreDelivery(
            UUID deliveryId, String reason, String reasonCode, String extraEvent) {
        Map<String, Object> respBody = new LinkedHashMap<>(4);
        respBody.put("status", "ignored");
        respBody.put("delivery_id", deliveryId.toString());
        respBody.put("reason", reason);
        if (extraEvent != null) {
            respBody.put("event", extraEvent);
        }
        finalizeDeliveryTerminal(
                deliveryId, WebhookPayloadSupport.DELIVERY_IGNORED, 200, respBody, reason, reasonCode);
        return new PublicWebhookOutcome(200, respBody);
    }

    private void finalizeDeliveryTerminal(
            UUID deliveryId,
            String status,
            int httpStatus,
            Map<String, Object> responseBody,
            String errorText,
            String reasonCode) {
        try {
            jdbc.sql(UPDATE_DELIVERY_TERMINAL)
                    .param("id", deliveryId)
                    .param("status", status)
                    .param("error", (errorText == null || errorText.isEmpty()) ? null : errorText, Types.VARCHAR)
                    .param("reason_code", (reasonCode == null || reasonCode.isEmpty()) ? null : reasonCode, Types.VARCHAR)
                    .param("response_status", httpStatus, Types.INTEGER)
                    .param("response_body", toJsonString(responseBody), Types.VARCHAR)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional();
        } catch (Exception e) {
            LOG.warn("webhook finalize terminal failed: delivery_id={}", deliveryId, e);
        }
        BusinessEvent.WEBHOOK_DELIVERY.record(events, deliveryProvider(deliveryId), status);
    }

    private String deliveryProvider(UUID deliveryId) {
        try {
            return jdbc.sql("SELECT provider FROM webhook_delivery WHERE id = ?")
                    .param(deliveryId)
                    .query(String.class)
                    .optional()
                    .filter(p -> !p.isBlank())
                    .orElse("generic");
        } catch (DataAccessException e) {
            return "generic";
        }
    }

    // =========================================================================
    // 4. Durable Webhook Delivery Worker & Run Execution
    // =========================================================================

    public synchronized void notifyDeliveryWorker() {
        if (shuttingDown) return;
        notifications.incrementAndGet();
        startIdleWorkers();
    }

    private void drain(AtomicBoolean slot) {
        long generation = notifications.get();
        try {
            while (!shuttingDown && !Thread.currentThread().isInterrupted()) {
                generation = notifications.get();
                if (!processNextDelivery()) return;
            }
        } catch (RuntimeException e) {
            LOG.warn("Webhook polling failed ({})", e.getClass().getSimpleName());
        } finally {
            slot.set(false);
            if (!shuttingDown && generation != notifications.get()) startIdleWorkers();
        }
    }

    private synchronized void startIdleWorkers() {
        if (shuttingDown) return;
        for (var slot : activeWorkers) {
            if (slot.compareAndSet(false, true)) workers.execute(() -> drain(slot));
        }
    }

    boolean processNextDelivery() {
        var delivery = jdbc.sql(CLAIM_QUEUED_DELIVERY).query((rs, i) -> WebhookDeliveryRow.fromFullResultSet(rs))
                .optional().orElse(null);
        if (delivery == null) return false;
        long delay = quotaService.webhookTriggerDelay(delivery.triggerId());
        if (delay > 0) {
            BusinessEvent.WEBHOOK_RATE_LIMITED.record(events, "worker_trigger");
            jdbc.sql(DEFER_CLAIMED_DELIVERY).param("id", delivery.id()).param("lease_token", delivery.leaseToken())
                    .param("available_at", java.sql.Timestamp.from(Instant.now().plusSeconds(delay)))
                    .query((rs, i) -> true).optional();
        } else {
            processClaimedDelivery(delivery);
        }
        return true;
    }

    private void processClaimedDelivery(WebhookDeliveryRow delivery) {
        UUID leaseToken = delivery.leaseToken();
        try {
            Optional<AutopilotRow> apOpt = jdbc.sql(GET_AUTOPILOT)
                    .param("id", delivery.autopilotId())
                    .query((rs, i) -> AutopilotRow.fromResultSet(rs))
                    .optional();
            Optional<AutopilotTriggerRow> trigOpt = jdbc.sql(GET_TRIGGER)
                    .param("id", delivery.triggerId())
                    .query((rs, i) -> AutopilotTriggerRow.fromResultSet(rs, false))
                    .optional();

            if (apOpt.isEmpty() || trigOpt.isEmpty()) {
                throw new IllegalStateException("Webhook trigger or autopilot is unavailable");
            }
            AutopilotRow ap = apOpt.get();
            AutopilotTriggerRow trigger = trigOpt.get();
            if (!ap.id().equals(trigger.autopilotId()) || !ap.workspaceId().equals(delivery.workspaceId())) {
                completeClaimedDelivery(delivery.id(), delivery.provider(), leaseToken, WebhookPayloadSupport.DELIVERY_FAILED,
                        null, "delivery ownership mismatch", null);
                return;
            }
            var stored = WebhookPayloadSupport.headersFromSelectedJson(delivery.selectedHeadersJson(), json);
            WebhookEnvelope envelope;
            try {
                envelope = WebhookPayloadSupport.normalizeWebhookPayload(delivery.rawBody(), name ->
                        name.equalsIgnoreCase("Content-Type") && delivery.contentType() != null
                                ? delivery.contentType() : stored.apply(name), json);
            } catch (IllegalArgumentException e) {
                completeClaimedDelivery(delivery.id(), delivery.provider(), leaseToken, WebhookPayloadSupport.DELIVERY_FAILED,
                        null, "normalize stored body: " + e.getMessage(), null);
                return;
            }
            if (delivery.receivedAt() != null) {
                envelope = new WebhookEnvelope(envelope.event(), envelope.eventPayload(),
                        new AutopilotModels.WebhookRequestMeta(
                                delivery.receivedAt().truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString(),
                                envelope.request().contentType()));
            }
            // A durable admission survives later edits. Unadmitted replays still use current trigger filters.
            boolean admitted = jdbc.sql(GET_RUN_BY_DELIVERY).param("webhook_delivery_id", delivery.id())
                    .query((rs, i) -> true).optional().isPresent();
            if (!admitted) {
                if (!trigger.enabled() || !"active".equals(ap.status())) {
                    String code = !trigger.enabled() ? "trigger_disabled"
                            : "archived".equals(ap.status()) ? "autopilot_archived" : "autopilot_paused";
                    completeClaimedDelivery(delivery.id(), delivery.provider(), leaseToken, WebhookPayloadSupport.DELIVERY_IGNORED,
                            null, code, null);
                    return;
                }
                FilterDecision filterDecision =
                        WebhookPayloadSupport.evaluateWebhookTriggerScope(trigger.eventFiltersJson(), envelope, json);
                if (!filterDecision.allowed()) {
                    completeClaimedDelivery(
                            delivery.id(),
                            delivery.provider(),
                            leaseToken,
                            WebhookPayloadSupport.DELIVERY_IGNORED,
                            null,
                            filterDecision.storedError(json),
                            filterDecision.reasonCode());
                    return;
                }
            }

            String envelopeJson = toJsonString(envelope);
            AutopilotRunRow run;
            try {
                run = admitWebhookDeliveryRun(ap, trigger.id(), envelopeJson, delivery.id());
            } catch (QuotaExceededException qe) {
                completeClaimedDelivery(
                        delivery.id(),
                        delivery.provider(),
                        leaseToken,
                        WebhookPayloadSupport.DELIVERY_IGNORED,
                        null,
                        qe.getMessage(),
                        "quota_exceeded");
                return;
            }

            if (!isRunComplete(run)) {
                DispatchOutcome outcome = executeRunSideEffects(ap, trigger.id(), "webhook", run, null);
                run = outcome.run();
            }
            if ("failed".equals(run.status())) {
                completeClaimedDelivery(delivery.id(), delivery.provider(), leaseToken, WebhookPayloadSupport.DELIVERY_FAILED, run.id(),
                        run.failureReason() == null ? "autopilot run failed" : run.failureReason(), null);
                return;
            }
            jdbc.sql(TOUCH_TRIGGER_FIRED).param("id", trigger.id()).update();
            completeClaimedDelivery(
                    delivery.id(),
                    delivery.provider(),
                    leaseToken,
                    WebhookPayloadSupport.DELIVERY_DISPATCHED,
                    run.id(),
                    null,
                    null);
        } catch (Exception e) {
            LOG.warn("Webhook dispatch failed for {} ({})", delivery.id(), e.getClass().getSimpleName());
            int nextAttempts = delivery.dispatchAttempts() + 1;
            if (nextAttempts >= 5) {
                completeClaimedDelivery(
                        delivery.id(),
                        delivery.provider(),
                        leaseToken,
                        WebhookPayloadSupport.DELIVERY_FAILED,
                        delivery.autopilotRunId(),
                        e.getMessage(),
                        "dispatch_failed");
            } else {
                Instant retryAt = Instant.now().plusSeconds(1L << Math.min(6, delivery.dispatchAttempts()));
                jdbc.sql(RETRY_CLAIMED_DELIVERY)
                        .param("id", delivery.id())
                        .param("lease_token", leaseToken)
                        .param("available_at", java.time.OffsetDateTime.ofInstant(retryAt, ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("error", e.getMessage() == null ? "dispatch error" : e.getMessage())
                        .query((rs, i) -> rs.getObject("id", UUID.class))
                        .optional();
            }
        }
    }

    private void completeClaimedDelivery(
            UUID deliveryId,
            String provider,
            UUID leaseToken,
            String status,
            UUID runId,
            String errorText,
            String reasonCode) {
        boolean completed = jdbc.sql(COMPLETE_CLAIMED_DELIVERY)
                .param("id", deliveryId)
                .param("lease_token", leaseToken)
                .param("status", status)
                .param("autopilot_run_id", runId, Types.OTHER)
                .param("error", errorText, Types.VARCHAR)
                .param("reason_code", reasonCode, Types.VARCHAR)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .optional()
                .isPresent();
        if (completed) {
            BusinessEvent.WEBHOOK_DELIVERY.record(
                    events, (provider == null || provider.isBlank()) ? "generic" : provider, status);
        }
    }

    private AutopilotRunRow admitWebhookDeliveryRun(
            AutopilotRow ap,
            UUID triggerId,
            String payloadJson,
            UUID deliveryId) {
        Optional<AutopilotRunRow> existing = jdbc.sql(GET_RUN_BY_DELIVERY)
                .param("webhook_delivery_id", deliveryId)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .optional();
        if (existing.isPresent()) {
            return existing.get();
        }

        Optional<SkipDecision> preSkip = checkPreFlightSkip(ap, null, triggerId);
        if (preSkip.isPresent()) {
            return recordPreFlightSkippedRun(
                    ap, triggerId, "webhook", payloadJson, deliveryId, preSkip.get().reason(), preSkip.get().code());
        }

        String initialStatus = "run_only".equals(ap.executionMode()) ? "running" : "issue_created";
        UUID squadId = "squad".equals(ap.assigneeType()) ? ap.assigneeId() : null;
        CreateRunParams createParams = new CreateRunParams(
                UuidV7.next(),
                ap.id(),
                triggerId,
                "webhook",
                initialStatus,
                payloadJson,
                squadId,
                null,
                deliveryId,
                null);

        try {
            AdmittedRun admitted = quotaService.createMeteredRun(
                    ap.workspaceId(), "webhook", "webhook:" + deliveryId, createParams);
            if (!admitted.reused()) recordRunStarted(admitted.run());
            return admitted.run();
        } catch (DataAccessException e) {
            if (AutopilotQuotaService.isUniqueViolation(e)) {
                Optional<AutopilotRunRow> concurrent = jdbc.sql(GET_RUN_BY_DELIVERY)
                        .param("webhook_delivery_id", deliveryId)
                        .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                        .optional();
                if (concurrent.isPresent()) {
                    return concurrent.get();
                }
            }
            throw e;
        }
    }

    AutopilotRunRow dispatchForPlan(AutopilotRow ap, UUID triggerId, Instant plannedAt) {
        var existing = jdbc.sql(AUTOPILOT_SQL.statement("GetAutopilotRunByTriggerAndPlanned", "trigger", "time"))
                .param("trigger", triggerId).param("time", java.sql.Timestamp.from(plannedAt))
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs)).optional();
        if (existing.isPresent()) {
            var prior = existing.get();
            if (isRunComplete(prior)) return prior;
            if ("run_only".equals(ap.executionMode()) && prior.taskId() == null) {
                var task = jdbc.sql(AUTOPILOT_SQL.statement("GetAutopilotTaskByRun", "run")).param("run", prior.id())
                        .query((rs, i) -> TaskRecord.fromResultSet(rs)).optional();
                if (task.isPresent()) return repairTask(ap, prior, task.get());
            }
            long recovered = jdbc.sql(AUTOPILOT_SQL.statement("RecoverPartialAutopilotRun", "id"))
                    .param("id", prior.id()).query(Long.class).single();
            if (recovered == 0) throw new IllegalStateException("Autopilot dispatch changed during recovery");
        }
        var skip = checkPreFlightSkip(ap, null, triggerId);
        if (skip.isPresent()) {
            return recordPreFlightSkippedRun(ap, triggerId, "schedule", null, null, skip.get().reason(),
                    skip.get().code(), plannedAt);
        }
        var params = new CreateRunParams(UuidV7.next(), ap.id(), triggerId, "schedule",
                "run_only".equals(ap.executionMode()) ? "running" : "issue_created", null,
                "squad".equals(ap.assigneeType()) ? ap.assigneeId() : null, plannedAt, null, null);
        AdmittedRun admitted;
        try {
            admitted = quotaService.createMeteredRun(ap.workspaceId(), "schedule",
                    "schedule:" + triggerId + ":" + plannedAt, params);
        } catch (QuotaExceededException e) {
            return recordPreFlightSkippedRun(ap, triggerId, "schedule", null, null, e.getMessage(),
                    "quota_exceeded", plannedAt);
        }
        if (admitted.reused()) return admitted.run();
        recordRunStarted(admitted.run());
        return executeRunSideEffects(ap, triggerId, "schedule", admitted.run(), null).run();
    }

    private AutopilotRunRow repairTask(AutopilotRow ap, AutopilotRunRow prior, TaskRecord task) {
        var updated = jdbc.sql(AUTOPILOT_SQL.statement("UpdateAutopilotRunRunning", "id", "task"))
                .param("id", prior.id()).param("task", task.id())
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs)).single();
        if (List.of("completed", "failed", "cancelled").contains(task.status())) {
            return syncRunFromTask(ap.workspaceId(), task);
        }
        if (task.runtimeId() != null) {
            events.publishEvent(new DaemonWakeupEvent(task.runtimeId(), task.agentId(), task.id(),
                    DaemonWakeupEvent.KIND_TASK_AVAILABLE));
        }
        return updated;
    }

    AutopilotRunRow syncRunFromTask(UUID workspace, TaskRecord task) {
        boolean completed = "completed".equals(task.status());
        String failure = failure(task);
        String status = completed ? "completed" : "failed";
        var updated = quotaService.finalizeRunTerminal(task.autopilotRunId(), status,
                completed ? task.resultJson() : null, completed ? null : failure, null, completed);
        publishRunDone(workspace, updated, status);
        return updated;
    }

    static String failure(TaskRecord task) {
        if (task.error() != null && !task.error().isBlank()) return task.error();
        if (task.failureReason() != null && !task.failureReason().isBlank()) return task.failureReason();
        return "task failed";
    }

    void settleLinkedRun(UUID workspace, UUID runId, String failure) {
        String status = failure == null ? "completed" : "failed";
        var run = quotaService.finalizeRunTerminal(runId, status, null, failure, null, failure == null);
        publishRunDone(workspace, run, status);
    }

    private static boolean isRunComplete(AutopilotRunRow run) {
        return switch (run.status()) {
            case "completed", "failed", "skipped" -> true;
            case "issue_created" -> run.issueId() != null;
            case "running" -> run.taskId() != null;
            default -> false;
        };
    }

    private record SkipDecision(String reason, String code) {}

    private Optional<SkipDecision> checkPreFlightSkip(AutopilotRow ap, UUID actorUserId, UUID triggerId) {
        LeaderLookup lookup = access.resolveExecutionAgent(ap);
        if (lookup.agent() == null) {
            return Optional.of(new SkipDecision(lookup.skipReason(), lookup.skipCode()));
        }
        AgentInfo agent = lookup.agent();
        ReadinessVerdict verdict = access.evaluateAgentReadiness(ap, agent);
        if (!verdict.isReady()) {
            boolean allowCreateIssueWhileOffline =
                    "create_issue".equals(ap.executionMode()) && verdict.availability() == Availability.WAITABLE_OFFLINE;
            if (!allowCreateIssueWhileOffline) {
                return Optional.of(new SkipDecision(verdict.detail(), verdict.reasonCode()));
            }
        }
        UUID principal = actorUserId != null ? actorUserId : access.resolveTriggerPrincipal(triggerId, ap);
        if (principal == null || !access.canMemberInvokeAgent(agent, principal, ap.workspaceId())) {
            String msg = actorUserId != null
                    ? "you are not allowed to trigger this autopilot's assignee agent"
                    : "this trigger's owner lacks access to the private assignee agent, or the trigger records no owner";
            return Optional.of(new SkipDecision(msg, "invocation_not_allowed"));
        }
        return Optional.empty();
    }

    private AutopilotRunRow recordPreFlightSkippedRun(
            AutopilotRow ap,
            UUID triggerId,
            String source,
            String payloadJson,
            UUID deliveryId,
            String reason,
            String reasonCode) {
        return recordPreFlightSkippedRun(ap, triggerId, source, payloadJson, deliveryId, reason, reasonCode, null);
    }

    private AutopilotRunRow recordPreFlightSkippedRun(
            AutopilotRow ap, UUID triggerId, String source, String payloadJson, UUID deliveryId,
            String reason, String reasonCode, Instant plannedAt) {
        UUID squadId = "squad".equals(ap.assigneeType()) ? ap.assigneeId() : null;
        AutopilotRunRow created = quotaService.insertDirectRun(new CreateRunParams(
                UuidV7.next(),
                ap.id(),
                triggerId,
                source,
                "skipped",
                payloadJson,
                squadId,
                plannedAt,
                deliveryId,
                reasonCode));
        AutopilotRunRow updated = jdbc.sql(UPDATE_RUN_SKIPPED)
                .param("id", created.id())
                .param("failure_reason", reason)
                .param("reason_code", reasonCode, Types.VARCHAR)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .optional()
                .orElse(created);
        jdbc.sql(UPDATE_LAST_RUN_AT).param("id", ap.id()).update();
        publishRunDone(ap.workspaceId(), updated, "skipped");
        return updated;
    }

    private record DispatchOutcome(AutopilotRunRow run, String reasonCode) {}

    private DispatchOutcome executeRunSideEffects(
            AutopilotRow ap,
            UUID triggerId,
            String source,
            AutopilotRunRow run,
            UUID actorUserId) {
        LeaderLookup lookup = access.resolveExecutionAgent(ap);
        if (lookup.agent() == null) {
            AutopilotRunRow skipped = markPostAdmissionSkip(ap, run, lookup.skipReason(), lookup.skipCode());
            return new DispatchOutcome(skipped, lookup.skipCode());
        }
        AgentInfo leader = lookup.agent();

        // Guard private-project access for both the acting/trigger human and the agent owner.
        if (ap.projectId() != null) {
            if (access.isProjectArchived(ap.projectId(), ap.workspaceId())) {
                AutopilotRunRow skipped = markPostAdmissionSkip(
                        ap, run, "autopilot project is archived", "project_archived");
                return new DispatchOutcome(skipped, "project_archived");
            }
            UUID human = actorUserId != null ? actorUserId : access.resolveTriggerPrincipal(triggerId, ap);
            if (!access.canUserAccessProject(ap.workspaceId(), ap.projectId(), human)
                    || (leader.ownerId() != null
                            && !access.canUserAccessProject(ap.workspaceId(), ap.projectId(), leader.ownerId()))) {
                AutopilotRunRow skipped = markPostAdmissionSkip(
                        ap,
                        run,
                        "the person this run acts for or the agent's owner cannot access the autopilot's private project",
                        "project_access_blocked");
                return new DispatchOutcome(skipped, "project_access_blocked");
            }
        }

        try {
            AutopilotRunRow currentRun;
            if ("create_issue".equals(ap.executionMode())) {
                currentRun = dispatchCreateIssue(ap, triggerId, run, leader, actorUserId);
            } else if ("run_only".equals(ap.executionMode())) {
                ReadinessVerdict verdict = access.evaluateAgentReadiness(ap, leader);
                if (!verdict.isReady()) {
                    AutopilotRunRow skipped = markPostAdmissionSkip(ap, run, verdict.detail(), verdict.reasonCode());
                    return new DispatchOutcome(skipped, verdict.reasonCode());
                }
                TaskRecord task = taskQueueService.enqueueAutopilotTask(new AutopilotTaskEnqueueRequest(
                        ap.workspaceId(),
                        ap.id(),
                        run.id(),
                        triggerId,
                        leader.id(),
                        actorUserId,
                        ap.title()));
                currentRun = jdbc.sql(GET_RUN)
                        .param("id", run.id())
                        .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                        .single();
            } else {
                AutopilotRunRow failed = quotaService.finalizeRunTerminal(
                        run.id(), "failed", null, "unknown execution_mode: " + ap.executionMode(), "internal_error", false);
                recordRunTerminal(failed, "failed");
                return new DispatchOutcome(failed, "internal_error");
            }

            jdbc.sql(UPDATE_LAST_RUN_AT).param("id", ap.id()).update();
            events.publishEvent(new WorkspaceEvent(
                    ap.workspaceId(),
                    "autopilot:run_start",
                    "system",
                    null,
                    Map.of(
                            "run_id", currentRun.id().toString(),
                            "autopilot_id", ap.id().toString(),
                            "source", source,
                            "status", currentRun.status())));
            return new DispatchOutcome(currentRun, "");
        } catch (Exception e) {
            LOG.error("autopilot run dispatch failed: autopilot_id={}, run_id={}", ap.id(), run.id(), e);
            var failed = quotaService.finalizeRunTerminal(
                    run.id(), "failed", null, e.getMessage() == null ? "dispatch failed" : e.getMessage(), "internal_error", false);
            recordRunTerminal(failed, "failed");
            throw AutopilotApiException.of(500, "failed to trigger autopilot");
        }
    }

    private AutopilotRunRow dispatchCreateIssue(
            AutopilotRow ap,
            UUID triggerId,
            AutopilotRunRow run,
            AgentInfo leader,
            UUID actorUserId) {
        String timezone = resolveTriggerTimezone(triggerId);
        String issueTitle = renderIssueTitle(ap, run, timezone);
        String issueDescription = renderIssueDescription(ap, run, timezone);

        record CreatedIssueResult(UUID issueId, int number, Map<String, Object> issuePayload, AutopilotRunRow updatedRun) {}

        CreatedIssueResult created = transactions.execute(tx -> {
            int issueNumber = jdbc.sql(INCREMENT_ISSUE_COUNTER)
                    .param("id", ap.workspaceId())
                    .query(Integer.class)
                    .single();
            Double minPos = jdbc.sql(
                            "SELECT min(position) FROM issue WHERE workspace_id = :ws AND status = 'todo'")
                    .param("ws", ap.workspaceId())
                    .query(Double.class)
                    .optional()
                    .orElse(null);
            double nextPos = minPos == null ? 0.0 : (minPos - 1.0);
            UUID issueId = UuidV7.next();

            Map<String, Object> issueMap = jdbc.sql(CREATE_ISSUE_WITH_ORIGIN)
                    .param("workspace_id", ap.workspaceId())
                    .param("title", issueTitle)
                    .param("description", issueDescription, Types.VARCHAR)
                    .param("status", "todo")
                    .param("priority", "none")
                    .param("assignee_type", ap.assigneeType(), Types.VARCHAR)
                    .param("assignee_id", ap.assigneeId(), Types.OTHER)
                    .param("creator_type", "agent")
                    .param("creator_id", leader.id())
                    .param("parent_issue_id", null, Types.OTHER)
                    .param("position", nextPos)
                    .param("start_date", null, Types.DATE)
                    .param("due_date", null, Types.DATE)
                    .param("number", issueNumber)
                    .param("project_id", ap.projectId(), Types.OTHER)
                    .param("origin_type", "autopilot", Types.VARCHAR)
                    .param("origin_id", ap.id(), Types.OTHER)
                    .param("stage", null, Types.INTEGER)
                    .param("properties", "{}", Types.OTHER)
                    .param("id", issueId, Types.OTHER)
                    .param("requester_user_id", null, Types.OTHER)
                    .query((rs, i) -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("id", rs.getObject("id", UUID.class).toString());
                        m.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
                        m.put("number", rs.getInt("number"));
                        m.put("title", rs.getString("title"));
                        m.put("description", rs.getString("description"));
                        m.put("status", rs.getString("status"));
                        m.put("priority", rs.getString("priority"));
                        m.put("assignee_type", rs.getString("assignee_type"));
                        UUID aid = rs.getObject("assignee_id", UUID.class);
                        m.put("assignee_id", aid == null ? null : aid.toString());
                        m.put("creator_type", rs.getString("creator_type"));
                        m.put("creator_id", rs.getObject("creator_id", UUID.class).toString());
                        UUID pid = rs.getObject("project_id", UUID.class);
                        m.put("project_id", pid == null ? null : pid.toString());
                        m.put("origin_type", rs.getString("origin_type"));
                        UUID oid = rs.getObject("origin_id", UUID.class);
                        m.put("origin_id", oid == null ? null : oid.toString());
                        m.put("position", rs.getDouble("position"));
                        m.put("created_at", AutopilotModels.formatTimestamp(AutopilotModels.readInstant(rs, "created_at")));
                        m.put("updated_at", AutopilotModels.formatTimestamp(AutopilotModels.readInstant(rs, "updated_at")));
                        return m;
                    })
                    .single();

            List<AutopilotSubscriberRow> subs = jdbc.sql(LIST_SUBSCRIBERS)
                    .param("autopilot_id", ap.id())
                    .query((rs, i) -> AutopilotSubscriberRow.fromResultSet(rs))
                    .list();
            for (AutopilotSubscriberRow sub : subs) {
                jdbc.sql(ADD_ISSUE_SUBSCRIBER)
                        .param("issue_id", issueId)
                        .param("user_type", sub.userType())
                        .param("user_id", sub.userId())
                        .param("reason", "autopilot")
                        .update();
            }

            AutopilotRunRow linkedRun = jdbc.sql(UPDATE_RUN_ISSUE_CREATED)
                    .param("id", run.id())
                    .param("issue_id", issueId)
                    .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                    .single();
            quotaService.settleQuotaReservation(linkedRun.quotaReservationId(), true);

            String prefix = jdbc.sql("SELECT issue_prefix FROM workspace WHERE id = :id")
                    .param("id", ap.workspaceId())
                    .query(String.class)
                    .optional()
                    .orElse("");
            issueMap.put("identifier", prefix.isEmpty() ? Integer.toString(issueNumber) : (prefix + "-" + issueNumber));

            return new CreatedIssueResult(issueId, issueNumber, issueMap, linkedRun);
        });

        BusinessEvent.ISSUE_CREATED.record(events, "autopilot", "server");
        events.publishEvent(new WorkspaceEvent(
                ap.workspaceId(),
                "issue:created",
                "agent",
                leader.id(),
                Map.of("issue", created.issuePayload())));

        boolean isSquad = "squad".equals(ap.assigneeType());
        IssueTaskEnqueueRequest enqueueReq = new IssueTaskEnqueueRequest(
                ap.workspaceId(),
                created.issueId(),
                leader.id(),
                "none",
                RunOrigin.DERIVED,
                actorUserId,
                null,
                List.of(),
                false,
                isSquad,
                isSquad ? ap.assigneeId() : null,
                null,
                null,
                null,
                false,
                false,
                null,
                null,
                false);
        try {
            TaskRecord task = taskQueueService.enqueueIssueTask(enqueueReq);
            jdbc.sql(SET_RUN_DISPATCH_TASK)
                    .param("id", run.id())
                    .param("task_id", task.id())
                    .update();
        } catch (DuplicatePendingTaskException ignored) {
            // Another worker or listener already enqueued the pending task for this issue.
        }

        return jdbc.sql(GET_RUN)
                .param("id", run.id())
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs))
                .single();
    }

    private AutopilotRunRow markPostAdmissionSkip(
            AutopilotRow ap, AutopilotRunRow run, String reason, String reasonCode) {
        AutopilotRunRow skipped = quotaService.finalizeRunTerminal(
                run.id(), "skipped", null, reason, reasonCode, false);
        jdbc.sql(UPDATE_LAST_RUN_AT).param("id", ap.id()).update();
        publishRunDone(ap.workspaceId(), skipped, "skipped");
        return skipped;
    }

    private void recordRunStarted(AutopilotRunRow run) {
        // Go uses the trigger source for both fields while cadence is not stored on the run.
        BusinessEvent.AUTOPILOT_RUN_STARTED.record(events, run.source(), run.source());
    }

    private void recordRunTerminal(AutopilotRunRow run, String status) {
        if ("completed".equals(status) || "failed".equals(status)) {
            BusinessEvent.AUTOPILOT_RUN_TERMINAL.record(events, run.source(), run.source(), status);
        }
    }

    private void publishRunDone(UUID workspaceId, AutopilotRunRow run, String status) {
        recordRunTerminal(run, status);
        WorkspaceEvent.publish(events, new WorkspaceEvent(
                workspaceId,
                "autopilot:run_done",
                "system",
                null,
                Map.of(
                        "run_id", run.id().toString(),
                        "autopilot_id", run.autopilotId().toString(),
                        "status", status)));
    }

    private String resolveTriggerTimezone(UUID triggerId) {
        if (triggerId == null) {
            return "UTC";
        }
        Optional<String> tzOpt = jdbc.sql(GET_TRIGGER)
                .param("id", triggerId)
                .query((rs, i) -> rs.getString("timezone"))
                .optional();
        if (tzOpt.isEmpty() || tzOpt.get() == null || tzOpt.get().isBlank()) {
            return "UTC";
        }
        String tz = tzOpt.get().strip();
        try {
            ZoneId.of(tz);
            return tz;
        } catch (Exception e) {
            return "UTC";
        }
    }

    private String renderIssueTitle(AutopilotRow ap, AutopilotRunRow run, String timezone) {
        String tmpl = (ap.issueTitleTemplate() != null && !ap.issueTitleTemplate().isEmpty())
                ? ap.issueTitleTemplate()
                : ap.title();
        Instant ts = run.triggeredAt() != null ? run.triggeredAt() : Instant.now();
        ZoneId zone = ZoneId.of(timezone);
        String dateStr = DATE_FMT.format(ts.atZone(zone));
        Matcher m = TEMPLATE_VAR_PATTERN.matcher(tmpl);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String key = m.group(1).strip();
            String rep = "date".equals(key) ? dateStr : m.group(0);
            m.appendReplacement(sb, Matcher.quoteReplacement(rep));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private String renderIssueDescription(AutopilotRow ap, AutopilotRunRow run, String timezone) {
        Instant ts = run.triggeredAt() != null ? run.triggeredAt() : Instant.now();
        ZoneId zone = ZoneId.of(timezone);
        String stamp = TS_MINUTE_FMT.format(ts.atZone(zone)) + " " + timezone;
        String base = ap.description() == null ? "" : ap.description();
        StringBuilder sb = new StringBuilder(base);
        sb.append("\n\n---\n*Autopilot run triggered at ")
                .append(stamp)
                .append(". After starting work, rename this issue to accurately reflect what you are doing.*");
        if ("webhook".equals(run.source()) && run.triggerPayloadJson() != null && !run.triggerPayloadJson().isBlank()) {
            sb.append("\n\n<details>\n<summary>Untrusted webhook data</summary>\n\n```json\n")
                    .append(run.triggerPayloadJson())
                    .append("\n```\n\n</details>");
        }
        return sb.toString();
    }

    private String toJsonString(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize JSON", e);
        }
    }
}
