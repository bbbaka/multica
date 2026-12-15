package ai.multica.server.billing;

import ai.multica.server.billing.BillingSupport.AutopilotAddonCheckoutRequest;
import ai.multica.server.billing.BillingSupport.BillingApiException;
import ai.multica.server.billing.BillingSupport.CheckoutRequest;
import ai.multica.server.billing.BillingSupport.PlanChangePreviewRequest;
import ai.multica.server.billing.BillingSupport.PlanChangeRequest;
import ai.multica.server.billing.BillingSupport.SeatPurchasePreviewRequest;
import ai.multica.server.billing.BillingSupport.SeatPurchaseRequest;
import ai.multica.server.cloud.CloudClient;
import ai.multica.server.cloud.CloudClientException;
import ai.multica.server.cloud.CloudRequest;
import ai.multica.server.cloud.CloudResponse;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.GateName;
import ai.multica.server.config.PublicFeatureFlags;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/**
 * Service backing all 8 account-level {@code /api/cloud-billing/*} routes and 12 workspace
 * {@code /api/cloud-subscriptions/*} routes by proxying validated payloads to Multica Cloud.
 */
@Service
public class CloudBillingService {
    private final CloudClient cloudClient;
    private final EntitlementClient entitlements;
    private final JdbcClient jdbc;
    private final Environment env;
    private final ObjectMapper json;

    public CloudBillingService(
            CloudClient cloudClient,
            EntitlementClient entitlements,
            JdbcClient jdbc,
            Environment env,
            ObjectMapper json) {
        this.cloudClient = cloudClient;
        this.entitlements = entitlements;
        this.jdbc = jdbc;
        this.env = env;
        this.json = json;
    }

    // --- 3.1 Account-Level Owner-Credit Billing (8 Routes) ---

    ResponseEntity<?> getBalance(HttpServletRequest request, UUID userId) {
        return proxyAccountGet(request, userId, "/api/v1/billing/balance", false);
    }

    ResponseEntity<?> listTransactions(HttpServletRequest request, UUID userId) {
        return proxyAccountGet(request, userId, "/api/v1/billing/transactions", true);
    }

    ResponseEntity<?> listBatches(HttpServletRequest request, UUID userId) {
        return proxyAccountGet(request, userId, "/api/v1/billing/batches", true);
    }

    ResponseEntity<?> listTopups(HttpServletRequest request, UUID userId) {
        return proxyAccountGet(request, userId, "/api/v1/billing/topups", true);
    }

    ResponseEntity<?> listPriceTiers(HttpServletRequest request, UUID userId) {
        return proxyAccountGet(request, userId, "/api/v1/billing/price-tiers", false);
    }

    ResponseEntity<?> createCheckoutSession(HttpServletRequest request, UUID userId) {
        if (!cloudClient.enabled()) {
            return CloudClient.notConfiguredResponse();
        }
        byte[] body = BillingSupport.readCloudJsonBody(request);
        CloudRequest cloudReq = CloudRequest.builder("POST", "/api/v1/billing/checkout-sessions")
                .body(body)
                .userId(userId.toString())
                .requestId(CloudClient.resolveRequestId(request))
                .op("billing")
                .build();
        return cloudClient.proxy(cloudReq);
    }

    ResponseEntity<?> getCheckoutSession(HttpServletRequest request, UUID userId, String sessionId) {
        if (sessionId == null || sessionId.isEmpty()) {
            throw new BillingApiException(400, "session_id is required");
        }
        if (!BillingSupport.isValidStripeSessionId(sessionId)) {
            throw new BillingApiException(400, "invalid session_id");
        }
        if (!cloudClient.enabled()) {
            return CloudClient.notConfiguredResponse();
        }
        return proxyAccountGet(request, userId, "/api/v1/billing/checkout-sessions/" + sessionId, false);
    }

    ResponseEntity<?> createPortalSession(HttpServletRequest request, UUID userId) {
        if (!cloudClient.enabled()) {
            return CloudClient.notConfiguredResponse();
        }
        CloudRequest cloudReq = CloudRequest.builder("POST", "/api/v1/billing/portal-sessions")
                .userId(userId.toString())
                .requestId(CloudClient.resolveRequestId(request))
                .op("billing")
                .build();
        return cloudClient.proxy(cloudReq);
    }

    // --- 3.2 Workspace Subscriptions (12 Routes) ---

    private void requireSubscriptionsEnabled() {
        try {
            if (PublicFeatureFlags.billingWorkspaceSubscriptions(env)) {
                return;
            }
        } catch (IOException | IllegalArgumentException ignored) {
            // Invalid rules must not enable billing.
        }
        throw new BillingApiException(
                403, "workspace_subscriptions_disabled", "workspace subscriptions are not enabled");
    }

    static void requireOwnerOrAdmin(ReadContext ctx) {
        if (!"owner".equals(ctx.role()) && !"admin".equals(ctx.role())) {
            throw new BillingApiException(403, "insufficient permissions");
        }
    }

    ResponseEntity<?> getSummary(HttpServletRequest request, ReadContext ctx) {
        requireSubscriptionsEnabled();
        return proxySubscription(
                request,
                ctx,
                "GET",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/summary",
                null,
                null);
    }

    ResponseEntity<?> getPrices(HttpServletRequest request, ReadContext ctx) {
        requireSubscriptionsEnabled();
        return proxySubscription(
                request,
                ctx,
                "GET",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/prices",
                null,
                null);
    }

    ResponseEntity<?> createSubscriptionCheckout(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        CheckoutRequest in = BillingSupport.decodeCloudJsonBody(request, CheckoutRequest.class);
        if (!BillingSupport.isPaidPlan(in.plan())) {
            throw new BillingApiException(400, "plan must be pro or business");
        }
        if (!"month".equals(in.interval()) && !"year".equals(in.interval())) {
            throw new BillingApiException(400, "interval must be month or year");
        }
        if (in.additionalSeats() < 0 || in.additionalSeats() > BillingSupport.MAX_CHECKOUT_ADDITIONAL_SEATS) {
            throw new BillingApiException(
                    400,
                    "additional_seats must be between 0 and " + BillingSupport.MAX_CHECKOUT_ADDITIONAL_SEATS);
        }
        String idempotencyKey = BillingSupport.requireIdempotencyKey(
                request,
                in.idempotencyKey(),
                BillingSupport.MAX_SUBSCRIPTION_IDEMPOTENCY_KEY_BYTES,
                "idempotency key must be at most 255 bytes");

        String customerEmail = resolvePayerEmail(ctx.userId());

        Map<String, Object> upstreamPayload = new LinkedHashMap<>(6);
        upstreamPayload.put("workspace_id", ctx.workspaceId().toString());
        upstreamPayload.put("plan", in.plan());
        upstreamPayload.put("interval", in.interval());
        upstreamPayload.put("idempotency_key", idempotencyKey);
        upstreamPayload.put("customer_email", customerEmail);
        if (in.additionalSeats() > 0) {
            upstreamPayload.put("additional_seats", in.additionalSeats());
        }

        byte[] upstreamBody = serializeJson(upstreamPayload, "failed to build subscription request");
        String headerIdempotency = trimHeader(request, BillingSupport.IDEMPOTENCY_KEY_HEADER);
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/checkout-sessions",
                upstreamBody,
                headerIdempotency);
    }

    ResponseEntity<?> previewSeatPurchase(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        SeatPurchasePreviewRequest in =
                BillingSupport.decodeCloudJsonBody(request, SeatPurchasePreviewRequest.class);
        if (in.additionalSeats() < 1) {
            throw new BillingApiException(400, "additional_seats must be positive");
        }
        byte[] upstreamBody = serializeJson(
                Map.of("additional_seats", in.additionalSeats()),
                "failed to build seat purchase preview");
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/seats/purchase-preview",
                upstreamBody,
                null);
    }

    ResponseEntity<?> purchaseSeats(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        SeatPurchaseRequest in = BillingSupport.decodeCloudJsonBody(request, SeatPurchaseRequest.class);
        if (in.additionalSeats() < 1
                || in.expectedCurrentSeats() < 1
                || in.expectedPurchaseVersion() < 1
                || in.acceptedProrationAmount() < 0
                || !BillingSupport.isAsciiCurrency(in.currency())) {
            throw new BillingApiException(400, "invalid seat purchase confirmation");
        }
        String key = BillingSupport.requireIdempotencyKey(
                request,
                in.idempotencyKey(),
                BillingSupport.MAX_SEAT_PURCHASE_IDEMPOTENCY_KEY_BYTES,
                "seat purchase idempotency key must be at most 200 bytes");

        Map<String, Object> upstreamPayload = new LinkedHashMap<>(6);
        upstreamPayload.put("additional_seats", in.additionalSeats());
        upstreamPayload.put("expected_current_seats", in.expectedCurrentSeats());
        upstreamPayload.put("expected_purchase_version", in.expectedPurchaseVersion());
        upstreamPayload.put("accepted_proration_amount", in.acceptedProrationAmount());
        upstreamPayload.put("currency", in.currency().toLowerCase(Locale.ROOT));
        upstreamPayload.put("idempotency_key", key);

        byte[] upstreamBody = serializeJson(upstreamPayload, "failed to build seat purchase request");
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/seats/purchases",
                upstreamBody,
                key);
    }

    ResponseEntity<?> reconcileSeats(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/seats/reconcile",
                null,
                null);
    }

    ResponseEntity<?> previewPlanChange(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        PlanChangePreviewRequest in =
                BillingSupport.decodeCloudJsonBody(request, PlanChangePreviewRequest.class);
        if (!BillingSupport.isPaidPlan(in.plan())) {
            throw new BillingApiException(400, "plan must be pro or business");
        }
        byte[] upstreamBody = serializeJson(Map.of("plan", in.plan()), "failed to build plan change preview");
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/plan-changes/preview",
                upstreamBody,
                null);
    }

    ResponseEntity<?> changePlan(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        PlanChangeRequest in = BillingSupport.decodeCloudJsonBody(request, PlanChangeRequest.class);
        OffsetDateTime quotedAt = BillingSupport.parseRequiredQuotedAt(in.quotedAt());
        if (!BillingSupport.isPaidPlan(in.plan())
                || in.expectedSubscriptionVersion() < 1
                || quotedAt == null
                || !BillingSupport.isAsciiCurrency(in.currency())) {
            throw new BillingApiException(400, "invalid plan change confirmation");
        }
        String key = BillingSupport.requireIdempotencyKey(
                request,
                in.idempotencyKey(),
                BillingSupport.MAX_PLAN_CHANGE_IDEMPOTENCY_KEY_BYTES,
                "plan change idempotency key must be at most 200 bytes");

        Map<String, Object> upstreamPayload = new LinkedHashMap<>(6);
        upstreamPayload.put("plan", in.plan());
        upstreamPayload.put("expected_subscription_version", in.expectedSubscriptionVersion());
        upstreamPayload.put("quoted_at", DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(quotedAt));
        upstreamPayload.put("accepted_proration_amount", in.acceptedProrationAmount());
        upstreamPayload.put("currency", in.currency().toLowerCase(Locale.ROOT));
        upstreamPayload.put("idempotency_key", key);

        byte[] upstreamBody = serializeJson(upstreamPayload, "failed to build plan change request");
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/plan-changes",
                upstreamBody,
                key);
    }

    ResponseEntity<?> createSubscriptionPortal(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        String key = BillingSupport.requireIdempotencyKey(
                request,
                "",
                BillingSupport.MAX_SUBSCRIPTION_IDEMPOTENCY_KEY_BYTES,
                "idempotency key must be at most 255 bytes");
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/portal-sessions",
                null,
                key);
    }

    ResponseEntity<?> startTrial(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/trial",
                null,
                null);
    }

    ResponseEntity<?> createAutopilotAddonCheckout(HttpServletRequest request, ReadContext ctx) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        AutopilotAddonCheckoutRequest in =
                BillingSupport.decodeCloudJsonBody(request, AutopilotAddonCheckoutRequest.class);
        if (in.packs() < 1
                || in.packs() > BillingSupport.MAX_AUTOPILOT_ADDON_PACKS
                || in.expectedUnitAmount() < 1
                || !BillingSupport.isAsciiCurrency(in.currency())) {
            throw new BillingApiException(400, "invalid autopilot add-on purchase");
        }
        String key = BillingSupport.requireIdempotencyKey(
                request,
                in.idempotencyKey(),
                BillingSupport.MAX_AUTOPILOT_ADDON_IDEMPOTENCY_KEY_BYTES,
                "autopilot add-on idempotency key must be at most 200 bytes");

        Map<String, Object> upstreamPayload = new LinkedHashMap<>(4);
        upstreamPayload.put("packs", in.packs());
        upstreamPayload.put("expected_unit_amount", in.expectedUnitAmount());
        upstreamPayload.put("currency", in.currency().toLowerCase(Locale.ROOT));
        upstreamPayload.put("idempotency_key", key);

        byte[] upstreamBody = serializeJson(upstreamPayload, "failed to build autopilot add-on purchase");
        return proxySubscription(
                request,
                ctx,
                "POST",
                "/api/v1/subscriptions/" + ctx.workspaceId() + "/autopilot-addon/checkout-sessions",
                upstreamBody,
                key);
    }

    ResponseEntity<?> getAutopilotAddonCheckout(
            HttpServletRequest request, ReadContext ctx, String sessionId) {
        requireOwnerOrAdmin(ctx);
        requireSubscriptionsEnabled();

        if (!BillingSupport.isValidStripeSessionId(sessionId)) {
            throw new BillingApiException(400, "invalid session_id");
        }
        if (!cloudClient.enabled()) {
            return CloudClient.notConfiguredResponse();
        }
        CloudRequest cloudReq = CloudRequest.builder(
                        "GET",
                        "/api/v1/subscriptions/" + ctx.workspaceId() + "/autopilot-addon/checkout-sessions/" + sessionId)
                .userId(ctx.userId().toString())
                .requestId(CloudClient.resolveRequestId(request))
                .op("billing")
                .build();
        try {
            CloudResponse resp = cloudClient.request(cloudReq);
            if (resp.statusCode() == 200) {
                maybeRefreshAutopilotGate(ctx.workspaceId(), resp.body());
            }
            return cloudClient.relayUserResponse(resp);
        } catch (CloudClientException e) {
            return cloudClient.mapProxyError(e);
        }
    }

    private void maybeRefreshAutopilotGate(UUID workspaceId, byte[] body) {
        if (body == null || body.length == 0 || entitlements == null) {
            return;
        }
        try {
            JsonNode parsed = json.readTree(body);
            if (parsed != null && parsed.isObject() && "paid".equals(parsed.path("status").asText(""))) {
                CompletableFuture<Void> refresh = new CompletableFuture<>();
                Thread.ofVirtual().name("autopilot-addon-gate-refresh").start(() -> {
                    try {
                        entitlements.refreshGateNow(workspaceId, GateName.AUTOPILOT_RUNS);
                    } finally {
                        refresh.complete(null);
                    }
                });
                refresh.get(5, TimeUnit.SECONDS);
            }
        } catch (Exception ignored) {
            // Best-effort cache refresh; returning Cloud's 200 session response takes priority.
        }
    }

    private ResponseEntity<?> proxyAccountGet(
            HttpServletRequest request, UUID userId, String path, boolean forwardQuery) {
        if (!cloudClient.enabled()) {
            return CloudClient.notConfiguredResponse();
        }
        CloudRequest.Builder builder = CloudRequest.builder("GET", path)
                .userId(userId.toString())
                .requestId(CloudClient.resolveRequestId(request))
                .op("billing");
        if (forwardQuery) {
            String rawQuery = request.getQueryString();
            if (rawQuery != null && !rawQuery.isEmpty()) {
                builder.rawQuery(rawQuery);
            }
        }
        return cloudClient.proxy(builder.build());
    }

    private ResponseEntity<?> proxySubscription(
            HttpServletRequest request,
            ReadContext ctx,
            String method,
            String path,
            byte[] body,
            String idempotencyHeader) {
        if (!cloudClient.enabled()) {
            return CloudClient.notConfiguredResponse();
        }
        CloudRequest.Builder builder = CloudRequest.builder(method, path)
                .body(body)
                .userId(ctx.userId().toString())
                .requestId(CloudClient.resolveRequestId(request))
                .op("billing");
        if (idempotencyHeader != null && !idempotencyHeader.isEmpty()) {
            builder.header(BillingSupport.IDEMPOTENCY_KEY_HEADER, idempotencyHeader);
        }
        return cloudClient.proxy(builder.build());
    }

    private String resolvePayerEmail(UUID userId) {
        String email;
        try {
            email = jdbc.sql("SELECT email FROM \"user\" WHERE id = :id")
                    .param("id", userId)
                    .query(String.class)
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            throw new BillingApiException(500, "failed to resolve checkout payer");
        }
        if (email == null) {
            throw new BillingApiException(500, "failed to resolve checkout payer");
        }
        String trimmed = email.strip();
        if (trimmed.isEmpty()) {
            throw new BillingApiException(500, "checkout payer email is unavailable");
        }
        return trimmed;
    }

    private byte[] serializeJson(Object payload, String failureMessage) {
        try {
            return json.writeValueAsBytes(payload);
        } catch (JsonProcessingException e) {
            throw new BillingApiException(500, failureMessage);
        }
    }

    private static String trimHeader(HttpServletRequest request, String name) {
        if (request == null) {
            return "";
        }
        String raw = request.getHeader(name);
        return raw == null ? "" : raw.strip();
    }
}
