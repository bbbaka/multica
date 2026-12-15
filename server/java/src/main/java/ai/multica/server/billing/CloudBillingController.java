package ai.multica.server.billing;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.billing.BillingSupport.BillingApiException;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller exposing all 20 Cloud Billing &amp; Workspace Subscription proxy routes:
 * 8 account-level {@code /api/cloud-billing/*} endpoints and 12 workspace-scoped
 * {@code /api/cloud-subscriptions/*} endpoints.
 */
@RestController
class CloudBillingController {
    private static final String WORKSPACE_OP = "cloud-subscriptions";

    private final WorkspaceAccess workspaceAccess;
    private final CloudBillingService service;

    CloudBillingController(WorkspaceAccess workspaceAccess, CloudBillingService service) {
        this.workspaceAccess = workspaceAccess;
        this.service = service;
    }

    // --- 3.1 Account-Level Owner-Credit Billing (8 Routes) ---

    @GetMapping("/api/cloud-billing/balance")
    ResponseEntity<?> getBalance(HttpServletRequest request) {
        UUID userId = requireHumanAccountUser(request);
        return service.getBalance(request, userId);
    }

    @GetMapping("/api/cloud-billing/transactions")
    ResponseEntity<?> listTransactions(HttpServletRequest request) {
        UUID userId = requireHumanAccountUser(request);
        return service.listTransactions(request, userId);
    }

    @GetMapping("/api/cloud-billing/batches")
    ResponseEntity<?> listBatches(HttpServletRequest request) {
        UUID userId = requireHumanAccountUser(request);
        return service.listBatches(request, userId);
    }

    @GetMapping("/api/cloud-billing/topups")
    ResponseEntity<?> listTopups(HttpServletRequest request) {
        UUID userId = requireHumanAccountUser(request);
        return service.listTopups(request, userId);
    }

    @GetMapping("/api/cloud-billing/price-tiers")
    ResponseEntity<?> listPriceTiers(HttpServletRequest request) {
        UUID userId = requireHumanAccountUser(request);
        return service.listPriceTiers(request, userId);
    }

    @PostMapping("/api/cloud-billing/checkout-sessions")
    ResponseEntity<?> createCheckoutSession(HttpServletRequest request) {
        UUID userId = requireHumanAccountUser(request);
        return service.createCheckoutSession(request, userId);
    }

    @GetMapping("/api/cloud-billing/checkout-sessions/{sessionId}")
    ResponseEntity<?> getCheckoutSession(HttpServletRequest request, @PathVariable String sessionId) {
        UUID userId = requireHumanAccountUser(request);
        return service.getCheckoutSession(request, userId, sessionId);
    }

    @PostMapping("/api/cloud-billing/portal-sessions")
    ResponseEntity<?> createPortalSession(HttpServletRequest request) {
        UUID userId = requireHumanAccountUser(request);
        return service.createPortalSession(request, userId);
    }

    // --- 3.2 Workspace Subscriptions (12 Routes) ---

    @GetMapping("/api/cloud-subscriptions/summary")
    ResponseEntity<?> getSummary(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.getSummary(request, ctx));
    }

    @GetMapping("/api/cloud-subscriptions/prices")
    ResponseEntity<?> getPrices(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.getPrices(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/checkout-sessions")
    ResponseEntity<?> createSubscriptionCheckout(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.createSubscriptionCheckout(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/seats/purchase-preview")
    ResponseEntity<?> previewSeatPurchase(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.previewSeatPurchase(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/seats/purchases")
    ResponseEntity<?> purchaseSeats(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.purchaseSeats(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/seats/reconcile")
    ResponseEntity<?> reconcileSeats(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.reconcileSeats(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/plan-changes/preview")
    ResponseEntity<?> previewPlanChange(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.previewPlanChange(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/plan-changes")
    ResponseEntity<?> changePlan(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.changePlan(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/portal-sessions")
    ResponseEntity<?> createSubscriptionPortal(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.createSubscriptionPortal(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/trial")
    ResponseEntity<?> startTrial(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.startTrial(request, ctx));
    }

    @PostMapping("/api/cloud-subscriptions/autopilot-addon/checkout-sessions")
    ResponseEntity<?> createAutopilotAddonCheckout(HttpServletRequest request) {
        return withWorkspace(request, ctx -> service.createAutopilotAddonCheckout(request, ctx));
    }

    @GetMapping("/api/cloud-subscriptions/autopilot-addon/checkout-sessions/{sessionId}")
    ResponseEntity<?> getAutopilotAddonCheckout(
            HttpServletRequest request, @PathVariable String sessionId) {
        return withWorkspace(request, ctx -> service.getAutopilotAddonCheckout(request, ctx, sessionId));
    }

    @ExceptionHandler(BillingApiException.class)
    ResponseEntity<Map<String, String>> handleBillingApiException(BillingApiException ex) {
        return ex.toResponse();
    }

    private static UUID requireHumanAccountUser(HttpServletRequest request) {
        BillingSupport.requireHumanActor(request);
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        if (userId == null) {
            throw new BillingApiException(401, "user not authenticated");
        }
        return userId;
    }

    private ResponseEntity<?> withWorkspace(
            HttpServletRequest request, Function<ReadContext, ResponseEntity<?>> fn) {
        BillingSupport.requireHumanActor(request);
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, WORKSPACE_OP, "", fn);
    }
}
