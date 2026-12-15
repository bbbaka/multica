package ai.multica.server.workspaces;

import ai.multica.server.UuidV7;
import ai.multica.server.cloud.CloudClient;
import ai.multica.server.cloud.CloudClientException;
import ai.multica.server.cloud.CloudRequest;
import ai.multica.server.cloud.CloudResponse;
import ai.multica.server.cloud.EntitlementAction;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.FeatureDecision;
import ai.multica.server.cloud.FeatureName;
import ai.multica.server.cloud.GateDecision;
import ai.multica.server.cloud.GateName;
import ai.multica.server.cloud.PaidFeatureCheck;
import ai.multica.server.cloud.SeatCapacityClient;
import ai.multica.server.cloud.SeatCapacityDecision;
import ai.multica.server.cloud.SeatCapacityException;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Coordinates workspace feature reads, member/guest/storage entitlement limits, over-limit
 * telemetry, Cloud subscription deletion checks, and fail-closed purchased seat capacity intents.
 */
@Service
class WorkspaceEntitlementService {
    private static final Logger LOG = LoggerFactory.getLogger(WorkspaceEntitlementService.class);

    private static final SqlcQueries MEMBER_LIMIT_SQL = SqlcQueries.load("member_limit.sql");
    private static final SqlcQueries OVERAGE_SQL = SqlcQueries.load("entitlement_overage.sql");
    private static final SqlcQueries SEAT_SQL = SqlcQueries.load("seat_capacity.sql");
    private static final SqlcQueries ATTACHMENT_SQL = SqlcQueries.load("attachment.sql");

    private static final String LOCK_MEMBER_ADMISSION = MEMBER_LIMIT_SQL.statement("LockWorkspaceMemberAdmission");
    private static final String COUNT_MEMBER_SLOTS = MEMBER_LIMIT_SQL.statement("CountWorkspaceMemberSlots");
    private static final String RECORD_LIMIT_EXCEEDED = OVERAGE_SQL.statement("RecordEntitlementLimitExceeded");
    private static final String SUM_WORKSPACE_ATTACHMENT_BYTES =
            ATTACHMENT_SQL.statement("SumWorkspaceAttachmentBytes", "workspace_id");

    private static final String UPSERT_SEAT_INTENT = SEAT_SQL.statement("UpsertSeatCapacityIntent");
    private static final String ENQUEUE_SEAT_RELEASE = SEAT_SQL.statement("EnqueueSeatCapacityRelease");
    private static final String CREATE_OR_REACTIVATE_SHARE_JOIN_INTENT =
            SEAT_SQL.statement("CreateOrReactivateShareJoinCapacityIntent");
    private static final String GET_SEAT_INTENT = SEAT_SQL.statement("GetSeatCapacityIntent", "operation_token");
    private static final String MARK_SEAT_DELIVERED =
            SEAT_SQL.statement("MarkSeatCapacityIntentDelivered", "operation_token", "action");
    private static final String MARK_SEAT_FAILED = SEAT_SQL.statement("MarkSeatCapacityIntentFailed");
    private static final String TRANSITION_SEAT_INTENT = SEAT_SQL.statement("TransitionSeatCapacityIntent");
    private static final String DELETE_SEAT_INTENT_FOR_ACTION =
            SEAT_SQL.statement("DeleteSeatCapacityIntentForAction", "operation_token", "action");

    private static final String MEMBER_LIMIT_REACHED_MSG =
            "This workspace has reached its plan's member limit. Upgrade the plan to add more members.";
    private static final String GUEST_LIMIT_REACHED_MSG =
            "This workspace has reached its plan's guest limit. Add seats or upgrade the plan to add more guests.";

    private static final List<FeatureName> ALL_FEATURES = List.of(FeatureName.values());

    private static final Set<String> LIVE_SUBSCRIPTION_STATUSES =
            Set.of("active", "trialing", "past_due", "unpaid", "paused", "incomplete");

    record WorkspaceFeaturesResponse(Map<String, String> features, Map<String, Integer> limits) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record MemberLimitResponse(String action, Long limit, Long members, Long pendingInvitations) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record GuestLimitResponse(String action, Long limit, Long guests, Long pendingInvitations) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record StorageUsageResponse(String action, Long usedBytes, Long limitBytes, Boolean reached) {}

    record MemberSlots(long members, long pendingInvitations, long guests, long pendingGuestInvitations) {}

    record OverLimitAttempt(
            UUID workspaceId,
            GateName gate,
            EntitlementAction action,
            OffsetDateTime periodStart,
            OffsetDateTime periodEnd,
            long limitValue,
            long attemptedUsage) {}

    final class MemberLimitCheck {
        private final UUID workspaceId;
        private final GateName gate;
        private final boolean reserved;
        private GateDecision decision;

        MemberLimitCheck(UUID workspaceId, GateName gate, boolean reserved, GateDecision decision) {
            this.workspaceId = workspaceId;
            this.gate = gate;
            this.reserved = reserved;
            this.decision = decision;
        }

        boolean active() {
            return (decision.action() == EntitlementAction.OBSERVE || decision.action() == EntitlementAction.ENFORCE)
                    && decision.limit() != null;
        }

        long limitValue() {
            return decision.limit();
        }

        long attempted(MemberSlots slots) {
            long current = gate == GateName.GUEST_COUNT ? slots.guests() : slots.members();
            long pending = gate == GateName.GUEST_COUNT
                    ? slots.pendingGuestInvitations()
                    : slots.pendingInvitations();
            return reserved ? current + 1L : current + pending + 1L;
        }

        boolean exceeds(MemberSlots slots) {
            return attempted(slots) > limitValue();
        }

        void lockInTx() {
            if (!active()) {
                return;
            }
            jdbc.sql(LOCK_MEMBER_ADMISSION)
                    .param("workspace_id", workspaceId)
                    .query((rs, row) -> true)
                    .optional();
        }

        OverLimitAttempt admitInTx() {
            if (!active()) {
                return null;
            }
            MemberSlots slots = countSlots(workspaceId);
            if (!exceeds(slots)) {
                return null;
            }
            OverLimitAttempt attempt = buildAttempt(slots);
            if (decision.action() == EntitlementAction.ENFORCE) {
                recordOverLimitAsync(attempt);
                throw reachedFailure(gate);
            }
            return attempt;
        }

        OverLimitAttempt buildAttempt(MemberSlots slots) {
            ZonedDateTime nowUtc = ZonedDateTime.now(ZoneOffset.UTC);
            ZonedDateTime start = nowUtc.withDayOfMonth(1).toLocalDate().atStartOfDay(ZoneOffset.UTC);
            ZonedDateTime end = start.plusMonths(1);
            return new OverLimitAttempt(
                    workspaceId,
                    gate,
                    decision.action(),
                    start.toOffsetDateTime(),
                    end.toOffsetDateTime(),
                    limitValue(),
                    attempted(slots));
        }
    }

    private final JdbcClient jdbc;
    private final TransactionTemplate newTx;
    private final TransactionTemplate shortQueryTx;
    private final EntitlementClient entitlements;
    private final SeatCapacityClient seatCapacity;
    private final CloudClient cloudClient;
    private final FeatureFlagHelper featureFlags;
    private final ObjectMapper json;
    private final ConcurrentHashMap<UUID, ReentrantLock> seatLocks = new ConcurrentHashMap<>();

    WorkspaceEntitlementService(
            JdbcClient jdbc,
            PlatformTransactionManager txManager,
            EntitlementClient entitlements,
            SeatCapacityClient seatCapacity,
            CloudClient cloudClient,
            FeatureFlagHelper featureFlags,
            ObjectMapper json) {
        this.jdbc = jdbc;
        this.entitlements = entitlements;
        this.seatCapacity = seatCapacity;
        this.cloudClient = cloudClient;
        this.featureFlags = featureFlags;
        this.json = json;

        TransactionTemplate independent = new TransactionTemplate(txManager);
        independent.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.newTx = independent;

        TransactionTemplate shortTx = new TransactionTemplate(txManager);
        shortTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        shortTx.setReadOnly(true);
        this.shortQueryTx = shortTx;
    }

    static boolean roleTakesMemberSlot(String role) {
        return !"guest".equals(role);
    }

    boolean seatCapacityEnabled() {
        return seatCapacity != null && seatCapacity.enabled();
    }

    // =========================================================================
    // 1. Entitlement Read Routes (/features, /member-limit, /guest-limit, /storage-usage)
    // =========================================================================

    WorkspaceFeaturesResponse getFeatures(UUID workspaceId) {
        Map<String, String> features = new LinkedHashMap<>();
        for (FeatureName feature : ALL_FEATURES) {
            FeatureDecision decision = entitlements.feature(workspaceId, feature);
            features.put(feature.wireValue(), decision.restricted() ? "locked" : "available");
        }
        GateDecision historyGate = entitlements.gate(workspaceId, GateName.DASHBOARD_HISTORY_DAYS);
        Integer historyDays = null;
        if (historyGate.enforced() && historyGate.limit() != null && historyGate.limit() >= 1L) {
            historyDays = (int) Math.min(EntitlementClient.MAX_DASHBOARD_HISTORY_DAYS, historyGate.limit());
        }
        Map<String, Integer> limits = new LinkedHashMap<>();
        limits.put("dashboard_history_days", historyDays);
        return new WorkspaceFeaturesResponse(features, limits);
    }

    MemberLimitResponse getMemberLimit(UUID workspaceId) {
        GateDecision decision = entitlements.gate(workspaceId, GateName.MEMBERS);
        MemberLimitCheck check = new MemberLimitCheck(workspaceId, GateName.MEMBERS, false, decision);
        if (!check.active()) {
            return new MemberLimitResponse("off", null, null, null);
        }
        MemberSlots slots = countSlots(workspaceId);
        if (decision.enforced() && check.exceeds(slots)) {
            decision = entitlements.refreshGate(workspaceId, GateName.MEMBERS);
            check = new MemberLimitCheck(workspaceId, GateName.MEMBERS, false, decision);
            if (!check.active()) {
                return new MemberLimitResponse("off", null, null, null);
            }
        }
        return new MemberLimitResponse(
                decision.action().wireValue(),
                check.limitValue(),
                slots.members(),
                slots.pendingInvitations());
    }

    GuestLimitResponse getGuestLimit(UUID workspaceId) {
        GateDecision decision = entitlements.gate(workspaceId, GateName.GUEST_COUNT);
        MemberLimitCheck check = new MemberLimitCheck(workspaceId, GateName.GUEST_COUNT, false, decision);
        if (!check.active()) {
            return new GuestLimitResponse("off", null, null, null);
        }
        MemberSlots slots = countSlots(workspaceId);
        if (decision.enforced() && check.exceeds(slots)) {
            decision = entitlements.refreshGate(workspaceId, GateName.GUEST_COUNT);
            check = new MemberLimitCheck(workspaceId, GateName.GUEST_COUNT, false, decision);
            if (!check.active()) {
                return new GuestLimitResponse("off", null, null, null);
            }
        }
        return new GuestLimitResponse(
                decision.action().wireValue(),
                check.limitValue(),
                slots.guests(),
                slots.pendingGuestInvitations());
    }

    StorageUsageResponse getStorageUsage(UUID workspaceId) {
        GateDecision decision = entitlements.gate(workspaceId, GateName.STORAGE_BYTES);
        if ((decision.action() != EntitlementAction.OBSERVE && decision.action() != EntitlementAction.ENFORCE)
                || decision.limit() == null) {
            return new StorageUsageResponse("off", null, null, null);
        }
        Long usedBytes = null;
        try {
            usedBytes = shortQueryTx.execute(status -> {
                jdbc.sql("SET LOCAL statement_timeout = '300ms'").update();
                return jdbc.sql(SUM_WORKSPACE_ATTACHMENT_BYTES)
                        .param("workspace_id", workspaceId)
                        .query(Long.class)
                        .single();
            });
        } catch (DataAccessException e) {
            LOG.warn("Timed out or failed reading workspace attachment storage sum for {}", workspaceId);
        }
        if (usedBytes != null && decision.enforced() && usedBytes >= decision.limit()) {
            decision = entitlements.refreshGate(workspaceId, GateName.STORAGE_BYTES);
            if ((decision.action() != EntitlementAction.OBSERVE && decision.action() != EntitlementAction.ENFORCE)
                    || decision.limit() == null) {
                return new StorageUsageResponse("off", null, null, null);
            }
        }
        long limitBytes = decision.limit();
        Boolean reached = (usedBytes != null && decision.enforced()) ? (usedBytes >= limitBytes) : null;
        return new StorageUsageResponse(decision.action().wireValue(), usedBytes, limitBytes, reached);
    }

    // =========================================================================
    // 2. Guest Feature Gate & Member/Guest Slot Checks
    // =========================================================================

    FeatureDecision requireGuestAdditionAllowed(UUID workspaceId, UUID actorUserId, String operation) {
        if (cloudClient.enabled() && !featureFlags.billingWorkspaceSubscriptionsEnabled(actorUserId, workspaceId)) {
            throw HttpFailure.coded(
                    403,
                    "Workspace guests are not available on this workspace yet.",
                    "workspace_guests_disabled");
        }
        PaidFeatureCheck check = entitlements.checkPaidFeature(workspaceId, FeatureName.GUESTS, operation);
        if (check.rejected()) {
            throw new HttpFailure(check.rejectionResponse());
        }
        return check.decision();
    }

    void recordGuestFeatureObservedPostCommit(UUID workspaceId, String operation, FeatureDecision decision) {
        if (decision != null && decision.action() == EntitlementAction.OBSERVE) {
            entitlements.recordFeatureAttempt(workspaceId, FeatureName.GUESTS, operation, decision);
        }
    }

    MemberLimitCheck checkMemberLimit(UUID workspaceId, String role, boolean reserved) {
        GateName gate = roleTakesMemberSlot(role) ? GateName.MEMBERS : GateName.GUEST_COUNT;
        GateDecision decision = entitlements.gate(workspaceId, gate);
        MemberLimitCheck check = new MemberLimitCheck(workspaceId, gate, reserved, decision);
        if (!check.active() || !decision.enforced()) {
            return check;
        }
        MemberSlots slots = countSlots(workspaceId);
        if (!check.exceeds(slots)) {
            return check;
        }
        GateDecision refreshed = entitlements.refreshGate(workspaceId, gate);
        MemberLimitCheck refreshedCheck = new MemberLimitCheck(workspaceId, gate, reserved, refreshed);
        if (!refreshedCheck.active() || !refreshed.enforced() || !refreshedCheck.exceeds(slots)) {
            return refreshedCheck;
        }
        recordOverLimitAsync(refreshedCheck.buildAttempt(slots));
        throw reachedFailure(gate);
    }

    void recordOverLimitAsync(OverLimitAttempt attempt) {
        if (attempt == null) {
            return;
        }
        if (attempt.action() != EntitlementAction.OBSERVE && attempt.action() != EntitlementAction.ENFORCE) {
            return;
        }
        Thread.ofVirtual().name("entitlement-overage").start(() -> {
            try {
                newTx.executeWithoutResult(status -> jdbc.sql(RECORD_LIMIT_EXCEEDED)
                        .param("workspace_id", attempt.workspaceId())
                        .param("gate", attempt.gate().wireValue())
                        .param("period_start", attempt.periodStart(), Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("period_end", attempt.periodEnd(), Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("limit_value", attempt.limitValue())
                        .param("attempted_usage", attempt.attemptedUsage())
                        .param("observed", attempt.action() == EntitlementAction.OBSERVE)
                        .query((rs, row) -> true)
                        .optional());
            } catch (Exception e) {
                LOG.warn("Failed to record entitlement over-limit attempt for {}", attempt.workspaceId());
            }
        });
    }

    private MemberSlots countSlots(UUID workspaceId) {
        return jdbc.sql(COUNT_MEMBER_SLOTS)
                .param("workspace_id", workspaceId)
                .query((rs, row) -> new MemberSlots(
                        rs.getLong("members"),
                        rs.getLong("pending_invitations"),
                        rs.getLong("guests"),
                        rs.getLong("pending_guest_invitations")))
                .single();
    }

    private static HttpFailure reachedFailure(GateName gate) {
        if (gate == GateName.GUEST_COUNT) {
            return HttpFailure.coded(403, GUEST_LIMIT_REACHED_MSG, "guest_limit_reached");
        }
        return HttpFailure.coded(403, MEMBER_LIMIT_REACHED_MSG, "member_limit_reached");
    }

    enum SubscriptionDeleteCheck {
        ALLOWED,
        BLOCKED_ACTIVE,
        CHECK_FAILED
    }

    // =========================================================================
    // 3. Cloud Live Subscription Check (for DELETE /api/workspaces/{id} & Account Deletion)
    // =========================================================================

    SubscriptionDeleteCheck checkWorkspaceSubscriptionForDelete(UUID workspaceId, UUID userId, String requestId) {
        if (!cloudClient.enabled() || !featureFlags.billingWorkspaceSubscriptionsEnabled(userId, workspaceId)) {
            return SubscriptionDeleteCheck.ALLOWED;
        }
        CloudResponse resp;
        try {
            resp = cloudClient.request(CloudRequest.builder("GET", "/api/v1/subscriptions/" + workspaceId + "/summary")
                    .op("billing")
                    .timeout(CloudClient.INTERNAL_TIMEOUT)
                    .maxResponseBodyBytes(CloudClient.INTERNAL_MAX_RESPONSE_BODY_BYTES)
                    .userId(userId == null ? "" : userId.toString())
                    .requestId(requestId == null ? "" : requestId)
                    .build());
        } catch (CloudClientException e) {
            return SubscriptionDeleteCheck.CHECK_FAILED;
        }
        if (resp.statusCode() != 200) {
            return SubscriptionDeleteCheck.CHECK_FAILED;
        }
        JsonNode summary;
        try {
            summary = json.readTree(resp.body());
        } catch (IOException e) {
            return SubscriptionDeleteCheck.CHECK_FAILED;
        }
        if (summary == null || !summary.isObject()) {
            return SubscriptionDeleteCheck.CHECK_FAILED;
        }
        JsonNode cancelAtPeriodEndNode = summary.get("cancel_at_period_end");
        JsonNode actionsNode = summary.get("available_actions");
        JsonNode checkoutNode = actionsNode != null && actionsNode.isObject() ? actionsNode.get("checkout") : null;
        if (cancelAtPeriodEndNode != null
                && cancelAtPeriodEndNode.isBoolean()
                && checkoutNode != null
                && checkoutNode.isBoolean()) {
            boolean blocks = !checkoutNode.asBoolean() && !cancelAtPeriodEndNode.asBoolean();
            return blocks ? SubscriptionDeleteCheck.BLOCKED_ACTIVE : SubscriptionDeleteCheck.ALLOWED;
        }
        return SubscriptionDeleteCheck.CHECK_FAILED;
    }

    void ensureNoLiveSubscriptionBeforeWorkspaceDelete(UUID workspaceId, UUID userId, String requestId) {
        SubscriptionDeleteCheck check = checkWorkspaceSubscriptionForDelete(workspaceId, userId, requestId);
        if (check == SubscriptionDeleteCheck.CHECK_FAILED) {
            throw HttpFailure.error(503, "could not check this workspace's subscription, please try again");
        }
        if (check == SubscriptionDeleteCheck.BLOCKED_ACTIVE) {
            throw HttpFailure.coded(
                    409,
                    "cancel this workspace's subscription before deleting the workspace",
                    "workspace_subscription_active");
        }
    }

    // =========================================================================
    // 4. Seat Capacity Protocol & Outbox Coordination
    // =========================================================================

    void reserveInvitationCapacity(UUID workspaceId, UUID invitationId, Instant expiresAt) {
        if (!seatCapacityEnabled()) {
            return;
        }
        ReentrantLock lock = workspaceSeatLock(workspaceId);
        lock.lock();
        try {
            OffsetDateTime leaseUntil = OffsetDateTime.now(ZoneOffset.UTC).plusSeconds(30);
            OffsetDateTime expiresTs = OffsetDateTime.ofInstant(expiresAt, ZoneOffset.UTC);
            newTx.executeWithoutResult(status -> jdbc.sql(UPSERT_SEAT_INTENT)
                    .param("workspace_id", workspaceId)
                    .param("operation_token", invitationId)
                    .param("action", "reserve_invitation")
                    .param("subject_id", invitationId, Types.OTHER)
                    .param("member_id", null, Types.OTHER)
                    .param("invitation_id", invitationId, Types.OTHER)
                    .param("share_link_id", null, Types.OTHER)
                    .param("user_id", null, Types.OTHER)
                    .param("expires_at", expiresTs, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("next_attempt_at", leaseUntil, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, row) -> true)
                    .optional());
            try {
                SeatCapacityDecision decision =
                        seatCapacity.reserveInvitation(workspaceId, invitationId, expiresAt);
                decision.requireReservationAllowed();
                markSeatDelivered(invitationId, "reserve_invitation");
            } catch (SeatCapacityException sce) {
                if (sce.isCapacityFull() || sce.isCapacityOvercommitted()) {
                    deleteSeatIntent(invitationId, "reserve_invitation");
                } else {
                    markSeatFailed(invitationId, "reserve_invitation", sce.getMessage());
                }
                throw new HttpFailure(sce.toResponse());
            } catch (RuntimeException e) {
                markSeatFailed(invitationId, "reserve_invitation", e.getMessage());
                throw new HttpFailure(SeatCapacityException.unavailableResponse());
            }
        } finally {
            lock.unlock();
        }
    }

    void beginInvitationConsume(UUID workspaceId, UUID invitationId, UUID userId, Instant expiresAt) {
        if (!seatCapacityEnabled()) {
            return;
        }
        ReentrantLock lock = workspaceSeatLock(workspaceId);
        lock.lock();
        try {
            OffsetDateTime leaseUntil = OffsetDateTime.now(ZoneOffset.UTC).plusSeconds(30);
            OffsetDateTime expiresTs = expiresAt != null ? OffsetDateTime.ofInstant(expiresAt, ZoneOffset.UTC) : null;
            newTx.executeWithoutResult(status -> jdbc.sql(UPSERT_SEAT_INTENT)
                    .param("workspace_id", workspaceId)
                    .param("operation_token", invitationId)
                    .param("action", "consume_invitation")
                    .param("subject_id", invitationId, Types.OTHER)
                    .param("member_id", null, Types.OTHER)
                    .param("invitation_id", invitationId, Types.OTHER)
                    .param("share_link_id", null, Types.OTHER)
                    .param("user_id", userId, Types.OTHER)
                    .param("expires_at", expiresTs, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("next_attempt_at", leaseUntil, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, row) -> true)
                    .optional());
            try {
                SeatCapacityDecision decision = seatCapacity.consume(workspaceId, invitationId);
                decision.requireAdmissionAllowed();
                markSeatDelivered(invitationId, "consume_invitation");
            } catch (SeatCapacityException sce) {
                if (sce.isCapacityFull() || sce.isCapacityOvercommitted()) {
                    deleteSeatIntent(invitationId, "consume_invitation");
                } else {
                    markSeatFailed(invitationId, "consume_invitation", sce.getMessage());
                }
                throw new HttpFailure(sce.toResponse());
            } catch (RuntimeException e) {
                markSeatFailed(invitationId, "consume_invitation", e.getMessage());
                throw new HttpFailure(SeatCapacityException.unavailableResponse());
            }
        } finally {
            lock.unlock();
        }
    }

    UUID beginShareJoinCapacity(UUID workspaceId, UUID shareLinkId, UUID userId) {
        if (!seatCapacityEnabled()) {
            return null;
        }
        ReentrantLock lock = workspaceSeatLock(workspaceId);
        lock.lock();
        try {
            UUID proposedToken = UuidV7.next();
            OffsetDateTime leaseUntil = OffsetDateTime.now(ZoneOffset.UTC).plusSeconds(30);
            UUID token = newTx.execute(status -> jdbc.sql(CREATE_OR_REACTIVATE_SHARE_JOIN_INTENT)
                    .param("workspace_id", workspaceId)
                    .param("operation_token", proposedToken)
                    .param("share_link_id", shareLinkId)
                    .param("user_id", userId)
                    .param("next_attempt_at", leaseUntil, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, row) -> rs.getObject("operation_token", UUID.class))
                    .optional()
                    .orElse(proposedToken));
            try {
                SeatCapacityDecision decision = seatCapacity.claimShareJoin(workspaceId, token);
                decision.requireAdmissionAllowed();
                markSeatDelivered(token, "claim_share_join");
                return token;
            } catch (SeatCapacityException sce) {
                if (sce.isCapacityFull() || sce.isCapacityOvercommitted()) {
                    deleteSeatIntent(token, "claim_share_join");
                } else {
                    markSeatFailed(token, "claim_share_join", sce.getMessage());
                }
                throw new HttpFailure(sce.toResponse());
            } catch (RuntimeException e) {
                markSeatFailed(token, "claim_share_join", e.getMessage());
                throw new HttpFailure(SeatCapacityException.unavailableResponse());
            }
        } finally {
            lock.unlock();
        }
    }

    UUID beginMemberPromotionSeat(UUID workspaceId, UUID memberId, UUID userId) {
        if (!seatCapacityEnabled()) {
            return null;
        }
        UUID token = UuidV7.next();
        Instant expiresAt = Instant.now().plus(Duration.ofHours(1));
        reserveInvitationCapacity(workspaceId, token, expiresAt);
        try {
            beginInvitationConsume(workspaceId, token, userId, expiresAt);
            return token;
        } catch (RuntimeException e) {
            releaseSeatBestEffort(workspaceId, token, token);
            throw e;
        }
    }

    void transitionSeatIntentToConfirmInTx(UUID operationToken, String currentAction, UUID memberId) {
        if (!seatCapacityEnabled() || operationToken == null) {
            return;
        }
        jdbc.sql(TRANSITION_SEAT_INTENT)
                .param("operation_token", operationToken)
                .param("current_action", currentAction)
                .param("next_action", "confirm")
                .param("member_id", memberId, Types.OTHER)
                .param("next_attempt_at", OffsetDateTime.now(ZoneOffset.UTC).plusSeconds(30), Types.TIMESTAMP_WITH_TIMEZONE)
                .update();
    }

    void enqueueSeatReleaseInTx(UUID workspaceId, UUID operationToken, UUID subjectId) {
        if (!seatCapacityEnabled() || operationToken == null) {
            return;
        }
        jdbc.sql(ENQUEUE_SEAT_RELEASE)
                .param("workspace_id", workspaceId)
                .param("operation_token", operationToken)
                .param("subject_id", subjectId, Types.OTHER)
                .param("next_attempt_at", OffsetDateTime.now(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                .query((rs, row) -> true)
                .optional();
    }

    UUID enqueueMemberSeatReleaseInTx(UUID workspaceId, UUID memberId) {
        if (!seatCapacityEnabled() || memberId == null) {
            return null;
        }
        UUID token = UuidV7.next();
        jdbc.sql(UPSERT_SEAT_INTENT)
                .param("workspace_id", workspaceId)
                .param("operation_token", token)
                .param("action", "release_member")
                .param("subject_id", memberId, Types.OTHER)
                .param("member_id", memberId, Types.OTHER)
                .param("invitation_id", null, Types.OTHER)
                .param("share_link_id", null, Types.OTHER)
                .param("user_id", null, Types.OTHER)
                .param("expires_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("next_attempt_at", OffsetDateTime.now(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                .query((rs, row) -> true)
                .optional();
        return token;
    }

    void confirmSeatBestEffort(UUID workspaceId, UUID operationToken, UUID memberId) {
        if (!seatCapacityEnabled() || operationToken == null || memberId == null) {
            return;
        }
        Thread.ofVirtual().name("seat-confirm").start(() -> {
            try {
                seatCapacity.confirm(workspaceId, operationToken, memberId);
                deleteSeatIntent(operationToken, "confirm");
            } catch (Exception e) {
                markSeatFailed(operationToken, "confirm", e.getMessage());
            }
        });
    }

    void releaseSeatBestEffort(UUID workspaceId, UUID operationToken, UUID subjectId) {
        if (!seatCapacityEnabled() || operationToken == null) {
            return;
        }
        try {
            newTx.executeWithoutResult(status -> enqueueSeatReleaseInTx(workspaceId, operationToken, subjectId));
        } catch (Exception e) {
            LOG.warn("Failed to enqueue seat capacity release for {}", operationToken);
        }
        Thread.ofVirtual().name("seat-release").start(() -> {
            try {
                seatCapacity.release(workspaceId, operationToken);
                deleteSeatIntent(operationToken, "release");
            } catch (Exception e) {
                markSeatFailed(operationToken, "release", e.getMessage());
            }
        });
    }

    void settleMemberReleaseBestEffort(UUID workspaceId, UUID operationToken, UUID memberId) {
        if (!seatCapacityEnabled() || operationToken == null || memberId == null) {
            return;
        }
        Thread.ofVirtual().name("seat-release-member").start(() -> {
            try {
                seatCapacity.releaseMember(workspaceId, memberId);
                deleteSeatIntent(operationToken, "release_member");
            } catch (Exception e) {
                markSeatFailed(operationToken, "release_member", e.getMessage());
            }
        });
    }

    private void markSeatDelivered(UUID token, String action) {
        try {
            newTx.executeWithoutResult(status -> jdbc.sql(MARK_SEAT_DELIVERED)
                    .param("operation_token", token)
                    .param("action", action)
                    .update());
        } catch (Exception e) {
            LOG.warn("Failed to mark seat capacity intent delivered for {}", token);
        }
    }

    private void markSeatFailed(UUID token, String action, String error) {
        try {
            OffsetDateTime retryAt = OffsetDateTime.now(ZoneOffset.UTC).plus(Duration.ofSeconds(10));
            newTx.executeWithoutResult(status -> jdbc.sql(MARK_SEAT_FAILED)
                    .param("operation_token", token)
                    .param("action", action)
                    .param("last_error", error == null ? "seat capacity error" : error)
                    .param("next_attempt_at", retryAt, Types.TIMESTAMP_WITH_TIMEZONE)
                    .update());
        } catch (Exception e) {
            LOG.warn("Failed to mark seat capacity intent failed for {}", token);
        }
    }

    private void deleteSeatIntent(UUID token, String action) {
        try {
            newTx.executeWithoutResult(status -> jdbc.sql(DELETE_SEAT_INTENT_FOR_ACTION)
                    .param("operation_token", token)
                    .param("action", action)
                    .update());
        } catch (Exception e) {
            LOG.warn("Failed to delete seat capacity intent for {}", token);
        }
    }

    private ReentrantLock workspaceSeatLock(UUID workspaceId) {
        return seatLocks.computeIfAbsent(workspaceId, k -> new ReentrantLock());
    }
}
