package ai.multica.server.workspaces;

import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.CloudFrontCookies;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.cloud.CloudClient;
import ai.multica.server.cloud.CloudClientException;
import ai.multica.server.cloud.CloudRequest;
import ai.multica.server.cloud.CloudResponse;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workspaces.AccountDeletionCleanupRunner.DeletionReport;
import ai.multica.server.workspaces.AccountDeletionCleanupRunner.RevokedInvitationInfo;
import ai.multica.server.workspaces.WorkspaceEntitlementService.SubscriptionDeleteCheck;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Self-service account deletion endpoints ({@code GET /api/me/deletion/preflight},
 * {@code POST /api/me/deletion/code}, and {@code POST /api/me/deletion}).
 */
@Service
class AccountDeletionService {
    private static final Logger LOG = LoggerFactory.getLogger(AccountDeletionService.class);
    private static final SecureRandom RANDOM = new SecureRandom();

    static final String SESSION_ONLY_MESSAGE = "account deletion requires a signed-in session";
    private static final String PURPOSE_ACCOUNT_DELETION = "account_deletion";
    private static final String HKDF_INFO = "multica:verification-code-hmac:account-deletion:v1\001";
    private static final Duration CODE_TTL = Duration.ofMinutes(10);
    private static final Duration CODE_COOLDOWN = Duration.ofSeconds(60);
    private static final int LOCKOUT_THRESHOLD = 10;
    private static final double LOCKOUT_SECONDS = Duration.ofMinutes(15).toSeconds();
    private static final int PLAN_ATTEMPTS = 3;

    private static final Pattern DOMAIN_LABEL = Pattern.compile("[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?");
    private static final DateTimeFormatter COOKIE_EXPIRES =
            DateTimeFormatter.ofPattern("EEE, dd MMM uuuu HH:mm:ss 'GMT'", Locale.US).withZone(ZoneOffset.UTC);

    private static final SqlcQueries ACCT_DEL_SQL = SqlcQueries.load("account_deletion.sql");
    private static final SqlcQueries VERIF_SQL = SqlcQueries.load("verification_code.sql");
    private static final SqlcQueries MEMBER_SQL = SqlcQueries.load("member.sql");
    private static final SqlcQueries INV_SQL = SqlcQueries.load("invitation.sql");
    private static final SqlcQueries WS_SQL = SqlcQueries.load("workspace.sql");
    private static final SqlcQueries USER_SQL = SqlcQueries.load("user.sql");

    private static final String LIST_ACCT_WORKSPACES =
            ACCT_DEL_SQL.statement("ListAccountDeletionWorkspaces", "user_id");
    private static final String COUNT_WS_MEMBERS = ACCT_DEL_SQL.statement("CountWorkspaceMembers", "workspace_id");
    private static final String LOCK_USER_FOR_DELETION = USER_SQL.statement("LockUserForDeletion", "id");
    private static final String TOMBSTONE_USER = USER_SQL.statement("TombstoneUser", "id");
    private static final String LIST_PENDING_INVS_FOR_INVITEE =
            ACCT_DEL_SQL.statement("ListPendingInvitationsForInvitee", "user_id", "email");
    private static final String DELETE_PATS_BY_USER =
            ACCT_DEL_SQL.statement("DeletePersonalAccessTokensByUser", "user_id");
    private static final String DELETE_MCP_OAUTH_BY_USER =
            ACCT_DEL_SQL.statement("DeleteMCPOAuthDataByUser", "user_id");
    private static final String DELETE_MCP_LOGS_BY_USER =
            ACCT_DEL_SQL.statement("DeleteMCPCallLogsByUser", "user_id");
    private static final String DELETE_TASK_TOKENS_BY_USER =
            ACCT_DEL_SQL.statement("DeleteTaskTokensByUser", "user_id");
    private static final String DELETE_DAEMON_TOKENS_BY_OWNER =
            ACCT_DEL_SQL.statement("DeleteDaemonTokensByOwner", "created_by");
    private static final String STOP_CLOUD_CONNECTIONS_BY_OWNER =
            ACCT_DEL_SQL.statement("StopCloudAgentConnectionsByOwner", "owner_id");
    private static final String DELETE_CHAT_APP_BINDINGS_BY_USER =
            ACCT_DEL_SQL.statement("DeleteChatAppBindingsByUser", "user_id");
    private static final String CREATE_ACCOUNT_DELETION =
            ACCT_DEL_SQL.statement("CreateAccountDeletion", "user_id", "requested_via", "report");

    private static final String GET_LATEST_CODE_BY_EMAIL = VERIF_SQL.statement("GetLatestCodeByEmail");
    private static final String INVALIDATE_ACTIVE_CODES = VERIF_SQL.statement("InvalidateActiveVerificationCodes");
    private static final String CREATE_VERIFICATION_CODE = VERIF_SQL.statement("CreateVerificationCode");
    private static final String CONSUME_CODE_ATTEMPT = VERIF_SQL.statement("ConsumeVerificationCodeAttempt");
    private static final String MARK_CODE_USED = VERIF_SQL.statement("MarkVerificationCodeUsed", "id");
    private static final String GET_CODE_LOCKOUT = VERIF_SQL.statement("GetVerificationCodeLockout", "email");
    private static final String RECORD_CODE_FAILURE = VERIF_SQL.statement("RecordVerificationCodeFailure");
    private static final String RESET_CODE_LOCKOUT = VERIF_SQL.statement("ResetVerificationCodeLockout", "email");
    private static final String DELETE_CODES_BY_EMAIL = VERIF_SQL.statement("DeleteVerificationCodesByEmail", "email");

    private static final String LOCK_WORKSPACE_OWNERS = MEMBER_SQL.statement("LockWorkspaceOwners", "workspace_id");
    private static final String REVOKE_INVITATION = INV_SQL.statement("RevokeInvitation", "id");
    private static final String GET_WORKSPACE = WS_SQL.statement("GetWorkspace", "id");

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record DeletionWorkspaceView(String id, String name, String slug, String role, Long memberCount) {}

    record DeletionBlockerView(String kind, DeletionWorkspaceView workspace) {}

    record PreflightResponse(
            String email,
            boolean canDelete,
            List<DeletionBlockerView> blockers,
            List<DeletionWorkspaceView> workspacesToDelete,
            List<DeletionWorkspaceView> workspacesToLeave) {}

    record CodeRequest(String email) {}

    record DeleteRequest(String email, String code, List<String> workspaceIdsToDelete) {}

    private record LiveUser(UUID id, String email, boolean deleted) {}

    private record DeletionPlan(
            List<DeletionBlockerView> blockers,
            List<DeletionWorkspaceView> workspacesToDelete,
            List<DeletionWorkspaceView> workspacesToLeave) {

        PreflightResponse toResponse(String email) {
            return new PreflightResponse(
                    email,
                    blockers.isEmpty(),
                    List.copyOf(blockers),
                    List.copyOf(workspacesToDelete),
                    List.copyOf(workspacesToLeave));
        }
    }

    private record CommitResult(
            UUID deletionId,
            List<String> patHashes,
            List<String> daemonTokenHashes,
            List<RevokedInvitationInfo> revokedInvitations,
            List<String> workspaceIds) {}

    private static final class PlanChangedException extends RuntimeException {
        PlanChangedException() {
            super("plan changed", null, false, false);
        }
    }

    private static final class PlanBlockedException extends RuntimeException {
        final DeletionPlan plan;

        PlanBlockedException(DeletionPlan plan) {
            super("blocked", null, false, false);
            this.plan = plan;
        }
    }

    private static final class CodeAlreadyUsedException extends RuntimeException {
        CodeAlreadyUsedException() {
            super("code used", null, false, false);
        }
    }

    private static final class AccountAlreadyDeletedException extends RuntimeException {
        AccountAlreadyDeletedException() {
            super("already deleted", null, false, false);
        }
    }

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final WorkspaceEntitlementService entitlements;
    private final CloudClient cloudClient;
    private final CredentialCacheInvalidator cacheInvalidator;
    private final WorkspaceMailService mail;
    private final CloudFrontCookies cloudFrontCookies;
    private final CollabRevalidator collab;
    private final AccountDeletionCleanupRunner cleanupRunner;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;

    private final byte[] hmacKey;
    private final String fixedDevCode;
    private final String cookieDomainAttr;
    private final boolean secureCookies;

    AccountDeletionService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            Environment env,
            WorkspaceEntitlementService entitlements,
            CloudClient cloudClient,
            CredentialCacheInvalidator cacheInvalidator,
            WorkspaceMailService mail,
            CloudFrontCookies cloudFrontCookies,
            CollabRevalidator collab,
            AccountDeletionCleanupRunner cleanupRunner,
            ObjectMapper json,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.entitlements = entitlements;
        this.cloudClient = cloudClient;
        this.cacheInvalidator = cacheInvalidator;
        this.mail = mail;
        this.cloudFrontCookies = cloudFrontCookies;
        this.collab = collab;
        this.cleanupRunner = cleanupRunner;
        this.json = json;
        this.events = events;

        String secret = env.getProperty("MULTICA_VERIFICATION_CODE_SECRET", "").strip();
        if (secret.isEmpty()) {
            secret = env.getProperty("JWT_SECRET", "");
        }
        byte[] prk = hmacSha256(new byte[32], secret.getBytes(UTF_8));
        this.hmacKey = hmacSha256(prk, HKDF_INFO.getBytes(UTF_8));

        String appEnv = env.getProperty("APP_ENV", "").strip().toLowerCase(Locale.ROOT);
        String devCode = env.getProperty("MULTICA_DEV_VERIFICATION_CODE", "").strip();
        this.fixedDevCode = Set.of("test", "local", "dev", "development").contains(appEnv)
                        && devCode.matches("[0-9]{6}")
                ? devCode
                : "";

        this.cookieDomainAttr = buildDomainAttribute(env.getProperty("COOKIE_DOMAIN", "").strip());
        this.secureCookies = isHttpsOrigin(env.getProperty("FRONTEND_ORIGIN", "").strip());
    }

    UUID requireSessionUserId(HttpServletRequest request) {
        if (TaskActor.from(request) != null || request.getAttribute(Authentication.PAT) != null) {
            throw HttpFailure.error(403, SESSION_ONLY_MESSAGE);
        }
        String actorSource = request.getHeader("X-Actor-Source");
        if ("task_token".equalsIgnoreCase(actorSource)) {
            throw HttpFailure.error(403, SESSION_ONLY_MESSAGE);
        }
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        if (userId == null) {
            throw HttpFailure.error(401, "missing authorization");
        }
        return userId;
    }

    // =========================================================================
    // Route 22: GET /api/me/deletion/preflight
    // =========================================================================

    PreflightResponse preflight(HttpServletRequest request) {
        UUID userId = requireSessionUserId(request);
        LiveUser user = loadLiveUser(userId);
        DeletionPlan plan = planAccountDeletion(user.id());
        return plan.toResponse(user.email());
    }

    // =========================================================================
    // Route 23: POST /api/me/deletion/code
    // =========================================================================

    ResponseEntity<?> sendDeletionCode(HttpServletRequest request, CodeRequest req) {
        UUID userId = requireSessionUserId(request);
        LiveUser user = loadLiveUser(userId);

        String email = normalizeEmail(user.email());
        if (!email.equals(normalizeEmail(req.email()))) {
            throw HttpFailure.coded(400, "email does not match your account", "email_mismatch");
        }

        DeletionPlan plan = planAccountDeletion(user.id());
        if (!plan.blockers().isEmpty()) {
            return blockedResponse(plan, user.email());
        }

        String generatedCode = transactions.execute(tx -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")
                    .param("key", "verification:account_deletion:" + email)
                    .query((rs, row) -> true)
                    .single();

            Timestamp latestAt = jdbc.sql(GET_LATEST_CODE_BY_EMAIL)
                    .param("email", email)
                    .param("purpose", PURPOSE_ACCOUNT_DELETION)
                    .query((rs, row) -> rs.getTimestamp("created_at"))
                    .optional()
                    .orElse(null);
            if (latestAt != null) {
                Duration since = Duration.between(latestAt.toInstant(), Instant.now());
                if (since.compareTo(CODE_COOLDOWN) < 0) {
                    int retrySec = (int) Math.max(1L, (CODE_COOLDOWN.minus(since).toMillis() + 999L) / 1000L);
                    HttpHeaders headers = new HttpHeaders();
                    headers.set("Retry-After", Integer.toString(retrySec));
                    throw new HttpFailure(ResponseEntity.status(429)
                            .headers(headers)
                            .body(Map.of("error", "please wait before requesting another code")));
                }
            }

            String code = String.format(Locale.ROOT, "%06d", RANDOM.nextInt(1_000_000));
            jdbc.sql(INVALIDATE_ACTIVE_CODES)
                    .param("email", email)
                    .param("purpose", PURPOSE_ACCOUNT_DELETION)
                    .update();
            OffsetDateTime expiresAt = OffsetDateTime.ofInstant(Instant.now().plus(CODE_TTL), ZoneOffset.UTC);
            jdbc.sql(CREATE_VERIFICATION_CODE)
                    .param("email", email)
                    .param("code_hash", digestCode(email, code))
                    .param("expires_at", expiresAt, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("purpose", PURPOSE_ACCOUNT_DELETION)
                    .query((rs, row) -> true)
                    .single();
            return code;
        });

        try {
            mail.sendAccountDeletionCode(user.email(), generatedCode);
        } catch (RuntimeException e) {
            throw HttpFailure.error(500, "failed to send verification code");
        }
        return ResponseEntity.ok(Map.of("message", "verification code sent"));
    }

    // =========================================================================
    // Route 24: POST /api/me/deletion
    // =========================================================================

    ResponseEntity<?> deleteAccount(HttpServletRequest request, DeleteRequest req) {
        UUID userId = requireSessionUserId(request);
        String code = req.code() == null ? "" : req.code().strip();
        if (code.isEmpty()) {
            throw HttpFailure.error(400, "code is required");
        }

        Set<String> confirmedDeletes = new LinkedHashSet<>();
        if (req.workspaceIdsToDelete() != null) {
            for (String raw : req.workspaceIdsToDelete()) {
                if (raw == null) {
                    throw HttpFailure.error(400, "invalid workspace id in workspace_ids_to_delete");
                }
                try {
                    confirmedDeletes.add(UUID.fromString(raw.strip()).toString());
                } catch (IllegalArgumentException e) {
                    throw HttpFailure.error(400, "invalid workspace id in workspace_ids_to_delete");
                }
            }
        }

        LiveUser user = loadLiveUser(userId);
        String email = normalizeEmail(user.email());
        if (!email.equals(normalizeEmail(req.email()))) {
            throw HttpFailure.coded(400, "email does not match your account", "email_mismatch");
        }

        // 1. Check lockout outside tx.
        Timestamp lockedUntil = jdbc.sql(GET_CODE_LOCKOUT)
                .param("email", email)
                .query((rs, row) -> rs.getTimestamp("locked_until"))
                .optional()
                .orElse(null);
        if (lockedUntil != null && lockedUntil.toInstant().isAfter(Instant.now())) {
            int retrySec = (int) Math.max(
                    1L, (Duration.between(Instant.now(), lockedUntil.toInstant()).toMillis() + 999L) / 1000L);
            HttpHeaders headers = new HttpHeaders();
            headers.set("Retry-After", Integer.toString(retrySec));
            return ResponseEntity.status(429)
                    .headers(headers)
                    .body(Map.of("error", "too many failed attempts, please try again later"));
        }

        // 2. Claim verification code attempt outside tx so wrong guesses persist.
        record ClaimedCode(UUID id, String codeHash) {}
        ClaimedCode dbCode = jdbc.sql(CONSUME_CODE_ATTEMPT)
                .param("email", email)
                .param("purpose", PURPOSE_ACCOUNT_DELETION)
                .query((rs, row) -> new ClaimedCode(
                        rs.getObject("id", UUID.class),
                        rs.getString("code_hash")))
                .optional()
                .orElse(null);
        if (dbCode == null) {
            throw HttpFailure.coded(400, "invalid or expired code", "invalid_code");
        }

        boolean matched = (!fixedDevCode.isEmpty() && constantTimeEquals(fixedDevCode, code))
                || (dbCode.codeHash() != null
                        && !dbCode.codeHash().isEmpty()
                        && constantTimeEquals(digestCode(email, code), dbCode.codeHash()));
        if (!matched) {
            recordCodeFailureBestEffort(email);
            throw HttpFailure.coded(400, "invalid or expired code", "invalid_code");
        }

        // 3. Plan + commit loop (up to 3 attempts when workspaces change concurrently).
        String requestedVia = resolveRequestedVia(request);
        CommitResult committed = null;
        for (int attempt = 0; ; attempt++) {
            DeletionPlan plan = planAccountDeletion(user.id());
            if (!plan.blockers().isEmpty()) {
                return blockedResponse(plan, user.email());
            }
            Set<String> checkedDeletes = new LinkedHashSet<>();
            for (DeletionWorkspaceView ws : plan.workspacesToDelete()) {
                if (!confirmedDeletes.contains(ws.id())) {
                    return changedResponse(plan, user.email());
                }
                checkedDeletes.add(ws.id());
            }
            try {
                committed = commitAccountDeletion(user.id(), email, dbCode.id(), requestedVia, checkedDeletes);
                break;
            } catch (PlanChangedException changed) {
                if (attempt < PLAN_ATTEMPTS - 1) {
                    continue;
                }
                DeletionPlan fresh = planAccountDeletion(user.id());
                return changedResponse(fresh, user.email());
            } catch (PlanBlockedException blocked) {
                return blockedResponse(blocked.plan, user.email());
            } catch (CodeAlreadyUsedException used) {
                throw HttpFailure.coded(400, "invalid or expired code", "invalid_code");
            } catch (AccountAlreadyDeletedException already) {
                throw HttpFailure.coded(401, "account deleted", "account_deleted");
            }
        }

        // 4. Post-commit side effects.
        cacheInvalidator.markAccountDeleted(user.id());
        cacheInvalidator.invalidatePatHashes(committed.patHashes());
        cacheInvalidator.invalidateDaemonTokenHashes(committed.daemonTokenHashes());
        collab.closeMemberAcrossAllWorkspaces(user.id());

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "account:deleted",
                        null,
                        "member",
                        user.id(),
                        Map.of("user_id", user.id().toString(), "workspace_ids", committed.workspaceIds()),
                        user.id()));
        cleanupRunner.publishRevokedInvitations(user.id(), committed.revokedInvitations());
        mail.sendAccountDeletedBestEffort(user.email());

        UUID deletionId = committed.deletionId();
        Thread.ofVirtual().name("account-deletion-cleanup-" + deletionId).start(() -> {
            try {
                cleanupRunner.runCleanup(deletionId);
            } catch (Exception e) {
                LOG.warn("Initial account deletion cleanup pass failed for {}: {}", deletionId, e.getMessage());
            }
        });

        HttpHeaders cookieHeaders = buildClearCookieHeaders();
        return ResponseEntity.ok().headers(cookieHeaders).body(Map.of("status", "deleted"));
    }

    // =========================================================================
    // Internal Planning & Atomic Commit Transaction
    // =========================================================================

    private DeletionPlan planAccountDeletion(UUID userId) {
        record WsRow(
                UUID workspaceId,
                String role,
                String name,
                String slug,
                long memberCount,
                long ownerCount) {}
        List<WsRow> rows = jdbc.sql(LIST_ACCT_WORKSPACES)
                .param("user_id", userId)
                .query((rs, row) -> new WsRow(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("role"),
                        rs.getString("workspace_name"),
                        rs.getString("workspace_slug"),
                        rs.getLong("member_count"),
                        rs.getLong("owner_count")))
                .list();

        List<DeletionBlockerView> blockers = new ArrayList<>();
        List<DeletionWorkspaceView> toDelete = new ArrayList<>();
        List<DeletionWorkspaceView> toLeave = new ArrayList<>();
        Map<String, DeletionWorkspaceView> byId = new LinkedHashMap<>();

        for (WsRow row : rows) {
            DeletionWorkspaceView view = new DeletionWorkspaceView(
                    row.workspaceId().toString(),
                    row.name(),
                    row.slug(),
                    row.role(),
                    row.memberCount());
            byId.put(view.id(), view);
            if (row.memberCount() <= 1L) {
                toDelete.add(view);
            } else if ("owner".equals(row.role()) && row.ownerCount() <= 1L) {
                blockers.add(new DeletionBlockerView("sole_owner", view));
                toLeave.add(view);
            } else {
                toLeave.add(view);
            }
        }

        for (DeletionWorkspaceView ws : toDelete) {
            SubscriptionDeleteCheck check = entitlements.checkWorkspaceSubscriptionForDelete(
                    UUID.fromString(ws.id()), userId, "");
            if (check == SubscriptionDeleteCheck.CHECK_FAILED) {
                blockers.add(new DeletionBlockerView("billing_check_failed", null));
                return new DeletionPlan(blockers, toDelete, toLeave);
            }
            if (check == SubscriptionDeleteCheck.BLOCKED_ACTIVE) {
                blockers.add(new DeletionBlockerView("subscription_active", ws));
            }
        }

        if (cloudClient.enabled()) {
            List<UUID> payerWorkspaceIds = fetchPayerWorkspacesOrNull(userId);
            if (payerWorkspaceIds == null) {
                blockers.add(new DeletionBlockerView("billing_check_failed", null));
                return new DeletionPlan(blockers, toDelete, toLeave);
            }
            for (UUID payerWsId : payerWorkspaceIds) {
                String idStr = payerWsId.toString();
                DeletionWorkspaceView wsView = byId.get(idStr);
                if (wsView == null) {
                    wsView = jdbc.sql(GET_WORKSPACE)
                            .param("id", payerWsId)
                            .query((rs, row) -> new DeletionWorkspaceView(
                                    idStr, rs.getString("name"), rs.getString("slug"), null, null))
                            .optional()
                            .orElse(new DeletionWorkspaceView(idStr, null, null, null, null));
                }
                blockers.add(new DeletionBlockerView("billing_payer", wsView));
            }
        }

        return new DeletionPlan(blockers, toDelete, toLeave);
    }

    private List<UUID> fetchPayerWorkspacesOrNull(UUID userId) {
        try {
            CloudResponse resp = cloudClient.request(CloudRequest.builder(
                            "GET", "/api/v1/users/" + userId + "/deletion-blockers")
                    .op("account_deletion")
                    .timeout(CloudClient.INTERNAL_TIMEOUT)
                    .maxResponseBodyBytes(CloudClient.INTERNAL_MAX_RESPONSE_BODY_BYTES)
                    .userId(userId.toString())
                    .build());
            if (resp.statusCode() != 200) {
                return null;
            }
            JsonNode root = json.readTree(resp.body());
            if (root == null || !root.isObject() || !root.has("payer_workspace_ids")) {
                return null;
            }
            JsonNode arr = root.get("payer_workspace_ids");
            if (arr == null || !arr.isArray()) {
                return null;
            }
            List<UUID> ids = new ArrayList<>(arr.size());
            for (JsonNode item : arr) {
                if (item == null || !item.isTextual()) {
                    return null;
                }
                ids.add(UUID.fromString(item.asText().strip()));
            }
            return ids;
        } catch (CloudClientException | IOException | IllegalArgumentException e) {
            return null;
        }
    }

    private CommitResult commitAccountDeletion(
            UUID userId,
            String email,
            UUID codeId,
            String requestedVia,
            Set<String> checkedDeletes) {
        return transactions.execute(tx -> {
            List<RevokedInvitationInfo> revokedInvitations = new ArrayList<>();

            // 1. Lock order: pending invitations for invitee first!
            List<RevokedInvitationInfo> inviteePending = jdbc.sql(LIST_PENDING_INVS_FOR_INVITEE)
                    .param("user_id", userId)
                    .param("email", email)
                    .query((rs, row) -> new RevokedInvitationInfo(
                            rs.getObject("id", UUID.class),
                            rs.getObject("workspace_id", UUID.class),
                            rs.getObject("invitee_user_id", UUID.class)))
                    .list();
            for (RevokedInvitationInfo inv : inviteePending) {
                int rows = jdbc.sql(REVOKE_INVITATION).param("id", inv.id()).update();
                if (rows > 0) {
                    entitlements.enqueueSeatReleaseInTx(inv.workspaceId(), inv.id(), inv.id());
                    revokedInvitations.add(inv);
                }
            }

            // 2. Lock user row FOR UPDATE.
            record LockedUser(boolean deleted, String avatarUrl) {}
            LockedUser locked = jdbc.sql(LOCK_USER_FOR_DELETION)
                    .param("id", userId)
                    .query((rs, row) -> new LockedUser(
                            rs.getTimestamp("deleted_at") != null,
                            rs.getString("avatar_url")))
                    .optional()
                    .orElseThrow(AccountAlreadyDeletedException::new);
            if (locked.deleted()) {
                throw new AccountAlreadyDeletedException();
            }

            // 3. Re-read workspaces and lock workspace owners where user is owner.
            record WsRow(UUID workspaceId, String role, String name, String slug, long memberCount) {}
            List<WsRow> workspaces = jdbc.sql(LIST_ACCT_WORKSPACES)
                    .param("user_id", userId)
                    .query((rs, row) -> new WsRow(
                            rs.getObject("workspace_id", UUID.class),
                            rs.getString("role"),
                            rs.getString("workspace_name"),
                            rs.getString("workspace_slug"),
                            rs.getLong("member_count")))
                    .list();

            List<DeletionBlockerView> blockers = new ArrayList<>();
            List<String> workspaceIds = new ArrayList<>();
            DeletionReport report = new DeletionReport();

            for (WsRow ws : workspaces) {
                String wsIdStr = ws.workspaceId().toString();
                workspaceIds.add(wsIdStr);
                long members = ws.memberCount();
                if ("owner".equals(ws.role())) {
                    List<UUID> owners = jdbc.sql(LOCK_WORKSPACE_OWNERS)
                            .param("workspace_id", ws.workspaceId())
                            .query(UUID.class)
                            .list();
                    members = jdbc.sql(COUNT_WS_MEMBERS)
                            .param("workspace_id", ws.workspaceId())
                            .query(Long.class)
                            .single();
                    if (owners.size() <= 1 && members > 1L) {
                        blockers.add(new DeletionBlockerView(
                                "sole_owner",
                                new DeletionWorkspaceView(wsIdStr, ws.name(), ws.slug(), ws.role(), members)));
                        continue;
                    }
                }
                if (members <= 1L) {
                    if (!checkedDeletes.contains(wsIdStr)) {
                        throw new PlanChangedException();
                    }
                    report.plannedWorkspaceDeletes.add(wsIdStr);
                }
            }
            if (!blockers.isEmpty()) {
                throw new PlanBlockedException(new DeletionPlan(blockers, List.of(), List.of()));
            }

            // 4. Close workspaces planned for deletion to joins.
            for (String wsIdStr : report.plannedWorkspaceDeletes) {
                UUID wsUuid = UUID.fromString(wsIdStr);
                List<RevokedInvitationInfo> intoRevoked = cleanupRunner.closeWorkspaceToJoinsInTx(wsUuid, false);
                revokedInvitations.addAll(intoRevoked);
                long membersNow = jdbc.sql(COUNT_WS_MEMBERS)
                        .param("workspace_id", wsUuid)
                        .query(Long.class)
                        .single();
                if (membersNow > 1L) {
                    throw new PlanChangedException();
                }
            }

            // 5. Mark verification code used.
            int used = jdbc.sql(MARK_CODE_USED).param("id", codeId).update();
            if (used == 0) {
                throw new CodeAlreadyUsedException();
            }

            // 6. Tombstone user and revoke all credentials.
            report.pendingAvatarUrl = locked.avatarUrl() == null ? "" : locked.avatarUrl();
            boolean tombstoned = jdbc.sql(TOMBSTONE_USER)
                    .param("id", userId)
                    .query((rs, row) -> true)
                    .optional()
                    .isPresent();
            if (!tombstoned) {
                throw new AccountAlreadyDeletedException();
            }

            List<String> patHashes = jdbc.sql(DELETE_PATS_BY_USER)
                    .param("user_id", userId)
                    .query(String.class)
                    .list();
            jdbc.sql(DELETE_MCP_OAUTH_BY_USER).param("user_id", userId).update();
            jdbc.sql(DELETE_MCP_LOGS_BY_USER).param("user_id", userId).update();
            jdbc.sql(DELETE_TASK_TOKENS_BY_USER).param("user_id", userId).update();
            List<String> daemonTokenHashes = jdbc.sql(DELETE_DAEMON_TOKENS_BY_OWNER)
                    .param("created_by", userId)
                    .query(String.class)
                    .list();
            jdbc.sql(STOP_CLOUD_CONNECTIONS_BY_OWNER)
                    .param("owner_id", userId)
                    .query((rs, row) -> true)
                    .list();
            jdbc.sql(DELETE_CHAT_APP_BINDINGS_BY_USER).param("user_id", userId).update();
            jdbc.sql(DELETE_CODES_BY_EMAIL).param("email", email).update();
            jdbc.sql(RESET_CODE_LOCKOUT).param("email", email).update();

            String reportJson;
            try {
                reportJson = json.writeValueAsString(report);
            } catch (Exception e) {
                reportJson = "{}";
            }
            UUID deletionId = jdbc.sql(CREATE_ACCOUNT_DELETION)
                    .param("user_id", userId)
                    .param("requested_via", requestedVia)
                    .param("report", reportJson, Types.OTHER)
                    .query((rs, row) -> rs.getObject("id", UUID.class))
                    .single();

            return new CommitResult(deletionId, patHashes, daemonTokenHashes, revokedInvitations, workspaceIds);
        });
    }

    private LiveUser loadLiveUser(UUID userId) {
        LiveUser user = jdbc.sql("SELECT id, email, deleted_at IS NOT NULL AS deleted FROM \"user\" WHERE id = :id")
                .param("id", userId)
                .query((rs, row) -> new LiveUser(
                        rs.getObject("id", UUID.class),
                        rs.getString("email"),
                        rs.getBoolean("deleted")))
                .optional()
                .orElseThrow(() -> HttpFailure.error(401, "user not found"));
        if (user.deleted()) {
            throw HttpFailure.coded(401, "account deleted", "account_deleted");
        }
        return user;
    }

    private void recordCodeFailureBestEffort(String email) {
        try {
            jdbc.sql(RECORD_CODE_FAILURE)
                    .param("email", email)
                    .param("lockout_threshold", LOCKOUT_THRESHOLD)
                    .param("lockout_seconds", LOCKOUT_SECONDS)
                    .query((rs, row) -> true)
                    .optional();
        } catch (Exception e) {
            LOG.warn("Failed to record verification code failure");
        }
    }

    private ResponseEntity<?> blockedResponse(DeletionPlan plan, String email) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", "account deletion is blocked");
        body.put("code", "account_deletion_blocked");
        body.put("preflight", plan.toResponse(email));
        return ResponseEntity.status(409).body(body);
    }

    private ResponseEntity<?> changedResponse(DeletionPlan plan, String email) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", "your workspaces changed while deleting the account, please confirm again");
        body.put("code", "account_deletion_changed");
        body.put("preflight", plan.toResponse(email));
        return ResponseEntity.status(409).body(body);
    }

    private HttpHeaders buildClearCookieHeaders() {
        HttpHeaders headers = new HttpHeaders();
        String baseAttrs = "; Path=/" + cookieDomainAttr + "; Expires=" + COOKIE_EXPIRES.format(Instant.EPOCH) + "; Max-Age=0";
        String policy = (secureCookies ? "; Secure" : "") + "; SameSite=Strict";
        headers.add(HttpHeaders.SET_COOKIE, "multica_auth=" + baseAttrs + "; HttpOnly" + policy);
        headers.add(HttpHeaders.SET_COOKIE, "multica_csrf=" + baseAttrs + policy);
        headers.add(HttpHeaders.SET_COOKIE, "multica_csrf_session=" + baseAttrs + policy);
        if (cloudFrontCookies != null && cloudFrontCookies.enabled()) {
            String cfAttrs = baseAttrs + "; HttpOnly; Secure; SameSite=None";
            headers.add(HttpHeaders.SET_COOKIE, "CloudFront-Policy=" + cfAttrs);
            headers.add(HttpHeaders.SET_COOKIE, "CloudFront-Signature=" + cfAttrs);
            headers.add(HttpHeaders.SET_COOKIE, "CloudFront-Key-Pair-Id=" + cfAttrs);
        }
        return headers;
    }

    String digestCode(String email, String code) {
        byte[] payload = (normalizeEmail(email) + "\0" + code.strip()).getBytes(UTF_8);
        return HexFormat.of().formatHex(hmacSha256(hmacKey, payload));
    }

    private static byte[] hmacSha256(byte[] key, byte[] value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(value);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean constantTimeEquals(String a, String b) {
        return MessageDigest.isEqual(a.getBytes(UTF_8), b.getBytes(UTF_8));
    }

    private static String normalizeEmail(String raw) {
        return raw == null ? "" : raw.strip().toLowerCase(Locale.ROOT);
    }

    private static String resolveRequestedVia(HttpServletRequest request) {
        String platform = request.getHeader("X-Client-Platform");
        if (platform == null) {
            return "unknown";
        }
        return switch (platform.strip().toLowerCase(Locale.ROOT)) {
            case "web" -> "web";
            case "desktop" -> "desktop";
            case "mobile", "ios", "android" -> "mobile";
            default -> "unknown";
        };
    }

    private static boolean isHttpsOrigin(String origin) {
        try {
            return "https".equalsIgnoreCase(new URI(origin).getScheme());
        } catch (URISyntaxException e) {
            return false;
        }
    }

    private static String buildDomainAttribute(String raw) {
        if (raw == null || raw.isEmpty() || raw.length() > 255 || raw.chars().noneMatch(Character::isLetter)) {
            return "";
        }
        String domain = raw.startsWith(".") ? raw.substring(1) : raw;
        String labels = domain.endsWith(".") ? domain.substring(0, domain.length() - 1) : domain;
        for (String label : labels.split("\\.", -1)) {
            if (!DOMAIN_LABEL.matcher(label).matches()) {
                return "";
            }
        }
        return "; Domain=" + domain;
    }
}
