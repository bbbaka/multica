package ai.multica.server.workspaces;

import ai.multica.server.daemon.QoderConnections;
import ai.multica.server.account.AvatarUrls;
import ai.multica.server.cloud.CloudClient;
import ai.multica.server.cloud.CloudClientException;
import ai.multica.server.cloud.CloudRequest;
import ai.multica.server.cloud.CloudResponse;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.storage.ThumbnailService;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.workspaces.WorkspaceEntitlementService.SubscriptionDeleteCheck;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import ai.multica.server.workspaces.WorkspaceModels.MemberView;
import ai.multica.server.workspaces.WorkspaceModels.MemberWithUserView;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Multi-step durable post-commit cleanup runner for deleted accounts ({@code workspaces} ->
 * {@code personal_data} -> {@code objects} -> {@code external} -> {@code done}).
 */
@Service
public class AccountDeletionCleanupRunner {
    private static final Logger LOG = LoggerFactory.getLogger(AccountDeletionCleanupRunner.class);

    static final String STEP_WORKSPACES = "workspaces";
    static final String STEP_PERSONAL_DATA = "personal_data";
    static final String STEP_OBJECTS = "objects";
    static final String STEP_EXTERNAL = "external";
    static final String STEP_DONE = "done";

    private static final double LEASE_SECONDS = Duration.ofMinutes(15).toSeconds();
    private static final double UNRESOLVED_RECHECK_SECONDS = Duration.ofHours(24).toSeconds();
    private static final long MAX_BACKOFF_SECONDS = Duration.ofHours(1).toSeconds();
    private static final int MAX_PER_RUN = 20;

    private static final SqlcQueries ACCT_DEL_SQL = SqlcQueries.load("account_deletion.sql");
    private static final SqlcQueries WS_SQL = SqlcQueries.load("workspace.sql");
    private static final SqlcQueries SHARE_SQL = SqlcQueries.load("share_link.sql");
    private static final SqlcQueries INV_SQL = SqlcQueries.load("invitation.sql");
    private static final SqlcQueries MEMBER_SQL = SqlcQueries.load("member.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");
    private static final SqlcQueries CHAT_SUPPLEMENT_SQL = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries TASK_TOKEN_SQL = SqlcQueries.load("task_token.sql");
    private static final SqlcQueries TASK_MSG_SQL = SqlcQueries.load("task_message.sql");

    private static final String CLAIM_BY_ID = ACCT_DEL_SQL.statement("ClaimAccountDeletionByID");
    private static final String CLAIM_DUE = ACCT_DEL_SQL.statement("ClaimAccountDeletion");
    private static final String ADVANCE_DELETION =
            ACCT_DEL_SQL.statement("AdvanceAccountDeletion", "id", "step", "report");
    private static final String COMPLETE_DELETION =
            ACCT_DEL_SQL.statement("CompleteAccountDeletion", "id", "report");
    private static final String RETRY_DELETION = ACCT_DEL_SQL.statement("RetryAccountDeletion");
    private static final String PARK_DELETION = ACCT_DEL_SQL.statement("ParkAccountDeletion");

    private static final String LIST_ACCT_WORKSPACES =
            ACCT_DEL_SQL.statement("ListAccountDeletionWorkspaces", "user_id");
    private static final String COUNT_WS_MEMBERS = ACCT_DEL_SQL.statement("CountWorkspaceMembers", "workspace_id");
    private static final String MARK_WS_DELETION_PENDING =
            ACCT_DEL_SQL.statement("MarkWorkspaceDeletionPending", "id");
    private static final String LIST_PENDING_INVS_INTO_WS =
            ACCT_DEL_SQL.statement("ListPendingInvitationsIntoWorkspace", "workspace_id");
    private static final String LIST_OWNER_SUCCESSORS =
            ACCT_DEL_SQL.statement("ListOwnerSuccessorCandidates", "workspace_id", "user_id");

    private static final String LIST_ACCT_CHAT_SESSIONS =
            ACCT_DEL_SQL.statement("ListAccountDeletionChatSessions", "creator_id");
    private static final String DELETE_CHAT_ATTACHMENTS =
            ACCT_DEL_SQL.statement("DeleteChatAttachmentsBySession", "chat_session_id");
    private static final String PURGE_CHAT_RUN_CONTENT =
            TASK_MSG_SQL.statement("PurgeChatSessionTaskContent");
    private static final String DELETE_TASK_MESSAGES_BY_TASKS =
            TASK_MSG_SQL.statement("DeleteTaskMessagesByTasks");
    private static final String DELETE_PERSONAL_DATA =
            ACCT_DEL_SQL.statement("DeletePersonalDataByUser", "user_id");
    private static final String DELETE_DRAINED_QODER =
            ACCT_DEL_SQL.statement("DeleteDrainedCloudAgentConnectionsByOwner", "owner_id");
    private static final String LIST_QODER_WORKSPACES =
            ACCT_DEL_SQL.statement("ListCloudAgentConnectionWorkspacesByOwner", "owner_id");

    private static final String APPEND_PENDING_OBJECTS =
            ACCT_DEL_SQL.statement("AppendAccountDeletionPendingObjects");
    private static final String GET_PENDING_OBJECTS =
            ACCT_DEL_SQL.statement("GetAccountDeletionPendingObjects", "id");
    private static final String REMOVE_PENDING_OBJECTS =
            ACCT_DEL_SQL.statement("RemoveAccountDeletionPendingObjects");
    private static final String DELETE_AVATAR_ATTACHMENT =
            ACCT_DEL_SQL.statement("DeleteAccountAvatarAttachment", "id", "user_id");

    private static final String LOCK_WS_FOR_DELETE = WS_SQL.statement("LockWorkspaceForDelete", "id");
    private static final String DEACTIVATE_SHARE_LINKS =
            SHARE_SQL.statement("DeactivateWorkspaceShareLinks", "workspace_id");
    private static final String REVOKE_INVITATION = INV_SQL.statement("RevokeInvitation", "id");
    private static final String LOCK_WORKSPACE_OWNERS = MEMBER_SQL.statement("LockWorkspaceOwners", "workspace_id");
    private static final String UPDATE_MEMBER_ROLE = MEMBER_SQL.statement("UpdateMemberRole", "id", "role");

    private static final String LOCK_CHAT_FOR_DELETE = CHAT_SQL.statement("LockChatSessionForDelete", "id");
    private static final String GET_AGENT_FOR_CLAIM_UPDATE = AGENT_SQL.statement("GetAgentForClaimUpdate", "id");
    private static final String DELETE_CHAT_SUPPLEMENTS =
            CHAT_SUPPLEMENT_SQL.statement("DeleteChatTaskSupplementsBySession", "chat_session_id");
    private static final String DELETE_CHAT_SUPP_CAPABILITIES =
            CHAT_SUPPLEMENT_SQL.statement("DeleteChatSupplementCapabilitiesBySession", "chat_session_id");
    private static final String CANCEL_TASKS_BY_CHAT_SESSION =
            AGENT_SQL.statement("CancelAgentTasksByChatSession", "chat_session_id");
    private static final String DELETE_CHAT_SESSION = CHAT_SQL.statement("DeleteChatSession", "id", "workspace_id");
    private static final String SETTLE_TERMINAL_SUPPLEMENTS =
            SUPPLEMENT_SQL.statement("SettleTerminalTaskSupplements");
    private static final String SETTLE_DELEGATED_FAILURE_RECOVERIES =
            AGENT_SQL.statement("SettleDelegatedFailureRecoveriesForTask");
    private static final String ADVANCE_CANCELLED_CHAT_SESSION_POINTER =
            CHAT_SQL.statement("AdvanceCancelledChatSessionPointer");
    private static final String DELETE_TASK_TOKENS_BY_TASK =
            TASK_TOKEN_SQL.statement("DeleteTaskTokensByTask", "task_id");

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    static final class DeletionReport {
        public List<String> plannedWorkspaceDeletes = new ArrayList<>();
        public String pendingAvatarUrl = "";
        public List<String> workspacesDeleted = new ArrayList<>();
        public List<String> workspacesLeft = new ArrayList<>();
        public List<String> workspacesUnresolved = new ArrayList<>();
        public List<String> ownersPromoted = new ArrayList<>();
        public int chatSessionsDeleted = 0;
        public int objectsDeleted = 0;
        public String cloud = "";
    }

    private record ClaimedDeletion(UUID id, UUID userId, String step, int attempts, String reportJson) {}

    record RevokedInvitationInfo(UUID id, UUID workspaceId, UUID inviteeUserId) {}

    private record DeletionWorkspaceRow(
            UUID workspaceId,
            UUID memberId,
            String role,
            String workspaceName,
            String workspaceSlug,
            long memberCount,
            long ownerCount) {}

    private record ChatSessionRow(UUID id, UUID workspaceId, UUID agentId, UUID creatorId) {}

    private static final class NoOwnerSuccessorException extends RuntimeException {
        NoOwnerSuccessorException() {
            super("no admin or member can take over the workspace", null, false, false);
        }
    }

    private final JdbcClient jdbc;
    private final TransactionTemplate newTx;
    private final WorkspaceEntitlementService entitlements;
    private final MemberRevocationService revocation;
    private final WorkspaceTeardownService teardown;
    private final QoderConnections qoder;
    private final TaskQueueService taskQueue;
    private final ObjectStorage objectStorage;
    private final CloudClient cloudClient;
    private final AvatarUrls avatars;
    private final CollabRevalidator collab;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;

    AccountDeletionCleanupRunner(
            JdbcClient jdbc,
            PlatformTransactionManager txManager,
            WorkspaceEntitlementService entitlements,
            MemberRevocationService revocation,
            WorkspaceTeardownService teardown,
            QoderConnections qoder,
            TaskQueueService taskQueue,
            ObjectProvider<ObjectStorage> objectStorage,
            CloudClient cloudClient,
            AvatarUrls avatars,
            CollabRevalidator collab,
            ObjectMapper json,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        TransactionTemplate independent = new TransactionTemplate(txManager);
        independent.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.newTx = independent;
        this.entitlements = entitlements;
        this.revocation = revocation;
        this.teardown = teardown;
        this.qoder = qoder;
        this.taskQueue = taskQueue;
        this.objectStorage = objectStorage.getIfAvailable();
        this.cloudClient = cloudClient;
        this.avatars = avatars;
        this.collab = collab;
        this.json = json;
        this.events = events;
    }

    /** Runs cleanup for a single committed account deletion row, or up to 20 due rows when null. */
    public int runCleanup(UUID onlyDeletionId) {
        int claimedCount = 0;
        while (claimedCount < MAX_PER_RUN) {
            ClaimedDeletion row = claimDeletion(onlyDeletionId);
            if (row == null) {
                return claimedCount;
            }
            claimedCount++;
            processDeletion(row);
            if (onlyDeletionId != null) {
                return claimedCount;
            }
        }
        return claimedCount;
    }

    /** Processes up to 20 due account deletion cleanup rows (for background scheduling). */
    public int runDueCleanups() {
        return runCleanup(null);
    }

    private ClaimedDeletion claimDeletion(UUID onlyDeletionId) {
        try {
            if (onlyDeletionId != null) {
                return newTx.execute(tx -> jdbc.sql(CLAIM_BY_ID)
                        .param("lease_seconds", LEASE_SECONDS)
                        .param("id", onlyDeletionId)
                        .query((rs, row) -> new ClaimedDeletion(
                                rs.getObject("id", UUID.class),
                                rs.getObject("user_id", UUID.class),
                                rs.getString("step"),
                                rs.getInt("attempts"),
                                rs.getString("report")))
                        .optional()
                        .orElse(null));
            }
            return newTx.execute(tx -> jdbc.sql(CLAIM_DUE)
                    .param("lease_seconds", LEASE_SECONDS)
                    .query((rs, row) -> new ClaimedDeletion(
                            rs.getObject("id", UUID.class),
                            rs.getObject("user_id", UUID.class),
                            rs.getString("step"),
                            rs.getInt("attempts"),
                            rs.getString("report")))
                    .optional()
                    .orElse(null));
        } catch (Exception e) {
            LOG.warn("Account deletion claim failed: {}", e.getMessage());
            return null;
        }
    }

    private void processDeletion(ClaimedDeletion row) {
        DeletionReport report = parseReport(row.reportJson());
        String step = row.step();
        while (!STEP_DONE.equals(step)) {
            String nextStep;
            try {
                nextStep = executeStep(row.id(), row.userId(), step, report);
            } catch (Exception cause) {
                retryDeletion(row, step, report, cause);
                return;
            }
            step = nextStep;
            String rawReport = serializeReport(report);
            if (STEP_DONE.equals(step) && !report.workspacesUnresolved.isEmpty()) {
                LOG.error(
                        "Account deletion {} left unresolved workspaces for operator: {}",
                        row.id(),
                        report.workspacesUnresolved);
                newTx.executeWithoutResult(tx -> jdbc.sql(PARK_DELETION)
                        .param("id", row.id())
                        .param("step", STEP_WORKSPACES)
                        .param("report", rawReport, Types.OTHER)
                        .param("last_error", "workspaces left for an operator")
                        .param("retry_seconds", UNRESOLVED_RECHECK_SECONDS)
                        .update());
                return;
            }
            if (STEP_DONE.equals(step)) {
                newTx.executeWithoutResult(tx -> jdbc.sql(COMPLETE_DELETION)
                        .param("id", row.id())
                        .param("report", rawReport, Types.OTHER)
                        .update());
                return;
            }
            final String advanceTo = step;
            newTx.executeWithoutResult(tx -> jdbc.sql(ADVANCE_DELETION)
                    .param("id", row.id())
                    .param("step", advanceTo)
                    .param("report", rawReport, Types.OTHER)
                    .update());
        }
    }

    private void retryDeletion(ClaimedDeletion row, String step, DeletionReport report, Exception cause) {
        int exp = Math.min(Math.max(row.attempts(), 0), 10);
        long backoffSec = Math.min(MAX_BACKOFF_SECONDS, (1L << exp) * 60L);
        String msg = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
        if (msg.length() > 2000) {
            msg = msg.substring(0, 2000);
        }
        String lastError = step + ": " + msg;
        LOG.warn("Account deletion {} retry scheduled ({})", row.id(), lastError);
        String rawReport = serializeReport(report);
        try {
            newTx.executeWithoutResult(tx -> jdbc.sql(RETRY_DELETION)
                    .param("id", row.id())
                    .param("last_error", lastError)
                    .param("report", rawReport, Types.OTHER)
                    .param("retry_seconds", (double) backoffSec)
                    .update());
        } catch (Exception e) {
            LOG.warn("Failed to record account deletion retry for {}: {}", row.id(), e.getMessage());
        }
    }

    private String executeStep(UUID deletionId, UUID userId, String step, DeletionReport report) {
        return switch (step) {
            case STEP_WORKSPACES -> {
                runWorkspacesStep(userId, report);
                yield STEP_PERSONAL_DATA;
            }
            case STEP_PERSONAL_DATA -> {
                runPersonalDataStep(deletionId, userId, report);
                yield STEP_OBJECTS;
            }
            case STEP_OBJECTS -> {
                runObjectsStep(deletionId, userId, report);
                yield STEP_EXTERNAL;
            }
            case STEP_EXTERNAL -> {
                runExternalStep(userId, report);
                yield STEP_DONE;
            }
            default -> throw new IllegalStateException("Unknown account deletion step: " + step);
        };
    }

    // =========================================================================
    // Step 1: Workspaces
    // =========================================================================

    private void runWorkspacesStep(UUID userId, DeletionReport report) {
        List<DeletionWorkspaceRow> workspaces = jdbc.sql(LIST_ACCT_WORKSPACES)
                .param("user_id", userId)
                .query((rs, row) -> new DeletionWorkspaceRow(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("member_id", UUID.class),
                        rs.getString("role"),
                        rs.getString("workspace_name"),
                        rs.getString("workspace_slug"),
                        rs.getLong("member_count"),
                        rs.getLong("owner_count")))
                .list();

        Set<String> planned = new LinkedHashSet<>(report.plannedWorkspaceDeletes);
        report.workspacesUnresolved = new ArrayList<>();

        for (DeletionWorkspaceRow ws : workspaces) {
            String wsIdStr = ws.workspaceId().toString();
            boolean alone = false;
            if (planned.contains(wsIdStr)) {
                long members = closeConfirmedWorkspace(userId, ws.workspaceId());
                alone = members <= 1L;
            }
            if (alone) {
                SubscriptionDeleteCheck subCheck =
                        entitlements.checkWorkspaceSubscriptionForDelete(ws.workspaceId(), userId, "");
                if (subCheck == SubscriptionDeleteCheck.CHECK_FAILED) {
                    throw new IllegalStateException("failed to check subscription of workspace " + wsIdStr);
                }
                if (subCheck == SubscriptionDeleteCheck.BLOCKED_ACTIVE) {
                    report.workspacesUnresolved.add(wsIdStr);
                    continue;
                }
                teardown.deleteWorkspaceData(ws.workspaceId(), userId);
                report.workspacesDeleted.add(wsIdStr);
                continue;
            }
            try {
                leaveWorkspaceForDeletedAccount(userId, ws, report);
                report.workspacesLeft.add(wsIdStr);
            } catch (NoOwnerSuccessorException e) {
                report.workspacesUnresolved.add(wsIdStr);
            }
        }
    }

    private long closeConfirmedWorkspace(UUID userId, UUID workspaceId) {
        record CloseResult(long members, List<RevokedInvitationInfo> revoked) {}
        CloseResult result = newTx.execute(tx -> {
            List<RevokedInvitationInfo> revoked = closeWorkspaceToJoinsInTx(workspaceId, true);
            long count = jdbc.sql(COUNT_WS_MEMBERS)
                    .param("workspace_id", workspaceId)
                    .query(Long.class)
                    .single();
            return new CloseResult(count, revoked);
        });
        if (result != null) {
            publishRevokedInvitations(userId, result.revoked());
            return result.members();
        }
        return 0L;
    }

    List<RevokedInvitationInfo> closeWorkspaceToJoinsInTx(UUID workspaceId, boolean lockWorkspace) {
        jdbc.sql(DEACTIVATE_SHARE_LINKS).param("workspace_id", workspaceId).update();
        List<RevokedInvitationInfo> pending = jdbc.sql(LIST_PENDING_INVS_INTO_WS)
                .param("workspace_id", workspaceId)
                .query((rs, row) -> new RevokedInvitationInfo(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("invitee_user_id", UUID.class)))
                .list();
        List<RevokedInvitationInfo> revoked = new ArrayList<>();
        for (RevokedInvitationInfo inv : pending) {
            int deleted = jdbc.sql(REVOKE_INVITATION).param("id", inv.id()).update();
            if (deleted > 0) {
                entitlements.enqueueSeatReleaseInTx(inv.workspaceId(), inv.id(), inv.id());
                revoked.add(inv);
            }
        }
        if (lockWorkspace) {
            jdbc.sql(LOCK_WS_FOR_DELETE).param("id", workspaceId).query(UUID.class).optional();
        }
        long members = jdbc.sql(COUNT_WS_MEMBERS)
                .param("workspace_id", workspaceId)
                .query(Long.class)
                .single();
        if (lockWorkspace && members <= 1L) {
            jdbc.sql(MARK_WS_DELETION_PENDING).param("id", workspaceId).update();
        }
        return revoked;
    }

    void publishRevokedInvitations(UUID actorUserId, List<RevokedInvitationInfo> revoked) {
        if (revoked == null || revoked.isEmpty()) {
            return;
        }
        for (RevokedInvitationInfo inv : revoked) {
            entitlements.releaseSeatBestEffort(inv.workspaceId(), inv.id());
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("invitation_id", inv.id().toString());
            payload.put("invitee_user_id", inv.inviteeUserId() == null ? null : inv.inviteeUserId().toString());
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent("invitation:revoked", inv.workspaceId(), "member", actorUserId, payload, null));
        }
    }

    private void leaveWorkspaceForDeletedAccount(
            UUID userId, DeletionWorkspaceRow ws, DeletionReport report) {
        try {
            revocation.revokeAndRemoveMember(
                    ws.workspaceId(), userId, ws.memberId(), userId, "__LAST_OWNER__");
        } catch (HttpFailure failure) {
            if (failure.response().getStatusCode().value() == 400) {
                promoteSuccessorOwner(ws.workspaceId(), userId, report);
                revocation.revokeAndRemoveMember(
                        ws.workspaceId(), userId, ws.memberId(), userId, "__LAST_OWNER__");
            } else {
                throw failure;
            }
        }
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "member:removed",
                        ws.workspaceId(),
                        "member",
                        userId,
                        Map.of(
                                "member_id", ws.memberId().toString(),
                                "workspace_id", ws.workspaceId().toString(),
                                "user_id", userId.toString()),
                        null));
        events.publishEvent(new DaemonWorkspacesChanged(userId));
    }

    private void promoteSuccessorOwner(UUID workspaceId, UUID departingUserId, DeletionReport report) {
        MemberView promoted = newTx.execute(tx -> {
            List<UUID> owners = jdbc.sql(LOCK_WORKSPACE_OWNERS)
                    .param("workspace_id", workspaceId)
                    .query(UUID.class)
                    .list();
            if (owners.size() > 1) {
                return null;
            }
            List<UUID> candidates = jdbc.sql(LIST_OWNER_SUCCESSORS)
                    .param("workspace_id", workspaceId)
                    .param("user_id", departingUserId)
                    .query((rs, row) -> rs.getObject("id", UUID.class))
                    .list();
            if (candidates.isEmpty()) {
                throw new NoOwnerSuccessorException();
            }
            return jdbc.sql(UPDATE_MEMBER_ROLE)
                    .param("id", candidates.getFirst())
                    .param("role", "owner")
                    .query((rs, row) -> MemberView.map(rs))
                    .single();
        });
        if (promoted != null) {
            report.ownersPromoted.add(promoted.id().toString());
            MemberWithUserView rich = jdbc.sql("""
                    SELECT m.id, m.workspace_id, m.user_id, m.role, m.created_at,
                           u.name AS user_name, u.email AS user_email, u.avatar_url AS user_avatar_url
                    FROM member m
                    JOIN "user" u ON u.id = m.user_id
                    WHERE m.id = :id
                    """)
                    .param("id", promoted.id())
                    .query((rs, row) -> MemberWithUserView.map(rs, avatars, null))
                    .optional()
                    .orElse(null);
            Object memberPayload = rich != null ? rich : promoted;
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "member:updated",
                            workspaceId,
                            "member",
                            departingUserId,
                            Map.of("member", memberPayload),
                            null));
        }
    }

    // =========================================================================
    // Step 2: Personal Data & Chat Sessions
    // =========================================================================

    private void runPersonalDataStep(UUID deletionId, UUID userId, DeletionReport report) {
        List<ChatSessionRow> sessions = jdbc.sql(LIST_ACCT_CHAT_SESSIONS)
                .param("creator_id", userId)
                .query((rs, row) -> new ChatSessionRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("creator_id", UUID.class)))
                .list();

        for (ChatSessionRow session : sessions) {
            deleteAccountChatSession(deletionId, session);
            report.chatSessionsDeleted++;
        }

        newTx.executeWithoutResult(tx -> jdbc.sql(DELETE_PERSONAL_DATA).param("user_id", userId).update());

        for (UUID workspace : jdbc.sql(LIST_QODER_WORKSPACES).param("owner_id", userId).query(UUID.class).list()) {
            qoder.cleanup(workspace);
        }
        newTx.executeWithoutResult(tx -> jdbc.sql(DELETE_DRAINED_QODER).param("owner_id", userId).update());
        List<UUID> remainingQoder = jdbc.sql(LIST_QODER_WORKSPACES)
                .param("owner_id", userId)
                .query(UUID.class)
                .list();
        if (!remainingQoder.isEmpty()) {
            throw new IllegalStateException(
                    "remote cleanup pending for " + remainingQoder.size() + " Qoder connection(s)");
        }
    }

    private void deleteAccountChatSession(UUID deletionId, ChatSessionRow session) {
        List<TaskRecord> cancelled = newTx.execute(tx -> {
            UUID locked = jdbc.sql(LOCK_CHAT_FOR_DELETE)
                    .param("id", session.id())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (locked == null) {
                return List.<TaskRecord>of();
            }

            List<String> attachmentUrls = jdbc.sql(DELETE_CHAT_ATTACHMENTS)
                    .param("chat_session_id", session.id())
                    .query(String.class)
                    .list();
            List<String> keys = resolveStorageKeysWithThumbnails(attachmentUrls);
            if (!keys.isEmpty()) {
                jdbc.sql(APPEND_PENDING_OBJECTS)
                        .param("id", deletionId)
                        .param("keys", new SqlArrayValue("text", keys.toArray()))
                        .update();
            }

            // MUL-9501: lock agent after chat_session before touching tasks.
            jdbc.sql(GET_AGENT_FOR_CLAIM_UPDATE)
                    .param("id", session.agentId())
                    .query((rs, row) -> true)
                    .optional();

            jdbc.sql(DELETE_CHAT_SUPPLEMENTS).param("chat_session_id", session.id()).update();
            jdbc.sql(DELETE_CHAT_SUPP_CAPABILITIES).param("chat_session_id", session.id()).update();

            List<TaskRecord> cancelledTasks = jdbc.sql(CANCEL_TASKS_BY_CHAT_SESSION)
                    .param("chat_session_id", session.id())
                    .query((rs, row) -> TaskRecord.fromResultSet(rs))
                    .list();
            if (!cancelledTasks.isEmpty()) {
                Object[] ids = cancelledTasks.stream().map(TaskRecord::id).toArray();
                jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                        .param("task_ids", new SqlArrayValue("uuid", ids))
                        .update();
                for (TaskRecord t : cancelledTasks) {
                    if (!t.deliveredCommentIds().isEmpty()) {
                        jdbc.sql(SETTLE_DELEGATED_FAILURE_RECOVERIES).param("task_id", t.id()).update();
                    }
                    if (t.chatSessionId() != null) {
                        jdbc.sql(ADVANCE_CANCELLED_CHAT_SESSION_POINTER).param("task_id", t.id()).update();
                    }
                }
            }

            List<UUID> purgedRuns = jdbc.sql(PURGE_CHAT_RUN_CONTENT)
                    .param("chat_session_id", session.id())
                    .param("purged_by", session.creatorId())
                    .query(UUID.class)
                    .list();
            if (!purgedRuns.isEmpty()) {
                jdbc.sql(DELETE_TASK_MESSAGES_BY_TASKS)
                        .param("task_ids", new SqlArrayValue("uuid", purgedRuns.toArray()))
                        .update();
            }

            jdbc.sql("DELETE FROM channel_chat_session_binding WHERE chat_session_id = :id")
                    .param("id", session.id())
                    .update();
            jdbc.sql("DELETE FROM channel_outbound_card_message WHERE chat_session_id = :id")
                    .param("id", session.id())
                    .update();
            jdbc.sql("DELETE FROM chat_submission_receipt WHERE chat_session_id = :id")
                    .param("id", session.id())
                    .update();
            jdbc.sql("DELETE FROM chat_draft_restore WHERE chat_session_id = :id")
                    .param("id", session.id())
                    .update();
            jdbc.sql("DELETE FROM chat_wakeup WHERE chat_session_id = :id")
                    .param("id", session.id())
                    .update();
            jdbc.sql("DELETE FROM agent_builder_draft WHERE chat_session_id = :id")
                    .param("id", session.id())
                    .update();

            jdbc.sql(DELETE_CHAT_SESSION)
                    .param("id", session.id())
                    .param("workspace_id", session.workspaceId())
                    .update();

            jdbc.sql("""
                    DELETE FROM agent_to_label
                    WHERE agent_id = (
                        SELECT a.id FROM agent AS a
                        WHERE a.id = :agent_id AND a.kind = 'system' AND a.system_key LIKE 'agent_builder:%'
                    )
                    """)
                    .param("agent_id", session.agentId())
                    .update();
            jdbc.sql("DELETE FROM agent WHERE id = :agent_id AND kind = 'system' AND system_key LIKE 'agent_builder:%'")
                    .param("agent_id", session.agentId())
                    .update();

            return cancelledTasks;
        });

        if (cancelled != null && !cancelled.isEmpty()) {
            Set<UUID> touchedAgents = new LinkedHashSet<>();
            for (TaskRecord t : cancelled) {
                try {
                    jdbc.sql(DELETE_TASK_TOKENS_BY_TASK).param("task_id", t.id()).update();
                } catch (Exception ignored) {
                }
                touchedAgents.add(t.agentId());
                WorkspaceEvent.publish(
                        events,
                        new WorkspaceEvent(
                                "task:cancelled",
                                session.workspaceId(),
                                "system",
                                null,
                                Map.of(
                                        "task_id", t.id().toString(),
                                        "agent_id", t.agentId().toString(),
                                        "chat_session_id", session.id().toString(),
                                        "status", t.status()),
                                null));
            }
            for (UUID agentId : touchedAgents) {
                try {
                    taskQueue.reconcileAgentStatus(agentId);
                } catch (Exception ignored) {
                }
            }
        }
    }

    // =========================================================================
    // Step 3: Stored Objects
    // =========================================================================

    private void runObjectsStep(UUID deletionId, UUID userId, DeletionReport report) {
        String pendingJson = jdbc.sql(GET_PENDING_OBJECTS)
                .param("id", deletionId)
                .query(String.class)
                .optional()
                .orElse("[]");
        List<String> pendingKeys = new ArrayList<>();
        try {
            var arr = json.readTree(pendingJson);
            if (arr != null && arr.isArray()) {
                for (var item : arr) {
                    if (item.isTextual() && !item.asText().isEmpty()) {
                        pendingKeys.add(item.asText());
                    }
                }
            }
        } catch (Exception ignored) {
        }

        if (!pendingKeys.isEmpty()) {
            if (objectStorage != null) {
                try {
                    objectStorage.deleteObjects(pendingKeys);
                } catch (IOException e) {
                    throw new IllegalStateException("chat files: " + e.getMessage(), e);
                }
            }
            newTx.executeWithoutResult(tx -> jdbc.sql(REMOVE_PENDING_OBJECTS)
                    .param("id", deletionId)
                    .param("keys", new SqlArrayValue("text", pendingKeys.toArray()))
                    .update());
            report.objectsDeleted += pendingKeys.size();
        }

        if (objectStorage == null) {
            report.pendingAvatarUrl = "";
            return;
        }

        if (report.pendingAvatarUrl != null && !report.pendingAvatarUrl.isEmpty()) {
            deleteAccountAvatarObject(userId, report.pendingAvatarUrl);
            report.pendingAvatarUrl = "";
        }

        try {
            objectStorage.deletePrefix("users/" + userId + "/");
        } catch (IOException e) {
            throw new IllegalStateException("user prefix: " + e.getMessage(), e);
        }
    }

    private void deleteAccountAvatarObject(UUID userId, String avatarUrl) {
        String key = objectStorage.keyFromUrl(avatarUrl);
        if (key == null || !key.startsWith("workspaces/")) {
            return;
        }
        UUID attachmentId = parseAttachmentIdFromKey(key);
        if (attachmentId == null) {
            return;
        }
        record AttRow(
                String uploaderType,
                UUID uploaderId,
                UUID issueId,
                UUID commentId,
                UUID chatMessageId,
                UUID chatSessionId,
                UUID sourceContextId) {}
        AttRow att = jdbc.sql("""
                SELECT uploader_type, uploader_id, issue_id, comment_id, chat_message_id, chat_session_id, source_context_id
                FROM attachment WHERE id = :id
                """)
                .param("id", attachmentId)
                .query((rs, row) -> new AttRow(
                        rs.getString("uploader_type"),
                        rs.getObject("uploader_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("comment_id", UUID.class),
                        rs.getObject("chat_message_id", UUID.class),
                        rs.getObject("chat_session_id", UUID.class),
                        rs.getObject("source_context_id", UUID.class)))
                .optional()
                .orElse(null);
        if (att == null
                || !"member".equals(att.uploaderType())
                || !userId.equals(att.uploaderId())
                || att.issueId() != null
                || att.commentId() != null
                || att.chatMessageId() != null
                || att.chatSessionId() != null
                || att.sourceContextId() != null) {
            return;
        }
        List<String> keys = resolveStorageKeysWithThumbnails(List.of(avatarUrl));
        if (!keys.isEmpty()) {
            try {
                objectStorage.deleteObjects(keys);
            } catch (IOException e) {
                throw new IllegalStateException("avatar: " + e.getMessage(), e);
            }
        }
        newTx.executeWithoutResult(tx -> jdbc.sql(DELETE_AVATAR_ATTACHMENT)
                .param("id", attachmentId)
                .param("user_id", userId)
                .update());
    }

    // =========================================================================
    // Step 4: External (Multica Cloud)
    // =========================================================================

    private void runExternalStep(UUID userId, DeletionReport report) {
        if (report.cloud == null || report.cloud.isEmpty() || "failed".equals(report.cloud)) {
            if (!cloudClient.enabled()) {
                report.cloud = "skipped";
                return;
            }
            try {
                CloudResponse resp = cloudClient.request(CloudRequest.builder("POST", "/api/v1/users/" + userId + "/deleted")
                        .op("account_deletion")
                        .timeout(CloudClient.INTERNAL_TIMEOUT)
                        .maxResponseBodyBytes(CloudClient.INTERNAL_MAX_RESPONSE_BODY_BYTES)
                        .userId(userId.toString())
                        .body("{}".getBytes(StandardCharsets.UTF_8))
                        .build());
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    report.cloud = "failed";
                    throw new IllegalStateException("multica-cloud status " + resp.statusCode());
                }
                report.cloud = "notified";
            } catch (CloudClientException e) {
                report.cloud = "failed";
                throw new IllegalStateException("multica-cloud: " + e.getMessage(), e);
            }
        }
    }

    private List<String> resolveStorageKeysWithThumbnails(List<String> urls) {
        if (objectStorage == null || urls == null || urls.isEmpty()) {
            return List.of();
        }
        List<String> keys = new ArrayList<>();
        for (String u : urls) {
            String key = objectStorage.keyFromUrl(u);
            if (key == null || key.isEmpty()) {
                continue;
            }
            keys.add(key);
            ThumbnailService.thumbnailKey(key).ifPresent(keys::add);
        }
        return keys;
    }

    private static UUID parseAttachmentIdFromKey(String key) {
        int slash = key.lastIndexOf('/');
        String file = slash >= 0 ? key.substring(slash + 1) : key;
        int dot = file.indexOf('.');
        String stem = dot >= 0 ? file.substring(0, dot) : file;
        if (stem.length() >= 36) {
            try {
                return UUID.fromString(stem.substring(0, 36));
            } catch (IllegalArgumentException ignored) {
            }
        }
        return null;
    }

    private DeletionReport parseReport(String raw) {
        if (raw != null && !raw.isBlank()) {
            try {
                DeletionReport parsed = json.readValue(raw, DeletionReport.class);
                if (parsed != null) {
                    if (parsed.plannedWorkspaceDeletes == null) parsed.plannedWorkspaceDeletes = new ArrayList<>();
                    if (parsed.workspacesDeleted == null) parsed.workspacesDeleted = new ArrayList<>();
                    if (parsed.workspacesLeft == null) parsed.workspacesLeft = new ArrayList<>();
                    if (parsed.workspacesUnresolved == null) parsed.workspacesUnresolved = new ArrayList<>();
                    if (parsed.ownersPromoted == null) parsed.ownersPromoted = new ArrayList<>();
                    if (parsed.pendingAvatarUrl == null) parsed.pendingAvatarUrl = "";
                    if (parsed.cloud == null) parsed.cloud = "";
                    return parsed;
                }
            } catch (Exception ignored) {
            }
        }
        return new DeletionReport();
    }

    private String serializeReport(DeletionReport report) {
        try {
            return json.writeValueAsString(report);
        } catch (Exception e) {
            return "{}";
        }
    }
}
