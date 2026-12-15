package ai.multica.server.workspaces;

import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.workspaces.WorkspaceEntitlementService.MemberLimitCheck;
import ai.multica.server.workspaces.WorkspaceEntitlementService.OverLimitAttempt;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import ai.multica.server.workspaces.WorkspaceModels.MemberView;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Single-transaction member departure and demotion-to-guest revocation engine matching Go's
 * {@code workspace_revoke.go} and {@code internal/service/member_departure.go}.
 */
@Service
class MemberRevocationService {
    private static final Logger LOG = LoggerFactory.getLogger(MemberRevocationService.class);

    private static final SqlcQueries MEMBER_SQL = SqlcQueries.load("member.sql");
    private static final SqlcQueries PROJECT_MEMBER_SQL = SqlcQueries.load("project_member.sql");
    private static final SqlcQueries PROJECT_SUBSCRIBER_SQL = SqlcQueries.load("project_subscriber.sql");
    private static final SqlcQueries SEARCH_SQL = SqlcQueries.load("search_index.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");
    private static final SqlcQueries CHAT_SUPPLEMENT_SQL = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries RUNTIME_SQL = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries DOC_SQL = SqlcQueries.load("doc.sql");
    private static final SqlcQueries TASK_TOKEN_SQL = SqlcQueries.load("task_token.sql");
    private static final SqlcQueries AUTOPILOT_SQL = SqlcQueries.load("autopilot.sql");
    private static final SqlcQueries WAKEUP_SQL = SqlcQueries.load("wakeup.sql");
    private static final SqlcQueries CHAT_WAKEUP_SQL = SqlcQueries.load("chat_wakeup.sql");
    private static final SqlcQueries CHANNEL_SQL = SqlcQueries.load("channel.sql");
    private static final SqlcQueries INV_TARGET_SQL = SqlcQueries.load("agent_invocation_target.sql");
    private static final SqlcQueries QUICK_ACTION_SQL = SqlcQueries.load("quick_action.sql");
    private static final SqlcQueries ISSUE_VIEW_SQL = SqlcQueries.load("issue_view.sql");
    private static final SqlcQueries SUBSCRIBER_SQL = SqlcQueries.load("subscriber.sql");
    private static final SqlcQueries SQUAD_SQL = SqlcQueries.load("squad.sql");
    private static final SqlcQueries CONNECTED_APPS_SQL = SqlcQueries.load("connected_apps.sql");

    private static final String LOCK_WORKSPACE_OWNERS = MEMBER_SQL.statement("LockWorkspaceOwners", "workspace_id");
    private static final String GET_MEMBER_FOR_UPDATE = MEMBER_SQL.statement("GetMemberForUpdate", "id");
    private static final String LIST_MEMBERS = MEMBER_SQL.statement("ListMembers", "workspace_id");
    private static final String UPDATE_MEMBER_ROLE = MEMBER_SQL.statement("UpdateMemberRole", "id", "role");
    private static final String DELETE_MEMBER = MEMBER_SQL.statement("DeleteMember", "id");

    private static final String LIST_HIDDEN_PROJECTS_FOR_USER =
            PROJECT_MEMBER_SQL.statement("ListHiddenProjectIDsForUser");
    private static final String REMOVE_USER_FROM_PROJECTS_EXCEPT =
            PROJECT_MEMBER_SQL.statement("RemoveUserFromProjectsExcept");
    private static final String ADD_USER_TO_PROJECTS = PROJECT_MEMBER_SQL.statement("AddUserToProjects");
    private static final String DELETE_PROJECT_MEMBERS_BY_USER =
            PROJECT_MEMBER_SQL.statement("DeleteProjectMembersByUser");
    private static final String DELETE_PROJECT_SUBSCRIBERS_BY_USER =
            PROJECT_SUBSCRIBER_SQL.statement("DeleteProjectSubscribersByUser");
    private static final String MARK_SEARCH_ACCESS_CHANGED = SEARCH_SQL.statement("MarkSearchAccessChanged");

    private static final String LOCK_RUNTIME_SHARE_MEMBER_REMOVAL =
            RUNTIME_SQL.statement("LockRuntimeShareMemberRemoval", "workspace_id", "user_id");
    private static final String LIST_SHARED_RUNTIMES_FOR_UPDATE =
            RUNTIME_SQL.statement("ListSharedAgentRuntimesForUpdate", "workspace_id", "user_id");
    private static final String UPDATE_RUNTIME_VISIBILITY =
            RUNTIME_SQL.statement("UpdateAgentRuntimeVisibility", "id", "visibility", "shared_with");
    private static final String LIST_NON_OWNER_AGENTS_FOR_UPDATE =
            AGENT_SQL.statement("ListNonOwnerAgentsByRuntimeForUpdate");
    private static final String LOCK_RUNTIME_REVOCATION_CHATS =
            RUNTIME_SQL.statement("LockRuntimeRevocationChatSessions", "runtime_id", "runtime_owner_id", "shared_with");
    private static final String LIST_NON_OWNER_ACTIVE_TASKS_FOR_UPDATE =
            RUNTIME_SQL.statement("ListNonOwnerActiveTasksByRuntimeForUpdate", "runtime_id", "runtime_owner_id", "shared_with");
    private static final String CANCEL_NON_OWNER_TASKS_BY_RUNTIME =
            RUNTIME_SQL.statement("CancelNonOwnerTasksByRuntime", "runtime_id", "runtime_owner_id", "shared_with", "failure_reason");
    private static final String UNBIND_NON_OWNER_AGENTS =
            RUNTIME_SQL.statement("UnbindNonOwnerAgentsFromRuntime", "runtime_id", "runtime_owner_id", "shared_with");

    private static final String SETTLE_TERMINAL_SUPPLEMENTS =
            SUPPLEMENT_SQL.statement("SettleTerminalTaskSupplements");
    private static final String SETTLE_DELEGATED_FAILURE_RECOVERIES =
            AGENT_SQL.statement("SettleDelegatedFailureRecoveriesForTask");
    private static final String ADVANCE_CANCELLED_CHAT_SESSION_POINTER =
            CHAT_SQL.statement("AdvanceCancelledChatSessionPointer");
    private static final String WITHDRAW_CHAT_SUPPLEMENTS_BY_TASKS =
            CHAT_SUPPLEMENT_SQL.statement("WithdrawChatTaskSupplementsByTasks", "task_ids");
    private static final String DELETE_TASK_TOKENS_BY_TASK =
            TASK_TOKEN_SQL.statement("DeleteTaskTokensByTask", "task_id");
    private static final String DELETE_PRIVATE_DOCS_BY_OWNER =
            DOC_SQL.statement("DeletePrivateDocsByOwner", "workspace_id", "owner_id");
    private static final String CANCEL_TASKS_STARTED_BY_MEMBER =
            RUNTIME_SQL.statement("CancelAgentTasksStartedByMember");
    private static final String TRANSFER_PRODUCT_AGENTS_OWNER =
            AGENT_SQL.statement("TransferProductAgentsOwner");
    private static final String PAUSE_AUTOPILOTS_BY_CREATOR =
            AUTOPILOT_SQL.statement("PauseAutopilotsByCreator");
    private static final String DISABLE_ISSUE_WAKEUPS_BY_CREATOR =
            WAKEUP_SQL.statement("DisableIssueWakeupsByCreator");
    private static final String END_ACTIVE_CHAT_WAKEUPS_FOR_REQUESTER =
            CHAT_WAKEUP_SQL.statement("EndActiveChatWakeupsForRequester");
    private static final String DELETE_CHANNEL_BINDINGS_BY_MEMBER =
            CHANNEL_SQL.statement("DeleteChannelUserBindingsByWorkspaceMember", "workspace_id", "multica_user_id");
    private static final String DELETE_INVOCATION_TARGETS_BY_MEMBER =
            INV_TARGET_SQL.statement("DeleteAgentInvocationTargetsByMember");
    private static final String DELETE_PRIVATE_QUICK_ACTIONS_BY_CREATOR =
            QUICK_ACTION_SQL.statement("DeletePrivateQuickActionsByCreator", "workspace_id", "created_by_id");
    private static final String DELETE_PRIVATE_ISSUE_VIEWS_BY_OWNER =
            ISSUE_VIEW_SQL.statement("DeletePrivateIssueViewsByOwner", "workspace_id", "owner_id");
    private static final String DELETE_ISSUE_VIEW_PREFS_BY_USER =
            ISSUE_VIEW_SQL.statement("DeleteIssueViewPreferencesByUser", "workspace_id", "user_id");
    private static final String DELETE_SUBSCRIPTIONS_BY_MEMBER =
            SUBSCRIBER_SQL.statement("DeleteSubscriptionsByMember", "workspace_id", "user_id");
    private static final String DELETE_AUTOPILOT_SUBSCRIBERS_BY_MEMBER =
            AUTOPILOT_SQL.statement("DeleteAutopilotSubscribersByMember");
    private static final String DELETE_AUTOPILOT_COLLABORATORS_BY_MEMBER =
            AUTOPILOT_SQL.statement("DeleteAutopilotCollaboratorsByMember");
    private static final String DELETE_SQUAD_MEMBERS_BY_MEMBER =
            SQUAD_SQL.statement("DeleteSquadMembersByMember");
    private static final String CANCEL_PENDING_APP_REQUESTS_FOR_APPROVER =
            CONNECTED_APPS_SQL.statement("CancelPendingAppActionRequestsForApprover", "workspace_id", "approver_user_id");

    record RevocationOutcome(
            MemberView updatedMember,
            UUID memberReleaseToken,
            List<String> revokedDaemonTokenHashes,
            List<TaskRecord> cancelledTasks,
            List<UUID> archivedAgentIds,
            List<UUID> unboundAgentIds,
            List<UUID> deletedPrivateDocIds) {}

    private record OwnedRuntime(UUID id, String daemonId) {}
    private record SharedRuntimeRow(UUID id, UUID ownerId, String visibility, List<UUID> sharedWith) {}

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final WorkspaceEntitlementService entitlements;
    private final TaskQueueService taskQueue;
    private final CredentialCacheInvalidator cacheInvalidator;
    private final CollabRevalidator collab;
    private final ApplicationEventPublisher events;

    MemberRevocationService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            WorkspaceEntitlementService entitlements,
            TaskQueueService taskQueue,
            CredentialCacheInvalidator cacheInvalidator,
            CollabRevalidator collab,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.entitlements = entitlements;
        this.taskQueue = taskQueue;
        this.cacheInvalidator = cacheInvalidator;
        this.collab = collab;
        this.events = events;
    }

    void revokeAndRemoveMember(
            UUID workspaceId,
            UUID targetUserId,
            UUID targetMemberId,
            UUID actorUserId,
            String lastOwnerMessage) {
        RevocationOutcome outcome = executeRevocation(
                workspaceId,
                targetUserId,
                targetMemberId,
                actorUserId,
                null,
                null,
                null,
                true,
                lastOwnerMessage);
        runPostCommitEffects(workspaceId, targetUserId, targetMemberId, actorUserId, outcome, false);
    }

    MemberView revokeAndDemoteToGuest(
            UUID workspaceId,
            UUID targetUserId,
            UUID targetMemberId,
            UUID actorUserId,
            List<UUID> guestProjects,
            String expectedFromRole,
            MemberLimitCheck guestLimit,
            boolean releaseSeat,
            String lastOwnerMessage) {
        RevocationOutcome outcome = executeRevocation(
                workspaceId,
                targetUserId,
                targetMemberId,
                actorUserId,
                guestProjects,
                expectedFromRole,
                guestLimit,
                releaseSeat,
                lastOwnerMessage);
        runPostCommitEffects(workspaceId, targetUserId, targetMemberId, actorUserId, outcome, true);
        return outcome.updatedMember();
    }

    private RevocationOutcome executeRevocation(
            UUID workspaceId,
            UUID targetUserId,
            UUID targetMemberId,
            UUID actorUserId,
            List<UUID> guestProjects,
            String expectedFromRole,
            MemberLimitCheck guestLimit,
            boolean releaseSeat,
            String lastOwnerMessage) {
        boolean demote = guestProjects != null;
        final OverLimitAttempt[] observedHolder = new OverLimitAttempt[1];

        RevocationOutcome outcome = transactions.execute(tx -> {
            // 1. Admission lock first (for demote-to-guest).
            if (demote && guestLimit != null) {
                guestLimit.lockInTx();
            }

            // 2. Subscriber advisory lock:hashtextextended(workspace_id || ':' || user_id, 0).
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")
                    .param("key", workspaceId + ":" + targetUserId)
                    .query((rs, row) -> true)
                    .single();

            // 3. Owner protection under FOR UPDATE lock on all owner rows in id order.
            List<UUID> ownerMemberIds = jdbc.sql(LOCK_WORKSPACE_OWNERS)
                    .param("workspace_id", workspaceId)
                    .query(UUID.class)
                    .list();
            if (ownerMemberIds.contains(targetMemberId) && ownerMemberIds.size() <= 1) {
                throw HttpFailure.error(400, lastOwnerMessage);
            }

            // 4. Re-check member row FOR UPDATE when demoting and evaluate guest limit.
            if (demote) {
                String currentRole = jdbc.sql(GET_MEMBER_FOR_UPDATE)
                        .param("id", targetMemberId)
                        .query((rs, row) -> rs.getString("role"))
                        .optional()
                        .orElseThrow(() -> HttpFailure.error(404, "member not found"));
                if (expectedFromRole != null && !expectedFromRole.equals(currentRole)) {
                    throw HttpFailure.coded(
                            409,
                            "member role changed concurrently; refresh and try again",
                            "member_role_changed");
                }
                if (guestLimit != null) {
                    observedHolder[0] = guestLimit.admitInTx();
                }
            }

            // 5. Lock member row for runtime sharing protocol.
            jdbc.sql(LOCK_RUNTIME_SHARE_MEMBER_REMOVAL)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .query(UUID.class)
                    .optional();

            // 6. Owned runtimes teardown.
            List<OwnedRuntime> ownedRuntimes = jdbc.sql("""
                    SELECT id, daemon_id FROM agent_runtime
                    WHERE workspace_id = :ws AND owner_id = :owner
                    ORDER BY created_at ASC
                    """)
                    .param("ws", workspaceId)
                    .param("owner", targetUserId)
                    .query((rs, row) -> new OwnedRuntime(
                            rs.getObject("id", UUID.class),
                            rs.getString("daemon_id")))
                    .list();

            List<UUID> archivedAgents = new ArrayList<>();
            List<TaskRecord> cancelledTasks = new ArrayList<>();
            List<String> daemonTokenHashes = new ArrayList<>();

            if (!ownedRuntimes.isEmpty()) {
                List<UUID> runtimeIds = ownedRuntimes.stream().map(OwnedRuntime::id).toList();
                List<String> daemonIds = ownedRuntimes.stream()
                        .map(OwnedRuntime::daemonId)
                        .filter(d -> d != null && !d.isEmpty())
                        .distinct()
                        .toList();

                List<UUID> runtimeArchivedAgents = jdbc.sql("""
                        UPDATE agent
                        SET archived_at = now(), archived_by = :archived_by, updated_at = now()
                        WHERE runtime_id = ANY(:runtime_ids) AND archived_at IS NULL AND kind = 'user'
                        RETURNING id
                        """)
                        .param("archived_by", actorUserId, Types.OTHER)
                        .param("runtime_ids", new SqlArrayValue("uuid", runtimeIds.toArray()))
                        .query(UUID.class)
                        .list();
                archivedAgents.addAll(runtimeArchivedAgents);

                List<TaskRecord> runtimeCancelled = cancelTasksByRuntimeOrAgentInTx(runtimeIds, runtimeArchivedAgents);
                cancelledTasks.addAll(runtimeCancelled);
                withdrawAndSettleTasksInTx(runtimeCancelled);

                jdbc.sql("""
                        UPDATE agent_runtime
                        SET status = 'offline', last_seen_at = NULL, updated_at = now()
                        WHERE id = ANY(:runtime_ids) AND status != 'offline'
                        """)
                        .param("runtime_ids", new SqlArrayValue("uuid", runtimeIds.toArray()))
                        .update();

                if (!daemonIds.isEmpty()) {
                    daemonTokenHashes.addAll(jdbc.sql("""
                            DELETE FROM daemon_token
                            WHERE workspace_id = :ws AND daemon_id = ANY(:daemon_ids)
                            RETURNING token_hash
                            """)
                            .param("ws", workspaceId)
                            .param("daemon_ids", new SqlArrayValue("text", daemonIds.toArray()))
                            .query(String.class)
                            .list());
                }
            }

            // 7. Retire member assets across workspace (owned agents elsewhere, started tasks,
            // product agent transfer to heir, autopilots, issue/chat wakeups).
            UUID heir = pickMemberAssetHeir(workspaceId, targetUserId, actorUserId);

            List<UUID> ownerArchivedAgents = jdbc.sql("""
                    UPDATE agent
                    SET archived_at = now(), archived_by = :archived_by, updated_at = now()
                    WHERE workspace_id = :ws AND owner_id = :owner AND archived_at IS NULL AND kind = 'user'
                    RETURNING id
                    """)
                    .param("archived_by", actorUserId, Types.OTHER)
                    .param("ws", workspaceId)
                    .param("owner", targetUserId)
                    .query(UUID.class)
                    .list();
            archivedAgents.addAll(ownerArchivedAgents);

            List<TaskRecord> retiredTasks = new ArrayList<>();
            if (!ownerArchivedAgents.isEmpty()) {
                retiredTasks.addAll(cancelTasksByRuntimeOrAgentInTx(List.of(), ownerArchivedAgents));
            }
            retiredTasks.addAll(jdbc.sql(CANCEL_TASKS_STARTED_BY_MEMBER)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .query((rs, row) -> TaskRecord.fromResultSet(rs))
                    .list());
            if (!retiredTasks.isEmpty()) {
                cancelledTasks.addAll(retiredTasks);
                withdrawAndSettleTasksInTx(retiredTasks);
            }

            if (heir != null && !heir.equals(targetUserId)) {
                jdbc.sql(TRANSFER_PRODUCT_AGENTS_OWNER)
                        .param("new_owner_id", heir)
                        .param("workspace_id", workspaceId)
                        .param("owner_id", targetUserId)
                        .query((rs, row) -> true)
                        .list();
            }

            jdbc.sql(PAUSE_AUTOPILOTS_BY_CREATOR)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .query((rs, row) -> true)
                    .list();

            jdbc.sql(DISABLE_ISSUE_WAKEUPS_BY_CREATOR)
                    .param("workspace_id", workspaceId)
                    .param("created_by", targetUserId)
                    .update();

            jdbc.sql(END_ACTIVE_CHAT_WAKEUPS_FOR_REQUESTER)
                    .param("workspace_id", workspaceId)
                    .param("requester_id", targetUserId)
                    .update();

            // 8. FK-free workspace member cleanups.
            jdbc.sql(DELETE_CHANNEL_BINDINGS_BY_MEMBER)
                    .param("workspace_id", workspaceId)
                    .param("multica_user_id", targetUserId)
                    .update();
            jdbc.sql(DELETE_INVOCATION_TARGETS_BY_MEMBER)
                    .param("workspace_id", workspaceId)
                    .param("target_id", targetUserId)
                    .update();
            jdbc.sql(DELETE_PRIVATE_QUICK_ACTIONS_BY_CREATOR)
                    .param("workspace_id", workspaceId)
                    .param("created_by_id", targetUserId)
                    .update();
            jdbc.sql(DELETE_PRIVATE_ISSUE_VIEWS_BY_OWNER)
                    .param("workspace_id", workspaceId)
                    .param("owner_id", targetUserId)
                    .update();
            jdbc.sql(DELETE_ISSUE_VIEW_PREFS_BY_USER)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .update();

            List<UUID> deletedPrivateDocIds = jdbc.sql(DELETE_PRIVATE_DOCS_BY_OWNER)
                    .param("workspace_id", workspaceId)
                    .param("owner_id", targetUserId)
                    .query(UUID.class)
                    .list();

            jdbc.sql(DELETE_SUBSCRIPTIONS_BY_MEMBER)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .update();
            jdbc.sql(DELETE_AUTOPILOT_SUBSCRIBERS_BY_MEMBER)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .update();
            jdbc.sql(DELETE_AUTOPILOT_COLLABORATORS_BY_MEMBER)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .update();
            jdbc.sql(DELETE_SQUAD_MEMBERS_BY_MEMBER)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .update();
            jdbc.sql(CANCEL_PENDING_APP_REQUESTS_FOR_APPROVER)
                    .param("workspace_id", workspaceId)
                    .param("approver_user_id", targetUserId)
                    .query((rs, row) -> true)
                    .list();

            // 9. Seat capacity outbox release when a full member leaves or demotes to guest.
            UUID memberReleaseToken = null;
            if (releaseSeat) {
                memberReleaseToken = entitlements.enqueueMemberSeatReleaseInTx(workspaceId, targetMemberId);
            }

            // 10. Shared runtimes revocation (FOR NO KEY UPDATE via ListSharedAgentRuntimesForUpdate).
            List<SharedRuntimeRow> sharedRuntimes = jdbc.sql(LIST_SHARED_RUNTIMES_FOR_UPDATE)
                    .param("workspace_id", workspaceId)
                    .param("user_id", targetUserId)
                    .query((rs, row) -> new SharedRuntimeRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("owner_id", UUID.class),
                            rs.getString("visibility"),
                            WorkspaceModels.readUuidArray(rs.getArray("shared_with"))))
                    .list();

            List<UUID> unboundAgents = new ArrayList<>();
            for (SharedRuntimeRow rt : sharedRuntimes) {
                List<UUID> updatedShared = rt.sharedWith().stream()
                        .filter(id -> !targetUserId.equals(id))
                        .toList();
                SqlArrayValue sharedArr = new SqlArrayValue("uuid", updatedShared.toArray());
                if ("public".equals(rt.visibility())) {
                    jdbc.sql(UPDATE_RUNTIME_VISIBILITY)
                            .param("id", rt.id())
                            .param("visibility", rt.visibility())
                            .param("shared_with", sharedArr)
                            .query((rs, row) -> true)
                            .optional();
                    continue;
                }
                jdbc.sql(LIST_NON_OWNER_AGENTS_FOR_UPDATE)
                        .param("runtime_id", rt.id())
                        .param("runtime_owner_id", rt.ownerId(), Types.OTHER)
                        .param("shared_with", sharedArr)
                        .query((rs, row) -> rs.getObject("id", UUID.class))
                        .list();
                jdbc.sql(LOCK_RUNTIME_REVOCATION_CHATS)
                        .param("runtime_id", rt.id())
                        .param("runtime_owner_id", rt.ownerId(), Types.OTHER)
                        .param("shared_with", sharedArr)
                        .query(UUID.class)
                        .list();
                jdbc.sql(LIST_NON_OWNER_ACTIVE_TASKS_FOR_UPDATE)
                        .param("runtime_id", rt.id())
                        .param("runtime_owner_id", rt.ownerId(), Types.OTHER)
                        .param("shared_with", sharedArr)
                        .query((rs, row) -> rs.getObject("id", UUID.class))
                        .list();

                jdbc.sql(UPDATE_RUNTIME_VISIBILITY)
                        .param("id", rt.id())
                        .param("visibility", rt.visibility())
                        .param("shared_with", sharedArr)
                        .query((rs, row) -> true)
                        .optional();

                List<TaskRecord> sharedCancelled = jdbc.sql(CANCEL_NON_OWNER_TASKS_BY_RUNTIME)
                        .param("runtime_id", rt.id())
                        .param("runtime_owner_id", rt.ownerId(), Types.OTHER)
                        .param("shared_with", sharedArr)
                        .param("failure_reason", "runtime_access_revoked")
                        .query((rs, row) -> TaskRecord.fromResultSet(rs))
                        .list();
                if (!sharedCancelled.isEmpty()) {
                    cancelledTasks.addAll(sharedCancelled);
                    withdrawAndSettleTasksInTx(sharedCancelled);
                }

                List<UUID> rtUnbound = jdbc.sql(UNBIND_NON_OWNER_AGENTS)
                        .param("runtime_id", rt.id())
                        .param("runtime_owner_id", rt.ownerId(), Types.OTHER)
                        .param("shared_with", sharedArr)
                        .query((rs, row) -> rs.getObject("id", UUID.class))
                        .list();
                unboundAgents.addAll(rtUnbound);
                if (!rtUnbound.isEmpty()) {
                    jdbc.sql("""
                            UPDATE autopilot
                            SET status = 'paused', updated_at = now()
                            WHERE assignee_id = ANY(:agent_ids) AND status = 'active'
                            """)
                            .param("agent_ids", new SqlArrayValue("uuid", rtUnbound.toArray()))
                            .update();
                }
            }

            // 11. Project memberships & subscriptions + final member row update/delete.
            MemberView updatedMember = null;
            if (demote) {
                List<UUID> keep = guestProjectsToKeepInTx(workspaceId, actorUserId, guestProjects);
                jdbc.sql(REMOVE_USER_FROM_PROJECTS_EXCEPT)
                        .param("workspace_id", workspaceId)
                        .param("user_id", targetUserId)
                        .param("keep_project_ids", new SqlArrayValue("uuid", keep.toArray()))
                        .update();
                if (!guestProjects.isEmpty()) {
                    jdbc.sql(ADD_USER_TO_PROJECTS)
                            .param("workspace_id", workspaceId)
                            .param("user_id", targetUserId)
                            .param("project_ids", new SqlArrayValue("uuid", guestProjects.toArray()))
                            .param("added_by", actorUserId, Types.OTHER)
                            .query((rs, row) -> true)
                            .list();
                }
                jdbc.sql(DELETE_PROJECT_SUBSCRIBERS_BY_USER)
                        .param("workspace_id", workspaceId)
                        .param("user_id", targetUserId)
                        .update();
                updatedMember = jdbc.sql(UPDATE_MEMBER_ROLE)
                        .param("id", targetMemberId)
                        .param("role", "guest")
                        .query((rs, row) -> MemberView.map(rs))
                        .single();
                jdbc.sql(MARK_SEARCH_ACCESS_CHANGED)
                        .param("workspace_id", workspaceId)
                        .param("user_id", targetUserId)
                        .update();
            } else {
                jdbc.sql(DELETE_PROJECT_MEMBERS_BY_USER)
                        .param("workspace_id", workspaceId)
                        .param("user_id", targetUserId)
                        .update();
                jdbc.sql(DELETE_PROJECT_SUBSCRIBERS_BY_USER)
                        .param("workspace_id", workspaceId)
                        .param("user_id", targetUserId)
                        .update();
                jdbc.sql(DELETE_MEMBER)
                        .param("id", targetMemberId)
                        .update();
            }

            return new RevocationOutcome(
                    updatedMember,
                    memberReleaseToken,
                    daemonTokenHashes,
                    cancelledTasks,
                    archivedAgents,
                    unboundAgents,
                    deletedPrivateDocIds);
        });

        if (observedHolder[0] != null) {
            entitlements.recordOverLimitAsync(observedHolder[0]);
        }
        return outcome;
    }

    List<UUID> guestProjectsToKeepInTx(UUID workspaceId, UUID operatorUserId, List<UUID> requestedProjects) {
        Set<UUID> keep = new LinkedHashSet<>(requestedProjects);
        if (operatorUserId != null) {
            List<UUID> hiddenFromOperator = jdbc.sql(LIST_HIDDEN_PROJECTS_FOR_USER)
                    .param("workspace_id", workspaceId)
                    .param("user_id", operatorUserId)
                    .query(UUID.class)
                    .list();
            keep.addAll(hiddenFromOperator);
        }
        return List.copyOf(keep);
    }

    private UUID pickMemberAssetHeir(UUID workspaceId, UUID departingUserId, UUID actorUserId) {
        record MemberRoleRow(UUID userId, String role) {}
        List<MemberRoleRow> members = jdbc.sql(LIST_MEMBERS)
                .param("workspace_id", workspaceId)
                .query((rs, row) -> new MemberRoleRow(rs.getObject("user_id", UUID.class), rs.getString("role")))
                .list();
        if (actorUserId != null && !actorUserId.equals(departingUserId)) {
            for (MemberRoleRow m : members) {
                if (actorUserId.equals(m.userId()) && ("owner".equals(m.role()) || "admin".equals(m.role()))) {
                    return actorUserId;
                }
            }
        }
        for (MemberRoleRow m : members) {
            if ("owner".equals(m.role()) && !departingUserId.equals(m.userId())) {
                return m.userId();
            }
        }
        return null;
    }

    private List<TaskRecord> cancelTasksByRuntimeOrAgentInTx(List<UUID> runtimeIds, List<UUID> agentIds) {
        if (runtimeIds.isEmpty() && agentIds.isEmpty()) {
            return List.of();
        }
        return jdbc.sql("""
                UPDATE agent_task_queue
                SET status = 'cancelled', completed_at = now()
                WHERE (runtime_id = ANY(:runtime_ids) OR agent_id = ANY(:agent_ids))
                  AND status IN ('queued', 'dispatched', 'running', 'deferred', 'waiting_local_directory')
                RETURNING *
                """)
                .param("runtime_ids", new SqlArrayValue("uuid", runtimeIds.toArray()))
                .param("agent_ids", new SqlArrayValue("uuid", agentIds.toArray()))
                .query((rs, row) -> TaskRecord.fromResultSet(rs))
                .list();
    }

    private void withdrawAndSettleTasksInTx(List<TaskRecord> cancelled) {
        if (cancelled.isEmpty()) {
            return;
        }
        Object[] taskIds = cancelled.stream().map(TaskRecord::id).toArray();
        jdbc.sql(WITHDRAW_CHAT_SUPPLEMENTS_BY_TASKS)
                .param("task_ids", new SqlArrayValue("uuid", taskIds))
                .update();
        jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                .param("task_ids", new SqlArrayValue("uuid", taskIds))
                .update();
        for (TaskRecord task : cancelled) {
            if (!task.deliveredCommentIds().isEmpty()) {
                jdbc.sql(SETTLE_DELEGATED_FAILURE_RECOVERIES)
                        .param("task_id", task.id())
                        .update();
            }
            if (task.chatSessionId() != null) {
                jdbc.sql(ADVANCE_CANCELLED_CHAT_SESSION_POINTER)
                        .param("task_id", task.id())
                        .update();
            }
        }
    }

    private void runPostCommitEffects(
            UUID workspaceId,
            UUID targetUserId,
            UUID targetMemberId,
            UUID actorUserId,
            RevocationOutcome outcome,
            boolean demote) {
        cacheInvalidator.invalidateDaemonTokenHashes(outcome.revokedDaemonTokenHashes());

        if (outcome.memberReleaseToken() != null) {
            entitlements.settleMemberReleaseBestEffort(workspaceId, outcome.memberReleaseToken(), targetMemberId);
        }

        for (UUID docId : outcome.deletedPrivateDocIds()) {
            try {
                taskQueue.cancelTasksForDoc(docId);
            } catch (Exception e) {
                LOG.warn("Failed to cancel private doc tasks for deleted doc {}", docId);
            }
            collab.revalidateDoc(workspaceId, docId, true);
        }

        Set<UUID> touchedAgents = new LinkedHashSet<>();
        for (TaskRecord task : outcome.cancelledTasks()) {
            try {
                jdbc.sql(DELETE_TASK_TOKENS_BY_TASK).param("task_id", task.id()).update();
            } catch (Exception ignored) {
                // Best-effort token cleanup.
            }
            touchedAgents.add(task.agentId());
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("task_id", task.id().toString());
            payload.put("agent_id", task.agentId().toString());
            if (task.issueId() != null) {
                payload.put("issue_id", task.issueId().toString());
            }
            if (task.chatSessionId() != null) {
                payload.put("chat_session_id", task.chatSessionId().toString());
            }
            payload.put("status", task.status());
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent("task:cancelled", workspaceId, "member", actorUserId, payload, null));
        }
        for (UUID agentId : touchedAgents) {
            try {
                taskQueue.reconcileAgentStatus(agentId);
            } catch (Exception e) {
                LOG.debug("Failed to reconcile agent status for {}", agentId);
            }
        }
        for (UUID agentId : outcome.archivedAgentIds()) {
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "agent:archived",
                            workspaceId,
                            "member",
                            actorUserId,
                            Map.of("agent_id", agentId.toString()),
                            null));
        }

        collab.revalidateMember(workspaceId, targetUserId, !demote);
    }
}
