package ai.multica.server.workspaces;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Two-phase workspace teardown engine shared by {@code DELETE /api/workspaces/{id}} and
 * {@code AccountDeletionCleanupRunner}. Runs Qoder drain verification, batched task/feed purge,
 * fenced atomic row deletion + object-purge ledger insert, and post-commit S3/Redis/collab cleanup.
 */
@Service
class WorkspaceTeardownService {
    private static final Logger LOG = LoggerFactory.getLogger(WorkspaceTeardownService.class);

    private static final int OWNER_PAGE_SIZE = 500;
    private static final int TASK_PAGE_SIZE = 500;
    private static final int VERIFY_PASSES = 3;

    private static final SqlcQueries WS_SQL = SqlcQueries.load("workspace.sql");
    private static final SqlcQueries DEL_SQL = SqlcQueries.load("workspace_delete.sql");
    private static final String LIST_MEMBERS = SqlcQueries.load("member.sql").statement("ListMembers", "workspace_id");
    private static final SqlcQueries SEAT_SQL = SqlcQueries.load("seat_capacity.sql");
    private static final SqlcQueries SEARCH_SQL = SqlcQueries.load("search_index.sql");
    private static final SqlcQueries STATUS_SQL = SqlcQueries.load("issue_status.sql");
    private static final SqlcQueries WORKFLOW_SQL = SqlcQueries.load("issue_workflow.sql");
    private static final SqlcQueries SOURCE_CTX_SQL = SqlcQueries.load("source_context.sql");
    private static final SqlcQueries ATTACHMENT_SQL = SqlcQueries.load("attachment.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");
    private static final SqlcQueries CHAT_SUPPLEMENT_SQL = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries CHAT_PIN_SQL = SqlcQueries.load("chat_pinned_agent.sql");
    private static final SqlcQueries DOC_SQL = SqlcQueries.load("doc.sql");
    private static final SqlcQueries PURGE_SQL = SqlcQueries.load("workspace_object_purge.sql");

    private static final String LOCK_WORKSPACE_FOR_DELETE = WS_SQL.statement("LockWorkspaceForDelete", "id");
    private static final String DELETE_WORKSPACE = WS_SQL.statement("DeleteWorkspace", "id");
    private static final String LOCK_CHAT_SESSIONS_BY_WORKSPACE =
            CHAT_SQL.statement("LockChatSessionsByWorkspace", "workspace_id");

    private static final String SET_TEARDOWN_MODE = DEL_SQL.statement("SetWorkspaceTeardownMode");
    private static final String LOCK_TASK_OWNER_AGENTS = DEL_SQL.statement("LockWorkspaceTaskOwnerAgents", "workspace_id");
    private static final String LOCK_TASK_OWNER_ISSUES = DEL_SQL.statement("LockWorkspaceTaskOwnerIssues", "workspace_id");
    private static final String LOCK_TASK_OWNER_RUNTIMES =
            DEL_SQL.statement("LockWorkspaceTaskOwnerRuntimes", "workspace_id");

    private static final String LIST_AGENT_FIRST_PAGE =
            DEL_SQL.statement("ListWorkspaceAgentIDFirstPage", "workspace_id", "row_limit");
    private static final String LIST_AGENT_PAGE =
            DEL_SQL.statement("ListWorkspaceAgentIDPage", "workspace_id", "cursor", "row_limit");
    private static final String LIST_ISSUE_FIRST_PAGE =
            DEL_SQL.statement("ListWorkspaceIssueIDFirstPage", "workspace_id", "row_limit");
    private static final String LIST_ISSUE_PAGE =
            DEL_SQL.statement("ListWorkspaceIssueIDPage", "workspace_id", "cursor", "row_limit");
    private static final String LIST_RUNTIME_FIRST_PAGE =
            DEL_SQL.statement("ListWorkspaceRuntimeIDFirstPage", "workspace_id", "row_limit");
    private static final String LIST_RUNTIME_PAGE =
            DEL_SQL.statement("ListWorkspaceRuntimeIDPage", "workspace_id", "cursor", "row_limit");

    private static final String LIST_TASKS_BY_AGENT_FIRST =
            DEL_SQL.statement("ListTaskIDsByAgentFirstPage", "owner_id", "row_limit");
    private static final String LIST_TASKS_BY_AGENT_PAGE =
            DEL_SQL.statement("ListTaskIDsByAgentPage", "owner_id", "cursor", "row_limit");
    private static final String LIST_TASKS_BY_ISSUE_FIRST =
            DEL_SQL.statement("ListTaskIDsByIssueFirstPage", "owner_id", "row_limit");
    private static final String LIST_TASKS_BY_ISSUE_PAGE =
            DEL_SQL.statement("ListTaskIDsByIssuePage", "owner_id", "cursor", "row_limit");
    private static final String LIST_TASKS_BY_RUNTIME_FIRST =
            DEL_SQL.statement("ListTaskIDsByRuntimeFirstPage", "owner_id", "row_limit");
    private static final String LIST_TASKS_BY_RUNTIME_PAGE =
            DEL_SQL.statement("ListTaskIDsByRuntimePage", "owner_id", "cursor", "row_limit");

    private static final String DETACH_TASK_BATCH = DEL_SQL.statement("DetachTaskBatchReferences", "task_ids");
    private static final String DELETE_TASK_BATCH = DEL_SQL.statement("DeleteTaskBatch", "task_ids");
    private static final String DELETE_ISSUE_FEED_BATCH =
            DEL_SQL.statement("DeleteWorkspaceIssueFeedBatch", "issue_ids", "workspace_id");

    private static final String PREPARE_LINKS = DEL_SQL.statement("PrepareWorkspaceDeletionLinks", "workspace_id");
    private static final String DELETE_CHAT_SUPPLEMENTS =
            CHAT_SUPPLEMENT_SQL.statement("DeleteChatTaskSupplementsByWorkspace", "workspace_id");
    private static final String DELETE_CHAT_PINS =
            CHAT_PIN_SQL.statement("DeleteChatPinnedAgentsByWorkspace", "workspace_id");
    private static final String DELETE_LEAF_DATA = DEL_SQL.statement("DeleteWorkspaceLeafData", "workspace_id");
    private static final String DELETE_AUTOPILOT_RUNS =
            DEL_SQL.statement("DeleteWorkspaceAutopilotRuns", "workspace_id");
    private static final String DELETE_AUTOPILOT_QUOTA_RESERVATIONS =
            DEL_SQL.statement("DeleteWorkspaceAutopilotQuotaReservations", "workspace_id");
    private static final String DELETE_AUTOPILOT_QUOTA_PERIODS =
            DEL_SQL.statement("DeleteWorkspaceAutopilotQuotaPeriods", "workspace_id");
    private static final String DELETE_APP_TOOL_CALL_QUOTA_PERIODS =
            DEL_SQL.statement("DeleteWorkspaceAppToolCallQuotaPeriods", "workspace_id");
    private static final String DELETE_LIMIT_OVERAGES =
            DEL_SQL.statement("DeleteWorkspaceEntitlementLimitOverages", "workspace_id");
    private static final String DELETE_FEATURE_ATTEMPTS =
            DEL_SQL.statement("DeleteWorkspaceEntitlementFeatureAttempts", "workspace_id");
    private static final String DELETE_DASHBOARD_VIEWS =
            DEL_SQL.statement("DeleteWorkspaceDashboardRangeViews", "workspace_id");
    private static final String DELETE_CHAT_MESSAGES =
            DEL_SQL.statement("DeleteWorkspaceChatMessages", "workspace_id");
    private static final String DELETE_COMMUNICATION_ROOTS =
            DEL_SQL.statement("DeleteWorkspaceCommunicationRoots", "workspace_id");
    private static final String DELETE_COMMENTS = DEL_SQL.statement("DeleteWorkspaceComments", "workspace_id");
    private static final String DELETE_SEARCH_CHANGES =
            SEARCH_SQL.statement("DeleteWorkspaceSearchIndexChanges", "workspace_id");
    private static final String DELETE_SEARCH_ACCESS =
            SEARCH_SQL.statement("DeleteWorkspaceMemberSearchAccess", "workspace_id");

    private static final String LIST_SOURCE_CONTEXT_ATTACHMENT_URLS =
            ATTACHMENT_SQL.statement("ListSourceContextAttachmentURLsByWorkspace");
    private static final String LIST_SOURCE_CONTEXT_INTENT_URLS =
            SOURCE_CTX_SQL.statement("ListSourceContextObjectIntentURLsByWorkspace");
    private static final String DELETE_SOURCE_CONTEXT_ATTACHMENTS =
            ATTACHMENT_SQL.statement("DeleteSourceContextAttachmentsByWorkspace");
    private static final String DELETE_SOURCE_CONTEXTS =
            SOURCE_CTX_SQL.statement("DeleteIssueSourceContextsForWorkspace");

    private static final String DELETE_ISSUE_ROOTS = DEL_SQL.statement("DeleteWorkspaceIssueRoots", "workspace_id");
    private static final String DELETE_ISSUE_STATUSES =
            STATUS_SQL.statement("DeleteIssueStatusEntriesForWorkspace");
    private static final String DELETE_ISSUE_WORKFLOWS =
            WORKFLOW_SQL.statement("DeleteIssueWorkflowsForWorkspace");
    private static final String DELETE_DOCS = DOC_SQL.statement("DeleteWorkspaceDocs");
    private static final String DELETE_AUTOPILOT_CHILDREN =
            DEL_SQL.statement("DeleteWorkspaceAutopilotChildren", "workspace_id");
    private static final String DELETE_AUTOPILOTS = DEL_SQL.statement("DeleteWorkspaceAutopilots", "workspace_id");
    private static final String DELETE_PULL_REQUESTS = DEL_SQL.statement("DeleteWorkspacePullRequests", "workspace_id");
    private static final String DELETE_CONNECTIONS = DEL_SQL.statement("DeleteWorkspaceConnections", "workspace_id");
    private static final String DELETE_SQUADS_SKILLS =
            DEL_SQL.statement("DeleteWorkspaceSquadsAndSkills", "workspace_id");
    private static final String DELETE_PLUGIN_DATA = DEL_SQL.statement("DeleteWorkspacePluginData", "workspace_id");
    private static final String DELETE_AGENTS = DEL_SQL.statement("DeleteWorkspaceAgents", "workspace_id");
    private static final String DELETE_RUNTIMES_PROJECTS =
            DEL_SQL.statement("DeleteWorkspaceRuntimesAndProjects", "workspace_id");
    private static final String DELETE_ADMINISTRATION =
            DEL_SQL.statement("DeleteWorkspaceAdministration", "workspace_id");
    private static final String DELETE_WORKSPACE_PATS =
            DEL_SQL.statement("DeleteWorkspacePersonalAccessTokens", "workspace_id");
    private static final String DELETE_MCP_OAUTH = DEL_SQL.statement("DeleteWorkspaceMCPOAuthData", "workspace_id");
    private static final String DELETE_MCP_LOGS = DEL_SQL.statement("DeleteWorkspaceMCPCallLogs", "workspace_id");
    private static final String DELETE_USAGE_ROLLUPS =
            DEL_SQL.statement("DeleteUnlockedWorkspaceUsageRollups", "workspace_id");

    private static final String DELETE_SEAT_CONFIRMS =
            SEAT_SQL.statement("DeleteSeatCapacityConfirmIntentsForWorkspaceDeletion");
    private static final String PREPARE_SEAT_OPS =
            SEAT_SQL.statement("PrepareSeatCapacityOperationReleasesForWorkspaceDeletion");
    private static final String PREPARE_SEAT_INVITATIONS =
            SEAT_SQL.statement("PrepareSeatCapacityInvitationReleasesForWorkspaceDeletion");
    private static final String PREPARE_SEAT_MEMBERS =
            SEAT_SQL.statement("PrepareSeatCapacityMemberReleasesForWorkspaceDeletion");

    private static final String RECORD_OBJECT_PURGE = PURGE_SQL.statement("RecordWorkspaceObjectPurge");
    private static final String CLAIM_OBJECT_PURGE = PURGE_SQL.statement("ClaimWorkspaceObjectPurge");
    private static final String ADVANCE_OBJECT_PURGE = PURGE_SQL.statement("AdvanceWorkspaceObjectPurge");
    private static final String RELEASE_OBJECT_PURGE = PURGE_SQL.statement("ReleaseWorkspaceObjectPurge");

    private final JdbcClient jdbc;
    private final TransactionTemplate newTx;
    private final WorkspaceEntitlementService entitlements;
    private final CredentialCacheInvalidator cacheInvalidator;
    private final ObjectStorage objectStorage;
    private final CollabRevalidator collab;
    private final ApplicationEventPublisher events;

    WorkspaceTeardownService(
            JdbcClient jdbc,
            PlatformTransactionManager txManager,
            WorkspaceEntitlementService entitlements,
            CredentialCacheInvalidator cacheInvalidator,
            ObjectProvider<ObjectStorage> objectStorage,
            CollabRevalidator collab,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        TransactionTemplate independent = new TransactionTemplate(txManager);
        independent.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.newTx = independent;
        this.entitlements = entitlements;
        this.cacheInvalidator = cacheInvalidator;
        this.objectStorage = objectStorage.getIfAvailable();
        this.collab = collab;
        this.events = events;
    }

    void deleteWorkspaceData(UUID workspaceId, UUID actorUserId) {
        // 1. Qoder remote work drain check.
        prepareQoderWorkspaceDeletion(workspaceId);

        try {
            List<UUID> memberUserIds = jdbc.sql(LIST_MEMBERS)
                    .param("workspace_id", workspaceId)
                    .query((rs, row) -> rs.getObject("user_id", UUID.class))
                    .list();
            // 2. Phase 1: Batched bulk purge outside the workspace lock.
            purgeWorkspaceAgentTasks(workspaceId);
            purgeWorkspaceIssueFeed(workspaceId);

            // 3. Phase 2: Atomic fenced teardown transaction.
            record TeardownOutcome(List<String> patHashes, List<String> s3Urls) {}
            TeardownOutcome outcome = newTx.execute(tx -> {
                jdbc.sql("SET LOCAL lock_timeout = '10000ms'").update();

                UUID lockedWs = jdbc.sql(LOCK_WORKSPACE_FOR_DELETE)
                        .param("id", workspaceId)
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
                if (lockedWs == null) {
                    return new TeardownOutcome(List.of(), List.of());
                }

                jdbc.sql(LOCK_CHAT_SESSIONS_BY_WORKSPACE)
                        .param("workspace_id", workspaceId)
                        .query(UUID.class)
                        .list();

                List<String> s3Urls = new ArrayList<>();
                s3Urls.addAll(jdbc.sql(LIST_SOURCE_CONTEXT_ATTACHMENT_URLS)
                        .param("workspace_id", workspaceId)
                        .query(String.class)
                        .list());
                s3Urls.addAll(jdbc.sql(LIST_SOURCE_CONTEXT_INTENT_URLS)
                        .param("workspace_id", workspaceId)
                        .query(String.class)
                        .list());

                jdbc.sql(SET_TEARDOWN_MODE).query(String.class).single();
                jdbc.sql(LOCK_TASK_OWNER_AGENTS).param("workspace_id", workspaceId).query(Integer.class).list();
                jdbc.sql(LOCK_TASK_OWNER_ISSUES).param("workspace_id", workspaceId).query(Integer.class).list();
                jdbc.sql(LOCK_TASK_OWNER_RUNTIMES).param("workspace_id", workspaceId).query(Integer.class).list();

                jdbc.sql(PREPARE_LINKS).param("workspace_id", workspaceId).update();

                if (entitlements.seatCapacityEnabled()) {
                    jdbc.sql(DELETE_SEAT_CONFIRMS).param("workspace_id", workspaceId).update();
                    jdbc.sql(PREPARE_SEAT_OPS).param("workspace_id", workspaceId).update();
                    jdbc.sql(PREPARE_SEAT_INVITATIONS).param("workspace_id", workspaceId).update();
                    jdbc.sql(PREPARE_SEAT_MEMBERS).param("workspace_id", workspaceId).update();
                }

                jdbc.sql(DELETE_CHAT_SUPPLEMENTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_CHAT_PINS).param("workspace_id", workspaceId).update();

                sweepAllWorkspaceTasksInTx(workspaceId);

                jdbc.sql("""
                        DELETE FROM daemon_token
                        WHERE id IN (
                            SELECT token_id FROM cloud_agent_connection
                            WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                        )
                        """).param("ws", workspaceId).update();
                jdbc.sql("DELETE FROM cloud_agent_connection WHERE provider = 'qoder_cloud' AND workspace_id = :ws")
                        .param("ws", workspaceId)
                        .update();

                jdbc.sql(DELETE_LEAF_DATA).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_AUTOPILOT_RUNS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_AUTOPILOT_QUOTA_RESERVATIONS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_AUTOPILOT_QUOTA_PERIODS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_APP_TOOL_CALL_QUOTA_PERIODS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_LIMIT_OVERAGES).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_FEATURE_ATTEMPTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_DASHBOARD_VIEWS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_CHAT_MESSAGES).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_COMMUNICATION_ROOTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_COMMENTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_SEARCH_CHANGES).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_SEARCH_ACCESS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_SOURCE_CONTEXT_ATTACHMENTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_SOURCE_CONTEXTS)
                        .param("workspace_id", workspaceId)
                        .query((rs, row) -> true)
                        .list();
                jdbc.sql(DELETE_ISSUE_ROOTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_ISSUE_STATUSES).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_ISSUE_WORKFLOWS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_DOCS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_AUTOPILOT_CHILDREN).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_AUTOPILOTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_PULL_REQUESTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_CONNECTIONS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_SQUADS_SKILLS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_PLUGIN_DATA).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_AGENTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_RUNTIMES_PROJECTS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_ADMINISTRATION).param("workspace_id", workspaceId).update();

                List<String> patHashes = jdbc.sql(DELETE_WORKSPACE_PATS)
                        .param("workspace_id", workspaceId)
                        .query(String.class)
                        .list();

                jdbc.sql(DELETE_MCP_OAUTH).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_MCP_LOGS).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_USAGE_ROLLUPS).param("workspace_id", workspaceId).update();
                jdbc.sql(RECORD_OBJECT_PURGE).param("workspace_id", workspaceId).update();
                jdbc.sql(DELETE_WORKSPACE).param("id", workspaceId).update();

                return new TeardownOutcome(patHashes, s3Urls);
            });

            // 4. Post-commit side effects.
            if (outcome != null) {
                cacheInvalidator.invalidatePatHashes(outcome.patHashes());
                deleteObjectsBestEffort(outcome.s3Urls());
            }
            purgeWorkspaceObjectsNowBestEffort(workspaceId);
            collab.closeWorkspace(workspaceId);
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "workspace:deleted",
                            workspaceId,
                            "member",
                            actorUserId,
                            Map.of("workspace_id", workspaceId.toString()),
                            null));
            DaemonWorkspacesChanged.publish(events, memberUserIds);
        } catch (DataAccessException e) {
            if (isLockTimeoutOrDeadlock(e)) {
                throw HttpFailure.error(503, "workspace is busy, please retry deletion shortly");
            }
            throw e;
        }
    }

    private void prepareQoderWorkspaceDeletion(UUID workspaceId) {
        record QoderState(boolean present, boolean busy, boolean journalNonEmpty) {}
        QoderState state = newTx.execute(tx -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:ws, 19))")
                    .param("ws", workspaceId.toString())
                    .query((rs, row) -> true)
                    .single();
            return jdbc.sql("""
                    UPDATE cloud_agent_connection
                    SET enabled = false, status = 'stopped'
                    WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                    RETURNING COALESCE(busy_until > now(), false) AS busy,
                              (journal_encrypted <> '') AS has_journal
                    """)
                    .param("ws", workspaceId)
                    .query((rs, row) -> new QoderState(true, rs.getBoolean("busy"), rs.getBoolean("has_journal")))
                    .optional()
                    .orElse(new QoderState(false, false, false));
        });
        if (state != null && (state.busy() || state.journalNonEmpty())) {
            throw HttpFailure.error(409, "Qoder cleanup is pending; retry workspace deletion shortly");
        }
    }

    private void purgeWorkspaceAgentTasks(UUID workspaceId) {
        List<UUID> agents = listOwnerPage(LIST_AGENT_FIRST_PAGE, LIST_AGENT_PAGE, workspaceId, null);
        while (!agents.isEmpty()) {
            for (UUID agentId : agents) {
                purgeTasksForSingleOwner(LIST_TASKS_BY_AGENT_FIRST, LIST_TASKS_BY_AGENT_PAGE, agentId);
            }
            agents = listOwnerPage(LIST_AGENT_FIRST_PAGE, LIST_AGENT_PAGE, workspaceId, agents.getLast());
        }
    }

    private void purgeTasksForSingleOwner(String firstSql, String pageSql, UUID ownerId) {
        UUID cursor = null;
        while (true) {
            final UUID cur = cursor;
            List<UUID> deletedBatch = newTx.execute(tx -> {
                jdbc.sql("SELECT set_config('lock_timeout', '10000ms', true), set_config('synchronous_commit', 'off', true)")
                        .query((rs, row) -> true)
                        .single();
                jdbc.sql(SET_TEARDOWN_MODE).query(String.class).single();
                List<UUID> page = listTaskPage(firstSql, pageSql, ownerId, cur);
                if (!page.isEmpty()) {
                    SqlArrayValue arr = new SqlArrayValue("uuid", page.toArray());
                    jdbc.sql(DETACH_TASK_BATCH).param("task_ids", arr).update();
                    jdbc.sql(DELETE_TASK_BATCH).param("task_ids", arr).update();
                }
                return page;
            });
            if (deletedBatch == null || deletedBatch.isEmpty()) {
                return;
            }
            cursor = deletedBatch.getLast();
        }
    }

    private void purgeWorkspaceIssueFeed(UUID workspaceId) {
        List<UUID> issues = listOwnerPage(LIST_ISSUE_FIRST_PAGE, LIST_ISSUE_PAGE, workspaceId, null);
        while (!issues.isEmpty()) {
            List<UUID> batch = issues;
            newTx.executeWithoutResult(tx -> {
                jdbc.sql("SELECT set_config('lock_timeout', '10000ms', true), set_config('synchronous_commit', 'off', true)")
                        .query((rs, row) -> true)
                        .single();
                jdbc.sql(SET_TEARDOWN_MODE).query(String.class).single();
                jdbc.sql(DELETE_ISSUE_FEED_BATCH)
                        .param("issue_ids", new SqlArrayValue("uuid", batch.toArray()))
                        .param("workspace_id", workspaceId)
                        .update();
            });
            issues = listOwnerPage(LIST_ISSUE_FIRST_PAGE, LIST_ISSUE_PAGE, workspaceId, batch.getLast());
        }
    }

    private void sweepAllWorkspaceTasksInTx(UUID workspaceId) {
        sweepOwnerKindInTx(workspaceId, LIST_AGENT_FIRST_PAGE, LIST_AGENT_PAGE, LIST_TASKS_BY_AGENT_FIRST, LIST_TASKS_BY_AGENT_PAGE);
        sweepOwnerKindInTx(workspaceId, LIST_ISSUE_FIRST_PAGE, LIST_ISSUE_PAGE, LIST_TASKS_BY_ISSUE_FIRST, LIST_TASKS_BY_ISSUE_PAGE);
        sweepOwnerKindInTx(workspaceId, LIST_RUNTIME_FIRST_PAGE, LIST_RUNTIME_PAGE, LIST_TASKS_BY_RUNTIME_FIRST, LIST_TASKS_BY_RUNTIME_PAGE);
    }

    private void sweepOwnerKindInTx(
            UUID workspaceId, String ownerFirstSql, String ownerPageSql, String taskFirstSql, String taskPageSql) {
        List<UUID> owners = listOwnerPage(ownerFirstSql, ownerPageSql, workspaceId, null);
        while (!owners.isEmpty()) {
            for (UUID ownerId : owners) {
                sweepSingleOwnerInTx(ownerId, taskFirstSql, taskPageSql);
            }
            owners = listOwnerPage(ownerFirstSql, ownerPageSql, workspaceId, owners.getLast());
        }
    }

    private void sweepSingleOwnerInTx(UUID ownerId, String taskFirstSql, String taskPageSql) {
        for (int pass = 1; pass <= VERIFY_PASSES; pass++) {
            int deleted = 0;
            List<UUID> taskIds = listTaskPage(taskFirstSql, taskPageSql, ownerId, null);
            while (!taskIds.isEmpty()) {
                SqlArrayValue arr = new SqlArrayValue("uuid", taskIds.toArray());
                jdbc.sql(DETACH_TASK_BATCH).param("task_ids", arr).update();
                jdbc.sql(DELETE_TASK_BATCH).param("task_ids", arr).update();
                deleted += taskIds.size();
                taskIds = listTaskPage(taskFirstSql, taskPageSql, ownerId, taskIds.getLast());
            }
            if (deleted == 0) {
                return;
            }
        }
        throw new IllegalStateException("tasks kept appearing for owner " + ownerId + " during workspace teardown");
    }

    private List<UUID> listOwnerPage(String firstSql, String pageSql, UUID workspaceId, UUID cursor) {
        if (cursor == null) {
            return jdbc.sql(firstSql)
                    .param("workspace_id", workspaceId)
                    .param("row_limit", OWNER_PAGE_SIZE)
                    .query(UUID.class)
                    .list();
        }
        return jdbc.sql(pageSql)
                .param("workspace_id", workspaceId)
                .param("cursor", cursor)
                .param("row_limit", OWNER_PAGE_SIZE)
                .query(UUID.class)
                .list();
    }

    private List<UUID> listTaskPage(String firstSql, String pageSql, UUID ownerId, UUID cursor) {
        if (cursor == null) {
            return jdbc.sql(firstSql)
                    .param("owner_id", ownerId)
                    .param("row_limit", TASK_PAGE_SIZE)
                    .query(UUID.class)
                    .list();
        }
        return jdbc.sql(pageSql)
                .param("owner_id", ownerId)
                .param("cursor", cursor)
                .param("row_limit", TASK_PAGE_SIZE)
                .query(UUID.class)
                .list();
    }

    private void deleteObjectsBestEffort(List<String> urls) {
        if (objectStorage == null || urls == null || urls.isEmpty()) {
            return;
        }
        List<String> keys = new ArrayList<>();
        for (String url : urls) {
            String key = objectStorage.keyFromUrl(url);
            if (key != null && !key.isEmpty()) {
                keys.add(key);
            }
        }
        if (keys.isEmpty()) {
            return;
        }
        try {
            objectStorage.deleteObjects(keys);
        } catch (Exception e) {
            LOG.warn("Best-effort S3 source-context cleanup failed: {}", e.getMessage());
        }
    }

    private void purgeWorkspaceObjectsNowBestEffort(UUID workspaceId) {
        if (objectStorage == null) {
            return;
        }
        UUID leaseToken = UuidV7.next();
        boolean claimed = false;
        try {
            claimed = Boolean.TRUE.equals(newTx.execute(tx -> jdbc.sql(CLAIM_OBJECT_PURGE)
                    .param("lease_token", leaseToken)
                    .param("lease", "5 minutes")
                    .param("workspace_id", workspaceId)
                    .query((rs, row) -> true)
                    .optional()
                    .orElse(false)));
        } catch (Exception e) {
            LOG.debug("Could not claim immediate workspace object purge for {}", workspaceId);
            return;
        }
        if (!claimed) {
            return;
        }
        try {
            objectStorage.deletePrefix(ObjectStorage.workspacePrefix(workspaceId));
            newTx.executeWithoutResult(tx -> jdbc.sql(ADVANCE_OBJECT_PURGE)
                    .param("redelete_delay", "1 hour")
                    .param("workspace_id", workspaceId)
                    .param("lease_token", leaseToken)
                    .update());
        } catch (Exception e) {
            try {
                newTx.executeWithoutResult(tx -> jdbc.sql(RELEASE_OBJECT_PURGE)
                        .param("backoff", "1 minute")
                        .param("last_error", e.getMessage() == null ? "purge error" : e.getMessage())
                        .param("workspace_id", workspaceId)
                        .param("lease_token", leaseToken)
                        .update());
            } catch (Exception ignored) {
                LOG.debug("Failed to release workspace object purge lease for {}", workspaceId);
            }
        }
    }

    static boolean isLockTimeoutOrDeadlock(Throwable error) {
        Throwable cur = error;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx) {
                String state = sqlEx.getSQLState();
                if ("55P03".equals(state) || "40P01".equals(state)) {
                    return true;
                }
            }
            cur = cur.getCause();
        }
        return false;
    }
}
