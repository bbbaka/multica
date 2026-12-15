package ai.multica.server.daemon;

import ai.multica.server.UuidV7;
import ai.multica.server.daemon.DaemonAccessService.AuthorizedTask;
import ai.multica.server.daemon.DaemonAccessService.DaemonPrincipal;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.DaemonModels.RuntimeRow;
import ai.multica.server.daemon.DaemonTaskPayloadHydrator.HydratedClaim;
import ai.multica.server.daemon.RuntimeRedisStores.SupplementIdleMarker;
import ai.multica.server.events.DomainEventListeners;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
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
 * Task claim engine (enforcing {@code MUL-9501} {@code FOR NO KEY UPDATE} claim delivery gate,
 * {@code mat_} task token issuance, and conditional {@code mdt_} Remote MCP daemon token issuance)
 * and all runtime-task &amp; task-scoped daemon lifecycle operations.
 */
@Service
public class DaemonClaimAndLifecycleService {
    public static final int CLAIM_BATCH_MAX_TASKS_CAP = 32;
    public static final double PREPARE_LEASE_SECS = 45.0;
    public static final double CLAIM_RECOVERY_SECS = 90.0;
    public static final double DELIVERY_WINDOW_SECS = 900.0;

    private static final Pattern ENV_CONFIG_NAME = Pattern.compile("^[a-z0-9][a-z0-9_-]{0,39}$");

    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries RUNTIME_SQL = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries TASK_TOKEN_SQL = SqlcQueries.load("task_token.sql");
    private static final SqlcQueries DAEMON_TOKEN_SQL = SqlcQueries.load("daemon_token.sql");
    private static final SqlcQueries TASK_MSG_SQL = SqlcQueries.load("task_message.sql");
    private static final SqlcQueries TASK_USAGE_SQL = SqlcQueries.load("task_usage.sql");
    private static final SqlcQueries RATE_LIMIT_SQL = SqlcQueries.load("runtime_rate_limit.sql");
    private static final SqlcQueries RECEIPT_SQL = SqlcQueries.load("task_context_receipt.sql");
    private static final SqlcQueries CLEANUP_SQL = SqlcQueries.load("task_cleanup.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries CHAT_SUPP_SQL = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries ENV_SQL = SqlcQueries.load("issue_environment.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");

    private static final String GET_AGENT_RUNTIMES = RUNTIME_SQL.statement("GetAgentRuntimes");
    private static final String GET_RUNTIME = RUNTIME_SQL.statement("GetAgentRuntime", "id");
    private static final String LOCK_RUNTIME_CLAIM_CAPACITY = RUNTIME_SQL.statement("LockRuntimeClaimCapacity");
    private static final String GET_RUNTIME_MAX_CONCURRENT =
            RUNTIME_SQL.statement("GetAgentRuntimeMaxConcurrentTasks", "id");
    private static final String COUNT_ACTIVE_TASKS_BY_RUNTIME =
            RUNTIME_SQL.statement("CountActiveTasksByRuntime", "runtime_id");

    private static final String CANCEL_SUPERSEDED_DEFERRED =
            AGENT_SQL.statement("CancelSupersededDeferredRetriesForRuntimes");
    private static final String PROMOTE_DEFERRED_FOR_RUNTIMES =
            AGENT_SQL.statement("PromoteDueDeferredTasksForRuntimes");
    private static final String PROMOTE_DEFERRED_FOR_RUNTIME =
            AGENT_SQL.statement("PromoteDueDeferredTasksForRuntime");
    private static final String RECOVER_UNDELIVERED_DISPATCHED =
            AGENT_SQL.statement("RecoverUndeliveredDispatchedTasks");
    private static final String RECLAIM_STALE_FOR_RUNTIMES =
            AGENT_SQL.statement("ReclaimStaleDispatchedTasksForRuntimes");
    private static final String RECLAIM_STALE_FOR_RUNTIME =
            AGENT_SQL.statement("ReclaimStaleDispatchedTaskForRuntime", "runtime_id");
    private static final String LIST_CANDIDATES_BY_RUNTIMES =
            AGENT_SQL.statement("ListQueuedClaimCandidatesByRuntimes");
    private static final String LIST_CANDIDATES_BY_RUNTIME =
            AGENT_SQL.statement("ListQueuedClaimCandidatesByRuntime", "runtime_id");
    private static final String NEXT_DEFERRED_FIRE_AT =
            AGENT_SQL.statement("NextDeferredTaskFireAtForRuntimes");
    private static final String GET_AGENT_FOR_CLAIM_UPDATE =
            AGENT_SQL.statement("GetAgentForClaimUpdate", "id");
    private static final String COUNT_RUNNING_TASKS =
            AGENT_SQL.statement("CountRunningTasks", "agent_id");
    private static final String CLAIM_AGENT_TASK = AGENT_SQL.statement("ClaimAgentTask");
    private static final String LOCK_CLAIM_GENERATION = AGENT_SQL.statement("LockTaskClaimGeneration");
    private static final String SET_TASK_ISSUE_SNAPSHOT = AGENT_SQL.statement("SetTaskIssueSnapshot");
    private static final String SET_TASK_DELIVERED_COMMENTS = AGENT_SQL.statement("SetTaskDeliveredCommentIDs");
    private static final String REQUEUE_AFTER_CLAIM_FAILURE =
            AGENT_SQL.statement("RequeueAgentTaskAfterClaimFailure");
    private static final String CANCEL_TASK_WITH_REASON = AGENT_SQL.statement("CancelAgentTaskWithReason");
    private static final String REFRESH_AGENT_STATUS =
            AGENT_SQL.statement("RefreshAgentStatusFromTasks", "agent_id");

    private static final String LIST_PENDING_TASKS_BY_RUNTIME =
            AGENT_SQL.statement("ListPendingTasksByRuntime", "runtime_id");
    private static final String EXTEND_PREPARE_LEASE =
            AGENT_SQL.statement("ExtendAgentTaskPrepareLease", "id", "runtime_id");
    private static final String RECOVER_ORPHANED_TASKS =
            AGENT_SQL.statement("RecoverOrphanedTasksForRuntime", "runtime_id");
    private static final String LOCK_TASK_START_CLAIM =
            AGENT_SQL.statement("LockAgentTaskStartClaim", "id", "runtime_id", "dispatched_at");
    private static final String MARK_WAITING_LOCAL_DIR =
            AGENT_SQL.statement("MarkAgentTaskWaitingLocalDirectory", "id", "wait_reason");
    private static final String UPDATE_TASK_SESSION =
            AGENT_SQL.statement("UpdateAgentTaskSession", "id");
    private static final String COMPLETE_AGENT_TASK =
            AGENT_SQL.statement("CompleteAgentTask", "id", "result", "session_id", "work_dir");
    private static final String FAIL_AGENT_TASK =
            AGENT_SQL.statement("FailAgentTask", "id", "error");
    private static final String CREATE_RETRY_TASK =
            AGENT_SQL.statement("CreateRetryTask", "parent_id");
    private static final String GET_TASK_STATUS =
            AGENT_SQL.statement("GetAgentTaskStatus", "id");
    private static final String GET_TOOL_DETAILS_READERS =
            AGENT_SQL.statement("GetAgentToolDetailsReaders", "id");
    private static final String SET_BRANCH_IF_CANCELLED =
            AGENT_SQL.statement("SetAgentTaskBranchName");
    private static final String SET_DURABLE_WORKDIR_IF_CANCELLED =
            AGENT_SQL.statement("SetAgentTaskDurableWorkDir");
    private static final String SET_RETIRED_SESSION_IF_CANCELLED =
            AGENT_SQL.statement("SetAgentTaskRetiredSessionIDIfCancelled");
    private static final String SET_ERROR_IF_EMPTY_CANCELLED =
            AGENT_SQL.statement("SetAgentTaskErrorIfEmpty");
    private static final String CLAIM_CHAT_FINALIZE_DEFERRED =
            AGENT_SQL.statement("ClaimChatFinalizeDeferred", "id");
    private static final String SETTLE_DELEGATED_FAILURES =
            AGENT_SQL.statement("SettleDelegatedFailureRecoveriesForTask");

    private static final String CREATE_TASK_TOKEN = TASK_TOKEN_SQL.statement(
            "CreateTaskToken", "token_hash", "task_id", "agent_id", "workspace_id", "user_id", "expires_at");
    private static final String DELETE_TASK_TOKENS =
            TASK_TOKEN_SQL.statement("DeleteTaskTokensByTask", "task_id");
    private static final String CREATE_DAEMON_TOKEN = DAEMON_TOKEN_SQL.statement("CreateDaemonToken");
    private static final String DELETE_EXPIRED_DAEMON_TOKENS =
            DAEMON_TOKEN_SQL.statement("DeleteExpiredDaemonTokens");

    private static final String CREATE_TASK_MESSAGES = TASK_MSG_SQL.statement("CreateTaskMessages");
    private static final String LIST_TASK_MESSAGES = TASK_MSG_SQL.statement("ListTaskMessages", "task_id");
    private static final String LIST_TASK_MESSAGES_SINCE =
            TASK_MSG_SQL.statement("ListTaskMessagesSince", "task_id", "seq");

    private static final String UPSERT_TASK_USAGE = TASK_USAGE_SQL.statement(
            "UpsertTaskUsage",
            "task_id",
            "provider",
            "model",
            "input_tokens",
            "output_tokens",
            "cache_read_tokens",
            "cache_write_tokens");
    private static final String UPSERT_RUNTIME_RATE_LIMIT =
            RATE_LIMIT_SQL.statement("UpsertRuntimeRateLimit");
    private static final String UPSERT_CONTEXT_RECEIPT =
            RECEIPT_SQL.statement("UpsertTaskContextReceipt");

    private static final String TASK_WAITING_PROCESS_CLEANUP =
            CLEANUP_SQL.statement("TaskWaitingForProcessCleanup");
    private static final String TASK_BLOCKED_PROCESS_CLEANUP =
            CLEANUP_SQL.statement("TaskBlockedByProcessCleanup");
    private static final String FAIL_CANCELLED_PROCESS_CLEANUP =
            CLEANUP_SQL.statement("FailCancelledTaskProcessCleanup");
    private static final String CLEAR_PROCESS_CLEANUP_PENDING =
            CLEANUP_SQL.statement("ClearTaskProcessCleanupPending");
    private static final String MARK_MUSE_RECOVERY_UNCONFIRMED =
            CLEANUP_SQL.statement("MarkMuseAppRecoveryCleanupUnconfirmed");

    private static final String START_TASK_WITH_SUPPLEMENT =
            SUPPLEMENT_SQL.statement("StartAgentTaskWithSupplement");
    private static final String SETTLE_TERMINAL_SUPPLEMENTS =
            SUPPLEMENT_SQL.statement("SettleTerminalTaskSupplements");
    private static final String GET_SUPPLEMENT_CLAIM_STATE =
            SUPPLEMENT_SQL.statement("GetTaskSupplementClaimState");
    private static final String CLAIM_NEXT_TASK_SUPPLEMENT =
            SUPPLEMENT_SQL.statement("ClaimNextTaskSupplement");
    private static final String ACK_SUPPLEMENT_DELIVERED =
            SUPPLEMENT_SQL.statement("AckTaskSupplementDelivered");
    private static final String ACK_SUPPLEMENT_FAILED =
            SUPPLEMENT_SQL.statement("AckTaskSupplementFailed");

    private static final String CLAIM_NEXT_CHAT_SUPPLEMENT =
            CHAT_SUPP_SQL.statement("ClaimNextChatTaskSupplement");
    private static final String ACK_CHAT_SUPPLEMENT =
            CHAT_SUPP_SQL.statement("AckChatTaskSupplement");
    private static final String LOCK_UNDELIVERED_CHAT_SUPPLEMENTS =
            CHAT_SUPP_SQL.statement("LockUndeliveredChatTaskSupplements");

    private static final String LOCK_CHAT_SESSION_FOR_TASK =
            CHAT_SQL.statement("LockChatSessionForTask", "task_id");
    private static final String ADVANCE_CANCELLED_CHAT_POINTER =
            CHAT_SQL.statement("AdvanceCancelledChatSessionPointer");

    private static final String LIST_OPEN_ISSUE_ENVS =
            ENV_SQL.statement("ListOpenIssueEnvironmentsByTask", "task_id");
    private static final String UPSERT_ISSUE_ENV = ENV_SQL.statement("UpsertIssueEnvironment");
    private static final String END_MISSING_ISSUE_ENVS =
            ENV_SQL.statement("EndIssueEnvironmentsMissingFromSnapshot");
    private static final String UPSERT_ISSUE_ENV_CONFIG =
            ENV_SQL.statement("UpsertIssueEnvironmentConfig");
    private static final String CLAIM_ISSUE_ENV_COMMANDS =
            ENV_SQL.statement("ClaimIssueEnvironmentCommands");
    private static final String COMPLETE_ISSUE_ENV_COMMAND =
            ENV_SQL.statement("CompleteIssueEnvironmentCommand");

    private final JdbcClient jdbc;
    private final TransactionTemplate requiresNewTx;
    private final ApplicationEventPublisher events;
    private final TaskQueueService taskQueueService;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final DaemonAccessService access;
    private final DaemonTaskPayloadHydrator hydrator;
    private final RuntimeRedisStores stores;
    private final VcsSecretBox secretBox;
    private final ObjectMapper json;
    private final ObjectProvider<DomainEventListeners> domainListeners;
    private final HttpClient pluginHttpClient;

    public DaemonClaimAndLifecycleService(
            JdbcClient jdbc,
            PlatformTransactionManager txManager,
            ApplicationEventPublisher events,
            TaskQueueService taskQueueService,
            TaskWakeupBroadcaster wakeupBroadcaster,
            DaemonAccessService access,
            DaemonTaskPayloadHydrator hydrator,
            RuntimeRedisStores stores,
            VcsSecretBox secretBox,
            ObjectMapper json,
            ObjectProvider<DomainEventListeners> domainListeners) {
        this.jdbc = jdbc;
        TransactionTemplate tx = new TransactionTemplate(txManager);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewTx = tx;
        this.events = events;
        this.taskQueueService = taskQueueService;
        this.wakeupBroadcaster = wakeupBroadcaster;
        this.access = access;
        this.hydrator = hydrator;
        this.stores = stores;
        this.secretBox = secretBox;
        this.json = json;
        this.domainListeners = domainListeners;
        this.pluginHttpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    // =========================================================================
    // 1. Batch & Single Task Claim (Routes #4, #5, #18 & WS tasks.claim RPC)
    // =========================================================================

    public record BatchClaimRequest(
            String daemon_id,
            List<String> runtime_ids,
            Integer max_tasks,
            List<String> force_recheck_runtime_ids,
            List<String> held_task_ids) {}

    public ObjectNode claimTasksByRuntime(DaemonPrincipal principal, BatchClaimRequest req) {
        if (req == null || req.daemon_id() == null || req.daemon_id().isBlank()) {
            throw new DaemonApiException(400, "daemon_id is required");
        }
        String daemonId = req.daemon_id().strip();
        if (principal.isDaemonToken() && !daemonId.equals(principal.daemonId())) {
            throw new DaemonApiException(403, "daemon_id does not match token");
        }
        int requestedMax = req.max_tasks() == null ? 4 : req.max_tasks();
        if (requestedMax < 0) {
            throw new DaemonApiException(400, "max_tasks must not be negative");
        }
        int maxTasks = Math.min(requestedMax, CLAIM_BATCH_MAX_TASKS_CAP);

        boolean advertiseForceRecheck = (req.force_recheck_runtime_ids() != null && !req.force_recheck_runtime_ids().isEmpty())
                || principal.hasCapability("force-recheck-v1");
        boolean advertisePollHints = principal.hasCapability("claim-poll-hints-v1");
        boolean allowSkillRefs = principal.hasCapability("skill-bundle-refs-v1");
        boolean allowThreadConcurrency = principal.hasCapability("thread-concurrency-v1");

        List<RuntimeRow> authorizedRuntimes = resolveAuthorizedBatchRuntimes(principal, daemonId, req.runtime_ids());
        ObjectNode response = json.createObjectNode();
        ArrayNode tasksArr = response.putArray("tasks");

        if (maxTasks == 0 || authorizedRuntimes.isEmpty()) {
            if (advertiseForceRecheck) {
                ArrayNode rechecked = response.putArray("force_rechecked_runtime_ids");
                authorizedRuntimes.forEach(rt -> rechecked.add(rt.id().toString()));
            }
            if (advertisePollHints) {
                response.put("claim_poll_hint_supported", true);
            }
            return response;
        }

        Map<UUID, RuntimeRow> runtimeMap = new LinkedHashMap<>();
        for (RuntimeRow rt : authorizedRuntimes) {
            runtimeMap.put(rt.id(), rt);
        }
        Object[] runtimeIdArray = runtimeMap.keySet().toArray();

        // 1. Cancel superseded deferred retries & promote due deferred tasks.
        promoteDueDeferredForRuntimes(runtimeIdArray, runtimeMap);

        List<TaskRecord> dispatchedCandidates = new ArrayList<>();

        // 2a. Immediate recovery of undelivered dispatched tasks when held_task_ids is supplied.
        List<UUID> heldIds = parseValidUuids(req.held_task_ids());
        if (req.held_task_ids() != null) {
            List<UUID> pinnedIds = authorizedRuntimes.stream()
                    .filter(rt -> daemonId.equals(rt.daemonId()))
                    .map(RuntimeRow::id)
                    .toList();
            if (!pinnedIds.isEmpty()) {
                List<TaskRecord> recovered = jdbc.sql(RECOVER_UNDELIVERED_DISPATCHED)
                        .param("runtime_ids", new SqlArrayValue("uuid", pinnedIds.toArray()))
                        .param("held_task_ids", new SqlArrayValue("uuid", heldIds.toArray()))
                        .param("delivery_window_secs", DELIVERY_WINDOW_SECS)
                        .param("max_tasks", maxTasks)
                        .param("prepare_lease_secs", PREPARE_LEASE_SECS)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .list();
                dispatchedCandidates.addAll(recovered);
            }
        }

        // 2b. Reclaim stale dispatched tasks past recovery window.
        if (dispatchedCandidates.size() < maxTasks) {
            int remaining = maxTasks - dispatchedCandidates.size();
            List<TaskRecord> reclaimed = jdbc.sql(RECLAIM_STALE_FOR_RUNTIMES)
                    .param("runtime_ids", new SqlArrayValue("uuid", runtimeIdArray))
                    .param("exclude_task_ids", heldIds.isEmpty() ? null : new SqlArrayValue("uuid", heldIds.toArray()), Types.ARRAY)
                    .param("claim_recovery_secs", CLAIM_RECOVERY_SECS)
                    .param("delivery_window_secs", DELIVERY_WINDOW_SECS)
                    .param("max_tasks", remaining)
                    .param("prepare_lease_secs", PREPARE_LEASE_SECS)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();
            dispatchedCandidates.addAll(reclaimed);
        }

        for (TaskRecord candidate : dispatchedCandidates) {
            if (tasksArr.size() >= maxTasks) {
                break;
            }
            RuntimeRow rt = runtimeMap.get(candidate.runtimeId());
            if (rt != null) {
                ObjectNode delivered = finalizeAndDeliverClaim(candidate, rt, allowSkillRefs, allowThreadConcurrency);
                if (delivered != null) {
                    tasksArr.add(delivered);
                }
            }
        }

        // 3. Probe and claim queued candidates per agent in priority/FIFO order.
        if (tasksArr.size() < maxTasks) {
            List<TaskRecord> queued = jdbc.sql(LIST_CANDIDATES_BY_RUNTIMES)
                    .param("runtime_ids", new SqlArrayValue("uuid", runtimeIdArray))
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();

            Set<UUID> exhaustedAgents = new LinkedHashSet<>();
            for (TaskRecord qTask : queued) {
                if (tasksArr.size() >= maxTasks) {
                    break;
                }
                if (exhaustedAgents.contains(qTask.agentId())) {
                    continue;
                }
                RuntimeRow rt = runtimeMap.get(qTask.runtimeId());
                if (rt == null) {
                    continue;
                }
                TaskRecord claimed = claimSingleAgentTaskTx(qTask.agentId(), rt.id(), allowThreadConcurrency);
                if (claimed == null) {
                    exhaustedAgents.add(qTask.agentId());
                    continue;
                }
                ObjectNode delivered = finalizeAndDeliverClaim(claimed, rt, allowSkillRefs, allowThreadConcurrency);
                if (delivered != null) {
                    tasksArr.add(delivered);
                }
            }
        }

        if (advertiseForceRecheck) {
            ArrayNode rechecked = response.putArray("force_rechecked_runtime_ids");
            for (UUID rtId : runtimeMap.keySet()) {
                rechecked.add(rtId.toString());
            }
        }
        if (advertisePollHints && tasksArr.size() < maxTasks) {
            response.put("claim_poll_hint_supported", true);
            Timestamp nextFire = jdbc.sql(NEXT_DEFERRED_FIRE_AT)
                    .param("runtime_ids", new SqlArrayValue("uuid", runtimeIdArray))
                    .query((rs, i) -> rs.getTimestamp(1))
                    .optional()
                    .orElse(null);
            if (nextFire != null) {
                long delayMs = Math.max(0L, Duration.between(Instant.now(), nextFire.toInstant()).toMillis());
                response.put("next_deferred_task_after_ms", delayMs);
            }
        }
        return response;
    }

    public ObjectNode claimTaskByRuntime(DaemonPrincipal principal, String rawRuntimeId) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        boolean allowSkillRefs = principal.hasCapability("skill-bundle-refs-v1");
        boolean allowThreadConcurrency = principal.hasCapability("thread-concurrency-v1");

        promoteDueDeferredForRuntime(rt);

        TaskRecord reclaimed = jdbc.sql(RECLAIM_STALE_FOR_RUNTIME)
                .param("runtime_id", rt.id())
                .param("claim_recovery_secs", CLAIM_RECOVERY_SECS)
                .param("delivery_window_secs", DELIVERY_WINDOW_SECS)
                .param("prepare_lease_secs", PREPARE_LEASE_SECS)
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .optional()
                .orElse(null);
        if (reclaimed != null) {
            ObjectNode delivered = finalizeAndDeliverClaim(reclaimed, rt, allowSkillRefs, allowThreadConcurrency);
            if (delivered != null) {
                ObjectNode out = json.createObjectNode();
                out.set("task", delivered);
                return out;
            }
        }

        long observedVersion = stores.currentClaimVersion(rt.id());
        List<TaskRecord> candidates = jdbc.sql(LIST_CANDIDATES_BY_RUNTIME)
                .param("runtime_id", rt.id())
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list();

        Set<UUID> triedAgents = new LinkedHashSet<>();
        for (TaskRecord cand : candidates) {
            if (!triedAgents.add(cand.agentId())) {
                continue;
            }
            TaskRecord claimed = claimSingleAgentTaskTx(cand.agentId(), rt.id(), allowThreadConcurrency);
            if (claimed != null) {
                ObjectNode delivered = finalizeAndDeliverClaim(claimed, rt, allowSkillRefs, allowThreadConcurrency);
                if (delivered != null) {
                    ObjectNode out = json.createObjectNode();
                    out.set("task", delivered);
                    return out;
                }
            }
        }

        if (candidates.isEmpty()) {
            stores.markEmptyClaim(rt.id(), observedVersion);
        }
        ObjectNode out = json.createObjectNode();
        out.putNull("task");
        return out;
    }

    private TaskRecord claimSingleAgentTaskTx(UUID agentId, UUID runtimeId, boolean allowThreadConcurrency) {
        return requiresNewTx.execute(tx -> {
            // MUL-9501 forward claim lock order: agent FOR UPDATE -> runtime advisory capacity lock -> ClaimAgentTask
            Integer agentCap = jdbc.sql(GET_AGENT_FOR_CLAIM_UPDATE)
                    .param("id", agentId)
                    .query((rs, i) -> rs.getInt("max_concurrent_tasks"))
                    .optional()
                    .orElse(null);
            if (agentCap == null) {
                return null;
            }
            long agentActive = jdbc.sql(COUNT_RUNNING_TASKS)
                    .param("agent_id", agentId)
                    .query(Long.class)
                    .single();
            if (agentCap > 0 && agentActive >= agentCap) {
                return null;
            }

            jdbc.sql(LOCK_RUNTIME_CLAIM_CAPACITY)
                    .param("runtime_id", runtimeId)
                    .query((rs, i) -> true)
                    .optional();

            Integer runtimeCap = jdbc.sql(GET_RUNTIME_MAX_CONCURRENT)
                    .param("id", runtimeId)
                    .query((rs, i) -> rs.getObject("max_concurrent_tasks", Integer.class))
                    .optional()
                    .orElse(null);
            if (runtimeCap != null && runtimeCap > 0) {
                long runtimeActive = jdbc.sql(COUNT_ACTIVE_TASKS_BY_RUNTIME)
                        .param("runtime_id", runtimeId)
                        .query(Long.class)
                        .single();
                if (runtimeActive >= runtimeCap) {
                    return null;
                }
            }

            return jdbc.sql(CLAIM_AGENT_TASK)
                    .param("agent_id", agentId)
                    .param("runtime_id", runtimeId)
                    .param("allow_thread_concurrency", allowThreadConcurrency)
                    .param("prepare_lease_secs", PREPARE_LEASE_SECS)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElse(null);
        });
    }

    private ObjectNode finalizeAndDeliverClaim(
            TaskRecord claimedTask,
            RuntimeRow rt,
            boolean allowSkillRefs,
            boolean allowThreadConcurrency) {
        if (claimedTask.dispatchedAt() == null) {
            return null;
        }
        HydratedClaim hydrated;
        try {
            hydrated = hydrator.hydrateForClaim(claimedTask, rt.workspaceId(), allowSkillRefs, allowThreadConcurrency);
        } catch (RuntimeException e) {
            requeueFailedClaim(claimedTask);
            return null;
        }

        Timestamp dispatchedTs = Timestamp.from(claimedTask.dispatchedAt());
        record DeliveryResult(boolean delivered, boolean superseded, String authToken, String remoteMcpToken) {}

        DeliveryResult result;
        try {
            result = requiresNewTx.execute(tx -> {
                // MUL-9501 reverse-order lock: FOR NO KEY UPDATE on agent_runtime BEFORE FOR UPDATE on agent!
                taskQueueService.lockAgentRuntimeForClaimDelivery(rt.id());
                RuntimeRow lockedRt = jdbc.sql(GET_RUNTIME)
                        .param("id", rt.id())
                        .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                        .optional()
                        .orElse(null);
                if (lockedRt == null) {
                    return new DeliveryResult(false, true, null, null);
                }
                if (lockedRt.ownerId() == null) {
                    jdbc.sql(CANCEL_TASK_WITH_REASON)
                            .param("id", claimedTask.id())
                            .param("error", "runtime has no owner")
                            .param("failure_reason", "runtime_access_revoked")
                            .query((rs, i) -> true)
                            .optional();
                    return new DeliveryResult(false, true, null, null);
                }

                // Lock agent row FOR UPDATE and validate binding + visibility.
                record LockedAgent(UUID runtimeId, UUID ownerId, Timestamp archivedAt) {}
                LockedAgent lockedAgent = jdbc.sql("""
                        SELECT runtime_id, owner_id, archived_at
                        FROM agent WHERE id = :id FOR UPDATE
                        """)
                        .param("id", claimedTask.agentId())
                        .query((rs, i) -> new LockedAgent(
                                rs.getObject("runtime_id", UUID.class),
                                rs.getObject("owner_id", UUID.class),
                                rs.getTimestamp("archived_at")))
                        .optional()
                        .orElse(null);
                if (lockedAgent == null
                        || lockedAgent.archivedAt() != null
                        || !Objects.equals(lockedAgent.runtimeId(), claimedTask.runtimeId())) {
                    return new DeliveryResult(false, false, null, null);
                }
                if ("private".equals(lockedRt.visibility())
                        && lockedAgent.ownerId() != null
                        && !DaemonAccessService.runtimeAllowsUser(lockedRt, lockedAgent.ownerId())) {
                    jdbc.sql(FAIL_AGENT_TASK)
                            .param("id", claimedTask.id())
                            .param("error", "runtime access was revoked")
                            .param("failure_reason", "runtime_access_revoked")
                            .param("session_rollout_missing", false)
                            .param("session_id", null, Types.VARCHAR)
                            .param("work_dir", null, Types.VARCHAR)
                            .param("durable_work_dir", null, Types.VARCHAR)
                            .param("branch_name", null, Types.VARCHAR)
                            .param("retired_session_id", null, Types.VARCHAR)
                            .query((rs, i) -> true)
                            .optional();
                    return new DeliveryResult(false, true, null, null);
                }

                // Re-verify task starters are still workspace members.
                if (!verifyStarterMember(lockedRt.workspaceId(), claimedTask.initiatorUserId())
                        || !verifyStarterMember(lockedRt.workspaceId(), claimedTask.originatorUserId())) {
                    jdbc.sql(CANCEL_TASK_WITH_REASON)
                            .param("id", claimedTask.id())
                            .param("error", "task initiator is no longer a workspace member")
                            .param("failure_reason", "runtime_access_revoked")
                            .query((rs, i) -> true)
                            .optional();
                    return new DeliveryResult(false, true, null, null);
                }

                // Lock exact dispatch generation FOR SHARE.
                UUID genLocked = jdbc.sql(LOCK_CLAIM_GENERATION)
                        .param("task_id", claimedTask.id())
                        .param("runtime_id", lockedRt.id())
                        .param("dispatched_at", dispatchedTs)
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
                if (genLocked == null) {
                    return new DeliveryResult(false, true, null, null);
                }

                // Mint mat_ task token into task_token table.
                String rawTaskToken = DaemonRuntimeCatalog.generateTaskToken();
                Timestamp expiresAt = Timestamp.from(Instant.now().plus(Duration.ofHours(24)));
                jdbc.sql(CREATE_TASK_TOKEN)
                        .param("token_hash", DaemonRuntimeCatalog.sha256Hex(rawTaskToken))
                        .param("task_id", claimedTask.id())
                        .param("agent_id", claimedTask.agentId())
                        .param("workspace_id", lockedRt.workspaceId())
                        .param("user_id", lockedRt.ownerId())
                        .param("expires_at", expiresAt)
                        .param("id", UuidV7.next(), Types.OTHER)
                        .query((rs, i) -> true)
                        .single();

                // Conditionally mint mdt_ Remote MCP daemon token into daemon_token table.
                String rawDaemonToken = null;
                if (hydrated.hasRemoteMcpConnections()
                        && lockedRt.daemonId() != null
                        && !lockedRt.daemonId().isBlank()) {
                    jdbc.sql(DELETE_EXPIRED_DAEMON_TOKENS).update();
                    rawDaemonToken = DaemonRuntimeCatalog.generateDaemonToken();
                    jdbc.sql(CREATE_DAEMON_TOKEN)
                            .param("token_hash", DaemonRuntimeCatalog.sha256Hex(rawDaemonToken))
                            .param("workspace_id", lockedRt.workspaceId())
                            .param("daemon_id", lockedRt.daemonId())
                            .param("expires_at", expiresAt)
                            .param("owner_id", lockedRt.ownerId(), Types.OTHER)
                            .query((rs, i) -> true)
                            .single();
                }

                if (hydrated.issueSnapshotJson() != null) {
                    jdbc.sql(SET_TASK_ISSUE_SNAPSHOT)
                            .param("issue_snapshot", hydrated.issueSnapshotJson(), Types.OTHER)
                            .param("task_id", claimedTask.id())
                            .param("runtime_id", lockedRt.id())
                            .param("dispatched_at", dispatchedTs)
                            .update();
                }
                if (!hydrated.embeddedCommentIds().isEmpty()) {
                    jdbc.sql(SET_TASK_DELIVERED_COMMENTS)
                            .param("delivered_comment_ids", new SqlArrayValue("uuid", hydrated.embeddedCommentIds().toArray()))
                            .param("task_id", claimedTask.id())
                            .param("runtime_id", lockedRt.id())
                            .param("dispatched_at", dispatchedTs)
                            .param("expected_trigger_comment_id", claimedTask.triggerCommentId(), Types.OTHER)
                            .query((rs, i) -> true)
                            .optional();
                }

                return new DeliveryResult(true, false, rawTaskToken, rawDaemonToken);
            });
        } catch (RuntimeException e) {
            requeueFailedClaim(claimedTask);
            return null;
        }

        if (result == null || !result.delivered()) {
            if (result != null && !result.superseded()) {
                requeueFailedClaim(claimedTask);
            }
            return null;
        }

        ObjectNode payload = hydrated.payload();
        payload.put("auth_token", result.authToken());
        if (result.remoteMcpToken() != null) {
            payload.put("remote_mcp_daemon_token", result.remoteMcpToken());
        }

        reconcileAgentStatusAndPublish(rt.workspaceId(), claimedTask.agentId());
        Map<String, Object> dispatchPayload = new LinkedHashMap<>();
        dispatchPayload.put("task_id", claimedTask.id().toString());
        dispatchPayload.put("runtime_id", rt.id().toString());
        dispatchPayload.put("agent_id", claimedTask.agentId().toString());
        if (claimedTask.issueId() != null) {
            dispatchPayload.put("issue_id", claimedTask.issueId().toString());
        }
        if (claimedTask.chatSessionId() != null) {
            dispatchPayload.put("chat_session_id", claimedTask.chatSessionId().toString());
        }
        publishWorkspaceEvent(rt.workspaceId(), "task:dispatch", "agent", claimedTask.agentId(), dispatchPayload, null);
        return payload;
    }

    private void requeueFailedClaim(TaskRecord claimedTask) {
        if (claimedTask.dispatchedAt() == null || claimedTask.runtimeId() == null) {
            return;
        }
        try {
            TaskRecord requeued = requiresNewTx.execute(tx -> jdbc.sql(REQUEUE_AFTER_CLAIM_FAILURE)
                    .param("task_id", claimedTask.id())
                    .param("runtime_id", claimedTask.runtimeId())
                    .param("dispatched_at", Timestamp.from(claimedTask.dispatchedAt()))
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElse(null));
            if (requeued != null && requeued.runtimeId() != null) {
                stores.bumpClaimVersion(requeued.runtimeId());
                wakeupBroadcaster.notifyTaskAvailable(requeued.runtimeId(), requeued.agentId(), requeued.id());
            }
        } catch (RuntimeException ignored) {
        }
    }

    private boolean verifyStarterMember(UUID workspaceId, UUID userId) {
        if (userId == null) {
            return true;
        }
        Boolean exists = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM member
                    WHERE workspace_id = :ws AND user_id = :uid
                      AND role IN ('owner', 'admin', 'member', 'guest')
                )
                """)
                .param("ws", workspaceId)
                .param("uid", userId)
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(exists);
    }

    private List<RuntimeRow> resolveAuthorizedBatchRuntimes(
            DaemonPrincipal principal, String daemonId, List<String> rawRuntimeIds) {
        List<RuntimeRow> rows;
        if (rawRuntimeIds != null && !rawRuntimeIds.isEmpty()) {
            List<UUID> uuids = parseValidUuids(rawRuntimeIds);
            if (uuids.isEmpty()) {
                return List.of();
            }
            rows = jdbc.sql(GET_AGENT_RUNTIMES)
                    .param("ids", new SqlArrayValue("uuid", uuids.toArray()))
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .list();
        } else if (principal.isDaemonToken() && principal.daemonWorkspaceId() != null) {
            rows = jdbc.sql("SELECT * FROM agent_runtime WHERE workspace_id = :ws AND daemon_id = :did ORDER BY created_at ASC")
                    .param("ws", principal.daemonWorkspaceId())
                    .param("did", daemonId)
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .list();
        } else if (principal.userId() != null) {
            rows = jdbc.sql("SELECT * FROM agent_runtime WHERE owner_id = :uid AND daemon_id = :did ORDER BY created_at ASC")
                    .param("uid", principal.userId())
                    .param("did", daemonId)
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .list();
        } else {
            return List.of();
        }
        List<RuntimeRow> authorized = new ArrayList<>(rows.size());
        for (RuntimeRow rt : rows) {
            boolean matchesDaemon = rt.daemonId() == null || rt.daemonId().isEmpty() || daemonId.equals(rt.daemonId());
            if (matchesDaemon && access.verifyDaemonRuntimeAuthorized(principal, rt.workspaceId(), rt.daemonId(), rt.ownerId())) {
                authorized.add(rt);
            }
        }
        return authorized;
    }

    private void promoteDueDeferredForRuntimes(Object[] runtimeIdArray, Map<UUID, RuntimeRow> runtimeMap) {
        jdbc.sql(CANCEL_SUPERSEDED_DEFERRED)
                .param("runtime_ids", new SqlArrayValue("uuid", runtimeIdArray))
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list();
        List<TaskRecord> promoted = jdbc.sql(PROMOTE_DEFERRED_FOR_RUNTIMES)
                .param("runtime_ids", new SqlArrayValue("uuid", runtimeIdArray))
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list();
        for (TaskRecord p : promoted) {
            RuntimeRow rt = runtimeMap.get(p.runtimeId());
            if (rt != null) {
                stores.bumpClaimVersion(rt.id());
                publishTaskLifecycleEvent(rt.workspaceId(), "task:queued", p, Map.of());
                wakeupBroadcaster.notifyTaskAvailable(rt.id(), p.agentId(), p.id());
            }
        }
    }

    private void promoteDueDeferredForRuntime(RuntimeRow rt) {
        jdbc.sql(CANCEL_SUPERSEDED_DEFERRED)
                .param("runtime_ids", new SqlArrayValue("uuid", new Object[]{rt.id()}))
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list();
        List<TaskRecord> promoted = jdbc.sql(PROMOTE_DEFERRED_FOR_RUNTIME)
                .param("runtime_id", rt.id())
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list();
        for (TaskRecord p : promoted) {
            stores.bumpClaimVersion(rt.id());
            publishTaskLifecycleEvent(rt.workspaceId(), "task:queued", p, Map.of());
            wakeupBroadcaster.notifyTaskAvailable(rt.id(), p.agentId(), p.id());
        }
    }

    // =========================================================================
    // 2. Runtime-Scoped Task & Environment Routes (#17, #19, #20, #21, #22, #23)
    // =========================================================================

    public List<ObjectNode> listPendingTasksByRuntime(DaemonPrincipal principal, String rawRuntimeId) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        List<TaskRecord> tasks = jdbc.sql(LIST_PENDING_TASKS_BY_RUNTIME)
                .param("runtime_id", rt.id())
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list();
        List<ObjectNode> out = new ArrayList<>(tasks.size());
        for (TaskRecord t : tasks) {
            out.add(hydrator.hydrateStatusResponse(t, rt.workspaceId()));
        }
        return out;
    }

    public ObjectNode extendTaskPrepareLease(DaemonPrincipal principal, String rawRuntimeId, String rawTaskId) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (!rt.id().equals(auth.task().runtimeId()) || !rt.workspaceId().equals(auth.workspaceId())) {
            throw new DaemonApiException(404, "task not found");
        }
        if ("running".equals(auth.task().status())) {
            stores.forgetReclaimHint(rt.id(), auth.task().id());
            return hydrator.hydrateStatusResponse(auth.task(), rt.workspaceId());
        }
        TaskRecord updated = jdbc.sql(EXTEND_PREPARE_LEASE)
                .param("id", auth.task().id())
                .param("runtime_id", rt.id())
                .param("lease_secs", PREPARE_LEASE_SECS)
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .optional()
                .orElse(null);
        if (updated == null) {
            throw new DaemonApiException(400, "task is no longer eligible for prepare lease extension");
        }
        return hydrator.hydrateStatusResponse(updated, rt.workspaceId());
    }

    public record SkillRefRequest(String id, String source, String hash) {}
    public record ResolveSkillBundlesRequest(List<SkillRefRequest> skills) {}

    public ObjectNode resolveTaskSkillBundles(
            DaemonPrincipal principal,
            String rawRuntimeId,
            String rawTaskId,
            ResolveSkillBundlesRequest req) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (!rt.id().equals(auth.task().runtimeId()) || !rt.workspaceId().equals(auth.workspaceId())) {
            throw new DaemonApiException(404, "task not found");
        }
        if (!Set.of("dispatched", "running", "waiting_local_directory").contains(auth.task().status())) {
            throw new DaemonApiException(409, "task is not active");
        }
        if (req == null || req.skills() == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        ObjectNode out = json.createObjectNode();
        ArrayNode arr = out.putArray("skills");
        if (req.skills().isEmpty()) {
            return out;
        }
        for (SkillRefRequest item : req.skills()) {
            if (item == null || item.id() == null || item.id().isBlank() || item.source() == null || item.source().isBlank()) {
                throw new DaemonApiException(400, "id and source are required");
            }
            if (!"workspace".equals(item.source())) {
                throw new DaemonApiException(404, "skill bundle not found: " + item.source() + ":" + item.id());
            }
            UUID skillId = ReadContext.parseId(item.id());
            if (skillId == null) {
                throw new DaemonApiException(404, "skill bundle not found: " + item.source() + ":" + item.id());
            }
            record SkillRow(UUID id, String name, String description, String content) {}
            SkillRow s = jdbc.sql("""
                    SELECT s.id, s.name, s.description, s.content
                    FROM skill s
                    JOIN agent_skill ags ON ags.skill_id = s.id
                    WHERE s.id = :sid AND s.workspace_id = :ws AND ags.agent_id = :aid
                    """)
                    .param("sid", skillId)
                    .param("ws", auth.workspaceId())
                    .param("aid", auth.task().agentId())
                    .query((rs, i) -> new SkillRow(
                            rs.getObject("id", UUID.class),
                            rs.getString("name"),
                            rs.getString("description"),
                            rs.getString("content")))
                    .optional()
                    .orElse(null);
            if (s == null) {
                throw new DaemonApiException(404, "skill bundle not found: " + item.source() + ":" + item.id());
            }
            List<ObjectNode> files = jdbc.sql("""
                    SELECT path, content FROM skill_file WHERE skill_id = :sid ORDER BY path ASC
                    """)
                    .param("sid", s.id())
                    .query((rs, i) -> {
                        String path = Objects.toString(rs.getString("path"), "");
                        String content = Objects.toString(rs.getString("content"), "");
                        ObjectNode fn = json.createObjectNode();
                        fn.put("path", path);
                        fn.put("content", content);
                        fn.put("sha256", DaemonRuntimeCatalog.sha256Hex(content));
                        fn.put("size_bytes", content.getBytes(StandardCharsets.UTF_8).length);
                        return fn;
                    })
                    .list();
            String content = Objects.toString(s.content(), "");
            String hash = DaemonTaskPayloadHydrator.computeSkillBundleHash(s.name(), s.description(), content, files);
            int totalBytes = content.getBytes(StandardCharsets.UTF_8).length
                    + files.stream().mapToInt(f -> f.path("size_bytes").asInt(0)).sum();
            arr.add(hydrator.buildSkillBundleNode(
                    s.id().toString(), "workspace", s.name(), s.description(), content, hash, totalBytes, files));
        }
        return out;
    }

    public Map<String, Object> recoverOrphanedTasks(DaemonPrincipal principal, String rawRuntimeId) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        record RecoveryOutcome(List<TaskRecord> orphaned, List<TaskRecord> retried) {}

        RecoveryOutcome outcome = requiresNewTx.execute(tx -> {
            List<TaskRecord> failed = jdbc.sql(RECOVER_ORPHANED_TASKS)
                    .param("runtime_id", rt.id())
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();
            if (failed.isEmpty()) {
                return new RecoveryOutcome(List.of(), List.of());
            }
            Object[] failedIds = failed.stream().map(TaskRecord::id).toArray();
            List<TaskRecord> museUnconfirmed = jdbc.sql(MARK_MUSE_RECOVERY_UNCONFIRMED)
                    .param("task_ids", new SqlArrayValue("uuid", failedIds))
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .list();
            Set<UUID> unconfirmedSet = new LinkedHashSet<>();
            museUnconfirmed.forEach(t -> unconfirmedSet.add(t.id()));

            jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                    .param("task_ids", new SqlArrayValue("uuid", failedIds))
                    .update();

            List<TaskRecord> retries = new ArrayList<>();
            for (TaskRecord f : failed) {
                jdbc.sql(SETTLE_DELEGATED_FAILURES).param("task_id", f.id()).update();
                String reason = unconfirmedSet.contains(f.id()) ? "cleanup_unconfirmed" : "runtime_recovery";
                if (DaemonRuntimeCatalog.isAutoRetryable(reason, f.attempt(), f.maxAttempts())) {
                    TaskRecord retry = jdbc.sql(CREATE_RETRY_TASK)
                            .param("parent_id", f.id())
                            .param("fire_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                            .param("max_attempts", f.maxAttempts(), Types.INTEGER)
                            .param("runtime_mcp_overlay", f.runtimeMcpOverlay(), Types.OTHER)
                            .param("runtime_connected_apps", f.runtimeConnectedApps(), Types.OTHER)
                            .param("new_task_id", UuidV7.next(), Types.OTHER)
                            .query((rs, i) -> TaskRecord.fromResultSet(rs))
                            .optional()
                            .orElse(null);
                    if (retry != null) {
                        retries.add(retry);
                    }
                }
            }
            return new RecoveryOutcome(failed, retries);
        });

        Set<UUID> affectedAgents = new LinkedHashSet<>();
        for (TaskRecord f : outcome.orphaned()) {
            deleteTaskTokensBestEffort(f.id());
            stores.forgetReclaimHint(rt.id(), f.id());
            affectedAgents.add(f.agentId());
            publishTaskLifecycleEvent(rt.workspaceId(), "task:failed", f, Map.of(
                    "failure_reason", Objects.toString(f.failureReason(), "runtime_recovery"),
                    "error", Objects.toString(f.error(), "daemon restarted while task was in flight")));
            wakeupBroadcaster.notifyTaskTerminal(rt.id(), f.agentId(), f.id());
        }
        for (UUID aid : affectedAgents) {
            reconcileAgentStatusAndPublish(rt.workspaceId(), aid);
        }
        for (TaskRecord retry : outcome.retried()) {
            UUID targetRt = retry.runtimeId() != null ? retry.runtimeId() : rt.id();
            stores.bumpClaimVersion(targetRt);
            publishTaskLifecycleEvent(rt.workspaceId(), "task:queued", retry, Map.of());
            wakeupBroadcaster.notifyTaskAvailable(targetRt, retry.agentId(), retry.id());
        }
        stores.bumpClaimVersion(rt.id());
        return Map.of("orphaned", outcome.orphaned().size(), "retried", outcome.retried().size());
    }

    public ObjectNode claimEnvironmentCommands(DaemonPrincipal principal, String rawRuntimeId) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        Timestamp pendingAfter = Timestamp.from(Instant.now().minusSeconds(30));
        List<ObjectNode> cmds = jdbc.sql(CLAIM_ISSUE_ENV_COMMANDS)
                .param("runtime_id", rt.id())
                .param("pending_after", pendingAfter)
                .query((rs, i) -> {
                    ObjectNode c = json.createObjectNode();
                    c.put("id", rs.getObject("id", UUID.class).toString());
                    c.put("action", Objects.toString(rs.getString("action"), ""));
                    c.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
                    c.put("issue_id", rs.getObject("issue_id", UUID.class).toString());
                    UUID tid = rs.getObject("task_id", UUID.class);
                    c.put("task_id", tid == null ? "" : tid.toString());
                    c.put("local_key", Objects.toString(rs.getString("local_key"), ""));
                    c.put("repo", Objects.toString(rs.getString("repo"), ""));
                    c.put("name", Objects.toString(rs.getString("name"), ""));
                    return c;
                })
                .list();
        ObjectNode out = json.createObjectNode();
        ArrayNode arr = out.putArray("commands");
        cmds.forEach(arr::add);
        return out;
    }

    public record EnvironmentCommandResultRequest(
            boolean ok,
            String error,
            String output,
            String environment_key) {}

    public Map<String, Object> reportEnvironmentCommandResult(
            DaemonPrincipal principal,
            String rawRuntimeId,
            String rawCommandId,
            EnvironmentCommandResultRequest req) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        UUID commandId = DaemonAccessService.parseUuidOrBadRequest(rawCommandId, "command_id");
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        String status = req.ok() ? "succeeded" : "failed";
        String errText = req.ok() ? "" : DaemonRuntimeCatalog.sanitizePgText(Objects.toString(req.error(), "command failed"));
        String outText = req.output() == null ? null : DaemonRuntimeCatalog.sanitizePgText(req.output());
        if (outText != null && outText.length() > 256 * 1024) {
            outText = outText.substring(outText.length() - 256 * 1024);
        }
        String resultKey = DaemonRuntimeCatalog.sanitizePgText(Objects.toString(req.environment_key(), ""));

        record CmdRow(UUID issueId, String action) {}
        CmdRow completed = jdbc.sql(COMPLETE_ISSUE_ENV_COMMAND)
                .param("id", commandId)
                .param("runtime_id", rt.id())
                .param("status", status)
                .param("error", errText)
                .param("output", outText, Types.VARCHAR)
                .param("result_key", resultKey)
                .query((rs, i) -> new CmdRow(rs.getObject("issue_id", UUID.class), rs.getString("action")))
                .optional()
                .orElse(null);
        if (completed == null) {
            throw new DaemonApiException(404, "command not found");
        }
        if (!"logs".equals(completed.action())) {
            publishWorkspaceEvent(
                    rt.workspaceId(),
                    "environment:changed",
                    "system",
                    null,
                    Map.of("issue_id", completed.issueId().toString()),
                    null);
        }
        return Map.of("ok", true);
    }

    // =========================================================================
    // 3. Task-Scoped Lifecycle Routes (#28 - #46)
    // =========================================================================

    public record TaskStartRequest(List<String> capabilities, String runtime_id, String dispatched_at) {}

    public ObjectNode startTask(DaemonPrincipal principal, String rawTaskId, TaskStartRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        TaskRecord task = auth.task();

        Boolean waitingCleanup = jdbc.sql(TASK_WAITING_PROCESS_CLEANUP)
                .param("id", task.id())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(waitingCleanup)) {
            requeueFailedClaim(task);
            throw new DaemonApiException(409, "previous run is still stopping; task was requeued");
        }

        Boolean blockedCleanup = jdbc.sql(TASK_BLOCKED_PROCESS_CLEANUP)
                .param("task_id", task.id())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(blockedCleanup)) {
            jdbc.sql(FAIL_AGENT_TASK)
                    .param("id", task.id())
                    .param("error", "task blocked by unconfirmed process cleanup; manual rerun required")
                    .param("failure_reason", "cleanup_blocked")
                    .param("session_rollout_missing", false)
                    .param("session_id", null, Types.VARCHAR)
                    .param("work_dir", null, Types.VARCHAR)
                    .param("durable_work_dir", null, Types.VARCHAR)
                    .param("branch_name", null, Types.VARCHAR)
                    .param("retired_session_id", null, Types.VARCHAR)
                    .query((rs, i) -> true)
                    .optional();
            reconcileAgentStatusAndPublish(auth.workspaceId(), task.agentId());
            throw new DaemonApiException(409, "task blocked by unconfirmed process cleanup; manual rerun required");
        }

        List<String> caps = req == null || req.capabilities() == null ? List.of() : req.capabilities();
        boolean enableSupplement = caps.contains("task-supplement-v1");
        boolean enableCleanup = caps.contains("pi-process-cleanup-v1") || caps.contains("museapp-process-cleanup-v1");

        UUID claimRuntimeId = null;
        Instant claimDispatchedAt = null;
        if (req != null && req.runtime_id() != null && !req.runtime_id().isBlank()) {
            claimRuntimeId = DaemonAccessService.parseUuidOrBadRequest(req.runtime_id(), "runtime_id");
        }
        if (req != null && req.dispatched_at() != null && !req.dispatched_at().isBlank()) {
            try {
                claimDispatchedAt = DaemonRuntimeCatalog.parseRfc3339(req.dispatched_at());
            } catch (Exception e) {
                throw new DaemonApiException(400, "invalid dispatched_at");
            }
        }

        final UUID expectedRt = claimRuntimeId;
        final Instant expectedDispatched = claimDispatchedAt;

        TaskRecord started = requiresNewTx.execute(tx -> {
            if (expectedRt != null && expectedDispatched != null) {
                TaskRecord locked = jdbc.sql(LOCK_TASK_START_CLAIM)
                        .param("id", task.id())
                        .param("runtime_id", expectedRt)
                        .param("dispatched_at", Timestamp.from(expectedDispatched))
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
                if (locked == null) {
                    throw new DaemonApiException(409, "task claim is stale");
                }
                if ("running".equals(locked.status())) {
                    return locked; // Idempotent replay
                }
            } else if ("running".equals(task.status())) {
                return task;
            }

            TaskRecord transitioned = jdbc.sql(START_TASK_WITH_SUPPLEMENT)
                    .param("task_id", task.id())
                    .param("enable_task_supplement", enableSupplement)
                    .param("enable_process_cleanup", enableCleanup)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElse(null);
            if (transitioned == null) {
                if (expectedRt != null || expectedDispatched != null) {
                    throw new DaemonApiException(409, "task claim is stale");
                }
                throw new DaemonApiException(400, "task cannot be started from status " + task.status());
            }
            return transitioned;
        });

        stores.forgetReclaimHint(auth.runtime().id(), task.id());
        reconcileAgentStatusAndPublish(auth.workspaceId(), started.agentId());
        publishTaskLifecycleEvent(auth.workspaceId(), "task:running", started, Map.of());
        return hydrator.hydrateStatusResponse(started, auth.workspaceId());
    }

    public record TaskProgressRequest(String summary, int step, int total) {}

    public Map<String, Object> reportTaskProgress(
            DaemonPrincipal principal, String rawTaskId, TaskProgressRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("task_id", auth.task().id().toString());
        payload.put("summary", Objects.toString(req.summary(), ""));
        payload.put("step", req.step());
        payload.put("total", req.total());
        publishWorkspaceEvent(auth.workspaceId(), "task:progress", "agent", auth.task().agentId(), payload, null);
        return Map.of("status", "ok");
    }

    public record TaskMessageItem(
            String call_id,
            int seq,
            String type,
            String tool,
            String content,
            JsonNode input,
            String output,
            String created_at,
            Boolean output_truncated,
            String idempotency_key) {}

    public record TaskMessageBatchRequest(List<TaskMessageItem> messages) {}

    public Map<String, Object> reportTaskMessages(
            DaemonPrincipal principal, String rawTaskId, TaskMessageBatchRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (req == null || req.messages() == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        if (req.messages().isEmpty()) {
            return Map.of("status", "ok");
        }
        int n = req.messages().size();
        Object[] ids = new Object[n];
        Object[] seqs = new Object[n];
        Object[] types = new Object[n];
        Object[] tools = new Object[n];
        Object[] callIds = new Object[n];
        Object[] contents = new Object[n];
        Object[] inputs = new Object[n];
        Object[] outputs = new Object[n];
        Object[] createdAts = new Object[n];
        Object[] truncations = new Object[n];

        for (int i = 0; i < n; i++) {
            TaskMessageItem m = req.messages().get(i);
            if (m == null || m.type() == null || m.type().isBlank()) {
                throw new DaemonApiException(400, "message type is required");
            }
            UUID msgId = (m.idempotency_key() != null && !m.idempotency_key().isBlank())
                    ? DaemonRuntimeCatalog.deterministicMessageId(auth.task().id(), m.idempotency_key().strip())
                    : UuidV7.next();
            ids[i] = msgId;
            seqs[i] = m.seq();
            types[i] = DaemonRuntimeCatalog.sanitizePgText(m.type().strip());
            tools[i] = DaemonRuntimeCatalog.sanitizePgText(Objects.toString(m.tool(), ""));
            callIds[i] = DaemonRuntimeCatalog.sanitizePgText(Objects.toString(m.call_id(), ""));
            contents[i] = DaemonRuntimeCatalog.sanitizePgText(Objects.toString(m.content(), ""));
            String inputStr = "";
            if (m.input() != null && !m.input().isNull()) {
                try {
                    inputStr = DaemonRuntimeCatalog.sanitizePgText(json.writeValueAsString(m.input()));
                } catch (Exception ignored) {
                }
            }
            inputs[i] = inputStr;
            outputs[i] = DaemonRuntimeCatalog.sanitizePgText(Objects.toString(m.output(), ""));
            String createdStr = "";
            if (m.created_at() != null && !m.created_at().isBlank()) {
                try {
                    DaemonRuntimeCatalog.parseRfc3339(m.created_at());
                    createdStr = m.created_at().strip();
                } catch (Exception ignored) {
                }
            }
            createdAts[i] = createdStr;
            truncations[i] = m.output_truncated() == null ? "" : m.output_truncated().toString();
        }

        List<ObjectNode> inserted = jdbc.sql(CREATE_TASK_MESSAGES)
                .param("task_id", auth.task().id())
                .param("ids", new SqlArrayValue("uuid", ids))
                .param("seqs", new SqlArrayValue("int4", seqs))
                .param("types", new SqlArrayValue("text", types))
                .param("tools", new SqlArrayValue("text", tools))
                .param("call_ids", new SqlArrayValue("text", callIds))
                .param("contents", new SqlArrayValue("text", contents))
                .param("inputs", new SqlArrayValue("text", inputs))
                .param("outputs", new SqlArrayValue("text", outputs))
                .param("created_ats", new SqlArrayValue("text", createdAts))
                .param("output_truncations", new SqlArrayValue("text", truncations))
                .query((rs, idx) -> mapTaskMessageRow(rs))
                .list();

        boolean restrictedToolDetails = isToolDetailsRestricted(auth.task().agentId());
        for (ObjectNode row : inserted) {
            if (!restrictedToolDetails) {
                Map<String, Object> evt = json.convertValue(row, Map.class);
                publishWorkspaceEvent(auth.workspaceId(), "task:message", "agent", auth.task().agentId(), evt, null);
            }
        }
        return Map.of("status", "ok");
    }

    public List<ObjectNode> listTaskMessages(DaemonPrincipal principal, String rawTaskId, String sinceSeqParam) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        int sinceSeq = 0;
        if (sinceSeqParam != null && !sinceSeqParam.isBlank()) {
            try {
                sinceSeq = Integer.parseInt(sinceSeqParam.strip());
            } catch (NumberFormatException e) {
                throw new DaemonApiException(400, "invalid since_seq");
            }
        }
        if (sinceSeq > 0) {
            return jdbc.sql(LIST_TASK_MESSAGES_SINCE)
                    .param("task_id", auth.task().id())
                    .param("seq", sinceSeq)
                    .query((rs, i) -> mapTaskMessageRow(rs))
                    .list();
        }
        return jdbc.sql(LIST_TASK_MESSAGES)
                .param("task_id", auth.task().id())
                .query((rs, i) -> mapTaskMessageRow(rs))
                .list();
    }

    public record TaskUsageEntry(
            String provider,
            String model,
            long input_tokens,
            long output_tokens,
            long cache_read_tokens,
            long cache_write_tokens,
            Long cost_usd_ticks,
            Long credits_micros) {}

    public record TaskUsageBatchRequest(List<TaskUsageEntry> usage) {}

    public Map<String, Object> reportTaskUsage(
            DaemonPrincipal principal, String rawTaskId, TaskUsageBatchRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (req == null || req.usage() == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        Map<String, TaskUsageEntry> folded = new LinkedHashMap<>();
        for (TaskUsageEntry item : req.usage()) {
            if (item == null || item.provider() == null || item.provider().isBlank()
                    || item.model() == null || item.model().isBlank()) {
                continue;
            }
            String provider = item.provider().strip().toLowerCase(Locale.ROOT);
            String model = item.model().strip();
            String key = provider + "\0" + model.toLowerCase(Locale.ROOT);
            folded.merge(key, new TaskUsageEntry(
                    provider,
                    model,
                    Math.max(0L, item.input_tokens()),
                    Math.max(0L, item.output_tokens()),
                    Math.max(0L, item.cache_read_tokens()),
                    Math.max(0L, item.cache_write_tokens()),
                    item.cost_usd_ticks(),
                    item.credits_micros()), (a, b) -> new TaskUsageEntry(
                    a.provider(),
                    a.model(),
                    a.input_tokens() + b.input_tokens(),
                    a.output_tokens() + b.output_tokens(),
                    a.cache_read_tokens() + b.cache_read_tokens(),
                    a.cache_write_tokens() + b.cache_write_tokens(),
                    b.cost_usd_ticks() != null ? b.cost_usd_ticks() : a.cost_usd_ticks(),
                    b.credits_micros() != null ? b.credits_micros() : a.credits_micros()));
        }

        for (TaskUsageEntry entry : folded.values()) {
            jdbc.sql(UPSERT_TASK_USAGE)
                    .param("task_id", auth.task().id())
                    .param("provider", entry.provider())
                    .param("model", entry.model())
                    .param("input_tokens", entry.input_tokens())
                    .param("output_tokens", entry.output_tokens())
                    .param("cache_read_tokens", entry.cache_read_tokens())
                    .param("cache_write_tokens", entry.cache_write_tokens())
                    .param("cost_usd_ticks", entry.cost_usd_ticks(), Types.BIGINT)
                    .param("credits_micros", entry.credits_micros(), Types.BIGINT)
                    .update();
        }

        Map<String, Object> evt = new LinkedHashMap<>();
        evt.put("task_id", auth.task().id().toString());
        if (auth.task().issueId() != null) {
            evt.put("issue_id", auth.task().issueId().toString());
        }
        if (auth.task().chatSessionId() != null) {
            evt.put("chat_session_id", auth.task().chatSessionId().toString());
        }
        if (auth.task().docId() != null) {
            evt.put("doc_id", auth.task().docId().toString());
        }
        publishWorkspaceEvent(auth.workspaceId(), "task:usage_updated", "agent", auth.task().agentId(), evt, null);
        return Map.of("status", "ok");
    }

    public void reportTaskRateLimits(DaemonPrincipal principal, String rawTaskId, JsonNode body) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (auth.task().runtimeId() == null) {
            throw new DaemonApiException(409, "task has no runtime");
        }
        if (body == null || !body.isObject() || !body.has("rate_limits") || !body.get("rate_limits").isObject()) {
            throw new DaemonApiException(400, "invalid rate limits");
        }
        JsonNode rl = body.get("rate_limits");
        String observedAtRaw = rl.path("observed_at").asText("");
        if (observedAtRaw.isBlank()) {
            throw new DaemonApiException(400, "invalid rate limits");
        }
        Instant observedAt;
        try {
            observedAt = DaemonRuntimeCatalog.parseRfc3339(observedAtRaw);
        } catch (Exception e) {
            throw new DaemonApiException(400, "invalid rate limits");
        }
        String snapshotJson;
        try {
            snapshotJson = json.writeValueAsString(rl);
        } catch (Exception e) {
            throw new DaemonApiException(400, "invalid rate limits");
        }
        jdbc.sql(UPSERT_RUNTIME_RATE_LIMIT)
                .param("runtime_id", auth.task().runtimeId())
                .param("workspace_id", auth.workspaceId())
                .param("snapshot", snapshotJson, Types.OTHER)
                .param("observed_at", Timestamp.from(observedAt))
                .update();
    }

    public record PinTaskSessionRequest(String session_id, String work_dir) {}

    public void pinTaskSession(DaemonPrincipal principal, String rawTaskId, PinTaskSessionRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        String sessionId = req.session_id() == null || req.session_id().isBlank() ? null : req.session_id().strip();
        String workDir = req.work_dir() == null || req.work_dir().isBlank() ? null : req.work_dir().strip();
        if (sessionId == null && workDir == null) {
            throw new DaemonApiException(400, "session_id or work_dir required");
        }
        requiresNewTx.executeWithoutResult(tx -> {
            jdbc.sql(LOCK_CHAT_SESSION_FOR_TASK).param("task_id", auth.task().id()).query(UUID.class).optional();
            jdbc.sql(UPDATE_TASK_SESSION)
                    .param("id", auth.task().id())
                    .param("session_id", sessionId, Types.VARCHAR)
                    .param("work_dir", workDir, Types.VARCHAR)
                    .update();
            if ("cancelled".equals(auth.task().status())
                    && auth.task().chatSessionId() != null
                    && sessionId != null
                    && auth.task().runtimeId() != null) {
                try {
                    jdbc.sql(ADVANCE_CANCELLED_CHAT_POINTER)
                            .param("id", auth.task().chatSessionId())
                            .param("task_id", auth.task().id())
                            .param("session_id", sessionId)
                            .param("work_dir", Objects.toString(workDir, ""))
                            .param("runtime_id", auth.task().runtimeId())
                            .update();
                } catch (DataAccessException ignored) {
                }
            }
        });
    }

    public void reportTaskContextReceipt(DaemonPrincipal principal, String rawTaskId, JsonNode body) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (body == null || !body.isObject() || !body.has("receipt") || !body.get("receipt").isObject()) {
            throw new DaemonApiException(400, "invalid receipt");
        }
        JsonNode receipt = body.get("receipt");
        if (receipt.path("schema_version").asInt(0) < 1 || receipt.path("runtime").asText("").isBlank()) {
            throw new DaemonApiException(400, "invalid receipt");
        }
        String receiptJson;
        try {
            receiptJson = json.writeValueAsString(receipt);
        } catch (Exception e) {
            throw new DaemonApiException(400, "invalid receipt");
        }
        jdbc.sql(UPSERT_CONTEXT_RECEIPT)
                .param("task_id", auth.task().id())
                .param("workspace_id", auth.workspaceId())
                .param("issue_id", auth.task().issueId(), Types.OTHER)
                .param("receipt", receiptJson, Types.OTHER)
                .update();
    }

    public record ReportedEnvironmentItem(
            String key,
            String source,
            String kind,
            String repo,
            String name,
            String label,
            String url,
            Integer port,
            String state,
            String detail,
            String started_at,
            String expires_at,
            String excerpt) {}

    public record ReportTaskEnvironmentsRequest(
            Boolean controllable,
            List<ReportedEnvironmentItem> environments) {}

    public Map<String, Object> reportTaskEnvironments(
            DaemonPrincipal principal, String rawTaskId, ReportTaskEnvironmentsRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        List<ReportedEnvironmentItem> envs = req.environments() == null ? List.of() : req.environments();
        if (envs.size() > 50) {
            throw new DaemonApiException(400, "too many environments");
        }
        Set<String> seenKeys = new LinkedHashSet<>();
        for (ReportedEnvironmentItem e : envs) {
            if (e == null || e.key() == null || e.key().isBlank() || e.key().length() > 128) {
                throw new DaemonApiException(400, "invalid environment key");
            }
            if (!seenKeys.add(e.key())) {
                throw new DaemonApiException(400, "duplicate environment key: " + e.key());
            }
            if (e.name() == null || e.name().isBlank() || e.name().length() > 64) {
                throw new DaemonApiException(400, "invalid environment name");
            }
            if (!Set.of("config", "detected").contains(Objects.toString(e.source(), ""))) {
                throw new DaemonApiException(400, "invalid environment source");
            }
            if (!Set.of("server", "app").contains(Objects.toString(e.kind(), ""))) {
                throw new DaemonApiException(400, "invalid environment kind");
            }
            if (!Set.of("starting", "running", "exited", "stopped").contains(Objects.toString(e.state(), ""))) {
                throw new DaemonApiException(400, "invalid environment state");
            }
        }
        if (auth.task().issueId() == null) {
            return Map.of("accepted", 0);
        }
        boolean controllable = Boolean.TRUE.equals(req.controllable());
        requiresNewTx.executeWithoutResult(tx -> {
            jdbc.sql(LIST_OPEN_ISSUE_ENVS).param("task_id", auth.task().id()).query((rs, i) -> true).list();
            for (ReportedEnvironmentItem e : envs) {
                Instant startedAt = e.started_at() != null && !e.started_at().isBlank()
                        ? DaemonRuntimeCatalog.parseRfc3339(e.started_at())
                        : Instant.now();
                Instant expiresAt = e.expires_at() != null && !e.expires_at().isBlank()
                        ? DaemonRuntimeCatalog.parseRfc3339(e.expires_at())
                        : null;
                jdbc.sql(UPSERT_ISSUE_ENV)
                        .param("workspace_id", auth.workspaceId())
                        .param("issue_id", auth.task().issueId())
                        .param("task_id", auth.task().id())
                        .param("runtime_id", auth.runtime().id())
                        .param("agent_id", auth.task().agentId())
                        .param("local_key", e.key())
                        .param("source", e.source())
                        .param("kind", e.kind())
                        .param("repo", Objects.toString(e.repo(), ""))
                        .param("name", e.name())
                        .param("label", Objects.toString(e.label(), ""))
                        .param("url", Objects.toString(e.url(), ""))
                        .param("port", e.port() == null ? 0 : e.port())
                        .param("state", e.state())
                        .param("detail", Objects.toString(e.detail(), ""))
                        .param("started_at", Timestamp.from(startedAt))
                        .param("expires_at", expiresAt == null ? null : Timestamp.from(expiresAt), Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("excerpt", "exited".equals(e.state()) ? Objects.toString(e.excerpt(), "") : "")
                        .param("controllable", controllable)
                        .query((rs, i) -> true)
                        .single();
            }
            jdbc.sql(END_MISSING_ISSUE_ENVS)
                    .param("task_id", auth.task().id())
                    .param("keep_keys", new SqlArrayValue("text", seenKeys.toArray()))
                    .update();
        });
        publishWorkspaceEvent(
                auth.workspaceId(),
                "environment:changed",
                "agent",
                auth.task().agentId(),
                Map.of("issue_id", auth.task().issueId().toString()),
                null);
        return Map.of("accepted", envs.size());
    }

    public record EnvironmentConfigEntry(String repo, String name, String label, String start) {}
    public record ReportTaskEnvironmentConfigsRequest(List<EnvironmentConfigEntry> environments) {}

    public Map<String, Object> reportTaskEnvironmentConfigs(
            DaemonPrincipal principal, String rawTaskId, ReportTaskEnvironmentConfigsRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        List<EnvironmentConfigEntry> envs = req.environments() == null ? List.of() : req.environments();
        if (envs.size() > 50) {
            throw new DaemonApiException(400, "too many environment configs");
        }
        for (EnvironmentConfigEntry e : envs) {
            if (e == null || e.name() == null || !ENV_CONFIG_NAME.matcher(e.name()).matches()) {
                throw new DaemonApiException(400, "invalid environment config name");
            }
            if (e.repo() != null && (e.repo().contains("/") || e.repo().contains("\\") || e.repo().contains(".."))) {
                throw new DaemonApiException(400, "invalid environment config repo");
            }
            if (e.start() == null || e.start().isBlank()) {
                throw new DaemonApiException(400, "environment start command is required");
            }
        }
        if (auth.task().issueId() == null) {
            return Map.of("accepted", 0);
        }
        String envsJson;
        try {
            envsJson = json.writeValueAsString(envs);
        } catch (Exception e) {
            throw new DaemonApiException(400, "invalid environment configs");
        }
        jdbc.sql(UPSERT_ISSUE_ENV_CONFIG)
                .param("task_id", auth.task().id())
                .param("workspace_id", auth.workspaceId())
                .param("issue_id", auth.task().issueId())
                .param("runtime_id", auth.runtime().id())
                .param("environments", envsJson, Types.OTHER)
                .update();
        publishWorkspaceEvent(
                auth.workspaceId(),
                "environment:changed",
                "agent",
                auth.task().agentId(),
                Map.of("issue_id", auth.task().issueId().toString()),
                null);
        return Map.of("accepted", envs.size());
    }

    public record WaitLocalDirectoryRequest(String reason) {}

    public ObjectNode markTaskWaitingLocalDirectory(
            DaemonPrincipal principal, String rawTaskId, WaitLocalDirectoryRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        String cleanReason = DaemonRuntimeCatalog.sanitizeWaitReason(req == null ? "" : req.reason());
        TaskRecord updated = jdbc.sql(MARK_WAITING_LOCAL_DIR)
                .param("id", auth.task().id())
                .param("wait_reason", cleanReason.isEmpty() ? null : cleanReason, Types.VARCHAR)
                .param("prepare_lease_secs", PREPARE_LEASE_SECS)
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .optional()
                .orElse(null);
        if (updated == null) {
            throw new DaemonApiException(400, "task cannot enter waiting_local_directory from status " + auth.task().status());
        }
        stores.forgetReclaimHint(auth.runtime().id(), updated.id());
        reconcileAgentStatusAndPublish(auth.workspaceId(), updated.agentId());
        Map<String, Object> extra = cleanReason.isEmpty() ? Map.of() : Map.of("wait_reason", cleanReason);
        publishTaskLifecycleEvent(auth.workspaceId(), "task:waiting_local_directory", updated, extra);
        return hydrator.hydrateStatusResponse(updated, auth.workspaceId());
    }

    public record ClaimSupplementRequest(List<String> capabilities) {}

    public ObjectNode claimTaskSupplement(
            DaemonPrincipal principal, String rawTaskId, ClaimSupplementRequest req) {
        UUID taskId = DaemonAccessService.parseUuidOrBadRequest(rawTaskId, "task_id");
        boolean includeAgentAuthored = req != null
                && req.capabilities() != null
                && req.capabilities().contains("task-supplement-author-v1");

        // Fast-path idle gate check
        SupplementIdleMarker idle = stores.checkSupplementIdle(taskId);
        if (idle != null) {
            access.requireDaemonRuntimeAuthorized(
                    principal, idle.workspaceId(), idle.runtimeDaemonId(), idle.runtimeOwnerId());
            return json.createObjectNode();
        }

        long observedGateVersion = stores.currentSupplementGateVersion(taskId);
        record ClaimState(
                String status,
                UUID issueId,
                UUID chatSessionId,
                UUID runtimeId,
                UUID scopeWorkspaceId,
                UUID runtimeWorkspaceId,
                String runtimeDaemonId,
                UUID runtimeOwnerId,
                boolean hasClaimable) {}

        ClaimState state = jdbc.sql(GET_SUPPLEMENT_CLAIM_STATE)
                .param("task_id", taskId)
                .param("include_agent_authored", includeAgentAuthored)
                .query((rs, i) -> new ClaimState(
                        rs.getString("status"),
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("chat_session_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("scope_workspace_id", UUID.class),
                        rs.getObject("runtime_workspace_id", UUID.class),
                        rs.getString("runtime_daemon_id"),
                        rs.getObject("runtime_owner_id", UUID.class),
                        rs.getBoolean("has_claimable")))
                .optional()
                .orElse(null);

        if (state == null) {
            throw new DaemonApiException(404, "task not found");
        }
        UUID workspaceId = state.scopeWorkspaceId();
        if (workspaceId == null) {
            AuthorizedTask fallback = access.requireDaemonTaskAccess(principal, rawTaskId);
            workspaceId = fallback.workspaceId();
        } else {
            access.requireDaemonWorkspaceAccess(principal, workspaceId);
            if (state.runtimeId() == null
                    || !workspaceId.equals(state.runtimeWorkspaceId())
                    || !access.daemonRuntimeBindingAllowed(principal, state.runtimeDaemonId(), state.runtimeOwnerId())) {
                throw new DaemonApiException(404, "task not found");
            }
        }

        if (!"running".equals(state.status()) || !state.hasClaimable()) {
            if ("running".equals(state.status())) {
                stores.markSupplementIdle(
                        taskId, observedGateVersion, workspaceId, state.runtimeId(),
                        state.runtimeDaemonId(), state.runtimeOwnerId());
            }
            return json.createObjectNode();
        }

        if (state.chatSessionId() != null && state.issueId() == null) {
            return jdbc.sql(CLAIM_NEXT_CHAT_SUPPLEMENT)
                    .param("task_id", taskId)
                    .query((rs, i) -> {
                        UUID msgId = rs.getObject("message_id", UUID.class);
                        ObjectNode out = json.createObjectNode();
                        out.put("comment_id", msgId.toString());
                        out.put("author_type", "member");
                        out.put("author_name", Objects.toString(rs.getString("author_name"), "a user"));
                        out.put("content", Objects.toString(rs.getString("content"), ""));
                        attachSupplementFiles(out, "chat_message_id", msgId);
                        return out;
                    })
                    .optional()
                    .orElseGet(json::createObjectNode);
        }

        return jdbc.sql(CLAIM_NEXT_TASK_SUPPLEMENT)
                .param("task_id", taskId)
                .param("include_agent_authored", includeAgentAuthored)
                .query((rs, i) -> {
                    UUID cid = rs.getObject("comment_id", UUID.class);
                    ObjectNode out = json.createObjectNode();
                    out.put("comment_id", cid.toString());
                    out.put("author_type", Objects.toString(rs.getString("author_type"), "member"));
                    out.put("author_name", Objects.toString(rs.getString("author_name"), "a user"));
                    out.put("content", Objects.toString(rs.getString("content"), ""));
                    attachSupplementFiles(out, "comment_id", cid);
                    return out;
                })
                .optional()
                .orElseGet(json::createObjectNode);
    }

    private void attachSupplementFiles(ObjectNode out, String fkColumn, UUID ownerId) {
        List<ObjectNode> atts = jdbc.sql(
                        "SELECT id, filename, content_type, size_bytes FROM attachment WHERE " + fkColumn + " = :id ORDER BY created_at ASC")
                .param("id", ownerId)
                .query((rs, i) -> {
                    ObjectNode a = json.createObjectNode();
                    a.put("id", rs.getObject("id", UUID.class).toString());
                    a.put("filename", Objects.toString(rs.getString("filename"), ""));
                    a.put("content_type", Objects.toString(rs.getString("content_type"), "application/octet-stream"));
                    a.put("size_bytes", rs.getLong("size_bytes"));
                    return a;
                })
                .list();
        if (!atts.isEmpty()) {
            ArrayNode arr = out.putArray("attachments");
            atts.forEach(arr::add);
        }
    }

    public record AckSupplementRequest(boolean delivered, String error) {}

    public ObjectNode ackTaskSupplement(
            DaemonPrincipal principal,
            String rawTaskId,
            String rawCommentId,
            AckSupplementRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        UUID commentId = DaemonAccessService.parseUuidOrBadRequest(rawCommentId, "comment_id");
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        String normError = normalizeSupplementError(req.error());

        if (auth.task().chatSessionId() != null && auth.task().issueId() == null) {
            if (req.delivered()) {
                Boolean acked = jdbc.sql(ACK_CHAT_SUPPLEMENT)
                        .param("task_id", auth.task().id())
                        .param("message_id", commentId)
                        .query((rs, i) -> true)
                        .optional()
                        .orElse(false);
                if (!acked) {
                    throw new DaemonApiException(409, "additional message is no longer deliverable");
                }
            } else {
                requiresNewTx.executeWithoutResult(tx -> {
                    jdbc.sql(LOCK_UNDELIVERED_CHAT_SUPPLEMENTS)
                            .param("task_id", auth.task().id())
                            .query((rs, i) -> true)
                            .list();
                    jdbc.sql("UPDATE chat_task_supplement SET status = 'withdrawn' WHERE task_id = :tid AND message_id = :mid")
                            .param("tid", auth.task().id())
                            .param("mid", commentId)
                            .update();
                });
            }
            stores.bumpSupplementGate(auth.task().id());
            return json.createObjectNode();
        }

        ObjectNode out = json.createObjectNode();
        if (req.delivered()) {
            Timestamp deliveredAt = jdbc.sql(ACK_SUPPLEMENT_DELIVERED)
                    .param("task_id", auth.task().id())
                    .param("comment_id", commentId)
                    .query((rs, i) -> rs.getTimestamp("delivered_at"))
                    .optional()
                    .orElse(null);
            if (deliveredAt == null) {
                throw new DaemonApiException(409, "additional message is no longer deliverable");
            }
            out.put("supplement_task_id", auth.task().id().toString());
            out.put("supplement_status", "delivered");
            out.put("supplement_delivered_at", DaemonRuntimeCatalog.formatRfc3339(deliveredAt));
        } else {
            Boolean failed = jdbc.sql(ACK_SUPPLEMENT_FAILED)
                    .param("task_id", auth.task().id())
                    .param("comment_id", commentId)
                    .param("failure_reason", normError)
                    .query((rs, i) -> true)
                    .optional()
                    .orElse(false);
            if (!failed) {
                throw new DaemonApiException(409, "additional message is no longer deliverable");
            }
            out.put("supplement_task_id", auth.task().id().toString());
            out.put("supplement_status", "failed");
            out.put("supplement_failure_reason", normError);
        }
        stores.bumpSupplementGate(auth.task().id());
        if (auth.task().issueId() != null) {
            publishWorkspaceEvent(
                    auth.workspaceId(),
                    "comment:updated",
                    "system",
                    null,
                    Map.of("issue_id", auth.task().issueId().toString(), "comment_id", commentId.toString()),
                    null);
        }
        return out;
    }

    private static String normalizeSupplementError(String raw) {
        if (raw == null || raw.isBlank()) {
            return "provider_rejected";
        }
        String trimmed = raw.strip();
        return Set.of("turn_not_started", "provider_rejected", "timeout", "turn_ended").contains(trimmed)
                ? trimmed
                : "provider_rejected";
    }

    public record TaskCancelAckRequest(
            Boolean process_cleanup_confirmed,
            String branch_name,
            String durable_work_dir,
            String error_message,
            String failure_reason) {}

    public Map<String, Object> ackTaskCancelled(
            DaemonPrincipal principal, String rawTaskId, TaskCancelAckRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        TaskRecord task = auth.task();
        if (!"cancelled".equals(task.status())) {
            return Map.of("status", "ok", "finalized", false);
        }
        if (req != null) {
            if (req.branch_name() != null && !req.branch_name().isBlank()) {
                jdbc.sql(SET_BRANCH_IF_CANCELLED)
                        .param("id", task.id())
                        .param("branch_name", req.branch_name().strip())
                        .update();
            }
            if (req.durable_work_dir() != null && !req.durable_work_dir().isBlank()) {
                jdbc.sql(SET_DURABLE_WORKDIR_IF_CANCELLED)
                        .param("id", task.id())
                        .param("durable_work_dir", req.durable_work_dir().strip())
                        .update();
            }
            if (req.error_message() != null && !req.error_message().isBlank()) {
                jdbc.sql(SET_ERROR_IF_EMPTY_CANCELLED)
                        .param("id", task.id())
                        .param("error", req.error_message().strip())
                        .param("failure_reason", req.failure_reason() == null || req.failure_reason().isBlank()
                                ? null : req.failure_reason().strip(), Types.VARCHAR)
                        .update();
            }
            if (Boolean.FALSE.equals(req.process_cleanup_confirmed())) {
                String msg = req.error_message() != null && !req.error_message().isBlank()
                        ? req.error_message().strip()
                        : "local agent process cleanup could not be confirmed";
                TaskRecord failed = jdbc.sql(FAIL_CANCELLED_PROCESS_CLEANUP)
                        .param("id", task.id())
                        .param("error_message", msg)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
                if (failed != null) {
                    publishTaskLifecycleEvent(auth.workspaceId(), "task:failed", failed, Map.of(
                            "failure_reason", "cleanup_unconfirmed",
                            "error", Objects.toString(failed.error(), msg)));
                }
            } else if (Boolean.TRUE.equals(req.process_cleanup_confirmed())) {
                jdbc.sql(CLEAR_PROCESS_CLEANUP_PENDING).param("id", task.id()).update();
                stores.bumpClaimVersion(auth.runtime().id());
                wakeupBroadcaster.notifyRuntimeMayHaveWork(auth.runtime().id());
            }
        }

        // Finalize deferred cancelled chat if armed.
        TaskRecord claimedDeferred = jdbc.sql(CLAIM_CHAT_FINALIZE_DEFERRED)
                .param("id", task.id())
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .optional()
                .orElse(null);
        if (claimedDeferred != null && claimedDeferred.chatSessionId() != null) {
            finalizeDeferredCancelledChat(auth.workspaceId(), claimedDeferred);
        }
        return Map.of("status", "ok", "finalized", true);
    }

    private void finalizeDeferredCancelledChat(UUID workspaceId, TaskRecord task) {
        Boolean hasTranscript = jdbc.sql("SELECT EXISTS(SELECT 1 FROM task_message WHERE task_id = :tid)")
                .param("tid", task.id())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(hasTranscript)) {
            jdbc.sql("""
                    INSERT INTO chat_message (id, chat_session_id, task_id, role, content)
                    VALUES (:id, :cs, :tid, 'assistant', 'Stopped.')
                    """)
                    .param("id", UuidV7.next())
                    .param("cs", task.chatSessionId())
                    .param("tid", task.id())
                    .update();
        }
        publishWorkspaceEvent(
                workspaceId,
                "chat:cancel_finalized",
                "system",
                null,
                Map.of("chat_session_id", task.chatSessionId().toString(), "task_id", task.id().toString()),
                null);
    }

    public record TaskCompleteRequest(
            String pr_url,
            String output,
            String session_id,
            String work_dir,
            String durable_work_dir,
            String branch_name,
            boolean session_rollout_missing,
            String retired_session_id) {}

    public ObjectNode completeTask(DaemonPrincipal principal, String rawTaskId, TaskCompleteRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        TaskRecord existing = auth.task();

        if (Set.of("completed", "failed", "cancelled").contains(existing.status())) {
            if ("cancelled".equals(existing.status()) && req != null) {
                if (req.branch_name() != null && !req.branch_name().isBlank()) {
                    jdbc.sql(SET_BRANCH_IF_CANCELLED).param("id", existing.id()).param("branch_name", req.branch_name().strip()).update();
                }
                if (req.durable_work_dir() != null && !req.durable_work_dir().isBlank()) {
                    jdbc.sql(SET_DURABLE_WORKDIR_IF_CANCELLED).param("id", existing.id()).param("durable_work_dir", req.durable_work_dir().strip()).update();
                }
                if (req.retired_session_id() != null && !req.retired_session_id().isBlank()) {
                    jdbc.sql(SET_RETIRED_SESSION_IF_CANCELLED).param("id", existing.id()).param("retired_session_id", req.retired_session_id().strip()).update();
                }
            }
            return hydrator.hydrateStatusResponse(taskQueueService.getTask(existing.id()), auth.workspaceId());
        }

        ObjectNode resultJson = json.createObjectNode();
        if (existing.resultJson() != null && !existing.resultJson().isBlank()) {
            try {
                JsonNode prev = json.readTree(existing.resultJson());
                if (prev != null && prev.isObject()) {
                    resultJson.setAll((ObjectNode) prev);
                }
            } catch (Exception ignored) {
            }
        }
        String outputText = req == null || req.output() == null ? "" : DaemonRuntimeCatalog.sanitizePgText(req.output());
        String prUrl = req == null || req.pr_url() == null ? "" : DaemonRuntimeCatalog.sanitizePgText(req.pr_url().strip());
        if (!outputText.isEmpty()) {
            resultJson.put("output", outputText);
        }
        if (!prUrl.isEmpty()) {
            resultJson.put("pr_url", prUrl);
        }

        String sessionId = req != null && req.session_id() != null && !req.session_id().isBlank()
                ? req.session_id().strip() : existing.sessionId();
        String workDir = req != null && req.work_dir() != null && !req.work_dir().isBlank()
                ? req.work_dir().strip() : existing.workDir();
        String durableWorkDir = req != null && req.durable_work_dir() != null && !req.durable_work_dir().isBlank()
                ? req.durable_work_dir().strip() : null;
        String branchName = req != null && req.branch_name() != null && !req.branch_name().isBlank()
                ? req.branch_name().strip() : null;
        String retiredSession = req != null && req.retired_session_id() != null && !req.retired_session_id().isBlank()
                ? req.retired_session_id().strip() : null;
        boolean rolloutMissing = req != null && req.session_rollout_missing();

        String tmpResult;
        try {
            tmpResult = json.writeValueAsString(resultJson);
        } catch (Exception e) {
            tmpResult = "{}";
        }
        final String serializedResult = tmpResult;

        TaskRecord completed = requiresNewTx.execute(tx -> {
            jdbc.sql(LOCK_CHAT_SESSION_FOR_TASK).param("task_id", existing.id()).query(UUID.class).optional();
            TaskRecord row = jdbc.sql(COMPLETE_AGENT_TASK)
                    .param("id", existing.id())
                    .param("result", serializedResult, Types.OTHER)
                    .param("session_id", sessionId, Types.VARCHAR)
                    .param("work_dir", workDir, Types.VARCHAR)
                    .param("session_rollout_missing", rolloutMissing)
                    .param("durable_work_dir", durableWorkDir, Types.VARCHAR)
                    .param("branch_name", branchName, Types.VARCHAR)
                    .param("retired_session_id", retiredSession, Types.VARCHAR)
                    .query((rs, i) -> TaskRecord.fromResultSet(rs))
                    .optional()
                    .orElse(null);
            if (row == null) {
                return null;
            }
            jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                    .param("task_ids", new SqlArrayValue("uuid", new Object[]{row.id()}))
                    .update();
            jdbc.sql(SETTLE_DELEGATED_FAILURES).param("task_id", row.id()).update();

            if (row.chatSessionId() != null) {
                updateChatSessionOnCompletion(row, outputText, rolloutMissing);
            }
            return row;
        });

        if (completed == null) {
            return hydrator.hydrateStatusResponse(taskQueueService.getTask(existing.id()), auth.workspaceId());
        }

        // Post-commit side effects
        deleteTaskTokensBestEffort(completed.id());
        stores.forgetReclaimHint(auth.runtime().id(), completed.id());
        stores.bumpClaimVersion(auth.runtime().id());

        if (completed.issueId() != null && !outputText.isBlank()) {
            maybeSynthesizeFallbackAgentComment(auth.workspaceId(), completed, outputText);
        }
        if (completed.chatSessionId() != null) {
            publishWorkspaceEvent(
                    auth.workspaceId(),
                    "chat:done",
                    "agent",
                    completed.agentId(),
                    Map.of("chat_session_id", completed.chatSessionId().toString(), "task_id", completed.id().toString()),
                    null);
        }
        reconcileAgentStatusAndPublish(auth.workspaceId(), completed.agentId());
        publishTaskLifecycleEvent(auth.workspaceId(), "task:completed", completed, Map.of());
        wakeupBroadcaster.notifyTaskTerminal(auth.runtime().id(), completed.agentId(), completed.id());
        wakeupBroadcaster.notifyRuntimeMayHaveWork(auth.runtime().id());

        return hydrator.hydrateStatusResponse(completed, auth.workspaceId());
    }

    private void updateChatSessionOnCompletion(TaskRecord completed, String outputText, boolean rolloutMissing) {
        if (rolloutMissing) {
            jdbc.sql("UPDATE chat_session SET session_id = NULL, updated_at = now() WHERE id = :cs")
                    .param("cs", completed.chatSessionId())
                    .update();
        } else if (completed.sessionId() != null && !completed.sessionId().isEmpty()) {
            jdbc.sql("""
                    UPDATE chat_session
                    SET session_id = :sid,
                        work_dir = COALESCE(:wdir, work_dir),
                        runtime_id = :rid,
                        updated_at = now()
                    WHERE id = :cs
                    """)
                    .param("sid", completed.sessionId())
                    .param("wdir", completed.workDir(), Types.VARCHAR)
                    .param("rid", completed.runtimeId(), Types.OTHER)
                    .param("cs", completed.chatSessionId())
                    .update();
        }
        if (!outputText.isBlank()) {
            Boolean hasAssistant = jdbc.sql(
                            "SELECT EXISTS(SELECT 1 FROM chat_message WHERE task_id = :tid AND role = 'assistant')")
                    .param("tid", completed.id())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(hasAssistant)) {
                jdbc.sql("""
                        INSERT INTO chat_message (id, chat_session_id, task_id, role, content)
                        VALUES (:id, :cs, :tid, 'assistant', :content)
                        """)
                        .param("id", UuidV7.next())
                        .param("cs", completed.chatSessionId())
                        .param("tid", completed.id())
                        .param("content", outputText)
                        .update();
            }
        }
    }

    private void maybeSynthesizeFallbackAgentComment(UUID workspaceId, TaskRecord completed, String outputText) {
        if (completed.startedAt() == null) {
            return;
        }
        Boolean alreadyCommented = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM comment
                    WHERE issue_id = :iid
                      AND author_type = 'agent'
                      AND author_id = :aid
                      AND created_at >= :started
                )
                """)
                .param("iid", completed.issueId())
                .param("aid", completed.agentId())
                .param("started", Timestamp.from(completed.startedAt()))
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(alreadyCommented)) {
            return;
        }
        String trimmed = outputText.strip();
        if (trimmed.codePointCount(0, trimmed.length()) > 8000) {
            int endIdx = trimmed.offsetByCodePoints(0, 8000);
            trimmed = trimmed.substring(0, endIdx) + "\u2026";
        }
        UUID parentId = null;
        if (completed.triggerCommentId() != null) {
            parentId = jdbc.sql("SELECT COALESCE(parent_id, id) FROM comment WHERE id = :cid AND deleted_at IS NULL")
                    .param("cid", completed.triggerCommentId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
        }
        UUID commentId = UuidV7.next();
        final String body = trimmed;
        final UUID finalParent = parentId;
        try {
            jdbc.sql("""
                    INSERT INTO comment (id, issue_id, workspace_id, author_type, author_id, content, type, parent_id)
                    VALUES (:id, :iid, :ws, 'agent', :aid, :content, 'comment', :pid)
                    """)
                    .param("id", commentId)
                    .param("iid", completed.issueId())
                    .param("ws", workspaceId)
                    .param("aid", completed.agentId())
                    .param("content", body)
                    .param("pid", finalParent, Types.OTHER)
                    .update();
            Map<String, Object> commentPayload = new LinkedHashMap<>();
            commentPayload.put("id", commentId.toString());
            commentPayload.put("issue_id", completed.issueId().toString());
            commentPayload.put("workspace_id", workspaceId.toString());
            commentPayload.put("author_type", "agent");
            commentPayload.put("author_id", completed.agentId().toString());
            commentPayload.put("content", body);
            commentPayload.put("type", "comment");
            publishWorkspaceEvent(
                    workspaceId,
                    "comment:created",
                    "agent",
                    completed.agentId(),
                    Map.of("comment", commentPayload),
                    null);
        } catch (DataAccessException ignored) {
        }
    }

    public record TaskFailRequest(
            String error,
            String session_id,
            String work_dir,
            String durable_work_dir,
            String failure_reason,
            String branch_name,
            boolean session_rollout_missing,
            String retired_session_id,
            boolean no_tool_calls_started) {}

    public ObjectNode failTask(DaemonPrincipal principal, String rawTaskId, TaskFailRequest req) {
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        TaskRecord existing = auth.task();

        if (Set.of("completed", "failed", "cancelled").contains(existing.status())) {
            return hydrator.hydrateStatusResponse(taskQueueService.getTask(existing.id()), auth.workspaceId());
        }

        String errMsg = req == null || req.error() == null || req.error().isBlank()
                ? "task failed"
                : DaemonRuntimeCatalog.sanitizePgText(req.error().strip());
        String classifiedReason = DaemonRuntimeCatalog.classifyFailureReason(
                req == null ? null : req.failure_reason(), errMsg);
        String sessionId = req != null && req.session_id() != null && !req.session_id().isBlank()
                ? req.session_id().strip() : null;
        String workDir = req != null && req.work_dir() != null && !req.work_dir().isBlank()
                ? req.work_dir().strip() : null;
        String durableWorkDir = req != null && req.durable_work_dir() != null && !req.durable_work_dir().isBlank()
                ? req.durable_work_dir().strip() : null;
        String branchName = req != null && req.branch_name() != null && !req.branch_name().isBlank()
                ? req.branch_name().strip() : null;
        String retiredSession = req != null && req.retired_session_id() != null && !req.retired_session_id().isBlank()
                ? req.retired_session_id().strip() : null;
        boolean rolloutMissing = req != null && req.session_rollout_missing();

        record FailOutcome(TaskRecord failed, TaskRecord retry) {}
        FailOutcome outcome = requiresNewTx.execute(tx -> {
            jdbc.sql(LOCK_CHAT_SESSION_FOR_TASK).param("task_id", existing.id()).query(UUID.class).optional();
            TaskRecord failedRow;
            if ("queued".equals(existing.status())) {
                failedRow = jdbc.sql("""
                        UPDATE agent_task_queue
                        SET status = 'failed', completed_at = now(), error = :err, failure_reason = :reason,
                            prepare_lease_expires_at = NULL
                        WHERE id = :id AND status = 'queued'
                        RETURNING *
                        """)
                        .param("id", existing.id())
                        .param("err", errMsg)
                        .param("reason", classifiedReason)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
            } else {
                failedRow = jdbc.sql(FAIL_AGENT_TASK)
                        .param("id", existing.id())
                        .param("error", errMsg)
                        .param("failure_reason", classifiedReason, Types.VARCHAR)
                        .param("session_rollout_missing", rolloutMissing)
                        .param("session_id", sessionId, Types.VARCHAR)
                        .param("work_dir", workDir, Types.VARCHAR)
                        .param("durable_work_dir", durableWorkDir, Types.VARCHAR)
                        .param("branch_name", branchName, Types.VARCHAR)
                        .param("retired_session_id", retiredSession, Types.VARCHAR)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
            }
            if (failedRow == null) {
                return null;
            }
            jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                    .param("task_ids", new SqlArrayValue("uuid", new Object[]{failedRow.id()}))
                    .update();
            jdbc.sql(SETTLE_DELEGATED_FAILURES).param("task_id", failedRow.id()).update();

            TaskRecord retryRow = null;
            if (DaemonRuntimeCatalog.isAutoRetryable(classifiedReason, failedRow.attempt(), failedRow.maxAttempts())) {
                retryRow = jdbc.sql(CREATE_RETRY_TASK)
                        .param("parent_id", failedRow.id())
                        .param("fire_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("max_attempts", failedRow.maxAttempts(), Types.INTEGER)
                        .param("runtime_mcp_overlay", failedRow.runtimeMcpOverlay(), Types.OTHER)
                        .param("runtime_connected_apps", failedRow.runtimeConnectedApps(), Types.OTHER)
                        .param("new_task_id", UuidV7.next(), Types.OTHER)
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .optional()
                        .orElse(null);
            }
            return new FailOutcome(failedRow, retryRow);
        });

        if (outcome == null || outcome.failed() == null) {
            return hydrator.hydrateStatusResponse(taskQueueService.getTask(existing.id()), auth.workspaceId());
        }

        TaskRecord failed = outcome.failed();
        deleteTaskTokensBestEffort(failed.id());
        stores.forgetReclaimHint(auth.runtime().id(), failed.id());
        stores.bumpClaimVersion(auth.runtime().id());
        reconcileAgentStatusAndPublish(auth.workspaceId(), failed.agentId());

        boolean retryPending = outcome.retry() != null;
        publishTaskLifecycleEvent(auth.workspaceId(), "task:failed", failed, Map.of(
                "failure_reason", classifiedReason,
                "retry_pending", retryPending,
                "error", errMsg));
        wakeupBroadcaster.notifyTaskTerminal(auth.runtime().id(), failed.agentId(), failed.id());

        if (outcome.retry() != null && outcome.retry().runtimeId() != null) {
            stores.bumpClaimVersion(outcome.retry().runtimeId());
            publishTaskLifecycleEvent(auth.workspaceId(), "task:queued", outcome.retry(), Map.of());
            wakeupBroadcaster.notifyTaskAvailable(outcome.retry().runtimeId(), outcome.retry().agentId(), outcome.retry().id());
        } else {
            wakeupBroadcaster.notifyRuntimeMayHaveWork(auth.runtime().id());
        }

        return hydrator.hydrateStatusResponse(failed, auth.workspaceId());
    }

    public Map<String, String> getTaskStatus(DaemonPrincipal principal, String rawTaskId) {
        UUID taskId = DaemonAccessService.parseUuidOrBadRequest(rawTaskId, "task_id");
        record StatusRow(
                String status,
                UUID workspaceId,
                UUID runtimeId,
                UUID runtimeWorkspaceId,
                String runtimeDaemonId,
                UUID runtimeOwnerId) {}
        StatusRow row;
        try {
            row = jdbc.sql(GET_TASK_STATUS)
                    .param("id", taskId)
                    .query((rs, i) -> new StatusRow(
                            rs.getString("status"),
                            rs.getObject("workspace_id", UUID.class),
                            rs.getObject("runtime_id", UUID.class),
                            rs.getObject("runtime_workspace_id", UUID.class),
                            rs.getString("runtime_daemon_id"),
                            rs.getObject("runtime_owner_id", UUID.class)))
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            throw new DaemonApiException(500, "failed to load task");
        }
        if (row == null) {
            throw new DaemonApiException(404, "task not found");
        }
        access.requireDaemonWorkspaceAccess(principal, row.workspaceId());
        if (row.runtimeId() == null
                || !row.workspaceId().equals(row.runtimeWorkspaceId())
                || !access.daemonRuntimeBindingAllowed(principal, row.runtimeDaemonId(), row.runtimeOwnerId())) {
            throw new DaemonApiException(404, "task not found");
        }
        return Map.of("status", row.status());
    }

    // =========================================================================
    // 4. Plugin Hooks & MCP Credentials (Routes #45 & #46)
    // =========================================================================

    public record InvokeAgentHookRequest(String installation_id, String hook_key, JsonNode input) {}

    public ObjectNode invokeAgentPluginHook(
            DaemonPrincipal principal, String rawTaskId, InvokeAgentHookRequest req) {
        access.requirePluginsV1();
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        if (req.installation_id() == null || req.installation_id().isBlank()
                || req.hook_key() == null || req.hook_key().isBlank()) {
            throw new DaemonApiException(400, "installation_id and hook_key are required");
        }
        UUID instId = DaemonAccessService.parseUuidOrBadRequest(req.installation_id(), "installation_id");
        record InstRow(UUID id, boolean enabled, String manifestJson, String scopesJson, String configJson) {}
        InstRow inst = jdbc.sql("""
                SELECT id, enabled, manifest, granted_scopes, config
                FROM plugin_installation
                WHERE workspace_id = :ws AND id = :id
                """)
                .param("ws", auth.workspaceId())
                .param("id", instId)
                .query((rs, i) -> new InstRow(
                        rs.getObject("id", UUID.class),
                        rs.getBoolean("enabled"),
                        rs.getString("manifest"),
                        rs.getString("granted_scopes"),
                        rs.getString("config")))
                .optional()
                .orElse(null);
        if (inst == null) {
            throw new DaemonApiException(404, "plugin installation not found");
        }

        ObjectNode out = json.createObjectNode();
        if (!inst.enabled()) {
            out.put("status", "refused");
            out.put("error", "this Plugin is disabled");
            return out;
        }
        JsonNode hook = findManifestHook(inst.manifestJson(), req.hook_key());
        if (hook == null) {
            out.put("status", "refused");
            out.put("error", "this Plugin has no hook named \"" + req.hook_key() + "\"");
            return out;
        }
        if (!hookAllowsTrigger(hook, "agent")) {
            out.put("status", "refused");
            out.put("error", "hook \"" + req.hook_key() + "\" does not declare the agent trigger");
            return out;
        }
        String transportType = hook.path("transport").path("type").asText("");
        if (!"http".equals(transportType)) {
            out.put("status", "refused");
            out.put("error", "hook transport \"" + transportType + "\" is not supported yet");
            return out;
        }
        if (!secretBox.isPluginConfigured()) {
            out.put("status", "failed");
            out.put("error", "hooks are disabled: MULTICA_PLUGIN_SECRET_KEY is not configured");
            return out;
        }

        String endpointUrl = hook.path("transport").path("url").asText("");
        URI uri;
        try {
            uri = URI.create(endpointUrl);
        } catch (Exception e) {
            out.put("status", "failed");
            out.put("error", "invalid hook endpoint URL");
            return out;
        }
        if (!isHostAllowedByNetScopes(uri.getHost(), inst.scopesJson())) {
            out.put("status", "refused");
            out.put("error", "hook destination host is not covered by granted net: scopes");
            return out;
        }

        UUID invocationId = UuidV7.next();
        long startNs = System.nanoTime();
        String status = "ok";
        String errMsg = "";
        JsonNode outputNode = null;
        try {
            ObjectNode wireBody = json.createObjectNode();
            wireBody.put("version", 1);
            wireBody.put("invocation_id", invocationId.toString());
            wireBody.put("attempt", 1);
            wireBody.put("occurred_at", DaemonRuntimeCatalog.formatRfc3339(Instant.now()));
            wireBody.put("hook_key", req.hook_key());
            wireBody.put("trigger", "agent");
            wireBody.put("workspace_id", auth.workspaceId().toString());
            wireBody.put("installation_id", inst.id().toString());
            if (auth.task().issueId() != null) {
                wireBody.put("issue_id", auth.task().issueId().toString());
            }
            ObjectNode actor = wireBody.putObject("actor");
            actor.put("type", "agent");
            actor.put("id", auth.task().agentId().toString());
            if (req.input() != null && !req.input().isNull()) {
                wireBody.set("input", req.input());
            }
            byte[] bodyBytes = json.writeValueAsBytes(wireBody);
            String timestamp = Long.toString(Instant.now().getEpochSecond());
            byte[] sigKey = secretBox.derivePluginHookSigningKey(inst.id());
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(sigKey, "HmacSHA256"));
            mac.update((timestamp + ".").getBytes(StandardCharsets.UTF_8));
            mac.update(bodyBytes);
            String signature = "v1=" + HexFormat.of().formatHex(mac.doFinal());

            int timeoutMs = hook.path("timeout_ms").asInt(10_000);
            HttpRequest httpReq = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofMillis(Math.max(500, Math.min(timeoutMs, 30_000))))
                    .header("Content-Type", "application/json")
                    .header("X-Multica-Hook-Timestamp", timestamp)
                    .header("X-Multica-Hook-Signature", signature)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
                    .build();
            HttpResponse<byte[]> resp = pluginHttpClient.send(httpReq, HttpResponse.BodyHandlers.ofByteArray());
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                if (resp.body() != null && resp.body().length > 0) {
                    outputNode = json.readTree(resp.body());
                }
            } else {
                status = "failed";
                errMsg = "hook call failed";
            }
        } catch (java.net.http.HttpTimeoutException te) {
            status = "timeout";
            errMsg = "hook endpoint timed out";
        } catch (Exception e) {
            status = "failed";
            errMsg = "hook call failed";
        }
        int latencyMs = (int) Duration.ofNanos(System.nanoTime() - startNs).toMillis();
        recordPluginInvocationBestEffort(invocationId, inst.id(), auth.workspaceId(), req.hook_key(), status, latencyMs, errMsg);

        out.put("status", status);
        out.put("hook_key", req.hook_key());
        out.put("trigger", "agent");
        out.put("attempts", 1);
        out.put("latency_ms", latencyMs);
        if ("ok".equals(status)) {
            if (outputNode != null) {
                out.set("output", outputNode);
            }
        } else {
            out.put("error", errMsg);
        }
        return out;
    }

    public Map<String, String> resolvePluginMcpCredential(
            DaemonPrincipal principal, String rawTaskId, String contributionId) {
        access.requirePluginsV1();
        AuthorizedTask auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        if (contributionId == null || !contributionId.startsWith("plugin:")) {
            throw new DaemonApiException(400, "malformed contribution id");
        }
        String rest = contributionId.substring("plugin:".length());
        int colon = rest.indexOf(':');
        if (colon <= 0 || colon >= rest.length() - 1) {
            throw new DaemonApiException(400, "malformed contribution id");
        }
        String rawInstId = rest.substring(0, colon);
        String hookKey = rest.substring(colon + 1);
        UUID instId = ReadContext.parseId(rawInstId);
        if (instId == null) {
            throw new DaemonApiException(400, "malformed contribution id");
        }

        String manifestJson = jdbc.sql("""
                SELECT manifest FROM plugin_installation
                WHERE workspace_id = :ws AND id = :id
                """)
                .param("ws", auth.workspaceId())
                .param("id", instId)
                .query(String.class)
                .optional()
                .orElse(null);
        if (manifestJson == null) {
            throw new DaemonApiException(404, "plugin installation not found");
        }
        JsonNode hook = findManifestHook(manifestJson, hookKey);
        if (hook == null) {
            throw new DaemonApiException(404, "this Plugin has no hook named \"" + hookKey + "\"");
        }

        String secretKeyName = hookKey + "_credential";
        if (!manifestDeclaresSecretField(manifestJson, secretKeyName)) {
            return Map.of("credential_header", "", "credential", "");
        }
        byte[] ciphertext = jdbc.sql("""
                SELECT ciphertext FROM plugin_secret
                WHERE installation_id = :id AND key = :key
                """)
                .param("id", instId)
                .param("key", secretKeyName)
                .query((rs, i) -> rs.getBytes("ciphertext"))
                .optional()
                .orElse(null);
        if (ciphertext == null || ciphertext.length == 0) {
            return Map.of("credential_header", "", "credential", "");
        }
        if (!secretBox.isPluginConfigured()) {
            throw new DaemonApiException(503, "plugin secrets are disabled: MULTICA_PLUGIN_SECRET_KEY is not configured");
        }
        String decrypted = secretBox.openPluginSecret(ciphertext);
        if (decrypted.isEmpty()) {
            return Map.of("credential_header", "", "credential", "");
        }
        return Map.of("credential_header", "Authorization", "credential", decrypted);
    }

    // =========================================================================
    // Internal Helpers
    // =========================================================================

    private JsonNode findManifestHook(String manifestJson, String hookKey) {
        try {
            JsonNode manifest = json.readTree(manifestJson);
            JsonNode hooks = manifest.path("contributes").path("hooks");
            if (hooks.isArray()) {
                for (JsonNode h : hooks) {
                    if (hookKey.equals(h.path("key").asText())) {
                        return h;
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private static boolean hookAllowsTrigger(JsonNode hook, String trigger) {
        JsonNode triggers = hook.path("triggers");
        if (triggers.isArray()) {
            for (JsonNode t : triggers) {
                if (trigger.equals(t.asText())) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isHostAllowedByNetScopes(String host, String scopesJson) {
        if (host == null || host.isBlank() || scopesJson == null) {
            return false;
        }
        String normalizedHost = host.toLowerCase(Locale.ROOT);
        if (normalizedHost.endsWith(".")) {
            normalizedHost = normalizedHost.substring(0, normalizedHost.length() - 1);
        }
        try {
            JsonNode arr = json.readTree(scopesJson);
            if (arr.isArray()) {
                for (JsonNode s : arr) {
                    String scope = s.asText("");
                    if (scope.startsWith("net:") && normalizedHost.equals(scope.substring(4).toLowerCase(Locale.ROOT))) {
                        return true;
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private boolean manifestDeclaresSecretField(String manifestJson, String fieldName) {
        try {
            JsonNode manifest = json.readTree(manifestJson);
            JsonNode fields = manifest.path("config").path("fields");
            if (fields.isArray()) {
                for (JsonNode f : fields) {
                    if (fieldName.equals(f.path("key").asText(f.path("name").asText()))
                            && "secret".equals(f.path("type").asText())) {
                        return true;
                    }
                }
            } else if (fields.isObject() && fields.has(fieldName)) {
                return "secret".equals(fields.get(fieldName).path("type").asText());
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private void recordPluginInvocationBestEffort(
            UUID invocationId,
            UUID installationId,
            UUID workspaceId,
            String hookKey,
            String status,
            int latencyMs,
            String error) {
        try {
            jdbc.sql("""
                    INSERT INTO plugin_invocation (
                        id, installation_id, workspace_id, hook_key, trigger, status, attempt, latency_ms, error
                    ) VALUES (:id, :inst, :ws, :hk, 'agent', :st, 1, :lat, :err)
                    """)
                    .param("id", invocationId)
                    .param("inst", installationId)
                    .param("ws", workspaceId)
                    .param("hk", hookKey)
                    .param("st", status)
                    .param("lat", Math.max(0, latencyMs))
                    .param("err", error == null || error.isEmpty() ? null : error, Types.VARCHAR)
                    .update();
        } catch (DataAccessException ignored) {
        }
    }

    private ObjectNode mapTaskMessageRow(java.sql.ResultSet rs) throws java.sql.SQLException {
        ObjectNode out = json.createObjectNode();
        out.put("id", rs.getObject("id", UUID.class).toString());
        out.put("task_id", rs.getObject("task_id", UUID.class).toString());
        out.put("seq", rs.getInt("seq"));
        out.put("type", Objects.toString(rs.getString("type"), ""));
        String tool = rs.getString("tool");
        if (tool != null && !tool.isEmpty()) {
            out.put("tool", tool);
        }
        String callId = rs.getString("call_id");
        if (callId != null && !callId.isEmpty()) {
            out.put("call_id", callId);
        }
        String content = rs.getString("content");
        if (content != null) {
            out.put("content", content);
        }
        String inputRaw = rs.getString("input");
        if (inputRaw != null && !inputRaw.isBlank()) {
            try {
                out.set("input", json.readTree(inputRaw));
            } catch (Exception ignored) {
            }
        }
        String output = rs.getString("output");
        if (output != null) {
            out.put("output", output);
        }
        Boolean trunc = rs.getObject("output_truncated", Boolean.class);
        if (trunc != null) {
            out.put("output_truncated", trunc);
        }
        out.put("created_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("created_at")));
        return out;
    }

    private boolean isToolDetailsRestricted(UUID agentId) {
        try {
            return jdbc.sql(GET_TOOL_DETAILS_READERS)
                    .param("id", agentId)
                    .query((rs, i) -> "restricted".equals(rs.getString("tool_details_visibility")))
                    .optional()
                    .orElse(false);
        } catch (DataAccessException e) {
            return false;
        }
    }

    private void deleteTaskTokensBestEffort(UUID taskId) {
        try {
            jdbc.sql(DELETE_TASK_TOKENS).param("task_id", taskId).update();
        } catch (DataAccessException ignored) {
        }
    }

    public void reconcileAgentStatusAndPublish(UUID workspaceId, UUID agentId) {
        if (agentId == null) {
            return;
        }
        try {
            String newStatus = jdbc.sql(REFRESH_AGENT_STATUS)
                    .param("agent_id", agentId)
                    .query((rs, i) -> rs.getString("status"))
                    .optional()
                    .orElse(null);
            if (newStatus != null && workspaceId != null) {
                publishWorkspaceEvent(
                        workspaceId,
                        "agent:status",
                        "agent",
                        agentId,
                        Map.of("agent_id", agentId.toString(), "status", newStatus),
                        null);
            }
        } catch (DataAccessException ignored) {
        }
    }

    private void publishTaskLifecycleEvent(
            UUID workspaceId, String type, TaskRecord task, Map<String, Object> extra) {
        if (workspaceId == null) {
            return;
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("task_id", task.id().toString());
        payload.put("agent_id", task.agentId().toString());
        if (task.runtimeId() != null) {
            payload.put("runtime_id", task.runtimeId().toString());
        }
        if (task.issueId() != null) {
            payload.put("issue_id", task.issueId().toString());
        }
        if (task.chatSessionId() != null) {
            payload.put("chat_session_id", task.chatSessionId().toString());
        }
        if (task.docId() != null) {
            payload.put("doc_id", task.docId().toString());
        }
        payload.put("status", task.status());
        payload.putAll(extra);
        publishWorkspaceEvent(workspaceId, type, "agent", task.agentId(), payload, null);
    }

    private void publishWorkspaceEvent(
            UUID workspaceId,
            String type,
            String actorType,
            UUID actorId,
            Map<String, Object> payload,
            UUID privateRecipient) {
        WorkspaceEvent event = new WorkspaceEvent(type, workspaceId, actorType, actorId, payload, privateRecipient);
        WorkspaceEvent.publish(events, event);
        // DomainEventListeners is @ConditionalOnProperty(MULTICA_JAVA_DOMAIN_LISTENERS=true);
        // WorkspaceEvent.publish automatically triggers it when enabled without double-invocation.
        domainListeners.ifAvailable(l -> {});
    }

    private static List<UUID> parseValidUuids(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        Set<UUID> out = new LinkedHashSet<>();
        for (String s : raw) {
            UUID parsed = ReadContext.parseId(s == null ? null : s.strip());
            if (parsed != null) {
                out.add(parsed);
            }
        }
        return List.copyOf(out);
    }
}
