package ai.multica.server.daemon;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.FeatureName;
import ai.multica.server.cloud.PaidFeatureCheck;
import ai.multica.server.crypto.AgentArgsMasker;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.DaemonModels.RuntimeProfileRow;
import ai.multica.server.daemon.DaemonModels.RuntimeRow;
import ai.multica.server.daemon.RuntimeRedisStores.LocalSkillImportEnvelope;
import ai.multica.server.daemon.RuntimeRedisStores.LocalSkillListView;
import ai.multica.server.daemon.RuntimeRedisStores.ModelCatalogSnapshot;
import ai.multica.server.daemon.RuntimeRedisStores.ModelListView;
import ai.multica.server.daemon.RuntimeRedisStores.UpdateEnvelope;
import ai.multica.server.daemon.RuntimeRedisStores.UpdateView;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements all 35 user/workspace-facing routes for Runtimes ({@code /api/runtimes/*}),
 * Workspace Custom Runtime Profiles ({@code /api/workspaces/{id}/runtime-profiles*}),
 * and Qoder Cloud Agents ({@code /api/workspaces/{id}/qoder*}).
 */
@Service
public class RuntimeManagementService {
    public static final String QODER_DEFAULT_URL = "https://api.qoder.com/api/v1/cloud";
    public static final Set<String> OFFICIAL_QODER_URLS = Set.of(
            "https://api.qoder.com/api/v1/cloud",
            "https://api.qoder.com.cn/api/v1/cloud");
    public static final int QODER_MAX_CONCURRENCY_LIMIT = 20;
    public static final int QODER_DEFAULT_CONCURRENCY = 3;
    public static final int QODER_DEFAULT_TIMEOUT_MINS = 60;
    public static final int QODER_MAX_TIMEOUT_MINS = 240;

    private static final Pattern GITHUB_REPO_HTTPS =
            Pattern.compile("(?i)^https://github\\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\\.git)?/?$");
    private static final Pattern GITHUB_REPO_KEY =
            Pattern.compile("(?i)^github\\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\\.git)?$");
    private static final Set<String> AVAILABLE_ZONES = ZoneId.getAvailableZoneIds();

    private static final SqlcQueries RUNTIME_SQL = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries USAGE_SQL = SqlcQueries.load("runtime_usage.sql");
    private static final SqlcQueries RATE_LIMIT_SQL = SqlcQueries.load("runtime_rate_limit.sql");
    private static final SqlcQueries PROFILE_SQL = SqlcQueries.load("runtime_profile.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries CHAT_SUPP_SQL = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries DAEMON_TOKEN_SQL = SqlcQueries.load("daemon_token.sql");

    private static final String LIST_RUNTIMES = RUNTIME_SQL.statement("ListAgentRuntimes", "workspace_id");
    private static final String LIST_RUNTIMES_BY_OWNER =
            RUNTIME_SQL.statement("ListAgentRuntimesByOwner", "workspace_id", "owner_id");
    private static final String LIST_VISIBLE_RUNTIMES =
            RUNTIME_SQL.statement("ListVisibleAgentRuntimes", "workspace_id", "user_id");
    private static final String LOCK_RUNTIME = RUNTIME_SQL.statement("LockAgentRuntime", "id");
    private static final String GET_RUNTIME = RUNTIME_SQL.statement("GetAgentRuntime", "id");
    private static final String LOCK_SHARE_MEMBERS = RUNTIME_SQL.statement("LockRuntimeShareMembers");
    private static final String UPDATE_RUNTIME_VISIBILITY = RUNTIME_SQL.statement("UpdateAgentRuntimeVisibility");
    private static final String UPDATE_RUNTIME_CUSTOM_NAME = RUNTIME_SQL.statement("UpdateAgentRuntimeCustomName");
    private static final String UPDATE_RUNTIME_CUSTOM_NAME_BY_DAEMON =
            RUNTIME_SQL.statement("UpdateAgentRuntimeCustomNameByDaemon");
    private static final String UPDATE_RUNTIME_MAX_CONCURRENT =
            RUNTIME_SQL.statement("UpdateAgentRuntimeMaxConcurrentTasks");
    private static final String LOCK_RUNTIME_CLAIM_CAPACITY = RUNTIME_SQL.statement("LockRuntimeClaimCapacity");
    private static final String DELETE_RUNTIME = RUNTIME_SQL.statement("DeleteAgentRuntime", "id");
    private static final String CANCEL_TASKS_BY_RUNTIME_OR_AGENT =
            RUNTIME_SQL.statement("CancelAgentTasksByRuntimeOrAgent");
    private static final String COUNT_UNDRAINED_TASKS =
            RUNTIME_SQL.statement("CountUndrainedTasksByRuntimeOrAgent");
    private static final String UNBIND_USER_AGENTS =
            RUNTIME_SQL.statement("UnbindUserAgentsFromRuntime", "runtime_id");
    private static final String UNBIND_TASKS =
            RUNTIME_SQL.statement("UnbindTasksFromRuntime", "runtime_id");
    private static final String COUNT_TASKS_BY_RUNTIME =
            RUNTIME_SQL.statement("CountTasksByRuntime", "runtime_id");
    private static final String DELETE_SYSTEM_AGENTS =
            RUNTIME_SQL.statement("DeleteSystemAgentsByRuntime", "runtime_id");
    private static final String LIST_NONOWNER_ACTIVE_TASKS =
            RUNTIME_SQL.statement("ListNonOwnerActiveTasksByRuntime");
    private static final String LIST_NONOWNER_ACTIVE_TASKS_FOR_UPDATE =
            RUNTIME_SQL.statement("ListNonOwnerActiveTasksByRuntimeForUpdate");
    private static final String LOCK_REVOCATION_CHAT_SESSIONS =
            RUNTIME_SQL.statement("LockRuntimeRevocationChatSessions");
    private static final String CANCEL_NONOWNER_TASKS =
            RUNTIME_SQL.statement("CancelNonOwnerTasksByRuntime");
    private static final String UNBIND_NONOWNER_AGENTS =
            RUNTIME_SQL.statement("UnbindNonOwnerAgentsFromRuntime");

    private static final String LIST_ACTIVE_AGENTS_BY_RUNTIME =
            AGENT_SQL.statement("ListActiveAgentsByRuntime", "runtime_id");
    private static final String LIST_ACTIVE_AGENTS_FOR_UPDATE =
            AGENT_SQL.statement("ListActiveAgentsByRuntimeForUpdate", "runtime_id");
    private static final String LIST_USER_AGENTS_FOR_UPDATE =
            AGENT_SQL.statement("ListUserAgentsByRuntimeForUpdate", "runtime_id");
    private static final String LIST_NONOWNER_AGENTS =
            AGENT_SQL.statement("ListNonOwnerAgentsByRuntime");
    private static final String LIST_NONOWNER_AGENTS_FOR_UPDATE =
            AGENT_SQL.statement("ListNonOwnerAgentsByRuntimeForUpdate");
    private static final String MARK_CHAT_FINALIZE_DEFERRED =
            AGENT_SQL.statement("MarkChatFinalizeDeferred", "id");

    private static final String WITHDRAW_CHAT_SUPP_BY_RUNTIME =
            CHAT_SUPP_SQL.statement("WithdrawChatTaskSupplementsByRuntime", "runtime_id");
    private static final String WITHDRAW_CHAT_SUPP_BY_TASKS =
            CHAT_SUPP_SQL.statement("WithdrawChatTaskSupplementsByTasks");
    private static final String SETTLE_TERMINAL_SUPPLEMENTS =
            SUPPLEMENT_SQL.statement("SettleTerminalTaskSupplements");

    private static final String GET_HOURLY_ACTIVITY =
            USAGE_SQL.statement("GetRuntimeTaskHourlyActivity", "runtime_id");
    private static final String LIST_RUNTIME_USAGE = USAGE_SQL.statement("ListRuntimeUsage", "runtime_id")
            .replace("GROUP BY DATE(bucket_hour AT TIME ZONE :tz::text), LOWER(provider), model", "GROUP BY 1, 2, 3")
            .replace("ORDER BY DATE(bucket_hour AT TIME ZONE :tz::text) DESC, LOWER(provider), model", "ORDER BY 1 DESC, 2, 3");
    private static final String LIST_USAGE_BY_AGENT =
            USAGE_SQL.statement("ListRuntimeUsageByAgent", "runtime_id");
    private static final String GET_USAGE_BY_HOUR = USAGE_SQL.statement("GetRuntimeUsageByHour", "runtime_id")
            .replace("GROUP BY EXTRACT(HOUR FROM tu.created_at AT TIME ZONE :tz::text), tu.model", "GROUP BY 1, 2")
            .replace("ORDER BY hour, tu.model", "ORDER BY 1, 2");
    private static final String GET_RUNTIME_RATE_LIMIT =
            RATE_LIMIT_SQL.statement("GetRuntimeRateLimit", "runtime_id");

    private static final String LIST_PROFILES = PROFILE_SQL.statement("ListRuntimeProfiles", "workspace_id");
    private static final String GET_PROFILE_FOR_WS =
            PROFILE_SQL.statement("GetRuntimeProfileForWorkspace", "id", "workspace_id");
    private static final String LIST_PROFILE_MACHINES = PROFILE_SQL.statement("ListRuntimeProfileMachines");
    private static final String CREATE_PROFILE = PROFILE_SQL.statement(
            "CreateRuntimeProfile",
            "workspace_id", "display_name", "protocol_family", "command_name", "description",
            "fixed_args", "visibility", "created_by", "enabled", "runtime_type", "daemon_id");
    private static final String UPDATE_PROFILE = PROFILE_SQL.statement("UpdateRuntimeProfile");
    private static final String LOCK_PROFILE_FOR_DELETE =
            PROFILE_SQL.statement("LockRuntimeProfileForDelete", "id", "workspace_id");
    private static final String LIST_RUNTIME_IDS_BY_PROFILE =
            PROFILE_SQL.statement("ListAgentRuntimeIDsByProfile", "profile_id", "workspace_id");
    private static final String LIST_ACTIVE_AGENTS_BY_PROFILE =
            PROFILE_SQL.statement("ListActiveAgentsByProfile", "profile_id", "workspace_id");
    private static final String DELETE_RUNTIMES_BY_PROFILE =
            PROFILE_SQL.statement("DeleteAgentRuntimesByProfile", "profile_id", "workspace_id");
    private static final String DELETE_PROFILE =
            PROFILE_SQL.statement("DeleteRuntimeProfile", "id", "workspace_id");

    private static final String CREATE_DAEMON_TOKEN = DAEMON_TOKEN_SQL.statement("CreateDaemonToken");

    private final JdbcClient jdbc;
    private final TransactionTemplate requiresNewTx;
    private final ApplicationEventPublisher events;
    private final TaskQueueService taskQueueService;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final DaemonAccessService access;
    private final DaemonClaimAndLifecycleService claimService;
    private final RuntimeRedisStores stores;
    private final DaemonWebSocketHub wsHub;
    private final EntitlementClient entitlements;
    private final VcsSecretBox secretBox;
    private final ObjectMapper json;
    private final ObjectReader strictJsonReader;
    private final HttpClient qoderHttpClient;

    // Per-workspace Qoder catalog rate limiter (30 requests per 60s window).
    private final Map<UUID, RateBucket> qoderRateBuckets = new ConcurrentHashMap<>();
    // Optional test override for Qoder upstream URL validation (empty in production).
    private volatile Set<String> extraAllowedQoderUrls = Set.of();

    private record RateBucket(long windowStartEpochSec, int count) {}

    public RuntimeManagementService(
            JdbcClient jdbc,
            PlatformTransactionManager txManager,
            ApplicationEventPublisher events,
            TaskQueueService taskQueueService,
            TaskWakeupBroadcaster wakeupBroadcaster,
            DaemonAccessService access,
            DaemonClaimAndLifecycleService claimService,
            RuntimeRedisStores stores,
            DaemonWebSocketHub wsHub,
            EntitlementClient entitlements,
            VcsSecretBox secretBox,
            ObjectMapper json) {
        this.jdbc = jdbc;
        TransactionTemplate tx = new TransactionTemplate(txManager);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewTx = tx;
        this.events = events;
        this.taskQueueService = taskQueueService;
        this.wakeupBroadcaster = wakeupBroadcaster;
        this.access = access;
        this.claimService = claimService;
        this.stores = stores;
        this.wsHub = wsHub;
        this.entitlements = entitlements;
        this.secretBox = secretBox;
        this.json = json;
        this.strictJsonReader = json.reader()
                .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.qoderHttpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    public void setExtraAllowedQoderUrlsForTesting(Set<String> urls) {
        this.extraAllowedQoderUrls = urls == null ? Set.of() : Set.copyOf(urls);
    }

    // =========================================================================
    // 1. Runtimes CRUD, Visibility & Teardown (Routes #47 - #52)
    // =========================================================================

    public List<ObjectNode> listAgentRuntimes(ReadContext ctx, String ownerParam) {
        List<RuntimeRow> rows;
        if ("me".equals(ownerParam)) {
            rows = jdbc.sql(LIST_RUNTIMES_BY_OWNER)
                    .param("workspace_id", ctx.workspaceId())
                    .param("owner_id", ctx.userId())
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .list();
        } else if ("owner".equals(ctx.role()) || "admin".equals(ctx.role())) {
            rows = jdbc.sql(LIST_RUNTIMES)
                    .param("workspace_id", ctx.workspaceId())
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .list();
        } else {
            rows = jdbc.sql(LIST_VISIBLE_RUNTIMES)
                    .param("workspace_id", ctx.workspaceId())
                    .param("user_id", ctx.userId())
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .list();
        }
        return rows.stream().map(r -> r.toResponse(json)).toList();
    }

    public ResponseEntity<?> updateAgentRuntime(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId, JsonNode body) {
        if (body == null || !body.isObject()) {
            throw new DaemonApiException(400, "invalid request body");
        }
        RuntimeRow rt = access.loadRuntimeInWorkspace(ctx.workspaceId(), rawRuntimeId);

        boolean hasVisibility = body.has("visibility") && !body.get("visibility").isNull();
        boolean hasSharedWith = body.has("shared_with") && !body.get("shared_with").isNull();
        boolean hasCustomName = body.has("custom_name");
        boolean hasMaxConcurrent = body.has("max_concurrent_tasks");

        if (hasVisibility || hasSharedWith) {
            if (!DaemonAccessService.canSetRuntimeVisibility(request, ctx, rt)) {
                throw new DaemonApiException(403, "only the runtime owner can change its visibility");
            }
            access.refuseIfQoderManaged(rt, "Qoder-managed runtime visibility cannot be modified");
        }
        if (hasCustomName || hasMaxConcurrent || (!hasVisibility && !hasSharedWith)) {
            if (!DaemonAccessService.canEditRuntime(request, ctx, rt)) {
                throw new DaemonApiException(403, "insufficient permissions");
            }
        }

        RuntimeRow current = rt;

        // 1. Visibility & SharedWith
        if (hasVisibility || hasSharedWith) {
            String desiredVis = hasVisibility ? body.get("visibility").asText("").strip() : current.visibility();
            if (!"private".equals(desiredVis) && !"public".equals(desiredVis)) {
                throw new DaemonApiException(400, "visibility must be private or public");
            }
            List<UUID> desiredShared;
            if ("public".equals(desiredVis)) {
                desiredShared = List.of();
            } else if (hasSharedWith) {
                desiredShared = parseSharedWithList(body.get("shared_with"), current.ownerId());
            } else {
                desiredShared = current.sharedWith();
            }

            // Paid feature check when adding new shared_with members
            Set<UUID> existingShared = new LinkedHashSet<>(current.sharedWith());
            boolean addingMembers = desiredShared.stream().anyMatch(uid -> !existingShared.contains(uid));
            if (addingMembers && entitlements != null && entitlements.enabled()) {
                PaidFeatureCheck check = entitlements.checkPaidFeature(
                        ctx.workspaceId(), FeatureName.RUNTIME_MEMBER_SHARING, "runtime_share_members");
                if (check.rejected()) {
                    return check.rejectionResponse();
                }
            }

            boolean restricting = ("public".equals(current.visibility()) && "private".equals(desiredVis))
                    || ("private".equals(current.visibility())
                            && current.sharedWith().stream().anyMatch(uid -> !desiredShared.contains(uid)));

            final RuntimeRow targetRt = current;
            try {
                current = requiresNewTx.execute(tx -> {
                    taskQueueService.lockAgentRuntimeForAccessChange(targetRt.id());
                    validateAndLockSharedMembers(ctx.workspaceId(), desiredShared);

                    if (restricting && "private".equals(desiredVis)) {
                        List<AgentSummary> affectedAgents = queryNonOwnerAgents(
                                LIST_NONOWNER_AGENTS, targetRt.id(), targetRt.ownerId(), desiredShared);
                        List<TaskRecord> affectedTasks = queryNonOwnerTasks(
                                LIST_NONOWNER_ACTIVE_TASKS, targetRt.id(), targetRt.ownerId(), desiredShared);
                        if (!affectedAgents.isEmpty() || !affectedTasks.isEmpty()) {
                            long autopilotCount = countActiveAutopilots(affectedAgents);
                            throw new DaemonApiException(409, buildRevocationPlanBody(
                                    "runtime_access_revocation_confirmation_required",
                                    "making this runtime private will unbind teammates' agents and cancel their active tasks; review and confirm first.",
                                    affectedAgents,
                                    affectedTasks,
                                    autopilotCount));
                        }
                    }

                    return jdbc.sql(UPDATE_RUNTIME_VISIBILITY)
                            .param("id", targetRt.id())
                            .param("visibility", desiredVis)
                            .param("shared_with", new SqlArrayValue("uuid", desiredShared.toArray()))
                            .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                            .single();
                });
            } catch (DataAccessException e) {
                if (isLockNotAvailable(e)) {
                    throw new DaemonApiException(
                            409,
                            "runtime access is currently being modified by another operation; retry shortly",
                            "runtime_access_revocation_busy");
                }
                throw e;
            }
        }

        // 2. Custom Name
        if (hasCustomName) {
            JsonNode cnNode = body.get("custom_name");
            String nextName = (cnNode == null || cnNode.isNull()) ? null : cnNode.asText("").strip();
            if (nextName != null && nextName.isEmpty()) {
                nextName = null;
            }
            if (nextName != null && nextName.length() > 120) {
                throw new DaemonApiException(400, "custom_name must not exceed 120 characters");
            }
            boolean applyToMachine = body.path("apply_to_machine").asBoolean(false);
            if (applyToMachine && current.daemonId() != null && !current.daemonId().isBlank()) {
                boolean isAdmin = "owner".equals(ctx.role()) || "admin".equals(ctx.role());
                List<RuntimeRow> updatedMachine = jdbc.sql(UPDATE_RUNTIME_CUSTOM_NAME_BY_DAEMON)
                        .param("custom_name", nextName, Types.VARCHAR)
                        .param("workspace_id", ctx.workspaceId())
                        .param("daemon_id", current.daemonId())
                        .param("owner_id", isAdmin ? null : ctx.userId(), Types.OTHER)
                        .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                        .list();
                final UUID curId = current.id();
                current = updatedMachine.stream()
                        .filter(r -> r.id().equals(curId))
                        .findFirst()
                        .orElse(current);
            } else {
                current = jdbc.sql(UPDATE_RUNTIME_CUSTOM_NAME)
                        .param("id", current.id())
                        .param("custom_name", nextName, Types.VARCHAR)
                        .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                        .single();
            }
        }

        // 3. Max Concurrent Tasks
        if (hasMaxConcurrent) {
            JsonNode capNode = body.get("max_concurrent_tasks");
            Integer nextCap;
            if (capNode == null || capNode.isNull()) {
                nextCap = null;
            } else if (!capNode.isIntegralNumber()) {
                throw new DaemonApiException(400, "max_concurrent_tasks must be a positive integer or null");
            } else {
                nextCap = capNode.asInt();
                if (nextCap < 1 || nextCap > 1000) {
                    throw new DaemonApiException(400, "max_concurrent_tasks must be between 1 and 1000");
                }
            }
            Integer prevCap = current.maxConcurrentTasks();
            final RuntimeRow targetRt = current;
            final Integer capVal = nextCap;
            current = requiresNewTx.execute(tx -> {
                taskQueueService.lockAgentRuntimeForAccessChange(targetRt.id());
                RuntimeRow updated = jdbc.sql(UPDATE_RUNTIME_MAX_CONCURRENT)
                        .param("id", targetRt.id())
                        .param("max_concurrent_tasks", capVal, Types.INTEGER)
                        .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                        .single();
                jdbc.sql(LOCK_RUNTIME_CLAIM_CAPACITY)
                        .param("runtime_id", targetRt.id())
                        .query((rs, i) -> true)
                        .optional();
                return updated;
            });
            boolean raisedOrCleared = (prevCap != null && nextCap == null)
                    || (prevCap != null && nextCap != null && nextCap > prevCap);
            if (raisedOrCleared) {
                stores.bumpClaimVersion(current.id());
                wakeupBroadcaster.notifyRuntimeMayHaveWork(current.id());
            }
        }

        WorkspaceEvent.publish(events, new WorkspaceEvent(
                "daemon:register",
                ctx.workspaceId(),
                "member",
                ctx.userId(),
                Map.of("runtime_id", current.id().toString(), "action", "update"),
                null));
        return ResponseEntity.ok(current.toResponse(json));
    }

    public Map<String, Object> deleteAgentRuntime(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId) {
        RuntimeRow rt = access.loadRuntimeInWorkspace(ctx.workspaceId(), rawRuntimeId);
        if (!DaemonAccessService.canEditRuntime(request, ctx, rt)) {
            throw new DaemonApiException(403, "insufficient permissions");
        }
        access.refuseIfQoderManaged(rt, "cannot delete a runtime managed by Qoder Cloud Agents; disconnect Qoder instead");
        refuseIfManagedByLiveProfile(rt);

        List<ObjectNode> preActive = loadActiveAgentNodesByRuntime(rt.id());
        if (!preActive.isEmpty()) {
            throw new DaemonApiException(409, buildHasActiveAgentsBody(
                    "runtime_has_active_agents",
                    "cannot delete runtime: it has active agents bound to it. Reassign them or confirm unbinding them first.",
                    preActive));
        }

        TeardownResult teardown = requiresNewTx.execute(tx -> {
            RuntimeRow locked = jdbc.sql(LOCK_RUNTIME)
                    .param("id", rt.id())
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> new DaemonApiException(404, "runtime not found"));
            if (!ctx.workspaceId().equals(locked.workspaceId())) {
                throw new DaemonApiException(409, "runtime workspace mismatch", "runtime_delete_workspace_mismatch");
            }
            jdbc.sql(LIST_USER_AGENTS_FOR_UPDATE).param("runtime_id", locked.id()).query((rs, i) -> true).list();
            List<ObjectNode> lockedActive = loadActiveAgentNodesForUpdate(locked.id());
            if (!lockedActive.isEmpty()) {
                throw new DaemonApiException(409, buildHasActiveAgentsBody(
                        "runtime_has_active_agents",
                        "cannot delete runtime: it has active agents bound to it. Reassign them or confirm unbinding them first.",
                        lockedActive));
            }
            TeardownResult res = teardownRuntimeInTx(locked.id());
            jdbc.sql(DELETE_RUNTIME).param("id", locked.id()).update();
            return res;
        });

        publishRuntimeDeletedSideEffects(ctx.workspaceId(), ctx.userId(), rt.id(), teardown);
        return Map.of("status", "ok");
    }

    public record UnbindAndDeleteRequest(List<String> expected_active_agent_ids) {}

    public Map<String, Object> unbindAgentsAndDeleteRuntime(
            HttpServletRequest request,
            ReadContext ctx,
            String rawRuntimeId,
            UnbindAndDeleteRequest req) {
        RuntimeRow rt = access.loadRuntimeInWorkspace(ctx.workspaceId(), rawRuntimeId);
        if (!DaemonAccessService.canEditRuntime(request, ctx, rt)) {
            throw new DaemonApiException(403, "insufficient permissions");
        }
        access.refuseIfQoderManaged(rt, "cannot delete a runtime managed by Qoder Cloud Agents; disconnect Qoder instead");
        refuseIfManagedByLiveProfile(rt);

        Set<UUID> expectedIds = parseStrictUuidSet(
                req == null ? null : req.expected_active_agent_ids(), "expected_active_agent_ids");

        TeardownResult teardown = requiresNewTx.execute(tx -> {
            RuntimeRow locked = jdbc.sql(LOCK_RUNTIME)
                    .param("id", rt.id())
                    .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> new DaemonApiException(404, "runtime not found"));
            if (!ctx.workspaceId().equals(locked.workspaceId())) {
                throw new DaemonApiException(409, "runtime workspace mismatch", "runtime_delete_workspace_mismatch");
            }
            jdbc.sql(LIST_USER_AGENTS_FOR_UPDATE).param("runtime_id", locked.id()).query((rs, i) -> true).list();
            List<ObjectNode> lockedActive = loadActiveAgentNodesForUpdate(locked.id());
            Set<UUID> actualIds = extractNodeUuidSet(lockedActive);
            if (!actualIds.equals(expectedIds)) {
                throw new DaemonApiException(409, buildHasActiveAgentsBody(
                        "runtime_delete_plan_changed",
                        "the active agents bound to this runtime changed; please review and confirm again.",
                        lockedActive));
            }
            TeardownResult res = teardownRuntimeInTx(locked.id());
            jdbc.sql(DELETE_RUNTIME).param("id", locked.id()).update();
            return res;
        });

        publishRuntimeDeletedSideEffects(ctx.workspaceId(), ctx.userId(), rt.id(), teardown);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", "ok");
        out.put("agents_unbound", teardown.unboundAgentIds().size());
        out.put("agents_archived", teardown.unboundAgentIds().size());
        out.put("tasks_cancelled", teardown.cancelledTasks().size());
        out.put("autopilots_paused", teardown.pausedAutopilotIds().size());
        return out;
    }

    public record RevokeWorkspaceAccessRequest(
            List<String> expected_nonowner_agent_ids,
            List<String> expected_task_ids,
            List<String> shared_with) {}

    public ResponseEntity<?> revokeRuntimeWorkspaceAccess(
            HttpServletRequest request,
            ReadContext ctx,
            String rawRuntimeId,
            RevokeWorkspaceAccessRequest req) {
        RuntimeRow rt = access.loadRuntimeInWorkspace(ctx.workspaceId(), rawRuntimeId);
        if (!DaemonAccessService.canSetRuntimeVisibility(request, ctx, rt)) {
            throw new DaemonApiException(403, "only the runtime owner can change its visibility");
        }
        access.refuseIfQoderManaged(rt, "Qoder-managed runtime visibility cannot be modified");
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }

        Set<UUID> expectedAgents = parseStrictUuidSet(req.expected_nonowner_agent_ids(), "expected_nonowner_agent_ids");
        Set<UUID> expectedTasks = parseStrictUuidSet(req.expected_task_ids(), "expected_task_ids");
        List<UUID> desiredShared = req.shared_with() == null
                ? new ArrayList<>()
                : new ArrayList<>(parseStrictUuidSet(req.shared_with(), "shared_with"));
        desiredShared.removeIf(uid -> uid.equals(rt.ownerId()));

        Set<UUID> existingShared = new LinkedHashSet<>(rt.sharedWith());
        boolean addingMembers = desiredShared.stream().anyMatch(uid -> !existingShared.contains(uid));
        if (addingMembers && entitlements != null && entitlements.enabled()) {
            PaidFeatureCheck check = entitlements.checkPaidFeature(
                    ctx.workspaceId(), FeatureName.RUNTIME_MEMBER_SHARING, "runtime_share_members");
            if (check.rejected()) {
                return check.rejectionResponse();
            }
        }

        record RevokeOutcome(
                RuntimeRow runtime,
                List<UUID> unboundAgents,
                List<TaskRecord> cancelledTasks,
                List<UUID> pausedAutopilots) {}

        RevokeOutcome outcome;
        try {
            outcome = requiresNewTx.execute(tx -> {
                // MUL-9501: FOR NO KEY UPDATE on agent_runtime -> NOWAIT on members, agents, chat_sessions!
                taskQueueService.lockAgentRuntimeForAccessChange(rt.id());
                RuntimeRow locked = jdbc.sql(GET_RUNTIME)
                        .param("id", rt.id())
                        .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                        .single();
                validateAndLockSharedMembers(ctx.workspaceId(), desiredShared);

                List<AgentSummary> affectedAgents = queryNonOwnerAgents(
                        LIST_NONOWNER_AGENTS_FOR_UPDATE, locked.id(), locked.ownerId(), desiredShared);
                jdbc.sql(LOCK_REVOCATION_CHAT_SESSIONS)
                        .param("runtime_id", locked.id())
                        .param("runtime_owner_id", locked.ownerId())
                        .param("shared_with", new SqlArrayValue("uuid", desiredShared.toArray()))
                        .query(UUID.class)
                        .list();
                List<TaskRecord> affectedTasks = queryNonOwnerTasks(
                        LIST_NONOWNER_ACTIVE_TASKS_FOR_UPDATE, locked.id(), locked.ownerId(), desiredShared);

                if ("private".equals(locked.visibility())
                        && affectedAgents.isEmpty()
                        && affectedTasks.isEmpty()
                        && new LinkedHashSet<>(locked.sharedWith()).equals(new LinkedHashSet<>(desiredShared))) {
                    throw new DaemonApiException(
                            409,
                            "runtime access revocation is not required",
                            "runtime_access_revocation_not_required");
                }

                Set<UUID> actualAgentIds = new LinkedHashSet<>();
                affectedAgents.forEach(a -> actualAgentIds.add(a.id()));
                Set<UUID> actualTaskIds = new LinkedHashSet<>();
                affectedTasks.forEach(t -> actualTaskIds.add(t.id()));

                if (!actualAgentIds.equals(expectedAgents) || !actualTaskIds.equals(expectedTasks)) {
                    long autopilotCount = countActiveAutopilots(affectedAgents);
                    throw new DaemonApiException(409, buildRevocationPlanBody(
                            "runtime_access_revocation_plan_changed",
                            "affected agents or active tasks changed; review and confirm the updated plan.",
                            affectedAgents,
                            affectedTasks,
                            autopilotCount));
                }

                List<TaskRecord> cancelled = jdbc.sql(CANCEL_NONOWNER_TASKS)
                        .param("runtime_id", locked.id())
                        .param("runtime_owner_id", locked.ownerId())
                        .param("shared_with", new SqlArrayValue("uuid", desiredShared.toArray()))
                        .param("failure_reason", "runtime_access_revoked")
                        .query((rs, i) -> TaskRecord.fromResultSet(rs))
                        .list();
                if (!cancelled.isEmpty()) {
                    Object[] cIds = cancelled.stream().map(TaskRecord::id).toArray();
                    jdbc.sql(WITHDRAW_CHAT_SUPP_BY_TASKS)
                            .param("task_ids", new SqlArrayValue("uuid", cIds))
                            .update();
                    jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                            .param("task_ids", new SqlArrayValue("uuid", cIds))
                            .update();
                    for (TaskRecord c : cancelled) {
                        if (c.chatSessionId() != null && c.startedAt() != null) {
                            jdbc.sql(MARK_CHAT_FINALIZE_DEFERRED)
                                    .param("id", c.id())
                                    .query((rs, i) -> true)
                                    .optional();
                        }
                    }
                }

                List<UUID> unboundIds = jdbc.sql(UNBIND_NONOWNER_AGENTS)
                        .param("runtime_id", locked.id())
                        .param("runtime_owner_id", locked.ownerId())
                        .param("shared_with", new SqlArrayValue("uuid", desiredShared.toArray()))
                        .query((rs, i) -> rs.getObject("id", UUID.class))
                        .list();

                List<UUID> pausedAutopilots = pauseAutopilotsForAgents(unboundIds);

                RuntimeRow updated = jdbc.sql(UPDATE_RUNTIME_VISIBILITY)
                        .param("id", locked.id())
                        .param("visibility", "private")
                        .param("shared_with", new SqlArrayValue("uuid", desiredShared.toArray()))
                        .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                        .single();

                return new RevokeOutcome(updated, unboundIds, cancelled, pausedAutopilots);
            });
        } catch (DataAccessException e) {
            if (isLockNotAvailable(e)) {
                throw new DaemonApiException(
                        409,
                        "runtime access is currently busy with a concurrent operation; retry shortly",
                        "runtime_access_revocation_busy");
            }
            throw e;
        }

        publishCancelledTasksAndAgents(ctx.workspaceId(), outcome.cancelledTasks(), outcome.unboundAgents(), outcome.pausedAutopilots());
        WorkspaceEvent.publish(events, new WorkspaceEvent(
                "daemon:register",
                ctx.workspaceId(),
                "member",
                ctx.userId(),
                Map.of("runtime_id", outcome.runtime().id().toString(), "action", "update"),
                null));

        ObjectNode resp = json.createObjectNode();
        resp.set("runtime", outcome.runtime().toResponse(json));
        resp.put("agents_unbound", outcome.unboundAgents().size());
        resp.put("tasks_cancelled", outcome.cancelledTasks().size());
        resp.put("autopilots_paused", outcome.pausedAutopilots().size());
        return ResponseEntity.ok(resp);
    }

    // =========================================================================
    // 2. Runtime Analytics: Activity, Rate-Limits, Usage (Routes #53 - #57)
    // =========================================================================

    public List<Map<String, Object>> getRuntimeActivity(ReadContext ctx, String rawRuntimeId, String tzParam) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        ZoneId zone = resolveViewingZone(tzParam, ctx.userId());
        return jdbc.sql(GET_HOURLY_ACTIVITY)
                .param("runtime_id", rt.id())
                .param("tz", zone.getId())
                .query((rs, i) -> {
                    Map<String, Object> m = new LinkedHashMap<>(2);
                    m.put("hour", rs.getInt("hour"));
                    m.put("count", rs.getInt("count"));
                    return m;
                })
                .list();
    }

    public ObjectNode getRuntimeRateLimits(ReadContext ctx, String rawRuntimeId) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        ObjectNode out = json.createObjectNode();
        String snapshot = jdbc.sql(GET_RUNTIME_RATE_LIMIT)
                .param("runtime_id", rt.id())
                .query((rs, i) -> rs.getString("snapshot"))
                .optional()
                .orElse(null);
        if (snapshot == null || snapshot.isBlank()) {
            out.putNull("rate_limits");
        } else {
            try {
                out.set("rate_limits", json.readTree(snapshot));
            } catch (Exception e) {
                out.putNull("rate_limits");
            }
        }
        return out;
    }

    public List<Map<String, Object>> getRuntimeUsage(
            ReadContext ctx, String rawRuntimeId, String daysParam, String tzParam) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        ZoneId zone = resolveViewingZone(tzParam, ctx.userId());
        int days = parsePositiveDays(daysParam, 90);
        Instant since = LocalDate.now(zone).minusDays(days - 1L).atStartOfDay(zone).toInstant();
        return jdbc.sql(LIST_RUNTIME_USAGE)
                .param("runtime_id", rt.id())
                .param("tz", zone.getId())
                .param("since", Timestamp.from(since))
                .query((rs, i) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("runtime_id", rt.id().toString());
                    m.put("date", rs.getObject("date", LocalDate.class).toString());
                    m.put("provider", Objects.toString(rs.getString("provider"), ""));
                    m.put("model", Objects.toString(rs.getString("model"), ""));
                    m.put("input_tokens", rs.getLong("input_tokens"));
                    m.put("output_tokens", rs.getLong("output_tokens"));
                    m.put("cache_read_tokens", rs.getLong("cache_read_tokens"));
                    m.put("cache_write_tokens", rs.getLong("cache_write_tokens"));
                    m.put("cost_usd_ticks", rs.getLong("cost_usd_ticks"));
                    m.put("uncosted_input_tokens", rs.getLong("uncosted_input_tokens"));
                    m.put("uncosted_output_tokens", rs.getLong("uncosted_output_tokens"));
                    m.put("uncosted_cache_read_tokens", rs.getLong("uncosted_cache_read_tokens"));
                    m.put("uncosted_cache_write_tokens", rs.getLong("uncosted_cache_write_tokens"));
                    return m;
                })
                .list();
    }

    public List<Map<String, Object>> getRuntimeUsageByAgent(
            ReadContext ctx, String rawRuntimeId, String daysParam, String tzParam) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        ZoneId zone = resolveViewingZone(tzParam, ctx.userId());
        int days = parsePositiveDays(daysParam, 30);
        Instant since = LocalDate.now(zone).minusDays(days - 1L).atStartOfDay(zone).toInstant();
        return jdbc.sql(LIST_USAGE_BY_AGENT)
                .param("runtime_id", rt.id())
                .param("since", Timestamp.from(since))
                .query((rs, i) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("agent_id", rs.getObject("agent_id", UUID.class).toString());
                    m.put("provider", Objects.toString(rs.getString("provider"), ""));
                    m.put("model", Objects.toString(rs.getString("model"), ""));
                    m.put("input_tokens", rs.getLong("input_tokens"));
                    m.put("output_tokens", rs.getLong("output_tokens"));
                    m.put("cache_read_tokens", rs.getLong("cache_read_tokens"));
                    m.put("cache_write_tokens", rs.getLong("cache_write_tokens"));
                    m.put("cost_usd_ticks", rs.getLong("cost_usd_ticks"));
                    m.put("uncosted_input_tokens", rs.getLong("uncosted_input_tokens"));
                    m.put("uncosted_output_tokens", rs.getLong("uncosted_output_tokens"));
                    m.put("uncosted_cache_read_tokens", rs.getLong("uncosted_cache_read_tokens"));
                    m.put("uncosted_cache_write_tokens", rs.getLong("uncosted_cache_write_tokens"));
                    m.put("task_count", rs.getInt("task_count"));
                    return m;
                })
                .list();
    }

    public List<Map<String, Object>> getRuntimeUsageByHour(
            ReadContext ctx, String rawRuntimeId, String daysParam, String tzParam) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        ZoneId zone = resolveViewingZone(tzParam, ctx.userId());
        int days = parsePositiveDays(daysParam, 30);
        Instant since = LocalDate.now(zone).minusDays(days - 1L).atStartOfDay(zone).toInstant();
        return jdbc.sql(GET_USAGE_BY_HOUR)
                .param("runtime_id", rt.id())
                .param("tz", zone.getId())
                .param("since", Timestamp.from(since))
                .query((rs, i) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("hour", rs.getInt("hour"));
                    m.put("model", Objects.toString(rs.getString("model"), ""));
                    m.put("input_tokens", rs.getLong("input_tokens"));
                    m.put("output_tokens", rs.getLong("output_tokens"));
                    m.put("cache_read_tokens", rs.getLong("cache_read_tokens"));
                    m.put("cache_write_tokens", rs.getLong("cache_write_tokens"));
                    m.put("cost_usd_ticks", rs.getLong("cost_usd_ticks"));
                    m.put("uncosted_input_tokens", rs.getLong("uncosted_input_tokens"));
                    m.put("uncosted_output_tokens", rs.getLong("uncosted_output_tokens"));
                    m.put("uncosted_cache_read_tokens", rs.getLong("uncosted_cache_read_tokens"));
                    m.put("uncosted_cache_write_tokens", rs.getLong("uncosted_cache_write_tokens"));
                    m.put("task_count", rs.getInt("task_count"));
                    return m;
                })
                .list();
    }

    // =========================================================================
    // 3. Runtime Local Skills, Models, & CLI Updates (Routes #58 - #67)
    // =========================================================================

    public LocalSkillListView initiateListLocalSkills(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId) {
        DaemonAccessService.requireHumanActor(request);
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        if (!"online".equals(rt.status())) {
            throw new DaemonApiException(400, "runtime is offline");
        }
        LocalSkillListView created = stores.createLocalSkillListRequest(rt.id());
        wsHub.notifyPendingWork(rt.id(), "local_skills");
        return created;
    }

    public LocalSkillListView getLocalSkillListRequest(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId, String requestId) {
        DaemonAccessService.requireHumanActor(request);
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        LocalSkillListView view = stores.getLocalSkillListRequest(rt.id(), requestId);
        if (view == null) {
            throw new DaemonApiException(404, "request not found");
        }
        return view;
    }

    public record CreateLocalSkillImportRequest(
            String skill_key,
            String name,
            String description,
            String action,
            String target_skill_id,
            Boolean supports_conflict) {}

    public RuntimeRedisStores.LocalSkillImportView initiateImportLocalSkill(
            HttpServletRequest request,
            ReadContext ctx,
            String rawRuntimeId,
            CreateLocalSkillImportRequest req) {
        DaemonAccessService.requireHumanActor(request);
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        if (!"online".equals(rt.status())) {
            throw new DaemonApiException(400, "runtime is offline");
        }
        if (req == null || req.skill_key() == null || req.skill_key().isBlank()) {
            throw new DaemonApiException(400, "skill_key is required");
        }
        String skillKey = req.skill_key().strip();
        if (skillKey.length() > 256) {
            throw new DaemonApiException(400, "skill_key exceeds maximum length");
        }
        String action = (req.action() == null || req.action().isBlank()) ? "create" : req.action().strip();
        if (!"create".equals(action) && !"overwrite".equals(action)) {
            throw new DaemonApiException(400, "action must be create or overwrite");
        }
        UUID targetSkillId = null;
        if ("overwrite".equals(action)) {
            if (req.target_skill_id() == null || req.target_skill_id().isBlank()) {
                throw new DaemonApiException(400, "target_skill_id is required when action is overwrite");
            }
            targetSkillId = DaemonAccessService.parseUuidOrBadRequest(req.target_skill_id(), "target_skill_id");
            record ExistingSkill(UUID id, UUID createdBy) {}
            ExistingSkill existing = jdbc.sql("""
                    SELECT id, created_by FROM skill
                    WHERE id = :id AND workspace_id = :ws
                    """)
                    .param("id", targetSkillId)
                    .param("ws", ctx.workspaceId())
                    .query((rs, i) -> new ExistingSkill(
                            rs.getObject("id", UUID.class),
                            rs.getObject("created_by", UUID.class)))
                    .optional()
                    .orElse(null);
            if (existing == null) {
                throw new DaemonApiException(404, "skill not found");
            }
            if (!Objects.equals(existing.createdBy(), ctx.userId())) {
                throw new DaemonApiException(403, "only the skill creator can overwrite this skill");
            }
        }
        var created = stores.createLocalSkillImportRequest(
                rt.id(),
                ctx.workspaceId(),
                ctx.userId(),
                skillKey,
                req.name(),
                req.description(),
                action,
                targetSkillId,
                Boolean.TRUE.equals(req.supports_conflict()));
        wsHub.notifyPendingWork(rt.id(), "local_skill_import");
        return created;
    }

    public RuntimeRedisStores.LocalSkillImportView getLocalSkillImportRequest(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId, String requestId) {
        DaemonAccessService.requireHumanActor(request);
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        LocalSkillImportEnvelope env = stores.getLocalSkillImportEnvelope(rt.id(), requestId);
        if (env == null || env.r() == null) {
            throw new DaemonApiException(404, "request not found");
        }
        return env.r();
    }

    public ModelListView initiateListModels(ReadContext ctx, String rawRuntimeId, String refreshParam) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        boolean forceRefresh = "true".equalsIgnoreCase(refreshParam) || "1".equals(refreshParam);
        ModelCatalogSnapshot cached = stores.getCachedModelCatalog(rt.id());

        if (!forceRefresh && cached != null) {
            Instant storedAt = DaemonRuntimeCatalog.parseRfc3339(cached.stored_at());
            if ("online".equals(rt.status())
                    && storedAt != null
                    && Duration.between(storedAt, Instant.now()).compareTo(RuntimeRedisStores.MODEL_CATALOG_REVALIDATE_AFTER) >= 0
                    && !stores.hasPendingModelList(rt.id())) {
                stores.createModelListRequest(rt.id());
                wsHub.notifyPendingWork(rt.id(), "model_list");
            }
            return new ModelListView(
                    "cached:" + rt.id(),
                    rt.id().toString(),
                    "completed",
                    cached.models(),
                    cached.unavailable_models(),
                    cached.supported(),
                    Boolean.TRUE,
                    cached.stored_at(),
                    cached.effort_discovery_incomplete() ? Boolean.TRUE : null,
                    null,
                    cached.stored_at(),
                    cached.stored_at());
        }

        if (!"online".equals(rt.status())) {
            if (cached != null) {
                return new ModelListView(
                        "cached:" + rt.id(),
                        rt.id().toString(),
                        "completed",
                        cached.models(),
                        cached.unavailable_models(),
                        cached.supported(),
                        Boolean.TRUE,
                        cached.stored_at(),
                        cached.effort_discovery_incomplete() ? Boolean.TRUE : null,
                        null,
                        cached.stored_at(),
                        cached.stored_at());
            }
            throw new DaemonApiException(400, "runtime is offline");
        }

        ModelListView created = stores.createModelListRequest(rt.id());
        wsHub.notifyPendingWork(rt.id(), "model_list");
        return created;
    }

    public ModelListView getModelListRequest(ReadContext ctx, String rawRuntimeId, String requestId) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        ModelListView view = stores.getModelListRequest(rt.id(), requestId);
        if (view == null) {
            throw new DaemonApiException(404, "request not found");
        }
        return view;
    }

    public Map<String, Object> getActiveUpdate(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        Map<String, Object> out = new LinkedHashMap<>(1);
        if (!DaemonAccessService.canEditRuntime(request, ctx, rt)) {
            out.put("update", null);
            return out;
        }
        out.put("update", stores.getActiveUpdate(RuntimeRedisStores.updateMachineKey(rt)));
        return out;
    }

    public record InitiateUpdateRequest(String target_version, boolean queue_when_busy) {}

    public UpdateView initiateUpdate(
            HttpServletRequest request,
            ReadContext ctx,
            String rawRuntimeId,
            InitiateUpdateRequest req) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        if (!DaemonAccessService.canEditRuntime(request, ctx, rt)) {
            throw new DaemonApiException(403, "only runtime owners and workspace admins can update runtimes");
        }
        if (req == null || req.target_version() == null || req.target_version().isBlank()) {
            throw new DaemonApiException(400, "target_version is required");
        }
        return stores.createUpdate(
                rt.id(),
                RuntimeRedisStores.updateMachineKey(rt),
                req.target_version().strip(),
                ctx.userId(),
                req.queue_when_busy());
    }

    public UpdateView getUpdate(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId, String updateId) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        UpdateEnvelope env = stores.getUpdateEnvelope(updateId);
        if (env == null || env.r() == null) {
            throw new DaemonApiException(404, "update not found");
        }
        String machineKey = RuntimeRedisStores.updateMachineKey(rt);
        if (!rt.id().toString().equals(env.r().runtime_id()) && !Objects.equals(machineKey, env.m())) {
            throw new DaemonApiException(404, "update not found");
        }
        boolean allowed = DaemonAccessService.canEditRuntime(request, ctx, rt)
                || (DaemonAccessService.isHumanActor(request)
                        && ctx.userId() != null
                        && ctx.userId().toString().equals(env.u()));
        if (!allowed) {
            throw new DaemonApiException(403, "insufficient permissions");
        }
        return env.r();
    }

    public UpdateView cancelUpdate(
            HttpServletRequest request, ReadContext ctx, String rawRuntimeId, String updateId) {
        RuntimeRow rt = access.requireRuntimeReadAccess(ctx, rawRuntimeId);
        if (!DaemonAccessService.canEditRuntime(request, ctx, rt)) {
            throw new DaemonApiException(403, "only runtime owners and workspace admins can update runtimes");
        }
        return stores.cancelUpdate(rt.id(), RuntimeRedisStores.updateMachineKey(rt), updateId);
    }

    // =========================================================================
    // 4. Workspace Custom Runtime Profiles (Routes #68 - #73)
    // =========================================================================

    public ObjectNode listRuntimeProfiles(ReadContext ctx) {
        List<RuntimeProfileRow> rows = jdbc.sql(LIST_PROFILES)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                .list();
        ObjectNode out = json.createObjectNode();
        ArrayNode arr = out.putArray("runtime_profiles");
        for (RuntimeProfileRow row : rows) {
            arr.add(row.toResponse(json));
        }
        return out;
    }

    public ObjectNode getRuntimeProfile(ReadContext ctx, String rawProfileId) {
        UUID profileId = DaemonAccessService.parseUuidOrBadRequest(rawProfileId, "profile_id");
        RuntimeProfileRow row = jdbc.sql(GET_PROFILE_FOR_WS)
                .param("id", profileId)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new DaemonApiException(404, "runtime profile not found"));
        return row.toResponse(json);
    }

    public record CreateRuntimeProfileRequest(
            String daemon_id,
            String display_name,
            String protocol_family,
            String runtime_type,
            String command_name,
            String description,
            List<String> fixed_args,
            Boolean enabled) {}

    public ObjectNode createRuntimeProfile(
            HttpServletRequest request, ReadContext ctx, CreateRuntimeProfileRequest req) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        String displayName = req.display_name() == null ? "" : req.display_name().strip();
        if (displayName.isEmpty()) {
            throw new DaemonApiException(400, "display_name is required");
        }
        String requestedFamily = req.protocol_family() == null ? "" : req.protocol_family().strip();
        String runtimeType = DaemonRuntimeCatalog.profileRuntimeType(req.runtime_type(), requestedFamily);
        if ("museapp".equals(runtimeType)) {
            throw new DaemonApiException(
                    400,
                    "runtime_type 'museapp' is a builtin backend and cannot be used for custom profiles; create a builtin museapp agent instead");
        }
        String family = DaemonRuntimeCatalog.runtimeProtocolFamily(runtimeType);
        if (family == null) {
            throw new DaemonApiException(400, "unsupported runtime_type: " + runtimeType);
        }
        if (!requestedFamily.isEmpty() && !requestedFamily.equals(family)) {
            throw new DaemonApiException(400, "protocol_family does not match runtime_type");
        }

        String commandName = req.command_name() == null ? "" : req.command_name().strip();
        validateProfileCommandName(commandName);
        String fixedArgsJson = validateAndMarshalFixedArgs(req.fixed_args());
        boolean enabled = req.enabled() == null || req.enabled();

        String resolvedDaemonId = resolveProfileMachine(ctx.workspaceId(), ctx.userId(), req.daemon_id());
        String desc = (req.description() == null || req.description().isBlank()) ? null : req.description().strip();

        RuntimeProfileRow created;
        try {
            created = jdbc.sql(CREATE_PROFILE)
                    .param("workspace_id", ctx.workspaceId())
                    .param("display_name", displayName)
                    .param("protocol_family", family)
                    .param("command_name", commandName)
                    .param("description", desc, Types.VARCHAR)
                    .param("fixed_args", fixedArgsJson, Types.OTHER)
                    .param("visibility", "workspace")
                    .param("created_by", ctx.userId(), Types.OTHER)
                    .param("enabled", enabled)
                    .param("runtime_type", runtimeType)
                    .param("daemon_id", resolvedDaemonId)
                    .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                    .single();
        } catch (DuplicateKeyException e) {
            throw new DaemonApiException(409, "a runtime profile with this display_name already exists");
        }

        wsHub.notifyRuntimeProfilesChanged(ctx.workspaceId(), created.id());
        WorkspaceEvent.publish(events, new WorkspaceEvent(
                "daemon:register",
                ctx.workspaceId(),
                "member",
                ctx.userId(),
                Map.of("runtime_profile_id", created.id().toString()),
                null));
        return created.toResponse(json);
    }

    public ObjectNode updateRuntimeProfile(
            HttpServletRequest request, ReadContext ctx, String rawProfileId, JsonNode body) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);
        if (body == null || !body.isObject()) {
            throw new DaemonApiException(400, "invalid request body");
        }
        UUID profileId = DaemonAccessService.parseUuidOrBadRequest(rawProfileId, "profile_id");
        RuntimeProfileRow existing = jdbc.sql(GET_PROFILE_FOR_WS)
                .param("id", profileId)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> new DaemonApiException(404, "runtime profile not found"));

        String existingRuntimeType = DaemonRuntimeCatalog.profileRuntimeType(existing.runtimeType(), existing.protocolFamily());
        if (body.has("runtime_type") && !body.get("runtime_type").isNull()) {
            String rt = body.get("runtime_type").asText("").strip();
            if (!rt.isEmpty() && !rt.equals(existingRuntimeType)) {
                throw new DaemonApiException(400, "runtime_type cannot be changed on an existing profile");
            }
        }
        if (body.has("protocol_family") && !body.get("protocol_family").isNull()) {
            String pf = body.get("protocol_family").asText("").strip();
            if (!pf.isEmpty() && !pf.equals(existing.protocolFamily())) {
                throw new DaemonApiException(400, "protocol_family cannot be changed on an existing profile");
            }
        }

        String nextDaemonId = null;
        if (body.has("daemon_id") && !body.get("daemon_id").isNull()) {
            String requestedDid = body.get("daemon_id").asText("").strip();
            if (!requestedDid.isEmpty()) {
                if (existing.daemonId() != null && !existing.daemonId().isEmpty()) {
                    if (!existing.daemonId().equals(requestedDid)) {
                        throw new DaemonApiException(400, "daemon_id cannot be changed on an existing profile");
                    }
                } else {
                    nextDaemonId = resolveProfileMachine(ctx.workspaceId(), ctx.userId(), requestedDid);
                }
            }
        }

        String nextDisplayName = null;
        if (body.has("display_name") && !body.get("display_name").isNull()) {
            nextDisplayName = body.get("display_name").asText("").strip();
            if (nextDisplayName.isEmpty()) {
                throw new DaemonApiException(400, "display_name cannot be empty");
            }
        }

        String nextCommandName = null;
        if (body.has("command_name") && !body.get("command_name").isNull()) {
            nextCommandName = body.get("command_name").asText("").strip();
            validateProfileCommandName(nextCommandName);
        }

        String nextDesc = null;
        if (body.has("description") && !body.get("description").isNull()) {
            nextDesc = body.get("description").asText("").strip();
        }

        String nextFixedArgsJson = null;
        if (body.has("fixed_args") && !body.get("fixed_args").isNull()) {
            JsonNode faNode = body.get("fixed_args");
            if (!faNode.isArray()) {
                throw new DaemonApiException(400, "fixed_args must be an array");
            }
            List<String> args = new ArrayList<>(faNode.size());
            for (JsonNode elem : faNode) {
                if (!elem.isTextual()) {
                    throw new DaemonApiException(400, "fixed_args entries must be strings");
                }
                args.add(elem.asText());
            }
            nextFixedArgsJson = validateAndMarshalFixedArgs(args);
        }

        Boolean nextEnabled = null;
        if (body.has("enabled") && !body.get("enabled").isNull()) {
            if (!body.get("enabled").isBoolean()) {
                throw new DaemonApiException(400, "enabled must be a boolean");
            }
            nextEnabled = body.get("enabled").asBoolean();
        }

        RuntimeProfileRow updated;
        try {
            updated = jdbc.sql(UPDATE_PROFILE)
                    .param("id", profileId)
                    .param("workspace_id", ctx.workspaceId())
                    .param("display_name", nextDisplayName, Types.VARCHAR)
                    .param("command_name", nextCommandName, Types.VARCHAR)
                    .param("description", nextDesc, Types.VARCHAR)
                    .param("fixed_args", nextFixedArgsJson, Types.OTHER)
                    .param("visibility", null, Types.VARCHAR)
                    .param("enabled", nextEnabled, Types.BOOLEAN)
                    .param("daemon_id", nextDaemonId, Types.VARCHAR)
                    .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                    .single();
        } catch (DuplicateKeyException e) {
            throw new DaemonApiException(409, "a runtime profile with this display_name already exists");
        }

        wsHub.notifyRuntimeProfilesChanged(ctx.workspaceId(), updated.id());
        WorkspaceEvent.publish(events, new WorkspaceEvent(
                "daemon:register",
                ctx.workspaceId(),
                "member",
                ctx.userId(),
                Map.of("runtime_profile_id", updated.id().toString()),
                null));
        return updated.toResponse(json);
    }

    public Map<String, Object> deleteRuntimeProfile(
            HttpServletRequest request, ReadContext ctx, String rawProfileId) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);
        UUID profileId = DaemonAccessService.parseUuidOrBadRequest(rawProfileId, "profile_id");

        record DeleteProfileOutcome(List<UUID> deletedRuntimeIds, List<TeardownResult> teardowns) {}

        DeleteProfileOutcome outcome = requiresNewTx.execute(tx -> {
            RuntimeProfileRow locked = jdbc.sql(LOCK_PROFILE_FOR_DELETE)
                    .param("id", profileId)
                    .param("workspace_id", ctx.workspaceId())
                    .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> new DaemonApiException(404, "runtime profile not found"));

            List<UUID> runtimeIds = jdbc.sql(LIST_RUNTIME_IDS_BY_PROFILE)
                    .param("profile_id", locked.id())
                    .param("workspace_id", ctx.workspaceId())
                    .query(UUID.class)
                    .list();

            for (UUID rtId : runtimeIds) {
                jdbc.sql(LIST_USER_AGENTS_FOR_UPDATE).param("runtime_id", rtId).query((rs, i) -> true).list();
            }

            List<Map<String, Object>> blockers = new ArrayList<>();
            long[] totalCount = new long[]{0L};
            jdbc.sql(LIST_ACTIVE_AGENTS_BY_PROFILE)
                    .param("profile_id", locked.id())
                    .param("workspace_id", ctx.workspaceId())
                    .param("max_rows", 20)
                    .query((rs, i) -> {
                        totalCount[0] = rs.getLong("total_count");
                        Map<String, Object> b = new LinkedHashMap<>();
                        b.put("id", rs.getObject("id", UUID.class).toString());
                        b.put("name", Objects.toString(rs.getString("name"), ""));
                        b.put("blocker_class", Objects.toString(rs.getString("blocker_class"), "user"));
                        b.put("runtime_id", rs.getObject("runtime_id", UUID.class).toString());
                        String custom = rs.getString("runtime_custom_name");
                        b.put("runtime_name", (custom != null && !custom.isBlank())
                                ? custom : Objects.toString(rs.getString("runtime_name"), ""));
                        b.put("runtime_status", Objects.toString(rs.getString("runtime_status"), "offline"));
                        blockers.add(b);
                        return true;
                    })
                    .list();

            if (totalCount[0] > 0) {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("error", "cannot delete custom runtime \"" + locked.displayName()
                        + "\": active agents are still bound to it. Reassign or archive them first.");
                body.put("code", "runtime_profile_has_active_agents");
                body.put("active_agent_count", totalCount[0]);
                body.put("blocking_agents", blockers);
                throw new DaemonApiException(409, body);
            }

            List<TeardownResult> teardowns = new ArrayList<>(runtimeIds.size());
            for (UUID rtId : runtimeIds) {
                teardowns.add(teardownRuntimeInTx(rtId));
            }
            jdbc.sql(DELETE_RUNTIMES_BY_PROFILE)
                    .param("profile_id", locked.id())
                    .param("workspace_id", ctx.workspaceId())
                    .query((rs, i) -> true)
                    .list();
            jdbc.sql(DELETE_PROFILE)
                    .param("id", locked.id())
                    .param("workspace_id", ctx.workspaceId())
                    .update();

            return new DeleteProfileOutcome(runtimeIds, teardowns);
        });

        for (int i = 0; i < outcome.deletedRuntimeIds().size(); i++) {
            UUID rtId = outcome.deletedRuntimeIds().get(i);
            publishRuntimeDeletedSideEffects(ctx.workspaceId(), ctx.userId(), rtId, outcome.teardowns().get(i));
        }
        wsHub.notifyRuntimeProfilesChanged(ctx.workspaceId(), profileId);
        WorkspaceEvent.publish(events, new WorkspaceEvent(
                "daemon:register",
                ctx.workspaceId(),
                "member",
                ctx.userId(),
                Map.of("runtime_profile_id", profileId.toString(), "action", "delete"),
                null));
        return Map.of("status", "ok");
    }

    private String resolveProfileMachine(UUID workspaceId, UUID userId, String rawDaemonId) {
        String did = rawDaemonId == null ? "" : rawDaemonId.strip();
        List<String> machines = jdbc.sql(LIST_PROFILE_MACHINES)
                .param("workspace_id", workspaceId)
                .param("owner_id", did.isEmpty() ? userId : null, Types.OTHER)
                .param("daemon_id", did.isEmpty() ? null : did, Types.VARCHAR)
                .query(String.class)
                .list();
        if (did.isEmpty() && machines.isEmpty()) {
            machines = jdbc.sql(LIST_PROFILE_MACHINES)
                    .param("workspace_id", workspaceId)
                    .param("owner_id", null, Types.OTHER)
                    .param("daemon_id", null, Types.VARCHAR)
                    .query(String.class)
                    .list();
        }
        if (machines.size() != 1) {
            throw new DaemonApiException(
                    400,
                    "daemon_id must select a registered local machine; upgrade your client or pass daemon_id explicitly");
        }
        return machines.getFirst();
    }

    private static void validateProfileCommandName(String commandName) {
        if (commandName == null || commandName.isEmpty()) {
            throw new DaemonApiException(400, "command_name is required");
        }
        for (int i = 0; i < commandName.length(); i++) {
            char c = commandName.charAt(i);
            if (c == '\0') {
                throw new DaemonApiException(400, "command_name cannot contain NUL bytes");
            }
            if (Character.isWhitespace(c)) {
                throw new DaemonApiException(
                        400, "command_name must be a single executable token; put arguments in fixed_args");
            }
        }
    }

    private String validateAndMarshalFixedArgs(List<String> args) {
        if (args == null || args.isEmpty()) {
            return "[]";
        }
        List<String> clean = new ArrayList<>(args.size());
        for (String a : args) {
            if (a == null || a.isBlank()) {
                throw new DaemonApiException(400, "fixed_args entries must be non-empty");
            }
            if (a.indexOf('\0') >= 0) {
                throw new DaemonApiException(400, "fixed_args entries cannot contain NUL bytes");
            }
            clean.add(a);
        }
        int secretIdx = AgentArgsMasker.firstSecretArg(clean);
        if (secretIdx >= 0) {
            throw new DaemonApiException(
                    400,
                    "fixed_args[" + secretIdx + "] looks like a credential; pass credentials through the agent's environment variables instead");
        }
        try {
            return json.writeValueAsString(clean);
        } catch (Exception e) {
            throw new DaemonApiException(400, "invalid fixed_args");
        }
    }

    // =========================================================================
    // 5. Workspace Qoder Cloud Agents API (Routes #74 - #81)
    // =========================================================================

    public record QoderStoredSettings(
            String name,
            String base_url,
            String environment_id,
            String qoder_token,
            Map<String, String> github_tokens,
            String multica_token,
            int max_concurrency,
            int run_timeout_minutes) {

        QoderStoredSettings withDefaults() {
            return new QoderStoredSettings(
                    name == null ? "" : name,
                    base_url == null ? "" : base_url,
                    environment_id == null ? "" : environment_id,
                    qoder_token == null ? "" : qoder_token,
                    github_tokens == null ? Map.of() : github_tokens,
                    multica_token == null ? "" : multica_token,
                    max_concurrency == 0 ? QODER_DEFAULT_CONCURRENCY : max_concurrency,
                    run_timeout_minutes == 0 ? QODER_DEFAULT_TIMEOUT_MINS : run_timeout_minutes);
        }
    }

    public record QoderInputPayload(
            String name,
            String base_url,
            String environment_id,
            String qoder_token,
            Map<String, String> github_tokens,
            Integer max_concurrency,
            Integer run_timeout_minutes) {}

    public record QoderEnvironmentsInput(String qoder_token, String base_url) {}

    public ObjectNode getQoderConnection(ReadContext ctx) {
        ObjectNode view = emptyQoderView(secretBox.isVcsConfigured());
        if (!secretBox.isVcsConfigured()) {
            return view;
        }
        record RawConn(String encrypted, boolean enabled, String status, String lastError) {}
        RawConn row = jdbc.sql("""
                SELECT config_encrypted, enabled, status, last_error
                FROM cloud_agent_connection
                WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                """)
                .param("ws", ctx.workspaceId())
                .query((rs, i) -> new RawConn(
                        rs.getString("config_encrypted"),
                        rs.getBoolean("enabled"),
                        rs.getString("status"),
                        rs.getString("last_error")))
                .optional()
                .orElse(null);
        if (row == null) {
            return view;
        }

        QoderStoredSettings cfg = decryptQoderSettings(row.encrypted());
        Boolean online = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM agent_runtime
                    WHERE workspace_id = :ws AND provider = 'qoder_cloud' AND status = 'online'
                )
                """)
                .param("ws", ctx.workspaceId())
                .query(Boolean.class)
                .single();
        String status = row.status();
        if ("online".equals(status) && row.enabled() && !Boolean.TRUE.equals(online)) {
            status = "offline";
        }

        record Counts(int active, int queued) {}
        Counts counts = jdbc.sql("""
                SELECT count(*) FILTER (WHERE t.status IN ('dispatched', 'running'))::int AS active,
                       count(*) FILTER (WHERE t.status = 'queued')::int AS queued
                FROM agent_task_queue t
                JOIN agent_runtime rt ON rt.id = t.runtime_id
                WHERE rt.workspace_id = :ws
                  AND rt.provider = 'qoder_cloud'
                  AND t.status IN ('queued', 'dispatched', 'running')
                """)
                .param("ws", ctx.workspaceId())
                .query((rs, i) -> new Counts(rs.getInt("active"), rs.getInt("queued")))
                .single();

        view.put("configured", true);
        view.put("name", cfg.name());
        view.put("base_url", cfg.base_url());
        view.put("environment_id", cfg.environment_id());
        view.put("has_token", !cfg.qoder_token().isEmpty());
        ArrayNode repos = view.putArray("repositories");
        List<String> sortedRepos = new ArrayList<>(cfg.github_tokens().keySet());
        Collections.sort(sortedRepos);
        sortedRepos.forEach(repos::add);
        view.put("enabled", row.enabled());
        view.put("status", Objects.toString(status, "stopped"));
        view.put("last_error", Objects.toString(row.lastError(), ""));
        view.put("max_concurrency", cfg.max_concurrency());
        view.put("run_timeout_minutes", cfg.run_timeout_minutes());
        view.put("active_runs", counts.active());
        view.put("queued_runs", counts.queued());
        return view;
    }

    public ObjectNode saveQoderConnection(
            HttpServletRequest request, ReadContext ctx, byte[] rawBody, boolean resume) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);
        QoderStoredSettings cfg = parseAndValidateQoderInput(ctx.workspaceId(), rawBody);

        requiresNewTx.executeWithoutResult(tx -> {
            lockQoderWorkspaceAdvisory(ctx.workspaceId());
            checkQoderNotBusy(ctx.workspaceId());
            checkQoderJournalDrained(ctx.workspaceId());
            checkNoActiveQoderTasks(
                    ctx.workspaceId(),
                    "wait for active Qoder Cloud Agents tasks to finish before changing configuration");

            String rawDaemonToken = DaemonRuntimeCatalog.generateDaemonToken();
            Timestamp expiresAt = Timestamp.from(Instant.now().plus(Duration.ofHours(1)));
            UUID tokenId = jdbc.sql(CREATE_DAEMON_TOKEN)
                    .param("token_hash", DaemonRuntimeCatalog.sha256Hex(rawDaemonToken))
                    .param("workspace_id", ctx.workspaceId())
                    .param("daemon_id", "qoder-managed-" + ctx.workspaceId())
                    .param("expires_at", expiresAt)
                    .param("owner_id", null, Types.OTHER)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();

            QoderStoredSettings toStore = new QoderStoredSettings(
                    cfg.name(),
                    cfg.base_url(),
                    cfg.environment_id(),
                    cfg.qoder_token(),
                    cfg.github_tokens(),
                    rawDaemonToken,
                    cfg.max_concurrency(),
                    cfg.run_timeout_minutes());
            String encrypted;
            try {
                encrypted = secretBox.sealVcsBase64(json.writeValueAsString(toStore));
            } catch (Exception e) {
                throw new DaemonApiException(500, "cannot encrypt Qoder Cloud Agents configuration");
            }

            jdbc.sql("""
                    DELETE FROM daemon_token
                    WHERE id IN (
                        SELECT token_id FROM cloud_agent_connection
                        WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                    )
                    """)
                    .param("ws", ctx.workspaceId())
                    .update();

            jdbc.sql("""
                    INSERT INTO cloud_agent_connection (workspace_id, provider, owner_id, token_id, config_encrypted)
                    VALUES (:ws, 'qoder_cloud', :owner, :tid, :enc)
                    ON CONFLICT (workspace_id, provider) DO UPDATE
                    SET owner_id = EXCLUDED.owner_id,
                        token_id = EXCLUDED.token_id,
                        config_encrypted = EXCLUDED.config_encrypted,
                        enabled = (:resume OR cloud_agent_connection.enabled),
                        journal_encrypted = '',
                        revision = cloud_agent_connection.revision + 1,
                        status = CASE WHEN :resume OR cloud_agent_connection.enabled THEN 'starting' ELSE cloud_agent_connection.status END,
                        last_error = '',
                        updated_at = now()
                    """)
                    .param("ws", ctx.workspaceId())
                    .param("owner", ctx.userId())
                    .param("tid", tokenId)
                    .param("enc", encrypted)
                    .param("resume", resume)
                    .update();
        });

        return getQoderConnection(ctx);
    }

    public ObjectNode stopQoderConnection(HttpServletRequest request, ReadContext ctx) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);

        requiresNewTx.executeWithoutResult(tx -> {
            lockQoderWorkspaceAdvisory(ctx.workspaceId());
            checkQoderNotBusy(ctx.workspaceId());
            checkNoActiveQoderTasks(
                    ctx.workspaceId(),
                    "wait for or cancel active Qoder Cloud Agents tasks before stopping");
            jdbc.sql("""
                    DELETE FROM daemon_token
                    WHERE id IN (
                        SELECT token_id FROM cloud_agent_connection
                        WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                    )
                    """)
                    .param("ws", ctx.workspaceId())
                    .update();
            jdbc.sql("""
                    UPDATE cloud_agent_connection
                    SET enabled = false, revision = revision + 1, status = 'stopped', last_error = '', updated_at = now()
                    WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                    """)
                    .param("ws", ctx.workspaceId())
                    .update();
        });

        return getQoderConnection(ctx);
    }

    public ObjectNode disconnectQoderConnection(
            HttpServletRequest request, ReadContext ctx, UnbindAndDeleteRequest req) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);
        Set<UUID> expectedIds = parseStrictUuidSet(
                req == null ? null : req.expected_active_agent_ids(), "expected_active_agent_ids");

        // Phase 1: stop connection and verify active agent plan
        requiresNewTx.executeWithoutResult(tx -> {
            lockQoderWorkspaceAdvisory(ctx.workspaceId());
            Boolean busy = jdbc.sql("""
                    SELECT COALESCE(busy_until > now(), false)
                    FROM cloud_agent_connection
                    WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                    """)
                    .param("ws", ctx.workspaceId())
                    .query(Boolean.class)
                    .optional()
                    .orElse(null);
            if (busy == null) {
                throw new DaemonApiException(404, "Qoder is not connected");
            }
            if (Boolean.TRUE.equals(busy)) {
                throw new DaemonApiException(409, "Qoder Cloud Agents is synchronizing; retry shortly");
            }
            checkQoderJournalDrained(ctx.workspaceId());
            checkQoderDisconnectPlanInTx(ctx.workspaceId(), expectedIds);

            jdbc.sql("""
                    DELETE FROM daemon_token
                    WHERE id IN (
                        SELECT token_id FROM cloud_agent_connection
                        WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                    )
                    """)
                    .param("ws", ctx.workspaceId())
                    .update();
            jdbc.sql("""
                    UPDATE cloud_agent_connection
                    SET enabled = false, revision = revision + 1, status = 'stopped', last_error = '', updated_at = now()
                    WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                    """)
                    .param("ws", ctx.workspaceId())
                    .update();
        });

        // Phase 2: tear down Qoder runtimes and delete cloud_agent_connection
        record DisconnectOutcome(List<UUID> runtimeIds, List<TeardownResult> teardowns) {}
        DisconnectOutcome outcome = requiresNewTx.execute(tx -> {
            lockQoderWorkspaceAdvisory(ctx.workspaceId());
            List<UUID> runtimeIds = checkQoderDisconnectPlanInTx(ctx.workspaceId(), expectedIds);
            List<TeardownResult> teardowns = new ArrayList<>(runtimeIds.size());
            for (UUID rtId : runtimeIds) {
                teardowns.add(teardownRuntimeInTx(rtId));
                jdbc.sql(DELETE_RUNTIME).param("id", rtId).update();
            }
            int deleted = jdbc.sql("""
                    DELETE FROM cloud_agent_connection
                    WHERE provider = 'qoder_cloud' AND workspace_id = :ws AND journal_encrypted = ''
                    """)
                    .param("ws", ctx.workspaceId())
                    .update();
            if (deleted == 0) {
                throw new DaemonApiException(409, "Qoder is stopped and still cancelling remote sessions; retry shortly");
            }
            return new DisconnectOutcome(runtimeIds, teardowns);
        });

        for (int i = 0; i < outcome.runtimeIds().size(); i++) {
            publishRuntimeDeletedSideEffects(
                    ctx.workspaceId(), ctx.userId(), outcome.runtimeIds().get(i), outcome.teardowns().get(i));
        }
        return getQoderConnection(ctx);
    }

    public Map<String, Object> checkQoderConnection(
            HttpServletRequest request, ReadContext ctx, byte[] rawBody) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);
        QoderStoredSettings cfg = parseAndValidateQoderInput(ctx.workspaceId(), rawBody);

        String path = "/environments/" + URLEncoder.encode(cfg.environment_id(), StandardCharsets.UTF_8);
        HttpResponse<String> res;
        try {
            HttpRequest httpReq = HttpRequest.newBuilder(URI.create(cfg.base_url() + path))
                    .timeout(Duration.ofSeconds(15))
                    .header("Authorization", "Bearer " + cfg.qoder_token())
                    .GET()
                    .build();
            res = qoderHttpClient.send(httpReq, HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new DaemonApiException(502, "Qoder Cloud Agents connection failed");
        }
        if (res.statusCode() != 200) {
            throw new DaemonApiException(400, "Qoder Cloud Agents access check returned HTTP " + res.statusCode());
        }
        try {
            JsonNode parsed = json.readTree(res.body());
            if (parsed == null || !cfg.environment_id().equals(parsed.path("id").asText(""))) {
                throw new DaemonApiException(502, "invalid Qoder Cloud Agents resource response");
            }
        } catch (DaemonApiException e) {
            throw e;
        } catch (Exception e) {
            throw new DaemonApiException(502, "invalid Qoder Cloud Agents resource response");
        }
        return Map.of("ok", true);
    }

    public ResponseEntity<?> listQoderAgents(ReadContext ctx) {
        if (!allowQoderCatalogRate(ctx.workspaceId())) {
            return ResponseEntity.status(429)
                    .header("Retry-After", "60")
                    .body(Map.of("error", "Qoder Cloud Agents catalog request limit reached"));
        }
        if (!secretBox.isVcsConfigured()) {
            throw new DaemonApiException(409, "configure a Qoder Cloud Agents connection first");
        }
        String encrypted = jdbc.sql("""
                SELECT config_encrypted FROM cloud_agent_connection
                WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                """)
                .param("ws", ctx.workspaceId())
                .query(String.class)
                .optional()
                .orElse(null);
        if (encrypted == null) {
            throw new DaemonApiException(409, "configure a Qoder Cloud Agents connection first");
        }
        QoderStoredSettings cfg = decryptQoderSettings(encrypted);
        String base = normalizeQoderBaseUrl(cfg.base_url());
        if (base == null) {
            throw new DaemonApiException(409, "unsupported Qoder Cloud Agents API URL");
        }
        List<Map<String, String>> items = fetchQoderCatalog(base, cfg.qoder_token(), "agents");
        return ResponseEntity.ok(Map.of("items", items));
    }

    public ResponseEntity<?> listQoderEnvironments(
            HttpServletRequest request, ReadContext ctx, byte[] rawBody) {
        DaemonAccessService.requireHumanActor(request);
        DaemonAccessService.requireWorkspaceAdmin(ctx);
        if (!allowQoderCatalogRate(ctx.workspaceId())) {
            return ResponseEntity.status(429)
                    .header("Retry-After", "60")
                    .body(Map.of("error", "Qoder Cloud Agents catalog request limit reached"));
        }
        if (rawBody != null && rawBody.length > 16 * 1024) {
            throw new DaemonApiException(400, "invalid Qoder PAT request");
        }
        QoderEnvironmentsInput input;
        try {
            input = (rawBody == null || rawBody.length == 0)
                    ? new QoderEnvironmentsInput("", "")
                    : strictJsonReader.forType(QoderEnvironmentsInput.class).readValue(rawBody);
        } catch (Exception e) {
            throw new DaemonApiException(400, "invalid Qoder PAT request");
        }

        QoderStoredSettings stored = readOptionalQoderSettings(ctx.workspaceId());
        String requestedUrl = (input.base_url() == null || input.base_url().isBlank())
                ? (stored == null ? "" : stored.base_url())
                : input.base_url();
        String base = normalizeQoderBaseUrl(requestedUrl);
        if (base == null) {
            throw new DaemonApiException(400, "unsupported Qoder Cloud Agents API URL");
        }
        String token = (input.qoder_token() == null || input.qoder_token().isBlank())
                ? (stored == null ? "" : stored.qoder_token())
                : input.qoder_token().strip();
        if (token.isEmpty() || containsWhitespace(token)) {
            throw new DaemonApiException(400, "Qoder PAT is required");
        }
        List<Map<String, String>> items = fetchQoderCatalog(base, token, "environments");
        return ResponseEntity.ok(Map.of("items", items));
    }

    // =========================================================================
    // Shared Teardown & Internal Helpers
    // =========================================================================

    record TeardownResult(
            List<TaskRecord> cancelledTasks,
            List<UUID> unboundAgentIds,
            List<UUID> pausedAutopilotIds) {}

    private record AgentSummary(UUID id, String name, UUID ownerId, boolean archived) {}

    private TeardownResult teardownRuntimeInTx(UUID runtimeId) {
        return teardownRuntimeInTx(runtimeId, true);
    }

    TeardownResult teardownRuntimeInTx(UUID runtimeId, boolean cancelNonTerminalTasks) {
        List<UUID> userAgentIds = jdbc.sql(
                        "SELECT id FROM agent WHERE runtime_id = :rid AND kind = 'user' ORDER BY id")
                .param("rid", runtimeId)
                .query(UUID.class)
                .list();

        Object[] rtArr = new Object[]{runtimeId};
        Object[] agArr = userAgentIds.toArray();

        List<TaskRecord> cancelled = cancelNonTerminalTasks ? jdbc.sql(CANCEL_TASKS_BY_RUNTIME_OR_AGENT)
                .param("runtime_ids", new SqlArrayValue("uuid", rtArr))
                .param("agent_ids", new SqlArrayValue("uuid", agArr))
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list() : List.of();

        if (cancelNonTerminalTasks) {
            jdbc.sql(WITHDRAW_CHAT_SUPP_BY_RUNTIME).param("runtime_id", runtimeId).update();
        }
        if (!cancelled.isEmpty()) {
            Object[] cIds = cancelled.stream().map(TaskRecord::id).toArray();
            jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                    .param("task_ids", new SqlArrayValue("uuid", cIds))
                    .update();
        }

        long undrained = jdbc.sql(COUNT_UNDRAINED_TASKS)
                .param("runtime_ids", new SqlArrayValue("uuid", rtArr))
                .param("agent_ids", new SqlArrayValue("uuid", agArr))
                .query(Long.class)
                .single();
        if (undrained > 0) {
            throw new DaemonApiException(
                    409, "runtime still has non-terminal tasks; retry shortly", "runtime_delete_not_drained");
        }

        List<UUID> unboundAgentIds = jdbc.sql(UNBIND_USER_AGENTS)
                .param("runtime_id", runtimeId)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .list();

        List<UUID> pausedAutopilots = pauseAutopilotsForAgents(unboundAgentIds);

        jdbc.sql(UNBIND_TASKS).param("runtime_id", runtimeId).update();
        long remainingTasks = jdbc.sql(COUNT_TASKS_BY_RUNTIME)
                .param("runtime_id", runtimeId)
                .query(Long.class)
                .single();
        if (remainingTasks > 0) {
            throw new DaemonApiException(
                    409, "runtime still has attached tasks; retry shortly", "runtime_delete_not_drained");
        }

        // Clean up hidden system carrier agents before deleting the runtime row.
        List<UUID> sysAgents = jdbc.sql("SELECT id FROM agent WHERE runtime_id = :rid AND kind = 'system'")
                .param("rid", runtimeId)
                .query(UUID.class)
                .list();
        if (!sysAgents.isEmpty()) {
            Object[] sArr = sysAgents.toArray();
            jdbc.sql("DELETE FROM agent_invocation_target WHERE agent_id = ANY(:ids::uuid[])")
                    .param("ids", new SqlArrayValue("uuid", sArr))
                    .update();
            jdbc.sql("DELETE FROM agent_to_label WHERE agent_id = ANY(:ids::uuid[])")
                    .param("ids", new SqlArrayValue("uuid", sArr))
                    .update();
            jdbc.sql("DELETE FROM agent_mcp_server WHERE agent_id = ANY(:ids::uuid[])")
                    .param("ids", new SqlArrayValue("uuid", sArr))
                    .update();
            jdbc.sql(DELETE_SYSTEM_AGENTS).param("runtime_id", runtimeId).update();
        }

        return new TeardownResult(cancelled, unboundAgentIds, pausedAutopilots);
    }

    private void publishRuntimeDeletedSideEffects(
            UUID workspaceId, UUID actorUserId, UUID runtimeId, TeardownResult teardown) {
        stores.forgetLiveness(runtimeId);
        wsHub.notifyRuntimeGone(runtimeId);
        publishCancelledTasksAndAgents(
                workspaceId, teardown.cancelledTasks(), teardown.unboundAgentIds(), teardown.pausedAutopilotIds());
        WorkspaceEvent.publish(events, new WorkspaceEvent(
                "daemon:register",
                workspaceId,
                "member",
                actorUserId,
                Map.of("runtime_id", runtimeId.toString(), "action", "delete"),
                null));
    }

    void publishCancelledTasksAndAgents(
            UUID workspaceId,
            List<TaskRecord> cancelledTasks,
            List<UUID> unboundAgents,
            List<UUID> pausedAutopilots) {
        Set<UUID> agentIdsToReconcile = new LinkedHashSet<>(unboundAgents);
        for (TaskRecord t : cancelledTasks) {
            agentIdsToReconcile.add(t.agentId());
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("task_id", t.id().toString());
            payload.put("agent_id", t.agentId().toString());
            if (t.runtimeId() != null) {
                payload.put("runtime_id", t.runtimeId().toString());
            }
            if (t.issueId() != null) {
                payload.put("issue_id", t.issueId().toString());
            }
            if (t.chatSessionId() != null) {
                payload.put("chat_session_id", t.chatSessionId().toString());
            }
            payload.put("status", "cancelled");
            WorkspaceEvent.publish(events, new WorkspaceEvent(
                    "task:cancelled", workspaceId, "system", null, payload, null));
            if (t.runtimeId() != null) {
                wakeupBroadcaster.notifyTaskTerminal(t.runtimeId(), t.agentId(), t.id());
            }
        }
        for (UUID aid : agentIdsToReconcile) {
            claimService.reconcileAgentStatusAndPublish(workspaceId, aid);
        }
        for (UUID apId : pausedAutopilots) {
            WorkspaceEvent.publish(events, new WorkspaceEvent(
                    "autopilot:updated",
                    workspaceId,
                    "system",
                    null,
                    Map.of("autopilot_id", apId.toString(), "status", "paused"),
                    null));
        }
    }

    private List<UUID> pauseAutopilotsForAgents(List<UUID> agentIds) {
        if (agentIds == null || agentIds.isEmpty()) {
            return List.of();
        }
        return jdbc.sql("""
                UPDATE autopilot a
                SET status = 'paused',
                    pause_reason = 'agent_runtime_required',
                    updated_at = now()
                WHERE a.status = 'active'
                  AND (
                    (a.assignee_type = 'agent' AND a.assignee_id = ANY(:aids::uuid[]))
                    OR (
                      a.assignee_type = 'squad'
                      AND EXISTS (
                        SELECT 1
                        FROM squad s
                        WHERE s.id = a.assignee_id
                          AND s.leader_id = ANY(:aids::uuid[])
                      )
                    )
                  )
                RETURNING a.id
                """)
                .param("aids", new SqlArrayValue("uuid", agentIds.toArray()))
                .query(UUID.class)
                .list();
    }

    private long countActiveAutopilots(List<AgentSummary> agents) {
        if (agents == null || agents.isEmpty()) {
            return 0L;
        }
        Object[] ids = agents.stream().map(AgentSummary::id).toArray();
        Long c = jdbc.sql("""
                SELECT count(*) FROM autopilot a
                WHERE a.status = 'active'
                  AND (
                    (a.assignee_type = 'agent' AND a.assignee_id = ANY(:aids::uuid[]))
                    OR (
                      a.assignee_type = 'squad'
                      AND EXISTS (
                        SELECT 1
                        FROM squad s
                        WHERE s.id = a.assignee_id
                          AND s.leader_id = ANY(:aids::uuid[])
                      )
                    )
                  )
                """)
                .param("aids", new SqlArrayValue("uuid", ids))
                .query(Long.class)
                .single();
        return c == null ? 0L : c;
    }

    private void refuseIfManagedByLiveProfile(RuntimeRow rt) {
        if (rt.profileId() == null) {
            return;
        }
        Boolean exists = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM runtime_profile
                    WHERE id = :pid AND workspace_id = :ws
                )
                """)
                .param("pid", rt.profileId())
                .param("ws", rt.workspaceId())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(exists)) {
            throw new DaemonApiException(
                    409,
                    "this runtime is managed by a custom runtime profile; delete or disable the profile instead",
                    "runtime_managed_by_profile");
        }
    }

    private List<ObjectNode> loadActiveAgentNodesByRuntime(UUID runtimeId) {
        return jdbc.sql(LIST_ACTIVE_AGENTS_BY_RUNTIME)
                .param("runtime_id", runtimeId)
                .query((rs, i) -> mapAgentSummaryNode(rs))
                .list();
    }

    private List<ObjectNode> loadActiveAgentNodesForUpdate(UUID runtimeId) {
        return jdbc.sql(LIST_ACTIVE_AGENTS_FOR_UPDATE)
                .param("runtime_id", runtimeId)
                .query((rs, i) -> mapAgentSummaryNode(rs))
                .list();
    }

    private ObjectNode mapAgentSummaryNode(java.sql.ResultSet rs) throws SQLException {
        ObjectNode a = json.createObjectNode();
        a.put("id", rs.getObject("id", UUID.class).toString());
        a.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
        a.put("name", Objects.toString(rs.getString("name"), ""));
        a.put("description", Objects.toString(rs.getString("description"), ""));
        UUID rid = rs.getObject("runtime_id", UUID.class);
        if (rid != null) {
            a.put("runtime_id", rid.toString());
        } else {
            a.putNull("runtime_id");
        }
        UUID oid = rs.getObject("owner_id", UUID.class);
        if (oid != null) {
            a.put("owner_id", oid.toString());
        } else {
            a.putNull("owner_id");
        }
        a.put("status", Objects.toString(rs.getString("status"), "idle"));
        a.put("visibility", Objects.toString(rs.getString("visibility"), "workspace"));
        return a;
    }

    private static Set<UUID> extractNodeUuidSet(List<ObjectNode> nodes) {
        Set<UUID> out = new LinkedHashSet<>();
        for (ObjectNode n : nodes) {
            UUID id = ReadContext.parseId(n.path("id").asText(""));
            if (id != null) {
                out.add(id);
            }
        }
        return out;
    }

    private static Map<String, Object> buildHasActiveAgentsBody(
            String code, String error, List<ObjectNode> activeAgents) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        body.put("code", code);
        body.put("active_agents", activeAgents);
        return body;
    }

    private static Map<String, Object> buildRevocationPlanBody(
            String code,
            String error,
            List<AgentSummary> affectedAgents,
            List<TaskRecord> affectedTasks,
            long autopilotCount) {
        List<Map<String, Object>> agentsList = new ArrayList<>(affectedAgents.size());
        for (AgentSummary a : affectedAgents) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", a.id().toString());
            m.put("name", a.name());
            m.put("owner_id", a.ownerId() == null ? null : a.ownerId().toString());
            m.put("archived", a.archived());
            agentsList.add(m);
        }
        List<String> taskIds = affectedTasks.stream().map(t -> t.id().toString()).toList();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        body.put("code", code);
        body.put("affected_agents", agentsList);
        body.put("active_task_ids", taskIds);
        body.put("active_task_count", taskIds.size());
        body.put("affected_autopilot_count", autopilotCount);
        return body;
    }

    private List<AgentSummary> queryNonOwnerAgents(
            String sql, UUID runtimeId, UUID ownerId, List<UUID> sharedWith) {
        return jdbc.sql(sql)
                .param("runtime_id", runtimeId)
                .param("runtime_owner_id", ownerId, Types.OTHER)
                .param("shared_with", new SqlArrayValue("uuid", sharedWith.toArray()))
                .query((rs, i) -> new AgentSummary(
                        rs.getObject("id", UUID.class),
                        Objects.toString(rs.getString("name"), ""),
                        rs.getObject("owner_id", UUID.class),
                        rs.getTimestamp("archived_at") != null))
                .list();
    }

    private List<TaskRecord> queryNonOwnerTasks(
            String sql, UUID runtimeId, UUID ownerId, List<UUID> sharedWith) {
        return jdbc.sql(sql)
                .param("runtime_id", runtimeId)
                .param("runtime_owner_id", ownerId, Types.OTHER)
                .param("shared_with", new SqlArrayValue("uuid", sharedWith.toArray()))
                .query((rs, i) -> TaskRecord.fromResultSet(rs))
                .list();
    }

    private void validateAndLockSharedMembers(UUID workspaceId, List<UUID> desiredShared) {
        if (desiredShared.isEmpty()) {
            return;
        }
        List<UUID> locked = jdbc.sql(LOCK_SHARE_MEMBERS)
                .param("workspace_id", workspaceId)
                .param("user_ids", new SqlArrayValue("uuid", desiredShared.toArray()))
                .query(UUID.class)
                .list();
        if (locked.size() != desiredShared.size()) {
            throw new DaemonApiException(400, "shared_with contains users who are not members of this workspace");
        }
        // Reject sharing with guest members
        Long guestCount = jdbc.sql("""
                SELECT count(*) FROM member
                WHERE workspace_id = :ws AND user_id = ANY(:uids::uuid[]) AND role = 'guest'
                """)
                .param("ws", workspaceId)
                .param("uids", new SqlArrayValue("uuid", desiredShared.toArray()))
                .query(Long.class)
                .single();
        if (guestCount != null && guestCount > 0) {
            throw new DaemonApiException(400, "runtimes cannot be shared with guest members");
        }
    }

    private static List<UUID> parseSharedWithList(JsonNode node, UUID ownerId) {
        if (node == null || !node.isArray()) {
            throw new DaemonApiException(400, "shared_with must be an array of user UUIDs");
        }
        Set<UUID> dedup = new LinkedHashSet<>();
        for (JsonNode item : node) {
            if (!item.isTextual()) {
                throw new DaemonApiException(400, "invalid user_id in shared_with");
            }
            UUID uid = DaemonAccessService.parseUuidOrBadRequest(item.asText(), "shared_with user_id");
            if (!uid.equals(ownerId)) {
                dedup.add(uid);
            }
        }
        return List.copyOf(dedup);
    }

    private static Set<UUID> parseStrictUuidSet(List<String> raw, String fieldName) {
        if (raw == null || raw.isEmpty()) {
            return Set.of();
        }
        Set<UUID> out = new LinkedHashSet<>();
        for (String item : raw) {
            out.add(DaemonAccessService.parseUuidOrBadRequest(item, fieldName));
        }
        return Set.copyOf(out);
    }

    private static boolean isLockNotAvailable(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof CannotAcquireLockException || cur instanceof PessimisticLockingFailureException) {
                return true;
            }
            if (cur instanceof SQLException sqlEx && "55P03".equals(sqlEx.getSQLState())) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private ZoneId resolveViewingZone(String requested, UUID userId) {
        ZoneId z = parseZone(requested);
        if (z == null && userId != null) {
            try {
                String userTz = jdbc.sql("SELECT timezone FROM \"user\" WHERE id = :id")
                        .param("id", userId)
                        .query(String.class)
                        .optional()
                        .orElse(null);
                z = parseZone(userTz);
            } catch (DataAccessException ignored) {
            }
        }
        return z == null ? ZoneId.of("UTC") : z;
    }

    private static ZoneId parseZone(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String name = raw.strip();
        if ("Local".equals(name)) {
            return ZoneId.systemDefault();
        }
        return AVAILABLE_ZONES.contains(name) ? ZoneId.of(name) : null;
    }

    private static int parsePositiveDays(String raw, int defaultDays) {
        if (raw != null && raw.matches("[+]?[0-9]+")) {
            try {
                int v = Integer.parseInt(raw);
                if (v > 0 && v <= 371) {
                    return v;
                }
            } catch (NumberFormatException ignored) {
            }
        }
        return defaultDays;
    }

    // Qoder Helpers

    private ObjectNode emptyQoderView(boolean available) {
        ObjectNode view = json.createObjectNode();
        view.put("configured", false);
        view.put("available", available);
        view.put("name", "");
        view.put("base_url", "");
        view.put("environment_id", "");
        view.put("has_token", false);
        view.putArray("repositories");
        view.put("enabled", false);
        view.put("status", "");
        view.put("last_error", "");
        view.put("max_concurrency", 0);
        view.put("run_timeout_minutes", 0);
        view.put("active_runs", 0);
        view.put("queued_runs", 0);
        return view;
    }

    private QoderStoredSettings decryptQoderSettings(String encrypted) {
        try {
            String raw = secretBox.openVcsBase64(encrypted);
            return json.readValue(raw, QoderStoredSettings.class).withDefaults();
        } catch (Exception e) {
            throw new DaemonApiException(500, "cannot read Qoder Cloud Agents configuration");
        }
    }

    private QoderStoredSettings readOptionalQoderSettings(UUID workspaceId) {
        if (!secretBox.isVcsConfigured()) {
            return null;
        }
        String enc = jdbc.sql("""
                SELECT config_encrypted FROM cloud_agent_connection
                WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                """)
                .param("ws", workspaceId)
                .query(String.class)
                .optional()
                .orElse(null);
        return enc == null ? null : decryptQoderSettings(enc);
    }

    private QoderStoredSettings parseAndValidateQoderInput(UUID workspaceId, byte[] rawBody) {
        if (!secretBox.isVcsConfigured()) {
            throw new DaemonApiException(503, "Qoder Cloud Agents requires MULTICA_VCS_SECRET_KEY on the server");
        }
        if (rawBody == null || rawBody.length == 0 || rawBody.length > 64 * 1024) {
            throw new DaemonApiException(400, "invalid Qoder Cloud Agents configuration");
        }
        QoderInputPayload req;
        try {
            req = strictJsonReader.forType(QoderInputPayload.class).readValue(rawBody);
        } catch (Exception e) {
            throw new DaemonApiException(400, "invalid Qoder Cloud Agents configuration");
        }

        QoderStoredSettings existing = readOptionalQoderSettings(workspaceId);
        String name = req.name() == null ? "" : req.name().strip();
        String baseUrl = trimTrailingSlashes(req.base_url() == null ? "" : req.base_url().strip());
        String envId = req.environment_id() == null ? "" : req.environment_id().strip();
        if (name.isEmpty() || envId.isEmpty() || !isAllowedQoderUrl(baseUrl)) {
            throw new DaemonApiException(400, "name, environment and official API URL are required");
        }

        int maxConc = (req.max_concurrency() != null && req.max_concurrency() != 0)
                ? req.max_concurrency()
                : (existing != null && existing.max_concurrency() != 0 ? existing.max_concurrency() : QODER_DEFAULT_CONCURRENCY);
        int timeoutMins = (req.run_timeout_minutes() != null && req.run_timeout_minutes() != 0)
                ? req.run_timeout_minutes()
                : (existing != null && existing.run_timeout_minutes() != 0 ? existing.run_timeout_minutes() : QODER_DEFAULT_TIMEOUT_MINS);

        if (maxConc < 1 || maxConc > QODER_MAX_CONCURRENCY_LIMIT) {
            throw new DaemonApiException(400, "concurrency must be between 1 and " + QODER_MAX_CONCURRENCY_LIMIT);
        }
        if (timeoutMins < 5 || timeoutMins > QODER_MAX_TIMEOUT_MINS) {
            throw new DaemonApiException(400, "run timeout must be between 5 and " + QODER_MAX_TIMEOUT_MINS + " minutes");
        }

        String qoderToken = (req.qoder_token() != null && !req.qoder_token().isEmpty())
                ? req.qoder_token().strip()
                : (existing == null ? "" : existing.qoder_token());
        if (qoderToken.isEmpty() || containsWhitespace(qoderToken)) {
            throw new DaemonApiException(400, "Qoder PAT is required");
        }

        Map<String, String> existingGh = existing == null ? Map.of() : existing.github_tokens();
        Map<String, String> nextGh = existingGh;
        if (req.github_tokens() != null) {
            Map<String, String> built = new LinkedHashMap<>();
            for (var entry : req.github_tokens().entrySet()) {
                String repoKey = normalizeQoderRepoKey(entry.getKey());
                if (repoKey == null) {
                    throw new DaemonApiException(400, "invalid GitHub repository URL");
                }
                if (built.containsKey(repoKey)) {
                    throw new DaemonApiException(400, "duplicate repository binding");
                }
                String tok = entry.getValue() == null || entry.getValue().isEmpty()
                        ? existingGh.getOrDefault(repoKey, "")
                        : entry.getValue();
                String trimmedTok = tok == null ? "" : tok.strip();
                if (trimmedTok.isEmpty() || containsWhitespace(trimmedTok)) {
                    throw new DaemonApiException(400, "GitHub token is required for each repository");
                }
                built.put(repoKey, trimmedTok);
            }
            nextGh = Map.copyOf(built);
        }

        return new QoderStoredSettings(
                name,
                baseUrl,
                envId,
                qoderToken,
                nextGh,
                existing == null ? "" : existing.multica_token(),
                maxConc,
                timeoutMins);
    }

    private boolean isAllowedQoderUrl(String base) {
        return OFFICIAL_QODER_URLS.contains(base) || extraAllowedQoderUrls.contains(base);
    }

    private String normalizeQoderBaseUrl(String raw) {
        String trimmed = trimTrailingSlashes(raw == null ? "" : raw.strip());
        if (trimmed.isEmpty()) {
            return QODER_DEFAULT_URL;
        }
        return isAllowedQoderUrl(trimmed) ? trimmed : null;
    }

    private static String normalizeQoderRepoKey(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.strip();
        Matcher m1 = GITHUB_REPO_HTTPS.matcher(trimmed);
        if (m1.matches()) {
            return ("github.com/" + m1.group(1) + "/" + m1.group(2)).toLowerCase(Locale.ROOT);
        }
        Matcher m2 = GITHUB_REPO_KEY.matcher(trimmed);
        if (m2.matches()) {
            return ("github.com/" + m2.group(1) + "/" + m2.group(2)).toLowerCase(Locale.ROOT);
        }
        return null;
    }

    private void lockQoderWorkspaceAdvisory(UUID workspaceId) {
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:ws, 19))")
                .param("ws", workspaceId.toString())
                .query((rs, i) -> true)
                .single();
    }

    private void checkQoderNotBusy(UUID workspaceId) {
        Boolean busy = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM cloud_agent_connection
                    WHERE provider = 'qoder_cloud' AND workspace_id = :ws AND busy_until > now()
                )
                """)
                .param("ws", workspaceId)
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(busy)) {
            throw new DaemonApiException(409, "Qoder Cloud Agents is synchronizing; retry shortly");
        }
    }

    private void checkQoderJournalDrained(UUID workspaceId) {
        String journal = jdbc.sql("""
                SELECT journal_encrypted FROM cloud_agent_connection
                WHERE provider = 'qoder_cloud' AND workspace_id = :ws
                """)
                .param("ws", workspaceId)
                .query(String.class)
                .optional()
                .orElse("");
        if (journal == null || journal.isEmpty()) {
            return;
        }
        try {
            String raw = secretBox.openVcsBase64(journal);
            JsonNode state = json.readTree(raw);
            if (state != null && state.isObject()) {
                boolean hasCleanup = state.path("cleanup").isArray() && !state.path("cleanup").isEmpty();
                boolean hasRuns = state.path("runs").isArray() && !state.path("runs").isEmpty();
                boolean hasRun = state.has("run") && !state.get("run").isNull();
                if (hasCleanup || hasRuns || hasRun) {
                    throw new DaemonApiException(
                            409, "wait for Qoder Cloud Agents execution cleanup before changing configuration");
                }
            }
        } catch (DaemonApiException e) {
            throw e;
        } catch (Exception e) {
            throw new DaemonApiException(500, "cannot read execution state");
        }
    }

    private void checkNoActiveQoderTasks(UUID workspaceId, String message) {
        Boolean active = jdbc.sql("""
                SELECT EXISTS(
                    SELECT 1 FROM agent_task_queue t
                    JOIN agent_runtime rt ON rt.id = t.runtime_id
                    WHERE rt.workspace_id = :ws
                      AND rt.provider = 'qoder_cloud'
                      AND t.status IN ('running', 'dispatched')
                )
                """)
                .param("ws", workspaceId)
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(active)) {
            throw new DaemonApiException(409, message);
        }
    }

    private List<UUID> checkQoderDisconnectPlanInTx(UUID workspaceId, Set<UUID> expectedIds) {
        List<UUID> runtimeIds = jdbc.sql("""
                SELECT id FROM agent_runtime
                WHERE workspace_id = :ws AND provider = 'qoder_cloud'
                ORDER BY id FOR UPDATE
                """)
                .param("ws", workspaceId)
                .query(UUID.class)
                .list();
        checkNoActiveQoderTasks(workspaceId, "wait for or cancel active Qoder Cloud Agents tasks before disconnecting");
        List<ObjectNode> activeAgents = new ArrayList<>();
        for (UUID rtId : runtimeIds) {
            activeAgents.addAll(loadActiveAgentNodesForUpdate(rtId));
        }
        Set<UUID> actualIds = extractNodeUuidSet(activeAgents);
        if (!actualIds.equals(expectedIds)) {
            throw new DaemonApiException(409, buildHasActiveAgentsBody(
                    "runtime_delete_plan_changed",
                    "the agents on Qoder changed; please review and confirm again.",
                    activeAgents));
        }
        return runtimeIds;
    }

    private List<Map<String, String>> fetchQoderCatalog(String baseUrl, String token, String kind) {
        List<Map<String, String>> items = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        String cursor = "";
        String expectedPrefix = "agents".equals(kind) ? "agent_" : "env_";

        for (int page = 0; page < 10; page++) {
            String url = baseUrl + "/" + kind + "?limit=100"
                    + (cursor.isEmpty() ? "" : "&after_id=" + URLEncoder.encode(cursor, StandardCharsets.UTF_8));
            HttpResponse<byte[]> res;
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                        .timeout(Duration.ofSeconds(15))
                        .header("Authorization", "Bearer " + token)
                        .GET()
                        .build();
                res = qoderHttpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
            } catch (Exception e) {
                throw new DaemonApiException(502, "Qoder Cloud Agents connection failed");
            }
            if (res.statusCode() != 200) {
                throw new DaemonApiException(502, "Qoder Cloud Agents catalog returned HTTP " + res.statusCode());
            }
            if (res.body() == null || res.body().length > 2 * 1024 * 1024) {
                throw new DaemonApiException(502, "invalid Qoder Cloud Agents catalog response");
            }
            JsonNode root;
            try {
                root = json.readTree(res.body());
            } catch (Exception e) {
                throw new DaemonApiException(502, "invalid Qoder Cloud Agents catalog response");
            }
            if (root == null || !root.has("data") || !root.get("data").isArray()) {
                throw new DaemonApiException(502, "invalid Qoder Cloud Agents catalog response");
            }
            JsonNode data = root.get("data");
            for (JsonNode item : data) {
                String id = item.path("id").asText("");
                if (!id.startsWith(expectedPrefix)) {
                    throw new DaemonApiException(502, "invalid Qoder Cloud Agents catalog identity");
                }
                if ((item.has("archived_at") && !item.get("archived_at").isNull()) || !seen.add(id)) {
                    continue;
                }
                String name = item.path("name").asText("").strip();
                Map<String, String> entry = new LinkedHashMap<>(2);
                entry.put("id", id);
                entry.put("name", name.isEmpty() ? id : name);
                items.add(entry);
            }
            if (!root.path("has_more").asBoolean(false)) {
                return items;
            }
            String lastId = root.path("last_id").asText("");
            if (lastId.isEmpty() || lastId.equals(cursor) || data.isEmpty()) {
                throw new DaemonApiException(502, "invalid Qoder Cloud Agents pagination");
            }
            cursor = lastId;
        }
        throw new DaemonApiException(502, "Qoder Cloud Agents catalog exceeds pagination limit");
    }

    private boolean allowQoderCatalogRate(UUID workspaceId) {
        long nowWindow = Instant.now().getEpochSecond() / 60L;
        RateBucket updated = qoderRateBuckets.compute(workspaceId, (k, cur) -> {
            if (cur == null || cur.windowStartEpochSec() != nowWindow) {
                return new RateBucket(nowWindow, 1);
            }
            return new RateBucket(nowWindow, cur.count() + 1);
        });
        return updated.count() <= 30;
    }

    private static String trimTrailingSlashes(String s) {
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == '/') {
            end--;
        }
        return s.substring(0, end);
    }

    private static boolean containsWhitespace(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (Character.isWhitespace(s.charAt(i))) {
                return true;
            }
        }
        return false;
    }
}
