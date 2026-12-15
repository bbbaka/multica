package ai.multica.server.daemon;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import ai.multica.server.daemon.DaemonAccessService.DaemonPrincipal;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.DaemonModels.HeartbeatResponse;
import ai.multica.server.daemon.DaemonModels.PendingIdHint;
import ai.multica.server.daemon.DaemonModels.PendingSkillImportHint;
import ai.multica.server.daemon.DaemonModels.PendingUpdateHint;
import ai.multica.server.daemon.DaemonModels.RuntimeLease;
import ai.multica.server.daemon.DaemonModels.RuntimeProfileRow;
import ai.multica.server.daemon.DaemonModels.RuntimeRow;
import ai.multica.server.daemon.RuntimeRedisStores.LocalSkillImportEnvelope;
import ai.multica.server.daemon.RuntimeRedisStores.LocalSkillImportView;
import ai.multica.server.daemon.RuntimeRedisStores.SkillImportConflictView;
import ai.multica.server.daemon.RuntimeRedisStores.UpdateView;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PostConstruct;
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
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements daemon registration, heartbeats (HTTP &amp; WebSocket), deregistration, workspace
 * reconciliation (with weak ETag {@code 304}), GC-check routes, GitHub repo-token fallback,
 * and daemon result callbacks for local skills, skill imports, model discovery, and CLI updates.
 */
@Service
public class DaemonLifecycleAndWorkspaceService {
    public static final int GC_BATCH_MAX_IDS = 500;
    public static final Duration HEARTBEAT_DB_FLUSH_INTERVAL = Duration.ofSeconds(60);

    private static final Pattern GITHUB_HTTPS_URL =
            Pattern.compile("(?i)^https?://github\\.com/([^/\\s]+)/([^/\\s]+?)(?:\\.git)?/?$");
    private static final Pattern GITHUB_SSH_URL =
            Pattern.compile("(?i)^(?:ssh://)?git@github\\.com[:/]([^/\\s]+)/([^/\\s]+?)(?:\\.git)?/?$");

    private static final SqlcQueries RUNTIME_SQL = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries PROFILE_SQL = SqlcQueries.load("runtime_profile.sql");
    private static final SqlcQueries WORKSPACE_SQL = SqlcQueries.load("workspace.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");

    private static final String LIST_RUNTIME_OWNERS_BY_DAEMON =
            RUNTIME_SQL.statement("ListRuntimeOwnersByDaemon");
    private static final String UPSERT_RUNTIME = RUNTIME_SQL.statement("UpsertAgentRuntime");
    private static final String UPSERT_RUNTIME_WITH_PROFILE =
            RUNTIME_SQL.statement("UpsertAgentRuntimeWithProfile");
    private static final String LIST_DAEMON_CUSTOM_NAMES =
            RUNTIME_SQL.statement("ListDaemonCustomNames");
    private static final String UPDATE_RUNTIME_CUSTOM_NAME =
            RUNTIME_SQL.statement("UpdateAgentRuntimeCustomName");
    private static final String FIND_LEGACY_RUNTIMES =
            RUNTIME_SQL.statement("FindLegacyRuntimesByDaemonID");
    private static final String LOCK_WS_FOR_MERGE =
            RUNTIME_SQL.statement("LockWorkspaceForRuntimeMerge");
    private static final String LOCK_RUNTIMES_FOR_MERGE =
            RUNTIME_SQL.statement("LockRuntimesForMerge");
    private static final String REASSIGN_AGENTS =
            RUNTIME_SQL.statement("ReassignAgentsToRuntime");
    private static final String REASSIGN_TASKS =
            RUNTIME_SQL.statement("ReassignTasksToRuntime");
    private static final String DELETE_RUNTIME =
            RUNTIME_SQL.statement("DeleteAgentRuntime", "id");
    private static final String RECORD_LEGACY_DAEMON_ID =
            RUNTIME_SQL.statement("RecordRuntimeLegacyDaemonID", "id", "legacy_daemon_id");
    private static final String SET_RUNTIME_OFFLINE =
            RUNTIME_SQL.statement("SetAgentRuntimeOffline", "id");
    private static final String SET_RUNTIME_OFFLINE_REASON =
            RUNTIME_SQL.statement("SetAgentRuntimeOfflineWithReason", "id");

    private static final String LOCK_PROFILE_FOR_REG =
            PROFILE_SQL.statement("LockRuntimeProfileForRegistration", "id", "workspace_id");
    private static final String GET_PROFILE_FOR_WS =
            PROFILE_SQL.statement("GetRuntimeProfileForWorkspace", "id", "workspace_id");
    private static final String LIST_ENABLED_PROFILES_FOR_DAEMON =
            PROFILE_SQL.statement("ListEnabledRuntimeProfilesForDaemon");
    private static final String LIST_ENABLED_PROFILES_FOR_OWNER =
            PROFILE_SQL.statement("ListEnabledRuntimeProfilesForOwner");
    private static final String PROFILE_HAS_DAEMON_INSTANCE =
            PROFILE_SQL.statement("RuntimeProfileHasDaemonInstance");

    private static final String LIST_DAEMON_WORKSPACES =
            WORKSPACE_SQL.statement("ListDaemonWorkspaces", "user_id");
    private static final String GET_DAEMON_WORKSPACE =
            WORKSPACE_SQL.statement("GetDaemonWorkspace", "id");
    private static final String GET_WORKSPACE = WORKSPACE_SQL.statement("GetWorkspace", "id");

    private static final String LIST_TASK_GC_STATUSES =
            AGENT_SQL.statement("ListTaskGCStatuses");

    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;
    private final TransactionTemplate requiresNewTx;
    private final ApplicationEventPublisher events;
    private final DaemonAccessService access;
    private final RuntimeRedisStores stores;
    private final RuntimeHeartbeats heartbeats;
    private final DaemonWebSocketHub wsHub;
    private final ObjectMapper json;
    private final String extraGitCaCerts;

    public DaemonLifecycleAndWorkspaceService(
            JdbcClient jdbc, DatabaseReads databaseReads,
            PlatformTransactionManager txManager,
            ApplicationEventPublisher events,
            DaemonAccessService access,
            RuntimeRedisStores stores,
            RuntimeHeartbeats heartbeats,
            DaemonWebSocketHub wsHub,
            ObjectMapper json,
            Environment env) {
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
        TransactionTemplate tx = new TransactionTemplate(txManager);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewTx = tx;
        this.events = events;
        this.access = access;
        this.stores = stores;
        this.heartbeats = heartbeats;
        this.wsHub = wsHub;
        this.json = json;
        this.extraGitCaCerts = env == null ? "" : env.getProperty("MULTICA_GIT_EXTRA_CA_CERTS", "");
    }

    @PostConstruct
    void wireWebSocketHub() {
        wsHub.registerHeartbeatProcessor(this::processWsHeartbeat);
    }

    // =========================================================================
    // 1. Register, Heartbeat, Deregister (Routes #1, #2, #3)
    // =========================================================================

    public record RegisterRuntimeEntry(
            String name,
            String runtime_mode,
            String type,
            String version,
            String status,
            String profile_id) {}

    public record FailedProfileEntry(
            String profile_id,
            String command_name,
            String reason) {}

    public record DaemonRegisterRequest(
            String workspace_id,
            String daemon_id,
            List<String> legacy_daemon_ids,
            String device_name,
            String cli_version,
            String launched_by,
            List<RegisterRuntimeEntry> runtimes,
            List<FailedProfileEntry> failed_profiles) {}

    public ObjectNode registerDaemon(DaemonPrincipal principal, DaemonRegisterRequest req) {
        if (req == null
                || req.workspace_id() == null || req.workspace_id().isBlank()
                || req.daemon_id() == null || req.daemon_id().isBlank()) {
            throw new DaemonApiException(400, "workspace_id and daemon_id are required");
        }
        UUID workspaceId = DaemonAccessService.parseUuidOrBadRequest(req.workspace_id(), "workspace_id");
        String daemonId = req.daemon_id().strip();
        access.requireDaemonWorkspaceAccess(principal, workspaceId);

        if (principal.isDaemonToken()) {
            if (!daemonId.equals(principal.daemonId())) {
                throw new DaemonApiException(403, "daemon_id does not match token");
            }
        } else {
            // MUL-8154 pre-check: refuse if any runtime on (workspace_id, daemon_id) belongs to someone else.
            List<UUID> existingOwners = jdbc.sql(LIST_RUNTIME_OWNERS_BY_DAEMON)
                    .param("workspace_id", workspaceId)
                    .param("daemon_id", daemonId)
                    .query((rs, i) -> rs.getObject("owner_id", UUID.class))
                    .list();
            for (UUID owner : existingOwners) {
                if (owner == null || !owner.equals(principal.userId())) {
                    throw new DaemonApiException(409, "daemon_id belongs to another workspace member");
                }
            }
        }

        UUID ownerId = principal.isDaemonToken() ? principal.daemonOwnerId() : principal.userId();
        UUID requiredOwnerId = principal.isDaemonToken() ? null : principal.userId();

        List<RegisterRuntimeEntry> entries = req.runtimes() == null ? List.of() : req.runtimes();
        for (RegisterRuntimeEntry entry : entries) {
            if (entry == null || entry.type() == null || !DaemonRuntimeCatalog.isSupportedRegisterProvider(entry.type())) {
                throw new DaemonApiException(400, "unsupported runtime type: " + (entry == null ? "" : entry.type()));
            }
            if (entry.profile_id() != null && !entry.profile_id().isBlank()) {
                DaemonAccessService.parseUuidOrBadRequest(entry.profile_id(), "profile_id");
            }
        }

        String deviceInfo = req.device_name() == null ? "" : DaemonRuntimeCatalog.sanitizePgText(req.device_name().strip());
        List<RuntimeRow> registered = new ArrayList<>();

        for (RegisterRuntimeEntry entry : entries) {
            String provider = entry.type().strip();
            String name = entry.name() == null || entry.name().isBlank()
                    ? provider : DaemonRuntimeCatalog.sanitizePgText(entry.name().strip());
            String mode = "cloud".equals(entry.runtime_mode()) ? "cloud" : "local";
            String status = "offline".equals(entry.status()) ? "offline" : "online";

            ObjectNode meta = json.createObjectNode();
            if (entry.version() != null && !entry.version().isBlank()) {
                meta.put("version", entry.version().strip());
            }
            if (req.cli_version() != null && !req.cli_version().isBlank()) {
                meta.put("cli_version", req.cli_version().strip());
            }
            if (req.launched_by() != null && !req.launched_by().isBlank()) {
                meta.put("launched_by", req.launched_by().strip());
            }
            String metaJson = meta.toString();

            record UpsertedRuntime(RuntimeRow row, boolean inserted) {}
            UpsertedRuntime upsertOutcome;
            if (entry.profile_id() == null || entry.profile_id().isBlank()) {
                try {
                    upsertOutcome = jdbc.sql(UPSERT_RUNTIME)
                            .param("workspace_id", workspaceId)
                            .param("daemon_id", daemonId)
                            .param("name", name)
                            .param("runtime_mode", mode)
                            .param("provider", provider)
                            .param("status", status)
                            .param("device_info", deviceInfo)
                            .param("metadata", metaJson, Types.OTHER)
                            .param("owner_id", ownerId, Types.OTHER)
                            .param("required_owner_id", requiredOwnerId, Types.OTHER)
                            .query((rs, i) -> new UpsertedRuntime(RuntimeRow.fromResultSet(rs), rs.getBoolean("inserted")))
                            .optional()
                            .orElse(null);
                } catch (DataAccessException e) {
                    BusinessEvent.RUNTIME_FAILED.record(events, "local", provider, "registration_failed", "true");
                    throw e;
                }
                if (upsertOutcome == null) {
                    throw new DaemonApiException(409, "daemon_id belongs to another workspace member");
                }
            } else {
                UUID profileId = UUID.fromString(entry.profile_id().strip());
                try {
                    upsertOutcome = requiresNewTx.execute(tx -> {
                        RuntimeProfileRow profile = jdbc.sql(LOCK_PROFILE_FOR_REG)
                                .param("id", profileId)
                                .param("workspace_id", workspaceId)
                                .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                                .optional()
                                .orElse(null);
                        if (profile == null || !profile.enabled()) {
                            return null;
                        }
                        if (!profileAllowsDaemon(workspaceId, profile, daemonId)) {
                            return null;
                        }
                        UpsertedRuntime row = jdbc.sql(UPSERT_RUNTIME_WITH_PROFILE)
                                .param("workspace_id", workspaceId)
                                .param("daemon_id", daemonId)
                                .param("name", name)
                                .param("runtime_mode", mode)
                                .param("provider", provider)
                                .param("status", status)
                                .param("device_info", deviceInfo)
                                .param("metadata", metaJson, Types.OTHER)
                                .param("owner_id", ownerId, Types.OTHER)
                                .param("profile_id", profileId)
                                .param("required_owner_id", requiredOwnerId, Types.OTHER)
                                .query((rs, i) -> new UpsertedRuntime(RuntimeRow.fromResultSet(rs), rs.getBoolean("inserted")))
                                .optional()
                                .orElse(null);
                        if (row == null) {
                            throw new DaemonApiException(409, "daemon_id belongs to another workspace member");
                        }
                        return row;
                    });
                } catch (DataAccessException e) {
                    BusinessEvent.RUNTIME_FAILED.record(events, "local", provider, "registration_failed", "true");
                    throw e;
                }
                if (upsertOutcome == null) {
                    continue;
                }
            }

            RuntimeRow upserted = upsertOutcome.row();
            boolean inserted = upsertOutcome.inserted();

            // Inherit shared machine custom_name if not yet named
            if (upserted.customName() == null || upserted.customName().isEmpty()) {
                upserted = maybeInheritMachineCustomName(upserted);
            }

            if (inserted) {
                BusinessEvent.RUNTIME_REGISTERED.record(events, "local", upserted.provider());
                if ("online".equals(upserted.status())) {
                    BusinessEvent.RUNTIME_READY.record(events, "local", upserted.provider());
                }
            }

            // Merge legacy daemon IDs if supplied (built-in runtimes)
            if (upserted.profileId() == null && req.legacy_daemon_ids() != null) {
                for (String legacyId : req.legacy_daemon_ids()) {
                    if (legacyId != null && !legacyId.isBlank() && !legacyId.strip().equalsIgnoreCase(daemonId)) {
                        mergeLegacyDaemonRuntimes(workspaceId, upserted, legacyId.strip(), ownerId);
                    }
                }
            }

            if ("online".equals(upserted.status())) {
                stores.recordHeartbeat(upserted.id());
            }
            registered.add(upserted);
        }

        // Record failed custom profiles
        if (req.failed_profiles() != null) {
            for (FailedProfileEntry fp : req.failed_profiles()) {
                if (fp == null || fp.profile_id() == null || fp.profile_id().isBlank()) {
                    continue;
                }
                UUID fpId = ReadContext.parseId(fp.profile_id().strip());
                if (fpId == null) {
                    continue;
                }
                recordFailedProfile(workspaceId, daemonId, fpId, fp.command_name(), fp.reason());
            }
        }

        ObjectNode out = json.createObjectNode();
        ArrayNode rtArray = out.putArray("runtimes");
        List<Map<String, Object>> eventRuntimes = new ArrayList<>(registered.size());
        for (RuntimeRow rt : registered) {
            ObjectNode rtJson = rt.toResponse(json);
            rtArray.add(rtJson);
            eventRuntimes.add(json.convertValue(rtJson, Map.class));
        }

        WorkspaceEvent.publish(events, new WorkspaceEvent(
                "daemon:register",
                workspaceId,
                ownerId != null ? "member" : "system",
                ownerId,
                Map.of("runtimes", eventRuntimes),
                null));
        return out;
    }

    private boolean profileAllowsDaemon(UUID workspaceId, RuntimeProfileRow profile, String daemonId) {
        if (profile.daemonId() != null && !profile.daemonId().isEmpty()) {
            return profile.daemonId().equals(daemonId);
        }
        Boolean hasInstance = jdbc.sql(PROFILE_HAS_DAEMON_INSTANCE)
                .param("workspace_id", workspaceId)
                .param("profile_id", profile.id())
                .param("daemon_id", daemonId)
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(hasInstance);
    }

    private RuntimeRow maybeInheritMachineCustomName(RuntimeRow rt) {
        List<String> names = jdbc.sql(LIST_DAEMON_CUSTOM_NAMES)
                .param("workspace_id", rt.workspaceId())
                .param("daemon_id", rt.daemonId())
                .param("exclude_id", rt.id())
                .query((rs, i) -> rs.getString("custom_name"))
                .list();
        if (names.isEmpty()) {
            return rt;
        }
        String shared = null;
        for (String n : names) {
            if (n == null || n.isBlank()) {
                return rt;
            }
            if (shared == null) {
                shared = n;
            } else if (!shared.equals(n)) {
                return rt;
            }
        }
        if (shared == null) {
            return rt;
        }
        return jdbc.sql(UPDATE_RUNTIME_CUSTOM_NAME)
                .param("id", rt.id())
                .param("custom_name", shared)
                .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                .optional()
                .orElse(rt);
    }

    private void mergeLegacyDaemonRuntimes(
            UUID workspaceId, RuntimeRow target, String legacyDaemonId, UUID callerOwnerId) {
        List<RuntimeRow> legacyRows = jdbc.sql(FIND_LEGACY_RUNTIMES)
                .param("workspace_id", workspaceId)
                .param("provider", target.provider())
                .param("daemon_id", legacyDaemonId)
                .query((rs, i) -> RuntimeRow.fromResultSet(rs))
                .list();
        for (RuntimeRow oldRt : legacyRows) {
            if (oldRt.id().equals(target.id())) {
                continue;
            }
            if (callerOwnerId != null && oldRt.ownerId() != null && !callerOwnerId.equals(oldRt.ownerId())) {
                continue;
            }
            try {
                requiresNewTx.executeWithoutResult(tx -> {
                    Object[] pair = new Object[]{oldRt.id(), target.id()};
                    jdbc.sql(LOCK_WS_FOR_MERGE)
                            .param("runtime_ids", new SqlArrayValue("uuid", pair))
                            .query((rs, i) -> 1)
                            .list();
                    List<UUID> locked = jdbc.sql(LOCK_RUNTIMES_FOR_MERGE)
                            .param("runtime_ids", new SqlArrayValue("uuid", pair))
                            .query((rs, i) -> rs.getObject("id", UUID.class))
                            .list();
                    if (locked.size() != 2) {
                        return;
                    }
                    jdbc.sql(REASSIGN_AGENTS)
                            .param("new_runtime_id", target.id())
                            .param("old_runtime_id", oldRt.id())
                            .update();
                    Boolean fenceOk = jdbc.sql(REASSIGN_TASKS)
                            .param("new_runtime_id", target.id())
                            .param("old_runtime_id", oldRt.id())
                            .query((rs, i) -> rs.getBoolean("fence_ok"))
                            .single();
                    if (!Boolean.TRUE.equals(fenceOk)) {
                        tx.setRollbackOnly();
                        return;
                    }
                    jdbc.sql(DELETE_RUNTIME).param("id", oldRt.id()).update();
                    jdbc.sql(RECORD_LEGACY_DAEMON_ID)
                            .param("id", target.id())
                            .param("legacy_daemon_id", oldRt.daemonId())
                            .update();
                });
            } catch (RuntimeException ignored) {
            }
        }
    }

    private void recordFailedProfile(
            UUID workspaceId, String daemonId, UUID profileId, String commandName, String reason) {
        UUID existingRtId = jdbc.sql("""
                SELECT id FROM agent_runtime
                WHERE workspace_id = :ws AND daemon_id = :did AND profile_id = :pid
                """)
                .param("ws", workspaceId)
                .param("did", daemonId)
                .param("pid", profileId)
                .query(UUID.class)
                .optional()
                .orElse(null);
        if (existingRtId == null) {
            return;
        }
        ObjectNode reasonObj = json.createObjectNode();
        if (commandName != null && !commandName.isBlank()) {
            reasonObj.put("command_name", commandName.strip());
        }
        reasonObj.put("reason", Objects.toString(reason, "failed to launch custom runtime profile"));
        jdbc.sql(SET_RUNTIME_OFFLINE_REASON)
                .param("id", existingRtId)
                .param("offline_reason", reasonObj.toString(), Types.OTHER)
                .update();
    }

    public record HeartbeatRequest(
            String runtime_id,
            boolean supports_batch_import,
            boolean supports_queued_update) {}

    public HeartbeatResponse heartbeatDaemon(DaemonPrincipal principal, HeartbeatRequest req) {
        if (req == null || req.runtime_id() == null || req.runtime_id().isBlank()) {
            throw new DaemonApiException(400, "runtime_id is required");
        }
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, req.runtime_id());
        return executeHeartbeat(
                rt.id(),
                rt.workspaceId(),
                rt.status(),
                rt.lastSeenAt(),
                req.supports_batch_import(),
                req.supports_queued_update(),
                null);
    }

    HeartbeatResponse processWsHeartbeat(
            UUID runtimeId,
            RuntimeLease lease,
            boolean supportsBatchImport,
            boolean supportsQueuedUpdate,
            Consumer<Instant> scheduled) {
        return executeHeartbeat(runtimeId, lease.workspaceId(), lease.status(), lease.lastSeenAt(),
                supportsBatchImport, supportsQueuedUpdate, scheduled);
    }

    private HeartbeatResponse executeHeartbeat(
            UUID runtimeId,
            UUID workspaceId,
            String currentStatus,
            Instant lastSeenAt,
            boolean supportsBatchImport,
            boolean supportsQueuedUpdate,
            Consumer<Instant> scheduled) {
        boolean wsFrame = scheduled != null;
        boolean shared = stores.recordHeartbeat(runtimeId);
        Instant now = Instant.now();
        boolean online = "online".equals(currentStatus) && lastSeenAt != null;
        if (!shared || !online || Duration.between(lastSeenAt, now).compareTo(HEARTBEAT_DB_FLUSH_INTERVAL) >= 0) {
            if (!heartbeats.record(runtimeId, workspaceId, online)) {
                if (!wsFrame) throw new DaemonApiException(404, "runtime not found");
                return new HeartbeatResponse(runtimeId.toString(), "runtime_gone",
                        DaemonWebSocketHub.SERVER_CAPABILITIES, Boolean.TRUE, null, null, null, null, null);
            }
            if (wsFrame) scheduled.accept(now);
        }

        PendingUpdateHint pendingUpdate = stores.popPendingUpdate(runtimeId, supportsQueuedUpdate);
        PendingIdHint pendingModels = stores.popPendingModelList(runtimeId);
        PendingIdHint pendingSkills = stores.popPendingLocalSkillList(runtimeId);
        List<PendingSkillImportHint> imports = stores.popPendingLocalSkillImports(
                runtimeId, supportsBatchImport ? RuntimeRedisStores.MAX_LOCAL_SKILL_IMPORT_BATCH : 1);
        PendingSkillImportHint firstImport = imports.isEmpty() ? null : imports.getFirst();
        List<PendingSkillImportHint> batchImports = (supportsBatchImport && !imports.isEmpty()) ? imports : null;

        return new HeartbeatResponse(
                wsFrame ? runtimeId.toString() : null,
                "ok",
                wsFrame ? DaemonWebSocketHub.SERVER_CAPABILITIES : null,
                wsFrame ? Boolean.FALSE : null,
                pendingUpdate,
                pendingModels,
                pendingSkills,
                firstImport,
                batchImports);
    }

    public record DeregisterRequest(List<String> runtime_ids, Map<String, JsonNode> offline_reasons) {}

    public Map<String, String> deregisterDaemon(DaemonPrincipal principal, DeregisterRequest req) {
        if (req == null || req.runtime_ids() == null || req.runtime_ids().isEmpty()) {
            throw new DaemonApiException(400, "runtime_ids is required");
        }
        Map<UUID, String> ids = new LinkedHashMap<>();
        for (String id : req.runtime_ids()) {
            ids.put(DaemonAccessService.parseUuidOrBadRequest(id, "runtime_ids"), id);
        }
        List<RuntimeRow> runtimes = jdbc.sql(RUNTIME_SQL.statement("GetAgentRuntimes"))
                .param("ids", new SqlArrayValue("uuid", ids.keySet().toArray()))
                .query((rs, i) -> RuntimeRow.fromResultSet(rs)).list();
        Set<UUID> affected = new LinkedHashSet<>();
        for (RuntimeRow rt : runtimes) {
            if (!access.verifyDaemonRuntimeAuthorized(principal, rt.workspaceId(), rt.daemonId(), rt.ownerId())) continue;
            JsonNode reason = req.offline_reasons() == null ? null : req.offline_reasons().get(ids.get(rt.id()));
            try {
                if (reason == null) {
                    jdbc.sql(SET_RUNTIME_OFFLINE).param("id", rt.id()).update();
                } else {
                    jdbc.sql(SET_RUNTIME_OFFLINE_REASON).param("id", rt.id())
                            .param("offline_reason", reason.toString(), Types.OTHER).update();
                }
                stores.forgetLiveness(rt.id());
                BusinessEvent.RUNTIME_OFFLINE.record(events, "local", rt.provider());
                affected.add(rt.workspaceId());
            } catch (DataAccessException error) {
                org.slf4j.LoggerFactory.getLogger(DaemonLifecycleAndWorkspaceService.class)
                        .warn("Runtime deregistration failed for {} ({})", rt.id(), error.getClass().getSimpleName());
            }
        }
        for (UUID workspace : affected) {
            WorkspaceEvent.publish(events, new WorkspaceEvent(
                    "daemon:register", workspace, "system", null, Map.of("action", "deregister"), null));
        }
        return Map.of("status", "ok");
    }

    // =========================================================================
    // 2. Daemon Workspaces, Repos, Profiles, GitHub Token, & GC Checks (#7-#16)
    // =========================================================================

    public record DaemonWorkspaceItem(
            String id,
            String name,
            String config_version,
            String runtime_profiles_version) {}

    public record DaemonWorkspacesResult(String etag, List<DaemonWorkspaceItem> items) {}

    public DaemonWorkspacesResult listDaemonWorkspaces(DaemonPrincipal principal) {
        List<DaemonWorkspaceItem> items;
        if (principal.userId() != null) {
            record Row(UUID id, String name, Timestamp updatedAt, String profilesVersion, String role) {}
            List<Row> rows = databaseReads.read(Business.DAEMON_WORKSPACES, db -> db.sql("""
                    SELECT w.id, w.name, w.updated_at, m.role,
                           COALESCE((
                               SELECT md5(COALESCE(string_agg(p.id::text || '@' || extract(epoch FROM p.updated_at)::text, ',' ORDER BY p.id), ''))
                               FROM runtime_profile p
                               WHERE p.workspace_id = w.id
                           ), '')::text AS runtime_profiles_version
                    FROM member m
                    JOIN workspace w ON w.id = m.workspace_id
                    WHERE m.user_id = :user_id
                      AND m.role IN ('owner', 'admin', 'member')
                    ORDER BY w.id ASC
                    """)
                    .param("user_id", principal.userId())
                    .query((rs, i) -> new Row(
                            rs.getObject("id", UUID.class),
                            rs.getString("name"),
                            rs.getTimestamp("updated_at"),
                            rs.getString("runtime_profiles_version"),
                            rs.getString("role")))
                    .list());
            items = new ArrayList<>(rows.size());
            for (Row row : rows) {
                if (principal.patBoundWorkspaceId() != null && !principal.patBoundWorkspaceId().equals(row.id())) {
                    continue;
                }
                items.add(new DaemonWorkspaceItem(
                        row.id().toString(),
                        Objects.toString(row.name(), ""),
                        computeConfigVersion(row.updatedAt()),
                        Objects.toString(row.profilesVersion(), "")));
            }
        } else {
            if (principal.daemonWorkspaceId() == null) {
                throw new DaemonApiException(401, "daemon workspace identity required");
            }
            access.requireDaemonWorkspaceAccess(principal, principal.daemonWorkspaceId());
            DaemonWorkspaceItem single = databaseReads.read(Business.DAEMON_WORKSPACES, db -> db.sql(GET_DAEMON_WORKSPACE)
                    .param("id", principal.daemonWorkspaceId())
                    .query((rs, i) -> new DaemonWorkspaceItem(
                            rs.getObject("id", UUID.class).toString(),
                            Objects.toString(rs.getString("name"), ""),
                            computeConfigVersion(rs.getTimestamp("updated_at")),
                            Objects.toString(rs.getString("runtime_profiles_version"), "")))
                    .optional())
                    .orElseThrow(() -> new DaemonApiException(404, "workspace not found"));
            items = List.of(single);
        }
        String etag;
        try {
            String serialized = json.writeValueAsString(items);
            etag = "W/\"" + DaemonRuntimeCatalog.sha256Hex(serialized) + "\"";
        } catch (Exception e) {
            etag = "W/\"0\"";
        }
        return new DaemonWorkspacesResult(etag, items);
    }

    private String computeConfigVersion(Timestamp updatedAt) {
        long micros = updatedAt == null ? 0L : (updatedAt.toInstant().getEpochSecond() * 1_000_000L
                + updatedAt.toInstant().getNano() / 1_000L);
        byte[] prefix = (Long.toString(micros) + "\0" + extraGitCaCerts).getBytes(StandardCharsets.UTF_8);
        byte[] sum = DaemonRuntimeCatalog.sha256Bytes(prefix);
        return HexFormat.of().formatHex(sum, 0, 8);
    }

    public ObjectNode getDaemonWorkspaceRepos(DaemonPrincipal principal, String rawWorkspaceId) {
        UUID workspaceId = DaemonAccessService.parseUuidOrBadRequest(rawWorkspaceId, "workspace_id");
        access.requireDaemonWorkspaceAccess(principal, workspaceId);

        return jdbc.sql(GET_WORKSPACE)
                .param("id", workspaceId)
                .query((rs, i) -> {
                    ObjectNode out = json.createObjectNode();
                    out.put("workspace_id", workspaceId.toString());
                    JsonNode reposRaw = parseJson(rs.getString("repos"), json.createArrayNode());
                    ArrayNode cleanRepos = out.putArray("repos");
                    Set<String> seenUrls = new LinkedHashSet<>();
                    if (reposRaw.isArray()) {
                        for (JsonNode r : reposRaw) {
                            String url = r.path("url").asText("").strip();
                            if (!url.isEmpty() && seenUrls.add(url)) {
                                ObjectNode item = json.createObjectNode();
                                item.put("url", url);
                                item.put("description", r.path("description").asText(""));
                                cleanRepos.add(item);
                            }
                        }
                    }
                    out.put("repos_version", computeConfigVersion(rs.getTimestamp("updated_at")));
                    JsonNode settings = parseJson(rs.getString("settings"), json.createObjectNode());
                    if (settings.isObject() && !settings.isEmpty()) {
                        out.set("settings", settings);
                    }
                    if (!extraGitCaCerts.isBlank()) {
                        out.put("ca_certs", extraGitCaCerts);
                    }
                    return out;
                })
                .optional()
                .orElseThrow(() -> new DaemonApiException(404, "workspace not found"));
    }

    public ObjectNode daemonListRuntimeProfiles(
            DaemonPrincipal principal, String rawWorkspaceId, String queryDaemonId) {
        UUID workspaceId = DaemonAccessService.parseUuidOrBadRequest(rawWorkspaceId, "workspace_id");
        access.requireDaemonWorkspaceAccess(principal, workspaceId);

        String daemonId = queryDaemonId == null ? "" : queryDaemonId.strip();
        if (principal.isDaemonToken()) {
            if (daemonId.isEmpty()) {
                daemonId = Objects.toString(principal.daemonId(), "");
            } else if (!daemonId.equals(principal.daemonId())) {
                throw new DaemonApiException(403, "daemon_id does not match token");
            }
        }

        List<RuntimeProfileRow> profiles;
        if (!daemonId.isEmpty()) {
            profiles = jdbc.sql(LIST_ENABLED_PROFILES_FOR_DAEMON)
                    .param("workspace_id", workspaceId)
                    .param("daemon_id", daemonId)
                    .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                    .list();
        } else {
            if (principal.userId() == null) {
                throw new DaemonApiException(400, "daemon_id is required");
            }
            profiles = jdbc.sql(LIST_ENABLED_PROFILES_FOR_OWNER)
                    .param("workspace_id", workspaceId)
                    .param("owner_id", principal.userId())
                    .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                    .list();
        }

        ObjectNode out = json.createObjectNode();
        ArrayNode arr = out.putArray("runtime_profiles");
        for (RuntimeProfileRow p : profiles) {
            arr.add(p.toResponse(json));
        }
        return out;
    }

    public record GitHubRepoTokenRequest(String repo_url, List<String> repo_urls) {}

    public ObjectNode issueDaemonGitHubRepoToken(
            DaemonPrincipal principal, String rawWorkspaceId, GitHubRepoTokenRequest req) {
        UUID workspaceId = DaemonAccessService.parseUuidOrBadRequest(rawWorkspaceId, "workspace_id");
        access.requireDaemonWorkspaceAccess(principal, workspaceId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        List<String> urls = new ArrayList<>();
        if (req.repo_urls() != null && !req.repo_urls().isEmpty()) {
            urls.addAll(req.repo_urls());
        } else if (req.repo_url() != null && !req.repo_url().isBlank()) {
            urls.add(req.repo_url());
        }
        if (urls.size() > 32) {
            throw new DaemonApiException(400, "too many repo_urls");
        }

        Boolean wsExists = jdbc.sql("SELECT EXISTS(SELECT 1 FROM workspace WHERE id = :id)")
                .param("id", workspaceId)
                .query(Boolean.class)
                .single();
        if (!Boolean.TRUE.equals(wsExists)) {
            throw new DaemonApiException(404, "workspace not found");
        }

        String commonOwner = null;
        for (String raw : urls) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            String owner = extractGitHubOwner(raw.strip());
            if (owner != null) {
                if (commonOwner == null) {
                    commonOwner = owner;
                } else if (!commonOwner.equalsIgnoreCase(owner)) {
                    ObjectNode unmanaged = json.createObjectNode();
                    unmanaged.put("managed", false);
                    return unmanaged;
                }
            }
        }
        // When GitHub App credentials are not configured on this deployment, return managed:false
        // so the daemon gracefully falls back to host git credentials.
        ObjectNode out = json.createObjectNode();
        out.put("managed", false);
        return out;
    }

    private static String extractGitHubOwner(String url) {
        Matcher m1 = GITHUB_HTTPS_URL.matcher(url);
        if (m1.matches()) {
            return m1.group(1);
        }
        Matcher m2 = GITHUB_SSH_URL.matcher(url);
        if (m2.matches()) {
            return m2.group(1);
        }
        return null;
    }

    public record BatchWorkspaceGcRequest(
            List<String> chat_session_ids,
            List<String> autopilot_run_ids,
            List<String> task_ids) {}

    public ObjectNode batchWorkspaceGcCheck(
            DaemonPrincipal principal, String rawWorkspaceId, BatchWorkspaceGcRequest req) {
        UUID workspaceId = DaemonAccessService.parseUuidOrBadRequest(rawWorkspaceId, "workspace_id");
        access.requireDaemonWorkspaceAccess(principal, workspaceId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        List<UUID> chatIds = parseStrictUuidBatch(req.chat_session_ids(), "chat_session_ids");
        List<UUID> runIds = parseStrictUuidBatch(req.autopilot_run_ids(), "autopilot_run_ids");
        List<UUID> taskIds = parseStrictUuidBatch(req.task_ids(), "task_ids");

        ObjectNode out = json.createObjectNode();

        // 1. Chat sessions
        ArrayNode chatsArr = out.putArray("chat_sessions");
        if (!chatIds.isEmpty()) {
            Map<UUID, ObjectNode> foundChats = new LinkedHashMap<>();
            jdbc.sql("""
                    SELECT id, status, updated_at FROM chat_session
                    WHERE workspace_id = :ws AND id = ANY(:ids::uuid[])
                    """)
                    .param("ws", workspaceId)
                    .param("ids", new SqlArrayValue("uuid", chatIds.toArray()))
                    .query((rs, i) -> {
                        UUID id = rs.getObject("id", UUID.class);
                        ObjectNode n = json.createObjectNode();
                        n.put("id", id.toString());
                        n.put("found", true);
                        n.put("status", Objects.toString(rs.getString("status"), "active"));
                        n.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("updated_at")));
                        foundChats.put(id, n);
                        return true;
                    })
                    .list();
            for (UUID id : chatIds) {
                chatsArr.add(foundChats.getOrDefault(id, notFoundGcNode(id)));
            }
        }

        // 2. Autopilot runs
        ArrayNode runsArr = out.putArray("autopilot_runs");
        if (!runIds.isEmpty()) {
            Map<UUID, ObjectNode> foundRuns = new LinkedHashMap<>();
            jdbc.sql("""
                    SELECT r.id, r.status, r.completed_at
                    FROM autopilot_run r
                    JOIN autopilot a ON a.id = r.autopilot_id
                    WHERE a.workspace_id = :ws AND r.id = ANY(:ids::uuid[])
                    """)
                    .param("ws", workspaceId)
                    .param("ids", new SqlArrayValue("uuid", runIds.toArray()))
                    .query((rs, i) -> {
                        UUID id = rs.getObject("id", UUID.class);
                        ObjectNode n = json.createObjectNode();
                        n.put("id", id.toString());
                        n.put("found", true);
                        n.put("status", Objects.toString(rs.getString("status"), ""));
                        Timestamp comp = rs.getTimestamp("completed_at");
                        if (comp != null) {
                            n.put("completed_at", DaemonRuntimeCatalog.formatRfc3339(comp));
                        }
                        foundRuns.put(id, n);
                        return true;
                    })
                    .list();
            for (UUID id : runIds) {
                runsArr.add(foundRuns.getOrDefault(id, notFoundGcNode(id)));
            }
        }

        // 3. Tasks (filtered through daemonRuntimeBindingAllowed)
        ArrayNode tasksArr = out.putArray("tasks");
        if (!taskIds.isEmpty()) {
            Map<UUID, ObjectNode> foundTasks = new LinkedHashMap<>();
            jdbc.sql(LIST_TASK_GC_STATUSES)
                    .param("workspace_id", workspaceId)
                    .param("task_ids", new SqlArrayValue("uuid", taskIds.toArray()))
                    .query((rs, i) -> {
                        UUID id = rs.getObject("id", UUID.class);
                        String rtDaemonId = rs.getString("daemon_id");
                        UUID rtOwnerId = rs.getObject("owner_id", UUID.class);
                        if (access.daemonRuntimeBindingAllowed(principal, rtDaemonId, rtOwnerId)) {
                            ObjectNode n = json.createObjectNode();
                            n.put("id", id.toString());
                            n.put("found", true);
                            n.put("status", Objects.toString(rs.getString("status"), ""));
                            Timestamp comp = rs.getTimestamp("completed_at");
                            if (comp != null) {
                                n.put("completed_at", DaemonRuntimeCatalog.formatRfc3339(comp));
                            }
                            foundTasks.put(id, n);
                        }
                        return true;
                    })
                    .list();
            for (UUID id : taskIds) {
                tasksArr.add(foundTasks.getOrDefault(id, notFoundGcNode(id)));
            }
        }

        return out;
    }

    public record BatchIssueGcRequest(List<String> issue_ids) {}

    public ObjectNode batchIssueGcCheck(
            DaemonPrincipal principal, String rawWorkspaceId, BatchIssueGcRequest req) {
        UUID workspaceId = DaemonAccessService.parseUuidOrBadRequest(rawWorkspaceId, "workspace_id");
        access.requireDaemonWorkspaceAccess(principal, workspaceId);
        if (req == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        List<UUID> issueIds = parseStrictUuidBatch(req.issue_ids(), "issue_ids");
        Set<UUID> hiddenProjects = access.daemonHiddenProjects(principal, workspaceId);

        ObjectNode out = json.createObjectNode();
        ArrayNode arr = out.putArray("issues");
        if (issueIds.isEmpty()) {
            return out;
        }

        Map<UUID, ObjectNode> found = new LinkedHashMap<>();
        jdbc.sql("""
                SELECT i.id, i.status, i.project_id, i.updated_at, s.category AS catalog_category
                FROM issue i
                LEFT JOIN issue_status s ON s.workspace_id = i.workspace_id AND s.key = i.status
                WHERE i.workspace_id = :ws AND i.id = ANY(:ids::uuid[])
                """)
                .param("ws", workspaceId)
                .param("ids", new SqlArrayValue("uuid", issueIds.toArray()))
                .query((rs, idx) -> {
                    UUID id = rs.getObject("id", UUID.class);
                    UUID projectId = rs.getObject("project_id", UUID.class);
                    if (projectId != null && hiddenProjects.contains(projectId)) {
                        return false;
                    }
                    String st = Objects.toString(rs.getString("status"), "todo");
                    String cat = DaemonRuntimeCatalog.issueStatusCategory(st, rs.getString("catalog_category"));
                    ObjectNode n = json.createObjectNode();
                    n.put("id", id.toString());
                    n.put("found", true);
                    n.put("status", st);
                    n.put("category", cat);
                    n.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("updated_at")));
                    found.put(id, n);
                    return true;
                })
                .list();

        for (UUID id : issueIds) {
            arr.add(found.getOrDefault(id, notFoundGcNode(id)));
        }
        return out;
    }

    public ObjectNode getAutopilotRunGcCheck(DaemonPrincipal principal, String rawRunId) {
        UUID runId = DaemonAccessService.parseUuidOrBadRequest(rawRunId, "run_id");
        record Row(UUID workspaceId, String status, Timestamp completedAt) {}
        Row row = jdbc.sql("""
                SELECT a.workspace_id, r.status, r.completed_at
                FROM autopilot_run r
                JOIN autopilot a ON a.id = r.autopilot_id
                WHERE r.id = :id
                """)
                .param("id", runId)
                .query((rs, i) -> new Row(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("status"),
                        rs.getTimestamp("completed_at")))
                .optional()
                .orElse(null);
        if (row == null) {
            throw new DaemonApiException(404, "autopilot run not found");
        }
        access.requireDaemonWorkspaceAccess(principal, row.workspaceId());
        ObjectNode out = json.createObjectNode();
        out.put("status", Objects.toString(row.status(), ""));
        if (row.completedAt() != null) {
            out.put("completed_at", DaemonRuntimeCatalog.formatRfc3339(row.completedAt()));
        }
        return out;
    }

    public ObjectNode getChatSessionGcCheck(DaemonPrincipal principal, String rawSessionId) {
        UUID sessionId = DaemonAccessService.parseUuidOrBadRequest(rawSessionId, "session_id");
        record Row(UUID workspaceId, String status, Timestamp updatedAt) {}
        Row row = jdbc.sql("SELECT workspace_id, status, updated_at FROM chat_session WHERE id = :id")
                .param("id", sessionId)
                .query((rs, i) -> new Row(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("status"),
                        rs.getTimestamp("updated_at")))
                .optional()
                .orElse(null);
        if (row == null) {
            throw new DaemonApiException(404, "chat session not found");
        }
        access.requireDaemonWorkspaceAccess(principal, row.workspaceId());
        ObjectNode out = json.createObjectNode();
        out.put("status", Objects.toString(row.status(), "active"));
        out.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(row.updatedAt()));
        return out;
    }

    public ObjectNode getIssueGcCheck(DaemonPrincipal principal, String rawIssueId) {
        UUID issueId = DaemonAccessService.parseUuidOrBadRequest(rawIssueId, "issue_id");
        record Row(UUID workspaceId, UUID projectId, String status, String catalogCat, Timestamp updatedAt) {}
        Row row = jdbc.sql("""
                SELECT i.workspace_id, i.project_id, i.status, s.category AS catalog_category, i.updated_at
                FROM issue i
                LEFT JOIN issue_status s ON s.workspace_id = i.workspace_id AND s.key = i.status
                WHERE i.id = :id
                """)
                .param("id", issueId)
                .query((rs, i) -> new Row(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("project_id", UUID.class),
                        rs.getString("status"),
                        rs.getString("catalog_category"),
                        rs.getTimestamp("updated_at")))
                .optional()
                .orElse(null);
        if (row == null) {
            throw new DaemonApiException(404, "issue not found");
        }
        access.requireDaemonWorkspaceAccess(principal, row.workspaceId());
        if (row.projectId() != null && access.daemonHiddenProjects(principal, row.workspaceId()).contains(row.projectId())) {
            throw new DaemonApiException(404, "issue not found");
        }
        ObjectNode out = json.createObjectNode();
        String st = Objects.toString(row.status(), "todo");
        out.put("status", st);
        out.put("category", DaemonRuntimeCatalog.issueStatusCategory(st, row.catalogCat()));
        out.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(row.updatedAt()));
        return out;
    }

    public ObjectNode getTaskGcCheck(DaemonPrincipal principal, String rawTaskId) {
        var auth = access.requireDaemonTaskAccess(principal, rawTaskId);
        ObjectNode out = json.createObjectNode();
        out.put("status", Objects.toString(auth.task().status(), ""));
        if (auth.task().completedAt() != null) {
            out.put("completed_at", DaemonRuntimeCatalog.formatRfc3339(auth.task().completedAt()));
        }
        return out;
    }

    // =========================================================================
    // 3. Daemon Pending-Work Result Callbacks (Routes #24, #25, #26, #27)
    // =========================================================================

    public record LocalSkillListResultRequest(
            String status,
            JsonNode skills,
            boolean supported,
            JsonNode mcp_servers,
            boolean mcp_supported,
            String error) {}

    public Map<String, String> reportLocalSkillListResult(
            DaemonPrincipal principal,
            String rawRuntimeId,
            String requestId,
            LocalSkillListResultRequest req) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        if (req == null || req.status() == null || !Set.of("completed", "failed").contains(req.status())) {
            throw new DaemonApiException(400, "status must be completed or failed");
        }
        boolean found = stores.reportLocalSkillListResult(
                rt.id(),
                requestId,
                req.status(),
                req.skills(),
                req.supported(),
                req.mcp_servers(),
                req.mcp_supported(),
                req.error());
        if (!found) {
            throw new DaemonApiException(404, "request not found");
        }
        return Map.of("status", "ok");
    }

    public record ImportedSkillFileItem(String path, String content) {}

    public record ImportedSkillPayload(
            String name,
            String description,
            String content,
            String source_path,
            String provider,
            List<ImportedSkillFileItem> files) {}

    public record LocalSkillImportResultRequest(
            String status,
            ImportedSkillPayload skill,
            String error) {}

    public Map<String, String> reportLocalSkillImportResult(
            DaemonPrincipal principal,
            String rawRuntimeId,
            String requestId,
            LocalSkillImportResultRequest req) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        if (req == null || req.status() == null || !Set.of("completed", "failed").contains(req.status())) {
            throw new DaemonApiException(400, "status must be completed or failed");
        }
        LocalSkillImportEnvelope env = stores.getLocalSkillImportEnvelope(rt.id(), requestId);
        if (env == null || env.r() == null) {
            throw new DaemonApiException(404, "request not found");
        }
        LocalSkillImportView importReq = env.r();
        if (Set.of("completed", "failed", "timeout", "conflict").contains(importReq.status())) {
            return Map.of("status", "ok");
        }
        if ("failed".equals(req.status()) || req.skill() == null) {
            stores.failLocalSkillImport(rt.id(), requestId, req.error());
            return Map.of("status", "ok");
        }

        UUID creatorId = ReadContext.parseId(env.c());
        ImportedSkillPayload payload = req.skill();
        String skillName = importReq.name() != null && !importReq.name().isBlank()
                ? importReq.name().strip()
                : (payload.name() == null ? "" : payload.name().strip());
        String description = importReq.description() != null && !importReq.description().isBlank()
                ? importReq.description().strip()
                : (payload.description() == null ? "" : payload.description().strip());
        String content = Objects.toString(payload.content(), "");

        if (skillName.isEmpty() || skillName.length() > 120) {
            stores.failLocalSkillImport(rt.id(), requestId, "invalid skill name");
            return Map.of("status", "ok");
        }

        List<ImportedSkillFileItem> files = payload.files() == null ? List.of() : payload.files();

        if ("overwrite".equals(importReq.action()) && importReq.target_skill_id() != null) {
            UUID targetSkillId = ReadContext.parseId(importReq.target_skill_id());
            if (targetSkillId == null) {
                stores.failLocalSkillImport(rt.id(), requestId, "invalid target_skill_id");
                return Map.of("status", "ok");
            }
            ObjectNode saved = requiresNewTx.execute(tx -> {
                record ExistingSkill(UUID id, UUID createdBy) {}
                ExistingSkill existing = jdbc.sql("""
                        SELECT id, created_by FROM skill
                        WHERE id = :id AND workspace_id = :ws
                        FOR UPDATE
                        """)
                        .param("id", targetSkillId)
                        .param("ws", rt.workspaceId())
                        .query((rs, i) -> new ExistingSkill(
                                rs.getObject("id", UUID.class),
                                rs.getObject("created_by", UUID.class)))
                        .optional()
                        .orElse(null);
                if (existing == null) {
                    return null;
                }
                if (!Objects.equals(existing.createdBy(), creatorId)) {
                    throw new IllegalStateException("permission_denied");
                }
                jdbc.sql("""
                        UPDATE skill
                        SET name = :name, description = :desc, content = :content, updated_at = now()
                        WHERE id = :id AND workspace_id = :ws
                        """)
                        .param("name", skillName)
                        .param("desc", description)
                        .param("content", DaemonRuntimeCatalog.sanitizePgText(content))
                        .param("id", targetSkillId)
                        .param("ws", rt.workspaceId())
                        .update();
                replaceSkillFiles(targetSkillId, files);
                return loadSkillWithFilesNode(rt.workspaceId(), targetSkillId);
            });
            if (saved == null) {
                stores.failLocalSkillImport(rt.id(), requestId, "target skill no longer exists");
            } else {
                stores.completeLocalSkillImport(rt.id(), requestId, saved);
            }
            return Map.of("status", "ok");
        }

        try {
            ObjectNode created = requiresNewTx.execute(tx -> {
                UUID newSkillId = jdbc.sql("""
                        INSERT INTO skill (workspace_id, name, description, content, created_by)
                        VALUES (:ws, :name, :desc, :content, :creator)
                        RETURNING id
                        """)
                        .param("ws", rt.workspaceId())
                        .param("name", skillName)
                        .param("desc", description)
                        .param("content", DaemonRuntimeCatalog.sanitizePgText(content))
                        .param("creator", creatorId, Types.OTHER)
                        .query(UUID.class)
                        .single();
                replaceSkillFiles(newSkillId, files);
                return loadSkillWithFilesNode(rt.workspaceId(), newSkillId);
            });
            stores.completeLocalSkillImport(rt.id(), requestId, created);
        } catch (DuplicateKeyException dup) {
            record Existing(UUID id, UUID createdBy) {}
            Existing existing = jdbc.sql("""
                    SELECT id, created_by FROM skill
                    WHERE workspace_id = :ws AND LOWER(name) = LOWER(:name)
                    LIMIT 1
                    """)
                    .param("ws", rt.workspaceId())
                    .param("name", skillName)
                    .query((rs, i) -> new Existing(
                            rs.getObject("id", UUID.class),
                            rs.getObject("created_by", UUID.class)))
                    .optional()
                    .orElse(null);
            if (Boolean.TRUE.equals(importReq.supports_conflict()) && existing != null) {
                boolean canOverwrite = creatorId != null && creatorId.equals(existing.createdBy());
                stores.conflictLocalSkillImport(
                        rt.id(),
                        requestId,
                        new SkillImportConflictView(
                                existing.id().toString(),
                                existing.createdBy() == null ? null : existing.createdBy().toString(),
                                canOverwrite),
                        "a skill with this name already exists");
            } else {
                stores.failLocalSkillImport(rt.id(), requestId, "a skill with this name already exists");
            }
        }
        return Map.of("status", "ok");
    }

    private void replaceSkillFiles(UUID skillId, List<ImportedSkillFileItem> files) {
        jdbc.sql("DELETE FROM skill_file WHERE skill_id = :sid").param("sid", skillId).update();
        for (ImportedSkillFileItem f : files) {
            if (f == null || f.path() == null || f.path().isBlank()) {
                continue;
            }
            jdbc.sql("""
                    INSERT INTO skill_file (skill_id, path, content)
                    VALUES (:sid, :path, :content)
                    ON CONFLICT (skill_id, path) DO UPDATE SET content = EXCLUDED.content, updated_at = now()
                    """)
                    .param("sid", skillId)
                    .param("path", DaemonRuntimeCatalog.sanitizePgText(f.path().strip()))
                    .param("content", DaemonRuntimeCatalog.sanitizePgText(Objects.toString(f.content(), "")))
                    .update();
        }
    }

    private ObjectNode loadSkillWithFilesNode(UUID workspaceId, UUID skillId) {
        ObjectNode node = jdbc.sql("""
                SELECT id, workspace_id, name, description, content, created_by, created_at, updated_at
                FROM skill WHERE id = :id AND workspace_id = :ws
                """)
                .param("id", skillId)
                .param("ws", workspaceId)
                .query((rs, i) -> {
                    ObjectNode s = json.createObjectNode();
                    s.put("id", rs.getObject("id", UUID.class).toString());
                    s.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
                    s.put("name", Objects.toString(rs.getString("name"), ""));
                    s.put("description", Objects.toString(rs.getString("description"), ""));
                    s.put("content", Objects.toString(rs.getString("content"), ""));
                    UUID cb = rs.getObject("created_by", UUID.class);
                    if (cb != null) {
                        s.put("created_by", cb.toString());
                    } else {
                        s.putNull("created_by");
                    }
                    s.put("created_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("created_at")));
                    s.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("updated_at")));
                    return s;
                })
                .single();
        ArrayNode filesArr = node.putArray("files");
        jdbc.sql("SELECT id, path, content, created_at, updated_at FROM skill_file WHERE skill_id = :sid ORDER BY path ASC")
                .param("sid", skillId)
                .query((rs, i) -> {
                    ObjectNode fn = json.createObjectNode();
                    fn.put("id", rs.getObject("id", UUID.class).toString());
                    fn.put("skill_id", skillId.toString());
                    fn.put("path", Objects.toString(rs.getString("path"), ""));
                    fn.put("content", Objects.toString(rs.getString("content"), ""));
                    fn.put("created_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("created_at")));
                    fn.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("updated_at")));
                    filesArr.add(fn);
                    return true;
                })
                .list();
        return node;
    }

    public record ModelListResultRequest(
            String status,
            JsonNode models,
            JsonNode unavailable_models,
            boolean supported,
            String error,
            boolean fallback,
            boolean effort_discovery_incomplete) {}

    public Map<String, String> reportModelListResult(
            DaemonPrincipal principal,
            String rawRuntimeId,
            String requestId,
            ModelListResultRequest req) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        if (req == null || req.status() == null || !Set.of("completed", "failed").contains(req.status())) {
            throw new DaemonApiException(400, "status must be completed or failed");
        }
        boolean ok = stores.reportModelListResult(
                rt.id(),
                requestId,
                req.status(),
                req.models(),
                req.unavailable_models(),
                req.supported(),
                req.error(),
                req.fallback(),
                req.effort_discovery_incomplete());
        if (!ok) {
            throw new DaemonApiException(404, "request not found");
        }
        return Map.of("status", "ok");
    }

    public record UpdateResultRequest(
            String status,
            String output,
            String error,
            Integer active_tasks) {}

    public UpdateView reportUpdateResult(
            DaemonPrincipal principal,
            String rawRuntimeId,
            String updateId,
            UpdateResultRequest req) {
        RuntimeRow rt = access.requireDaemonRuntimeAccess(principal, rawRuntimeId);
        if (req == null || req.status() == null) {
            throw new DaemonApiException(400, "invalid request body");
        }
        return stores.reportUpdateResult(rt.id(), updateId, req.status().strip(), req.output(), req.error(), req.active_tasks());
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    private List<UUID> parseStrictUuidBatch(List<String> raw, String fieldName) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        if (raw.size() > GC_BATCH_MAX_IDS) {
            throw new DaemonApiException(400, "too many " + fieldName);
        }
        List<UUID> out = new ArrayList<>(raw.size());
        for (String item : raw) {
            out.add(DaemonAccessService.parseUuidOrBadRequest(item, fieldName));
        }
        return out;
    }

    private ObjectNode notFoundGcNode(UUID id) {
        ObjectNode n = json.createObjectNode();
        n.put("id", id.toString());
        n.put("found", false);
        return n;
    }

    private JsonNode parseJson(String raw, JsonNode fallback) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            JsonNode n = json.readTree(raw);
            return n == null || n.isNull() ? fallback : n;
        } catch (Exception e) {
            return fallback;
        }
    }
}
