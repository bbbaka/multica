package ai.multica.server.agents;

import static ai.multica.server.agents.AgentMutationSupport.error;

import ai.multica.server.RequestJson;
import ai.multica.server.UuidV7;
import ai.multica.server.account.AvatarUrls;
import ai.multica.server.agents.AgentMutationSupport.ProjectedPair;
import ai.multica.server.agents.AgentMutationSupport.RuntimeRow;
import ai.multica.server.agents.AgentMutationSupport.StoredAgent;
import ai.multica.server.agents.AgentValidation.ResolvedPermission;
import ai.multica.server.agents.AgentValidation.Starter;
import ai.multica.server.agents.AgentValidation.StarterInput;
import ai.multica.server.agents.AgentValidation.TargetDto;
import ai.multica.server.agents.AgentValidation.TargetSpec;
import ai.multica.server.agents.AgentValidation.ValidationException;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.FeatureName;
import ai.multica.server.cloud.PaidFeatureCheck;
import ai.multica.server.crypto.AgentArgsMasker;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.crypto.DataKeyException;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceAccess;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Native HTTP routes for creating, bootstrapping Mika, updating, archiving,
 * and bulk-cancelling tasks for agents.
 */
@RestController
@RequestMapping("/api/agents")
class AgentMutationController {
    private static final Logger LOG = LoggerFactory.getLogger(AgentMutationController.class);

    private static final SqlcQueries AGENTS = SqlcQueries.load("agent.sql");
    private static final SqlcQueries SKILLS = SqlcQueries.load("skill.sql");
    private static final SqlcQueries CHATS = SqlcQueries.load("chat.sql");

    private static final String CREATE_AGENT = AGENTS.statement(
                    "CreateAgent",
                    "workspace_id",
                    "name",
                    "description",
                    "avatar_url",
                    "runtime_mode",
                    "runtime_config",
                    "runtime_id",
                    "visibility",
                    "max_concurrent_tasks",
                    "owner_id",
                    "instructions",
                    "custom_env",
                    "custom_args",
                    "mcp_config",
                    "model",
                    "thinking_level",
                    "service_tier")
            .replace("RETURNING *", "RETURNING id");

    private static final String CREATE_SYSTEM_USER_AGENT =
            AGENTS.statement("CreateSystemUserAgent").replace("RETURNING *", "RETURNING id");

    private static final String GET_AGENT_BY_SYSTEM_KEY = """
            SELECT id, archived_at
            FROM agent
            WHERE workspace_id = :workspace_id AND system_key = :system_key
            ORDER BY (archived_at IS NOT NULL) ASC, created_at ASC, id ASC
            LIMIT 1
            """;

    private static final String UPDATE_AGENT =
            AGENTS.statement("UpdateAgent", "id").replace("RETURNING *", "RETURNING id");
    private static final String CLEAR_MCP =
            AGENTS.statement("ClearAgentMcpConfig", "id").replace("RETURNING *", "RETURNING id");
    private static final String CLEAR_THINKING =
            AGENTS.statement("ClearAgentThinkingLevel", "id").replace("RETURNING *", "RETURNING id");
    private static final String CLEAR_SERVICE_TIER =
            AGENTS.statement("ClearAgentServiceTier", "id").replace("RETURNING *", "RETURNING id");
    private static final String CLEAR_ALLOWLIST =
            AGENTS.statement("ClearAgentComposioToolkitAllowlist", "id").replace("RETURNING *", "RETURNING id");
    private static final String REASSIGN_PENDING_TASKS =
            AGENTS.statement("ReassignPendingAgentTasksToRuntime");
    private static final String ARCHIVE_AGENT =
            AGENTS.statement("ArchiveAgent", "id", "archived_by").replace("RETURNING *", "RETURNING id");

    private static final String ADD_AGENT_SKILL =
            SKILLS.statement("AddAgentSkill", "agent_id", "skill_id");

    private static final String GET_OLDEST_ACTIVE_CHAT_SESSION =
            CHATS.statement("GetOldestActiveChatSessionForCreatorAgent", "workspace_id", "creator_id", "agent_id");
    private static final String CREATE_CHAT_SESSION =
            CHATS.statement("CreateChatSession", "workspace_id", "agent_id", "creator_id", "title", "is_agent_intro");
    private static final String MARK_CHAT_EXPLICIT =
            CHATS.statement("MarkChatSessionExplicitlyCreated", "id");

    private static final String MIKA_KEY = "mika";
    private static final Map<String, String> MIKA_DESCRIPTIONS = Map.of(
            "en", "Your workspace Chief of Staff. Mika turns goals into issues, coordinates agents, and helps build reusable workflows.",
            "zh", "你的工作区 Chief of Staff。Mika 会把目标转化为任务、协调智能体，并帮你建立可复用的工作流。",
            "ko", "워크스페이스의 Chief of Staff입니다. Mika가 목표를 태스크로 구체화하고 에이전트를 조율하며 재사용 가능한 워크플로 구성을 돕습니다.",
            "ja", "ワークスペースの Chief of Staff。Mika は目標をタスクに落とし込み、エージェントを調整し、再利用できるワークフローづくりを支援します。");

    private final WorkspaceAccess workspaceAccess;
    private final AgentMutationSupport support;
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final AvatarUrls avatars;
    private final EntitlementClient entitlements;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeups;
    private final ApplicationEventPublisher events;
    private final TransactionTemplate tx;

    AgentMutationController(
            WorkspaceAccess workspaceAccess,
            AgentMutationSupport support,
            JdbcClient jdbc,
            ObjectMapper json,
            AvatarUrls avatars,
            EntitlementClient entitlements,
            TaskQueueService taskQueue,
            ObjectProvider<TaskWakeupBroadcaster> wakeups,
            ApplicationEventPublisher events,
            PlatformTransactionManager transactionManager) {
        this.workspaceAccess = workspaceAccess;
        this.support = support;
        this.jdbc = jdbc;
        this.json = json;
        this.avatars = avatars;
        this.entitlements = entitlements;
        this.taskQueue = taskQueue;
        this.wakeups = wakeups.getIfAvailable();
        this.events = events;
        this.tx = new TransactionTemplate(transactionManager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    }

    private record CreateInput(
            String name,
            String description,
            String instructions,
            String avatarUrl,
            String runtimeId,
            JsonNode runtimeConfig,
            String visibility,
            String permissionMode,
            List<TargetDto> invocationTargets,
            Integer maxConcurrentTasks,
            Map<String, String> customEnv,
            List<String> customArgs,
            JsonNode mcpConfig,
            List<String> skillIds,
            String model,
            String thinkingLevel,
            String serviceTier,
            List<StarterInput> conversationStarters,
            List<String> composioToolkitAllowlist) {}

    private record UpdateInput(
            String name,
            String description,
            String instructions,
            String avatarUrl,
            JsonNode runtimeConfig,
            String runtimeId,
            String visibility,
            String permissionMode,
            List<TargetDto> invocationTargets,
            String status,
            Integer maxConcurrentTasks,
            List<String> customArgs,
            JsonNode mcpConfig,
            String model,
            String thinkingLevel,
            String serviceTier,
            List<StarterInput> conversationStarters,
            List<String> composioToolkitAllowlist,
            String toolDetailsVisibility) {}

    private record MikaInput(String runtimeId, String model) {}

    private record SystemAgentLookup(UUID id, Timestamp archivedAt) {}

    private record ChatSessionRow(
            UUID id,
            UUID workspaceId,
            UUID agentId,
            UUID creatorId,
            UUID projectId,
            String title,
            String status,
            boolean pinned,
            Timestamp explicitlyCreatedAt,
            String createdAt,
            String updatedAt) {
        Map<String, Object> toResponse() {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("id", id.toString());
            out.put("workspace_id", workspaceId.toString());
            out.put("agent_id", agentId.toString());
            out.put("creator_id", creatorId.toString());
            out.put("project_id", projectId == null ? null : projectId.toString());
            out.put("title", title == null ? "" : title);
            out.put("status", status == null ? "active" : status);
            out.put("pinned", pinned);
            out.put("created_at", createdAt);
            out.put("updated_at", updatedAt);
            return out;
        }
    }

    private static final class HttpAbort extends RuntimeException {
        final ResponseEntity<?> response;

        HttpAbort(ResponseEntity<?> response) {
            this.response = response;
        }
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"", "/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "agent-catalog-detail", "",
                ctx -> doCreate(request, ctx));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/mika")
    ResponseEntity<?> ensureMika(HttpServletRequest request) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "agent-catalog-detail", "",
                ctx -> doEnsureMika(request, ctx));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "agent-catalog-detail", id,
                ctx -> doUpdate(request, ctx, id));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/archive")
    ResponseEntity<?> archive(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "agent-catalog-detail", id,
                ctx -> doArchive(request, ctx, id));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/cancel-tasks")
    ResponseEntity<?> cancelTasks(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "agent-catalog-detail", id,
                ctx -> doCancelTasks(request, ctx, id));
    }

    private ResponseEntity<?> doCreate(HttpServletRequest request, ReadContext ctx) {
        TaskActor actor = TaskActor.from(request);
        ObjectNode rawBody;
        CreateInput req;
        try {
            byte[] rawBytes = request.getInputStream().readAllBytes();
            JsonNode tree = json.readTree(rawBytes);
            if (tree == null || !tree.isObject()) {
                return error(400, "invalid request body");
            }
            rawBody = (ObjectNode) tree;
            req = RequestJson.reader(CreateInput.class).readValue(rawBytes);
        } catch (IOException e) {
            return error(400, "invalid request body");
        }

        if (actor != null && (AgentValidation.hasTopLevelKeyIgnoreCase(rawBody, "custom_env")
                || AgentValidation.hasTopLevelKeyIgnoreCase(rawBody, "custom_args")
                || AgentValidation.hasTopLevelKeyIgnoreCase(rawBody, "mcp_config"))) {
            return error(403, "agents may not set custom_env, custom_args, or mcp_config");
        }

        String name = req.name() == null ? "" : req.name().strip();
        if (name.isEmpty()) {
            return error(400, "name is required");
        }
        String rawRuntimeId = req.runtimeId() == null ? "" : req.runtimeId().strip();
        if (rawRuntimeId.isEmpty()) {
            return error(400, "runtime_id is required");
        }
        UUID runtimeId = ReadContext.parseId(rawRuntimeId);
        if (runtimeId == null) {
            return error(400, "invalid runtime_id");
        }

        RuntimeRow runtime = support.loadRuntime(ctx.workspaceId(), runtimeId);
        if (runtime == null) {
            return error(404, "runtime not found");
        }
        if (!AgentMutationSupport.canUseRuntimeForAgent(runtime, ctx, actor)) {
            return error(403, "you do not have access to this runtime");
        }

        try {
            int maxConcurrentTasks = AgentValidation.defaultAndValidateMaxConcurrentTasks(
                    rawBody, req.maxConcurrentTasks());
            String description = AgentValidation.validateDescription(req.description());
            String instructions = req.instructions() == null ? "" : req.instructions();
            List<Starter> starters = AgentValidation.validateConversationStarters(req.conversationStarters());

            List<String> customArgs = req.customArgs() == null ? List.of() : req.customArgs();
            AgentValidation.validateCustomArgs(runtime.provider(), customArgs);

            String model = req.model() == null ? "" : req.model();
            String thinkingLevel = req.thinkingLevel() == null ? "" : req.thinkingLevel().strip();
            if (!thinkingLevel.isEmpty()) {
                if (!AgentValidation.isKnownThinkingValue(runtime.provider(), thinkingLevel)) {
                    return error(400, AgentValidation.thinkingLevelRejection(runtime.provider(), thinkingLevel));
                }
                if (AgentValidation.usesAcpCatalogThinking(runtime.provider())
                        && AgentValidation.isAmbiguousAcpProvider(runtime.provider())) {
                    return error(400, AgentValidation.thinkingCapabilityUnknownRejection(runtime.provider()));
                }
                if (model.strip().isEmpty() && AgentValidation.thinkingLevelRejectedWithoutModel(runtime.provider())) {
                    return error(400, "thinking_level requires an explicit model for runtime \"" + runtime.provider() + "\"");
                }
            }

            String serviceTier = req.serviceTier() == null ? "" : req.serviceTier().strip();
            if (!serviceTier.isEmpty() && !AgentValidation.isKnownServiceTier(runtime.provider(), serviceTier)) {
                return error(400, "service_tier \"" + serviceTier + "\" is not a recognised value for runtime \""
                        + runtime.provider() + "\"");
            }

            String runtimeConfigJson = AgentValidation.preserveMaskedGatewayToken(json, req.runtimeConfig(), null);
            Map<String, String> customEnv = req.customEnv() == null ? Map.of() : req.customEnv();
            String customEnvJson = json.writeValueAsString(customEnv);
            String customArgsJson = json.writeValueAsString(customArgs);

            String mcpConfigJson = null;
            if (rawBody.has("mcp_config") && !rawBody.get("mcp_config").isNull()) {
                if (!rawBody.get("mcp_config").isObject()) {
                    return error(400, "mcp_config must be a JSON object");
                }
                mcpConfigJson = json.writeValueAsString(rawBody.get("mcp_config"));
            }

            List<UUID> skillIds = parseAndVerifySkillIds(ctx.workspaceId(), req.skillIds());

            if ("qoder_cloud".equals(runtime.provider())) {
                AgentValidation.validateQoderAgentConfig(json.readTree(runtimeConfigJson));
                AgentValidation.validateQoderOverrides(
                        skillIds.size(),
                        customEnv.size(),
                        customArgs.size(),
                        mcpConfigJson,
                        model,
                        thinkingLevel,
                        serviceTier);
            }

            ResolvedPermission permission = AgentValidation.parsePermissionInput(
                            ctx.workspaceId(),
                            req.permissionMode(),
                            req.invocationTargets(),
                            rawBody.has("permission_mode"),
                            rawBody.has("invocation_targets"),
                            req.visibility())
                    .orElseGet(() -> new ResolvedPermission(
                            AgentValidation.PERMISSION_PUBLIC_TO,
                            List.of(new TargetSpec(AgentValidation.TARGET_WORKSPACE, ctx.workspaceId()))));

            List<String> allowlist = null;
            if (support.composioMcpAppsEnabled()
                    && rawBody.has("composio_toolkit_allowlist")
                    && !rawBody.get("composio_toolkit_allowlist").isNull()) {
                allowlist = AgentValidation.normalizeComposioToolkitAllowlist(req.composioToolkitAllowlist());
            }

            String avatarUrl;
            if (req.avatarUrl() == null || req.avatarUrl().strip().isEmpty()) {
                avatarUrl = AgentValidation.randomEmojiAvatar();
            } else {
                Optional<String> accepted = avatars.accepted(req.avatarUrl(), "");
                if (accepted.isEmpty()) {
                    return error(403,
                            "avatar_url must reference a standalone image upload, not a file attached to an issue, comment, or chat");
                }
                avatarUrl = accepted.get();
            }

            PaidFeatureCheck paidCheck = null;
            if (AgentValidation.agentInvocationMembersAdds(AgentValidation.PERMISSION_PRIVATE, List.of(), permission)) {
                paidCheck = entitlements.checkPaidFeature(
                        ctx.workspaceId(), FeatureName.AGENT_INVOCATION_MEMBERS, "create");
                if (paidCheck.rejected()) {
                    return paidCheck.rejectionResponse();
                }
            }

            AgentSecretCodec.Columns envCols;
            AgentSecretCodec.Columns argsCols;
            AgentSecretCodec.Columns mcpCols;
            try {
                envCols = support.sealCustomEnv(ctx.workspaceId(), customEnvJson);
                argsCols = support.sealCustomArgs(ctx.workspaceId(), customArgsJson);
                mcpCols = support.sealMcpConfig(ctx.workspaceId(), mcpConfigJson);
            } catch (DataKeyException e) {
                LOG.error("create agent: seal secrets failed workspace_id={} error={}",
                        ctx.workspaceId(), e.getMessage());
                return error(500, "failed to encrypt agent settings");
            }

            String startersJson = json.writeValueAsString(starters);
            List<String> finalAllowlist = allowlist;
            record CreatedTx(UUID agentId, String runtimeStatus) {}

            CreatedTx created = tx.execute(status -> {
                if (!support.lockWorkspaceForShare(ctx.workspaceId())) {
                    throw new HttpAbort(error(404, "workspace not found"));
                }
                RuntimeRow lockedRt = support.lockRuntimeForAccessChange(ctx.workspaceId(), runtimeId);
                if (lockedRt == null) {
                    throw new HttpAbort(error(404, "runtime not found"));
                }
                if (!AgentMutationSupport.canUseRuntimeForAgent(lockedRt, ctx, actor)) {
                    throw new HttpAbort(error(403, "you do not have access to this runtime"));
                }

                UUID agentId = jdbc.sql(CREATE_AGENT)
                        .param("workspace_id", ctx.workspaceId())
                        .param("name", name)
                        .param("description", description)
                        .param("avatar_url", avatarUrl)
                        .param("runtime_mode", lockedRt.runtimeMode())
                        .param("runtime_config", runtimeConfigJson, Types.OTHER)
                        .param("runtime_id", runtimeId)
                        .param("visibility", permission.legacyVisibility())
                        .param("max_concurrent_tasks", maxConcurrentTasks)
                        .param("owner_id", ctx.userId())
                        .param("instructions", instructions)
                        .param("custom_env", envCols.plainJson(), Types.OTHER)
                        .param("custom_args", argsCols.plainJson(), Types.OTHER)
                        .param("mcp_config", mcpCols.plainJson(), Types.OTHER)
                        .param("model", model)
                        .param("thinking_level", thinkingLevel.isEmpty() ? null : thinkingLevel)
                        .param("service_tier", serviceTier.isEmpty() ? null : serviceTier)
                        .param("conversation_starters", startersJson, Types.OTHER)
                        .param("composio_toolkit_allowlist",
                                finalAllowlist == null ? null : new SqlArrayValue("text", finalAllowlist.toArray()),
                                Types.ARRAY)
                        .param("permission_mode", permission.mode())
                        .param("custom_env_sealed", envCols.sealed(), Types.BINARY)
                        .param("custom_args_sealed", argsCols.sealed(), Types.BINARY)
                        .param("mcp_config_sealed", mcpCols.sealed(), Types.BINARY)
                        .query(UUID.class)
                        .single();

                support.replaceInvocationTargets(agentId, ctx.userId(), permission.targets());
                if (finalAllowlist != null && !finalAllowlist.isEmpty()) {
                    support.syncAgentAppsFromAllowlist(ctx.workspaceId(), agentId, ctx.userId(), finalAllowlist);
                }
                for (UUID skillId : skillIds) {
                    jdbc.sql(ADD_AGENT_SKILL)
                            .param("agent_id", agentId)
                            .param("skill_id", skillId)
                            .update();
                }
                return new CreatedTx(agentId, lockedRt.status());
            });

            if (paidCheck != null && paidCheck.allowed()) {
                entitlements.recordFeatureAttempt(
                        ctx.workspaceId(), FeatureName.AGENT_INVOCATION_MEMBERS, "create", paidCheck.decision());
            }

            support.reconcileStatusIfRuntimeOnline(created.agentId(), created.runtimeStatus());
            ProjectedPair projected = support.projectAgent(ctx, actor, created.agentId(), true, true);
            BusinessEvent.AGENT_CREATED.record(events, runtime.runtimeMode(), "manual");
            support.publishAgentEvent("agent:created", ctx, actor, projected.broadcast());
            if ("workspace".equals(permission.legacyVisibility())) {
                WorkspaceEvent.publish(
                        events,
                        new WorkspaceEvent(
                                "workspace:updated",
                                ctx.workspaceId(),
                                actor == null ? "member" : "agent",
                                actor == null ? ctx.userId() : actor.agentId(),
                                Map.of("workspace_id", ctx.workspaceId().toString()),
                                null));
            }
            return ResponseEntity.status(201).body(projected.response());
        } catch (ValidationException e) {
            return error(e.status(), e.getMessage());
        } catch (HttpAbort e) {
            return e.response;
        } catch (DuplicateKeyException e) {
            return error(409, "agent name already exists in this workspace");
        } catch (DataAccessException | TransactionException | IOException e) {
            LOG.warn("create agent failed workspace_id={} error={}", ctx.workspaceId(), e.getMessage());
            return error(500, "failed to create agent");
        }
    }

    private ResponseEntity<?> doEnsureMika(HttpServletRequest request, ReadContext ctx) {
        TaskActor actor = TaskActor.from(request);
        MikaInput req;
        try {
            byte[] rawBytes = request.getInputStream().readAllBytes();
            if (rawBytes.length == 0 || new String(rawBytes, java.nio.charset.StandardCharsets.UTF_8).isBlank()) {
                req = new MikaInput(null, null);
            } else {
                req = RequestJson.reader(MikaInput.class).readValue(rawBytes);
            }
        } catch (IOException e) {
            return error(400, "invalid request body");
        }

        try {
            SystemAgentLookup fast = lookupSystemAgent(ctx.workspaceId(), MIKA_KEY);
            UUID mikaId = null;
            boolean created = false;
            String onlineRuntimeStatus = null;

            if (fast != null) {
                if (fast.archivedAt() != null) {
                    return error(409,
                            "Mika is archived in this workspace; restore her from the Agents page to use her again");
                }
                mikaId = fast.id();
            } else {
                String rawRuntimeId = req == null || req.runtimeId() == null ? "" : req.runtimeId().strip();
                if (rawRuntimeId.isEmpty()) {
                    return error(400, "runtime_id is required");
                }
                UUID runtimeId = ReadContext.parseId(rawRuntimeId);
                if (runtimeId == null) {
                    return error(400, "invalid runtime_id");
                }
                RuntimeRow runtime = support.loadRuntime(ctx.workspaceId(), runtimeId);
                if (runtime == null) {
                    return error(404, "runtime not found");
                }
                if (!AgentMutationSupport.canUseRuntimeForAgent(runtime, ctx, actor)) {
                    return error(403, "you do not have access to this runtime");
                }
                String model = req == null || req.model() == null ? "" : req.model().strip();
                if ("qoder_cloud".equals(runtime.provider()) && !model.isEmpty()) {
                    return error(400,
                            "Qoder agents take skills, tools, credentials and model from the Qoder Agent; remove them from this agent");
                }
                String description = mikaDescriptionForUser(ctx.userId());

                record MikaTx(UUID id, boolean created, String runtimeStatus) {}
                MikaTx result = tx.execute(status -> {
                    jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended('mika:' || :ws::text, 0))")
                            .param("ws", ctx.workspaceId().toString())
                            .query((rs, i) -> 1)
                            .single();
                    SystemAgentLookup recheck = lookupSystemAgent(ctx.workspaceId(), MIKA_KEY);
                    if (recheck != null) {
                        if (recheck.archivedAt() != null) {
                            throw new HttpAbort(error(409,
                                    "Mika is archived in this workspace; restore her from the Agents page to use her again"));
                        }
                        return new MikaTx(recheck.id(), false, null);
                    }
                    if (!support.lockWorkspaceForShare(ctx.workspaceId())) {
                        throw new HttpAbort(error(404, "workspace not found"));
                    }
                    RuntimeRow lockedRt = support.lockRuntimeForAccessChange(ctx.workspaceId(), runtimeId);
                    if (lockedRt == null) {
                        throw new HttpAbort(error(404, "runtime not found"));
                    }
                    if (!AgentMutationSupport.canUseRuntimeForAgent(lockedRt, ctx, actor)) {
                        throw new HttpAbort(error(403, "you do not have access to this runtime"));
                    }
                    UUID createdId;
                    try {
                        createdId = jdbc.sql(CREATE_SYSTEM_USER_AGENT)
                                .param("workspace_id", ctx.workspaceId())
                                .param("name", "Mika")
                                .param("description", description)
                                .param("avatar_url", "")
                                .param("runtime_mode", lockedRt.runtimeMode())
                                .param("runtime_id", runtimeId)
                                .param("model", model)
                                .param("visibility", "workspace")
                                .param("permission_mode", AgentValidation.PERMISSION_PUBLIC_TO)
                                .param("max_concurrent_tasks", AgentValidation.DEFAULT_MAX_CONCURRENT_TASKS)
                                .param("owner_id", ctx.userId())
                                .param("system_key", MIKA_KEY)
                                .query(UUID.class)
                                .single();
                    } catch (DuplicateKeyException dup) {
                        throw new HttpAbort(error(409,
                                "an agent named Mika already exists in this workspace; rename it before creating Mika"));
                    }
                    support.replaceInvocationTargets(
                            createdId,
                            ctx.userId(),
                            List.of(new TargetSpec(AgentValidation.TARGET_WORKSPACE, ctx.workspaceId())));
                    return new MikaTx(createdId, true, lockedRt.status());
                });

                mikaId = result.id();
                created = result.created();
                onlineRuntimeStatus = result.runtimeStatus();
            }

            if (created) {
                support.reconcileStatusIfRuntimeOnline(mikaId, onlineRuntimeStatus);
                ProjectedPair broadcastPair = support.projectAgent(ctx, actor, mikaId, true, true);
                support.publishAgentEvent("agent:created", ctx, actor, broadcastPair.broadcast());
            }

            UUID finalMikaId = mikaId;
            ChatSessionRow session = tx.execute(status -> {
                jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended('mika-session:' || :ws::text || ':' || :u::text, 0))")
                        .param("ws", ctx.workspaceId().toString())
                        .param("u", ctx.userId().toString())
                        .query((rs, i) -> 1)
                        .single();
                if (!support.lockWorkspaceForShare(ctx.workspaceId())) {
                    throw new HttpAbort(error(404, "workspace not found"));
                }
                ChatSessionRow existingSession = jdbc.sql(GET_OLDEST_ACTIVE_CHAT_SESSION)
                        .param("workspace_id", ctx.workspaceId())
                        .param("creator_id", ctx.userId())
                        .param("agent_id", finalMikaId)
                        .query(AgentMutationController::mapChatSession)
                        .optional()
                        .orElse(null);
                if (existingSession == null) {
                    existingSession = jdbc.sql(CREATE_CHAT_SESSION)
                            .param("workspace_id", ctx.workspaceId())
                            .param("agent_id", finalMikaId)
                            .param("creator_id", ctx.userId())
                            .param("title", "")
                            .param("is_agent_intro", false)
                            .param("project_id", null, Types.OTHER)
                            .param("id", UuidV7.next())
                            .query(AgentMutationController::mapChatSession)
                            .single();
                }
                if (existingSession.explicitlyCreatedAt() == null) {
                    existingSession = jdbc.sql(MARK_CHAT_EXPLICIT)
                            .param("id", existingSession.id())
                            .query(AgentMutationController::mapChatSession)
                            .single();
                }
                return existingSession;
            });

            ProjectedPair projected = support.projectAgent(ctx, actor, finalMikaId, true, true);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("agent", projected.response());
            body.put("onboarding_session", session.toResponse());
            return ResponseEntity.status(created ? 201 : 200).body(body);
        } catch (HttpAbort e) {
            return e.response;
        } catch (DataAccessException | TransactionException e) {
            LOG.warn("ensure mika failed workspace_id={} error={}", ctx.workspaceId(), e.getMessage());
            return error(500, "failed to ensure Mika");
        }
    }

    private ResponseEntity<?> doUpdate(HttpServletRequest request, ReadContext ctx, String rawAgentId) {
        TaskActor actor = TaskActor.from(request);
        UUID agentId = ReadContext.parseId(rawAgentId);
        if (agentId == null) {
            return error(400, "invalid agent id");
        }
        StoredAgent existing = support.loadAgent(ctx.workspaceId(), agentId);
        if (existing == null) {
            return error(404, "agent not found");
        }
        if (!AgentMutationSupport.canManageAgent(ctx, actor, existing.ownerId())) {
            return error(403, "only the agent owner can manage this agent");
        }

        ObjectNode rawBody;
        UpdateInput req;
        try {
            byte[] rawBytes = request.getInputStream().readAllBytes();
            JsonNode tree = json.readTree(rawBytes);
            if (tree == null || !tree.isObject()) {
                return error(400, "invalid request body");
            }
            rawBody = (ObjectNode) tree;
            req = RequestJson.reader(UpdateInput.class).readValue(rawBytes);
        } catch (IOException e) {
            return error(400, "invalid request body");
        }

        if (rawBody.has("custom_env")) {
            return error(400, "custom_env cannot be modified via PUT /api/agents/{id}; use PUT /api/agents/{id}/env");
        }
        if (actor != null && (AgentValidation.hasTopLevelKeyIgnoreCase(rawBody, "mcp_config")
                || AgentValidation.hasTopLevelKeyIgnoreCase(rawBody, "custom_args"))) {
            return error(403, "agents may not modify custom_args or mcp_config");
        }

        try {
            String newName = null;
            if (rawBody.has("name") && !rawBody.get("name").isNull()) {
                newName = req.name() == null ? "" : req.name().strip();
                if (newName.isEmpty()) {
                    return error(400, "name cannot be empty");
                }
            }
            String newDescription = null;
            if (rawBody.has("description") && !rawBody.get("description").isNull()) {
                newDescription = AgentValidation.validateDescription(req.description());
            }
            String newInstructions = null;
            if (rawBody.has("instructions") && !rawBody.get("instructions").isNull()) {
                newInstructions = req.instructions() == null ? "" : req.instructions();
            }
            String newAvatarUrl = null;
            if (rawBody.has("avatar_url") && !rawBody.get("avatar_url").isNull()) {
                String rawAvatar = req.avatarUrl() == null ? "" : req.avatarUrl().strip();
                if (rawAvatar.isEmpty()) {
                    newAvatarUrl = "";
                } else {
                    Optional<String> accepted = avatars.accepted(
                            req.avatarUrl(), Objects.requireNonNullElse(existing.avatarUrl(), ""));
                    if (accepted.isEmpty()) {
                        return error(403,
                                "avatar_url must reference a standalone image upload, not a file attached to an issue, comment, or chat");
                    }
                    newAvatarUrl = accepted.get();
                }
            }

            String newToolDetailsVisibility = null;
            if (rawBody.has("tool_details_visibility") && !rawBody.get("tool_details_visibility").isNull()) {
                if (actor != null) {
                    return error(403, "only a person signed in to Multica can change tool call detail visibility");
                }
                if (!AgentValidation.validToolDetailsVisibility(req.toolDetailsVisibility())) {
                    return error(400, "tool_details_visibility must be 'everyone' or 'restricted'");
                }
                newToolDetailsVisibility = req.toolDetailsVisibility();
            }

            Integer newMaxConcurrentTasks = null;
            if (rawBody.has("max_concurrent_tasks") && !rawBody.get("max_concurrent_tasks").isNull()) {
                newMaxConcurrentTasks = AgentValidation.validateMaxConcurrentTasks(req.maxConcurrentTasks());
            }

            String newStartersJson = null;
            if (rawBody.has("conversation_starters") && !rawBody.get("conversation_starters").isNull()) {
                List<Starter> starters = AgentValidation.validateConversationStarters(req.conversationStarters());
                newStartersJson = json.writeValueAsString(starters);
            }

            String newRuntimeConfigJson = null;
            if (rawBody.has("runtime_config") && !rawBody.get("runtime_config").isNull()) {
                newRuntimeConfigJson = AgentValidation.preserveMaskedGatewayToken(
                        json, req.runtimeConfig(), existing.runtimeConfig());
            }

            boolean hasRuntimeId = rawBody.has("runtime_id") && !rawBody.get("runtime_id").isNull();
            UUID targetRuntimeId = existing.runtimeId();
            String targetRuntimeMode = null;
            String targetProvider = "";
            if (hasRuntimeId) {
                UUID parsedRt = ReadContext.parseId(req.runtimeId() == null ? "" : req.runtimeId().strip());
                if (parsedRt == null) {
                    return error(400, "invalid runtime_id");
                }
                RuntimeRow runtime = support.loadRuntime(ctx.workspaceId(), parsedRt);
                if (runtime == null) {
                    return error(400, "invalid runtime_id");
                }
                if (!AgentMutationSupport.canUseRuntimeForAgent(runtime, ctx, actor)) {
                    return error(403,
                            "this runtime is private; ask its owner to grant you access before moving agents onto it");
                }
                if ("private".equals(runtime.visibility())
                        && !AgentMutationSupport.runtimeAllowsUser(runtime, existing.ownerId())) {
                    return error(403, "this runtime is private; its owner must grant the agent owner access");
                }
                targetRuntimeId = runtime.id();
                targetRuntimeMode = runtime.runtimeMode();
                targetProvider = runtime.provider();
            } else if (existing.runtimeId() != null) {
                RuntimeRow cur = support.loadRuntime(ctx.workspaceId(), existing.runtimeId());
                if (cur != null) {
                    targetProvider = cur.provider();
                }
            }

            List<String> restoredCustomArgs = null;
            AgentSecretCodec.Columns customArgsCols = new AgentSecretCodec.Columns(null, null);
            if (rawBody.has("custom_args") && !rawBody.get("custom_args").isNull()) {
                List<String> storedArgs;
                try {
                    storedArgs = support.readCustomArgs(existing);
                } catch (DataKeyException e) {
                    return error(500, "failed to read existing custom_args");
                }
                restoredCustomArgs = AgentArgsMasker.restoreMaskedArgs(req.customArgs(), storedArgs);
                if (AgentArgsMasker.hasMaskedValue(restoredCustomArgs)) {
                    return error(400,
                            "custom_args: \"****\" is a redaction placeholder; enter the real argument value or keep the argument unchanged");
                }
                try {
                    customArgsCols = support.sealCustomArgs(
                            ctx.workspaceId(), json.writeValueAsString(restoredCustomArgs));
                } catch (DataKeyException e) {
                    return error(500, "failed to encrypt agent settings");
                }
            }

            boolean hasMcpConfig = rawBody.has("mcp_config");
            boolean shouldClearMcpConfig = hasMcpConfig && rawBody.get("mcp_config").isNull();
            boolean setMcpConfig = false;
            String incomingMcpJson = null;
            AgentSecretCodec.Columns mcpCols = new AgentSecretCodec.Columns(null, null);
            if (hasMcpConfig && !shouldClearMcpConfig) {
                if (!rawBody.get("mcp_config").isObject()) {
                    return error(400, "mcp_config must be a JSON object");
                }
                incomingMcpJson = json.writeValueAsString(rawBody.get("mcp_config"));
                setMcpConfig = true;
                try {
                    mcpCols = support.sealMcpConfig(ctx.workspaceId(), incomingMcpJson);
                } catch (DataKeyException e) {
                    return error(500, "failed to encrypt agent settings");
                }
            }

            boolean runtimeChange = newRuntimeConfigJson != null || hasRuntimeId;
            if (runtimeChange
                    || restoredCustomArgs != null
                    || hasMcpConfig
                    || rawBody.has("model")
                    || rawBody.has("thinking_level")
                    || rawBody.has("service_tier")) {
                if (targetProvider.isEmpty()) {
                    return error(400, "cannot resolve agent runtime");
                }
                if (restoredCustomArgs != null || hasRuntimeId) {
                    List<String> effectiveArgs;
                    if (restoredCustomArgs != null) {
                        effectiveArgs = restoredCustomArgs;
                    } else {
                        try {
                            effectiveArgs = support.readCustomArgs(existing);
                        } catch (DataKeyException e) {
                            return error(500, "failed to read existing custom_args");
                        }
                    }
                    AgentValidation.validateCustomArgs(targetProvider, effectiveArgs);
                }
                if ("qoder_cloud".equals(targetProvider)) {
                    if (runtimeChange) {
                        String rcRaw = newRuntimeConfigJson != null ? newRuntimeConfigJson : existing.runtimeConfig();
                        AgentValidation.validateQoderAgentConfig(
                                rcRaw == null || rcRaw.isBlank() ? null : json.readTree(rcRaw));
                    }
                    Map<String, String> envMap;
                    List<String> argsList;
                    String mcpRaw;
                    try {
                        envMap = support.readCustomEnv(existing);
                        argsList = restoredCustomArgs != null ? restoredCustomArgs : support.readCustomArgs(existing);
                        mcpRaw = hasMcpConfig ? incomingMcpJson : support.readMcpConfig(existing);
                    } catch (DataKeyException e) {
                        return error(500, "failed to read agent settings");
                    }
                    int skillCount = hasRuntimeId ? support.countAgentSkills(existing.id()) : 0;
                    String effModel = rawBody.has("model") && !rawBody.get("model").isNull()
                            ? Objects.requireNonNullElse(req.model(), "")
                            : Objects.requireNonNullElse(existing.model(), "");
                    String effThinking = rawBody.has("thinking_level") && !rawBody.get("thinking_level").isNull()
                            ? Objects.requireNonNullElse(req.thinkingLevel(), "")
                            : Objects.requireNonNullElse(existing.thinkingLevel(), "");
                    String effTier = rawBody.has("service_tier") && !rawBody.get("service_tier").isNull()
                            ? Objects.requireNonNullElse(req.serviceTier(), "")
                            : Objects.requireNonNullElse(existing.serviceTier(), "");
                    AgentValidation.validateQoderOverrides(
                            skillCount, envMap.size(), argsList.size(), mcpRaw, effModel, effThinking, effTier);
                }
            }

            boolean hasPermissionMode = rawBody.has("permission_mode");
            boolean hasTargets = rawBody.has("invocation_targets");
            boolean hasLegacyVisibility = rawBody.has("visibility") && !rawBody.get("visibility").isNull();
            boolean permissionTouched = hasPermissionMode || hasTargets || hasLegacyVisibility;
            boolean replacePermissionTargets = false;
            boolean invocationAddition = false;
            ResolvedPermission resolvedPerm = null;
            String newPermissionMode = null;
            String newVisibility = null;

            if (permissionTouched) {
                boolean isAgentOwner = AgentMutationSupport.requestRepresentsUser(ctx, actor, existing.ownerId());
                boolean machine = actor != null;
                List<TargetSpec> currentTargets = support.listInvocationTargets(existing.id());
                if (!isAgentOwner || machine) {
                    boolean changed = permissionInputChangesAgent(
                            existing, currentTargets, req, hasPermissionMode, hasTargets, hasLegacyVisibility);
                    if (changed && machine) {
                        return error(403,
                                "access (permission_mode / invocation_targets) can only be changed by a person, not by an agent run");
                    }
                    if (changed) {
                        return error(403,
                                "only the agent owner can change access (permission_mode / invocation_targets)");
                    }
                } else {
                    resolvedPerm = AgentValidation.parsePermissionInput(
                                    ctx.workspaceId(),
                                    req.permissionMode(),
                                    req.invocationTargets(),
                                    hasPermissionMode,
                                    hasTargets,
                                    hasLegacyVisibility ? req.visibility() : null)
                            .orElse(null);
                    if (resolvedPerm != null) {
                        replacePermissionTargets = true;
                        newPermissionMode = resolvedPerm.mode();
                        newVisibility = resolvedPerm.legacyVisibility();
                        invocationAddition = AgentValidation.agentInvocationMembersAdds(
                                existing.permissionMode(), currentTargets, resolvedPerm);
                    }
                }
            }

            String newStatus = (rawBody.has("status") && !rawBody.get("status").isNull()) ? req.status() : null;

            String newModel = null;
            if (rawBody.has("model") && !rawBody.get("model").isNull()) {
                newModel = Objects.requireNonNullElse(req.model(), "");
            } else if (hasRuntimeId
                    && existing.model() != null
                    && AgentValidation.modelKnownIncompatibleWithProvider(targetProvider, existing.model())) {
                newModel = "";
            }
            String effectiveModel = newModel != null ? newModel : Objects.requireNonNullElse(existing.model(), "");

            boolean shouldClearThinkingLevel = false;
            String newThinkingLevel = null;
            if (rawBody.has("thinking_level") && !rawBody.get("thinking_level").isNull()) {
                String val = Objects.requireNonNullElse(req.thinkingLevel(), "");
                if (val.isEmpty()) {
                    shouldClearThinkingLevel = true;
                } else {
                    if (targetProvider.isEmpty()) {
                        return error(500, "failed to resolve runtime for thinking_level validation");
                    }
                    if (!AgentValidation.isKnownThinkingValue(targetProvider, val)) {
                        return error(400, AgentValidation.thinkingLevelRejection(targetProvider, val));
                    }
                    if (AgentValidation.usesAcpCatalogThinking(targetProvider)
                            && AgentValidation.isAmbiguousAcpProvider(targetProvider)) {
                        return error(400, AgentValidation.thinkingCapabilityUnknownRejection(targetProvider));
                    }
                    newThinkingLevel = val;
                }
            } else if (hasRuntimeId && existing.thinkingLevel() != null && !existing.thinkingLevel().isEmpty()) {
                if (targetProvider.isEmpty()) {
                    return error(500, "failed to resolve runtime for thinking_level validation");
                }
                if (!AgentValidation.isKnownThinkingValue(targetProvider, existing.thinkingLevel())) {
                    return error(400,
                            AgentValidation.existingThinkingLevelRejection(targetProvider, existing.thinkingLevel()));
                }
                if (AgentValidation.usesAcpCatalogThinking(targetProvider)
                        && AgentValidation.isAmbiguousAcpProvider(targetProvider)) {
                    return error(400, AgentValidation.existingThinkingCapabilityUnknownRejection(
                            targetProvider, existing.thinkingLevel()));
                }
            }

            String effectiveThinking = shouldClearThinkingLevel
                    ? ""
                    : (newThinkingLevel != null
                            ? newThinkingLevel
                            : Objects.requireNonNullElse(existing.thinkingLevel(), ""));
            if (!effectiveThinking.isEmpty()
                    && effectiveModel.strip().isEmpty()
                    && AgentValidation.thinkingLevelRejectedWithoutModel(targetProvider)) {
                return error(400, "thinking_level requires an explicit model for runtime \"" + targetProvider + "\"");
            }

            boolean shouldClearServiceTier = false;
            String newServiceTier = null;
            if (rawBody.has("service_tier") && !rawBody.get("service_tier").isNull()) {
                String val = Objects.requireNonNullElse(req.serviceTier(), "");
                if (val.isEmpty()) {
                    shouldClearServiceTier = true;
                } else {
                    if (targetProvider.isEmpty()) {
                        return error(500, "failed to resolve runtime for service_tier validation");
                    }
                    if (!AgentValidation.isKnownServiceTier(targetProvider, val)) {
                        return error(400, "service_tier \"" + val + "\" is not a recognised value for runtime \""
                                + targetProvider + "\"");
                    }
                    newServiceTier = val;
                }
            } else if (hasRuntimeId && existing.serviceTier() != null && !existing.serviceTier().isEmpty()) {
                if (targetProvider.isEmpty()) {
                    return error(500, "failed to resolve runtime for service_tier validation");
                }
                if (!AgentValidation.isKnownServiceTier(targetProvider, existing.serviceTier())) {
                    return error(400, "existing service_tier \"" + existing.serviceTier()
                            + "\" is not valid for runtime \"" + targetProvider
                            + "\"; pass service_tier=\"\" to clear or set a value valid for the new runtime");
                }
            }

            boolean shouldClearComposioAllowlist = false;
            List<String> newComposioAllowlist = null;
            if (rawBody.has("composio_toolkit_allowlist")) {
                boolean isAgentOwner = AgentMutationSupport.requestRepresentsUser(ctx, actor, existing.ownerId());
                if (support.composioMcpAppsEnabled() && isAgentOwner) {
                    if (rawBody.get("composio_toolkit_allowlist").isNull()) {
                        shouldClearComposioAllowlist = true;
                    } else {
                        newComposioAllowlist = AgentValidation.normalizeComposioToolkitAllowlist(
                                req.composioToolkitAllowlist());
                    }
                }
            }

            PaidFeatureCheck paidCheck = null;
            if (invocationAddition) {
                paidCheck = entitlements.checkPaidFeature(
                        ctx.workspaceId(), FeatureName.AGENT_INVOCATION_MEMBERS, "add_members");
                if (paidCheck.rejected()) {
                    return paidCheck.rejectionResponse();
                }
            }

            final String fName = newName;
            final String fDesc = newDescription;
            final String fInstr = newInstructions;
            final String fAvatar = newAvatarUrl;
            final String fRtConfig = newRuntimeConfigJson;
            final UUID fTargetRtId = hasRuntimeId ? targetRuntimeId : null;
            final String fTargetRtMode = targetRuntimeMode;
            final String fVisibility = newVisibility;
            final String fPermMode = newPermissionMode;
            final String fStatus = newStatus;
            final Integer fMaxConc = newMaxConcurrentTasks;
            final AgentSecretCodec.Columns fArgsCols = customArgsCols;
            final boolean fSetMcp = setMcpConfig;
            final AgentSecretCodec.Columns fMcpCols = mcpCols;
            final String fModel = newModel;
            final String fThinking = newThinkingLevel;
            final String fTier = newServiceTier;
            final String fStarters = newStartersJson;
            final List<String> fAllowlist = newComposioAllowlist;
            final String fToolVis = newToolDetailsVisibility;
            final boolean fClearMcp = shouldClearMcpConfig;
            final boolean fClearThinking = shouldClearThinkingLevel;
            final boolean fClearTier = shouldClearServiceTier;
            final boolean fClearAllow = shouldClearComposioAllowlist;
            final boolean fReplaceTargets = replacePermissionTargets;
            final ResolvedPermission fResolvedPerm = resolvedPerm;

            UUID pendingMovedTo = tx.execute(status -> {
                UUID moved = null;
                String lockedMode = fTargetRtMode;
                if (fTargetRtId != null) {
                    if (!support.lockWorkspaceForShare(ctx.workspaceId())) {
                        throw new HttpAbort(error(404, "workspace not found"));
                    }
                    RuntimeRow lockedRt = support.lockRuntimeForAccessChange(ctx.workspaceId(), fTargetRtId);
                    if (lockedRt == null) {
                        throw new HttpAbort(error(400, "invalid runtime_id"));
                    }
                    if (!AgentMutationSupport.canUseRuntimeForAgent(lockedRt, ctx, actor)) {
                        throw new HttpAbort(error(403,
                                "this runtime is private; ask its owner to grant you access before moving agents onto it"));
                    }
                    if ("private".equals(lockedRt.visibility())
                            && !AgentMutationSupport.runtimeAllowsUser(lockedRt, existing.ownerId())) {
                        throw new HttpAbort(error(403, "the agent owner does not have access to this runtime"));
                    }
                    lockedMode = lockedRt.runtimeMode();
                    StoredAgent lockedAgent = support.loadAgentForUpdate(ctx.workspaceId(), existing.id());
                    if (lockedAgent == null) {
                        throw new HttpAbort(error(404, "agent not found"));
                    }
                    if (!fTargetRtId.equals(lockedAgent.runtimeId())) {
                        Boolean fenceOk = jdbc.sql(REASSIGN_PENDING_TASKS)
                                .param("agent_id", existing.id())
                                .param("new_runtime_id", fTargetRtId)
                                .query((rs, i) -> rs.getBoolean("fence_ok"))
                                .single();
                        if (!Boolean.TRUE.equals(fenceOk)) {
                            throw new HttpAbort(error(409,
                                    "the agent or runtime was removed while switching runtimes"));
                        }
                        moved = fTargetRtId;
                    }
                }

                jdbc.sql(UPDATE_AGENT)
                        .param("id", existing.id())
                        .param("name", fName)
                        .param("description", fDesc)
                        .param("avatar_url", fAvatar)
                        .param("runtime_config", fRtConfig, Types.OTHER)
                        .param("runtime_mode", lockedMode)
                        .param("runtime_id", fTargetRtId, Types.OTHER)
                        .param("visibility", fVisibility)
                        .param("permission_mode", fPermMode)
                        .param("status", fStatus)
                        .param("max_concurrent_tasks", fMaxConc, Types.INTEGER)
                        .param("instructions", fInstr)
                        .param("custom_args", fArgsCols.plainJson(), Types.OTHER)
                        .param("custom_args_sealed", fArgsCols.sealed(), Types.BINARY)
                        .param("set_mcp_config", fSetMcp)
                        .param("mcp_config", fMcpCols.plainJson(), Types.OTHER)
                        .param("mcp_config_sealed", fMcpCols.sealed(), Types.BINARY)
                        .param("model", fModel)
                        .param("thinking_level", fThinking)
                        .param("service_tier", fTier)
                        .param("conversation_starters", fStarters, Types.OTHER)
                        .param("composio_toolkit_allowlist",
                                fAllowlist == null ? null : new SqlArrayValue("text", fAllowlist.toArray()),
                                Types.ARRAY)
                        .param("tool_details_visibility", fToolVis)
                        .query(UUID.class)
                        .single();

                if (fClearMcp) {
                    jdbc.sql(CLEAR_MCP).param("id", existing.id()).query(UUID.class).single();
                }
                if (fClearThinking) {
                    jdbc.sql(CLEAR_THINKING).param("id", existing.id()).query(UUID.class).single();
                }
                if (fClearTier) {
                    jdbc.sql(CLEAR_SERVICE_TIER).param("id", existing.id()).query(UUID.class).single();
                }
                if (fClearAllow) {
                    jdbc.sql(CLEAR_ALLOWLIST).param("id", existing.id()).query(UUID.class).single();
                    support.syncAgentAppsFromAllowlist(ctx.workspaceId(), existing.id(), ctx.userId(), List.of());
                } else if (fAllowlist != null) {
                    support.syncAgentAppsFromAllowlist(ctx.workspaceId(), existing.id(), ctx.userId(), fAllowlist);
                }
                if (fReplaceTargets && fResolvedPerm != null) {
                    support.replaceInvocationTargets(existing.id(), ctx.userId(), fResolvedPerm.targets());
                }
                return moved;
            });

            if (paidCheck != null && paidCheck.allowed()) {
                entitlements.recordFeatureAttempt(
                        ctx.workspaceId(), FeatureName.AGENT_INVOCATION_MEMBERS, "add_members", paidCheck.decision());
            }

            if (wakeups != null) {
                if (pendingMovedTo != null) {
                    wakeups.notifyRuntimeMayHaveWork(pendingMovedTo);
                } else if (newMaxConcurrentTasks != null
                        && newMaxConcurrentTasks != existing.maxConcurrentTasks()
                        && targetRuntimeId != null) {
                    wakeups.notifyRuntimeMayHaveWork(targetRuntimeId);
                }
            }

            ProjectedPair projected = support.projectAgent(ctx, actor, existing.id(), true, true);
            support.publishAgentEvent("agent:status", ctx, actor, projected.broadcast());
            return ResponseEntity.ok(projected.response());
        } catch (ValidationException e) {
            return error(e.status(), e.getMessage());
        } catch (HttpAbort e) {
            return e.response;
        } catch (DuplicateKeyException e) {
            String dupName = req.name() == null ? "" : req.name().strip();
            return error(409, "an agent named \"" + dupName + "\" already exists in this workspace");
        } catch (DataAccessException | TransactionException | IOException e) {
            LOG.warn("update agent failed agent_id={} error={}", agentId, e.getMessage());
            return error(500, "failed to update agent");
        }
    }

    private ResponseEntity<?> doArchive(HttpServletRequest request, ReadContext ctx, String rawAgentId) {
        TaskActor actor = TaskActor.from(request);
        UUID agentId = ReadContext.parseId(rawAgentId);
        if (agentId == null) {
            return error(400, "invalid agent id");
        }
        StoredAgent agent = support.loadAgent(ctx.workspaceId(), agentId);
        if (agent == null) {
            return error(404, "agent not found");
        }
        if (!AgentMutationSupport.canManageAgent(ctx, actor, agent.ownerId())) {
            return error(403, "only the agent owner can manage this agent");
        }
        if (agent.archivedAt() != null) {
            return error(409, "agent is already archived");
        }
        if (agent.systemKey() != null && !agent.systemKey().isEmpty() && !MIKA_KEY.equals(agent.systemKey())) {
            return error(400, "this agent is built into Multica and cannot be archived");
        }

        try {
            jdbc.sql(ARCHIVE_AGENT)
                    .param("id", agent.id())
                    .param("archived_by", ctx.userId())
                    .query(UUID.class)
                    .single();
        } catch (DataAccessException e) {
            LOG.warn("archive agent failed agent_id={} error={}", agentId, e.getMessage());
            return error(500, "failed to archive agent");
        }

        try {
            taskQueue.cancelTasksForAgent(agent.id());
        } catch (RuntimeException e) {
            LOG.warn("cancel agent tasks on archive failed agent_id={} error={}", agentId, e.getMessage());
        }

        try {
            // Archive response attaches skills without invocation target enrichment, matching Go & RestoreAgent.
            ProjectedPair projected = support.projectAgent(ctx, actor, agent.id(), false, true);
            support.publishAgentEvent("agent:archived", ctx, actor, projected.broadcast());
            return ResponseEntity.ok(projected.response());
        } catch (DataAccessException e) {
            return error(500, "failed to load agent skills");
        }
    }

    private ResponseEntity<?> doCancelTasks(HttpServletRequest request, ReadContext ctx, String rawAgentId) {
        TaskActor actor = TaskActor.from(request);
        UUID agentId = ReadContext.parseId(rawAgentId);
        if (agentId == null) {
            return error(400, "invalid agent id");
        }
        StoredAgent agent = support.loadAgent(ctx.workspaceId(), agentId);
        if (agent == null) {
            return error(404, "agent not found");
        }
        if (!AgentMutationSupport.canManageAgent(ctx, actor, agent.ownerId())) {
            return error(403, "only the agent owner can manage this agent");
        }
        try {
            int cancelled = taskQueue.cancelTasksForAgent(agent.id()).size();
            return ResponseEntity.ok(Map.of("cancelled", cancelled));
        } catch (RuntimeException e) {
            LOG.warn("cancel agent tasks failed agent_id={} error={}", agentId, e.getMessage());
            return error(500, "failed to cancel agent tasks");
        }
    }

    private List<UUID> parseAndVerifySkillIds(UUID workspaceId, List<String> rawSkillIds) {
        if (rawSkillIds == null || rawSkillIds.isEmpty()) {
            return List.of();
        }
        Set<UUID> unique = new LinkedHashSet<>();
        for (String raw : rawSkillIds) {
            UUID id = ReadContext.parseId(raw == null ? "" : raw.strip());
            if (id == null) {
                throw new ValidationException("invalid skill_id");
            }
            unique.add(id);
        }
        for (UUID skillId : unique) {
            boolean exists = jdbc.sql("SELECT id FROM skill WHERE id = :id AND workspace_id = :workspace_id")
                    .param("id", skillId)
                    .param("workspace_id", workspaceId)
                    .query(UUID.class)
                    .optional()
                    .isPresent();
            if (!exists) {
                throw new ValidationException(404, "skill not found");
            }
        }
        return List.copyOf(unique);
    }

    private boolean permissionInputChangesAgent(
            StoredAgent existing,
            List<TargetSpec> currentTargets,
            UpdateInput req,
            boolean hasPermissionMode,
            boolean hasTargets,
            boolean hasLegacyVisibility) {
        if (!hasPermissionMode && !hasTargets) {
            if (!hasLegacyVisibility) {
                return false;
            }
            String submitted = "workspace".equals(req.visibility()) ? "workspace" : "private";
            return !submitted.equals(
                    AgentValidation.deriveLegacyVisibility(existing.permissionMode(), currentTargets));
        }
        Optional<ResolvedPermission> parsed;
        try {
            parsed = AgentValidation.parsePermissionInput(
                    existing.workspaceId(),
                    req.permissionMode(),
                    req.invocationTargets(),
                    hasPermissionMode,
                    hasTargets,
                    hasLegacyVisibility ? req.visibility() : null);
        } catch (ValidationException invalid) {
            return false;
        }
        if (parsed.isEmpty()) {
            return false;
        }
        return !AgentValidation.samePermission(existing.permissionMode(), currentTargets, parsed.get());
    }

    private SystemAgentLookup lookupSystemAgent(UUID workspaceId, String systemKey) {
        return jdbc.sql(GET_AGENT_BY_SYSTEM_KEY)
                .param("workspace_id", workspaceId)
                .param("system_key", systemKey)
                .query((rs, i) -> new SystemAgentLookup(
                        rs.getObject("id", UUID.class),
                        rs.getTimestamp("archived_at")))
                .optional()
                .orElse(null);
    }

    private String mikaDescriptionForUser(UUID userId) {
        String lang = jdbc.sql("SELECT language FROM \"user\" WHERE id = :id")
                .param("id", userId)
                .query(String.class)
                .optional()
                .orElse("");
        if (lang != null) {
            String lower = lang.strip().toLowerCase(Locale.ROOT);
            if (lower.startsWith("zh")) {
                return MIKA_DESCRIPTIONS.get("zh");
            }
            if (lower.startsWith("ko")) {
                return MIKA_DESCRIPTIONS.get("ko");
            }
            if (lower.startsWith("ja")) {
                return MIKA_DESCRIPTIONS.get("ja");
            }
        }
        return MIKA_DESCRIPTIONS.get("en");
    }

    private static ChatSessionRow mapChatSession(ResultSet rs, int row) throws SQLException {
        return new ChatSessionRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("agent_id", UUID.class),
                rs.getObject("creator_id", UUID.class),
                rs.getObject("project_id", UUID.class),
                rs.getString("title"),
                rs.getString("status"),
                rs.getTimestamp("pinned_at") != null,
                rs.getTimestamp("explicitly_created_at"),
                ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")));
    }
}
