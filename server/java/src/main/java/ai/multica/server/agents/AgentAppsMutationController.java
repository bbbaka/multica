package ai.multica.server.agents;

import static ai.multica.server.agents.AgentMutationSupport.error;

import ai.multica.server.RequestJson;
import ai.multica.server.agents.AgentMutationSupport.ExistingAppRow;
import ai.multica.server.agents.AgentMutationSupport.StoredAgent;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.FeatureName;
import ai.multica.server.cloud.PaidFeatureCheck;
import ai.multica.server.config.PublicFeatureFlags;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.Array;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Human-only {@code PUT /api/agents/{id}/apps} endpoint replacing an agent's
 * connected app bindings and syncing {@code composio_toolkit_allowlist}.
 */
@RestController
class AgentAppsMutationController {
    private static final Logger LOG = LoggerFactory.getLogger(AgentAppsMutationController.class);

    private static final Pattern SLUG_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9_-]{0,63}$");
    private static final Set<String> CURATED_SLUGS = Set.of(
            "gmail", "googlecalendar", "outlook", "slack", "notion", "googledrive",
            "googledocs", "googlesheets", "confluence", "linear", "jira", "asana",
            "figma", "mobbin", "feishu", "sentry", "posthog", "hubspot", "zendesk",
            "intercom", "stripe", "airtable");

    private static final SqlcQueries APPS = SqlcQueries.load("connected_apps.sql");
    private static final String WORKSPACE_SETTING = APPS.statement("GetWorkspaceAppSetting", "workspace_id");
    private static final String DELETE_EXCEPT = APPS.statement("DeleteAgentAppsExcept", "agent_id");
    private static final String UPSERT_APP =
            APPS.statement("UpsertAgentApp", "workspace_id", "agent_id", "toolkit_slug",
                    "account_scope", "level", "created_by");
    private static final String SYNC_ALLOWLIST = APPS.statement("SetAgentComposioToolkitAllowlist", "id");

    private final WorkspaceAccess workspaceAccess;
    private final AgentMutationSupport support;
    private final JdbcClient jdbc;
    private final EntitlementClient entitlements;
    private final Environment environment;
    private final TransactionTemplate tx;

    AgentAppsMutationController(
            WorkspaceAccess workspaceAccess,
            AgentMutationSupport support,
            JdbcClient jdbc,
            EntitlementClient entitlements,
            Environment environment,
            PlatformTransactionManager transactionManager) {
        this.workspaceAccess = workspaceAccess;
        this.support = support;
        this.jdbc = jdbc;
        this.entitlements = entitlements;
        this.environment = environment;
        this.tx = new TransactionTemplate(transactionManager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    }

    private record AppInput(String toolkitSlug, String accountScope, String level) {}

    private record PutAppsBody(List<AppInput> apps) {}

    private record ValidatedApp(String slug, String scope, String level) {}

    private record WorkspaceCatalog(String mode, Set<String> allowed) {
        boolean allows(String slug) {
            return switch (mode) {
                case "curated" -> CURATED_SLUGS.contains(slug);
                case "custom" -> allowed.contains(slug);
                default -> true;
            };
        }
    }

    private record AgentAppResponse(UUID agentId, String toolkitSlug, String accountScope, String level) {}

    // Intentionally unmarked with @TaskPermission so Authentication rejects mat_ task tokens.
    @PutMapping("/api/agents/{id}/apps")
    ResponseEntity<?> putApps(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "agent-catalog-detail", id, ctx -> {
            if (TaskActor.from(request) != null) {
                return error(403, "agent tokens cannot access this endpoint");
            }
            if (!appsConfigured(environment)) {
                return ResponseEntity.status(403).body(Map.of(
                        "code", "apps_not_configured",
                        "error", "connected apps are not configured"));
            }
            return doPutApps(request, ctx, id);
        });
    }

    static boolean appsConfigured(Environment env) {
        if (env.getProperty("COMPOSIO_API_KEY", "").isBlank()
                || (env.getProperty("COMPOSIO_STATE_SECRET", "").isBlank()
                        && env.getProperty("JWT_SECRET", "").isBlank())) {
            return false;
        }
        try {
            return PublicFeatureFlags.composioMcpApps(env)
                    && List.of("COMPOSIO_CALLBACK_BASE_URL", "MULTICA_PUBLIC_URL", "MULTICA_APP_URL", "FRONTEND_ORIGIN")
                            .stream()
                            .anyMatch(name -> !env.getProperty(name, "").strip().replaceFirst("/+$", "").isEmpty());
        } catch (IOException e) {
            return false;
        }
    }

    private ResponseEntity<?> doPutApps(HttpServletRequest request, ReadContext ctx, String rawAgentId) {
        UUID agentId = ReadContext.parseId(rawAgentId);
        if (agentId == null) {
            return error(400, "invalid agent id");
        }
        StoredAgent agent = support.loadAgent(ctx.workspaceId(), agentId);
        if (agent == null) {
            return error(404, "agent not found");
        }
        if (!AgentMutationSupport.canManageAgent(ctx, null, agent.ownerId())) {
            return error(403, "only the agent owner can manage this agent");
        }

        PutAppsBody body;
        try {
            body = RequestJson.read(request, PutAppsBody.class);
        } catch (IOException e) {
            return error(400, "invalid body");
        }
        List<AppInput> rawApps = body == null || body.apps() == null ? List.of() : body.apps();

        try {
            Map<String, ExistingAppRow> prevBySlug = new HashMap<>();
            for (ExistingAppRow row : support.listAgentApps(agent.id())) {
                prevBySlug.put(row.toolkitSlug(), row);
            }
            WorkspaceCatalog catalog = loadWorkspaceCatalog(ctx.workspaceId());
            boolean isAdmin = AgentMutationSupport.isManager(ctx);

            Map<String, ValidatedApp> wantedBySlug = new LinkedHashMap<>();
            List<ValidatedApp> orderedWanted = new ArrayList<>();
            String teamAppAddOp = "";

            for (AppInput item : rawApps) {
                String slug = item == null || item.toolkitSlug() == null
                        ? ""
                        : item.toolkitSlug().strip().toLowerCase(Locale.ROOT);
                String scope = item == null || item.accountScope() == null ? "" : item.accountScope();
                String level = item == null || item.level() == null || item.level().isEmpty()
                        ? "write"
                        : item.level();
                if (!SLUG_PATTERN.matcher(slug).matches()
                        || !validScope(scope)
                        || !validLevel(level)
                        || wantedBySlug.containsKey(slug)) {
                    return error(400, "invalid app");
                }
                if ("team".equals(scope) && "feishu".equals(slug)) {
                    return error(400, "Feishu / Lark supports personal accounts only");
                }
                ExistingAppRow prev = prevBySlug.get(slug);
                if (prev == null && !catalog.allows(slug)) {
                    return error(403, "app is not enabled in this workspace");
                }
                if ("team".equals(scope) && !isAdmin
                        && (prev == null || !"team".equals(prev.accountScope()) || !level.equals(prev.level()))) {
                    return error(403, "only workspace admins can assign team app accounts");
                }
                String op = classifyTeamAppAddition(prev, scope, level);
                if (teamAppAddOp.isEmpty() && !op.isEmpty()) {
                    teamAppAddOp = op;
                }
                ValidatedApp validated = new ValidatedApp(slug, scope, level);
                wantedBySlug.put(slug, validated);
                orderedWanted.add(validated);
            }

            if (!isAdmin) {
                for (ExistingAppRow prev : prevBySlug.values()) {
                    if (!"team".equals(prev.accountScope())) {
                        continue;
                    }
                    ValidatedApp next = wantedBySlug.get(prev.toolkitSlug());
                    if (next == null || !"team".equals(next.scope())) {
                        return error(403, "only workspace admins can remove team app accounts");
                    }
                }
            }

            PaidFeatureCheck paidCheck = null;
            if (!teamAppAddOp.isEmpty()) {
                paidCheck = entitlements.checkPaidFeature(
                        ctx.workspaceId(), FeatureName.TEAM_APP_ACCOUNTS, teamAppAddOp);
                if (paidCheck.rejected()) {
                    return paidCheck.rejectionResponse();
                }
            }

            List<String> sortedSlugs = new ArrayList<>(wantedBySlug.keySet());
            Collections.sort(sortedSlugs);

            List<AgentAppResponse> saved = tx.execute(status -> {
                jdbc.sql(DELETE_EXCEPT)
                        .param("agent_id", agent.id())
                        .param("keep", new SqlArrayValue("text", sortedSlugs.toArray()))
                        .update();
                List<AgentAppResponse> out = new ArrayList<>(orderedWanted.size());
                for (ValidatedApp app : orderedWanted) {
                    AgentAppResponse row = jdbc.sql(UPSERT_APP)
                            .param("workspace_id", ctx.workspaceId())
                            .param("agent_id", agent.id())
                            .param("toolkit_slug", app.slug())
                            .param("account_scope", app.scope())
                            .param("level", app.level())
                            .param("created_by", ctx.userId(), Types.OTHER)
                            .query((rs, i) -> new AgentAppResponse(
                                    rs.getObject("agent_id", UUID.class),
                                    rs.getString("toolkit_slug"),
                                    rs.getString("account_scope"),
                                    rs.getString("level")))
                            .single();
                    out.add(row);
                }
                jdbc.sql(SYNC_ALLOWLIST)
                        .param("id", agent.id())
                        .param("slugs", new SqlArrayValue("text", sortedSlugs.toArray()))
                        .update();
                return out;
            });

            if (paidCheck != null && paidCheck.allowed()) {
                entitlements.recordFeatureAttempt(
                        ctx.workspaceId(), FeatureName.TEAM_APP_ACCOUNTS, teamAppAddOp, paidCheck.decision());
            }

            return ResponseEntity.ok(Map.of("apps", saved));
        } catch (DataAccessException | TransactionException e) {
            LOG.warn("update agent apps failed agent_id={} error={}", agentId, e.getMessage());
            return error(500, "failed to update agent apps");
        }
    }

    private WorkspaceCatalog loadWorkspaceCatalog(UUID workspaceId) {
        return jdbc.sql(WORKSPACE_SETTING)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> {
                    String mode = rs.getString("catalog_mode");
                    Set<String> allowed = new HashSet<>();
                    Array arr = rs.getArray("allowed_toolkits");
                    if (arr != null) {
                        try {
                            String[] slugs = (String[]) arr.getArray();
                            if (slugs != null) {
                                allowed.addAll(Arrays.asList(slugs));
                            }
                        } finally {
                            arr.free();
                        }
                    }
                    return new WorkspaceCatalog(mode == null ? "all" : mode, Set.copyOf(allowed));
                })
                .optional()
                .orElseGet(() -> new WorkspaceCatalog("all", Set.of()));
    }

    private static boolean validScope(String scope) {
        return "team".equals(scope) || "personal".equals(scope);
    }

    private static boolean validLevel(String level) {
        return "read".equals(level) || "confirm_writes".equals(level) || "write".equals(level);
    }

    private static int levelRank(String level) {
        return "read".equals(level) ? 0 : 1;
    }

    private static String classifyTeamAppAddition(ExistingAppRow prev, String scope, String level) {
        if (!"team".equals(scope)) {
            return "";
        }
        if (prev == null || !"team".equals(prev.accountScope())) {
            return "add_agent_team_app";
        }
        if (levelRank(level) > levelRank(prev.level())) {
            return "raise_agent_team_level";
        }
        return "";
    }
}
