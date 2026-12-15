package ai.multica.server.channels;

import ai.multica.server.UuidV7;
import ai.multica.server.channels.ChannelCryptoSupport.ChannelApiException;
import ai.multica.server.channels.ChannelCryptoSupport.SecretBox;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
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
 * Implements the 5 account-scoped channel binding redeem routes and the 25 workspace-scoped
 * channel installation, group discovery, scan-install, and QR-login routes across DingTalk,
 * Lark/Feishu, Slack, Telegram, WeCom, and Weixin.
 */
@Service
public class ChannelBindingAndPlatformService {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelBindingAndPlatformService.class);

    private static final SqlcQueries CHANNEL_SQL = SqlcQueries.load("channel.sql");
    private static final SqlcQueries DINGTALK_SQL = SqlcQueries.load("dingtalk.sql");

    private static final String RECLAIM_DEAD_SLOT_SQL =
            CHANNEL_SQL.statement(
                    "ReclaimDeadChannelInstallationByAppID",
                    "channel_type",
                    "app_id",
                    "workspace_id",
                    "agent_id");
    private static final String CLEAR_BOT_SCOPED_ROWS_SQL =
            CHANNEL_SQL.statement("ClearChannelInstallationBotScopedRows", "installation_id");
    private static final String CLEAR_PREV_BOT_MSG_STATE_SQL =
            CHANNEL_SQL.statement(
                    "ClearPreviousBotMessageState", "workspace_id", "agent_id", "channel_type", "new_app_id");
    private static final String DELETE_DINGTALK_FOR_REPLACEMENT_SQL =
            DINGTALK_SQL.statement(
                    "DeleteDingTalkInstallationForReplacement",
                    "installation_id",
                    "workspace_id",
                    "agent_id");

    private static final Pattern TELEGRAM_TOKEN_PATTERN = Pattern.compile("^([0-9]{1,20}):([A-Za-z0-9_-]{10,})$");

    private final JdbcClient jdbc;
    private final TransactionTemplate txTemplate;
    private final Environment env;
    private final ApplicationEventPublisher events;
    private final HttpClient httpClient;
    private final Map<UUID, LarkInstallSession> larkSessions = new ConcurrentHashMap<>();

    public ChannelBindingAndPlatformService(
            JdbcClient jdbc,
            TransactionTemplate txTemplate,
            Environment env,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.txTemplate = txTemplate;
        this.env = env;
        this.events = events;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    // ── Shared DB row records ────────────────────────────────────────────────

    private record ChannelInstallationRow(
            UUID id,
            UUID workspaceId,
            UUID agentId,
            String channelType,
            String configJson,
            UUID installerUserId,
            String status,
            Timestamp firstMessageReceivedAt,
            Timestamp installedAt,
            Timestamp createdAt,
            Timestamp updatedAt) {}

    private record AgentSummary(
            UUID id,
            UUID workspaceId,
            String name,
            UUID ownerId,
            String visibility,
            Timestamp archivedAt) {
        boolean archived() {
            return archivedAt != null;
        }
    }

    private record SlotOwnerRow(
            UUID id,
            UUID workspaceId,
            UUID agentId,
            String status,
            Timestamp agentArchivedAt,
            boolean agentExists,
            boolean workspaceExists) {
        boolean isLiveConflict(UUID callerWorkspaceId, UUID callerAgentId) {
            if (!workspaceExists || !agentExists) {
                return false;
            }
            if ("revoked".equals(status)) {
                return false;
            }
            return !(workspaceId.equals(callerWorkspaceId) && agentId.equals(callerAgentId));
        }
    }

    private static final class LarkInstallSession {
        final UUID sessionId;
        final UUID workspaceId;
        final UUID agentId;
        final UUID initiatorUserId;
        volatile String region;
        volatile String status; // pending | success | error
        volatile UUID installationId;
        volatile String errorReason;
        volatile String errorMessage;
        final Instant expiresAt;

        LarkInstallSession(
                UUID sessionId,
                UUID workspaceId,
                UUID agentId,
                UUID initiatorUserId,
                String region,
                Instant expiresAt) {
            this.sessionId = sessionId;
            this.workspaceId = workspaceId;
            this.agentId = agentId;
            this.initiatorUserId = initiatorUserId;
            this.region = region;
            this.status = "pending";
            this.expiresAt = expiresAt;
        }
    }

    private ChannelInstallationRow mapInstallation(ResultSet rs, int rowNum) throws SQLException {
        return new ChannelInstallationRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("agent_id", UUID.class),
                rs.getString("channel_type"),
                rs.getString("config"),
                rs.getObject("installer_user_id", UUID.class),
                rs.getString("status"),
                rs.getTimestamp("first_message_received_at"),
                rs.getTimestamp("installed_at"),
                rs.getTimestamp("created_at"),
                rs.getTimestamp("updated_at"));
    }

    private AgentSummary loadAgentInWorkspace(UUID workspaceId, UUID agentId) {
        List<AgentSummary> rows = jdbc.sql("""
                SELECT id, workspace_id, name, owner_id, visibility, archived_at
                FROM agent
                WHERE id = ? AND workspace_id = ?
                """)
                .params(agentId, workspaceId)
                .query((rs, row) -> new AgentSummary(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("name"),
                        rs.getObject("owner_id", UUID.class),
                        rs.getString("visibility"),
                        rs.getTimestamp("archived_at")))
                .list();
        return rows.isEmpty() ? null : rows.get(0);
    }

    private static boolean canManageAgent(ReadContext ctx, AgentSummary agent) {
        if ("owner".equals(ctx.role()) || "admin".equals(ctx.role())) {
            return true;
        }
        return "member".equals(ctx.role())
                && agent != null
                && agent.ownerId() != null
                && agent.ownerId().equals(ctx.userId());
    }

    private void requireCanManageAgentOrAdmin(ReadContext ctx, UUID agentId, boolean allowOrphanForAdmin) {
        AgentSummary agent = loadAgentInWorkspace(ctx.workspaceId(), agentId);
        if (agent == null) {
            if (allowOrphanForAdmin && ("owner".equals(ctx.role()) || "admin".equals(ctx.role()))) {
                return;
            }
            throw new ChannelApiException(404, "agent not found in this workspace");
        }
        if (!canManageAgent(ctx, agent)) {
            throw new ChannelApiException(403, "insufficient permissions");
        }
    }

    private SecretBox requireSecretBox(String envKey, String notConfiguredCode, String label) {
        SecretBox box = SecretBox.fromEnv(env, envKey);
        if (box == null) {
            throw new ChannelApiException(403, notConfiguredCode, label + " integration not enabled");
        }
        return box;
    }

    private SlotOwnerRow lockAndInspectSlot(String channelType, String appId) {
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtext(?::text), hashtext(?::text))")
                .params(channelType, appId)
                .query((rs, row) -> 1)
                .list();
        List<SlotOwnerRow> owners = jdbc.sql("""
                SELECT ci.id, ci.workspace_id, ci.agent_id, ci.status,
                       a.archived_at AS agent_archived_at,
                       (a.id IS NOT NULL)::boolean AS agent_exists,
                       (w.id IS NOT NULL)::boolean AS workspace_exists
                FROM channel_installation ci
                LEFT JOIN agent a ON a.id = ci.agent_id
                LEFT JOIN workspace w ON w.id = ci.workspace_id
                WHERE ci.channel_type = ?
                  AND ci.config ->> 'app_id' = ?
                """)
                .params(channelType, appId)
                .query((rs, row) -> new SlotOwnerRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getString("status"),
                        rs.getTimestamp("agent_archived_at"),
                        rs.getBoolean("agent_exists"),
                        rs.getBoolean("workspace_exists")))
                .list();
        return owners.isEmpty() ? null : owners.get(0);
    }

    private void reclaimDeadSlot(String channelType, String appId, UUID workspaceId, UUID agentId) {
        jdbc.sql(RECLAIM_DEAD_SLOT_SQL)
                .params(channelType, appId, workspaceId, agentId)
                .query((rs, row) -> rs.getObject(1, UUID.class))
                .list();
    }

    private ChannelInstallationRow upsertChannelInstallation(
            UUID workspaceId, UUID agentId, String channelType, Map<String, Object> config, UUID installerUserId) {
        String configJson;
        try {
            configJson = ChannelCryptoSupport.JSON.writeValueAsString(config);
        } catch (IOException e) {
            throw new ChannelApiException(500, "failed to serialize installation config");
        }
        return jdbc.sql("""
                INSERT INTO channel_installation (
                    workspace_id, agent_id, channel_type, config, installer_user_id
                ) VALUES (?, ?, ?, ?::jsonb, ?)
                ON CONFLICT (workspace_id, agent_id, channel_type) DO UPDATE SET
                    channel_type      = EXCLUDED.channel_type,
                    config            = EXCLUDED.config,
                    installer_user_id = EXCLUDED.installer_user_id,
                    status            = 'active',
                    installed_at      = now(),
                    updated_at        = now()
                RETURNING *
                """)
                .params(workspaceId, agentId, channelType, configJson, installerUserId)
                .query(this::mapInstallation)
                .single();
    }

    private List<ChannelInstallationRow> listChannelInstallations(UUID workspaceId, String channelType) {
        return jdbc.sql("""
                SELECT * FROM channel_installation
                WHERE workspace_id = ? AND channel_type = ?
                ORDER BY created_at ASC
                """)
                .params(workspaceId, channelType)
                .query(this::mapInstallation)
                .list();
    }

    private ChannelInstallationRow getInstallationInWorkspace(UUID id, UUID workspaceId, String channelType) {
        List<ChannelInstallationRow> rows = jdbc.sql("""
                SELECT * FROM channel_installation
                WHERE id = ? AND workspace_id = ? AND channel_type = ?
                """)
                .params(id, workspaceId, channelType)
                .query(this::mapInstallation)
                .list();
        return rows.isEmpty() ? null : rows.get(0);
    }

    private JsonNode parseConfig(String json) {
        if (json == null || json.isBlank()) {
            return ChannelCryptoSupport.JSON.createObjectNode();
        }
        try {
            return ChannelCryptoSupport.JSON.readTree(json);
        } catch (IOException e) {
            return ChannelCryptoSupport.JSON.createObjectNode();
        }
    }

    // ── 2.1 Channel User-Binding Redeem (5 routes) ───────────────────────────

    public Map<String, Object> redeemBinding(
            HttpServletRequest request,
            UUID userId,
            String envKey,
            String notConfiguredCode,
            String channelType,
            String responseUserKey,
            int maxBodyBytes,
            boolean publishDingTalkEvent) {
        ChannelCryptoSupport.requireHumanActor(request);
        requireSecretBox(envKey, notConfiguredCode, channelType);

        JsonNode body = ChannelCryptoSupport.readJsonObject(request, maxBodyBytes, false, false);
        String rawToken = body.path("token").asText("").strip();
        if (rawToken.isEmpty()) {
            throw new ChannelApiException(400, "token is required");
        }
        String tokenHash = ChannelCryptoSupport.sha256Hex(rawToken);

        record Redeemed(UUID workspaceId, UUID installationId, String channelUserId) {}

        Redeemed redeemed = txTemplate.execute(status -> {
            List<Map<String, Object>> consumed = jdbc.sql("""
                    UPDATE channel_binding_token
                    SET consumed_at = now()
                    WHERE token_hash = ?
                      AND consumed_at IS NULL
                      AND expires_at > now()
                    RETURNING workspace_id, installation_id, channel_type, channel_user_id
                    """)
                    .param(tokenHash)
                    .query((rs, row) -> Map.<String, Object>of(
                            "workspace_id", rs.getObject("workspace_id", UUID.class),
                            "installation_id", rs.getObject("installation_id", UUID.class),
                            "channel_type", rs.getString("channel_type"),
                            "channel_user_id", rs.getString("channel_user_id")))
                    .list();
            if (consumed.isEmpty()) {
                status.setRollbackOnly();
                throw new ChannelApiException(410, "binding token is invalid, expired, or already used");
            }
            Map<String, Object> row = consumed.get(0);
            String rowChannelType = (String) row.get("channel_type");
            if (!channelType.equals(rowChannelType)) {
                status.setRollbackOnly();
                throw new ChannelApiException(410, "binding token is invalid, expired, or already used");
            }
            UUID workspaceId = (UUID) row.get("workspace_id");
            UUID installationId = (UUID) row.get("installation_id");
            String channelUserId = (String) row.get("channel_user_id");

            List<String> roles = jdbc.sql("""
                    SELECT role FROM member WHERE workspace_id = ? AND user_id = ?
                    """)
                    .params(workspaceId, userId)
                    .query((rs, r) -> rs.getString("role"))
                    .list();
            if (roles.isEmpty()) {
                status.setRollbackOnly();
                throw new ChannelApiException(403, "you are not a member of this workspace");
            }

            List<UUID> bound = jdbc.sql("""
                    INSERT INTO channel_user_binding (
                        workspace_id, multica_user_id, installation_id,
                        channel_type, channel_user_id, config
                    ) VALUES (?, ?, ?, ?, ?, '{}'::jsonb)
                    ON CONFLICT (installation_id, channel_user_id) DO UPDATE SET
                        config   = channel_user_binding.config || jsonb_strip_nulls(EXCLUDED.config),
                        bound_at = now()
                    WHERE channel_user_binding.multica_user_id = EXCLUDED.multica_user_id
                    RETURNING id
                    """)
                    .params(workspaceId, userId, installationId, channelType, channelUserId)
                    .query((rs, r) -> rs.getObject("id", UUID.class))
                    .list();
            if (bound.isEmpty()) {
                status.setRollbackOnly();
                throw new ChannelApiException(
                        409, "this channel account is already linked to another Multica user");
            }

            if (publishDingTalkEvent) {
                WorkspaceEvent.publish(
                        events,
                        new WorkspaceEvent(
                                "dingtalk_account_binding:updated",
                                workspaceId,
                                "member",
                                userId,
                                Map.of("id", installationId.toString()),
                                null));
            }
            return new Redeemed(workspaceId, installationId, channelUserId);
        });

        Map<String, Object> resp = new LinkedHashMap<>(3);
        resp.put("workspace_id", redeemed.workspaceId().toString());
        resp.put("installation_id", redeemed.installationId().toString());
        resp.put(responseUserKey, redeemed.channelUserId());
        return resp;
    }

    // ── 2.2.1 DingTalk (5 routes) ────────────────────────────────────────────

    public Map<String, Object> listDingTalkInstallations(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_DINGTALK_SECRET_KEY");
        if (box == null) {
            return Map.of("installations", List.of(), "configured", false, "install_supported", false);
        }
        boolean isAdmin = "owner".equals(ctx.role()) || "admin".equals(ctx.role());
        List<AgentSummary> agents = jdbc.sql("""
                SELECT id, workspace_id, name, owner_id, visibility, archived_at
                FROM agent WHERE workspace_id = ?
                """)
                .param(ctx.workspaceId())
                .query((rs, row) -> new AgentSummary(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("name"),
                        rs.getObject("owner_id", UUID.class),
                        rs.getString("visibility"),
                        rs.getTimestamp("archived_at")))
                .list();
        Set<UUID> availableAgents = new LinkedHashSet<>();
        Set<UUID> visibleAgents = new LinkedHashSet<>();
        for (AgentSummary a : agents) {
            availableAgents.add(a.id());
            if (isAdmin
                    || !"private".equals(a.visibility())
                    || (a.ownerId() != null && a.ownerId().equals(ctx.userId()))) {
                visibleAgents.add(a.id());
            }
        }

        Map<UUID, List<String>> boundIdsByInstallation = new LinkedHashMap<>();
        jdbc.sql("""
                SELECT installation_id, channel_user_id
                FROM channel_user_binding
                WHERE workspace_id = ? AND multica_user_id = ? AND channel_type = 'dingtalk'
                ORDER BY bound_at DESC, id ASC
                """)
                .params(ctx.workspaceId(), ctx.userId())
                .query((rs, row) -> {
                    UUID instId = rs.getObject("installation_id", UUID.class);
                    boundIdsByInstallation
                            .computeIfAbsent(instId, k -> new ArrayList<>())
                            .add(rs.getString("channel_user_id"));
                    return 1;
                })
                .list();

        List<ChannelInstallationRow> rows = listChannelInstallations(ctx.workspaceId(), "dingtalk");
        List<Map<String, Object>> out = new ArrayList<>();
        for (ChannelInstallationRow row : rows) {
            if (!isAdmin && !visibleAgents.contains(row.agentId())) {
                continue;
            }
            out.add(toDingTalkInstallationResponse(
                    row,
                    availableAgents.contains(row.agentId()),
                    boundIdsByInstallation.get(row.id())));
        }
        return Map.of("installations", out, "configured", true, "install_supported", true);
    }

    private Map<String, Object> toDingTalkInstallationResponse(
            ChannelInstallationRow row, boolean agentAvailable, List<String> boundUserIds) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", row.id().toString());
        m.put("workspace_id", row.workspaceId().toString());
        m.put("agent_id", row.agentId().toString());
        m.put("installer_user_id", row.installerUserId().toString());
        m.put("status", row.status());
        m.put("installed_at", ChannelCryptoSupport.formatTimestamp(row.installedAt()));
        m.put("created_at", ChannelCryptoSupport.formatTimestamp(row.createdAt()));
        m.put("updated_at", ChannelCryptoSupport.formatTimestamp(row.updatedAt()));
        m.put("agent_available", agentAvailable);
        if (boundUserIds != null && !boundUserIds.isEmpty()) {
            m.put("bound_dingtalk_user_ids", boundUserIds);
        }
        return m;
    }

    public Map<String, Object> listDingTalkGroups(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_DINGTALK_SECRET_KEY");
        if (box == null) {
            Map<String, Object> unconf = new LinkedHashMap<>();
            unconf.put("groups", List.of());
            unconf.put("group_discovery_supported", false);
            unconf.put("inactive_group_counts", Map.of());
            unconf.put("bot_identities", Map.of());
            return unconf;
        }

        String activity = request.getParameter("activity");
        boolean includeInactive = "inactive".equals(activity);
        if (activity != null && !activity.isEmpty() && !includeInactive && !"active".equals(activity)) {
            throw new ChannelApiException(400, "invalid activity");
        }
        String instParam = request.getParameter("installation_id");
        UUID filterInstallationId = null;
        if (instParam != null && !instParam.isBlank()) {
            filterInstallationId = ChannelCryptoSupport.parseUuidOrBadRequest(instParam, "installation_id");
            ChannelInstallationRow inst =
                    getInstallationInWorkspace(filterInstallationId, ctx.workspaceId(), "dingtalk");
            if (inst == null) {
                throw new ChannelApiException(404, "dingtalk installation not found");
            }
        } else if (includeInactive) {
            throw new ChannelApiException(400, "installation_id is required for inactive groups");
        }

        int limit = parseBoundedIntParam(request.getParameter("limit"), includeInactive ? 20 : 0, 0, 100, "limit");
        if (includeInactive && limit == 0) {
            limit = 20;
        }
        int offset = parseBoundedIntParam(request.getParameter("offset"), 0, 0, 1_000_000, "offset");

        Timestamp activeSince = Timestamp.from(Instant.now().minus(Duration.ofDays(90)));
        UUID filterInstParam = filterInstallationId == null ? new UUID(0, 0) : filterInstallationId;
        boolean filterByInst = filterInstallationId != null;

        Map<String, List<Map<String, Object>>> botsByConv = new LinkedHashMap<>();
        Map<String, String> titleByConv = new LinkedHashMap<>();

        int queryLimit = limit > 0 ? limit + 1 : 0;
        List<Map<String, Object>> presences = jdbc.sql("""
                SELECT
                    presence.conversation_id,
                    presence.conversation_title,
                    presence.installation_id,
                    installation.agent_id,
                    COALESCE(identity.bot_name, presence.bot_name)::text AS bot_name,
                    COALESCE(identity.bot_identity_issue, presence.bot_identity_issue)::text AS bot_identity_issue,
                    presence.last_active_at,
                    presence.mention_count
                FROM dingtalk_group_presence presence
                JOIN channel_installation installation ON installation.id = presence.installation_id
                LEFT JOIN dingtalk_bot_identity identity ON identity.installation_id = presence.installation_id
                WHERE installation.workspace_id = ?
                  AND installation.channel_type = 'dingtalk'
                  AND installation.status = 'active'
                  AND (NOT ?::boolean OR installation.id = ?)
                  AND (
                      (NOT ?::boolean AND presence.last_active_at >= ?)
                      OR (?::boolean AND (presence.last_active_at < ? OR presence.last_active_at IS NULL))
                  )
                ORDER BY presence.last_active_at DESC NULLS LAST, presence.conversation_title ASC,
                         presence.conversation_id ASC, installation.installed_at ASC, installation.id ASC
                LIMIT NULLIF(?::integer, 0)
                OFFSET ?::integer
                """)
                .params(
                        ctx.workspaceId(),
                        filterByInst,
                        filterInstParam,
                        includeInactive,
                        activeSince,
                        includeInactive,
                        activeSince,
                        queryLimit,
                        offset)
                .query((rs, row) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("conversation_id", rs.getString("conversation_id"));
                    m.put("conversation_title", rs.getString("conversation_title"));
                    m.put("installation_id", rs.getObject("installation_id", UUID.class).toString());
                    m.put("agent_id", rs.getObject("agent_id", UUID.class).toString());
                    m.put("bot_name", rs.getString("bot_name"));
                    m.put("bot_identity_issue", rs.getString("bot_identity_issue"));
                    Timestamp lastActive = rs.getTimestamp("last_active_at");
                    m.put("last_active_at", lastActive == null ? "" : ChannelCryptoSupport.formatTimestamp(lastActive));
                    m.put("mention_count", rs.getLong("mention_count"));
                    return m;
                })
                .list();

        Integer nextOffset = null;
        if (limit > 0 && presences.size() > limit) {
            presences = presences.subList(0, limit);
            nextOffset = offset + limit;
        }

        for (Map<String, Object> p : presences) {
            String convId = (String) p.get("conversation_id");
            titleByConv.putIfAbsent(convId, (String) p.get("conversation_title"));
            Map<String, Object> bot = new LinkedHashMap<>();
            bot.put("installation_id", p.get("installation_id"));
            bot.put("agent_id", p.get("agent_id"));
            bot.put("bot_name", p.get("bot_name"));
            bot.put("bot_identity_issue", p.get("bot_identity_issue"));
            bot.put("last_active_at", p.get("last_active_at"));
            bot.put("mention_count", p.get("mention_count"));
            botsByConv.computeIfAbsent(convId, k -> new ArrayList<>()).add(bot);
        }

        List<Map<String, Object>> groups = new ArrayList<>();
        for (Map.Entry<String, List<Map<String, Object>>> e : botsByConv.entrySet()) {
            Map<String, Object> g = new LinkedHashMap<>();
            g.put("conversation_id", e.getKey());
            g.put("conversation_title", titleByConv.getOrDefault(e.getKey(), ""));
            g.put("bots", e.getValue());
            groups.add(g);
        }

        Map<String, Long> inactiveCounts = new LinkedHashMap<>();
        jdbc.sql("""
                SELECT presence.installation_id, count(*)::bigint AS group_count
                FROM dingtalk_group_presence presence
                JOIN channel_installation installation ON installation.id = presence.installation_id
                WHERE installation.workspace_id = ?
                  AND installation.channel_type = 'dingtalk'
                  AND installation.status = 'active'
                  AND (presence.last_active_at < ? OR presence.last_active_at IS NULL)
                GROUP BY presence.installation_id
                """)
                .params(ctx.workspaceId(), activeSince)
                .query((rs, row) -> {
                    inactiveCounts.put(
                            rs.getObject("installation_id", UUID.class).toString(), rs.getLong("group_count"));
                    return 1;
                })
                .list();

        Map<String, Map<String, Object>> botIdentities = new LinkedHashMap<>();
        jdbc.sql("""
                SELECT installation.id AS installation_id, installation.agent_id,
                       identity.bot_name, identity.bot_identity_issue
                FROM channel_installation installation
                JOIN dingtalk_bot_identity identity ON identity.installation_id = installation.id
                WHERE installation.workspace_id = ?
                  AND installation.channel_type = 'dingtalk'
                  AND installation.status = 'active'
                """)
                .param(ctx.workspaceId())
                .query((rs, row) -> {
                    String instId = rs.getObject("installation_id", UUID.class).toString();
                    Map<String, Object> b = new LinkedHashMap<>();
                    b.put("installation_id", instId);
                    b.put("agent_id", rs.getObject("agent_id", UUID.class).toString());
                    b.put("bot_name", rs.getString("bot_name"));
                    b.put("bot_identity_issue", rs.getString("bot_identity_issue"));
                    b.put("last_active_at", "");
                    b.put("mention_count", 0L);
                    botIdentities.put(instId, b);
                    return 1;
                })
                .list();

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("groups", groups);
        resp.put("group_discovery_supported", true);
        resp.put("inactive_group_counts", inactiveCounts);
        resp.put("bot_identities", botIdentities);
        if (nextOffset != null) {
            resp.put("next_offset", nextOffset);
        }
        return resp;
    }

    public void forgetDingTalkGroup(
            HttpServletRequest request, ReadContext ctx, String installationIdRaw, String conversationIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        requireSecretBox("MULTICA_DINGTALK_SECRET_KEY", "dingtalk_not_configured", "dingtalk");

        UUID installationId = ChannelCryptoSupport.parseUuidOrBadRequest(installationIdRaw, "installation id");
        String conversationId;
        try {
            conversationId = URLDecoder.decode(conversationIdRaw == null ? "" : conversationIdRaw, StandardCharsets.UTF_8)
                    .strip();
        } catch (IllegalArgumentException e) {
            throw new ChannelApiException(400, "invalid conversation id");
        }
        if (conversationId.isEmpty()) {
            throw new ChannelApiException(400, "conversation id is required");
        }

        List<UUID> deleted = jdbc.sql("""
                DELETE FROM dingtalk_group_presence presence
                USING channel_installation installation
                WHERE presence.installation_id = installation.id
                  AND presence.workspace_id = ?
                  AND presence.installation_id = ?
                  AND presence.conversation_id = ?
                  AND installation.workspace_id = ?
                  AND installation.channel_type = 'dingtalk'
                RETURNING presence.installation_id
                """)
                .params(ctx.workspaceId(), installationId, conversationId, ctx.workspaceId())
                .query((rs, row) -> rs.getObject(1, UUID.class))
                .list();
        if (deleted.isEmpty()) {
            throw new ChannelApiException(404, "dingtalk group presence not found");
        }
    }

    public Map<String, Object> registerDingTalkByo(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = requireSecretBox("MULTICA_DINGTALK_SECRET_KEY", "dingtalk_not_configured", "dingtalk");

        UUID agentId = ChannelCryptoSupport.parseUuidOrBadRequest(request.getParameter("agent_id"), "agent_id");
        requireCanManageAgentOrAdmin(ctx, agentId, false);

        JsonNode body = ChannelCryptoSupport.readJsonObject(
                request, ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES, false, false);
        String clientId = body.path("client_id").asText("").strip();
        String clientSecret = body.path("client_secret").asText("").strip();
        if (clientId.isEmpty() || clientSecret.isEmpty()) {
            throw new ChannelApiException(400, "client_id and client_secret are required");
        }

        validateDingTalkCredentials(clientId, clientSecret);
        String sealedSecret = box.sealToBase64(clientSecret);

        ChannelInstallationRow installed = txTemplate.execute(status -> {
            jdbc.sql("""
                    SELECT pg_advisory_xact_lock(
                        hashtextextended((?::uuid)::text || ':' || (?::uuid)::text || ':dingtalk', 0)
                    )
                    """)
                    .params(ctx.workspaceId(), agentId)
                    .query((rs, row) -> 1)
                    .list();

            SlotOwnerRow existingSlot = lockAndInspectSlot("dingtalk", clientId);
            if (existingSlot != null && existingSlot.isLiveConflict(ctx.workspaceId(), agentId)) {
                status.setRollbackOnly();
                throw new ChannelApiException(
                        409, "this DingTalk app is already connected to another agent or workspace");
            }

            List<Map<String, Object>> currentForAgent = jdbc.sql("""
                    SELECT id, COALESCE(config ->> 'app_id', '')::text AS app_id
                    FROM channel_installation
                    WHERE workspace_id = ? AND agent_id = ? AND channel_type = 'dingtalk'
                    FOR UPDATE
                    """)
                    .params(ctx.workspaceId(), agentId)
                    .query((rs, row) -> Map.<String, Object>of(
                            "id", rs.getObject("id", UUID.class), "app_id", rs.getString("app_id")))
                    .list();
            if (!currentForAgent.isEmpty()) {
                String oldAppId = (String) currentForAgent.get(0).get("app_id");
                UUID oldInstId = (UUID) currentForAgent.get(0).get("id");
                if (!clientId.equals(oldAppId)) {
                    jdbc.sql(DELETE_DINGTALK_FOR_REPLACEMENT_SQL)
                            .params(oldInstId, ctx.workspaceId(), agentId)
                            .query((rs, row) -> rs.getObject(1, UUID.class))
                            .list();
                }
            }

            reclaimDeadSlot("dingtalk", clientId, ctx.workspaceId(), agentId);
            Map<String, Object> cfg = new LinkedHashMap<>();
            cfg.put("app_id", clientId);
            cfg.put("robot_code", clientId);
            cfg.put("app_secret_encrypted", sealedSecret);
            ChannelInstallationRow row =
                    upsertChannelInstallation(ctx.workspaceId(), agentId, "dingtalk", cfg, ctx.userId());
            WorkspaceEvent.publish(
                    events, ctx, "dingtalk_installation:created", Map.of("id", row.id().toString()), null);
            return row;
        });

        return toDingTalkInstallationResponse(installed, true, List.of());
    }

    private void validateDingTalkCredentials(String clientId, String clientSecret) {
        String baseUrl = ChannelCryptoSupport.propOrDefault(
                env, "MULTICA_DINGTALK_API_BASE_URL", "https://api.dingtalk.com");
        URI uri = URI.create(stripTrailingSlash(baseUrl) + "/v1.0/oauth2/accessToken");
        byte[] payload;
        try {
            payload = ChannelCryptoSupport.JSON.writeValueAsBytes(
                    Map.of("appKey", clientId, "appSecret", clientSecret));
        } catch (IOException e) {
            throw new ChannelApiException(500, "failed to encode DingTalk validation request");
        }
        HttpRequest req = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                .build();
        try {
            HttpResponse<byte[]> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
            if (resp.statusCode() != 200) {
                throw new ChannelApiException(400, "DingTalk rejected client_id or client_secret");
            }
            JsonNode json = ChannelCryptoSupport.JSON.readTree(resp.body());
            if (json.path("accessToken").asText("").isBlank()) {
                throw new ChannelApiException(400, "DingTalk rejected client_id or client_secret");
            }
        } catch (ChannelApiException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ChannelApiException(502, "failed to verify DingTalk credentials");
        } catch (Exception e) {
            throw new ChannelApiException(400, "failed to verify DingTalk credentials");
        }
    }

    public void revokeDingTalkInstallation(HttpServletRequest request, ReadContext ctx, String installationIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        requireSecretBox("MULTICA_DINGTALK_SECRET_KEY", "dingtalk_not_configured", "dingtalk");
        UUID installationId = ChannelCryptoSupport.parseUuidOrBadRequest(installationIdRaw, "installation id");
        ChannelInstallationRow inst = getInstallationInWorkspace(installationId, ctx.workspaceId(), "dingtalk");
        if (inst == null) {
            throw new ChannelApiException(404, "dingtalk installation not found");
        }
        requireCanManageAgentOrAdmin(ctx, inst.agentId(), true);
        jdbc.sql("UPDATE channel_installation SET status = 'revoked', updated_at = now() WHERE id = ?")
                .param(inst.id())
                .update();
        WorkspaceEvent.publish(
                events, ctx, "dingtalk_installation:revoked", Map.of("id", inst.id().toString()), null);
    }

    // ── 2.2.2 Lark / Feishu (4 routes) ───────────────────────────────────────

    public Map<String, Object> listLarkInstallations(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_LARK_SECRET_KEY");
        if (box == null) {
            return Map.of("installations", List.of(), "configured", false, "install_supported", false);
        }
        List<ChannelInstallationRow> rows = listChannelInstallations(ctx.workspaceId(), "feishu");
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (ChannelInstallationRow row : rows) {
            JsonNode cfg = parseConfig(row.configJson());
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", row.id().toString());
            m.put("workspace_id", row.workspaceId().toString());
            m.put("agent_id", row.agentId().toString());
            m.put("app_id", cfg.path("app_id").asText(""));
            String tenantKey = cfg.path("tenant_key").asText("");
            if (!tenantKey.isEmpty()) {
                m.put("tenant_key", tenantKey);
            }
            m.put("bot_open_id", cfg.path("bot_open_id").asText(""));
            m.put("installer_user_id", row.installerUserId().toString());
            m.put("status", row.status());
            if (row.firstMessageReceivedAt() != null) {
                m.put("first_message_received_at", ChannelCryptoSupport.formatTimestamp(row.firstMessageReceivedAt()));
            }
            m.put("region", cfg.path("region").asText("feishu"));
            m.put("installed_at", ChannelCryptoSupport.formatTimestamp(row.installedAt()));
            m.put("created_at", ChannelCryptoSupport.formatTimestamp(row.createdAt()));
            m.put("updated_at", ChannelCryptoSupport.formatTimestamp(row.updatedAt()));
            out.add(m);
        }
        return Map.of("installations", out, "configured", true, "install_supported", true);
    }

    public Map<String, Object> beginLarkInstall(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = requireSecretBox("MULTICA_LARK_SECRET_KEY", "lark_not_configured", "lark");

        UUID agentId = ChannelCryptoSupport.parseUuidOrBadRequest(request.getParameter("agent_id"), "agent_id");
        AgentSummary agent = loadAgentInWorkspace(ctx.workspaceId(), agentId);
        if (agent == null) {
            throw new ChannelApiException(404, "agent not found in this workspace");
        }
        if (!canManageAgent(ctx, agent)) {
            throw new ChannelApiException(403, "insufficient permissions");
        }

        String region = request.getParameter("region");
        if (region == null || region.isBlank()) {
            region = "feishu";
        } else {
            region = region.strip().toLowerCase(Locale.ROOT);
        }
        if (!"feishu".equals(region) && !"lark".equals(region)) {
            throw new ChannelApiException(400, "region must be feishu or lark");
        }

        String accountsBase = larkAccountsBaseUrl(region);
        String form = "action=begin&archetype=PersonalAgent&auth_method=client_secret&request_user_info=open_id";
        HttpRequest req = HttpRequest.newBuilder(URI.create(accountsBase + "/oauth/v1/app/registration"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(form))
                .build();

        JsonNode json;
        try {
            HttpResponse<byte[]> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                throw new ChannelApiException(502, "failed to start Lark app registration");
            }
            json = ChannelCryptoSupport.JSON.readTree(resp.body());
        } catch (ChannelApiException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ChannelApiException(502, "failed to start Lark app registration");
        } catch (Exception e) {
            throw new ChannelApiException(502, "failed to start Lark app registration");
        }

        String deviceCode = json.path("device_code").asText("").strip();
        String verificationUri = json.path("verification_uri_complete")
                .asText(json.path("verification_uri").asText(""))
                .strip();
        if (deviceCode.isEmpty() || verificationUri.isEmpty()) {
            throw new ChannelApiException(502, "Lark registration response missing device_code");
        }
        int expiresIn = Math.max(60, json.path("expires_in").asInt(600));
        int pollInterval = Math.max(1, json.path("interval").asInt(3));

        String sep = verificationUri.contains("?") ? "&" : "?";
        String qrUrl = verificationUri
                + sep
                + "from=sdk&tp=sdk&source=go-sdk/multica&name="
                + URLEncoder.encode(agent.name() + " - Multica", StandardCharsets.UTF_8);

        UUID sessionId = UuidV7.generate();
        LarkInstallSession session = new LarkInstallSession(
                sessionId,
                ctx.workspaceId(),
                agentId,
                ctx.userId(),
                region,
                Instant.now().plusSeconds(expiresIn));
        larkSessions.put(sessionId, session);

        long pollMillis = Long.parseLong(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_LARK_POLL_INTERVAL_MS", String.valueOf(pollInterval * 1000L)));
        Thread.ofVirtual()
                .name("lark-install-poller-" + sessionId)
                .start(() -> runLarkInstallPoller(session, deviceCode, box, Math.max(50L, pollMillis)));

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("session_id", sessionId.toString());
        out.put("qr_code_url", qrUrl);
        out.put("expires_in_seconds", expiresIn);
        out.put("poll_interval_seconds", pollInterval);
        return out;
    }

    private void runLarkInstallPoller(
            LarkInstallSession session, String deviceCode, SecretBox box, long pollMillis) {
        while (Instant.now().isBefore(session.expiresAt)) {
            try {
                Thread.sleep(pollMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            try {
                String accountsBase = larkAccountsBaseUrl(session.region);
                String form = "action=poll&device_code=" + URLEncoder.encode(deviceCode, StandardCharsets.UTF_8);
                HttpRequest req = HttpRequest.newBuilder(URI.create(accountsBase + "/oauth/v1/app/registration"))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(HttpRequest.BodyPublishers.ofString(form))
                        .build();
                HttpResponse<byte[]> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
                JsonNode json = ChannelCryptoSupport.JSON.readTree(resp.body());

                String tenantBrand = json.path("user_info").path("tenant_brand").asText("").strip();
                if ("lark".equalsIgnoreCase(tenantBrand) && !"lark".equals(session.region)) {
                    session.region = "lark";
                } else if ("feishu".equalsIgnoreCase(tenantBrand) && !"feishu".equals(session.region)) {
                    session.region = "feishu";
                }

                String errCode = json.path("error").asText("").strip();
                if ("authorization_pending".equals(errCode) || "slow_down".equals(errCode)) {
                    continue;
                }
                if ("expired_token".equals(errCode)) {
                    session.status = "error";
                    session.errorReason = "expired";
                    session.errorMessage = "QR code expired";
                    return;
                }
                if ("access_denied".equals(errCode)) {
                    session.status = "error";
                    session.errorReason = "access_denied";
                    session.errorMessage = "Authorization denied";
                    return;
                }
                String clientId = json.path("client_id").asText("").strip();
                String clientSecret = json.path("client_secret").asText("").strip();
                if (clientId.isEmpty() || clientSecret.isEmpty()) {
                    if (!errCode.isEmpty()) {
                        session.status = "error";
                        session.errorReason = "lark_protocol_error";
                        session.errorMessage = json.path("error_description").asText(errCode);
                        return;
                    }
                    continue;
                }

                String installerOpenId = json.path("user_info").path("open_id").asText("").strip();
                LarkBotInfo botInfo = fetchLarkBotInfo(session.region, clientId, clientSecret);
                if (botInfo == null || botInfo.botOpenId().isEmpty()) {
                    session.status = "error";
                    session.errorReason = "bot_info_failed";
                    session.errorMessage = "failed to load Lark bot info";
                    return;
                }

                String sealedSecret = box.sealToBase64(clientSecret);
                ChannelInstallationRow installed = txTemplate.execute(txStatus -> {
                    SlotOwnerRow existing = lockAndInspectSlot("feishu", clientId);
                    if (existing != null && existing.isLiveConflict(session.workspaceId, session.agentId)) {
                        txStatus.setRollbackOnly();
                        throw new ChannelApiException(409, "installation_conflict", "Lark app already connected");
                    }
                    reclaimDeadSlot("feishu", clientId, session.workspaceId, session.agentId);
                    Map<String, Object> cfg = new LinkedHashMap<>();
                    cfg.put("binding_generation", UUID.randomUUID().toString());
                    cfg.put("app_id", clientId);
                    cfg.put("app_secret_encrypted", sealedSecret);
                    if (!botInfo.tenantKey().isEmpty()) {
                        cfg.put("tenant_key", botInfo.tenantKey());
                    }
                    cfg.put("bot_open_id", botInfo.botOpenId());
                    cfg.put("region", session.region);
                    ChannelInstallationRow row = upsertChannelInstallation(
                            session.workspaceId, session.agentId, "feishu", cfg, session.initiatorUserId);
                    if (!installerOpenId.isEmpty()) {
                        jdbc.sql("""
                                INSERT INTO channel_user_binding (
                                    workspace_id, multica_user_id, installation_id,
                                    channel_type, channel_user_id, config
                                ) VALUES (?, ?, ?, 'feishu', ?, '{}'::jsonb)
                                ON CONFLICT (installation_id, channel_user_id) DO UPDATE SET
                                    bound_at = now()
                                WHERE channel_user_binding.multica_user_id = EXCLUDED.multica_user_id
                                """)
                                .params(session.workspaceId, session.initiatorUserId, row.id(), installerOpenId)
                                .update();
                    }
                    WorkspaceEvent.publish(
                            events,
                            new WorkspaceEvent(
                                    "lark_installation:created",
                                    session.workspaceId,
                                    "member",
                                    session.initiatorUserId,
                                    Map.of("installation_id", row.id().toString()),
                                    null));
                    return row;
                });

                session.installationId = installed.id();
                session.status = "success";
                return;
            } catch (ChannelApiException e) {
                session.status = "error";
                session.errorReason = e.code() != null ? e.code() : "installation_conflict";
                session.errorMessage = e.getMessage();
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                LOG.warn("lark install poller failed", e);
                session.status = "error";
                session.errorReason = "internal_error";
                session.errorMessage = "failed to complete Lark installation";
                return;
            }
        }
        if ("pending".equals(session.status)) {
            session.status = "error";
            session.errorReason = "expired";
            session.errorMessage = "QR code expired";
        }
    }

    private record LarkBotInfo(String botOpenId, String tenantKey) {}

    private LarkBotInfo fetchLarkBotInfo(String region, String appId, String appSecret) throws Exception {
        String openBase = larkOpenApiBaseUrl(region);
        byte[] tokenReqBody = ChannelCryptoSupport.JSON.writeValueAsBytes(
                Map.of("app_id", appId, "app_secret", appSecret));
        HttpRequest tokenReq = HttpRequest.newBuilder(
                        URI.create(openBase + "/open-apis/auth/v3/tenant_access_token/internal"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(tokenReqBody))
                .build();
        HttpResponse<byte[]> tokenResp = httpClient.send(tokenReq, HttpResponse.BodyHandlers.ofByteArray());
        if (tokenResp.statusCode() != 200) {
            return null;
        }
        JsonNode tokenJson = ChannelCryptoSupport.JSON.readTree(tokenResp.body());
        String tenantToken = tokenJson.path("tenant_access_token").asText("").strip();
        if (tenantToken.isEmpty()) {
            return null;
        }
        HttpRequest botReq = HttpRequest.newBuilder(URI.create(openBase + "/open-apis/bot/v3/info"))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + tenantToken)
                .GET()
                .build();
        HttpResponse<byte[]> botResp = httpClient.send(botReq, HttpResponse.BodyHandlers.ofByteArray());
        if (botResp.statusCode() != 200) {
            return null;
        }
        JsonNode botJson = ChannelCryptoSupport.JSON.readTree(botResp.body());
        JsonNode botNode = botJson.path("bot");
        String openId = botNode.path("open_id").asText("").strip();
        String tenantKey = botJson.path("tenant_key").asText(botNode.path("tenant_key").asText("")).strip();
        return new LarkBotInfo(openId, tenantKey);
    }

    private String larkAccountsBaseUrl(String region) {
        String override = ChannelCryptoSupport.prop(env, "MULTICA_LARK_ACCOUNTS_BASE_URL");
        if (!override.isEmpty()) {
            return stripTrailingSlash(override);
        }
        return "lark".equals(region) ? "https://accounts.larksuite.com" : "https://accounts.feishu.cn";
    }

    private String larkOpenApiBaseUrl(String region) {
        String override = ChannelCryptoSupport.prop(env, "MULTICA_LARK_OPEN_BASE_URL");
        if (!override.isEmpty()) {
            return stripTrailingSlash(override);
        }
        return "lark".equals(region) ? "https://open.larksuite.com" : "https://open.feishu.cn";
    }

    public Map<String, Object> getLarkInstallStatus(HttpServletRequest request, ReadContext ctx, String sessionIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        requireSecretBox("MULTICA_LARK_SECRET_KEY", "lark_not_configured", "lark");
        UUID sessionId = ChannelCryptoSupport.parseUuidOrBadRequest(sessionIdRaw, "session id");
        LarkInstallSession session = larkSessions.get(sessionId);
        if (session == null || !session.workspaceId.equals(ctx.workspaceId())) {
            throw new ChannelApiException(404, "install session not found");
        }
        boolean isAdmin = "owner".equals(ctx.role()) || "admin".equals(ctx.role());
        if (!isAdmin && !session.initiatorUserId.equals(ctx.userId())) {
            throw new ChannelApiException(404, "install session not found");
        }
        if ("pending".equals(session.status) && !Instant.now().isBefore(session.expiresAt)) {
            session.status = "error";
            session.errorReason = "expired";
            session.errorMessage = "QR code expired";
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", session.status);
        if (session.installationId != null) {
            out.put("installation_id", session.installationId.toString());
        }
        if (session.errorReason != null) {
            out.put("error_reason", session.errorReason);
        }
        if (session.errorMessage != null) {
            out.put("error_message", session.errorMessage);
        }
        return out;
    }

    public void revokeLarkInstallation(HttpServletRequest request, ReadContext ctx, String installationIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        requireSecretBox("MULTICA_LARK_SECRET_KEY", "lark_not_configured", "lark");
        UUID installationId = ChannelCryptoSupport.parseUuidOrBadRequest(installationIdRaw, "installation id");
        ChannelInstallationRow inst = getInstallationInWorkspace(installationId, ctx.workspaceId(), "feishu");
        if (inst == null) {
            throw new ChannelApiException(404, "lark installation not found");
        }
        requireCanManageAgentOrAdmin(ctx, inst.agentId(), true);
        jdbc.sql("UPDATE channel_installation SET status = 'revoked', updated_at = now() WHERE id = ?")
                .param(inst.id())
                .update();
        WorkspaceEvent.publish(
                events, ctx, "lark_installation:revoked", Map.of("id", inst.id().toString()), null);
    }

    // ── 2.2.3 Slack (3 routes) ───────────────────────────────────────────────

    public Map<String, Object> listSlackInstallations(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_SLACK_SECRET_KEY");
        if (box == null) {
            return Map.of("installations", List.of(), "configured", false, "install_supported", false);
        }
        List<ChannelInstallationRow> rows = listChannelInstallations(ctx.workspaceId(), "slack");
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (ChannelInstallationRow row : rows) {
            out.add(toSlackInstallationResponse(row));
        }
        return Map.of("installations", out, "configured", true, "install_supported", true);
    }

    private Map<String, Object> toSlackInstallationResponse(ChannelInstallationRow row) {
        JsonNode cfg = parseConfig(row.configJson());
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", row.id().toString());
        m.put("workspace_id", row.workspaceId().toString());
        m.put("agent_id", row.agentId().toString());
        m.put("team_id", cfg.path("team_id").asText(""));
        m.put("bot_user_id", cfg.path("bot_user_id").asText(""));
        m.put("installer_user_id", row.installerUserId().toString());
        m.put("status", row.status());
        m.put("installed_at", ChannelCryptoSupport.formatTimestamp(row.installedAt()));
        m.put("created_at", ChannelCryptoSupport.formatTimestamp(row.createdAt()));
        m.put("updated_at", ChannelCryptoSupport.formatTimestamp(row.updatedAt()));
        return m;
    }

    public Map<String, Object> registerSlackByo(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = requireSecretBox("MULTICA_SLACK_SECRET_KEY", "slack_not_configured", "slack");

        UUID agentId = ChannelCryptoSupport.parseUuidOrBadRequest(request.getParameter("agent_id"), "agent_id");
        requireCanManageAgentOrAdmin(ctx, agentId, false);

        JsonNode body = ChannelCryptoSupport.readJsonObject(
                request, ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES, false, false);
        String botToken = body.path("bot_token").asText("").strip();
        String appToken = body.path("app_token").asText("").strip();
        if (!botToken.startsWith("xoxb-")) {
            throw new ChannelApiException(400, "bot_token must start with xoxb-");
        }
        String parsedAppId = parseSlackXappAppId(appToken);
        if (parsedAppId == null) {
            throw new ChannelApiException(400, "app_token must be a valid Slack xapp- token");
        }

        SlackVerifiedInfo verified = verifySlackTokens(botToken, appToken, parsedAppId);
        String sealedBot = box.sealToBase64(botToken);
        String sealedApp = box.sealToBase64(appToken);

        ChannelInstallationRow installed = txTemplate.execute(status -> {
            SlotOwnerRow existing = lockAndInspectSlot("slack", parsedAppId);
            if (existing != null && existing.isLiveConflict(ctx.workspaceId(), agentId)) {
                status.setRollbackOnly();
                throw new ChannelApiException(
                        409, "this Slack app is already connected to another agent or workspace");
            }
            reclaimDeadSlot("slack", parsedAppId, ctx.workspaceId(), agentId);
            Map<String, Object> cfg = new LinkedHashMap<>();
            cfg.put("app_id", parsedAppId);
            cfg.put("team_id", verified.teamId());
            cfg.put("bot_user_id", verified.botUserId());
            cfg.put("bot_token_encrypted", sealedBot);
            cfg.put("app_token_encrypted", sealedApp);
            ChannelInstallationRow row =
                    upsertChannelInstallation(ctx.workspaceId(), agentId, "slack", cfg, ctx.userId());
            WorkspaceEvent.publish(
                    events, ctx, "slack_installation:created", Map.of("id", row.id().toString()), null);
            return row;
        });

        return toSlackInstallationResponse(installed);
    }

    private static String parseSlackXappAppId(String appToken) {
        if (appToken == null || !appToken.startsWith("xapp-")) {
            return null;
        }
        String[] parts = appToken.split("-");
        if (parts.length < 4) {
            return null;
        }
        String appId = parts[2].strip();
        return appId.startsWith("A") && appId.length() > 1 ? appId : null;
    }

    private record SlackVerifiedInfo(String teamId, String botUserId) {}

    private SlackVerifiedInfo verifySlackTokens(String botToken, String appToken, String expectedAppId) {
        String baseUrl = stripTrailingSlash(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_SLACK_API_BASE_URL", "https://slack.com/api"));
        try {
            JsonNode authJson = slackApiCall(baseUrl + "/auth.test", botToken, true);
            if (!authJson.path("ok").asBoolean(false)) {
                throw new ChannelApiException(400, "Slack rejected bot_token: " + authJson.path("error").asText("invalid_auth"));
            }
            String teamId = authJson.path("team_id").asText("").strip();
            String botUserId = authJson.path("user_id").asText("").strip();
            String botId = authJson.path("bot_id").asText("").strip();
            if (teamId.isEmpty() || botUserId.isEmpty()) {
                throw new ChannelApiException(400, "Slack auth.test returned incomplete bot identity");
            }
            if (!botId.isEmpty()) {
                JsonNode botsJson = slackApiCall(
                        baseUrl + "/bots.info?bot=" + URLEncoder.encode(botId, StandardCharsets.UTF_8),
                        botToken,
                        false);
                if (!botsJson.path("ok").asBoolean(false)) {
                    throw new ChannelApiException(400, "Slack bots.info failed");
                }
                String actualAppId = botsJson.path("bot").path("app_id").asText("").strip();
                if (!expectedAppId.equals(actualAppId)) {
                    throw new ChannelApiException(400, "bot_token and app_token belong to different Slack apps");
                }
            }
            JsonNode connJson = slackApiCall(baseUrl + "/apps.connections.open", appToken, true);
            if (!connJson.path("ok").asBoolean(false)) {
                throw new ChannelApiException(400, "Slack rejected app_token: " + connJson.path("error").asText("invalid_auth"));
            }
            return new SlackVerifiedInfo(teamId, botUserId);
        } catch (ChannelApiException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ChannelApiException(400, "failed to verify Slack credentials");
        } catch (Exception e) {
            throw new ChannelApiException(400, "failed to verify Slack credentials");
        }
    }

    private JsonNode slackApiCall(String url, String bearerToken, boolean post) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + bearerToken)
                .header("Accept", "application/json");
        if (post) {
            builder.header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.noBody());
        } else {
            builder.GET();
        }
        HttpResponse<byte[]> resp = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new ChannelApiException(400, "Slack API returned HTTP " + resp.statusCode());
        }
        return ChannelCryptoSupport.JSON.readTree(resp.body());
    }

    public void revokeSlackInstallation(HttpServletRequest request, ReadContext ctx, String installationIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        requireSecretBox("MULTICA_SLACK_SECRET_KEY", "slack_not_configured", "slack");
        UUID installationId = ChannelCryptoSupport.parseUuidOrBadRequest(installationIdRaw, "installation id");
        ChannelInstallationRow inst = getInstallationInWorkspace(installationId, ctx.workspaceId(), "slack");
        if (inst == null) {
            throw new ChannelApiException(404, "slack installation not found");
        }
        requireCanManageAgentOrAdmin(ctx, inst.agentId(), true);
        jdbc.sql("UPDATE channel_installation SET status = 'revoked', updated_at = now() WHERE id = ?")
                .param(inst.id())
                .update();
        WorkspaceEvent.publish(
                events, ctx, "slack_installation:revoked", Map.of("id", inst.id().toString()), null);
    }

    // ── 2.2.4 Telegram (3 routes) ────────────────────────────────────────────

    public Map<String, Object> listTelegramInstallations(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_TELEGRAM_SECRET_KEY");
        if (box == null) {
            return Map.of("installations", List.of(), "configured", false, "install_supported", false);
        }
        List<ChannelInstallationRow> rows = listChannelInstallations(ctx.workspaceId(), "telegram");
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (ChannelInstallationRow row : rows) {
            out.add(toTelegramInstallationResponse(row));
        }
        return Map.of("installations", out, "configured", true, "install_supported", true);
    }

    private Map<String, Object> toTelegramInstallationResponse(ChannelInstallationRow row) {
        JsonNode cfg = parseConfig(row.configJson());
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", row.id().toString());
        m.put("workspace_id", row.workspaceId().toString());
        m.put("agent_id", row.agentId().toString());
        m.put("bot_id", cfg.path("app_id").asText(""));
        m.put("bot_username", cfg.path("bot_username").asText(""));
        m.put("installer_user_id", row.installerUserId().toString());
        m.put("status", row.status());
        m.put("installed_at", ChannelCryptoSupport.formatTimestamp(row.installedAt()));
        m.put("created_at", ChannelCryptoSupport.formatTimestamp(row.createdAt()));
        m.put("updated_at", ChannelCryptoSupport.formatTimestamp(row.updatedAt()));
        return m;
    }

    public Map<String, Object> registerTelegramBot(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        SecretBox box = requireSecretBox("MULTICA_TELEGRAM_SECRET_KEY", "telegram_not_configured", "telegram");

        String agentIdRaw = request.getParameter("agent_id");
        if (agentIdRaw == null || agentIdRaw.isBlank()) {
            throw new ChannelApiException(400, "agent_id is required");
        }
        UUID agentId = ChannelCryptoSupport.parseUuidOrBadRequest(agentIdRaw, "agent_id");
        if (loadAgentInWorkspace(ctx.workspaceId(), agentId) == null) {
            throw new ChannelApiException(404, "agent not found in this workspace");
        }

        JsonNode body = ChannelCryptoSupport.readJsonObject(
                request, ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES, false, false);
        String botToken = body.path("bot_token").asText("").strip();
        var matcher = TELEGRAM_TOKEN_PATTERN.matcher(botToken);
        if (!matcher.matches()) {
            throw new ChannelApiException(400, "invalid Telegram bot_token format");
        }
        String numericBotId = matcher.group(1);

        String botUsername = verifyTelegramToken(botToken);
        String sealedToken = box.sealToBase64(botToken);

        ChannelInstallationRow installed = txTemplate.execute(status -> {
            SlotOwnerRow existing = lockAndInspectSlot("telegram", numericBotId);
            if (existing != null && existing.isLiveConflict(ctx.workspaceId(), agentId)) {
                status.setRollbackOnly();
                throw new ChannelApiException(
                        409, "this Telegram bot is already connected to another agent or workspace");
            }
            reclaimDeadSlot("telegram", numericBotId, ctx.workspaceId(), agentId);
            jdbc.sql(CLEAR_PREV_BOT_MSG_STATE_SQL)
                    .params(ctx.workspaceId(), agentId, "telegram", numericBotId)
                    .update();

            Map<String, Object> cfg = new LinkedHashMap<>();
            cfg.put("app_id", numericBotId);
            cfg.put("bot_username", botUsername);
            cfg.put("bot_token_encrypted", sealedToken);
            ChannelInstallationRow row =
                    upsertChannelInstallation(ctx.workspaceId(), agentId, "telegram", cfg, ctx.userId());
            WorkspaceEvent.publish(
                    events, ctx, "telegram_installation:created", Map.of("id", row.id().toString()), null);
            return row;
        });

        return toTelegramInstallationResponse(installed);
    }

    private String verifyTelegramToken(String botToken) {
        String baseUrl = stripTrailingSlash(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_TELEGRAM_API_BASE_URL", "https://api.telegram.org"));
        String botPrefix = baseUrl + "/bot" + botToken;
        try {
            HttpRequest getMeReq = HttpRequest.newBuilder(URI.create(botPrefix + "/getMe"))
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build();
            HttpResponse<byte[]> getMeResp = httpClient.send(getMeReq, HttpResponse.BodyHandlers.ofByteArray());
            if (getMeResp.statusCode() == 401 || getMeResp.statusCode() == 404) {
                throw new ChannelApiException(400, "Telegram rejected bot_token");
            }
            if (getMeResp.statusCode() < 200 || getMeResp.statusCode() >= 300) {
                throw new ChannelApiException(503, "Telegram API unavailable");
            }
            JsonNode meJson = ChannelCryptoSupport.JSON.readTree(getMeResp.body());
            if (!meJson.path("ok").asBoolean(false)) {
                throw new ChannelApiException(400, "Telegram rejected bot_token");
            }
            String username = meJson.path("result").path("username").asText("").strip();

            HttpRequest whReq = HttpRequest.newBuilder(URI.create(botPrefix + "/getWebhookInfo"))
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build();
            HttpResponse<byte[]> whResp = httpClient.send(whReq, HttpResponse.BodyHandlers.ofByteArray());
            if (whResp.statusCode() < 200 || whResp.statusCode() >= 300) {
                throw new ChannelApiException(503, "Telegram API unavailable");
            }
            JsonNode whJson = ChannelCryptoSupport.JSON.readTree(whResp.body());
            if (!whJson.path("ok").asBoolean(false)) {
                throw new ChannelApiException(400, "Telegram getWebhookInfo failed");
            }
            if (!whJson.path("result").path("url").asText("").strip().isEmpty()) {
                throw new ChannelApiException(
                        400, "Telegram bot has an active webhook; remove the webhook before connecting to Multica");
            }
            return username;
        } catch (ChannelApiException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ChannelApiException(503, "Telegram API unavailable");
        } catch (Exception e) {
            throw new ChannelApiException(503, "Telegram API unavailable");
        }
    }

    public void revokeTelegramInstallation(HttpServletRequest request, ReadContext ctx, String installationIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        requireSecretBox("MULTICA_TELEGRAM_SECRET_KEY", "telegram_not_configured", "telegram");
        UUID installationId = ChannelCryptoSupport.parseUuidOrBadRequest(installationIdRaw, "installation id");
        ChannelInstallationRow inst = getInstallationInWorkspace(installationId, ctx.workspaceId(), "telegram");
        if (inst == null) {
            throw new ChannelApiException(404, "telegram installation not found");
        }
        jdbc.sql("UPDATE channel_installation SET status = 'revoked', updated_at = now() WHERE id = ?")
                .param(inst.id())
                .update();
        WorkspaceEvent.publish(
                events, ctx, "telegram_installation:revoked", Map.of("id", inst.id().toString()), null);
    }

    // ── 2.2.5 WeCom (5 routes) ───────────────────────────────────────────────

    private boolean isWecomScanSupported() {
        String flag = ChannelCryptoSupport.prop(env, "MULTICA_WECOM_SCAN_INSTALL_ENABLED");
        return !"false".equalsIgnoreCase(flag) && !"0".equals(flag);
    }

    public Map<String, Object> listWecomInstallations(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_WECOM_SECRET_KEY");
        if (box == null) {
            return Map.of(
                    "installations",
                    List.of(),
                    "configured",
                    false,
                    "install_supported",
                    false,
                    "scan_install_supported",
                    false);
        }
        List<ChannelInstallationRow> rows = listChannelInstallations(ctx.workspaceId(), "wecom");
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (ChannelInstallationRow row : rows) {
            out.add(toWecomInstallationResponse(row));
        }
        return Map.of(
                "installations",
                out,
                "configured",
                true,
                "install_supported",
                true,
                "scan_install_supported",
                isWecomScanSupported());
    }

    private Map<String, Object> toWecomInstallationResponse(ChannelInstallationRow row) {
        JsonNode cfg = parseConfig(row.configJson());
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", row.id().toString());
        m.put("workspace_id", row.workspaceId().toString());
        m.put("agent_id", row.agentId().toString());
        m.put("bot_id", cfg.path("bot_id").asText(cfg.path("app_id").asText("")));
        String botName = cfg.path("bot_display_name").asText("").strip();
        if (!botName.isEmpty()) {
            m.put("bot_name", botName);
        }
        m.put("installer_user_id", row.installerUserId().toString());
        m.put("status", row.status());
        return m;
    }

    public Map<String, Object> registerWecomByo(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        SecretBox box = requireSecretBox("MULTICA_WECOM_SECRET_KEY", "wecom_not_configured", "wecom");

        UUID agentId = ChannelCryptoSupport.parseUuidOrBadRequest(request.getParameter("agent_id"), "agent_id");
        AgentSummary agent = loadAgentInWorkspace(ctx.workspaceId(), agentId);
        if (agent == null || agent.archived()) {
            throw new ChannelApiException(404, "agent not found in this workspace");
        }

        JsonNode body = ChannelCryptoSupport.readJsonObject(
                request, ChannelCryptoSupport.MAX_WECOM_BODY_BYTES, false, false);
        String botId = body.path("bot_id").asText("").strip();
        String secret = body.path("secret").asText("").strip();
        String botName = body.path("bot_name").asText("").strip();
        if (botId.isEmpty() || secret.isEmpty()) {
            throw new ChannelApiException(400, "bot_id and secret are required");
        }

        // Pre-probe slot conflict check so we never probe someone else's live WeCom bot.
        txTemplate.executeWithoutResult(status -> {
            SlotOwnerRow existing = lockAndInspectSlot("wecom", botId);
            if (existing != null && existing.isLiveConflict(ctx.workspaceId(), agentId)) {
                status.setRollbackOnly();
                throw classifyWecomSlotConflict(existing, ctx.workspaceId());
            }
        });

        probeWecomCredentials(botId, secret);
        String sealedSecret = box.sealToBase64(secret);

        ChannelInstallationRow installed = txTemplate.execute(status -> {
            SlotOwnerRow existing = lockAndInspectSlot("wecom", botId);
            if (existing != null && existing.isLiveConflict(ctx.workspaceId(), agentId)) {
                status.setRollbackOnly();
                throw classifyWecomSlotConflict(existing, ctx.workspaceId());
            }
            reclaimDeadSlot("wecom", botId, ctx.workspaceId(), agentId);

            List<Map<String, Object>> prevRows = jdbc.sql("""
                    SELECT id, COALESCE(config ->> 'app_id', '')::text AS app_id
                    FROM channel_installation
                    WHERE workspace_id = ? AND agent_id = ? AND channel_type = 'wecom'
                    FOR UPDATE
                    """)
                    .params(ctx.workspaceId(), agentId)
                    .query((rs, row) -> Map.<String, Object>of(
                            "id", rs.getObject("id", UUID.class), "app_id", rs.getString("app_id")))
                    .list();
            if (!prevRows.isEmpty()) {
                String oldBotId = (String) prevRows.get(0).get("app_id");
                UUID oldId = (UUID) prevRows.get(0).get("id");
                if (!botId.equals(oldBotId)) {
                    jdbc.sql(CLEAR_BOT_SCOPED_ROWS_SQL)
                            .param(oldId)
                            .query((rs, row) -> 1)
                            .list();
                }
            }

            Map<String, Object> cfg = new LinkedHashMap<>();
            cfg.put("app_id", botId);
            cfg.put("bot_id", botId);
            cfg.put("secret_encrypted", sealedSecret);
            if (!botName.isEmpty()) {
                cfg.put("bot_display_name", botName);
            }
            ChannelInstallationRow row =
                    upsertChannelInstallation(ctx.workspaceId(), agentId, "wecom", cfg, ctx.userId());
            WorkspaceEvent.publish(
                    events, ctx, "wecom_installation:created", Map.of("id", row.id().toString()), null);
            return row;
        });

        return toWecomInstallationResponse(installed);
    }

    private static ChannelApiException classifyWecomSlotConflict(SlotOwnerRow owner, UUID callerWorkspaceId) {
        if (owner.workspaceId().equals(callerWorkspaceId)) {
            if (owner.agentArchivedAt() != null) {
                return new ChannelApiException(
                        409,
                        "wecom_bot_owned_by_archived_agent",
                        "this WeCom bot is connected to an archived agent in this workspace");
            }
            return new ChannelApiException(
                    409,
                    "wecom_bot_owned_by_same_workspace",
                    "this WeCom bot is already connected to another agent in this workspace");
        }
        return new ChannelApiException(
                409,
                "wecom_bot_owned_by_another_workspace",
                "this WeCom bot is already connected to another workspace");
    }

    private void probeWecomCredentials(String botId, String secret) {
        String targetUrl = ChannelCryptoSupport.propOrDefault(
                env, "MULTICA_WECOM_WS_URL", "wss://openws.work.weixin.qq.com");
        String frame;
        try {
            frame = ChannelCryptoSupport.JSON.writeValueAsString(Map.of(
                    "cmd", "aibot_subscribe",
                    "headers", Map.of("req_id", UUID.randomUUID().toString()),
                    "body", Map.of("bot_id", botId, "secret", secret)));
        } catch (IOException e) {
            throw new ChannelApiException(500, "failed to encode WeCom probe");
        }

        String responseText;
        if (targetUrl.startsWith("http://") || targetUrl.startsWith("https://")) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(targetUrl))
                        .timeout(Duration.ofSeconds(8))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(frame))
                        .build();
                HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    throw new ChannelApiException(
                            503, "wecom_credentials_unverifiable", "unable to verify WeCom credentials");
                }
                responseText = resp.body();
            } catch (ChannelApiException e) {
                throw e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ChannelApiException(
                        503, "wecom_credentials_unverifiable", "unable to verify WeCom credentials");
            } catch (Exception e) {
                throw new ChannelApiException(
                        503, "wecom_credentials_unverifiable", "unable to verify WeCom credentials");
            }
        } else {
            CompletableFuture<String> replyFuture = new CompletableFuture<>();
            StringBuilder buffer = new StringBuilder();
            WebSocket ws = null;
            try {
                ws = httpClient
                        .newWebSocketBuilder()
                        .connectTimeout(Duration.ofSeconds(8))
                        .buildAsync(URI.create(targetUrl), new WebSocket.Listener() {
                            @Override
                            public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                                buffer.append(data);
                                if (last) {
                                    replyFuture.complete(buffer.toString());
                                }
                                webSocket.request(1);
                                return null;
                            }

                            @Override
                            public void onError(WebSocket webSocket, Throwable error) {
                                replyFuture.completeExceptionally(error);
                            }
                        })
                        .get(8, TimeUnit.SECONDS);
                ws.sendText(frame, true).get(5, TimeUnit.SECONDS);
                responseText = replyFuture.get(8, TimeUnit.SECONDS);
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new ChannelApiException(
                        503, "wecom_credentials_unverifiable", "unable to verify WeCom credentials");
            } finally {
                if (ws != null) {
                    try {
                        ws.sendClose(WebSocket.NORMAL_CLOSURE, "done");
                    } catch (Exception ignored) {
                        ws.abort();
                    }
                }
            }
        }

        try {
            JsonNode json = ChannelCryptoSupport.JSON.readTree(responseText);
            int errcode = json.path("errcode").asInt(-1);
            if (errcode == 0) {
                return;
            }
            if (errcode == 40001 || errcode == 40013) {
                throw new ChannelApiException(
                        400, "wecom_credentials_rejected", "WeCom rejected bot_id or secret");
            }
            throw new ChannelApiException(
                    503, "wecom_credentials_unverifiable", "unable to verify WeCom credentials");
        } catch (ChannelApiException e) {
            throw e;
        } catch (IOException e) {
            throw new ChannelApiException(
                    503, "wecom_credentials_unverifiable", "unable to verify WeCom credentials");
        }
    }

    public ResponseEntity<Map<String, Object>> beginWecomScanInstall(
            HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        if (SecretBox.fromEnv(env, "MULTICA_WECOM_SECRET_KEY") == null || !isWecomScanSupported()) {
            throw new ChannelApiException(
                    503, "wecom_scan_install_unavailable", "wecom scan install not enabled", true);
        }

        String idempotencyKey = request.getHeader("Idempotency-Key");
        idempotencyKey = idempotencyKey == null ? "" : idempotencyKey.strip();
        if (idempotencyKey.isEmpty() || idempotencyKey.length() > 128) {
            throw new ChannelApiException(
                    400, null, "Idempotency-Key header is required (max 128 chars)", true);
        }

        UUID agentId = ChannelCryptoSupport.parseUuidOrBadRequest(request.getParameter("agent_id"), "agent_id");
        AgentSummary agent = loadAgentInWorkspace(ctx.workspaceId(), agentId);
        if (agent == null || agent.archived()) {
            throw new ChannelApiException(404, null, "agent not found in this workspace", true);
        }

        String requestHash = ChannelCryptoSupport.sha256Hex(idempotencyKey);

        Map<String, Object> body = txTemplate.execute(status -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtext('wecom_install_begin'), hashtext((?::uuid)::text))")
                    .param(ctx.workspaceId())
                    .query((rs, row) -> 1)
                    .list();

            List<Map<String, Object>> replay = jdbc.sql("""
                    SELECT id, agent_id, status FROM wecom_install_session
                    WHERE workspace_id = ? AND initiator_user_id = ? AND request_key_hash = ?
                    """)
                    .params(ctx.workspaceId(), ctx.userId(), requestHash)
                    .query((rs, row) -> Map.<String, Object>of(
                            "id", rs.getObject("id", UUID.class),
                            "agent_id", rs.getObject("agent_id", UUID.class),
                            "status", rs.getString("status")))
                    .list();
            if (!replay.isEmpty()) {
                UUID existingAgent = (UUID) replay.get(0).get("agent_id");
                if (!agentId.equals(existingAgent)) {
                    status.setRollbackOnly();
                    throw new ChannelApiException(
                            409, null, "Idempotency-Key already used for a different agent", true);
                }
                String st = (String) replay.get(0).get("status");
                return wecomBeginResponse((UUID) replay.get(0).get("id"), st);
            }

            List<UUID> activeInst = jdbc.sql("""
                    SELECT id FROM channel_installation
                    WHERE workspace_id = ? AND agent_id = ? AND channel_type = 'wecom' AND status = 'active'
                    """)
                    .params(ctx.workspaceId(), agentId)
                    .query((rs, row) -> rs.getObject("id", UUID.class))
                    .list();
            if (!activeInst.isEmpty()) {
                status.setRollbackOnly();
                throw new ChannelApiException(
                        409,
                        "wecom_agent_already_connected",
                        "this agent already has an active WeCom connection",
                        true);
            }

            List<Map<String, Object>> pending = jdbc.sql("""
                    SELECT id, status FROM wecom_install_session
                    WHERE workspace_id = ? AND agent_id = ? AND status IN ('creating', 'pending')
                    """)
                    .params(ctx.workspaceId(), agentId)
                    .query((rs, row) -> Map.<String, Object>of(
                            "id", rs.getObject("id", UUID.class), "status", rs.getString("status")))
                    .list();
            if (!pending.isEmpty()) {
                return wecomBeginResponse(
                        (UUID) pending.get(0).get("id"), (String) pending.get(0).get("status"));
            }

            Timestamp since = Timestamp.from(Instant.now().minus(Duration.ofMinutes(10)));
            Map<String, Long> counts = jdbc.sql("""
                    SELECT count(*)::bigint AS total,
                           count(*) FILTER (WHERE initiator_user_id = ?)::bigint AS by_user
                    FROM wecom_install_session
                    WHERE workspace_id = ? AND created_at >= ?
                    """)
                    .params(ctx.userId(), ctx.workspaceId(), since)
                    .query((rs, row) ->
                            Map.of("total", rs.getLong("total"), "by_user", rs.getLong("by_user")))
                    .single();
            if (counts.get("by_user") >= 5 || counts.get("total") >= 30) {
                status.setRollbackOnly();
                throw new ChannelApiException(
                        429,
                        "wecom_scan_install_rate_limited",
                        "too many WeCom scan install attempts; try again later",
                        true);
            }

            UUID createdId = jdbc.sql("""
                    INSERT INTO wecom_install_session (
                        workspace_id, agent_id, initiator_user_id, request_key_hash, status, poll_after
                    ) VALUES (?, ?, ?, ?, 'creating', now())
                    RETURNING id
                    """)
                    .params(ctx.workspaceId(), agentId, ctx.userId(), requestHash)
                    .query((rs, row) -> rs.getObject("id", UUID.class))
                    .single();
            return wecomBeginResponse(createdId, "creating");
        });

        return ResponseEntity.accepted()
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(body);
    }

    private static Map<String, Object> wecomBeginResponse(UUID sessionId, String status) {
        Map<String, Object> m = new LinkedHashMap<>(3);
        m.put("session_id", sessionId.toString());
        m.put("status", status);
        m.put("poll_interval_seconds", "creating".equals(status) ? 1 : 2);
        return m;
    }

    public ResponseEntity<Map<String, Object>> getWecomScanInstallStatus(
            HttpServletRequest request, ReadContext ctx, String sessionIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_WECOM_SECRET_KEY");
        if (box == null || !isWecomScanSupported()) {
            throw new ChannelApiException(503, null, "wecom scan install not enabled", true);
        }
        UUID sessionId = ChannelCryptoSupport.parseUuidOrBadRequest(sessionIdRaw, "session id");

        record WecomSessionRow(
                UUID workspaceId,
                String status,
                Object qrCodeUrlEncrypted,
                Timestamp expiresAt,
                UUID installationId,
                String errorReason) {}

        List<WecomSessionRow> rows = jdbc.sql("""
                SELECT workspace_id, status, qr_code_url_encrypted, expires_at, installation_id, error_reason
                FROM wecom_install_session
                WHERE id = ?
                """)
                .param(sessionId)
                .query((rs, row) -> new WecomSessionRow(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("status"),
                        rs.getObject("qr_code_url_encrypted"),
                        rs.getTimestamp("expires_at"),
                        rs.getObject("installation_id", UUID.class),
                        rs.getString("error_reason")))
                .list();
        if (rows.isEmpty() || !ctx.workspaceId().equals(rows.get(0).workspaceId())) {
            throw new ChannelApiException(404, null, "install session not found", true);
        }
        WecomSessionRow row = rows.get(0);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", row.status());
        out.put("poll_interval_seconds", "creating".equals(row.status()) ? 1 : 2);
        if ("pending".equals(row.status()) && row.qrCodeUrlEncrypted() != null) {
            String decryptedQr = null;
            if (row.qrCodeUrlEncrypted() instanceof byte[] b && b.length > 0) {
                decryptedQr = new String(box.open(b), StandardCharsets.UTF_8);
            } else if (row.qrCodeUrlEncrypted() instanceof String s && !s.isBlank()) {
                decryptedQr = box.openBase64ToString(s);
            }
            if (decryptedQr != null && !decryptedQr.isEmpty()) {
                out.put("qr_code_url", decryptedQr);
            }
            if (row.expiresAt() != null) {
                long secs = Math.max(0L, Duration.between(Instant.now(), row.expiresAt().toInstant()).getSeconds());
                out.put("expires_in_seconds", secs);
            } else {
                out.put("expires_in_seconds", 300L);
            }
        }
        if (row.installationId() != null) {
            out.put("installation_id", row.installationId().toString());
        }
        if (row.errorReason() != null && !row.errorReason().isEmpty()) {
            out.put("error_reason", row.errorReason());
        }
        return ResponseEntity.ok().header(HttpHeaders.CACHE_CONTROL, "no-store").body(out);
    }

    public void revokeWecomInstallation(HttpServletRequest request, ReadContext ctx, String installationIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        requireSecretBox("MULTICA_WECOM_SECRET_KEY", "wecom_not_configured", "wecom");
        UUID installationId = ChannelCryptoSupport.parseUuidOrBadRequest(installationIdRaw, "installation id");
        ChannelInstallationRow inst = getInstallationInWorkspace(installationId, ctx.workspaceId(), "wecom");
        if (inst == null) {
            throw new ChannelApiException(404, "wecom installation not found");
        }
        jdbc.sql("UPDATE channel_installation SET status = 'revoked', updated_at = now() WHERE id = ?")
                .param(inst.id())
                .update();
        WorkspaceEvent.publish(
                events, ctx, "wecom_installation:revoked", Map.of("id", inst.id().toString()), null);
    }

    // ── 2.2.6 Weixin (5 routes) ──────────────────────────────────────────────

    public Map<String, Object> listWeixinInstallations(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_WEIXIN_SECRET_KEY");
        if (box == null) {
            return Map.of("installations", List.of(), "configured", false, "install_supported", false);
        }
        List<ChannelInstallationRow> rows = listChannelInstallations(ctx.workspaceId(), "weixin");
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (ChannelInstallationRow row : rows) {
            JsonNode cfg = parseConfig(row.configJson());
            String status = row.status();
            if ("revoked".equals(status) && cfg.path("authorization_expired").asBoolean(false)) {
                status = "expired";
            }
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", row.id().toString());
            m.put("workspace_id", row.workspaceId().toString());
            m.put("agent_id", row.agentId().toString());
            m.put("bot_id", cfg.path("app_id").asText(""));
            m.put("user_id", cfg.path("user_id").asText(""));
            m.put("installer_user_id", row.installerUserId().toString());
            m.put("status", status);
            m.put("installed_at", ChannelCryptoSupport.formatTimestamp(row.installedAt()));
            out.add(m);
        }
        return Map.of("installations", out, "configured", true, "install_supported", true);
    }

    private record WeixinSessionRow(
            UUID id,
            UUID workspaceId,
            UUID agentId,
            UUID initiatorUserId,
            String status,
            byte[] stateEncrypted,
            UUID installationId,
            Timestamp expiresAt) {}

    private WeixinSessionRow mapWeixinSession(ResultSet rs, int rowNum) throws SQLException {
        return new WeixinSessionRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("agent_id", UUID.class),
                rs.getObject("initiator_user_id", UUID.class),
                rs.getString("status"),
                rs.getBytes("state_encrypted"),
                rs.getObject("installation_id", UUID.class),
                rs.getTimestamp("expires_at"));
    }

    public ResponseEntity<Map<String, Object>> beginWeixinLogin(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_WEIXIN_SECRET_KEY");
        if (box == null) {
            throw new ChannelApiException(403, "weixin_not_configured", "WeChat integration is not enabled", true);
        }

        UUID agentId = ChannelCryptoSupport.parseUuidOrBadRequest(request.getParameter("agent_id"), "agent_id");
        AgentSummary agent = loadAgentInWorkspace(ctx.workspaceId(), agentId);
        if (agent == null || agent.archived()) {
            throw new ChannelApiException(404, null, "agent not found in this workspace", true);
        }
        if (!canManageAgent(ctx, agent)) {
            throw new ChannelApiException(403, null, "insufficient permissions", true);
        }

        String defaultBase = "https://ilinkai.weixin.qq.com";
        String apiBase = stripTrailingSlash(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_WEIXIN_API_BASE_URL", defaultBase));

        List<String> localTokens = new ArrayList<>();
        List<ChannelInstallationRow> existing = jdbc.sql("""
                SELECT * FROM channel_installation
                WHERE workspace_id = ? AND agent_id = ? AND channel_type = 'weixin'
                """)
                .params(ctx.workspaceId(), agentId)
                .query(this::mapInstallation)
                .list();
        if (!existing.isEmpty()
                && "active".equals(existing.get(0).status())
                && ctx.userId().equals(existing.get(0).installerUserId())) {
            JsonNode cfg = parseConfig(existing.get(0).configJson());
            String encTok = cfg.path("bot_token_encrypted").asText("");
            if (!encTok.isEmpty()) {
                localTokens.add(box.openBase64ToString(encTok));
            }
        }

        JsonNode qrJson = callWeixinIlink(
                apiBase,
                "POST",
                "/ilink/bot/get_bot_qrcode?bot_type=3",
                Map.of("local_token_list", localTokens));
        String qrcode = qrJson.path("qrcode").asText("").strip();
        String qrContent = qrJson.path("qrcode_img_content").asText("").strip();
        if (qrcode.isEmpty() || qrContent.isEmpty()) {
            throw new ChannelApiException(502, null, "invalid WeChat provider response", true);
        }

        byte[] sealedState;
        try {
            sealedState = box.seal(ChannelCryptoSupport.JSON.writeValueAsBytes(
                    Map.of("qrcode", qrcode, "content", qrContent, "base_url", defaultBase)));
        } catch (IOException e) {
            throw new ChannelApiException(500, null, "failed to seal WeChat login state", true);
        }

        UUID sessionId = UuidV7.generate();
        WeixinSessionRow created = txTemplate.execute(status -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtext('weixin-login'), hashtext(?::text))")
                    .param(agentId + ":" + ctx.userId())
                    .query((rs, row) -> 1)
                    .list();
            jdbc.sql("""
                    UPDATE weixin_login_session
                    SET status = 'cancelled', state_encrypted = ''::bytea, lease_token = NULL, lease_expires_at = NULL
                    WHERE workspace_id = ? AND agent_id = ? AND initiator_user_id = ?
                      AND (status IN ('wait', 'scaned', 'scaned_but_redirect') OR strpos(status, 'need_verifycode') > 0)
                    """)
                    .params(ctx.workspaceId(), agentId, ctx.userId())
                    .update();
            return jdbc.sql("""
                    INSERT INTO weixin_login_session (
                        id, workspace_id, agent_id, initiator_user_id, state_encrypted, expires_at
                    ) VALUES (?, ?, ?, ?, ?, now() + interval '5 minutes')
                    RETURNING *
                    """)
                    .params(sessionId, ctx.workspaceId(), agentId, ctx.userId(), sealedState)
                    .query(this::mapWeixinSession)
                    .single();
        });

        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(toWeixinLoginView(created, box));
    }

    public ResponseEntity<Map<String, Object>> pollWeixinLogin(
            HttpServletRequest request, ReadContext ctx, String loginIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_WEIXIN_SECRET_KEY");
        if (box == null) {
            throw new ChannelApiException(403, "weixin_not_configured", "WeChat integration is not enabled", true);
        }
        UUID loginId = ChannelCryptoSupport.parseUuidOrBadRequest(loginIdRaw, "login id");

        JsonNode body = ChannelCryptoSupport.readJsonObject(
                request, ChannelCryptoSupport.MAX_WEIXIN_POLL_BODY_BYTES, true, true);
        String verifyCode = body.path("verify_code").asText("").strip();
        if (verifyCode.length() > 12 || !verifyCode.chars().allMatch(c -> c >= '0' && c <= '9')) {
            throw new ChannelApiException(400, null, "enter the numeric code shown on your phone", true);
        }

        UUID leaseToken = UuidV7.generate();
        List<WeixinSessionRow> claimedList = jdbc.sql("""
                UPDATE weixin_login_session
                SET lease_token = ?, lease_expires_at = now() + interval '50 seconds'
                WHERE id = ? AND workspace_id = ? AND initiator_user_id = ? AND expires_at > now()
                  AND (status IN ('wait', 'scaned', 'scaned_but_redirect') OR strpos(status, 'need_verifycode') > 0)
                  AND (lease_expires_at IS NULL OR lease_expires_at < now())
                RETURNING *
                """)
                .params(leaseToken, loginId, ctx.workspaceId(), ctx.userId())
                .query(this::mapWeixinSession)
                .list();

        if (claimedList.isEmpty()) {
            WeixinSessionRow current = loadWeixinSession(loginId, ctx.workspaceId(), ctx.userId());
            if (current == null) {
                throw new ChannelApiException(404, null, "WeChat login session not found", true);
            }
            Map<String, Object> view = toWeixinLoginView(current, box);
            if (isWeixinPendingStatus((String) view.get("status"))) {
                throw new ChannelApiException(409, null, "login is already being checked", true);
            }
            return ResponseEntity.ok().header(HttpHeaders.CACHE_CONTROL, "no-store").body(view);
        }

        WeixinSessionRow claimed = claimedList.get(0);
        try {
            JsonNode stateJson = ChannelCryptoSupport.JSON.readTree(box.open(claimed.stateEncrypted()));
            String qrcode = stateJson.path("qrcode").asText("").strip();
            String stateBase = stateJson.path("base_url").asText("https://ilinkai.weixin.qq.com");
            String apiBase = stripTrailingSlash(
                    ChannelCryptoSupport.propOrDefault(env, "MULTICA_WEIXIN_API_BASE_URL", stateBase));

            StringBuilder path = new StringBuilder("/ilink/bot/get_qrcode_status?qrcode=")
                    .append(URLEncoder.encode(qrcode, StandardCharsets.UTF_8));
            if (!verifyCode.isEmpty()) {
                path.append("&verify_code=").append(URLEncoder.encode(verifyCode, StandardCharsets.UTF_8));
            }
            JsonNode statusJson = callWeixinIlink(apiBase, "GET", path.toString(), null);
            String newStatus = statusJson.path("status").asText("").strip();

            if ("confirmed".equals(newStatus)) {
                String botToken = statusJson.path("bot_token").asText("").strip();
                String botId = statusJson.path("ilink_bot_id").asText("").strip();
                String ilinkUserId = statusJson.path("ilink_user_id").asText("").strip();
                String respBase = statusJson.path("baseurl").asText(defaultWeixinBaseUrl(stateBase)).strip();
                if (botToken.isEmpty() || botId.isEmpty() || ilinkUserId.isEmpty()) {
                    throw new ChannelApiException(502, null, "invalid WeChat provider response", true);
                }
                String sealedToken = box.sealToBase64(botToken);

                txTemplate.executeWithoutResult(txStatus -> {
                    List<WeixinSessionRow> locked = jdbc.sql("""
                            SELECT * FROM weixin_login_session
                            WHERE id = ? AND lease_token = ? AND expires_at > now()
                              AND (status IN ('wait', 'scaned', 'scaned_but_redirect') OR strpos(status, 'need_verifycode') > 0)
                            FOR UPDATE
                            """)
                            .params(loginId, leaseToken)
                            .query(this::mapWeixinSession)
                            .list();
                    if (locked.isEmpty()) {
                        txStatus.setRollbackOnly();
                        throw new ChannelApiException(409, null, "login session state changed", true);
                    }
                    AgentSummary agent = loadAgentInWorkspace(ctx.workspaceId(), claimed.agentId());
                    if (agent == null || agent.archived() || !canManageAgent(ctx, agent)) {
                        txStatus.setRollbackOnly();
                        throw new ChannelApiException(403, null, "workspace or agent access changed", true);
                    }
                    SlotOwnerRow slotOwner = lockAndInspectSlot("weixin", botId);
                    if (slotOwner != null && slotOwner.isLiveConflict(ctx.workspaceId(), claimed.agentId())) {
                        txStatus.setRollbackOnly();
                        throw new ChannelApiException(
                                409,
                                "weixin_already_connected",
                                "this WeChat bot is already connected; disconnect it before changing its agent",
                                true);
                    }
                    reclaimDeadSlot("weixin", botId, ctx.workspaceId(), claimed.agentId());

                    Map<String, Object> cfg = new LinkedHashMap<>();
                    cfg.put("app_id", botId);
                    cfg.put("user_id", ilinkUserId);
                    cfg.put("base_url", respBase);
                    cfg.put("bot_token_encrypted", sealedToken);
                    ChannelInstallationRow inst = upsertChannelInstallation(
                            ctx.workspaceId(), claimed.agentId(), "weixin", cfg, ctx.userId());

                    jdbc.sql("""
                            INSERT INTO channel_user_binding (
                                workspace_id, multica_user_id, installation_id,
                                channel_type, channel_user_id, config
                            ) VALUES (?, ?, ?, 'weixin', ?, '{}'::jsonb)
                            ON CONFLICT (installation_id, channel_user_id) DO UPDATE SET
                                bound_at = now()
                            WHERE channel_user_binding.multica_user_id = EXCLUDED.multica_user_id
                            """)
                            .params(ctx.workspaceId(), ctx.userId(), inst.id(), ilinkUserId)
                            .update();

                    jdbc.sql("""
                            INSERT INTO weixin_account_state (installation_id, bot_id, user_id)
                            VALUES (?, ?, ?)
                            ON CONFLICT (installation_id) DO UPDATE SET
                                bot_id = EXCLUDED.bot_id,
                                user_id = EXCLUDED.user_id,
                                get_updates_buf = '',
                                context_token_encrypted = '',
                                context_time_ms = 0,
                                updated_at = now()
                            """)
                            .params(inst.id(), botId, ilinkUserId)
                            .update();

                    jdbc.sql("""
                            UPDATE weixin_login_session
                            SET status = 'confirmed', state_encrypted = ''::bytea,
                                installation_id = ?, lease_token = NULL, lease_expires_at = NULL
                            WHERE id = ? AND lease_token = ?
                            """)
                            .params(inst.id(), loginId, leaseToken)
                            .update();

                    WorkspaceEvent.publish(
                            events,
                            new WorkspaceEvent(
                                    "weixin_installation:created",
                                    ctx.workspaceId(),
                                    "user",
                                    ctx.userId(),
                                    Map.of("id", inst.id().toString()),
                                    null));
                });
            } else {
                byte[] nextSealed = new byte[0];
                if (isWeixinPendingStatus(newStatus)) {
                    nextSealed = claimed.stateEncrypted();
                }
                jdbc.sql("""
                        UPDATE weixin_login_session
                        SET status = ?, state_encrypted = ?, lease_token = NULL, lease_expires_at = NULL
                        WHERE id = ? AND lease_token = ?
                        """)
                        .params(newStatus, nextSealed, loginId, leaseToken)
                        .update();
            }
        } catch (ChannelApiException e) {
            throw e;
        } catch (IOException e) {
            throw new ChannelApiException(502, null, "invalid WeChat provider response", true);
        } finally {
            jdbc.sql("UPDATE weixin_login_session SET lease_token = NULL, lease_expires_at = NULL WHERE id = ? AND lease_token = ?")
                    .params(loginId, leaseToken)
                    .update();
        }

        WeixinSessionRow updated = loadWeixinSession(loginId, ctx.workspaceId(), ctx.userId());
        if (updated == null) {
            throw new ChannelApiException(404, null, "WeChat login session not found", true);
        }
        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(toWeixinLoginView(updated, box));
    }

    public void cancelWeixinLogin(HttpServletRequest request, ReadContext ctx, String loginIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        requireSecretBox("MULTICA_WEIXIN_SECRET_KEY", "weixin_not_configured", "weixin");
        UUID loginId = ChannelCryptoSupport.parseUuidOrBadRequest(loginIdRaw, "login id");
        jdbc.sql("""
                UPDATE weixin_login_session
                SET status = 'cancelled', state_encrypted = ''::bytea, lease_token = NULL, lease_expires_at = NULL
                WHERE id = ? AND workspace_id = ? AND initiator_user_id = ?
                  AND (status IN ('wait', 'scaned', 'scaned_but_redirect') OR strpos(status, 'need_verifycode') > 0)
                """)
                .params(loginId, ctx.workspaceId(), ctx.userId())
                .update();
    }

    public void revokeWeixinInstallation(HttpServletRequest request, ReadContext ctx, String installationIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        requireSecretBox("MULTICA_WEIXIN_SECRET_KEY", "weixin_not_configured", "weixin");
        UUID installationId = ChannelCryptoSupport.parseUuidOrBadRequest(installationIdRaw, "installation id");
        ChannelInstallationRow inst = getInstallationInWorkspace(installationId, ctx.workspaceId(), "weixin");
        if (inst == null) {
            throw new ChannelApiException(404, "WeChat connection not found");
        }
        requireCanManageAgentOrAdmin(ctx, inst.agentId(), true);
        txTemplate.executeWithoutResult(status -> {
            jdbc.sql("UPDATE channel_installation SET status = 'revoked', updated_at = now() WHERE id = ?")
                    .param(inst.id())
                    .update();
            jdbc.sql("DELETE FROM weixin_account_state WHERE installation_id = ?")
                    .param(inst.id())
                    .update();
            WorkspaceEvent.publish(
                    events, ctx, "weixin_installation:revoked", Map.of("id", inst.id().toString()), null);
        });
    }

    private WeixinSessionRow loadWeixinSession(UUID id, UUID workspaceId, UUID initiatorUserId) {
        List<WeixinSessionRow> rows = jdbc.sql("""
                SELECT * FROM weixin_login_session
                WHERE id = ? AND workspace_id = ? AND initiator_user_id = ?
                """)
                .params(id, workspaceId, initiatorUserId)
                .query(this::mapWeixinSession)
                .list();
        return rows.isEmpty() ? null : rows.get(0);
    }

    private Map<String, Object> toWeixinLoginView(WeixinSessionRow row, SecretBox box) {
        String status = row.status();
        if (isWeixinPendingStatus(status)
                && row.expiresAt() != null
                && !row.expiresAt().toInstant().isAfter(Instant.now())) {
            status = "expired";
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", row.id().toString());
        out.put("status", status);
        if (isWeixinPendingStatus(status) && row.stateEncrypted() != null && row.stateEncrypted().length > 0) {
            try {
                JsonNode state = ChannelCryptoSupport.JSON.readTree(box.open(row.stateEncrypted()));
                String qrUrl = state.path("content").asText("");
                if (!qrUrl.isEmpty()) {
                    out.put("qr_code_url", qrUrl);
                }
            } catch (IOException ignored) {
                // Keep view readable if state is unreadable.
            }
        }
        if (row.installationId() != null) {
            out.put("installation_id", row.installationId().toString());
        }
        out.put("expires_at", ChannelCryptoSupport.formatTimestamp(row.expiresAt()));
        return out;
    }

    private static boolean isWeixinPendingStatus(String status) {
        return "wait".equals(status)
                || "scaned".equals(status)
                || "scaned_but_redirect".equals(status)
                || (status != null && status.contains("need_verifycode"));
    }

    private static String defaultWeixinBaseUrl(String candidate) {
        return (candidate == null || candidate.isBlank()) ? "https://ilinkai.weixin.qq.com" : candidate;
    }

    private JsonNode callWeixinIlink(String baseUrl, String method, String pathAndQuery, Object bodyObj) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(baseUrl + pathAndQuery))
                .timeout(Duration.ofSeconds(15))
                .header("iLink-App-Id", "bot")
                .header("iLink-App-ClientVersion", String.valueOf((2 << 16) | (4 << 8) | 10));
        try {
            if ("POST".equals(method)) {
                byte[] payload = ChannelCryptoSupport.JSON.writeValueAsBytes(
                        bodyObj == null ? Map.of() : bodyObj);
                builder.header("Content-Type", "application/json")
                        .header("AuthorizationType", "ilink_bot_token")
                        .header(
                                "X-WECHAT-UIN",
                                Base64.getEncoder().encodeToString("100001".getBytes(StandardCharsets.UTF_8)))
                        .POST(HttpRequest.BodyPublishers.ofByteArray(payload));
            } else {
                builder.GET();
            }
            HttpResponse<byte[]> resp = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                throw new ChannelApiException(502, null, "WeChat provider rejected request", true);
            }
            JsonNode json = ChannelCryptoSupport.JSON.readTree(resp.body());
            int errCode = json.path("errcode").asInt(0);
            int ret = json.path("ret").asInt(0);
            if (errCode != 0 || ret != 0) {
                throw new ChannelApiException(502, null, "WeChat provider returned error", true);
            }
            return json;
        } catch (ChannelApiException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ChannelApiException(503, null, "WeChat provider unavailable", true);
        } catch (Exception e) {
            throw new ChannelApiException(503, null, "WeChat provider unavailable", true);
        }
    }

    private static int parseBoundedIntParam(String raw, int defaultVal, int min, int max, String name) {
        if (raw == null || raw.isBlank()) {
            return defaultVal;
        }
        try {
            int val = Integer.parseInt(raw.strip());
            if (val < min || val > max) {
                throw new ChannelApiException(400, "invalid " + name);
            }
            return val;
        } catch (NumberFormatException e) {
            throw new ChannelApiException(400, "invalid " + name);
        }
    }

    private static String stripTrailingSlash(String url) {
        String s = url == null ? "" : url.strip();
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        return s;
    }
}
