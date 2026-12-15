package ai.multica.server.chat;

import static java.util.stream.Collectors.groupingBy;

import ai.multica.server.GoDuration;
import ai.multica.server.auth.CloudFrontCookies;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.chat.ChatModels.AgentRow;
import ai.multica.server.chat.ChatModels.AttachmentView;
import ai.multica.server.chat.ChatModels.SessionRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;

/**
 * Shared Chat authorization gates, agent visibility/invocation checks, runtime readiness checks,
 * private-project visibility checks, and attachment URL projection.
 */
@Component
public class ChatAccessSupport {
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");
    private static final SqlcQueries ATTACHMENT_SQL = SqlcQueries.load("attachment.sql");

    private static final String GET_CHAT_SESSION_IN_WORKSPACE =
            CHAT_SQL.statement("GetChatSessionInWorkspace", "id", "workspace_id");
    private static final String GET_PUBLIC_CHAT_SESSION_IN_WORKSPACE =
            CHAT_SQL.statement("GetPublicChatSessionInWorkspace", "id", "workspace_id");
    private static final String BY_CHAT_MESSAGES =
            ATTACHMENT_SQL.statement("ListAttachmentsByChatMessageIDs", "message_ids", "workspace_id");

    private static final Pattern STABLE_ATTACHMENTS =
            Pattern.compile("(?U)(?:^|,)\\s*stable_attachment_urls\\s*(?:,|$)");
    private static final Set<String> SIGNATURE_PARAMS =
            Set.of("Signature", "X-Amz-Signature", "Key-Pair-Id", "Expires", "X-Amz-Expires");

    public record ResolvedActor(String type, UUID id, TaskActor taskActor) {
        public boolean isAgent() {
            return "agent".equals(type);
        }
    }

    public record AgentReadiness(boolean ready, String code, String message) {
        public static AgentReadiness ok() {
            return new AgentReadiness(true, null, null);
        }
    }

    public record TurnTaskContext(
            UUID taskId,
            UUID chatSessionId,
            UUID agentId,
            UUID initiatorUserId,
            UUID originatorUserId,
            UUID chatInputTaskId,
            Long channelContextRevision,
            SessionRow session) {}

    private final JdbcClient jdbc;
    private final CloudFrontCookies signer;
    private final boolean localStorage;
    private final boolean cdnConfigured;
    private final boolean signingEnabled;
    private final String publicBaseUrl;
    private final Duration downloadTtl;

    public ChatAccessSupport(JdbcClient jdbc, CloudFrontCookies signer, Environment env) {
        this.jdbc = jdbc;
        this.signer = signer;
        this.localStorage = env.getProperty("S3_BUCKET", "").isEmpty();
        this.cdnConfigured = !env.getProperty("CLOUDFRONT_DOMAIN", "").isEmpty();
        this.signingEnabled = !env.getProperty("CLOUDFRONT_KEY_PAIR_ID", "").isEmpty();
        this.publicBaseUrl = env.getProperty("MULTICA_PUBLIC_URL", "").strip().replaceFirst("/+$", "");
        this.downloadTtl = parseAttachmentTtl(env.getProperty("ATTACHMENT_DOWNLOAD_URL_TTL", ""));
    }

    public ResolvedActor resolveActor(HttpServletRequest request, ReadContext ctx) {
        TaskActor task = TaskActor.from(request);
        if (task != null && ctx.workspaceId().equals(task.workspaceId())) {
            Boolean exists = jdbc.sql("SELECT EXISTS (SELECT 1 FROM agent WHERE id = ? AND workspace_id = ?)")
                    .params(task.agentId(), ctx.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (Boolean.TRUE.equals(exists)) {
                return new ResolvedActor("agent", task.agentId(), task);
            }
        }
        return new ResolvedActor("member", ctx.userId(), null);
    }

    public void requireChatOwnerAccess(HttpServletRequest request, ReadContext ctx) {
        TaskActor task = TaskActor.from(request);
        if (task == null) {
            return;
        }
        Boolean representsOwner = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM agent_task_queue q
                    JOIN agent a ON a.id = q.agent_id AND a.workspace_id = :ws
                    JOIN agent_runtime rt ON rt.id = q.runtime_id AND rt.workspace_id = :ws
                    WHERE q.id = :task
                      AND q.agent_id = :agent
                      AND q.status NOT IN ('completed', 'failed', 'cancelled')
                      AND q.originator_user_id = :user
                      AND (a.owner_id IS NULL OR a.owner_id = :user)
                      AND rt.owner_id = :user
                )
                """)
                .param("ws", ctx.workspaceId())
                .param("task", task.taskId())
                .param("agent", task.agentId())
                .param("user", ctx.userId())
                .query(Boolean.class)
                .single();
        if (!Boolean.TRUE.equals(representsOwner)) {
            throw ChatApiException.of(403, "chat access requires the session owner's verified human trigger");
        }
    }

    public SessionRow loadChatSessionForUser(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        UUID sessionId = parseUuidOr400(rawSessionId, "chat session id");
        requireChatOwnerAccess(request, ctx);
        SessionRow session = jdbc.sql(GET_CHAT_SESSION_IN_WORKSPACE)
                .param("id", sessionId)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> mapSessionRow(rs))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "chat session not found"));
        if (!ctx.userId().equals(session.creatorId())) {
            throw ChatApiException.of(403, "not your chat session");
        }
        return session;
    }

    public record GatedSession(SessionRow session, AgentRow agent) {}

    public GatedSession gateChatSessionForUser(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        SessionRow session = loadChatSessionForUser(request, ctx, rawSessionId);
        AgentRow agent = loadAgentInWorkspace(ctx.workspaceId(), session.agentId());
        ResolvedActor actor = resolveActor(request, ctx);
        if (!canAccessPrivateAgent(ctx, actor, agent)) {
            throw ChatApiException.of(403, "you do not have access to this agent");
        }
        return new GatedSession(session, agent);
    }

    public GatedSession gatePublicChatSessionForUser(
            HttpServletRequest request, ReadContext ctx, String rawSessionId) {
        GatedSession gated = gateChatSessionForUser(request, ctx, rawSessionId);
        SessionRow publicSession = jdbc.sql(GET_PUBLIC_CHAT_SESSION_IN_WORKSPACE)
                .param("id", gated.session().id())
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> mapSessionRow(rs))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "chat session not found"));
        return new GatedSession(publicSession, gated.agent());
    }

    public TurnTaskContext requireChatTurnTask(
            HttpServletRequest request, ReadContext ctx, String nonTaskTokenMessage, String nonChatTaskMessage) {
        TaskActor actor = TaskActor.from(request);
        if (actor == null) {
            throw ChatApiException.of(403, nonTaskTokenMessage);
        }
        if (actor.taskId() == null) {
            throw ChatApiException.of(400, "invalid task id");
        }
        record TaskRow(
                UUID id,
                UUID chatSessionId,
                UUID agentId,
                UUID initiatorUserId,
                UUID originatorUserId,
                UUID chatInputTaskId,
                Long channelContextRevision) {}
        TaskRow task = jdbc.sql("""
                SELECT id, chat_session_id, agent_id, initiator_user_id, originator_user_id,
                       chat_input_task_id, channel_context_revision
                FROM agent_task_queue WHERE id = ?
                """)
                .param(actor.taskId())
                .query((rs, i) -> {
                    long rev = rs.getLong("channel_context_revision");
                    Long revBoxed = rs.wasNull() ? null : rev;
                    return new TaskRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("chat_session_id", UUID.class),
                            rs.getObject("agent_id", UUID.class),
                            rs.getObject("initiator_user_id", UUID.class),
                            rs.getObject("originator_user_id", UUID.class),
                            rs.getObject("chat_input_task_id", UUID.class),
                            revBoxed);
                })
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "task not found"));
        if (task.chatSessionId() == null) {
            throw ChatApiException.of(400, nonChatTaskMessage);
        }
        SessionRow session = jdbc.sql("SELECT * FROM chat_session WHERE id = ?")
                .param(task.chatSessionId())
                .query((rs, i) -> mapSessionRow(rs))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "chat session not found"));
        if (!ctx.workspaceId().equals(session.workspaceId())) {
            throw ChatApiException.of(403, "chat session does not belong to this workspace");
        }
        return new TurnTaskContext(
                task.id(),
                task.chatSessionId(),
                task.agentId(),
                task.initiatorUserId(),
                task.originatorUserId(),
                task.chatInputTaskId(),
                task.channelContextRevision(),
                session);
    }

    public AgentRow loadAgentInWorkspace(UUID workspaceId, UUID agentId) {
        return jdbc.sql("""
                SELECT id, workspace_id, runtime_id, owner_id, name, kind,
                       COALESCE(system_key, '') AS system_key,
                       COALESCE(permission_mode, 'owner_only') AS permission_mode,
                       archived_at
                FROM agent
                WHERE id = ? AND workspace_id = ?
                """)
                .params(agentId, workspaceId)
                .query((rs, i) -> new AgentRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("owner_id", UUID.class),
                        rs.getString("name"),
                        rs.getString("kind"),
                        rs.getString("system_key"),
                        rs.getString("permission_mode"),
                        rs.getTimestamp("archived_at")))
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "agent not found"));
    }

    public Set<UUID> accessibleUserAgentIds(ReadContext ctx, ResolvedActor actor) {
        if (actor.isAgent()) {
            return new LinkedHashSet<>(jdbc.sql("""
                    SELECT id FROM agent WHERE workspace_id = ? AND kind = 'user'
                    """)
                    .param(ctx.workspaceId())
                    .query(UUID.class)
                    .list());
        }
        boolean admin = "owner".equals(ctx.role()) || "admin".equals(ctx.role());
        return new LinkedHashSet<>(jdbc.sql("""
                SELECT a.id FROM agent a
                WHERE a.workspace_id = :ws AND a.kind = 'user'
                  AND (:admin
                       OR a.owner_id IS NULL
                       OR a.owner_id = :user
                       OR (a.permission_mode = 'public_to' AND EXISTS (
                           SELECT 1 FROM agent_invocation_target t
                           WHERE t.agent_id = a.id
                             AND (t.target_type = 'workspace'
                                  OR (t.target_type = 'member' AND t.target_id = :user))
                       )))
                """)
                .param("ws", ctx.workspaceId())
                .param("admin", admin)
                .param("user", actor.id())
                .query(UUID.class)
                .list());
    }

    public boolean canAccessPrivateAgent(ReadContext ctx, ResolvedActor actor, AgentRow agent) {
        if (actor.isAgent()) {
            return true;
        }
        if ("owner".equals(ctx.role()) || "admin".equals(ctx.role())) {
            return true;
        }
        if (agent.ownerId() == null || agent.ownerId().equals(actor.id())) {
            return true;
        }
        if (!"public_to".equals(agent.permissionMode())) {
            return false;
        }
        Boolean targeted = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM agent_invocation_target
                    WHERE agent_id = ?
                      AND (target_type = 'workspace' OR (target_type = 'member' AND target_id = ?))
                )
                """)
                .params(agent.id(), actor.id())
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(targeted);
    }

    public boolean canInvokeAgent(HttpServletRequest request, ReadContext ctx, AgentRow agent) {
        UUID effectiveUserId = resolveEffectiveInvokeUser(request, ctx);
        return memberMayInvokeAgent(ctx.workspaceId(), effectiveUserId, agent);
    }

    public boolean memberMayInvokeAgent(UUID workspaceId, UUID effectiveUserId, AgentRow agent) {
        if (effectiveUserId == null) {
            return false;
        }
        Boolean activeNonGuest = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM member
                    WHERE workspace_id = ? AND user_id = ? AND role IN ('owner', 'admin', 'member')
                )
                """)
                .params(workspaceId, effectiveUserId)
                .query(Boolean.class)
                .single();
        if (!Boolean.TRUE.equals(activeNonGuest)) {
            return false;
        }
        if (agent.ownerId() == null || effectiveUserId.equals(agent.ownerId())) {
            return true;
        }
        if (!"public_to".equals(agent.permissionMode())) {
            return false;
        }
        Boolean targeted = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM agent_invocation_target
                    WHERE agent_id = ?
                      AND (target_type = 'workspace' OR (target_type = 'member' AND target_id = ?))
                )
                """)
                .params(agent.id(), effectiveUserId)
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(targeted);
    }

    public UUID resolveEffectiveInvokeUser(HttpServletRequest request, ReadContext ctx) {
        TaskActor task = TaskActor.from(request);
        if (task == null) {
            return ctx.userId();
        }
        return jdbc.sql("""
                SELECT originator_user_id FROM agent_task_queue
                WHERE id = ? AND agent_id = ?
                  AND status NOT IN ('completed', 'failed', 'cancelled')
                """)
                .params(task.taskId(), task.agentId())
                .query((rs, i) -> rs.getObject("originator_user_id", UUID.class))
                .optional()
                .orElse(null);
    }

    public AgentReadiness checkAgentReadiness(AgentRow agent) {
        if (agent.archivedAt() != null) {
            return new AgentReadiness(false, "agent_archived", "chat agent is archived");
        }
        if (agent.runtimeId() == null) {
            return new AgentReadiness(false, "no_runtime", "agent has no runtime configured");
        }
        String rtStatus = jdbc.sql("SELECT status FROM agent_runtime WHERE id = ?")
                .param(agent.runtimeId())
                .query(String.class)
                .optional()
                .orElse(null);
        if (rtStatus == null) {
            return new AgentReadiness(false, "no_runtime", "agent runtime not found");
        }
        if ("offline".equalsIgnoreCase(rtStatus)) {
            return new AgentReadiness(false, "runtime_offline", "agent runtime is offline");
        }
        return AgentReadiness.ok();
    }

    public void requireChatProjectVisible(
            ReadContext ctx, UUID projectId, UUID agentOwnerId) {
        if (projectId == null) {
            return;
        }
        String visibility = jdbc.sql("""
                SELECT visibility FROM project WHERE id = ? AND workspace_id = ?
                """)
                .params(projectId, ctx.workspaceId())
                .query(String.class)
                .optional()
                .orElseThrow(() -> ChatApiException.of(404, "project not found"));
        if ("private".equals(visibility)) {
            if (!userCanSeePrivateProject(ctx.workspaceId(), projectId, ctx.userId())) {
                throw ChatApiException.of(404, "project not found");
            }
            if (agentOwnerId != null
                    && !userCanSeePrivateProject(ctx.workspaceId(), projectId, agentOwnerId)) {
                throw ChatApiException.of(404, "project not found");
            }
        }
    }

    public boolean userCanSeePrivateProject(UUID workspaceId, UUID projectId, UUID userId) {
        if (userId == null) {
            return false;
        }
        Boolean ok = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM project_member
                    WHERE workspace_id = ? AND project_id = ? AND user_id = ?
                )
                """)
                .params(workspaceId, projectId, userId)
                .query(Boolean.class)
                .single();
        return Boolean.TRUE.equals(ok);
    }

    public Map<UUID, List<AttachmentView>> attachmentsByChatMessages(
            UUID workspaceId, List<UUID> messageIds, HttpServletRequest request) {
        if (messageIds == null || messageIds.isEmpty()) {
            return Map.of();
        }
        String capabilities = request == null ? null : request.getHeader("X-Client-Capabilities");
        var stmt = jdbc.sql(BY_CHAT_MESSAGES)
                .param("workspace_id", workspaceId)
                .param("message_ids", new SqlArrayValue("uuid", messageIds.toArray()));
        return readAttachmentRows(stmt, capabilities).stream()
                .filter(a -> a.chatMessageId() != null)
                .collect(groupingBy(AttachmentView::chatMessageId));
    }

    public List<AttachmentView> attachmentsByIdsOrdered(
            UUID workspaceId, List<UUID> attachmentIds, HttpServletRequest request) {
        if (attachmentIds == null || attachmentIds.isEmpty()) {
            return List.of();
        }
        String capabilities = request == null ? null : request.getHeader("X-Client-Capabilities");
        var stmt = jdbc.sql("""
                SELECT * FROM attachment
                WHERE workspace_id = :workspace_id AND id = ANY(:ids)
                """)
                .param("workspace_id", workspaceId)
                .param("ids", new SqlArrayValue("uuid", attachmentIds.toArray()));
        Map<UUID, AttachmentView> byId = new LinkedHashMap<>();
        for (AttachmentView view : readAttachmentRows(stmt, capabilities)) {
            byId.put(view.id(), view);
        }
        return attachmentIds.stream()
                .map(byId::get)
                .filter(java.util.Objects::nonNull)
                .toList();
    }

    private List<AttachmentView> readAttachmentRows(JdbcClient.StatementSpec stmt, String capabilities) {
        boolean stable = capabilities != null && STABLE_ATTACHMENTS.matcher(capabilities).find();
        return stmt.query((rs, i) -> {
                    UUID id = rs.getObject("id", UUID.class);
                    String path = "/api/attachments/" + id;
                    String raw = rs.getString("url");
                    String download = resolveDownloadUrl(raw, path + "/download", stable);
                    String markdown = !localStorage && cdnConfigured && !signingEnabled && isDurableUrl(raw)
                            ? raw
                            : publicBaseUrl + path + "/download";
                    String contentType = rs.getString("content_type");
                    long size = rs.getLong("size_bytes");
                    Integer width = rs.getObject("width", Integer.class);
                    Integer height = rs.getObject("height", Integer.class);
                    if (width == null || height == null) {
                        width = null;
                        height = null;
                    }
                    return new AttachmentView(
                            id,
                            rs.getObject("workspace_id", UUID.class),
                            rs.getObject("issue_id", UUID.class),
                            rs.getObject("comment_id", UUID.class),
                            rs.getObject("chat_session_id", UUID.class),
                            rs.getObject("chat_message_id", UUID.class),
                            rs.getString("uploader_type"),
                            rs.getObject("uploader_id", UUID.class),
                            rs.getString("filename"),
                            localStorage ? markdown : raw,
                            download,
                            markdown,
                            contentType,
                            size,
                            ChatModels.formatRfc3339(rs.getTimestamp("created_at")),
                            width,
                            height,
                            supportsThumbnail(raw, contentType, size, width, height) ? path + "/thumbnail" : null);
                })
                .list();
    }

    private String resolveDownloadUrl(String raw, String fallbackPath, boolean stable) {
        if (!signingEnabled || stable) {
            return fallbackPath;
        }
        if (!signer.enabled()) {
            throw ChatApiException.of(503, "attachment signing unavailable");
        }
        String signed = signer.signedUrl(raw, Instant.now().plus(downloadTtl));
        if (signed == null) {
            throw ChatApiException.of(503, "attachment signing unavailable");
        }
        return signed;
    }

    public static UUID parseUuidOr400(String raw, String fieldLabel) {
        UUID parsed = ReadContext.parseId(raw == null ? null : raw.strip());
        if (parsed == null) {
            throw ChatApiException.of(400, "invalid " + fieldLabel);
        }
        return parsed;
    }

    public static SessionRow mapSessionRow(ResultSet rs) throws SQLException {
        return new SessionRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getObject("agent_id", UUID.class),
                rs.getObject("creator_id", UUID.class),
                rs.getObject("project_id", UUID.class),
                rs.getString("title"),
                rs.getString("status"),
                rs.getObject("runtime_id", UUID.class),
                rs.getTimestamp("last_read_at"),
                rs.getTimestamp("pinned_at"),
                rs.getTimestamp("explicitly_created_at"),
                rs.getTimestamp("created_at"),
                rs.getTimestamp("updated_at"));
    }

    private static boolean isDurableUrl(String raw) {
        if (raw == null || raw.isEmpty()) {
            return false;
        }
        try {
            URI uri = URI.create(raw);
            if (uri.getHost() == null
                    || !("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()))) {
                return false;
            }
            if (uri.getRawQuery() != null) {
                for (String pair : uri.getRawQuery().split("&")) {
                    int eq = pair.indexOf('=');
                    if (eq > 0 && eq + 1 < pair.length()
                            && SIGNATURE_PARAMS.contains(
                                    URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8))) {
                        return false;
                    }
                }
            }
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean supportsThumbnail(
            String raw, String type, long size, Integer width, Integer height) {
        if (raw == null || type == null) {
            return false;
        }
        String clean = type.split(";", 2)[0].strip().toLowerCase(Locale.ROOT);
        if (!Set.of("image/jpeg", "image/png", "image/webp").contains(clean)) {
            return false;
        }
        if (size <= 0 || size > 20L * 1024 * 1024) {
            return false;
        }
        return width == null || height == null || ((long) width * height <= 64_000_000L);
    }

    private static Duration parseAttachmentTtl(String raw) {
        if (raw == null || raw.isBlank()) {
            return Duration.ofHours(1);
        }
        try {
            long nanos = GoDuration.nanos(raw.startsWith("+") ? raw.substring(1) : raw);
            return nanos > 0 ? Duration.ofNanos(nanos) : Duration.ofHours(1);
        } catch (RuntimeException e) {
            return Duration.ofHours(1);
        }
    }
}
