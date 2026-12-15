package ai.multica.server.issues;

import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueActorSupport.InvokeOriginator;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

/**
 * Implements per-issue live/ended environment listing, declared environment start, log reads,
 * restart/stop control commands, and command polling ({@code /api/issues/{id}/environments...}).
 */
@Service
class IssueEnvironmentService {
    private static final Duration UNREACHABLE_AFTER = Duration.ofMinutes(3);
    private static final Duration HISTORY_WINDOW = Duration.ofDays(7);
    private static final Duration PENDING_WINDOW = Duration.ofSeconds(30);
    private static final Duration CLAIMED_WINDOW = Duration.ofMinutes(2);
    private static final Duration START_FAILURE_WINDOW = Duration.ofMinutes(10);

    private static final SqlcQueries ENV_SQL = SqlcQueries.load("issue_environment.sql");
    private static final String LIST_ENVIRONMENTS = ENV_SQL.statement("ListIssueEnvironments");
    private static final String GET_ENVIRONMENT = ENV_SQL.statement("GetIssueEnvironment");
    private static final String CREATE_COMMAND = ENV_SQL.statement("CreateIssueEnvironmentCommand");
    private static final String HAS_OPEN_CONTROL = ENV_SQL.statement("HasOpenIssueEnvironmentControl");
    private static final String GET_COMMAND = ENV_SQL.statement("GetIssueEnvironmentCommand");
    private static final String LIST_CONTROLS = ENV_SQL.statement("ListIssueEnvironmentControls");
    private static final String LIST_LATEST_CONFIGS = ENV_SQL.statement("ListLatestIssueEnvironmentConfigs");
    private static final String GET_CONFIG = ENV_SQL.statement("GetIssueEnvironmentConfig");

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final TaskWakeupBroadcaster wakeupBroadcaster;

    IssueEnvironmentService(
            JdbcClient jdbc,
            ObjectMapper json,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            TaskWakeupBroadcaster wakeupBroadcaster) {
        this.jdbc = jdbc;
        this.json = json;
        this.actors = actors;
        this.projection = projection;
        this.wakeupBroadcaster = wakeupBroadcaster;
    }

    record DeclaredEnvironmentView(String repo, String name, String label, String start) {}

    record IssueEnvironmentConfigView(
            String runtimeId,
            String taskId,
            String reportedAt,
            boolean canControl,
            List<DeclaredEnvironmentView> environments) {}

    record IssueEnvironmentActionView(
            String id,
            String action,
            String status,
            String error,
            String environmentId,
            String runtimeId,
            String taskId,
            String repo,
            String name,
            String actorType,
            String actorId,
            String createdAt,
            String completedAt) {}

    record IssueEnvironmentCommandView(
            @JsonUnwrapped IssueEnvironmentActionView action, String output) {}

    record IssueEnvironmentView(
            String id,
            String issueId,
            String taskId,
            String runtimeId,
            String agentId,
            String localKey,
            String source,
            String kind,
            String repo,
            String name,
            String label,
            String url,
            Integer port,
            String state,
            String detail,
            String excerpt,
            String startedAt,
            String expiresAt,
            String lastSeenAt,
            String endedAt,
            boolean controllable,
            boolean canControl,
            IssueEnvironmentActionView pendingAction,
            IssueEnvironmentActionView lastAction,
            IssueEnvironmentActionView origin) {}

    record IssueEnvironmentsEnvelope(
            List<IssueEnvironmentView> environments,
            List<IssueEnvironmentConfigView> configs,
            List<IssueEnvironmentActionView> pendingStarts,
            List<IssueEnvironmentActionView> failedStarts) {}

    record StartEnvironmentInput(String taskId, String repo, String name) {}

    // =========================================================================
    // 1. GET /api/issues/{id}/environments
    // =========================================================================

    IssueEnvironmentsEnvelope listIssueEnvironments(
            HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        Instant now = Instant.now();

        record RawEnv(
                UUID id,
                UUID issueId,
                UUID taskId,
                UUID runtimeId,
                UUID agentId,
                String localKey,
                String source,
                String kind,
                String repo,
                String name,
                String label,
                String url,
                Integer port,
                String state,
                String detail,
                String excerpt,
                Timestamp startedAt,
                Timestamp expiresAt,
                Timestamp lastSeenAt,
                Timestamp endedAt,
                boolean controllable) {}

        List<RawEnv> rawEnvs = jdbc.sql(LIST_ENVIRONMENTS)
                .param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId())
                .param("ended_after", OffsetDateTime.ofInstant(now.minus(HISTORY_WINDOW), ZoneOffset.UTC),
                        Types.TIMESTAMP_WITH_TIMEZONE)
                .query((rs, i) -> new RawEnv(
                        rs.getObject("id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("task_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getString("local_key"),
                        rs.getString("source"),
                        rs.getString("kind"),
                        rs.getString("repo"),
                        rs.getString("name"),
                        rs.getString("label"),
                        rs.getString("url"),
                        rs.getInt("port") == 0 && rs.wasNull() ? null : rs.getInt("port"),
                        rs.getString("state"),
                        Objects.toString(rs.getString("detail"), ""),
                        Objects.toString(rs.getString("excerpt"), ""),
                        rs.getTimestamp("started_at"),
                        rs.getTimestamp("expires_at"),
                        rs.getTimestamp("last_seen_at"),
                        rs.getTimestamp("ended_at"),
                        rs.getBoolean("controllable")))
                .list();

        record RawCfg(UUID runtimeId, UUID taskId, Timestamp reportedAt, String environmentsJson) {}
        List<RawCfg> rawConfigs = jdbc.sql(LIST_LATEST_CONFIGS)
                .param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId())
                .query((rs, i) -> new RawCfg(
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("task_id", UUID.class),
                        rs.getTimestamp("reported_at"),
                        rs.getString("environments")))
                .list();

        List<ControlCommand> controls = jdbc.sql(LIST_CONTROLS)
                .param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId())
                .param("created_after", OffsetDateTime.ofInstant(now.minus(HISTORY_WINDOW), ZoneOffset.UTC),
                        Types.TIMESTAMP_WITH_TIMEZONE)
                .query((rs, i) -> readControlCommand(rs, now))
                .list();

        Set<UUID> runtimeIds = new HashSet<>();
        for (RawEnv e : rawEnvs) {
            if (e.runtimeId() != null) runtimeIds.add(e.runtimeId());
        }
        for (RawCfg c : rawConfigs) {
            if (c.runtimeId() != null) runtimeIds.add(c.runtimeId());
        }
        Map<UUID, RuntimeControlMeta> runtimeMeta = resolveRuntimeControlMeta(request, ctx, runtimeIds);

        Map<UUID, IssueEnvironmentActionView> pendingByEnv = new HashMap<>();
        Map<UUID, IssueEnvironmentActionView> lastByEnv = new HashMap<>();
        Map<String, IssueEnvironmentActionView> originByTaskAndKey = new HashMap<>();
        List<IssueEnvironmentActionView> pendingStarts = new ArrayList<>();
        List<IssueEnvironmentActionView> failedStarts = new ArrayList<>();
        Set<String> activeOrLaterStartKeys = new HashSet<>();

        for (RawEnv e : rawEnvs) {
            if (e.endedAt() == null && "config".equals(e.source())) {
                activeOrLaterStartKeys.add(e.runtimeId() + "|" + e.repo() + "|" + e.name());
            }
        }

        // Controls are ordered newest-first.
        for (ControlCommand cmd : controls) {
            IssueEnvironmentActionView view = cmd.view();
            if ("stop".equals(cmd.action()) || "restart".equals(cmd.action())) {
                if (cmd.environmentId() != null) {
                    if ("pending".equals(view.status())) {
                        pendingByEnv.putIfAbsent(cmd.environmentId(), view);
                    } else {
                        lastByEnv.putIfAbsent(cmd.environmentId(), view);
                    }
                }
            }
            if (("start".equals(cmd.action()) || "restart".equals(cmd.action()))
                    && "succeeded".equals(view.status())
                    && cmd.taskId() != null
                    && cmd.resultKey() != null
                    && !cmd.resultKey().isEmpty()) {
                originByTaskAndKey.putIfAbsent(cmd.taskId() + "|" + cmd.resultKey(), view);
            }
            if ("start".equals(cmd.action())) {
                String startIdentity = cmd.runtimeId() + "|" + cmd.repo() + "|" + cmd.name();
                if ("pending".equals(view.status())) {
                    if (!activeOrLaterStartKeys.contains(startIdentity)) {
                        pendingStarts.add(view);
                    }
                    activeOrLaterStartKeys.add(startIdentity);
                } else if (("failed".equals(view.status()) || "expired".equals(view.status()))
                        && Duration.between(cmd.createdAt(), now).compareTo(START_FAILURE_WINDOW) <= 0) {
                    if (!activeOrLaterStartKeys.contains(startIdentity)) {
                        failedStarts.add(view);
                    }
                    activeOrLaterStartKeys.add(startIdentity);
                } else if ("succeeded".equals(view.status())) {
                    activeOrLaterStartKeys.add(startIdentity);
                }
            }
        }

        List<IssueEnvironmentView> envViews = new ArrayList<>(rawEnvs.size());
        for (RawEnv e : rawEnvs) {
            RuntimeControlMeta rt = e.runtimeId() == null ? null : runtimeMeta.get(e.runtimeId());
            boolean live = e.endedAt() == null;
            boolean unreachable = live
                    && e.lastSeenAt() != null
                    && Duration.between(e.lastSeenAt().toInstant(), now).compareTo(UNREACHABLE_AFTER) > 0;
            String effectiveState = unreachable ? "unreachable" : e.state();
            boolean canControl = live
                    && !unreachable
                    && e.controllable()
                    && rt != null
                    && rt.online()
                    && rt.canControl();

            Integer portVal = (e.port() != null && e.port() > 0) ? e.port() : null;
            envViews.add(new IssueEnvironmentView(
                    e.id().toString(),
                    e.issueId().toString(),
                    e.taskId().toString(),
                    e.runtimeId() == null ? null : e.runtimeId().toString(),
                    e.agentId() == null ? null : e.agentId().toString(),
                    e.localKey(),
                    e.source(),
                    e.kind(),
                    Objects.toString(e.repo(), ""),
                    e.name(),
                    e.label(),
                    e.url(),
                    portVal,
                    effectiveState,
                    e.detail(),
                    e.excerpt(),
                    ReadContext.timestamp(e.startedAt()),
                    ReadContext.timestamp(e.expiresAt()),
                    ReadContext.timestamp(e.lastSeenAt()),
                    ReadContext.timestamp(e.endedAt()),
                    e.controllable(),
                    canControl,
                    pendingByEnv.get(e.id()),
                    lastByEnv.get(e.id()),
                    originByTaskAndKey.get(e.taskId() + "|" + e.localKey())));
        }

        List<IssueEnvironmentConfigView> cfgViews = new ArrayList<>(rawConfigs.size());
        for (RawCfg c : rawConfigs) {
            RuntimeControlMeta rt = c.runtimeId() == null ? null : runtimeMeta.get(c.runtimeId());
            boolean canCtrl = rt != null && rt.online() && rt.canControl();
            cfgViews.add(new IssueEnvironmentConfigView(
                    c.runtimeId().toString(),
                    c.taskId().toString(),
                    ReadContext.timestamp(c.reportedAt()),
                    canCtrl,
                    parseDeclaredEnvironments(c.environmentsJson())));
        }

        return new IssueEnvironmentsEnvelope(envViews, cfgViews, pendingStarts, failedStarts);
    }

    // =========================================================================
    // 2. POST /api/issues/{id}/environments/start
    // =========================================================================

    IssueEnvironmentCommandView startEnvironment(
            HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type()) || actor.userId() == null) {
            throw IssueApiException.forbidden("only workspace members can start environments");
        }
        StartEnvironmentInput in =
                IssueJsonSupport.readBody(request, 8_192, StartEnvironmentInput.class);
        UUID taskId = IssueJsonSupport.parseUuidOrBadRequest(in.taskId(), "task_id");
        String repo = in.repo() == null ? "" : in.repo().strip();
        String name = in.name() == null ? "" : in.name().strip();
        if (name.isEmpty()) {
            throw IssueApiException.badRequest("name is required");
        }

        record CfgRow(UUID runtimeId, String envsJson) {}
        CfgRow cfg = jdbc.sql(GET_CONFIG)
                .param("task_id", taskId)
                .param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId())
                .query((rs, i) -> new CfgRow(
                        rs.getObject("runtime_id", UUID.class), rs.getString("environments")))
                .optional()
                .orElseThrow(() -> IssueApiException.notFound("environment configuration not found"));

        boolean declared = parseDeclaredEnvironments(cfg.envsJson()).stream()
                .anyMatch(d -> Objects.equals(d.repo(), repo) && name.equals(d.name()));
        if (!declared) {
            throw IssueApiException.notFound("the run does not declare this environment");
        }

        requireRuntimeControllable(request, ctx, cfg.runtimeId());

        Instant now = Instant.now();
        Boolean alreadyRunning = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM issue_environment
                    WHERE issue_id = ? AND workspace_id = ? AND runtime_id = ?
                      AND source = 'config' AND repo = ? AND name = ? AND ended_at IS NULL
                )
                """)
                .params(issue.id(), issue.workspaceId(), cfg.runtimeId(), repo, name)
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(alreadyRunning)) {
            throw IssueApiException.conflict("environment is already running");
        }

        Boolean pendingStart = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM issue_environment_command
                    WHERE issue_id = :issue_id AND runtime_id = :rt AND action = 'start'
                      AND repo = :repo AND name = :name
                      AND (
                          (status = 'pending' AND created_at > :pending_after)
                          OR (status = 'claimed' AND claimed_at > :claimed_after)
                      )
                )
                """)
                .param("issue_id", issue.id())
                .param("rt", cfg.runtimeId())
                .param("repo", repo)
                .param("name", name)
                .param("pending_after", OffsetDateTime.ofInstant(now.minus(PENDING_WINDOW), ZoneOffset.UTC),
                        Types.TIMESTAMP_WITH_TIMEZONE)
                .param("claimed_after", OffsetDateTime.ofInstant(now.minus(CLAIMED_WINDOW), ZoneOffset.UTC),
                        Types.TIMESTAMP_WITH_TIMEZONE)
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(pendingStart)) {
            throw IssueApiException.conflict("environment start is already in progress");
        }

        IssueEnvironmentCommandView created = jdbc.sql(CREATE_COMMAND)
                .param("workspace_id", issue.workspaceId())
                .param("issue_id", issue.id())
                .param("runtime_id", cfg.runtimeId())
                .param("environment_id", null, Types.OTHER)
                .param("task_id", taskId)
                .param("action", "start")
                .param("local_key", "")
                .param("repo", repo)
                .param("name", name)
                .param("actor_type", actor.type())
                .param("actor_id", actor.id())
                .query((rs, i) -> readFullCommandView(rs, now))
                .single();

        notifyEnvironmentRuntimeAndPublish(issue.workspaceId(), issue.id(), cfg.runtimeId(), actor);
        return created;
    }

    // =========================================================================
    // 3. POST /api/issues/{id}/environments/{environmentId}/{logs,restart,stop}
    // =========================================================================

    IssueEnvironmentCommandView commandEnvironment(
            HttpServletRequest request,
            ReadContext ctx,
            String issueKey,
            String environmentIdRaw,
            String action) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID envId = IssueJsonSupport.parseUuidOrBadRequest(environmentIdRaw, "environment id");
        Actor actor = actors.resolveActor(request, ctx);
        if (!"logs".equals(action) && !"member".equals(actor.type())) {
            throw IssueApiException.forbidden("only workspace members can control environments");
        }

        record EnvTarget(
                UUID id,
                UUID runtimeId,
                UUID taskId,
                String localKey,
                String repo,
                String name,
                Timestamp endedAt,
                boolean controllable) {}
        EnvTarget target = jdbc.sql(GET_ENVIRONMENT)
                .param("id", envId)
                .param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId())
                .query((rs, i) -> new EnvTarget(
                        rs.getObject("id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("task_id", UUID.class),
                        rs.getString("local_key"),
                        Objects.toString(rs.getString("repo"), ""),
                        rs.getString("name"),
                        rs.getTimestamp("ended_at"),
                        rs.getBoolean("controllable")))
                .optional()
                .orElseThrow(() -> IssueApiException.notFound("environment not found"));

        if (!target.controllable() || target.runtimeId() == null) {
            throw IssueApiException.conflict("environment is not controllable");
        }
        if (!"logs".equals(action) && target.endedAt() != null) {
            throw IssueApiException.conflict("environment has already ended");
        }

        requireRuntimeControllable(request, ctx, target.runtimeId());

        Instant now = Instant.now();
        if ("stop".equals(action) || "restart".equals(action)) {
            Boolean open = jdbc.sql(HAS_OPEN_CONTROL)
                    .param("issue_id", issue.id())
                    .param("environment_id", target.id())
                    .param("pending_after", OffsetDateTime.ofInstant(now.minus(PENDING_WINDOW), ZoneOffset.UTC),
                            Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("claimed_after", OffsetDateTime.ofInstant(now.minus(CLAIMED_WINDOW), ZoneOffset.UTC),
                            Types.TIMESTAMP_WITH_TIMEZONE)
                    .query(Boolean.class)
                    .single();
            if (Boolean.TRUE.equals(open)) {
                throw IssueApiException.conflict("an environment control command is already in progress");
            }
        }

        IssueEnvironmentCommandView created = jdbc.sql(CREATE_COMMAND)
                .param("workspace_id", issue.workspaceId())
                .param("issue_id", issue.id())
                .param("runtime_id", target.runtimeId())
                .param("environment_id", target.id())
                .param("task_id", target.taskId())
                .param("action", action)
                .param("local_key", target.localKey())
                .param("repo", target.repo())
                .param("name", target.name())
                .param("actor_type", actor.type())
                .param("actor_id", actor.id())
                .query((rs, i) -> readFullCommandView(rs, now))
                .single();

        if ("logs".equals(action)) {
            wakeupBroadcaster.notifyRuntimeMayHaveWork(target.runtimeId());
        } else {
            notifyEnvironmentRuntimeAndPublish(issue.workspaceId(), issue.id(), target.runtimeId(), actor);
        }
        return created;
    }

    // =========================================================================
    // 4. GET /api/issues/{id}/environment-commands/{commandId}
    // =========================================================================

    IssueEnvironmentCommandView getEnvironmentCommand(
            HttpServletRequest request, ReadContext ctx, String issueKey, String commandIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID commandId = IssueJsonSupport.parseUuidOrBadRequest(commandIdRaw, "command id");
        CommandRecord rec = jdbc.sql(GET_COMMAND)
                .param("id", commandId)
                .param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId())
                .query((rs, i) -> new CommandRecord(
                        rs.getObject("runtime_id", UUID.class), readFullCommandView(rs, Instant.now())))
                .optional()
                .orElseThrow(() -> IssueApiException.notFound("environment command not found"));

        if ("logs".equals(rec.view().action().action())) {
            Map<UUID, RuntimeControlMeta> meta = resolveRuntimeControlMeta(
                    request, ctx, rec.runtimeId() == null ? Set.of() : Set.of(rec.runtimeId()));
            RuntimeControlMeta rt = meta.get(rec.runtimeId());
            if (rt == null || !rt.canControl()) {
                throw IssueApiException.forbidden("you do not have permission to read logs from this runtime");
            }
        }
        return rec.view();
    }

    // =========================================================================
    // Internal Helpers
    // =========================================================================

    private record CommandRecord(UUID runtimeId, IssueEnvironmentCommandView view) {}

    private record RuntimeControlMeta(boolean online, boolean canControl) {}

    private record ControlCommand(
            UUID environmentId,
            UUID runtimeId,
            UUID taskId,
            String action,
            String repo,
            String name,
            String resultKey,
            Instant createdAt,
            IssueEnvironmentActionView view) {}

    private void requireRuntimeControllable(HttpServletRequest request, ReadContext ctx, UUID runtimeId) {
        Map<UUID, RuntimeControlMeta> meta = resolveRuntimeControlMeta(request, ctx, Set.of(runtimeId));
        RuntimeControlMeta rt = meta.get(runtimeId);
        if (rt == null) {
            throw IssueApiException.notFound("runtime not found");
        }
        if (!rt.canControl()) {
            throw IssueApiException.forbidden("you do not have permission to control environments on this runtime");
        }
        if (!rt.online()) {
            throw IssueApiException.conflict("agent runtime is offline");
        }
    }

    private Map<UUID, RuntimeControlMeta> resolveRuntimeControlMeta(
            HttpServletRequest request, ReadContext ctx, Set<UUID> runtimeIds) {
        if (runtimeIds.isEmpty()) {
            return Map.of();
        }
        InvokeOriginator originator = actors.invokeOriginator(request, ctx);
        UUID userId = originator.allowed() ? originator.userId() : null;
        Actor actor = actors.resolveActor(request, ctx);
        boolean isAdmin = actor.isAdminOrOwner();

        Map<UUID, RuntimeControlMeta> out = new HashMap<>();
        jdbc.sql("""
                SELECT id, owner_id, visibility, status,
                       (:uid::uuid IS NOT NULL AND :uid::uuid = ANY(shared_with)) AS shared
                FROM agent_runtime
                WHERE workspace_id = :ws AND id = ANY(:ids::uuid[])
                """)
                .param("uid", userId, Types.OTHER)
                .param("ws", ctx.workspaceId())
                .param("ids", new SqlArrayValue("uuid", runtimeIds.toArray()))
                .query(rs -> {
                    UUID id = rs.getObject("id", UUID.class);
                    UUID ownerId = rs.getObject("owner_id", UUID.class);
                    String vis = rs.getString("visibility");
                    String st = rs.getString("status");
                    boolean shared = rs.getBoolean("shared");
                    boolean canCtrl = userId != null
                            && (userId.equals(ownerId)
                                    || "public".equals(vis)
                                    || ("private".equals(vis) && shared)
                                    || (ownerId == null && isAdmin));
                    out.put(id, new RuntimeControlMeta("online".equals(st), canCtrl));
                });
        return out;
    }

    private void notifyEnvironmentRuntimeAndPublish(
            UUID workspaceId, UUID issueId, UUID runtimeId, Actor actor) {
        wakeupBroadcaster.notifyRuntimeMayHaveWork(runtimeId);
        actors.publishRealtimeOnly(new WorkspaceEvent(
                "issue:environments_updated",
                workspaceId,
                actor.type(),
                actor.id(),
                Map.of("issue_id", issueId.toString()),
                null));
    }

    private List<DeclaredEnvironmentView> parseDeclaredEnvironments(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            return List.of();
        }
        try {
            JsonNode arr = json.readTree(rawJson);
            if (!arr.isArray()) {
                return List.of();
            }
            List<DeclaredEnvironmentView> list = new ArrayList<>(arr.size());
            for (JsonNode n : arr) {
                list.add(new DeclaredEnvironmentView(
                        n.path("repo").asText(""),
                        n.path("name").asText(""),
                        n.path("label").asText(""),
                        n.path("start").asText("")));
            }
            return list;
        } catch (JsonProcessingException e) {
            return List.of();
        }
    }

    private static ControlCommand readControlCommand(ResultSet rs, Instant now) throws SQLException {
        IssueEnvironmentActionView view = readActionView(rs, now);
        return new ControlCommand(
                rs.getObject("environment_id", UUID.class),
                rs.getObject("runtime_id", UUID.class),
                rs.getObject("task_id", UUID.class),
                rs.getString("action"),
                Objects.toString(rs.getString("repo"), ""),
                Objects.toString(rs.getString("name"), ""),
                rs.getString("result_key"),
                rs.getTimestamp("created_at").toInstant(),
                view);
    }

    private static IssueEnvironmentCommandView readFullCommandView(ResultSet rs, Instant now)
            throws SQLException {
        IssueEnvironmentActionView action = readActionView(rs, now);
        String output = ("logs".equals(action.action()) && "succeeded".equals(action.status()))
                ? Objects.toString(rs.getString("output"), "")
                : null;
        return new IssueEnvironmentCommandView(action, output);
    }

    private static IssueEnvironmentActionView readActionView(ResultSet rs, Instant now) throws SQLException {
        String rawStatus = rs.getString("status");
        Timestamp createdAt = rs.getTimestamp("created_at");
        Timestamp claimedAt = rs.getTimestamp("claimed_at");
        String effectiveStatus = computeCommandStatus(rawStatus, createdAt, claimedAt, now);
        UUID envId = rs.getObject("environment_id", UUID.class);
        UUID taskId = rs.getObject("task_id", UUID.class);
        UUID actorId = rs.getObject("actor_id", UUID.class);
        return new IssueEnvironmentActionView(
                rs.getObject("id", UUID.class).toString(),
                rs.getString("action"),
                effectiveStatus,
                Objects.toString(rs.getString("error"), ""),
                envId == null ? null : envId.toString(),
                rs.getObject("runtime_id", UUID.class).toString(),
                taskId == null ? null : taskId.toString(),
                Objects.toString(rs.getString("repo"), ""),
                Objects.toString(rs.getString("name"), ""),
                rs.getString("actor_type"),
                actorId == null ? null : actorId.toString(),
                ReadContext.timestamp(createdAt),
                ReadContext.timestamp(rs.getTimestamp("completed_at")));
    }

    static String computeCommandStatus(
            String status, Timestamp createdAt, Timestamp claimedAt, Instant now) {
        if ("pending".equals(status)) {
            if (createdAt != null && Duration.between(createdAt.toInstant(), now).compareTo(PENDING_WINDOW) > 0) {
                return "expired";
            }
            return "pending";
        }
        if ("claimed".equals(status)) {
            if (claimedAt != null && Duration.between(claimedAt.toInstant(), now).compareTo(CLAIMED_WINDOW) > 0) {
                return "expired";
            }
            return "pending";
        }
        return status;
    }
}
