package ai.multica.server.autopilots;

import ai.multica.server.auth.TaskAccess;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.autopilots.AutopilotModels.AutopilotRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Authorization, visibility, subscriber lock, and assignee readiness helpers for autopilots.
 */
@Component
public class AutopilotAccessSupport {
    private static final SqlcQueries AUTOPILOT_SQL = SqlcQueries.load("autopilot.sql");
    private static final SqlcQueries SUBSCRIBER_SQL = SqlcQueries.load("subscriber.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries SQUAD_SQL = SqlcQueries.load("squad.sql");
    private static final SqlcQueries MEMBER_SQL = SqlcQueries.load("member.sql");
    private static final SqlcQueries PROJECT_SQL = SqlcQueries.load("project.sql");

    private static final String GET_AUTOPILOT_IN_WORKSPACE =
            AUTOPILOT_SQL.statement("GetAutopilotInWorkspace", "id", "workspace_id");
    private static final String IS_COLLABORATOR =
            AUTOPILOT_SQL.statement("IsAutopilotCollaborator", "autopilot_id", "user_id");
    private static final String GET_TRIGGER_FOR_AUTOPILOT =
            AUTOPILOT_SQL.statement("GetAutopilotTriggerForAutopilot", "id", "autopilot_id", "workspace_id");
    private static final String LOCK_SUBSCRIBER_WRITES = SUBSCRIBER_SQL.statement("LockSubscriberWrites");
    private static final String LOCK_ACTIVE_MEMBER =
            SUBSCRIBER_SQL.statement("LockActiveMember", "user_id", "workspace_id");
    private static final String LOCK_AGENT_FOR_ASSIGNMENT =
            AGENT_SQL.statement("LockAgentForAutopilotAssignment", "id", "workspace_id");
    private static final String GET_AGENT = AGENT_SQL.statement("GetAgent", "id");
    private static final String LOCK_SQUAD_FOR_ASSIGNMENT =
            SQUAD_SQL.statement("LockSquadForAutopilotAssignment", "id", "workspace_id");
    private static final String GET_SQUAD = SQUAD_SQL.statement("GetSquad", "id");
    private static final String GET_MEMBER =
            MEMBER_SQL.statement("GetMemberByUserAndWorkspace", "user_id", "workspace_id");
    private static final String GET_PROJECT_IN_WORKSPACE =
            PROJECT_SQL.statement("GetProjectInWorkspace", "id", "workspace_id");

    public static final String CODE_NO_ORIGINATOR = "autopilot_no_originator";
    public static final String CODE_FORBIDDEN = "autopilot_forbidden";
    public static final String CODE_ACTOR_NOT_MEMBER = "autopilot_actor_not_member";
    public static final String CODE_TRIGGER_NO_ORIGINATOR = "autopilot_trigger_no_originator";
    public static final String CODE_TRIGGER_FORBIDDEN = "autopilot_trigger_forbidden";

    private final JdbcClient jdbc;
    private final TaskAccess taskAccess;

    public AutopilotAccessSupport(JdbcClient jdbc, TaskAccess taskAccess) {
        this.jdbc = jdbc;
        this.taskAccess = taskAccess;
    }

    public record MemberInfo(UUID userId, String role) {
        public boolean isOwnerOrAdmin() {
            return "owner".equals(role) || "admin".equals(role);
        }

        public boolean isGuest() {
            return "guest".equals(role);
        }
    }

    public record AgentInfo(
            UUID id,
            UUID workspaceId,
            UUID ownerId,
            UUID runtimeId,
            String permissionMode,
            Instant archivedAt) {

        static AgentInfo fromResultSet(ResultSet rs) throws SQLException {
            return new AgentInfo(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("owner_id", UUID.class),
                    rs.getObject("runtime_id", UUID.class),
                    rs.getString("permission_mode"),
                    AutopilotModels.readInstant(rs, "archived_at"));
        }
    }

    public record SquadInfo(UUID id, UUID workspaceId, UUID leaderId, Instant archivedAt) {
        static SquadInfo fromResultSet(ResultSet rs) throws SQLException {
            return new SquadInfo(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("leader_id", UUID.class),
                    AutopilotModels.readInstant(rs, "archived_at"));
        }
    }

    public enum Availability {
        READY,
        WAITABLE_OFFLINE,
        BLOCKED
    }

    public record ReadinessVerdict(Availability availability, String reasonCode, String detail) {
        public boolean isReady() {
            return availability == Availability.READY;
        }
    }

    public record SubscriberCandidate(UUID userId, int inputIndex) {}

    public static UUID parseUuidOrBadRequest(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            throw AutopilotApiException.of(400, "invalid " + fieldName);
        }
        try {
            return UUID.fromString(raw.strip());
        } catch (IllegalArgumentException e) {
            throw AutopilotApiException.of(400, "invalid " + fieldName);
        }
    }

    public AutopilotRow loadVisibleAutopilot(ReadContext ctx, String rawAutopilotId) {
        UUID autopilotId = parseUuidOrBadRequest(rawAutopilotId, "autopilot id");
        AutopilotRow row = jdbc.sql(GET_AUTOPILOT_IN_WORKSPACE)
                .param("id", autopilotId)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> AutopilotRow.fromResultSet(rs))
                .optional()
                .orElseThrow(() -> AutopilotApiException.of(404, "autopilot not found"));
        if (row.projectId() != null && ctx.hiddenProjectIds().contains(row.projectId())) {
            throw AutopilotApiException.of(404, "autopilot not found");
        }
        return row;
    }

    public boolean isAgentCaller(HttpServletRequest request, ReadContext ctx) {
        TaskActor actor = TaskActor.from(request);
        if (actor != null) {
            return true;
        }
        String headerType = request.getHeader("X-Actor-Type");
        String headerId = request.getHeader("X-Actor-ID");
        if ("agent".equals(headerType) && headerId != null && !headerId.isBlank()) {
            try {
                UUID agentId = UUID.fromString(headerId.strip());
                Integer count = jdbc.sql("SELECT count(*) FROM agent WHERE id = :id AND workspace_id = :ws")
                        .param("id", agentId)
                        .param("ws", ctx.workspaceId())
                        .query(Integer.class)
                        .single();
                return count != null && count > 0;
            } catch (IllegalArgumentException ignored) {
                return false;
            }
        }
        return false;
    }

    public UUID resolveActingUserId(HttpServletRequest request, ReadContext ctx) {
        if (!isAgentCaller(request, ctx)) {
            return ctx.userId();
        }
        TaskActor actor = TaskActor.from(request);
        if (actor == null || actor.taskId() == null) {
            return null;
        }
        return jdbc.sql("""
                SELECT originator_user_id FROM agent_task_queue
                WHERE id = :id AND status NOT IN ('completed', 'failed', 'cancelled')
                """)
                .param("id", actor.taskId())
                .query((rs, row) -> rs.getObject("originator_user_id", UUID.class))
                .optional()
                .orElse(null);
    }

    public Optional<MemberInfo> findMember(UUID userId, UUID workspaceId) {
        if (userId == null || workspaceId == null) {
            return Optional.empty();
        }
        return jdbc.sql(GET_MEMBER)
                .param("user_id", userId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> new MemberInfo(rs.getObject("user_id", UUID.class), rs.getString("role")))
                .optional();
    }

    public MemberInfo requireActingMemberForCreate(HttpServletRequest request, ReadContext ctx) {
        return requireActingMember(
                request,
                ctx,
                CODE_NO_ORIGINATOR,
                "no human authorized this autopilot: the calling run records no originator",
                CODE_ACTOR_NOT_MEMBER,
                "the person this run acts for is not a member of this workspace");
    }

    public MemberInfo requireWriteAccess(HttpServletRequest request, ReadContext ctx, AutopilotRow ap) {
        MemberInfo member = requireActingMember(
                request,
                ctx,
                CODE_NO_ORIGINATOR,
                "no human authorized this change: the calling run records no originator",
                CODE_FORBIDDEN,
                "only the autopilot creator, a workspace admin, or a granted collaborator can manage this autopilot");
        if (!canMemberWrite(ap, member)) {
            throw AutopilotApiException.of(
                    403,
                    "only the autopilot creator, a workspace admin, or a granted collaborator can manage this autopilot",
                    CODE_FORBIDDEN);
        }
        return member;
    }

    public MemberInfo requireAccessManagement(HttpServletRequest request, ReadContext ctx, AutopilotRow ap) {
        MemberInfo member = requireActingMember(
                request,
                ctx,
                CODE_NO_ORIGINATOR,
                "no human authorized this change: the calling run records no originator",
                CODE_FORBIDDEN,
                "only the autopilot creator or a workspace admin can manage access");
        if (!hasOwnershipWrite(ap, member)) {
            throw AutopilotApiException.of(
                    403, "only the autopilot creator or a workspace admin can manage access", CODE_FORBIDDEN);
        }
        return member;
    }

    public MemberInfo requireTriggerInvoker(HttpServletRequest request, ReadContext ctx, AutopilotRow ap) {
        MemberInfo member = requireActingMember(
                request,
                ctx,
                CODE_TRIGGER_NO_ORIGINATOR,
                "no human authorized this trigger: the calling run records no originator",
                CODE_TRIGGER_FORBIDDEN,
                "only the autopilot creator, a workspace admin, or a granted collaborator can trigger this autopilot");
        if (!canMemberWrite(ap, member)) {
            throw AutopilotApiException.of(
                    403,
                    "only the autopilot creator, a workspace admin, or a granted collaborator can trigger this autopilot",
                    CODE_TRIGGER_FORBIDDEN);
        }
        return member;
    }

    private MemberInfo requireActingMember(
            HttpServletRequest request,
            ReadContext ctx,
            String noOriginatorCode,
            String noOriginatorMessage,
            String forbiddenCode,
            String forbiddenMessage) {
        if (!isAgentCaller(request, ctx)) {
            return new MemberInfo(ctx.userId(), ctx.role());
        }
        UUID originator = resolveActingUserId(request, ctx);
        if (originator == null) {
            throw AutopilotApiException.of(403, noOriginatorMessage, noOriginatorCode);
        }
        return findMember(originator, ctx.workspaceId())
                .filter(m -> !m.isGuest())
                .orElseThrow(() -> AutopilotApiException.of(403, forbiddenMessage, forbiddenCode));
    }

    public boolean hasOwnershipWrite(AutopilotRow ap, MemberInfo member) {
        if (member == null || member.isGuest()) {
            return false;
        }
        if (member.isOwnerOrAdmin()) {
            return true;
        }
        return "member".equals(ap.createdByType()) && member.userId().equals(ap.createdById());
    }

    public boolean canMemberWrite(AutopilotRow ap, MemberInfo member) {
        if (hasOwnershipWrite(ap, member)) {
            return true;
        }
        if (member == null || member.isGuest()) {
            return false;
        }
        Boolean granted = jdbc.sql(IS_COLLABORATOR)
                .param("autopilot_id", ap.id())
                .param("user_id", member.userId())
                .query(Boolean.class)
                .optional()
                .orElse(false);
        return Boolean.TRUE.equals(granted);
    }

    public UUID parseAndValidateProject(ReadContext ctx, String rawProjectId) {
        if (rawProjectId == null || rawProjectId.isEmpty()) {
            return null;
        }
        UUID projectId = parseUuidOrBadRequest(rawProjectId, "project_id");
        boolean exists = jdbc.sql(GET_PROJECT_IN_WORKSPACE)
                .param("id", projectId)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .optional()
                .isPresent();
        if (!exists || ctx.hiddenProjectIds().contains(projectId)) {
            throw AutopilotApiException.of(400, "project_id must reference a project in this workspace");
        }
        return projectId;
    }

    public boolean isProjectArchived(UUID projectId, UUID workspaceId) {
        if (projectId == null) {
            return false;
        }
        return jdbc.sql(GET_PROJECT_IN_WORKSPACE)
                .param("id", projectId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> AutopilotModels.readInstant(rs, "archived_at") != null)
                .optional()
                .orElse(false);
    }

    public boolean canUserAccessProject(UUID workspaceId, UUID projectId, UUID userId) {
        if (projectId == null) {
            return true;
        }
        if (userId == null) {
            return false;
        }
        record ProjectVis(String visibility) {}
        Optional<ProjectVis> proj = jdbc.sql(
                        "SELECT visibility FROM project WHERE id = :id AND workspace_id = :ws")
                .param("id", projectId)
                .param("ws", workspaceId)
                .query((rs, i) -> new ProjectVis(rs.getString("visibility")))
                .optional();
        if (proj.isEmpty()) {
            return false;
        }
        if (!"private".equals(proj.get().visibility())) {
            return findMember(userId, workspaceId).filter(m -> !m.isGuest()).isPresent();
        }
        Integer count = jdbc.sql("""
                        SELECT count(*)
                        FROM project_member pm
                        JOIN member m ON m.workspace_id = :ws AND m.user_id = pm.user_id
                        WHERE pm.project_id = :pid AND pm.user_id = :uid
                        """)
                .param("ws", workspaceId)
                .param("pid", projectId)
                .param("uid", userId)
                .query(Integer.class)
                .single();
        return count != null && count > 0;
    }

    public List<SubscriberCandidate> parseSubscribers(List<SubscriberInput> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<SubscriberCandidate> out = new ArrayList<>(raw.size());
        Set<UUID> seen = new LinkedHashSet<>();
        for (int i = 0; i < raw.size(); i++) {
            SubscriberInput entry = raw.get(i);
            String userType = entry == null || entry.userType() == null ? "" : entry.userType();
            if (!"member".equals(userType)) {
                throw AutopilotApiException.of(400, "subscribers[" + i + "].user_type must be 'member'");
            }
            if (entry.userId() == null || entry.userId().isBlank()) {
                throw AutopilotApiException.of(400, "subscribers[" + i + "].user_id is required");
            }
            UUID uid = parseUuidOrBadRequest(entry.userId(), "subscribers[" + i + "].user_id");
            if (seen.add(uid)) {
                out.add(new SubscriberCandidate(uid, i));
            }
        }
        return out;
    }

    public record SubscriberInput(String userType, String userId) {}

    public void lockAndValidateSubscribers(List<SubscriberCandidate> subscribers, UUID workspaceId) {
        if (subscribers == null || subscribers.isEmpty()) {
            return;
        }
        List<SubscriberCandidate> sorted = new ArrayList<>(subscribers);
        sorted.sort(Comparator.comparing(c -> c.userId().toString()));
        for (SubscriberCandidate sub : sorted) {
            jdbc.sql(LOCK_SUBSCRIBER_WRITES)
                    .param("workspace_id", workspaceId)
                    .param("user_id", sub.userId())
                    .query((rs, i) -> null)
                    .list();
        }
        for (SubscriberCandidate sub : sorted) {
            boolean active = jdbc.sql(LOCK_ACTIVE_MEMBER)
                    .param("user_id", sub.userId())
                    .param("workspace_id", workspaceId)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional()
                    .isPresent();
            if (!active) {
                throw AutopilotApiException.of(
                        400, "subscribers[" + sub.inputIndex() + "] is not a member of this workspace");
            }
        }
    }

    public void lockAndValidateSingleMember(UUID workspaceId, UUID targetUserId, String errorMsg) {
        jdbc.sql(LOCK_SUBSCRIBER_WRITES)
                .param("workspace_id", workspaceId)
                .param("user_id", targetUserId)
                .query((rs, i) -> null)
                .list();
        boolean active = jdbc.sql(LOCK_ACTIVE_MEMBER)
                .param("user_id", targetUserId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .optional()
                .isPresent();
        if (!active) {
            throw AutopilotApiException.of(400, errorMsg);
        }
    }

    public void validateAssigneeForSave(
            String assigneeType,
            UUID assigneeId,
            UUID workspaceId,
            UUID actingUserId,
            boolean requireRuntime) {
        if ("agent".equals(assigneeType)) {
            AgentInfo agent = jdbc.sql(LOCK_AGENT_FOR_ASSIGNMENT)
                    .param("id", assigneeId)
                    .param("workspace_id", workspaceId)
                    .query((rs, i) -> AgentInfo.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> AutopilotApiException.of(400, "assignee must be a valid agent in this workspace"));
            if (agent.archivedAt() != null) {
                throw AutopilotApiException.of(422, "assignee agent is archived; pick a different agent");
            }
            if (requireRuntime && agent.runtimeId() == null) {
                throw AutopilotApiException.of(
                        422, "assignee agent needs a runtime before this autopilot can be active");
            }
            return;
        }
        if ("squad".equals(assigneeType)) {
            SquadInfo squad = jdbc.sql(LOCK_SQUAD_FOR_ASSIGNMENT)
                    .param("id", assigneeId)
                    .param("workspace_id", workspaceId)
                    .query((rs, i) -> SquadInfo.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> AutopilotApiException.of(400, "assignee must be a valid squad in this workspace"));
            if (squad.archivedAt() != null) {
                throw AutopilotApiException.of(422, "squad is archived; pick a different squad");
            }
            AgentInfo leader = jdbc.sql(LOCK_AGENT_FOR_ASSIGNMENT)
                    .param("id", squad.leaderId())
                    .param("workspace_id", workspaceId)
                    .query((rs, i) -> AgentInfo.fromResultSet(rs))
                    .optional()
                    .orElseThrow(() -> AutopilotApiException.of(400, "squad leader agent not found"));
            if (leader.archivedAt() != null) {
                throw AutopilotApiException.of(
                        422,
                        "squad leader is archived; pick a different squad or rotate the leader before assigning autopilot");
            }
            if (requireRuntime && leader.runtimeId() == null) {
                throw AutopilotApiException.of(
                        422, "squad leader needs a runtime before this autopilot can be active");
            }
            if (!canMemberInvokeAgent(leader, actingUserId, workspaceId)) {
                throw AutopilotApiException.of(403, "cannot assign autopilot to squad with private leader");
            }
            return;
        }
        throw AutopilotApiException.of(400, "assignee_type must be agent or squad");
    }

    public record LeaderLookup(AgentInfo agent, String skipReason, String skipCode) {}

    public LeaderLookup resolveExecutionAgent(AutopilotRow ap) {
        if (ap.assigneeId() == null) {
            return new LeaderLookup(null, "autopilot has no assignee", "target_unavailable");
        }
        if ("squad".equals(ap.assigneeType())) {
            Optional<SquadInfo> squadOpt = jdbc.sql(GET_SQUAD)
                    .param("id", ap.assigneeId())
                    .query((rs, i) -> SquadInfo.fromResultSet(rs))
                    .optional();
            if (squadOpt.isEmpty()) {
                return new LeaderLookup(null, "assignee squad cannot be resolved", "target_unavailable");
            }
            if (squadOpt.get().archivedAt() != null) {
                return new LeaderLookup(null, "assignee squad is archived", "target_unavailable");
            }
            Optional<AgentInfo> leaderOpt = jdbc.sql(GET_AGENT)
                    .param("id", squadOpt.get().leaderId())
                    .query((rs, i) -> AgentInfo.fromResultSet(rs))
                    .optional();
            return leaderOpt
                    .map(a -> new LeaderLookup(a, null, null))
                    .orElseGet(() -> new LeaderLookup(null, "assignee squad cannot be resolved", "target_unavailable"));
        }
        Optional<AgentInfo> agentOpt = jdbc.sql(GET_AGENT)
                .param("id", ap.assigneeId())
                .query((rs, i) -> AgentInfo.fromResultSet(rs))
                .optional();
        return agentOpt
                .map(a -> new LeaderLookup(a, null, null))
                .orElseGet(() -> new LeaderLookup(null, "assignee agent no longer exists", "target_unavailable"));
    }

    public ReadinessVerdict evaluateAgentReadiness(AutopilotRow ap, AgentInfo agent) {
        String prefix = "squad".equals(ap.assigneeType()) ? "squad leader " : "assignee ";
        if (agent.archivedAt() != null) {
            return new ReadinessVerdict(Availability.BLOCKED, "target_unavailable", prefix + "agent is archived");
        }
        if (agent.runtimeId() == null) {
            return new ReadinessVerdict(
                    Availability.BLOCKED, "agent_runtime_required", prefix + "agent has no runtime bound");
        }
        record RuntimeState(String status, String visibility, UUID ownerId) {}
        Optional<RuntimeState> rtOpt = jdbc.sql(
                        "SELECT status, visibility, owner_id FROM agent_runtime WHERE id = :id")
                .param("id", agent.runtimeId())
                .query((rs, i) -> new RuntimeState(
                        rs.getString("status"),
                        rs.getString("visibility"),
                        rs.getObject("owner_id", UUID.class)))
                .optional();
        if (rtOpt.isEmpty()) {
            return new ReadinessVerdict(
                    Availability.BLOCKED, "agent_runtime_required", prefix + "agent has no runtime bound");
        }
        RuntimeState rt = rtOpt.get();
        if ("private".equals(rt.visibility()) && rt.ownerId() != null && !rt.ownerId().equals(agent.ownerId())) {
            return new ReadinessVerdict(
                    Availability.BLOCKED,
                    "runtime_access_denied",
                    "agent owner does not have access to the private runtime");
        }
        if ("online".equals(rt.status())) {
            return new ReadinessVerdict(Availability.READY, "", "");
        }
        return new ReadinessVerdict(
                Availability.WAITABLE_OFFLINE,
                "runtime_offline",
                "agent runtime is " + rt.status() + " at dispatch time");
    }

    public boolean canMemberInvokeAgent(AgentInfo agent, UUID memberUserId, UUID workspaceId) {
        if (memberUserId == null || agent == null) {
            return false;
        }
        Optional<MemberInfo> memberOpt = findMember(memberUserId, workspaceId);
        if (memberOpt.isPresent() && memberOpt.get().isGuest()) {
            return false;
        }
        boolean isMember = memberOpt.isPresent();
        if (memberUserId.equals(agent.ownerId())) {
            return true;
        }
        if (!"public_to".equals(agent.permissionMode())) {
            return false;
        }
        record Target(String type, UUID targetId) {}
        List<Target> targets = jdbc.sql(
                        "SELECT target_type, target_id FROM agent_invocation_target WHERE agent_id = :id")
                .param("id", agent.id())
                .query((rs, i) -> new Target(rs.getString("target_type"), rs.getObject("target_id", UUID.class)))
                .list();
        for (Target t : targets) {
            if ("workspace".equals(t.type()) && isMember) {
                return true;
            }
            if ("member".equals(t.type()) && memberUserId.equals(t.targetId())) {
                return true;
            }
        }
        return false;
    }

    public UUID resolveTriggerPrincipal(UUID triggerId, AutopilotRow ap) {
        if (triggerId != null) {
            Optional<UUID> creatorOpt = jdbc.sql(GET_TRIGGER_FOR_AUTOPILOT)
                    .param("id", triggerId)
                    .param("autopilot_id", ap.id())
                    .param("workspace_id", ap.workspaceId())
                    .query((rs, i) -> {
                        String type = rs.getString("created_by_type");
                        UUID cid = rs.getObject("created_by_id", UUID.class);
                        return "member".equals(type) ? cid : null;
                    })
                    .optional();
            if (creatorOpt.isPresent() && creatorOpt.get() != null) {
                return creatorOpt.get();
            }
        }
        return "member".equals(ap.createdByType()) ? ap.createdById() : null;
    }
}
