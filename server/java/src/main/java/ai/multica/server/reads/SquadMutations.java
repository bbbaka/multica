package ai.multica.server.reads;

import static ai.multica.server.reads.IssueSubscriptionReads.SUBSCRIPTIONS;
import static ai.multica.server.reads.SquadReads.SQL;
import static ai.multica.server.reads.SquadReads.parse;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.ProjectMutationEffects.Autopilot;
import ai.multica.server.reads.SquadReads.Failure;
import ai.multica.server.reads.SquadReads.Member;
import ai.multica.server.reads.SquadReads.Row;
import ai.multica.server.reads.SquadReads.Squad;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional(propagation = Propagation.NESTED)
class SquadMutations {
    private static final String CREATE = SQL.statement("CreateSquad",
            "workspace", "name", "description", "leader", "creator", "avatar");
    private static final String UPDATE = SQL.statement("UpdateSquad", "id");
    private static final String MEMBER = SQL.statement("IsSquadMember", "squad", "type", "member");
    private static final String ADD = SQL.statement("AddSquadMember", "squad", "type", "member", "role");
    private static final String REMOVE = SQL.statement("RemoveSquadMember", "squad", "type", "member");
    private static final String ROLE = SQL.statement("UpdateSquadMemberRole", "squad", "type", "member", "role");
    private static final String LOCK_SUBSCRIBER = SUBSCRIPTIONS.statement("LockSubscriberWrites");
    private static final String LOCK_MEMBER = SUBSCRIPTIONS.statement("LockActiveMember", "user_id", "workspace_id");
    private static final String LOCK_AGENT = SqlcQueries.load("agent.sql")
            .statement("LockAgentForAutopilotAssignment", "id", "workspace");
    private static final String TARGETS = SqlcQueries.load("agent_invocation_target.sql")
            .statement("ListAgentInvocationTargets", "id");
    private static final String PAUSE = inWorkspace(SqlcQueries.load("autopilot.sql")
            .statement("PauseAutopilotsByUnrunnableSquad"));
    private static final String WORKFLOWS = SqlcQueries.load("issue_workflow.sql")
            .statement("TransferSquadWorkflowStepsToLeader");
    private static final String ARCHIVE = SQL.statement("ArchiveSquad", "squad", "user");
    private static final List<String> TRANSFERS = List.of("TransferSquadAssignees", "TransferSquadAutopilotsToLeader")
            .stream().map(name -> inWorkspace(SQL.statement(name, "squad", "leader"))).toList();
    private final JdbcClient jdbc;
    private final SquadReads squads;
    private final AvatarUrls avatars;

    SquadMutations(JdbcClient jdbc, SquadReads squads, AvatarUrls avatars) {
        this.jdbc = jdbc;
        this.squads = squads;
        this.avatars = avatars;
    }

    record Create(String name, String description, String leaderId, String avatarUrl) {}
    record Edit(String name, String description, String instructions, String handoffMode, String leaderId,
                String avatarUrl) {}
    record Add(String memberType, String memberId, String role) {}
    record Remove(String memberType, String memberId) {}
    record Updated(Squad squad, List<Autopilot> paused) {}
    record Archived(Row squad, boolean workflowsChanged) {}
    private record Agent(UUID owner, String mode, UUID runtime) {}
    private record Target(String type, UUID id) {}

    // The original single-table updates filter by polymorphic assignee ID alone.
    // Refuse to load a changed statement if its workspace restriction cannot be applied.
    private static String inWorkspace(String statement) {
        String scoped = statement.replaceFirst("(?m)^WHERE ", "WHERE workspace_id = :workspace AND ");
        if (scoped.equals(statement)) {
            throw new IllegalStateException("Missing squad reassignment scope");
        }
        return scoped;
    }

    private static List<UUID> people(ReadContext ctx, TaskActor task) {
        return task == null ? List.of(ctx.userId()) : task.people();
    }

    private void recheck(ReadContext ctx, TaskActor task) {
        // Recheck after waiting for any concurrent squad edit or membership revocation.
        var people = people(ctx, task);
        var roles = jdbc.sql("""
                SELECT role FROM member WHERE workspace_id = :workspace AND user_id IN (:people)
                AND role IN ('owner', 'admin', 'member') ORDER BY user_id FOR SHARE
                """).param("workspace", ctx.workspaceId()).param("people", people).query(String.class).list();
        if (roles.size() != people.size() || (SquadReads.admin(ctx) && roles.contains("member"))) {
            throw new Failure(403, "insufficient permissions");
        }
    }

    private Row locked(ReadContext ctx, TaskActor task) {
        var squad = squads.managed(ctx, task, true);
        recheck(ctx, task);
        return squad;
    }

    private Agent agent(ReadContext ctx, TaskActor task, UUID id, boolean leader) {
        // The squad lock precedes the leader agent lock, which in turn precedes autopilot changes.
        var agent = jdbc.sql(LOCK_AGENT).param("id", id).param("workspace", ctx.workspaceId())
                .query((rs, i) -> new Agent(rs.getObject("owner_id", UUID.class), rs.getString("permission_mode"),
                        rs.getObject("runtime_id", UUID.class))).optional().orElseThrow(() -> new Failure(400,
                        leader ? "leader must be a valid agent in this workspace" : "agent not found in this workspace"));
        if (!SquadReads.admin(ctx)) {
            List<Target> targets = "public_to".equals(agent.mode()) ? jdbc.sql(TARGETS).param("id", id)
                    .query((rs, i) -> new Target(rs.getString("target_type"), rs.getObject("target_id", UUID.class)))
                    .list() : List.of();
            for (UUID person : people(ctx, task)) {
                if (!person.equals(agent.owner()) && targets.stream().noneMatch(t -> "workspace".equals(t.type())
                        || ("member".equals(t.type()) && person.equals(t.id())))) {
                    throw new Failure(403, leader ? "you can only use an agent you have access to as leader"
                            : "you can only add an agent you have access to");
                }
            }
        }
        return agent;
    }

    private String accept(String value, String current) {
        return value == null ? null : avatars.accepted(value, Objects.requireNonNullElse(current, ""))
                .orElseThrow(() -> new Failure(403,
                        "avatar_url must reference a standalone image upload, not a file attached to an issue, comment, or chat"));
    }

    private Member insert(UUID squad, String type, UUID member, String role) {
        return jdbc.sql(ADD).param("squad", squad).param("type", type).param("member", member)
                .param("role", Objects.requireNonNullElse(role, "")).query(SquadReads::member).single();
    }

    Squad create(ReadContext ctx, TaskActor task, Create input) {
        if (input.name() == null || input.name().isEmpty()) {
            throw new Failure(400, "name is required");
        }
        if (input.leaderId() == null || input.leaderId().isEmpty()) {
            throw new Failure(400, "leader_id is required");
        }
        UUID leader = parse(input.leaderId(), "leader_id");
        recheck(ctx, task);
        agent(ctx, task, leader, true);
        var row = jdbc.sql(CREATE).param("workspace", ctx.workspaceId()).param("name", input.name())
                .param("description", Objects.requireNonNullElse(input.description(), ""))
                .param("leader", leader).param("creator", ctx.userId()).param("avatar", accept(input.avatarUrl(), ""))
                .query(SquadReads::row).single();
        insert(row.id(), "agent", leader, "leader");
        return squads.detail(row);
    }

    Updated update(ReadContext ctx, TaskActor task, Edit input) {
        if ("".equals(input.name())) {
            throw new Failure(400, "name is required");
        }
        if (input.handoffMode() != null && !List.of("leader", "direct").contains(input.handoffMode())) {
            throw new Failure(400, "handoff_mode must be 'leader' or 'direct'");
        }
        var squad = locked(ctx, task);
        String avatar = accept(input.avatarUrl(), squad.avatarUrl());
        UUID leader = null;
        boolean pause = false;
        if (input.leaderId() != null) {
            leader = parse(input.leaderId(), "leader_id");
            pause = agent(ctx, task, leader, true).runtime() == null;
            if (!jdbc.sql(MEMBER).param("squad", squad.id()).param("type", "agent").param("member", leader)
                    .query(Boolean.class).single()) {
                insert(squad.id(), "agent", leader, "leader");
            }
        }
        var updated = jdbc.sql(UPDATE).param("id", squad.id()).param("name", input.name())
                .param("description", input.description()).param("instructions", input.instructions())
                .param("handoff_mode", input.handoffMode()).param("avatar_url", avatar).param("leader_id", leader)
                .query(SquadReads::row).single();
        List<Autopilot> paused = pause ? jdbc.sql(PAUSE).param("workspace", ctx.workspaceId())
                .param("squad_id", squad.id()).query(ProjectMutationEffects::autopilot).list() : List.of();
        return new Updated(squads.detail(updated), paused);
    }

    Member add(ReadContext ctx, TaskActor task, Add input) {
        boolean human = "member".equals(input.memberType());
        if (!human && !"agent".equals(input.memberType())) {
            throw new Failure(400, "member_type must be 'agent' or 'member'");
        }
        if (input.memberId() == null || input.memberId().isEmpty()) {
            throw new Failure(400, "member_id is required");
        }
        UUID member = parse(input.memberId(), "member_id");
        if (human) {
            // Match the advisory lock used by workspace revocation before inspecting the target member.
            jdbc.sql(LOCK_SUBSCRIBER).param("workspace_id", ctx.workspaceId()).param("user_id", member)
                    .query((rs, i) -> true).single();
            if (jdbc.sql(LOCK_MEMBER).param("workspace_id", ctx.workspaceId()).param("user_id", member)
                    .query(UUID.class).optional().isEmpty()) {
                throw new Failure(400, "member not found in this workspace");
            }
        }
        var squad = locked(ctx, task);
        if (!human) {
            agent(ctx, task, member, false);
        }
        try {
            return insert(squad.id(), input.memberType(), member, input.role());
        } catch (DuplicateKeyException e) {
            throw new Failure(409, "member already in squad");
        }
    }

    UUID remove(ReadContext ctx, TaskActor task, Remove input) {
        UUID member = parse(input.memberId(), "member_id");
        var squad = locked(ctx, task);
        if ("agent".equals(input.memberType()) && squad.leaderId().equals(member)) {
            throw new Failure(400, "cannot remove the squad leader; change leader first");
        }
        if (jdbc.sql(REMOVE).param("squad", squad.id()).param("type", input.memberType()).param("member", member)
                .update() == 0) {
            throw new Failure(404, "squad member not found");
        }
        return squad.id();
    }

    Member role(ReadContext ctx, TaskActor task, Add input) {
        UUID member = parse(input.memberId(), "member_id");
        var squad = locked(ctx, task);
        return jdbc.sql(ROLE).param("squad", squad.id()).param("type", input.memberType()).param("member", member)
                .param("role", Objects.requireNonNullElse(input.role(), "")).query(SquadReads::member)
                .optional().orElseThrow(() -> new Failure(404, "squad member not found"));
    }

    Archived archive(ReadContext ctx, TaskActor task) {
        var squad = locked(ctx, task);
        if (squad.archivedAt() != null) {
            throw new Failure(400, "squad is already archived");
        }
        for (String statement : TRANSFERS) {
            jdbc.sql(statement).param("workspace", ctx.workspaceId()).param("squad", squad.id())
                    .param("leader", squad.leaderId()).update();
        }
        int changed = jdbc.sql(WORKFLOWS).param("workspace_id", ctx.workspaceId()).param("squad_id", squad.id().toString())
                .param("leader_id", squad.leaderId().toString()).update();
        jdbc.sql(ARCHIVE).param("squad", squad.id()).param("user", ctx.userId()).query(SquadReads::row).single();
        return new Archived(squad, changed != 0);
    }
}
