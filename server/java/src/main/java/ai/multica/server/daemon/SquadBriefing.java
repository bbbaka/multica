package ai.multica.server.daemon;

import ai.multica.server.reads.ProjectWorkflowBrief;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Resolves the current squad role at delivery, after the picker or assignee may have changed. */
@Component
final class SquadBriefing {
    private static final int HANDOFF_ROUNDS = 3;
    private static final int DAILY_HANDOFFS = 20;
    private static final String PROTOCOL = template("operating_protocol_header");
    private static final String RULES = template("operating_protocol_hard_rules");
    private static final String STEER = template("steer_rule");
    private static final String OWNS_STATUS = template("parent_status_owned");
    private static final String MOVED = template("parent_status_step_moved");
    private static final String WORKFLOW = template("parent_status_owned_in_workflow");
    private static final String MAP = template("parent_status_owned_in_status_map");
    private static final String OVERRIDES = template("parent_status_workflow_overrides_runtime");
    private static final String NO_STATUS = template("parent_status_not_owned");
    private static final String DIRECT = template("leader_direct_handoff").formatted(HANDOFF_ROUNDS, DAILY_HANDOFFS);
    private static final String MEMBER_DIRECT = template("member_handoff_direct");
    private static final String MEMBER_LEADER = template("member_handoff_leader");

    private final JdbcClient jdbc;

    SquadBriefing(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    private static String template(String key) {
        try {
            return new ClassPathResource("squad_briefings/" + key + ".txt").getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException error) {
            throw new IllegalStateException("Missing squad briefing " + key, error);
        }
    }

    private record Squad(UUID id, String name, UUID leader, String leaderName,
            String instructions, boolean direct, boolean archived) {}

    private record Member(UUID id, String name, boolean agent, String role, String skills) {
        boolean isAgent(UUID candidate) {
            return agent && id.equals(candidate);
        }
    }

    void apply(ObjectNode out, TaskRecord task, UUID workspace, JsonNode context, boolean steer,
            ProjectWorkflowBrief.Result workflow) {
        // squad_id on the claim is the quick-create picker. The leader role has its own field.
        out.remove("squad_id");
        boolean leader = task.issueId() != null && task.isLeaderTask();
        if (leader) out.put("is_leader_task", false);
        if (!(out.get("agent") instanceof ObjectNode agent)) return;

        boolean quick = task.issueId() == null && task.chatSessionId() == null && task.autopilotRunId() == null
                && "quick_create".equals(context.path("type").textValue());
        UUID assigned = "squad".equals(out.path("issue_assignee_type").textValue())
                ? ReadContext.parseId(out.path("issue_assignee_id").textValue()) : null;
        UUID id = quick ? ReadContext.parseId(context.path("squad_id").textValue())
                : leader ? task.squadId() : assigned;
        if (id == null) return;
        Squad squad = jdbc.sql("""
                SELECT s.id, s.name, s.leader_id, a.name AS leader, s.instructions, s.handoff_mode, s.archived_at
                FROM squad s LEFT JOIN agent a ON a.id=s.leader_id AND a.workspace_id=s.workspace_id
                WHERE s.id=? AND s.workspace_id=?
                """).params(id, workspace)
                .query((rs, i) -> new Squad(rs.getObject("id", UUID.class), rs.getString("name"),
                        rs.getObject("leader_id", UUID.class), rs.getString("leader"),
                        rs.getString("instructions").strip(), "direct".equals(rs.getString("handoff_mode")),
                        rs.getTimestamp("archived_at") != null))
                .optional().orElse(null);
        if (squad == null) return;

        String briefing;
        if (leader || quick) {
            if (!task.agentId().equals(squad.leader())) return;
            if (quick) {
                out.put("squad_id", id.toString()).put("squad_name", squad.name());
            } else {
                out.put("is_leader_task", true);
            }
            briefing = leaderBrief(squad, members(workspace, id), leader && id.equals(assigned), steer, workflow);
        } else {
            if (squad.archived() || task.agentId().equals(squad.leader())) return;
            var members = members(workspace, id);
            Member self = members.stream().filter(m -> m.isAgent(task.agentId())).findFirst().orElse(null);
            if (self == null) return;
            briefing = memberBrief(squad, members, self);
        }
        String base = agent.path("instructions").asText("");
        agent.put("instructions", base.isBlank() ? briefing : base + "\n\n" + briefing);
    }

    private List<Member> members(UUID workspace, UUID squad) {
        return jdbc.sql("""
                SELECT m.member_id, COALESCE(a.name, u.name) AS name, m.member_type, m.role,
                       (SELECT string_agg(s.name, ', ' ORDER BY s.name) FROM agent_skill l
                        JOIN skill s ON s.id=l.skill_id WHERE l.agent_id=a.id AND l.enabled) AS skills
                FROM squad_member m
                LEFT JOIN agent a ON m.member_type='agent' AND a.id=m.member_id AND a.workspace_id=?
                    AND a.archived_at IS NULL
                LEFT JOIN "user" u ON m.member_type='member' AND u.id=m.member_id
                WHERE m.squad_id=? AND (a.id IS NOT NULL OR u.id IS NOT NULL)
                ORDER BY m.created_at
                """).params(workspace, squad)
                .query((rs, i) -> new Member(rs.getObject("member_id", UUID.class), rs.getString("name"),
                        "agent".equals(rs.getString("member_type")), rs.getString("role").strip(), rs.getString("skills")))
                .list();
    }

    private static String statusInstructions(boolean ownsStatus, ProjectWorkflowBrief.Result workflow) {
        if (!ownsStatus) return NO_STATUS;
        if (workflow == null) return OWNS_STATUS;
        if (workflow.stepMoved()) return MOVED;
        if (workflow.legacy()) return WORKFLOW + OVERRIDES;
        return workflow.statusMap() ? MAP : WORKFLOW;
    }

    private static String leaderBrief(Squad squad, List<Member> members, boolean ownsStatus, boolean steer,
            ProjectWorkflowBrief.Result workflow) {
        StringBuilder text = new StringBuilder(PROTOCOL).append('\n')
                .append(statusInstructions(ownsStatus, workflow))
                .append("\n\n").append(RULES);
        if (steer) text.append('\n').append(STEER);
        if (squad.direct()) text.append("\n\n").append(DIRECT);
        text.append("\n\n## Squad Roster\n\nLeader (you):\n");
        roster(text, squad, members, null);
        if (!squad.instructions().isEmpty()) {
            text.append("\n\n## Squad Instructions (").append(squad.name()).append(")\n\n").append(squad.instructions());
        }
        return text.toString();
    }

    private static String memberBrief(Squad squad, List<Member> members, Member self) {
        String leader = squad.leaderName() == null ? "the leader" : squad.leaderName();
        var text = new StringBuilder("## Squad Member Brief\n\nYou are working on this issue as ")
                .append(self.name()).append(", a member of the squad \"").append(squad.name())
                .append("\". The squad leader, ").append(leader)
                .append(", dispatches work and handles exceptions; you do your part and hand off.");
        if (!self.role().isEmpty()) text.append("\nYour role in this squad: \"").append(self.role()).append("\".");
        text.append("\n\n## Your Squad\n\nLeader:\n");
        roster(text, squad, members, self.id());
        if (!squad.instructions().isEmpty()) {
            text.append("\n## Squad Rules (").append(squad.name()).append(")\n\n").append(squad.instructions()).append('\n');
        }
        String handoff = squad.direct()
                ? String.format(Locale.ROOT, MEMBER_DIRECT, leader, HANDOFF_ROUNDS, DAILY_HANDOFFS)
                : MEMBER_LEADER.formatted(leader);
        return text.append('\n').append(handoff).toString();
    }

    private static void roster(StringBuilder text, Squad squad, List<Member> members, UUID self) {
        String leader = squad.leaderName() != null ? squad.leaderName() : self == null ? "Leader" : "the leader";
        text.append("- ").append(leader).append(" — agent");
        mention(text, leader, "agent", squad.leader());
        boolean first = true;
        for (Member m : members) {
            if (m.isAgent(squad.leader()) || m.isAgent(self)) continue;
            if (first) text.append(self == null ? "\nMembers:\n" : "\nOther members:\n");
            first = false;
            text.append("- ").append(m.name()).append(" — ").append(m.agent() ? "agent" : "member (human)");
            if (!m.role().isEmpty()) text.append(", role: \"").append(m.role()).append('"');
            if (m.agent()) text.append(" — ").append(m.skills() == null ? "no skills assigned" : "skills: " + m.skills());
            mention(text, m.name(), m.agent() ? "agent" : "member", m.id());
        }
        if (first) text.append(self == null ? "\nMembers: (none — you are the only member of this squad)\n"
                : "\nOther members: (none)\n");
    }

    private static void mention(StringBuilder text, String name, String kind, UUID id) {
        text.append(" — `[@").append(name).append("](mention://").append(kind).append('/').append(id).append(")`\n");
    }
}
