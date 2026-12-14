package ai.multica.server.reads;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class SquadStatus {
    // ListSquadMemberStatusRows with the issue's project available for redaction.
    // Scope every join independently since a stale polymorphic reference may have no owner.
    private static final String STATUS = """
            SELECT sm.member_type, sm.member_id, a.archived_at, ar.status AS runtime_status, ar.last_seen_at,
                   t.status AS task_status, t.dispatched_at, i.id AS issue_id, i.project_id,
                   i.number, i.title, i.status AS issue_status
            FROM squad_member sm
            LEFT JOIN agent a ON sm.member_type = 'agent' AND a.id = sm.member_id AND a.workspace_id = :workspace
            LEFT JOIN agent_runtime ar ON ar.id = a.runtime_id AND ar.workspace_id = :workspace
            LEFT JOIN agent_task_queue t ON t.agent_id = a.id
                AND t.status IN ('dispatched', 'running', 'waiting_local_directory')
            LEFT JOIN issue i ON i.id = t.issue_id AND i.workspace_id = :workspace
            WHERE sm.squad_id = :id
            ORDER BY sm.created_at ASC, t.dispatched_at DESC NULLS LAST
            """;
    private final JdbcClient jdbc;

    SquadStatus(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    record ActiveIssue(UUID issueId, String identifier, String title, String issueStatus) {}
    record Member(String memberType, UUID memberId, String status, List<ActiveIssue> activeIssues, String lastActiveAt) {}

    static String presence(boolean archived, boolean working, String runtime, Timestamp seen, Instant now) {
        if (archived) {
            return "archived";
        }
        if (working) {
            return "working";
        }
        if ("online".equals(runtime)) {
            return "idle";
        }
        return runtime != null && seen != null && seen.toInstant().isAfter(now.minusSeconds(300)) ? "unstable" : "offline";
    }

    private static final class State {
        final String type;
        final boolean archived;
        final String runtime;
        final Timestamp seen;
        final List<ActiveIssue> issues = new ArrayList<>();
        boolean working;
        Timestamp dispatched;

        State(String type, boolean archived, String runtime, Timestamp seen) {
            this.type = type;
            this.archived = archived;
            this.runtime = runtime;
            this.seen = seen;
        }

        Member response(UUID id, Instant now) {
            if (!"agent".equals(type)) {
                return new Member(type, id, null, List.of(), null);
            }
            return new Member(type, id, presence(archived, working, runtime, seen, now), issues,
                    ReadContext.timestamp(dispatched == null ? seen : dispatched));
        }
    }

    Map<String, List<Member>> read(ReadContext ctx, SquadReads.Row squad) {
        String prefix = ctx.issuePrefix(jdbc) + "-";
        var hidden = new HashSet<>(ctx.hiddenProjectIds());
        var states = new LinkedHashMap<UUID, State>();
        jdbc.sql(STATUS).param("workspace", ctx.workspaceId()).param("id", squad.id()).query(rs -> {
            UUID member = rs.getObject("member_id", UUID.class);
            State state = states.get(member);
            if (state == null) {
                state = new State(rs.getString("member_type"), rs.getTimestamp("archived_at") != null,
                        rs.getString("runtime_status"), rs.getTimestamp("last_seen_at"));
                states.put(member, state);
            }
            String task = rs.getString("task_status");
            state.working |= "dispatched".equals(task) || "running".equals(task);
            // The first non-null timestamp is the latest dispatch, even for a hidden issue or a chat.
            if (state.dispatched == null) {
                state.dispatched = rs.getTimestamp("dispatched_at");
            }
            UUID issue = rs.getObject("issue_id", UUID.class);
            if (issue != null && !hidden.contains(rs.getObject("project_id", UUID.class))) {
                state.issues.add(new ActiveIssue(issue, prefix + rs.getInt("number"),
                        rs.getString("title"), rs.getString("issue_status")));
            }
        });
        Instant now = Instant.now();
        var members = new ArrayList<Member>(states.size());
        states.forEach((id, state) -> members.add(state.response(id, now)));
        return Map.of("members", members);
    }
}
