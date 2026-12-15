package ai.multica.server.reads;

import static ai.multica.server.reads.IssueWorkflowMutationsRules.*;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.IssueWorkflowReads.Handler;
import ai.multica.server.reads.IssueWorkflowReads.Step;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class IssueWorkflowMutationsHandlers {
    private final JdbcClient jdbc;

    IssueWorkflowMutationsHandlers(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void validate(ReadContext ctx, TaskActor task, List<Step> steps, List<Step> previous, boolean preview) {
        var known = previous.stream().map(Step::handler).collect(Collectors.toSet());
        for (var step : steps) {
            var handler = step.handler();
            if (!CONCRETE.contains(handler.type()) || known.contains(handler)) {
                continue;
            }
            try {
                validate(ctx, handler, task == null ? ctx.userId() : task.originatorId());
            } catch (Failure failure) {
                if (preview) {
                    throw new Failure(failure.response.getStatusCode().value(), failure.getMessage());
                }
                throw failure;
            }
        }
    }

    private void validate(ReadContext ctx, Handler handler, UUID invoker) {
        UUID id = ReadContext.parseId(handler.id());
        if (id == null) {
            throw new Failure(400, "invalid_handoff", "invalid handler id");
        }
        if ("member".equals(handler.type())) {
            if (jdbc.sql("SELECT 1 FROM member WHERE workspace_id = ? AND user_id = ?")
                    .params(ctx.workspaceId(), id).query(Integer.class).optional().isEmpty()) {
                throw new Failure(400, "invalid_handoff", "assignee_id does not refer to a member of this workspace");
            }
            return;
        }
        boolean squad = "squad".equals(handler.type());
        if (squad) {
            record Squad(UUID leader, boolean archived) {}
            var row = jdbc.sql("SELECT leader_id, archived_at FROM squad WHERE workspace_id = ? AND id = ?")
                    .params(ctx.workspaceId(), id).query((rs, i) ->
                            new Squad(rs.getObject("leader_id", UUID.class), rs.getTimestamp("archived_at") != null))
                    .optional().orElseThrow(() -> new Failure(400, "invalid_handoff",
                            "assignee_id does not refer to a squad in this workspace"));
            if (row.archived()) {
                throw new Failure(400, "invalid_handoff", "cannot assign to an archived squad");
            }
            id = row.leader();
        }
        // An admin can view an agent without being allowed to assign work to it.
        record Agent(boolean archived, boolean allowed) {}
        var agent = jdbc.sql("""
                SELECT a.archived_at, a.owner_id = :user OR (a.permission_mode = 'public_to' AND EXISTS (
                    SELECT 1 FROM agent_invocation_target t WHERE t.agent_id = a.id
                      AND (t.target_type = 'workspace' OR (t.target_type = 'member' AND t.target_id = :user))
                )) AS allowed FROM agent a
                WHERE a.workspace_id = :workspace AND a.id = :agent AND a.kind = 'user'
                """).param("workspace", ctx.workspaceId()).param("agent", id).param("user", invoker)
                .query((rs, i) -> new Agent(rs.getTimestamp("archived_at") != null, rs.getBoolean("allowed")))
                .optional().orElse(null);
        if (squad && (agent == null || agent.archived())) {
            throw new Failure(400, "invalid_handoff", "squad leader is archived; cannot assign to this squad");
        }
        if (agent == null) {
            throw new Failure(400, "invalid_handoff", "assignee_id does not refer to an agent of this workspace");
        }
        if (agent.archived()) {
            throw new Failure(400, "invalid_handoff", "cannot assign to archived agent");
        }
        if (!agent.allowed()) {
            throw new Failure(403, "invalid_handoff", "you do not have permission to assign work to this " + handler.type());
        }
    }

    private String displayName(ReadContext ctx, Handler handler) {
        String sql;
        switch (handler.type()) {
            case "project_lead" -> { return "the project lead"; }
            case "creator" -> { return "the issue creator"; }
            case "agent" -> sql = "SELECT name FROM agent WHERE workspace_id = ? AND id = ? AND kind = 'user'";
            case "squad" -> sql = "SELECT name FROM squad WHERE workspace_id = ? AND id = ?";
            case "member" -> sql = """
                    SELECT u.name FROM "user" u JOIN member m ON m.user_id = u.id
                    WHERE m.workspace_id = ? AND m.user_id = ?
                    """;
            default -> { return ""; }
        }
        return jdbc.sql(sql).params(ctx.workspaceId(), ReadContext.parseId(handler.id()))
                .query(String.class).optional().orElse(handler.type());
    }

    String brief(ReadContext ctx, String workflow, String project, List<Step> steps, Step current,
            Map<String, IssueStatusMutations.Entry> catalog) {
        var brief = new WorkflowBrief(ctx.issuePrefix(jdbc) + "-123", workflow, project, steps, current.statusKey(),
                catalog, handler -> displayName(ctx, handler));
        return brief.render(WorkflowBrief.Format.STATUS_MAP, WorkflowBrief.Role.ASSIGNEE);
    }
}
