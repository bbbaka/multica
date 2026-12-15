package ai.multica.server.reads;

import static ai.multica.server.reads.IssueWorkflowMutationsRules.text;

import ai.multica.server.reads.IssueWorkflowReads.Handler;
import ai.multica.server.reads.IssueWorkflowReads.Step;
import ai.multica.server.reads.WorkflowBrief.Format;
import ai.multica.server.reads.WorkflowBrief.Role;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public final class ProjectWorkflowBrief {
    private static final SqlcQueries ACTIVITY = SqlcQueries.load("activity.sql");
    private final JdbcClient jdbc;
    private final IssueWorkflowReads workflows;

    ProjectWorkflowBrief(JdbcClient jdbc, IssueWorkflowReads workflows) {
        this.jdbc = jdbc;
        this.workflows = workflows;
    }

    public record Result(String brief, boolean statusMap, boolean legacy, boolean stepMoved) {}

    private record Actor(String type, UUID id) {
        boolean assigned() {
            return id != null && !text(type).isEmpty();
        }

        boolean runs(TaskRecord task) {
            return assigned() && ("agent".equals(type) && id.equals(task.agentId())
                    || "squad".equals(type) && id.equals(task.squadId()));
        }
    }

    private record Project(String title, String workflow, boolean isDefault, String steps, String status,
            String identifier, Actor assignee, Actor lead, Actor creator) {}

    public Result forClaim(UUID workspace, TaskRecord task, boolean statusRules, boolean statusMap) {
        Project row = load(workspace, task.issueId());
        if (row == null) return null;
        List<Step> steps;
        try {
            steps = workflows.decode(row.steps());
        } catch (JsonProcessingException e) {
            // A malformed stored workflow must not prevent a daemon from claiming its task.
            return null;
        }
        if (row.isDefault() && steps.stream().noneMatch(IssueWorkflowMutationsRules::handsOff)) return null;

        var names = new Names(workspace);
        Role role = Role.ASSIGNEE;
        if (!text(task.workflowStep()).isEmpty() && !task.workflowStep().equals(row.status())) {
            var last = jdbc.sql(ACTIVITY.statement("GetLastIssueStatusChange")).param("issue_id", task.issueId())
                    .query((rs, i) -> new Actor(rs.getString("actor_type"), rs.getObject("actor_id", UUID.class)))
                    .optional();
            role = new Role(task.workflowStep(), last.map(names::name).orElse(""), null);
        } else if (!row.assignee().runs(task)) {
            role = new Role("", "", names.name(row.assignee()));
        }

        var catalog = new HashMap<String, IssueStatusMutations.Entry>();
        for (var entry : IssueStatusMutations.entries(jdbc, workspace, true)) {
            catalog.put(entry.status().key(), entry);
        }
        var brief = new WorkflowBrief(row.identifier(), row.workflow(), row.title(), steps, row.status(),
                catalog, handler -> names.handler(row, handler));
        Format format = !statusRules ? Format.LEGACY : statusMap ? Format.STATUS_MAP : Format.COMMANDS;
        return new Result(brief.render(format, role), format == Format.STATUS_MAP, !statusRules, role.moved());
    }

    private Project load(UUID workspace, UUID issue) {
        // A missing or deleted explicit workflow falls back to the workspace default.
        return jdbc.sql("""
                SELECT p.title, p.lead_type, p.lead_id, f.name, f.steps, f.is_default,
                       i.status, i.assignee_type, i.assignee_id, i.creator_type, i.creator_id,
                       w.issue_prefix, w.name AS workspace_name, i.number
                FROM issue i JOIN workspace w ON w.id=i.workspace_id
                JOIN project p ON p.id=i.project_id AND p.workspace_id=i.workspace_id
                JOIN LATERAL (
                    SELECT name, steps, is_default FROM issue_workflow
                    WHERE workspace_id=p.workspace_id AND (id=p.workflow_id OR is_default)
                    ORDER BY (id=p.workflow_id) DESC LIMIT 1
                ) f ON true WHERE i.workspace_id=? AND i.id=?
                """).params(workspace, issue)
                .query((rs, i) -> new Project(rs.getString("title"), rs.getString("name"),
                        rs.getBoolean("is_default"), rs.getString("steps"), rs.getString("status"),
                        ReadContext.issuePrefix(rs.getString("issue_prefix"), rs.getString("workspace_name"))
                                + "-" + rs.getInt("number"),
                        new Actor(rs.getString("assignee_type"), rs.getObject("assignee_id", UUID.class)),
                        new Actor(rs.getString("lead_type"), rs.getObject("lead_id", UUID.class)),
                        new Actor(rs.getString("creator_type"), rs.getObject("creator_id", UUID.class))))
                .optional().orElse(null);
    }

    private final class Names {
        private final UUID workspace;
        private final Map<Actor, String> resolved = new HashMap<>();

        Names(UUID workspace) {
            this.workspace = workspace;
        }

        String handler(Project row, Handler handler) {
            return switch (handler.type()) {
                case "project_lead" -> row.lead().assigned()
                        ? name(row.lead()) + " (project lead)" : "the project lead (none set)";
                case "creator" -> row.creator().assigned()
                        ? name(row.creator()) + " (issue creator)" : "the issue creator";
                default -> name(new Actor(handler.type(), ReadContext.parseId(handler.id())));
            };
        }

        String name(Actor actor) {
            return actor.assigned() ? resolved.computeIfAbsent(actor, this::lookup) : "";
        }

        private String lookup(Actor actor) {
            var query = switch (actor.type()) {
                case "agent" -> jdbc.sql("SELECT name FROM agent WHERE workspace_id=? AND id=? AND kind='user'")
                        .params(workspace, actor.id());
                case "squad" -> jdbc.sql("SELECT name FROM squad WHERE workspace_id=? AND id=?")
                        .params(workspace, actor.id());
                case "member" -> jdbc.sql("SELECT name FROM \"user\" WHERE id=?").param(actor.id());
                default -> null;
            };
            return query == null ? actor.type() : query.query(String.class).optional().orElse(actor.type());
        }
    }
}
