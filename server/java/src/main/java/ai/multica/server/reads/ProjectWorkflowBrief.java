package ai.multica.server.reads;

import static ai.multica.server.reads.IssueWorkflowMutationsRules.quote;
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

    public record Actor(String type, UUID id) {
        boolean assigned() {
            return id != null && !text(type).isEmpty();
        }

        boolean runs(TaskRecord task) {
            return assigned() && ("agent".equals(type) && id.equals(task.agentId())
                    || "squad".equals(type) && id.equals(task.squadId()));
        }
    }

    /** Only persisted workflows restrict the statuses an issue may take. */
    public static final class Definition {
        private final String name;
        private final boolean isDefault;
        private final List<Step> steps;
        private final String project;
        private final Actor lead;

        Definition(String name, boolean isDefault, List<Step> steps, String project, Actor lead) {
            this.name = name;
            this.isDefault = isDefault;
            this.steps = steps;
            this.project = project;
            this.lead = lead;
        }

        public String name() {
            return name;
        }

        public boolean isDefault() {
            return isDefault;
        }

        public List<String> statusKeys() {
            return steps.stream().map(Step::statusKey).toList();
        }

        public boolean hasStatus(String key) {
            return steps.stream().anyMatch(s -> s.statusKey().equals(key));
        }

        public boolean bindsRuns() {
            return !isDefault || steps.stream().anyMatch(IssueWorkflowMutationsRules::handsOff);
        }

        public String invalidStatus(String key, boolean outside) {
            String where = outside ? "the workflow " + quote(name) + " that issues outside a project use"
                    : "this project's workflow " + quote(name);
            return "status " + quote(key) + " is not part of " + where + "; use one of: " + String.join(", ", statusKeys());
        }

        public Actor target(String key, String creatorType, UUID creatorId) {
            for (Step step : steps) {
                if (step.statusKey().equals(key) && IssueWorkflowMutationsRules.handsOff(step)) {
                    Actor target = resolve(step.handler(), new Actor(creatorType, creatorId));
                    return target.assigned() ? target : null;
                }
            }
            return null;
        }

        private Actor resolve(Handler handler, Actor creator) {
            return switch (handler.type()) {
                case "project_lead" -> lead;
                case "creator" -> creator;
                default -> new Actor(handler.type(), ReadContext.parseId(handler.id()));
            };
        }
    }

    private record Issue(String identifier, UUID project, String status, Actor assignee, Actor creator) {}

    public Definition forProject(UUID workspace, UUID project) {
        // A missing or deleted explicit workflow falls back to the workspace default.
        record Row(String name, boolean isDefault, String steps, String title, Actor lead) {}
        var row = jdbc.sql("""
                SELECT f.name, f.steps, f.is_default, p.title, p.lead_type, p.lead_id
                FROM issue_workflow f LEFT JOIN project p ON p.workspace_id=f.workspace_id AND p.id=:project
                WHERE f.workspace_id=:workspace AND (f.id=p.workflow_id OR f.is_default)
                ORDER BY (f.id=p.workflow_id) DESC LIMIT 1
                """).param("workspace", workspace).param("project", project)
                .query((rs, i) -> new Row(rs.getString("name"), rs.getBoolean("is_default"),
                        rs.getString("steps"), rs.getString("title"),
                        new Actor(rs.getString("lead_type"), rs.getObject("lead_id", UUID.class))))
                .optional().orElse(null);
        if (row == null) return null;
        try {
            return new Definition(row.name(), row.isDefault(), workflows.decode(row.steps()), row.title(), row.lead());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("failed to resolve project workflow", e);
        }
    }

    public Result forClaim(UUID workspace, TaskRecord task, boolean statusRules, boolean statusMap) {
        Issue issue = loadIssue(workspace, task.issueId());
        if (issue == null || issue.project() == null) return null;
        Definition def;
        try {
            def = forProject(workspace, issue.project());
        } catch (IllegalStateException e) {
            // A malformed stored workflow must not prevent a daemon from claiming its task.
            return null;
        }
        if (def == null || !def.bindsRuns()) return null;
        var names = new Names(workspace);
        Role role = Role.ASSIGNEE;
        if (!text(task.workflowStep()).isEmpty() && !task.workflowStep().equals(issue.status())) {
            role = new Role(task.workflowStep(), names.lastMover(task.issueId()), null);
        } else if (!issue.assignee().runs(task)) {
            role = new Role("", "", names.name(issue.assignee()));
        }
        Format format = !statusRules ? Format.LEGACY : statusMap ? Format.STATUS_MAP : Format.COMMANDS;
        var brief = brief(workspace, def, issue, issue.status(), names);
        return new Result(brief.render(format, role), format == Format.STATUS_MAP, !statusRules, role.moved());
    }

    public String forHandoff(UUID workspace, UUID id, Definition def, String status) {
        Issue issue = loadIssue(workspace, id);
        if (issue == null) return "";
        return brief(workspace, def, issue, status, new Names(workspace)).render(Format.STATUS_MAP, Role.ASSIGNEE);
    }

    public String movedMessage(UUID workspace, UUID id, Definition def, String step, String current) {
        var names = new Names(workspace);
        Issue issue = loadIssue(workspace, id);
        String mover = names.lastMover(id);
        if (mover.isEmpty()) mover = "someone else";
        var brief = brief(workspace, def, issue, current, names);
        return issue.identifier() + " is no longer at " + brief.label(step) + ": " + mover + " moved it to "
                + brief.label(current) + " while this run was working, so this status change was not applied. "
                + "Do not change the status again in this run; leave a comment if something still needs attention.";
    }

    private WorkflowBrief brief(UUID workspace, Definition def, Issue issue, String status, Names names) {
        var catalog = new HashMap<String, IssueStatusMutations.Entry>();
        for (var entry : IssueStatusMutations.entries(jdbc, workspace, true)) {
            catalog.put(entry.status().key(), entry);
        }
        return new WorkflowBrief(issue.identifier(), def.name, def.project, def.steps, status,
                catalog, handler -> names.handler(def, issue.creator(), handler));
    }

    private Issue loadIssue(UUID workspace, UUID issue) {
        return jdbc.sql("""
                SELECT i.project_id, i.status, i.assignee_type, i.assignee_id, i.creator_type, i.creator_id,
                       w.issue_prefix, w.name AS workspace_name, i.number
                FROM issue i JOIN workspace w ON w.id=i.workspace_id
                WHERE i.workspace_id=? AND i.id=?
                """).params(workspace, issue)
                .query((rs, i) -> new Issue(
                        ReadContext.issuePrefix(rs.getString("issue_prefix"), rs.getString("workspace_name"))
                                + "-" + rs.getInt("number"),
                        rs.getObject("project_id", UUID.class), rs.getString("status"),
                        new Actor(rs.getString("assignee_type"), rs.getObject("assignee_id", UUID.class)),
                        new Actor(rs.getString("creator_type"), rs.getObject("creator_id", UUID.class))))
                .optional().orElse(null);
    }

    private final class Names {
        private final UUID workspace;
        private final Map<Actor, String> resolved = new HashMap<>();

        Names(UUID workspace) {
            this.workspace = workspace;
        }

        String handler(Definition def, Actor creator, Handler handler) {
            var target = def.resolve(handler, creator);
            return switch (handler.type()) {
                case "project_lead" -> target.assigned() ? name(target) + " (project lead)" : "the project lead (none set)";
                case "creator" -> target.assigned() ? name(target) + " (issue creator)" : "the issue creator";
                default -> name(target);
            };
        }

        String lastMover(UUID issue) {
            return jdbc.sql(ACTIVITY.statement("GetLastIssueStatusChange")).param("issue_id", issue)
                    .query((rs, i) -> new Actor(rs.getString("actor_type"), rs.getObject("actor_id", UUID.class)))
                    .optional().map(this::name).orElse("");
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
