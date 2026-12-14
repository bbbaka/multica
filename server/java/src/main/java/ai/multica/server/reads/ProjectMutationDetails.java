package ai.multica.server.reads;

import static ai.multica.server.reads.ProjectMutationAccess.human;
import static ai.multica.server.reads.ProjectMutationAccess.parse;
import static ai.multica.server.reads.ProjectMutationAccess.parseIds;
import static ai.multica.server.reads.ProjectResourceRef.trim;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.ProjectMutationAccess.Failure;
import ai.multica.server.reads.ProjectReads.Row;
import ai.multica.server.reads.ProjectResourceController.Resource;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class ProjectMutationDetails {
    private static final SqlcQueries SQL = SqlcQueries.load("project.sql");
    private static final String CREATE = SQL.statement("CreateProject", "workspace", "title", "description", "icon",
            "status", "lead_type", "lead_id", "priority", "start", "due", "workflow", "creator_type", "creator_id");
    private static final String UPDATE = SQL.statement("UpdateProject", "id");
    private static final String WORKFLOW = SqlcQueries.load("issue_workflow.sql").statement("GetIssueWorkflow");
    private static final String RESOURCE = SqlcQueries.load("project_resource.sql").statement("CreateProjectResource",
            "project", "workspace", "type", "ref", "label", "position", "user");
    private static final List<String> STATUSES = List.of("planned", "in_progress", "paused", "completed", "cancelled");
    private static final List<String> PRIORITIES = List.of("urgent", "high", "medium", "low", "none");
    private final JdbcClient jdbc;
    private final ProjectMutationAccess grants;
    private final ProjectResourceController resources;

    ProjectMutationDetails(JdbcClient jdbc, ProjectMutationAccess grants, ProjectResourceController resources) {
        this.jdbc = jdbc;
        this.grants = grants;
        this.resources = resources;
    }

    static final class ResourceInput {
        public String resourceType;
        public JsonNode resourceRef;
        public String label;
        public Integer position;
    }

    record Create(String title, String description, String icon, String status, String priority, String leadType,
                  String leadId, String startDate, String dueDate, List<ResourceInput> resources, String visibility,
                  List<String> memberIds, String workflowId) {}
    record Edit(String title, String description, String icon, String status, String priority, String leadType,
                String leadId, String startDate, String dueDate, String visibility, List<String> memberIds) {}
    record Created(Row project, List<Resource> resources, boolean echo) {}
    record Updated(Row project, boolean membersChanged) {}
    private record Attachment(String type, ObjectNode ref, String label, int position) {}

    private static String clean(String value) {
        return value == null ? null : value.replace("\0", "");
    }

    private static String choice(String field, String value, List<String> choices) {
        if (value != null && !choices.contains(value)) {
            throw new Failure(400, "invalid " + field + " " + ProjectQuery.quote(value)
                    + "; valid values: " + String.join(", ", choices));
        }
        return value;
    }

    private static LocalDate date(String day, String field) {
        if (day == null || day.isEmpty()) {
            return null;
        }
        try {
            if (day.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) {
                return LocalDate.parse(day);
            }
            // The legacy date transport also accepts timestamps exactly on a UTC midnight boundary.
            if (day.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.,][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})")) {
                var time = OffsetDateTime.parse(day.replace(',', '.')).withOffsetSameInstant(ZoneOffset.UTC);
                if (time.toLocalTime().equals(LocalTime.MIDNIGHT)) {
                    return time.toLocalDate();
                }
            }
        } catch (DateTimeParseException e) {
            // Invalid calendar dates and timestamps use the same client-facing error.
        }
        throw new Failure(400, "invalid " + field + " format, expected YYYY-MM-DD");
    }

    private UUID workflow(ReadContext ctx, String raw) {
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        UUID id = parse(raw, "workflow_id");
        boolean defaultWorkflow = jdbc.sql(WORKFLOW).param("id", id).param("workspace_id", ctx.workspaceId())
                .query((rs, i) -> rs.getBoolean("is_default")).optional()
                .orElseThrow(() -> new Failure(400, "workflow not found in this workspace"));
        return defaultWorkflow ? null : id;
    }

    Created create(ReadContext ctx, TaskActor task, Create input) {
        if (input == null || input.title() == null || clean(input.title()).isEmpty()) {
            throw new Failure(400, "title is required");
        }
        String status = input.status() == null || input.status().isEmpty() ? "planned" : choice("status", input.status(), STATUSES);
        String priority = input.priority() == null || input.priority().isEmpty()
                ? "none" : choice("priority", input.priority(), PRIORITIES);
        UUID lead = input.leadId() == null ? null : parse(input.leadId(), "lead_id");
        UUID workflow = workflow(ctx, input.workflowId());
        var start = date(input.startDate(), "start_date");
        var due = date(input.dueDate(), "due_date");
        var attachments = normalize(ctx, input.resources());
        boolean restricted = "private".equals(input.visibility());
        Set<UUID> members = Set.of();
        if (restricted) {
            human(task);
            members = parseIds(input.memberIds(), "member_ids");
            members.add(ctx.userId());
            if ("member".equals(input.leadType()) && lead != null) {
                members.add(lead);
            }
            grants.privateAddition();
        } else if (input.visibility() != null && !input.visibility().isEmpty() && !"workspace".equals(input.visibility())) {
            throw new Failure(400, "invalid visibility: must be one of workspace, private");
        }
        grants.checkMember(ctx, task);
        var statement = jdbc.sql(CREATE).param("workspace", ctx.workspaceId()).param("title", clean(input.title()))
                .param("description", clean(input.description()), Types.VARCHAR).param("icon", input.icon(), Types.VARCHAR)
                .param("status", status).param("priority", priority)
                .param("lead_type", input.leadType(), Types.VARCHAR).param("lead_id", lead, Types.OTHER)
                .param("start", start, Types.DATE).param("due", due, Types.DATE).param("workflow", workflow, Types.OTHER)
                .param("creator_type", task == null ? "member" : "agent")
                .param("creator_id", task == null ? ctx.userId() : task.agentId());
        Row project = write(statement, "create");
        if (restricted) {
            grants.add(ctx, project, members);
            project = grants.visibility(project, "private");
        }
        var created = attach(ctx, project.fields().id(), attachments);
        return new Created(project, created, restricted || !created.isEmpty());
    }

    Updated update(ReadContext ctx, TaskActor task, Row previous, JsonNode fields) {
        Edit input;
        try {
            input = RequestJson.reader(Edit.class).readValue(fields);
        } catch (IOException e) {
            throw new Failure(400, "invalid request body");
        }
        String title = clean(input.title());
        if (title != null && title.isEmpty()) {
            throw new Failure(400, "title is required");
        }
        String status = choice("status", input.status(), STATUSES);
        String priority = choice("priority", input.priority(), PRIORITIES);
        // A missing key preserves the previous value. Explicit JSON null clears nullable columns.
        String leadType = fields.has("lead_type") ? input.leadType() : previous.fields().leadType();
        UUID lead = !fields.has("lead_id") ? previous.fields().leadId()
                : input.leadId() == null ? null : parse(input.leadId(), "lead_id");
        var start = fields.has("start_date") ? date(input.startDate(), "start_date") : null;
        var due = fields.has("due_date") ? date(input.dueDate(), "due_date") : null;
        var access = grants.prepare(ctx, task, previous, input.visibility(), input.memberIds(), leadType, lead);
        var statement = jdbc.sql(UPDATE).param("id", previous.fields().id()).param("title", title, Types.VARCHAR)
                .param("status", status, Types.VARCHAR).param("priority", priority, Types.VARCHAR)
                .param("description_set", fields.has("description")).param("description", clean(input.description()), Types.VARCHAR)
                .param("icon_set", fields.has("icon")).param("icon", input.icon(), Types.VARCHAR)
                .param("lead_type_set", fields.has("lead_type")).param("lead_type", leadType, Types.VARCHAR)
                .param("lead_id_set", fields.has("lead_id")).param("lead_id", lead, Types.OTHER)
                .param("start_date_set", fields.has("start_date")).param("start_date", start, Types.DATE)
                .param("due_date_set", fields.has("due_date")).param("due_date", due, Types.DATE);
        Row project = write(statement, "update");
        boolean adds = !access.additions().isEmpty();
        if (adds) {
            grants.add(ctx, project, access.additions());
        }
        if (access.visibility() != null) {
            project = grants.visibility(project, access.visibility());
        }
        if (adds || access.visibility() != null) {
            grants.touch(project);
        }
        return new Updated(project, adds);
    }

    private static Row write(JdbcClient.StatementSpec statement, String action) {
        try {
            return statement.query(ProjectReads::mapRow).single();
        } catch (DataIntegrityViolationException e) {
            if (e.getMostSpecificCause() instanceof SQLException sql && "23514".equals(sql.getSQLState())) {
                throw new Failure(400, "project " + action + " rejected: a field value failed a database constraint");
            }
            throw e;
        }
    }

    private List<Attachment> normalize(ReadContext ctx, List<ResourceInput> input) {
        var attachments = new ArrayList<Attachment>();
        var daemons = new HashMap<String, Integer>();
        if (input == null) {
            return attachments;
        }
        for (int i = 0; i < input.size(); i++) {
            ResourceInput item = input.get(i);
            String type = item == null ? "" : trim(item.resourceType);
            if (type.isEmpty()) {
                throw new Failure(400, "resources[].resource_type is required");
            }
            ObjectNode ref;
            try {
                ref = ProjectResourceRef.normalize(type, item.resourceRef);
            } catch (IllegalArgumentException e) {
                throw new Failure(400, "resources[" + i + "]: " + e.getMessage());
            }
            if ("local_directory".equals(type)) {
                var duplicate = daemons.putIfAbsent(ref.path("daemon_id").asText(), i);
                if (duplicate != null) {
                    throw new Failure(400, "resources[" + i + "]: duplicate local_directory for daemon (already at index "
                            + duplicate + "); each daemon may attach at most one local_directory per project");
                }
                var failure = resources.checkWorktree(ctx, ref);
                if (failure != null) {
                    throw new Failure(failure);
                }
            }
            String label = trim(item.label);
            attachments.add(new Attachment(item.resourceType, ref, label.isEmpty() ? null : label,
                    item.position == null ? i : item.position));
        }
        return attachments;
    }

    private List<Resource> attach(ReadContext ctx, UUID project, List<Attachment> attachments) {
        var rows = new ArrayList<Resource>();
        for (var item : attachments) {
            try {
                rows.add(jdbc.sql(RESOURCE).param("project", project).param("workspace", ctx.workspaceId())
                        .param("type", item.type()).param("ref", item.ref().toString(), Types.OTHER)
                        .param("label", item.label(), Types.VARCHAR).param("position", item.position())
                        .param("user", ctx.userId()).query(ProjectResourceController::resource).single());
            } catch (DuplicateKeyException e) {
                throw new Failure(409, "resources[" + rows.size() + "]: this resource is already attached");
            } catch (DataAccessException e) {
                throw new Failure(500, "failed to attach resource at index " + rows.size());
            }
        }
        return rows;
    }
}
