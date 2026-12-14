package ai.multica.server.reads;

import static ai.multica.server.reads.IssueTableInput.strings;
import static ai.multica.server.reads.IssueTableInput.unique;

import ai.multica.server.reads.IssueListParameters.Failure;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** A fresh compiler per request or facet. Scope and visibility are never negated. */
final class IssueTableFilters {
    private static final Set<String> DIMENSIONS = Set.of("statuses", "priorities", "assignees", "creators",
            "project_ids", "project_statuses", "label_ids", "relations", "due_dates");
    static final List<String> PROJECT_STATUSES = List.of("planned", "in_progress", "paused", "completed", "cancelled");
    static final Set<String> PRIORITIES = Set.of("urgent", "high", "medium", "low", "none");
    static final Set<String> BUCKETS = Set.of("overdue", "today", "this_week", "next_7_days", "none");
    static final Set<String> RELATIONS = Set.of("assigned", "created", "my_agents", "subscribed", "blocked");
    private static final String UNASSIGNED = "(i.assignee_type IS NULL AND i.assignee_id IS NULL)";
    private static final String AGENTS = """
            SELECT a.id FROM agent a WHERE a.workspace_id=:workspace_id AND a.kind='user'
              AND (:all_agents OR a.owner_id=:viewer OR (a.permission_mode='public_to' AND EXISTS (
                SELECT 1 FROM agent_invocation_target t WHERE t.agent_id=a.id AND
                  (t.target_type='workspace' OR (t.target_type='member' AND t.target_id=:viewer)))))
            """;
    private final IssueListSql sql;
    private final JsonNode filters;
    private final List<String> negate;
    private int conditions;

    private IssueTableFilters(ReadContext ctx, boolean task, JsonNode query) {
        sql = new IssueListSql(ctx);
        sql.values.put("viewer", ctx.userId());
        sql.values.put("involves_user_id", ctx.userId());
        sql.values.put("all_agents", task || "admin".equals(ctx.role()) || "owner".equals(ctx.role()));
        filters = query.path("filters");
        negate = strings(filters.path("negate"));
    }

    static IssueListSql compile(ReadContext ctx, boolean task, JsonNode query) {
        var compiler = new IssueTableFilters(ctx, task, query);
        compiler.compile(query);
        return compiler.sql;
    }

    static String activeAgents() {
        return AGENTS + " AND a.archived_at IS NULL";
    }

    private void compile(JsonNode query) {
        if (!DIMENSIONS.containsAll(negate)) {
            throw new Failure("invalid filters.negate");
        }
        field("statuses");
        field("priorities");
        scope(query.path("scope"));
        actors("assignees", "assignee", filters.path("include_no_assignee").asBoolean());
        actors("creators", "creator", false);
        field("relations");
        field("project_ids");
        field("project_statuses");
        field("label_ids");
        field("due_dates");
        if (filters.hasNonNull("advanced")) {
            var node = filters.get("advanced");
            if (!node.path("field").asText("").isEmpty()) {
                throw new Failure("invalid filters.advanced: root must be a group");
            }
            String predicate = group(node, false);
            if (!predicate.isEmpty()) {
                sql.filters.add(predicate);
            }
        }
        if (!filters.path("properties").isEmpty()) {
            new IssueListProperties(filters.get("properties").toString()).filter(sql);
        }
        if (filters.hasNonNull("date")) {
            var date = filters.path("date");
            String field = date.path("field").asText("");
            if (!List.of("created_at", "updated_at").contains(field)) {
                throw new Failure("invalid filters.date.field");
            }
            try {
                sql.dates(new IssueListParameters(Map.of("date_field", field, "date_start", date.path("start").asText(""),
                        "date_end", date.path("end").asText(""))).dates());
            } catch (Failure e) {
                throw new Failure("invalid filters.date range");
            }
        }
        if (filters.path("working_only").asBoolean()) {
            sql.filters.add("EXISTS (SELECT 1 FROM agent_task_queue q WHERE q.issue_id=i.id AND q.status='running')");
        }
        if (filters.path("idle_only").asBoolean()) {
            if (filters.path("working_only").asBoolean() || filters.hasNonNull("working_issue_ids")) {
                throw new Failure("idle_only cannot be combined with working filters");
            }
            sql.filters.add("""
                    NOT EXISTS (SELECT 1 FROM agent_task_queue q WHERE q.issue_id=i.id AND q.agent_id IN (%s)
                      AND (q.status IN ('queued','dispatched','running','waiting_local_directory')
                        OR (q.status='deferred' AND COALESCE(q.context->>'wakeup_id','') <> '')))
                    """.formatted(AGENTS));
        }
        for (String name : List.of("working_issue_ids", "unread_issue_ids")) {
            if (filters.hasNonNull(name)) {
                sql.filters.add("i.id = ANY(" + ids(strings(filters.get(name)), "invalid filters." + name) + ")");
            }
        }
        if (filters.hasNonNull("include_sub_issues") && !filters.get("include_sub_issues").asBoolean()) {
            sql.filters.add("i.parent_issue_id IS NULL");
        }
        IssueListController.quickSearch(sql, query.path("search").asText(""));
    }

    private void scope(JsonNode scope) {
        String kind = scope.path("kind").asText("");
        switch (kind) {
            case "workspace", "project" -> {
                if ("project".equals(kind)) {
                    sql.equal("project_id", IssueListParameters.parseId("scope.project_id", scope.path("project_id").asText("")));
                }
                var types = strings(scope.path("assignee_types"));
                if (!IssueListParameters.ACTORS.containsAll(types)) {
                    throw new Failure("invalid scope.assignee_types");
                }
                sql.any("assignee_type", "text", types);
            }
            case "assignee", "creator" -> {
                if (!scope.hasNonNull("actor")) {
                    throw new Failure("scope.actor is required");
                }
                var actor = scope.path("actor");
                sql.filters.add(actor(kind, actor.path("type").asText(""), actor.path("id").asText(""), "invalid scope.actor"));
            }
            case "my" -> sql.filters.add(switch (scope.path("relation").asText("")) {
                case "assigned" -> relation("assigned");
                case "created" -> relation("created");
                case "involved" -> relation("my_agents");
                case "", "any" -> or(List.of(relation("assigned"), relation("created"), relation("my_agents")));
                default -> throw new Failure("invalid scope.relation");
            });
            default -> throw new Failure("invalid scope.kind");
        }
    }

    private static String relation(String value) {
        return switch (value) {
            case "assigned" -> "(i.assignee_type='member' AND i.assignee_id=:viewer)";
            case "created" -> "((i.creator_type='member' AND i.creator_id=:viewer) OR i.requester_user_id=:viewer)";
            case "blocked" -> "(" + IssueListController.BLOCKED + ")";
            case "subscribed" -> "EXISTS (SELECT 1 FROM issue_subscriber s WHERE s.issue_id=i.id AND s.user_type='member' "
                    + "AND s.user_id=:viewer AND s.unsubscribed_at IS NULL)";
            case "my_agents" -> IssueListSql.INVOLVED;
            default -> throw new Failure("invalid filters.relations");
        };
    }

    private String actor(String column, String type, String raw, String error) {
        UUID id = ReadContext.parseId(raw);
        if (id == null || !IssueListParameters.ACTORS.contains(type)) {
            throw new Failure(error);
        }
        return "(i." + column + "_type=" + sql.bind(type) + " AND i." + column + "_id=" + sql.bind(id) + ")";
    }

    private void actors(String field, String column, boolean includeEmpty) {
        var choices = new ArrayList<String>();
        for (var ref : filters.path(field)) {
            choices.add(actor(column, ref.path("type").asText(""), ref.path("id").asText(""), "invalid filters." + field));
        }
        if (includeEmpty) {
            choices.add(UNASSIGNED);
        }
        if (!choices.isEmpty() || ("assignees".equals(field) && filters.hasNonNull(field))) {
            add(field, or(choices));
        }
    }

    private void field(String name) {
        var values = strings(filters.path(name));
        if (!values.isEmpty() || ("project_ids".equals(name) && filters.path("include_no_project").asBoolean())) {
            add(name, predicate(name, values, false));
        }
    }

    private void add(String name, String predicate) {
        sql.filters.add(negate.contains(name) ? "(" + predicate + ") IS NOT TRUE" : predicate);
    }

    private static String or(List<String> choices) {
        return choices.isEmpty() ? "FALSE" : "(" + String.join(" OR ", choices) + ")";
    }

    private String ids(List<String> values, String error) {
        var ids = values.stream().map(ReadContext::parseId).toList();
        if (ids.contains(null)) {
            throw new Failure(error);
        }
        return sql.array("uuid", ids);
    }

    private String predicate(String field, List<String> values, boolean advanced) {
        String error = advanced ? "invalid filters.advanced values for " + field : "invalid filters." + field;
        switch (field) {
            case "statuses":
                if (values.stream().anyMatch(v -> v.isEmpty() || v.getBytes(StandardCharsets.UTF_8).length > 64)) {
                    throw new Failure(error);
                }
                return "i.status=ANY(" + sql.array("text", values.stream().map(IssueListParameters::trim)
                        .filter(s -> !s.isEmpty()).distinct().toList()) + ")";
            case "priorities":
                if (!PRIORITIES.containsAll(values)) {
                    throw new Failure(error);
                }
                return "i.priority=ANY(" + sql.array("text", values) + ")";
            case "assignees", "creators":
                String column = field.equals("assignees") ? "assignee" : "creator";
                var actors = new ArrayList<String>();
                for (String value : values) {
                    if ("none".equals(value) && column.equals("assignee")) {
                        actors.add(UNASSIGNED);
                    } else {
                        int cut = value.indexOf(':');
                        if (cut < 0) {
                            throw new Failure(error);
                        }
                        actors.add(actor(column, value.substring(0, cut), value.substring(cut + 1), error));
                    }
                }
                return or(actors);
            case "project_ids":
                List<String> projects = advanced ? values.stream().filter(v -> !v.equals("none")).toList() : values;
                String match = "i.project_id=ANY(" + ids(projects, error) + ")";
                boolean empty = advanced ? values.contains("none") : filters.path("include_no_project").asBoolean();
                return empty ? "(" + match + " OR i.project_id IS NULL)" : match;
            case "project_statuses":
                for (String value : values) {
                    if (!PROJECT_STATUSES.contains(value)) {
                        throw new Failure(advanced ? error : error + " " + IssueTableInput.JSON.getNodeFactory().textNode(value)
                                + "; valid values: " + String.join(", ", PROJECT_STATUSES));
                    }
                }
                return "EXISTS (SELECT 1 FROM project p WHERE p.workspace_id=i.workspace_id AND p.id=i.project_id "
                        + "AND p.status=ANY(" + sql.array("text", values) + "))";
            case "label_ids":
                return "EXISTS (SELECT 1 FROM issue_to_label l WHERE l.issue_id=i.id AND l.label_id=ANY("
                        + ids(values, error) + "))";
            case "relations":
                if (!RELATIONS.containsAll(values)) {
                    throw new Failure(error);
                }
                return or(values.stream().map(IssueTableFilters::relation).toList());
            case "due_dates":
                if (!BUCKETS.containsAll(values)) {
                    throw new Failure(error);
                }
                return or(values.stream().map(this::due).toList());
            default:
                throw new Failure(error);
        }
    }

    private String due(String bucket) {
        LocalDate day;
        try {
            day = LocalDate.parse(filters.path("today").asText(""));
        } catch (DateTimeParseException e) {
            throw new Failure("filters.today is required for due-date filters");
        }
        if ("this_week".equals(bucket)) {
            day = day.minusDays(day.getDayOfWeek().getValue() - 1);
        }
        return switch (bucket) {
            case "today" -> "i.due_date = " + sql.bind(day);
            case "overdue" -> "i.due_date < " + sql.bind(day);
            case "none" -> "i.due_date IS NULL";
            default -> "(i.due_date >= " + sql.bind(day) + " AND i.due_date < " + sql.bind(day.plusDays(7)) + ")";
        };
    }

    private String group(JsonNode node, boolean nested) {
        String join = switch (node.path("match").asText("")) {
            case "", "all" -> " AND ";
            case "any" -> " OR ";
            default -> throw new Failure("invalid filters.advanced.match");
        };
        var parts = new ArrayList<String>();
        for (var child : node.path("children")) {
            boolean isGroup = child.path("field").asText("").isEmpty();
            if (isGroup && nested) {
                throw new Failure("invalid filters.advanced: groups nest one level deep");
            }
            String clause = isGroup ? group(child, true) : condition(child);
            if (!clause.isEmpty()) {
                parts.add(clause);
            }
        }
        return parts.isEmpty() ? "" : "(" + String.join(join, parts) + ")";
    }

    private String condition(JsonNode node) {
        String field = node.path("field").asText();
        boolean property = field.startsWith("property:");
        if (!property && !DIMENSIONS.contains(field)) {
            throw new Failure("invalid filters.advanced.field");
        }
        if (!node.path("children").isEmpty() || !node.path("match").asText("").isEmpty()) {
            throw new Failure("invalid filters.advanced: a condition has no children");
        }
        var values = node.path("values");
        if (values.isEmpty()) {
            return "";
        }
        if (values.size() > 500) {
            throw new Failure("invalid filters.advanced: too many values");
        }
        if (++conditions > 50) {
            throw new Failure("invalid filters.advanced: too many conditions");
        }
        String clause;
        if (property) {
            var definition = IssueTableInput.JSON.createObjectNode();
            definition.set(field.substring(9), values);
            try {
                clause = new IssueListProperties(definition.toString()).predicate(sql);
                if (clause.isEmpty()) {
                    return "";
                }
            } catch (Failure e) {
                throw new Failure("invalid filters.advanced: " + e.getMessage());
            }
        } else {
            for (var value : values) {
                if (!value.isTextual() && !value.isNull()) {
                    throw new Failure("invalid filters.advanced values for " + field);
                }
            }
            var choices = unique(values);
            if (choices.isEmpty()) {
                return "";
            }
            clause = predicate(field, choices, true);
        }
        return node.path("negate").asBoolean() ? "(" + clause + ") IS NOT TRUE" : clause;
    }
}
