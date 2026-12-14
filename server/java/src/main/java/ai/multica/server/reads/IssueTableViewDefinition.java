package ai.multica.server.reads;

import static ai.multica.server.reads.IssueTableInput.JSON;

import ai.multica.server.reads.IssueListParameters.Failure;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.dao.DataAccessException;

/** Saved definitions use client names and can contain stale fields. Only retained values reach the table compiler. */
final class IssueTableViewDefinition {
    private static final String PROPERTY = "property:";
    private static final Map<String, String> FIELDS = Map.of(
            "status", "statuses", "priority", "priorities", "assignee", "assignees", "creator", "creators",
            "project", "project_ids", "projectStatus", "project_statuses", "label", "label_ids",
            "relation", "relations", "dueDate", "due_dates");
    private static final Set<String> SORTS = Set.of("position", "status", "priority", "title", "created_at",
            "updated_at", "last_activity", "start_date", "due_date");
    private static final Set<String> OPERATORS = Set.of("contains", "gt", "gte", "lt", "lte", "before", "after");
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ssXXX");
    private final IssueViewReads.View view;
    private final IssuePropertyCatalog catalog;
    private final ReadContext ctx;
    private final String fixed;
    private Set<UUID> active;

    IssueTableViewDefinition(IssueViewReads.View view, IssuePropertyCatalog catalog, ReadContext ctx) {
        this.view = view;
        this.catalog = catalog;
        this.ctx = ctx;
        fixed = switch (view.scopeType()) {
            case "project" -> "project";
            case "my" -> "relation";
            default -> "";
        };
    }

    ObjectNode toQuery(LocalDate today, ZoneId zone) {
        var query = JSON.createObjectNode();
        scope(query.putObject("scope"));
        JsonNode source = decode(view.query());
        JsonNode display = decode(view.display());
        var filters = query.putObject("filters");
        simpleFilters(source, filters);
        ObjectNode advanced = advanced(source.path("advancedFilter"), 0);
        if (advanced != null && advanced.has("children")) {
            filters.set("advanced", advanced);
        }
        if (filters.has("due_dates") || filters.path("advanced").findValuesAsText("field").contains("due_dates")) {
            filters.put("today", today.toString());
        }
        dateFilter(filters, source.path("dateFilter"), today, zone);
        var properties = JSON.createObjectNode();
        source.path("propertyFilters").fields().forEachRemaining(entry -> {
            if (active(entry.getKey())) {
                var values = propertyValues(entry.getValue(), false);
                if (!values.isEmpty()) {
                    properties.set(entry.getKey(), values);
                }
            }
        });
        if (!properties.isEmpty()) {
            filters.set("properties", properties);
        }
        var sub = display.path("showSubIssues");
        filters.put("include_sub_issues", !sub.isNull() && (!sub.isBoolean() || sub.booleanValue()));
        String sort = display.path("sortBy").asText("");
        boolean valid = SORTS.contains(sort) || (sort.startsWith(PROPERTY) && active(sort.substring(PROPERTY.length())));
        query.putObject("sort").put("field", valid ? sort : "position")
                .put("direction", "desc".equals(display.path("sortDirection").textValue()) ? "desc" : "asc");
        return query;
    }

    private static JsonNode decode(String raw) {
        try {
            return JSON.readTree(raw);
        } catch (JsonProcessingException e) {
            return JSON.createObjectNode();
        }
    }

    private void scope(ObjectNode scope) {
        String variant = view.scopeVariant();
        scope.put("kind", view.scopeType());
        if ("my".equals(view.scopeType())) {
            String relation = variant == null ? "any" : variant;
            if (!Set.of("assigned", "created", "involved", "any").contains(relation)) {
                throw new Failure("this view's scope cannot be listed");
            }
            scope.put("relation", relation);
            return;
        }
        if ("project".equals(view.scopeType()) && view.scopeId() != null) {
            scope.put("project_id", view.scopeId().toString());
        } else if (!"workspace".equals(view.scopeType())) {
            throw new Failure("this view's scope cannot be listed");
        }
        if ("members".equals(variant)) {
            scope.putArray("assignee_types").add("member");
        } else if ("agents".equals(variant)) {
            scope.putArray("assignee_types").add("agent").add("squad");
        }
    }

    private boolean active(String raw) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) {
            return false;
        }
        if (active == null) {
            try {
                active = catalog.list(ctx, false, false).stream()
                        .map(IssuePropertyDefinition::id).collect(Collectors.toSet());
            } catch (DataAccessException e) {
                throw new Failure(500, "failed to resolve view properties");
            }
        }
        return active.contains(id);
    }

    private void simpleFilters(JsonNode source, ObjectNode filters) {
        var negated = source.path("negatedFilters").isArray()
                ? IssueTableInput.strings(source.path("negatedFilters")) : Set.<String>of();
        var negate = JSON.createArrayNode();
        var dueDates = new HashSet<String>();
        FIELDS.forEach((field, name) -> {
            if (fixed.equals(field)) {
                return;
            }
            JsonNode members = source.path(field + "Filters");
            var values = JSON.createArrayNode();
            if (members.isArray()) {
                for (JsonNode member : members) {
                    if (field.equals("assignee") || field.equals("creator")) {
                        if (member.path("id").isTextual() || member.path("id").isNull()) {
                            var actor = member.path("type");
                            values.addObject().put("type", actor.isTextual() ? actor.textValue() : "")
                                    .put("id", member.path("id").asText(""));
                        }
                    } else if (member.isTextual() || member.isNull()) {
                        String text = member.asText("");
                        if (valid(field, text, false) && (!field.equals("dueDate") || dueDates.add(text))) {
                            values.add(text);
                        }
                    }
                }
            }
            if (!values.isEmpty()) {
                filters.set(name, values);
            }
            boolean emptyAssignee = field.equals("assignee") && source.path("includeNoAssignee").booleanValue();
            boolean emptyProject = field.equals("project") && source.path("includeNoProject").booleanValue();
            if (emptyAssignee) {
                filters.put("include_no_assignee", true);
            }
            if (emptyProject) {
                filters.put("include_no_project", true);
            }
            if (negated.contains(field) && (!values.isEmpty() || emptyAssignee || emptyProject)) {
                negate.add(name);
            }
        });
        if (!negate.isEmpty()) {
            filters.set("negate", negate);
        }
        if (source.path("agentRunningFilter").booleanValue()) {
            filters.put("working_only", true);
        } else if (source.path("agentIdleFilter").booleanValue()) {
            filters.put("idle_only", true);
        }
    }

    private static boolean valid(String field, String value, boolean advanced) {
        return switch (field) {
            case "priority" -> IssueTableFilters.PRIORITIES.contains(value);
            case "projectStatus" -> IssueTableFilters.PROJECT_STATUSES.contains(value);
            case "relation" -> IssueTableFilters.RELATIONS.contains(value);
            case "dueDate" -> IssueTableFilters.BUCKETS.contains(value);
            case "assignee", "creator" -> {
                var parts = value.split(":", 3);
                yield (field.equals("assignee") && value.equals("none"))
                        || (parts.length >= 2 && !parts[1].isEmpty() && IssueListParameters.ACTORS.contains(parts[0]));
            }
            case "project", "label" -> !advanced || !value.isEmpty();
            default -> !value.isEmpty();
        };
    }

    private ObjectNode advanced(JsonNode item, int depth) {
        if ("group".equals(item.path("type").textValue()) && depth <= 1 && item.path("children").isArray()) {
            var result = JSON.createObjectNode().put("match", "any".equals(item.path("match").textValue()) ? "any" : "all");
            var children = result.putArray("children");
            for (JsonNode child : item.path("children")) {
                var node = advanced(child, depth + 1);
                if (node != null) {
                    children.add(node);
                }
            }
            return children.isEmpty() ? null : result;
        }
        if (!"condition".equals(item.path("type").textValue()) || !item.path("values").isArray()) {
            return null;
        }
        String field = item.path("field").asText("");
        if (fixed.equals(field)) {
            return null;
        }
        String target;
        ArrayNode values;
        if (field.startsWith(PROPERTY) && active(field.substring(PROPERTY.length()))) {
            target = field;
            values = propertyValues(item.path("values"), true);
        } else {
            target = FIELDS.get(field);
            if (target == null) {
                return null;
            }
            values = JSON.createArrayNode();
            var seen = new HashSet<String>();
            for (var value : item.path("values")) {
                if (value.isTextual() && seen.add(value.textValue()) && valid(field, value.textValue(), true)) {
                    values.add(value);
                }
            }
        }
        if (values.isEmpty()) {
            return null;
        }
        var condition = JSON.createObjectNode().put("field", target);
        if (item.path("negated").booleanValue()) {
            condition.put("negate", true);
        }
        condition.set("values", values);
        return condition;
    }

    private static ArrayNode propertyValues(JsonNode source, boolean advanced) {
        var values = JSON.createArrayNode();
        if (!source.isArray()) {
            return values;
        }
        var seen = new HashSet<JsonNode>();
        for (var value : source) {
            JsonNode node;
            if (value.isTextual() || value.isNull()) {
                if (advanced && value.asText("").isEmpty()) {
                    continue;
                }
                node = JSON.getNodeFactory().textNode(value.asText(""));
            } else if (OPERATORS.contains(value.path("op").asText(""))
                    && (value.path("value").isTextual() || value.path("value").isNull())) {
                node = JSON.createObjectNode().put("op", value.path("op").asText()).put("value", value.path("value").asText(""));
            } else {
                continue;
            }
            if (!advanced || seen.add(node)) {
                values.add(node);
            }
        }
        return values;
    }

    static LocalDate date(String raw) {
        if (raw == null || raw.length() != 10) {
            return null;
        }
        try {
            return LocalDate.parse(raw);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static void dateFilter(ObjectNode filters, JsonNode source, LocalDate today, ZoneId zone) {
        String field = source.path("field").asText("");
        if (!field.equals("created_at") && !field.equals("updated_at")) {
            return;
        }
        LocalDate from;
        LocalDate to;
        if (source.has("preset")) {
            int days = switch (source.path("preset").asText("")) {
                case "today" -> 1;
                case "last_3_days" -> 3;
                case "last_7_days" -> 7;
                default -> 0;
            };
            if (days == 0) {
                return;
            }
            from = today.minusDays(days - 1);
            to = today;
        } else {
            LocalDate first = date(source.path("from").textValue());
            LocalDate last = date(source.path("to").textValue());
            if (first == null || last == null) {
                return;
            }
            from = first.isBefore(last) ? first : last;
            to = first.isBefore(last) ? last : first;
        }
        filters.putObject("date").put("field", field)
                .put("start", TIMESTAMP.format(from.atStartOfDay(zone)))
                .put("end", TIMESTAMP.format(to.plusDays(1).atStartOfDay(zone)));
    }
}
