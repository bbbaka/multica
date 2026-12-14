package ai.multica.server.reads;

import static ai.multica.server.reads.IssueTableInput.strings;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.reads.IssueListParameters.Failure;
import ai.multica.server.reads.IssueTableInput.Rejected;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Resolve a group once for both the header query and row membership. */
final class IssueTableGroup {
    private static final String PROPERTY = SqlcQueries.load("issue_property.sql").statement("GetIssueProperty", "id", "workspace_id");
    private static final String ENTRIES = SqlcQueries.load("issue_status.sql").statement("ListIssueStatusEntries");
    final String kind;
    final String primary;
    final String secondary;
    final boolean lifecycle;
    final boolean compound;
    final boolean filtered;
    final boolean includeEmpty;
    final List<String> visible = new ArrayList<>();
    final List<String> statuses = new ArrayList<>(IssueStatusReads.CATEGORIES);
    final Map<String, String> categories = new LinkedHashMap<>();
    final Property property;
    final IssueListSql sql;

    record Property(String id, String type, List<String> options, boolean archived) {}

    static Property property(JdbcClient jdbc, ReadContext ctx, UUID id) {
        return jdbc.sql(PROPERTY).param("id", id).param("workspace_id", ctx.workspaceId())
                .query((rs, n) -> new Property(id.toString(), rs.getString("type"),
                        IssueListCatalog.options(rs.getString("config")), rs.getTimestamp("archived_at") != null))
                .optional().orElse(null);
    }

    static String identity(JsonNode group) {
        String kind = group.path("kind").asText("");
        String key = "group:" + kind;
        String secondary = group.path("secondary").asText("");
        if ("property".equals(kind)) {
            key += ":" + group.path("property_id").asText("") + ":empty=" + group.path("include_empty").asBoolean();
        }
        if ("compound".equals(kind)) {
            key += ":" + group.path("primary").asText("") + ":" + secondary;
            if (group.hasNonNull("secondary_values")) {
                key += ":visible=" + String.join(",", strings(group.get("secondary_values")));
            }
        }
        if ("status_category".equals(kind) || ("compound".equals(kind) && "status_category".equals(secondary))) {
            String format = group.path("category_format").asText("");
            key += ":category_format=" + (format.isEmpty() ? "legacy" : format);
        }
        return key;
    }

    IssueTableGroup(JdbcClient jdbc, ReadContext ctx, IssueListSql sql, JsonNode group, boolean allowNone) {
        this.sql = sql;
        kind = group.path("kind").asText("");
        compound = "compound".equals(kind);
        primary = compound ? group.path("primary").asText("") : kind;
        secondary = compound ? group.path("secondary").asText("") : "";
        includeEmpty = group.path("include_empty").asBoolean();
        String format = group.path("category_format").asText("");
        lifecycle = "lifecycle".equals(format);
        filtered = group.hasNonNull("secondary_values");
        boolean category = "status_category".equals(kind) || "status_category".equals(secondary);
        if (!format.isEmpty() && (!lifecycle || !category)) {
            throw new Failure("category_format=lifecycle requires status_category grouping");
        }
        if (filtered && !compound) {
            throw new Failure("group.secondary_values requires group.kind=compound");
        }
        if (category || compound) {
            for (String key : IssueStatusReads.CATEGORIES) {
                categories.put(key, lifecycle ? IssueListCatalog.phase(key) : key);
            }
            var custom = jdbc.sql(ENTRIES).param("workspace_id", ctx.workspaceId()).param("include_archived", true)
                    .query((rs, n) -> IssueStatusReads.mapStatus(rs)).list().stream()
                    .filter(s -> !s.isSystem()).sorted(java.util.Comparator.comparing(IssueStatusReads.Status::key)).toList();
            for (var status : custom) {
                statuses.add(status.key());
                categories.put(status.key(), lifecycle ? IssueListCatalog.phase(status.category()) : status.category());
            }
        }
        Property definition = null;
        switch (kind) {
            case "none" -> {
                if (!allowNone) {
                    throw new Failure("group.kind=none is not valid for group headers");
                }
            }
            case "status", "status_category", "assignee", "project", "parent" -> {}
            case "compound" -> {
                if (!List.of("status", "status_category").contains(secondary)) {
                    throw unsupported("secondary_group_unsupported", "Only status is supported as a secondary group.");
                }
                if (!List.of("assignee", "project", "parent").contains(primary)) {
                    throw unsupported("primary_group_unsupported", "This primary group is not supported.");
                }
                var seen = new HashSet<String>();
                for (String value : strings(group.path("secondary_values"))) {
                    if (!seen.add(value)) {
                        throw new Failure("duplicate group.secondary_values");
                    }
                    String normalized = lifecycle ? IssueListCatalog.phase(value) : value;
                    if (!secondaryValues().contains(normalized)) {
                        throw new Failure("invalid group.secondary_values");
                    }
                    if (!visible.contains(normalized)) {
                        visible.add(normalized);
                    }
                }
            }
            case "property" -> {
                UUID id = IssueListParameters.parseId("group.property_id", group.path("property_id").asText(""));
                definition = property(jdbc, ctx, id);
                if (definition == null) {
                    throw unsupported("property_not_found", "The grouped property no longer exists.");
                }
                if (definition.archived()) {
                    throw unsupported("property_archived", "The grouped property is archived.");
                }
                if (!List.of("select", "checkbox").contains(definition.type())) {
                    throw unsupported("property_type_unsupported", "This property type cannot be used for grouping.");
                }
            }
            default -> throw unsupported("group_kind_unsupported", "This group type is not supported.");
        }
        property = definition;
    }

    private static Rejected unsupported(String code, String message) {
        return new Rejected(422, Map.of("error", "unsupported_group", "code", code, "message", message));
    }

    List<String> categoryValues() {
        return lifecycle ? IssueListCatalog.PHASES : IssueStatusReads.CATEGORIES;
    }

    List<String> secondaryValues() {
        return "status_category".equals(secondary) ? categoryValues() : statuses;
    }

    private List<String> keys(List<String> values) {
        return categories.entrySet().stream().filter(entry -> values.contains(entry.getValue())).map(Map.Entry::getKey).toList();
    }

    String categoryExpression() {
        var expr = new StringBuilder("CASE i.status");
        categories.forEach((key, value) -> expr.append(" WHEN ").append(sql.bind(key)).append("::text THEN ")
                .append(sql.bind(value)).append("::text"));
        return expr + " ELSE i.status END";
    }

    String expression() {
        return switch (primary) {
            case "status" -> "i.status";
            case "status_category" -> categoryExpression();
            case "assignee" -> "CASE WHEN i.assignee_type IS NULL OR i.assignee_id IS NULL THEN '__unassigned__' "
                    + "ELSE i.assignee_type || ':' || i.assignee_id::text END";
            case "project" -> "COALESCE(i.project_id::text, '__no_project__')";
            case "parent" -> "COALESCE(i.parent_issue_id::text, '__no_parent__')";
            case "property" -> {
                String key = sql.bind(property.id()) + "::text";
                String text = "(i.properties ->> " + key + ")";
                String type = "jsonb_typeof(i.properties -> " + key + ")";
                String present = "select".equals(property.type())
                        ? "WHEN " + type + "='string' AND " + text + "=ANY(" + sql.array("text", property.options())
                        + ") THEN 'value:' || " + text + " WHEN " + type + "='string' THEN 'unavailable:' || " + text
                        : "WHEN " + type + "='boolean' THEN 'value:' || " + text;
                yield "CASE WHEN NOT jsonb_exists(i.properties, " + key + ") THEN 'unset:' " + present + " ELSE 'unavailable:' END";
            }
            default -> throw new IllegalStateException("Missing group expression");
        };
    }

    boolean promoteParents() {
        return compound && "parent".equals(primary) && filtered;
    }

    String promotedParents() {
        var expanded = "status_category".equals(secondary) ? keys(visible) : visible;
        return "promoted_parents AS (SELECT DISTINCT child.parent_issue_id AS id FROM membership child"
                + " WHERE child.parent_issue_id IS NOT NULL AND child.status=ANY(" + sql.array("text", expanded) + ")), ";
    }

    static final String NOT_PROMOTED = "NOT (i.parent_issue_id IS NULL AND EXISTS (SELECT 1 FROM promoted_parents p WHERE p.id=i.id))";

    String predicate(String key) {
        if (compound) {
            String prefix = "compound:";
            String axis = ":" + secondary + ":";
            int cut = key.indexOf(axis, prefix.length());
            if (!key.startsWith(prefix) || cut < 0) {
                throw new Failure("invalid group_key");
            }
            String value = key.substring(cut + axis.length());
            if (lifecycle) {
                value = IssueListCatalog.phase(value);
            }
            if (!secondaryValues().contains(value)) {
                throw new Failure("invalid group_key");
            }
            String decoded = new String(IssueTableInput.decode(key.substring(prefix.length(), cut), "invalid group_key"), UTF_8);
            String status = "status_category".equals(secondary) ? categoryPredicate(value) : "i.status=" + sql.bind(value);
            return "(" + primaryPredicate(decoded) + ") AND " + status;
        }
        return primaryPredicate(key);
    }

    private String categoryPredicate(String value) {
        String normalized = lifecycle ? IssueListCatalog.phase(value) : value;
        if (!categoryValues().contains(normalized)) {
            throw new Failure("invalid group_key");
        }
        return "i.status = ANY(" + sql.array("text", keys(List.of(normalized))) + ")";
    }

    private String primaryPredicate(String key) {
        if ("none".equals(primary)) {
            return "TRUE";
        }
        String prefix = primary + ":";
        if (!key.startsWith(prefix)) {
            throw new Failure("invalid group_key");
        }
        String raw = key.substring(prefix.length());
        return switch (primary) {
            case "status" -> {
                if (raw.isEmpty() || raw.getBytes(UTF_8).length > 64) {
                    throw new Failure("invalid group_key");
                }
                yield "i.status = " + sql.bind(raw);
            }
            case "status_category" -> categoryPredicate(raw);
            case "assignee" -> {
                if ("unassigned".equals(raw)) {
                    yield "i.assignee_type IS NULL AND i.assignee_id IS NULL";
                }
                int split = raw.indexOf(':');
                if (split < 0 || !IssueListParameters.ACTORS.contains(raw.substring(0, split))) {
                    throw new Failure("invalid group_key");
                }
                UUID id = IssueListParameters.parseId("group_key", raw.substring(split + 1));
                yield "i.assignee_type=" + sql.bind(raw.substring(0, split)) + " AND i.assignee_id=" + sql.bind(id);
            }
            case "project", "parent" -> {
                String column = primary.equals("project") ? "i.project_id" : "i.parent_issue_id";
                yield raw.equals("none") ? column + " IS NULL" : column + "=" + sql.bind(IssueListParameters.parseId("group_key", raw));
            }
            case "property" -> propertyPredicate(raw);
            default -> throw new Failure("invalid group_key");
        };
    }

    private String propertyPredicate(String raw) {
        String[] parts = raw.split(":", -1);
        if (parts.length != 3 || !parts[0].equals(property.id())) {
            throw new Failure("invalid group_key");
        }
        String value = new String(IssueTableInput.decode(parts[2], "invalid group_key"), UTF_8);
        boolean select = property.type().equals("select");
        String key = sql.bind(property.id()) + "::text";
        String type = "jsonb_typeof(i.properties -> " + key + ")";
        String expected = select ? "'string'" : "'boolean'";
        String exists = "jsonb_exists(i.properties, " + key + ")";
        switch (parts[1]) {
            case "unset" -> {
                if (!value.isEmpty()) {
                    throw new Failure("invalid group_key");
                }
                return "NOT " + exists;
            }
            case "value" -> {
                if (!(select ? property.options() : List.of("true", "false")).contains(value)) {
                    throw new Failure("invalid group_key");
                }
            }
            case "unavailable" -> {
                if (!select || value.isEmpty()) {
                    return exists + " AND " + type + "<>" + expected;
                }
            }
            default -> throw new Failure("invalid group_key");
        }
        return type + "=" + expected + " AND (i.properties ->> " + key + ")=" + sql.bind(value);
    }
}
