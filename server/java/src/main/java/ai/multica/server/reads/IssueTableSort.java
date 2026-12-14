package ai.multica.server.reads;

import ai.multica.server.reads.IssueListParameters.Failure;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.UUID;

record IssueTableSort(String expression, String type, boolean descending, boolean nullsLast, boolean activity) {
    static IssueTableSort resolve(ReadContext ctx, JsonNode input, IssueListSql sql, IssueListCatalog catalog) {
        String field = IssueListParameters.trim(input.path("field").asText(""));
        String expression;
        String type;
        boolean sparse = false;
        boolean activity = field.equals("last_activity");
        switch (field) {
            case "", "position" -> {
                expression = "i.position";
                type = "double precision";
            }
            case "title" -> {
                expression = "i.title";
                type = "text";
            }
            case "created_at", "updated_at", "last_activity" -> {
                expression = activity ? "i.last_activity_at" : "i." + field;
                type = "timestamptz";
                sparse = activity;
            }
            case "start_date", "due_date" -> {
                expression = "i." + field;
                type = "date";
                sparse = true;
            }
            case "priority" -> {
                expression = "CASE i.priority WHEN 'urgent' THEN 0 WHEN 'high' THEN 1 "
                        + "WHEN 'medium' THEN 2 WHEN 'low' THEN 3 ELSE 4 END";
                type = "integer";
            }
            case "status" -> {
                expression = "COALESCE(array_position(" + sql.array("text", catalog.statusOrder(ctx)) + ", i.status),100000)";
                type = "integer";
            }
            default -> {
                if (!field.startsWith("property:")) {
                    throw new Failure("invalid query.sort.field");
                }
                expression = catalog.property(ctx, sql, field);
                sparse = !"i.position".equals(expression);
                if (expression.startsWith("array_position(")) {
                    // Match Go's zero-based rank for select options in the serialized keyset.
                    expression = "(" + expression + " - 1)::numeric";
                }
                type = !sparse ? "double precision" : expression.contains("::numeric") ? "numeric" : "text";
            }
        }
        boolean descending = switch (IssueListParameters.trim(input.path("direction").asText("")).toLowerCase(Locale.ROOT)) {
            case "" -> activity;
            case "asc" -> false;
            case "desc" -> true;
            default -> throw new Failure("invalid query.sort.direction");
        };
        return new IssueTableSort(expression, type, descending && !"i.position".equals(expression), sparse, activity);
    }

    String order() {
        return expression + (descending ? " DESC" : " ASC") + (nullsLast ? " NULLS LAST" : "")
                + (activity ? ", i.id DESC" : ", i.created_at DESC, i.id DESC");
    }

    String after(JsonNode cursor, IssueListSql sql) {
        if (cursor == null) {
            return "TRUE";
        }
        UUID id = ReadContext.parseId(cursor.path("row_id").asText(""));
        if (id == null) {
            throw new Failure("invalid cursor");
        }
        String tie = "i.id < " + sql.bind(id);
        if (!activity) {
            try {
                var created = OffsetDateTime.parse(cursor.path("row_created_at").asText(""));
                String param = sql.bind(created);
                tie = "(i.created_at < " + param + " OR (i.created_at = " + param + " AND " + tie + "))";
            } catch (DateTimeParseException e) {
                throw new Failure("invalid cursor");
            }
        }
        String value = cursor.path("sort_value").textValue();
        if (cursor.path("sort_is_null").asBoolean()) {
            if (!nullsLast || value != null) {
                throw new Failure("invalid cursor");
            }
            return "(" + expression + " IS NULL AND " + tie + ")";
        }
        if (value == null) {
            throw new Failure("invalid cursor");
        }
        try {
            switch (type) {
                case "integer" -> Long.parseLong(value);
                case "numeric", "double precision" -> Double.parseDouble(value);
                case "timestamptz" -> OffsetDateTime.parse(value.replace(' ', 'T').replaceFirst("([+-][0-9]{2})$", "$1:00"));
                case "date" -> LocalDate.parse(value);
                default -> { }
            }
        } catch (NumberFormatException | DateTimeParseException e) {
            throw new Failure("invalid cursor");
        }
        String param = sql.bind(value) + "::" + type;
        String compare = "(" + expression + (descending ? " < " : " > ") + param + " OR (" + expression
                + " = " + param + " AND " + tie + "))";
        if ("i.position".equals(expression)) {
            return "(" + expression + " >= " + param + " AND " + compare + ")";
        }
        return nullsLast ? "(" + expression + " IS NULL OR " + compare + ")" : compare;
    }
}
