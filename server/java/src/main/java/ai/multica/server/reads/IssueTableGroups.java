package ai.multica.server.reads;

import static ai.multica.server.reads.IssueTableInput.JSON;

import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.IssueListParameters.Failure;
import ai.multica.server.reads.IssueTableAccess.Input;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class IssueTableGroups {
    private static final String PAGE = """
            WITH %s,
            sorted AS (
                SELECT *, (%s)::text AS group_sort, (%s)::jsonb AS group_context FROM grouped
            ), ranked AS (
                SELECT *, (%s)::int AS group_order, SUM(visible_count) OVER ()::bigint AS total FROM sorted
            )
            SELECT * FROM ranked WHERE %s ORDER BY group_order, group_sort, group_value LIMIT :page_limit
            """;
    private static final String ACTOR_NAME = """
            LOWER(COALESCE(CASE split_part(group_value, ':', 1)
                WHEN 'member' THEN (SELECT u.name FROM "user" u WHERE u.id=split_part(group_value, ':', 2)::uuid)
                WHEN 'agent' THEN (SELECT a.name FROM agent a WHERE a.workspace_id=:workspace_id
                                    AND a.id=split_part(group_value, ':', 2)::uuid)
                WHEN 'squad' THEN (SELECT s.name FROM squad s WHERE s.workspace_id=:workspace_id
                                    AND s.id=split_part(group_value, ':', 2)::uuid)
            END, ''))
            """;
    private final IssueTableAccess access;
    private final JdbcClient jdbc;
    private final IssueListCatalog catalog;

    IssueTableGroups(IssueTableAccess access, JdbcClient jdbc, IssueListCatalog catalog) {
        this.access = access;
        this.jdbc = jdbc;
        this.catalog = catalog;
    }

    private record Header(String key, ObjectNode value, long count,
                          @JsonInclude(JsonInclude.Include.NON_EMPTY) List<Header> secondaryGroups) {}
    private record Response(String queryFingerprint, long total, List<Header> groups, String nextCursor) {}
    private record Row(String value, long count, String sort, int order, long total, JsonNode parent, JsonNode counts) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/table/groups")
    ResponseEntity<?> groups(HttpServletRequest request) {
        return access.handle(request, IssueTableInput.Groups.class,
                input -> access.snapshot("failed to list table groups", () -> page(input)));
    }

    private Response page(Input input) {
        var ctx = input.ctx();
        var request = input.body();
        var query = request.path("query");
        int limit = IssueTableInput.limit(request.path("page"));
        var cursor = IssueTableInput.cursor(request.path("page"));
        var sql = IssueTableFilters.compile(ctx, input.task(), query);
        String fingerprint = IssueTableInput.fingerprint(ctx.workspaceId(), query);
        var group = new IssueTableGroup(jdbc, ctx, sql, request.path("group"), false);
        String identity = IssueTableGroup.identity(request.path("group"));
        IssueTableInput.check(cursor, fingerprint, identity, null, "");
        String visible = ctx.hiddenProjectIds().isEmpty() ? "TRUE"
                : "NOT (COALESCE(p.project_id, '00000000-0000-0000-0000-000000000000'::uuid) = ANY(:hidden_project_ids::uuid[]))";
        String statement = PAGE.formatted(grouped(group), sort(group, visible), context(group, ctx, visible),
                order(group, ctx), after(cursor, sql));
        var rows = jdbc.sql(statement).params(sql.values).param("page_limit", limit + 1).query(IssueTableGroups::row).list();
        String next = null;
        if (rows.size() > limit) {
            rows = rows.subList(0, limit);
            var last = rows.getLast();
            next = IssueTableInput.encode(JSON.createObjectNode().put("v", 1).put("query", fingerprint)
                    .put("group_key", identity).put("group_order", last.order()).put("group_sort_key", last.sort())
                    .put("group_cursor_key", last.value()));
        }
        return new Response(fingerprint, rows.isEmpty() ? 0 : rows.getFirst().total(),
                rows.stream().map(row -> descriptor(group, row)).toList(), next);
    }

    private static Row row(ResultSet rs, int index) throws SQLException {
        try {
            return new Row(rs.getString("group_value"), rs.getLong("issue_count"), rs.getString("group_sort"),
                    rs.getInt("group_order"), rs.getLong("total"), JSON.readTree(rs.getString("group_context")),
                    JSON.readTree(rs.getString("secondary_counts")));
        } catch (IOException e) {
            throw new Failure(500, "failed to resolve table group");
        }
    }

    private static String after(JsonNode cursor, IssueListSql sql) {
        if (cursor == null) {
            return "TRUE";
        }
        if (!cursor.hasNonNull("group_order") || !cursor.hasNonNull("group_sort_key") || !cursor.hasNonNull("group_cursor_key")) {
            throw new Failure("invalid cursor");
        }
        return "(group_order, group_sort, group_value) > (" + sql.bind(cursor.path("group_order").asLong()) + ", "
                + sql.bind(cursor.path("group_sort_key").asText()) + ", " + sql.bind(cursor.path("group_cursor_key").asText()) + ")";
    }

    private static String grouped(IssueTableGroup group) {
        var sql = group.sql;
        String expression = group.expression();
        if (group.compound) {
            String secondary = "status".equals(group.secondary) ? "i.status" : group.categoryExpression();
            String extra = group.promoteParents() ? group.promotedParents() : "";
            String include = group.promoteParents() ? IssueTableGroup.NOT_PROMOTED : "TRUE";
            String visible = group.filtered ? "secondary_value=ANY(" + sql.array("text", group.visible) + ")" : "TRUE";
            return """
                    membership AS NOT MATERIALIZED (SELECT i.* FROM issue i WHERE %s),
                    %s cells AS (
                        SELECT %s AS group_value, %s AS secondary_value, COUNT(*) FILTER (WHERE %s) AS cell_count
                        FROM membership i GROUP BY 1,2
                    ), grouped AS (
                        SELECT group_value, SUM(cell_count)::bigint AS issue_count,
                            SUM(cell_count) FILTER (WHERE %s)::bigint AS visible_count,
                            jsonb_object_agg(secondary_value, cell_count) AS secondary_counts
                        FROM cells GROUP BY group_value HAVING SUM(cell_count) FILTER (WHERE %s)>0
                    )
                    """.formatted(sql.where(), extra, expression, secondary, include, visible, visible);
        }
        if ("property".equals(group.kind) && group.includeEmpty) {
            var expected = new ArrayList<>(propertyKeys(group));
            expected.add("unset:");
            return """
                    actual AS (
                        SELECT %s AS group_value, COUNT(*) AS issue_count FROM issue i WHERE %s GROUP BY 1
                    ), expected AS (SELECT unnest(%s) AS group_value),
                    grouped AS (
                        SELECT group_value, COALESCE(issue_count,0) AS issue_count,
                               COALESCE(issue_count,0) AS visible_count, '{}'::jsonb AS secondary_counts
                        FROM expected FULL OUTER JOIN actual USING(group_value)
                    )
                    """.formatted(expression, sql.where(), sql.array("text", expected));
        }
        return "grouped AS (SELECT " + expression + " AS group_value, COUNT(*) AS issue_count, "
                + "COUNT(*) AS visible_count, '{}'::jsonb AS secondary_counts FROM issue i WHERE " + sql.where() + " GROUP BY 1)";
    }

    private static List<String> propertyKeys(IssueTableGroup group) {
        return group.property.type().equals("checkbox") ? List.of("value:false", "value:true")
                : group.property.options().stream().map(option -> "value:" + option).toList();
    }

    private static String sort(IssueTableGroup group, String visible) {
        return switch (group.primary) {
            case "assignee" -> ACTOR_NAME;
            case "project" -> "CASE WHEN group_value='__no_project__' THEN '' ELSE LOWER(COALESCE("
                    + "(SELECT p.title FROM project p WHERE p.workspace_id=:workspace_id AND p.id=group_value::uuid),'')) END";
            case "parent" -> "CASE WHEN group_value='__no_parent__' THEN '' ELSE LOWER(COALESCE("
                    + "(SELECT p.title FROM issue p WHERE p.workspace_id=:workspace_id AND p.id=group_value::uuid AND "
                    + visible + "),'')) END";
            default -> "group_value";
        };
    }

    private String context(IssueTableGroup group, ReadContext ctx, String visible) {
        if (!"parent".equals(group.primary)) {
            return "'{}'::jsonb";
        }
        return """
                CASE WHEN group_value='__no_parent__' THEN '{}'::jsonb ELSE COALESCE((
                    SELECT jsonb_build_object('id',p.id,'number',p.number,'identifier',%s::text || '-' || p.number::text,
                                              'title',p.title,'status',p.status)
                    FROM issue p WHERE p.workspace_id=:workspace_id AND p.id=group_value::uuid AND %s
                ),'{}'::jsonb) END
                """.formatted(group.sql.bind(ctx.issuePrefix(jdbc)), visible);
    }

    private String order(IssueTableGroup group, ReadContext ctx) {
        var sql = group.sql;
        return switch (group.primary) {
            case "status" -> "COALESCE(array_position(" + sql.array("text", catalog.statusOrder(ctx)) + ",group_value),100000)";
            case "status_category" -> "COALESCE(array_position(" + sql.array("text", group.categoryValues()) + ",group_value),100000)"
                    + (group.lifecycle ? "-1" : "");
            case "assignee" -> "CASE split_part(group_value,':',1) WHEN 'member' THEN 0 WHEN 'agent' THEN 1 "
                    + "WHEN 'squad' THEN 2 ELSE 3 END";
            case "project" -> "CASE WHEN group_value='__no_project__' THEN 0 ELSE 1 END";
            case "parent" -> "CASE WHEN group_value='__no_parent__' THEN 0 ELSE 1 END";
            case "property" -> group.property.type().equals("select")
                    ? "CASE WHEN group_value LIKE 'value:%' THEN COALESCE(array_position("
                    + sql.array("text", propertyKeys(group)) + ", group_value), 100000) "
                    + "WHEN group_value LIKE 'unavailable:%' THEN 100001 ELSE 100002 END"
                    : "CASE group_value WHEN 'value:false' THEN 0 WHEN 'value:true' THEN 1 WHEN 'unavailable:' THEN 2 ELSE 3 END";
            default -> throw new Failure(500, "failed to resolve table group");
        };
    }

    private static String encode(String raw) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private static Header descriptor(IssueTableGroup group, Row row) {
        String raw = row.value();
        String key = group.primary + ":" + raw;
        var value = JSON.createObjectNode().put("kind", group.primary).putNull("actor");
        switch (group.primary) {
            case "status", "status_category" -> {
                if (raw.isEmpty() || (group.primary.equals("status_category") && !group.categoryValues().contains(raw))) {
                    throw new Failure(500, "failed to resolve table group");
                }
                value.put("kind", "status").put("status", raw);
            }
            case "assignee" -> {
                if (raw.equals("__unassigned__")) {
                    key = "assignee:unassigned";
                } else {
                    var parts = raw.split(":", 2);
                    if (parts.length != 2 || !IssueListParameters.ACTORS.contains(parts[0]) || ReadContext.parseId(parts[1]) == null) {
                        throw new Failure(500, "failed to resolve table group");
                    }
                    value.putObject("actor").put("type", parts[0]).put("id", parts[1]);
                }
            }
            case "project" -> {
                if (raw.equals("__no_project__")) {
                    key = "project:none";
                } else {
                    value.put("project_id", raw);
                }
            }
            case "parent" -> {
                if (raw.equals("__no_parent__")) {
                    key = "parent:none";
                    value.put("value_state", "unset");
                } else {
                    value.put("parent_id", raw).put("value_state", row.parent().isEmpty() ? "unavailable" : "value");
                    if (!row.parent().isEmpty()) {
                        value.set("parent", row.parent());
                    }
                }
            }
            case "property" -> {
                var parts = raw.split(":", 2);
                key = "property:" + group.property.id() + ":" + parts[0] + ":" + encode(parts[1]);
                value.put("property_id", group.property.id()).put("value_state", parts[0]);
                if ("value".equals(parts[0]) && "checkbox".equals(group.property.type())) {
                    value.put("value", Boolean.parseBoolean(parts[1]));
                } else if (!parts[1].isEmpty() || "value".equals(parts[0])) {
                    value.put("value", parts[1]);
                }
            }
        }
        var secondary = new ArrayList<Header>();
        if (group.compound) {
            String prefix = "compound:" + encode(key) + ":" + group.secondary + ":";
            for (String status : group.secondaryValues()) {
                var cell = JSON.createObjectNode().put("kind", "status").put("status", status).putNull("actor");
                secondary.add(new Header(prefix + status, cell, row.counts().path(status).asLong(), List.of()));
            }
        }
        return new Header(key, value, row.count(), secondary);
    }
}
