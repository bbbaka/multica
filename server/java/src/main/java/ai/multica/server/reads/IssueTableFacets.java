package ai.multica.server.reads;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.IssueListParameters.Failure;
import ai.multica.server.reads.IssueTableAccess.Input;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class IssueTableFacets {
    private static final Map<String, String> COLUMNS = Map.of(
            "status", "i.status",
            "priority", "i.priority",
            "assignee", "CASE WHEN i.assignee_type IS NULL OR i.assignee_id IS NULL THEN '__none__' "
                    + "ELSE i.assignee_type || ':' || i.assignee_id::text END",
            "creator", "i.creator_type || ':' || i.creator_id::text",
            "project", "COALESCE(i.project_id::text, '__none__')");
    private static final Map<String, String> FIELDS = Map.of("status", "statuses", "priority", "priorities",
            "assignee", "assignees", "creator", "creators", "project", "project_ids", "label", "label_ids");
    private final IssueTableAccess access;
    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;

    IssueTableFacets(IssueTableAccess access, JdbcClient jdbc, DatabaseReads databaseReads) {
        this.access = access;
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
    }

    private record Value(String key, long count) {}
    private record Facet(String kind, @JsonInclude(JsonInclude.Include.NON_EMPTY) String propertyId, List<Value> values) {
        boolean batchable(JsonNode filters) {
            return COLUMNS.containsKey(kind) && filters.path(FIELDS.get(kind)).isEmpty()
                    && !("assignee".equals(kind) && filters.path("include_no_assignee").asBoolean())
                    && !("project".equals(kind) && filters.path("include_no_project").asBoolean());
        }
    }
    private record Response(String queryFingerprint, long total, List<Facet> facets) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/table/facets")
    ResponseEntity<?> facets(HttpServletRequest request) {
        return access.handle(request, IssueTableInput.Facets.class, input -> {
            int count = input.body().path("facets").size();
            if (count < 1 || count > 32) {
                throw new Failure("facets must contain between 1 and 32 entries");
            }
            return IssueTableAccess.check("failed to list table facets", () ->
                    databaseReads.snapshot(Business.ISSUE_TABLE_FACETS, 8, db -> page(db, input)));
        });
    }

    private Response page(JdbcClient db, Input input) {
        var query = input.body().path("query");
        var base = IssueTableFilters.compile(input.ctx(), input.task(), query);
        var facets = new LinkedHashMap<String, Facet>();
        for (var spec : input.body().path("facets")) {
            String kind = IssueListParameters.trim(spec.path("kind").asText(""));
            String property = IssueListParameters.trim(spec.path("property_id").asText(""));
            String key = "property".equals(kind) ? "property:" + property : kind;
            if (facets.putIfAbsent(key, new Facet(kind, property, new ArrayList<>())) != null) {
                throw new Failure("duplicate table facet");
            }
        }
        var batch = new ArrayList<Facet>();
        for (var facet : facets.values()) {
            if (facet.batchable(query.path("filters"))) {
                batch.add(facet);
            } else {
                individual(db, input, query, facet);
            }
        }
        boolean include = input.body().path("include_total").asBoolean(true);
        long total = 0;
        if (!batch.isEmpty()) {
            total = grouped(db, base, batch, facets, include);
        } else if (include) {
            total = db.sql("SELECT COUNT(*) FROM issue i WHERE " + base.where()).params(base.values).query(Long.class).single();
        }
        facets.values().forEach(f -> f.values().sort(Comparator.comparing(Value::key)));
        return new Response(IssueTableInput.fingerprint(input.ctx().workspaceId(), query), total, List.copyOf(facets.values()));
    }

    private static long grouped(JdbcClient db, IssueListSql sql, List<Facet> batch, Map<String, Facet> facets, boolean includeTotal) {
        var identity = new StringBuilder("CASE ");
        var key = new StringBuilder("CASE ");
        var groups = new ArrayList<String>();
        for (var facet : batch) {
            String expression = COLUMNS.get(facet.kind());
            String condition = " WHEN GROUPING(" + expression + ")=0 THEN ";
            identity.append(condition).append(sql.bind(facet.kind())).append("::text");
            key.append(condition).append("(").append(expression).append(")::text");
            groups.add("(" + expression + ")");
        }
        if (includeTotal) {
            groups.add("()");
        }
        String query = "SELECT " + identity + " ELSE '__total__' END, " + key + " ELSE '' END, COUNT(*) "
                + "FROM issue i WHERE " + sql.where() + " GROUP BY GROUPING SETS (" + String.join(", ", groups) + ")";
        return db.sql(query).params(sql.values).query(rs -> {
            long total = 0;
            while (rs.next()) {
                String kind = rs.getString(1);
                if ("__total__".equals(kind)) {
                    total = rs.getLong(3);
                } else {
                    facets.get(kind).values().add(new Value(rs.getString(2), rs.getLong(3)));
                }
            }
            return total;
        });
    }

    private static JsonNode without(JsonNode query, Facet facet) {
        ObjectNode copy = query.deepCopy();
        var filters = copy.withObject("/filters");
        String field = FIELDS.get(facet.kind());
        if (field != null) {
            filters.remove(field);
            var remaining = IssueTableInput.strings(filters.path("negate"));
            remaining.removeIf(field::equals);
            filters.set("negate", IssueTableInput.JSON.valueToTree(remaining));
        }
        switch (facet.kind()) {
            case "assignee" -> filters.remove("include_no_assignee");
            case "project" -> filters.remove("include_no_project");
            case "property" -> filters.withObject("/properties").remove(facet.propertyId());
            case "working_agents" -> filters.remove(List.of("working_issue_ids", "working_only", "idle_only"));
        }
        return copy;
    }

    private void individual(JdbcClient db, Input input, JsonNode query, Facet facet) {
        var sql = IssueTableFilters.compile(input.ctx(), input.task(), without(query, facet));
        String statement = switch (facet.kind()) {
            case "status", "priority", "assignee", "creator", "project" ->
                    "SELECT " + COLUMNS.get(facet.kind()) + ", COUNT(*) FROM issue i WHERE " + sql.where() + " GROUP BY 1";
            case "label" -> "SELECT l.label_id::text, COUNT(DISTINCT i.id) FROM issue i JOIN issue_to_label l ON l.issue_id=i.id"
                    + " WHERE " + sql.where() + " GROUP BY 1";
            case "working_agents" -> """
                    WITH running AS MATERIALIZED (
                        SELECT q.agent_id, q.issue_id FROM agent_task_queue q
                        WHERE q.agent_id IN (%s) AND q.status='running' AND q.issue_id IS NOT NULL
                          AND q.chat_session_id IS NULL AND q.autopilot_run_id IS NULL
                    )
                    SELECT r.agent_id::text, COUNT(*) FROM running r
                    WHERE EXISTS (SELECT 1 FROM issue i WHERE i.id=r.issue_id AND %s) GROUP BY 1
                    """.formatted(IssueTableFilters.activeAgents(), sql.where());
            case "property" -> property(input.ctx(), facet.propertyId(), sql);
            default -> throw new Failure("invalid facets.kind");
        };
        facet.values().addAll(db.sql(statement).params(sql.values).query((rs, n) -> new Value(rs.getString(1), rs.getLong(2))).list());
    }

    private static IssueTableInput.Rejected unsupported(String code, String message) {
        return new IssueTableInput.Rejected(422, Map.of("error", "unsupported_group", "code", code, "message", message));
    }

    private String property(ReadContext ctx, String raw, IssueListSql sql) {
        var id = IssueListParameters.parseId("facets.property_id", raw);
        var property = IssueTableGroup.property(jdbc, ctx, id);
        if (property == null) {
            throw unsupported("property_not_found", "The faceted property no longer exists.");
        }
        if (property.archived()) {
            throw unsupported("property_archived", "The faceted property is archived.");
        }
        String key = sql.bind(id.toString()) + "::text";
        String exists = "jsonb_exists(i.properties, " + key + ")";
        String type = "jsonb_typeof(i.properties -> " + key + ")";
        return switch (property.type()) {
            case "select", "actor", "checkbox" ->
                    "SELECT COALESCE(i.properties ->> " + key + ", '__none__'), COUNT(*) FROM issue i WHERE "
                    + sql.where() + " AND (" + type + "=" + (property.type().equals("checkbox") ? "'boolean'" : "'string'")
                    + " OR NOT " + exists + ") GROUP BY 1";
            case "text", "url", "date", "number", "multi_text", "multi_url" ->
                    "SELECT CASE WHEN " + exists + " THEN '__set__' ELSE '__none__' END, COUNT(*) FROM issue i WHERE "
                    + sql.where() + " GROUP BY 1";
            case "multi_select", "multi_actor" -> """
                    SELECT COALESCE(v.value, '__none__'), COUNT(DISTINCT i.id)
                    FROM issue i JOIN LATERAL (
                        SELECT jsonb_array_elements_text(CASE WHEN %s='array' THEN i.properties->%s ELSE '[]'::jsonb END)
                        UNION ALL SELECT NULL WHERE NOT %s
                    ) v(value) ON TRUE WHERE %s GROUP BY 1
                    """.formatted(type, key, exists, sql.where());
            default -> throw unsupported("property_type_unsupported", "This property type cannot be used as a filter facet.");
        };
    }
}
