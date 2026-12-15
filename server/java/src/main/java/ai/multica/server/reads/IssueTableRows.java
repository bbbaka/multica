package ai.multica.server.reads;

import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.IssueListParameters.Failure;
import ai.multica.server.reads.IssueTableAccess.Input;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.List;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class IssueTableRows {
    private static final DateTimeFormatter NANO = new DateTimeFormatterBuilder().appendPattern("uuuu-MM-dd'T'HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).appendOffsetId().toFormatter().withZone(ZoneOffset.UTC);
    private final IssueTableAccess access;
    private final JdbcClient jdbc;
    private final IssueListCatalog catalog;
    private final IssueDetails issues;
    private final IssueDetailsProjection projection;

    IssueTableRows(IssueTableAccess access, JdbcClient jdbc, IssueListCatalog catalog, IssueDetails issues,
                   IssueDetailsProjection projection) {
        this.access = access;
        this.jdbc = jdbc;
        this.catalog = catalog;
        this.issues = issues;
        this.projection = projection;
    }

    record Row(IssueDetailsProjection.Item issue, long directChildCount) {}
    record Response(String queryFingerprint, String groupKey, String parentId, long total, List<Row> rows,
                    int branchTotal, String nextCursor) {}
    private record Hit(IssueDetails.Row issue, long children, String sortKey, Instant created) {}
    private record Page(String fingerprint, String group, String parent, long total, List<Hit> hits, String cursor) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/issues/table/rows")
    ResponseEntity<?> rows(HttpServletRequest request) {
        return access.handle(request, IssueTableInput.Rows.class, this::query);
    }

    Response query(Input input) {
        Page page = access.snapshot("failed to list table rows", () -> select(input));
        // Optional enrichment happens after closing the page snapshot, as in the Go handler.
        var items = projection.listItems(input.ctx(), page.hits().stream().map(Hit::issue).toList(), true);
        var rows = new ArrayList<Row>();
        for (int i = 0; i < items.size(); i++) {
            rows.add(new Row(items.get(i), page.hits().get(i).children()));
        }
        return new Response(page.fingerprint(), page.group(), page.parent(), page.total(), rows, rows.size(), page.cursor());
    }

    private static String groupKey(JsonNode body) {
        String key = IssueListParameters.trim(body.path("group_key").asText(""));
        if ("none".equals(body.path("group").path("kind").asText(""))) {
            if (!key.isEmpty()) {
                throw new Failure("group_key must be empty when group.kind=none");
            }
            return null;
        }
        if (key.isEmpty()) {
            throw new Failure("group_key is required");
        }
        return key;
    }

    private Page select(Input input) {
        var ctx = input.ctx();
        var body = input.body();
        var query = body.path("query");
        int limit = IssueTableInput.limit(body.path("page"));
        var cursor = IssueTableInput.cursor(body.path("page"));
        String key = groupKey(body);
        boolean hierarchy = body.path("hierarchy").path("enabled").asBoolean();
        String parent = body.path("parent_id").textValue();
        if (!hierarchy && parent != null) {
            throw new Failure("parent_id requires hierarchy.enabled=true");
        }
        var sql = IssueTableFilters.compile(ctx, input.task(), query);
        String fingerprint = IssueTableInput.fingerprint(ctx.workspaceId(), query);
        String branch = IssueTableGroup.identity(body.path("group")) + ":hierarchy=" + hierarchy;
        IssueTableInput.check(cursor, fingerprint, key, parent, branch);
        var group = new IssueTableGroup(jdbc, ctx, sql, body.path("group"), true);
        var sort = IssueTableSort.resolve(ctx, query.path("sort"), sql, catalog);
        String membership = group.predicate(key);
        String cte = "WITH ";
        String source = "issue";
        String predicate = "(" + sql.where() + ") AND (" + membership + ")";
        String count = "0::bigint";
        if (hierarchy) {
            cte += "membership AS NOT MATERIALIZED (SELECT i.* FROM issue i WHERE " + predicate + "), ";
            source = "membership";
            if (parent == null) {
                predicate = "i.parent_issue_id IS NULL OR NOT EXISTS (SELECT 1 FROM membership p WHERE p.id=i.parent_issue_id)";
            } else {
                String id = sql.bind(IssueListParameters.parseId("parent_id", parent));
                predicate = "i.parent_issue_id=" + id + " AND EXISTS (SELECT 1 FROM membership p WHERE p.id=" + id + ")";
            }
            count = "(SELECT COUNT(*) FROM membership child WHERE child.parent_issue_id=i.id)";
        } else if (group.promoteParents()) {
            cte += "membership AS NOT MATERIALIZED (SELECT i.* FROM issue i WHERE " + sql.where() + "), "
                    + group.promotedParents();
            source = "membership";
            predicate = "(" + membership + ") AND " + IssueTableGroup.NOT_PROMOTED;
        }
        String statement = cte + """
                page AS MATERIALIZED (
                    SELECT i.*, (%s)::text AS table_sort_key FROM %s i
                    WHERE (%s) AND %s ORDER BY %s LIMIT :page_limit
                )
                SELECT %s, %s AS direct_child_count, i.table_sort_key FROM page i ORDER BY %s
                """.formatted(sort.expression(), source, predicate, sort.after(cursor, sql), sort.order(),
                        IssueListController.COLUMNS, count, sort.order());
        var hits = jdbc.sql(statement).params(sql.values).param("page_limit", limit + 1)
                .query((rs, n) -> new Hit(issues.row(rs, n), rs.getLong("direct_child_count"),
                        rs.getString("table_sort_key"), rs.getTimestamp("created_at").toInstant())).list();
        long total = 0;
        if (cursor == null && "none".equals(group.kind) && parent == null) {
            try {
                total = jdbc.sql("SELECT COUNT(*) FROM issue i WHERE " + sql.where()).params(sql.values).query(Long.class).single();
            } catch (DataAccessException e) {
                if (e.getMostSpecificCause() instanceof java.sql.SQLException cause && "57014".equals(cause.getSQLState())) {
                    throw e;
                }
                throw new Failure(500, "failed to count table rows");
            }
        }
        String next = null;
        if (hits.size() > limit) {
            hits = hits.subList(0, limit);
            var last = hits.getLast();
            var node = IssueTableInput.next(fingerprint, key, parent, branch);
            if (last.sortKey() == null) {
                node.put("sort_is_null", true);
            } else {
                node.put("sort_value", last.sortKey());
            }
            next = IssueTableInput.encode(node.put("row_created_at", NANO.format(last.created())).put("row_id", last.issue().id().toString()));
        }
        return new Page(fingerprint, key, parent, total, hits, next);
    }
}
