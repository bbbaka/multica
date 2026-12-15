package ai.multica.server.reads;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.IssueListParameters.Failure;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** The assignee board pages each column independently, including the unassigned column. */
@RestController
class IssueTableGrouped {
    private static final String WINDOW = """
            WITH ranked AS (
                SELECT %s, COUNT(*) OVER (PARTITION BY i.assignee_type, i.assignee_id) AS group_total,
                       ROW_NUMBER() OVER (PARTITION BY i.assignee_type, i.assignee_id ORDER BY %s) AS rn
                FROM issue i WHERE %s
            )
            SELECT * FROM ranked WHERE rn > :offset AND rn <= :offset + :limit
            ORDER BY CASE assignee_type WHEN 'member' THEN 0 WHEN 'agent' THEN 1 WHEN 'squad' THEN 2 ELSE 3 END,
                     assignee_type NULLS LAST, assignee_id NULLS LAST, rn
            """;

    private final WorkspaceAccess access;
    private final JdbcClient jdbc;
    private final IssueDetails issues;
    private final IssueDetailsProjection projection;
    private final IssueListCatalog catalog;

    IssueTableGrouped(WorkspaceAccess access, JdbcClient jdbc, IssueDetails issues, IssueDetailsProjection projection,
                      IssueListCatalog catalog) {
        this.access = access;
        this.jdbc = jdbc;
        this.issues = issues;
        this.projection = projection;
        this.catalog = catalog;
    }

    private record Ranked(IssueDetails.Row issue, long total) {}
    private record Group(String id, String assigneeType, UUID assigneeId, List<IssueDetailsProjection.Item> issues, long total) {}
    private record Response(@JsonInclude(JsonInclude.Include.NON_EMPTY) String createdByUserId, List<Group> groups) {}

    @TaskPermission
    @GetMapping("/api/issues/grouped")
    ResponseEntity<?> grouped(HttpServletRequest request) {
        var p = IssueListParameters.query(request);
        return access.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "issue-list", "", ctx -> {
            try {
                return page(ctx, p);
            } catch (Failure e) {
                return e.response();
            } catch (DataAccessException e) {
                return ResponseEntity.internalServerError().body(Map.of("error", "failed to list grouped issues"));
            }
        });
    }

    private ResponseEntity<?> page(ReadContext ctx, IssueListParameters p) {
        if (!p.get("group_by").isEmpty() && !"assignee".equals(p.get("group_by"))) {
            throw new Failure("unsupported group_by");
        }
        var sql = new IssueListSql(ctx);
        if (p.on("blocked")) {
            sql.filters.add(IssueListController.BLOCKED);
        }
        sql.any("status", "text", p.parts("statuses", "status"));
        var categories = p.parts("status_categories", "status_category");
        if (!categories.isEmpty()) {
            sql.filters.add("i.status = ANY(" + sql.array("text", catalog.expand(ctx, categories)) + ")");
        }
        sql.any("priority", "text", p.parts("priorities", "priority"));
        var types = p.parts("assignee_types");
        if (!IssueListParameters.ACTORS.containsAll(types)) {
            throw new Failure("invalid assignee_types");
        }
        sql.any("assignee_type", "text", types);
        sql.equal("assignee_id", p.id("assignee_id"));
        sql.any("assignee_id", "uuid", p.ids("assignee_ids"));
        sql.createdBy(p.id("created_by_user_id"));
        sql.equal("creator_id", p.id("creator_id"));
        sql.equal("project_id", p.id("project_id"));
        String metadata = IssueListProperties.metadata(p.get("metadata"));
        if (metadata != null) {
            sql.filters.add("i.metadata @> " + sql.bind(metadata) + "::jsonb");
        }
        new IssueListProperties(p.get("properties")).filter(sql);
        sql.involved(p.id("involves_user_id"));
        IssueListController.actorFilters(sql, p, "assignee", p.on("include_no_assignee"));
        IssueListController.actorFilters(sql, p, "creator", false);
        IssueListController.projectAndLabelFilters(sql, p);
        sql.dates(p.dates());
        String type = p.get("group_assignee_type");
        if ("none".equals(type)) {
            sql.filters.add("(i.assignee_type IS NULL AND i.assignee_id IS NULL)");
        } else if (!type.isEmpty()) {
            if (!IssueListParameters.ACTORS.contains(type)) {
                throw new Failure("invalid group_assignee_type");
            }
            sql.equal("assignee_type", type);
            sql.equal("assignee_id", IssueListParameters.parseId("group_assignee_id", p.get("group_assignee_id")));
        }
        String order = catalog.order(ctx, p, sql);
        String query = WINDOW.formatted(IssueListController.COLUMNS, order, sql.where());
        var rows = jdbc.sql(query).params(sql.values).param("offset", p.offset()).param("limit", p.limit(50, 100))
                .query((rs, n) -> new Ranked(issues.row(rs, n), rs.getLong("group_total"))).list();
        var items = projection.listItems(ctx, rows.stream().map(Ranked::issue).toList(), true);
        var groups = new LinkedHashMap<String, Group>();
        for (int i = 0; i < items.size(); i++) {
            var row = rows.get(i);
            var item = row.issue();
            String id = item.assigneeType() == null || item.assigneeId() == null ? "assignee:unassigned"
                    : "assignee:" + item.assigneeType() + ":" + item.assigneeId();
            groups.computeIfAbsent(id, key -> new Group(key, item.assigneeType(), item.assigneeId(),
                    new ArrayList<>(), row.total())).issues().add(items.get(i));
        }
        return ResponseEntity.ok(new Response(p.get("created_by_user_id"), List.copyOf(groups.values())));
    }
}
