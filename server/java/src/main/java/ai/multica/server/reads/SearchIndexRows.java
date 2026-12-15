package ai.multica.server.reads;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

@Service
class SearchIndexRows {
    static final SqlcQueries SQL = SqlcQueries.load("search_index.sql");
    private static final String PROJECTS = SQL.statement("ListSearchIndexProjects");
    private static final String PROJECTS_BY_ID = SQL.statement("ListSearchIndexProjectsByIDs");
    private static final String ISSUES = SQL.statement("ListSearchIndexIssuesByIDs");
    private static final String COMMENTS_BY_ISSUE = SQL.statement("ListSearchIndexCommentsByIssues");
    private static final String COMMENTS_BY_ID = SQL.statement("ListSearchIndexCommentsByIDs");
    private static final String COMMENT_PARENTS = """
            SELECT id, project_id FROM issue WHERE workspace_id = :workspace_id AND id = ANY(:ids::uuid[])
            """;
    private static final UUID UNRESOLVED = new UUID(-1, -1);
    private static final DateTimeFormatter PRECISE = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd'T'HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .appendLiteral('Z').toFormatter().withZone(ZoneOffset.UTC);
    private final JdbcClient jdbc;
    private final IssueDetails issueRows;
    private final IssueDetailsProjection projection;

    SearchIndexRows(JdbcClient jdbc, IssueDetails issueRows, IssueDetailsProjection projection) {
        this.jdbc = jdbc;
        this.issueRows = issueRows;
        this.projection = projection;
    }

    record Issue(@JsonUnwrapped IssueDetailsProjection.Item value, String searchUpdatedAt) {}
    record Project(@JsonUnwrapped ProjectReads.Project value, String searchUpdatedAt) {
        long textBytes() {
            return bytes(value.fields().title()) + bytes(value.fields().description());
        }

        private static long bytes(String text) {
            return text == null ? 0 : text.getBytes(StandardCharsets.UTF_8).length;
        }
    }
    record Comment(UUID id, UUID issueId, String content, String createdAt) {}

    static boolean visible(Set<UUID> hidden, UUID project) {
        return hidden.isEmpty() || (!UNRESOLVED.equals(project) && !hidden.contains(IssueDetails.project(project)));
    }

    private static String nano(Timestamp timestamp) {
        return PRECISE.format(timestamp.toInstant());
    }

    private JdbcClient.StatementSpec select(ReadContext ctx, String sql, List<UUID> ids) {
        return jdbc.sql(sql).param("workspace_id", ctx.workspaceId()).param("ids", new SqlArrayValue("uuid", ids.toArray()));
    }

    List<Project> projects(ReadContext ctx, Set<UUID> hidden, List<UUID> ids) {
        if (ids != null && ids.isEmpty()) {
            return List.of();
        }
        var query = ids == null ? jdbc.sql(PROJECTS).param("workspace_id", ctx.workspaceId())
                : select(ctx, PROJECTS_BY_ID, ids);
        var result = new ArrayList<Project>();
        query.query(rs -> {
            if (visible(hidden, rs.getObject("id", UUID.class))) {
                var row = ProjectReads.mapRow(rs, 0);
                var project = new ProjectReads.Project(row.fields(), row.fields().updatedAt(), 0, 0,
                        ProjectReads.Progress.of(0, 0, 0, 0), 0, row.extra(), row.updated().toInstant().getEpochSecond());
                result.add(new Project(project, nano(row.updated())));
            }
        });
        return result;
    }

    List<Issue> issues(ReadContext ctx, Set<UUID> hidden, List<UUID> ids, boolean sorted) {
        if (ids.isEmpty()) {
            return List.of();
        }
        var rows = new ArrayList<IssueDetails.Row>();
        var updated = new HashMap<UUID, String>();
        select(ctx, ISSUES, ids).query(rs -> {
            if (visible(hidden, rs.getObject("project_id", UUID.class))) {
                var row = issueRows.row(rs, 0);
                rows.add(row);
                updated.put(row.id(), nano(rs.getTimestamp("updated_at")));
            }
        });
        if (sorted) {
            rows.sort(Comparator.comparingInt(IssueDetails.Row::number));
        }
        return projection.items(ctx, rows, false).stream()
                .map(item -> new Issue(item, updated.get(item.issue().id()))).toList();
    }

    List<Comment> comments(ReadContext ctx, Set<UUID> hidden, List<UUID> ids, boolean byIssue) {
        if (ids.isEmpty()) {
            return List.of();
        }
        var query = byIssue ? jdbc.sql(COMMENTS_BY_ISSUE).param("workspace_id", ctx.workspaceId())
                .param("issue_ids", new SqlArrayValue("uuid", ids.toArray())) : select(ctx, COMMENTS_BY_ID, ids);
        var result = new ArrayList<Comment>();
        query.query(rs -> {
            if (byIssue || rs.getTimestamp("deleted_at") == null) {
                result.add(new Comment(rs.getObject("id", UUID.class), rs.getObject("issue_id", UUID.class),
                        rs.getString("content"), nano(rs.getTimestamp("created_at"))));
            }
        });
        // Snapshot issue IDs are already authorized. A changed comment may refer to an unchanged
        // parent, so verify all those parents in the same workspace and transaction.
        if (!byIssue && !result.isEmpty()) {
            var visible = new HashSet<UUID>();
            var parents = result.stream().map(Comment::issueId).distinct().toList();
            select(ctx, COMMENT_PARENTS, parents).query(rs -> {
                if (visible(hidden, rs.getObject("project_id", UUID.class))) {
                    visible.add(rs.getObject("id", UUID.class));
                }
            });
            result.removeIf(note -> !visible.contains(note.issueId()));
        }
        return result;
    }
}
