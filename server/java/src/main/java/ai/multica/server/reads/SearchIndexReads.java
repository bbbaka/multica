package ai.multica.server.reads;

import static ai.multica.server.reads.SearchIndexRows.SQL;
import static ai.multica.server.reads.SearchIndexRows.visible;

import ai.multica.server.reads.SearchIndexRows.Comment;
import ai.multica.server.reads.SearchIndexRows.Issue;
import ai.multica.server.reads.SearchIndexRows.Project;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
class SearchIndexReads {
    private static final String MANIFEST = SQL.statement("GetSearchIndexManifest");
    private static final String ALL_SIZES = SQL.statement("ListSearchIndexWorkspaceIssueSizes");
    private static final String SIZES = SQL.statement("ListSearchIndexIssueSizes");
    private static final String PRUNED = SQL.statement("SearchIndexSinceIsPruned");
    private static final String CHANGED = SQL.statement("SearchAccessChangedAfter");
    private static final String SNAPSHOT = SQL.statement("GetSearchIndexCurrentSnapshot");
    private static final String CHANGES = SQL.statement("ListSearchIndexChanges");
    static final String TOO_LARGE = "workspace is too large for a local search index";
    private static final String REBUILD = "; rebuild the local index";
    private static final long PAGE_BYTES = 4L << 20;
    private static final long UNIT_BYTES = 16L << 20;
    private final JdbcClient jdbc;
    private final SearchIndexRows rows;
    private final WorkspaceAccess access;
    private final SearchIndexLimits limits;

    SearchIndexReads(JdbcClient jdbc, SearchIndexRows rows, WorkspaceAccess access, SearchIndexLimits limits) {
        this.jdbc = jdbc;
        this.rows = rows;
        this.access = access;
        this.limits = limits;
    }

    record Manifest(String cursor, long issueCount, long commentCount, long projectCount, long textBytes) {}
    record Snapshot(List<Issue> issues, List<Comment> comments, List<Project> projects, int nextAfterNumber, boolean done) {}
    record Deleted(List<UUID> issues, List<UUID> comments, List<UUID> projects) {}
    record Changes(List<Issue> issues, List<Comment> comments, List<Project> projects, Deleted deleted,
                   String cursor, boolean hasMore) {}

    static final class Failure extends RuntimeException {
        final int status;
        Failure(int status, String message) {
            super(message);
            this.status = status;
        }
    }

    private Set<UUID> visibility(ReadContext ctx) {
        jdbc.sql("SET LOCAL statement_timeout = 15000").update();
        // WorkspaceAccess also checks after the read. Recheck inside the snapshot so a private
        // project created since the first check cannot enter a page even if it disappears again.
        UUID ws = ctx.workspaceId();
        UUID user = ctx.userId();
        if (!ctx.role().equals(access.role(ws, user)) ||
                !ctx.hiddenProjectIds().equals(access.hiddenProjects(ws, user, "guest".equals(ctx.role())))) {
            throw new Failure(410, "search index access changed" + REBUILD);
        }
        return Set.copyOf(ctx.hiddenProjectIds());
    }

    private static long estimate(long bytes, long count) {
        return bytes + bytes / 10 + count * 1024;
    }

    private record Unit(UUID id, int number, UUID project, long text, long fields, long comments, long commentBytes) {
        long size() {
            return estimate(text + fields + commentBytes, 1) + comments * 256;
        }
    }

    private static Unit size(ResultSet rs, int i) throws SQLException {
        return new Unit(rs.getObject("id", UUID.class), rs.getInt("number"), rs.getObject("project_id", UUID.class),
                rs.getLong("text_bytes"), rs.getLong("field_bytes"), rs.getLong("comment_count"), rs.getLong("comment_bytes"));
    }

    private static void checkSize(long bytes) {
        if (bytes > UNIT_BYTES) {
            throw new Failure(404, TOO_LARGE);
        }
    }

    Manifest manifest(ReadContext ctx) {
        var hidden = visibility(ctx);
        record Header(String snapshot, long projects, long bytes) {}
        var header = jdbc.sql(MANIFEST).param("workspace_id", ctx.workspaceId())
                .param("hidden_project_ids", new SqlArrayValue("uuid", hidden.toArray()))
                .query((rs, i) -> new Header(rs.getString("snapshot"), rs.getLong("project_count"),
                        rs.getLong("project_bytes"))).single();
        checkSize(estimate(header.bytes(), header.projects()));
        class Totals {
            long issues;
            long comments;
            long bytes = header.bytes();
        }
        var totals = new Totals();
        jdbc.sql(ALL_SIZES).param("workspace_id", ctx.workspaceId()).query(rs -> {
            var unit = size(rs, 0);
            if (visible(hidden, unit.project())) {
                checkSize(unit.size());
                totals.issues++;
                totals.comments += unit.comments();
                totals.bytes += unit.text() + unit.commentBytes();
            }
        });
        return new Manifest(SearchIndexCursor.start(header.snapshot()).encode(), totals.issues, totals.comments,
                header.projects(), totals.bytes);
    }

    Snapshot snapshot(ReadContext ctx, int after, int limit) {
        var hidden = visibility(ctx);
        List<Project> projects = after == 0 ? rows.projects(ctx, hidden, null) : List.of();
        long used = estimate(projects.stream().mapToLong(Project::textBytes).sum(), projects.size());
        checkSize(used);
        var ids = new ArrayList<UUID>();
        boolean done = true;
        int scanned = 0;
        // Double the size-only batch until we have one extra row or run out of space.
        // Hidden issues advance the keyset but never contribute content or bytes.
        page:
        for (int batch = 16; scanned <= limit; batch *= 2) {
            int count = Math.min(batch, limit + 1 - scanned);
            var units = jdbc.sql(SIZES).param("workspace_id", ctx.workspaceId()).param("after_number", after)
                    .param("page_limit", count).query(SearchIndexReads::size).list();
            for (var unit : units) {
                boolean show = visible(hidden, unit.project());
                long bytes = show ? unit.size() : 0;
                if (scanned == limit || (scanned > 0 && used + bytes > PAGE_BYTES)) {
                    done = false;
                    break page;
                }
                checkSize(bytes);
                if (show) {
                    ids.add(unit.id());
                }
                used += bytes;
                after = unit.number();
                scanned++;
            }
            if (units.size() < count) {
                break;
            }
        }
        return new Snapshot(rows.issues(ctx, hidden, ids, true), rows.comments(ctx, hidden, ids, true),
                projects, after, done);
    }

    private record Change(String type, UUID id, String xid, long bytes) {}
    private record Page(List<Change> entries, String cursor, boolean more) {}

    private Page page(ReadContext ctx, SearchIndexCursor cursor, int limit) {
        if (jdbc.sql(PRUNED).param("since_snapshot", cursor.s()).query(Boolean.class).single()) {
            throw new Failure(410, "search index cursor expired" + REBUILD);
        }
        if (jdbc.sql(CHANGED).param("workspace_id", ctx.workspaceId()).param("user_id", ctx.userId())
                .param("since_snapshot", cursor.s()).query(Boolean.class).single()) {
            throw new Failure(410, "search index access changed" + REBUILD);
        }
        String target = cursor.paged() ? cursor.t() : jdbc.sql(SNAPSHOT).query(String.class).single();
        var changes = jdbc.sql(CHANGES).param("workspace_id", ctx.workspaceId()).param("since_snapshot", cursor.s())
                .param("target_snapshot", target).param("after_xid", cursor.paged() ? cursor.x() : "0")
                .param("after_type", cursor.paged() ? cursor.e() : "")
                .param("after_id", cursor.paged() ? ReadContext.parseId(cursor.i()) : new UUID(0, 0))
                .param("page_limit", limit + 1).query((rs, i) -> new Change(rs.getString("entity_type"),
                        rs.getObject("entity_id", UUID.class), rs.getString("change_xid"), rs.getLong("stored_bytes"))).list();
        long used = 0;
        int count = 0;
        for (var entry : changes) {
            long bytes = estimate(entry.bytes(), 1);
            if (count == limit || (count > 0 && used + bytes > PAGE_BYTES)) {
                break;
            }
            count++;
            used += bytes;
        }
        if (used > PAGE_BYTES) {
            limits.oversized();
        }
        if (changes.size() == count) {
            return new Page(changes, SearchIndexCursor.start(target).encode(), false);
        }
        var last = changes.get(count - 1);
        String next = cursor.page(target, last.xid(), last.type(), last.id()).encode();
        return new Page(changes.subList(0, count), next, true);
    }

    Changes changes(ReadContext ctx, SearchIndexCursor cursor, int limit) {
        var hidden = visibility(ctx);
        var page = page(ctx, cursor, limit);
        if (!cursor.currentRules() && !hidden.isEmpty()) {
            throw new Failure(410, "search index access rules changed" + REBUILD);
        }
        var issueIds = new ArrayList<UUID>();
        var commentIds = new ArrayList<UUID>();
        var projectIds = new ArrayList<UUID>();
        for (var entry : page.entries()) {
            switch (entry.type()) {
                case "issue" -> issueIds.add(entry.id());
                case "comment" -> commentIds.add(entry.id());
                case "project" -> projectIds.add(entry.id());
            }
        }
        var issues = rows.issues(ctx, hidden, issueIds, false);
        var comments = rows.comments(ctx, hidden, commentIds, false);
        var projects = rows.projects(ctx, hidden, projectIds);
        // IDs no longer visible must evict the client's old copy in keyset order.
        issueIds.removeAll(new HashSet<>(issues.stream().map(item -> item.value().issue().id()).toList()));
        commentIds.removeAll(new HashSet<>(comments.stream().map(Comment::id).toList()));
        projectIds.removeAll(new HashSet<>(projects.stream().map(item -> item.value().fields().id()).toList()));
        return new Changes(issues, comments, projects, new Deleted(issueIds, commentIds, projectIds),
                page.cursor(), page.more());
    }
}
