package ai.multica.server.reads;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.IssueListParameters.Failure;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
class IssueTableView {
    private static final Set<String> ZONES = ZoneId.getAvailableZoneIds();
    private final WorkspaceAccess access;
    private final IssueViewReads views;
    private final IssuePropertyCatalog catalog;
    private final IssueTableRows rows;

    IssueTableView(WorkspaceAccess access, IssueViewReads views, IssuePropertyCatalog catalog, IssueTableRows rows) {
        this.access = access;
        this.views = views;
        this.catalog = catalog;
        this.rows = rows;
    }

    record Result(List<IssueDetailsProjection.Item> issues, @JsonInclude(JsonInclude.Include.NON_NULL) Long total,
                  String nextCursor, boolean hasMore) {}

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER)
    @GetMapping("/api/issue-views/{id}/issues")
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        UUID user = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, user, "issue-view", id, ctx -> {
            var found = views.get(ctx, TaskActor.privateViewer(request, user));
            if (!(found.getBody() instanceof IssueViewReads.View view)) {
                return found;
            }
            return IssueTableAccess.respond(() -> query(request, ctx, view));
        });
    }

    private Result query(HttpServletRequest request, ReadContext ctx, IssueViewReads.View view) {
        ZoneId zone = zone(request.getParameter("tz"));
        String raw = request.getParameter("today");
        LocalDate today = raw == null || raw.isEmpty() ? LocalDate.now(zone) : IssueTableViewDefinition.date(raw);
        if (today == null) {
            throw new Failure("today must be a YYYY-MM-DD date");
        }
        int limit = limit(request.getParameter("limit"));
        String cursor = request.getParameter("cursor");
        boolean first = cursor == null || cursor.isEmpty();
        var body = IssueTableInput.JSON.createObjectNode();
        var definition = new IssueTableViewDefinition(view, catalog, ctx);
        body.set("query", definition.toQuery(today, zone));
        body.putObject("group").put("kind", "none");
        var page = body.putObject("page").put("limit", limit);
        if (!first) {
            page.put("cursor", cursor);
        }
        var result = rows.query(new IssueTableAccess.Input(ctx, TaskActor.from(request) != null, body));
        return new Result(result.rows().stream().map(IssueTableRows.Row::issue).toList(),
                first ? result.total() : null, result.nextCursor(), result.nextCursor() != null);
    }

    private static int limit(String raw) {
        if (raw == null || raw.isEmpty()) {
            return 50;
        }
        try {
            int limit = Integer.parseInt(raw);
            if (limit >= 1 && limit <= 100) {
                return limit;
            }
        } catch (NumberFormatException ignored) {
            // Invalid numbers and out-of-range values share the same response.
        }
        throw new Failure("limit must be between 1 and 100");
    }

    private static ZoneId zone(String raw) {
        if (raw == null || raw.isEmpty()) {
            return ZoneOffset.UTC;
        }
        if (ZONES.contains(raw)) {
            return ZoneId.of(raw);
        }
        if (raw.matches("[+-][0-9]{2}:[0-9]{2}")) {
            try {
                return ZoneOffset.of(raw);
            } catch (DateTimeException ignored) {
                // Reject out-of-range offsets along with unknown names.
            }
        }
        throw new Failure("tz must be an IANA time zone name or a UTC offset such as +08:00");
    }
}
