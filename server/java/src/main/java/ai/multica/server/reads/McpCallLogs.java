package ai.multica.server.reads;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.reads.IssueActivityReads.Cursor;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class McpCallLogs {
    private static final SqlcQueries SQL = SqlcQueries.load("mcp_call_log.sql");
    private static final String LOGS = SQL.statement("ListMCPCallLogsForUserInWorkspace");
    private static final String CLIENTS = SQL.statement("ListMCPCallLogClientsForUserInWorkspace");
    private static final List<String> REQUIRED = List.of("id", "user_id", "auth_type", "token_name", "token_prefix",
            "client_name", "tool_name", "action_kind", "status");
    private static final List<String> OPTIONAL = List.of("workspace_id", "user_name", "token_id", "grant_id",
            "error_message", "target_type", "target_id", "issue_id", "issue_identifier", "summary", "idempotency_key");
    private final WorkspaceAccess access;
    private final JdbcClient jdbc;

    McpCallLogs(WorkspaceAccess access, JdbcClient jdbc) {
        this.access = access;
        this.jdbc = jdbc;
    }

    @GetMapping("/api/mcp/logs")
    ResponseEntity<?> list(HttpServletRequest request) {
        return access.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "mcp-logs", "",
                ctx -> query(ctx, request));
    }

    private static String parameter(HttpServletRequest request, String key) {
        return Objects.toString(request.getParameter(key), "").strip();
    }

    private static ResponseEntity<?> error(int status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }

    private ResponseEntity<?> query(ReadContext ctx, HttpServletRequest request) {
        boolean elevated = "admin".equals(ctx.role()) || "owner".equals(ctx.role());
        String scope = parameter(request, "scope");
        if (!Set.of("", "me", "workspace").contains(scope)) {
            return error(400, "invalid scope filter (expected me or workspace)");
        }
        if (scope.equals("workspace") && !elevated) {
            return error(403, "only workspace owners and admins can view workspace-wide MCP logs");
        }
        UUID user = scope.equals("workspace") ? null : ctx.userId();
        String action = parameter(request, "action");
        if (!Set.of("", "all", "read", "write").contains(action)) {
            return error(400, "invalid action filter (expected read or write)");
        }
        String status = parameter(request, "status");
        if (!Set.of("", "all", "ok", "error", "denied", "failed").contains(status)) {
            return error(400, "invalid status filter (expected ok, error, denied, or failed)");
        }
        String comment = parameter(request, "comment_id");
        if (!comment.isEmpty() && ReadContext.parseId(comment) == null) return error(400, "invalid comment_id");
        String size = parameter(request, "limit");
        int limit;
        try {
            limit = size.isEmpty() ? 50 : (int) Math.clamp(Long.parseLong(size), 0, 100);
            if (limit == 0) return error(400, "invalid limit");
        } catch (NumberFormatException e) {
            return error(400, "invalid limit");
        }
        String raw = parameter(request, "before");
        var cursor = raw.isEmpty() ? new Cursor(null, null) : Cursor.parse(raw);
        if (cursor == null) return error(400, "invalid cursor");

        List<Row> rows;
        try {
            rows = jdbc.sql(LOGS).param("workspace_id", ctx.workspaceId()).param("user_id", user)
                    .param("action_kind", action.equals("all") ? "" : action)
                    .param("status_filter", status.equals("all") ? "" : status)
                    .param("client_filter", parameter(request, "client")).param("comment_id", comment)
                    .param("has_cursor", !raw.isEmpty()).param("before_at", cursor.createdAt())
                    .param("before_id", cursor.issueId()).param("row_limit", limit + 1)
                    .query(McpCallLogs::row).list();
        } catch (DataAccessException e) {
            return error(500, "failed to load MCP logs");
        }
        List<String> clients;
        try {
            clients = jdbc.sql(CLIENTS).param("workspace_id", ctx.workspaceId()).param("user_id", user)
                    .query(String.class).list();
        } catch (DataAccessException e) {
            // An unavailable filter list does not invalidate a page of audit records.
            clients = List.of();
        }
        boolean more = rows.size() > limit;
        String next = more ? rows.get(limit - 1).cursor() : null;
        return ResponseEntity.ok(new Page(rows.stream().limit(limit).map(Row::fields).toList(), clients, more, next, elevated));
    }

    record Page(List<Map<String, Object>> logs, List<String> clients, boolean hasMore,
                @JsonInclude(JsonInclude.Include.NON_NULL) String nextCursor, boolean canViewWorkspace) {}

    private record Row(Map<String, Object> fields, Timestamp createdAt, UUID id) {
        String cursor() {
            return Cursor.format(createdAt, id);
        }
    }

    private static Row row(ResultSet rs, int index) throws SQLException {
        var fields = new LinkedHashMap<String, Object>();
        for (String key : REQUIRED) fields.put(key, rs.getString(key));
        for (String key : OPTIONAL) {
            String value = rs.getString(key);
            if (value != null && !value.isEmpty()) fields.put(key, value);
        }
        fields.put("duration_ms", rs.getInt("duration_ms"));
        Timestamp created = rs.getTimestamp("created_at");
        fields.put("created_at", ReadContext.timestamp(created));
        return new Row(fields, created, rs.getObject("id", UUID.class));
    }
}
