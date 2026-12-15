package ai.multica.server.reads;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.support.SqlArrayValue;

/** SQL fragments are fixed by the server. All filter and sort operands are bound separately. */
final class IssueListSql {
    static final String INVOLVED = """
            ((i.assignee_type = 'agent' AND i.assignee_id IN (
                SELECT a.id FROM agent a WHERE a.workspace_id = :workspace_id AND a.owner_id = :involves_user_id))
              OR (i.assignee_type = 'squad' AND i.assignee_id IN (
                SELECT s.id FROM squad s JOIN agent a ON a.id = s.leader_id
                WHERE s.workspace_id = :workspace_id AND a.workspace_id = :workspace_id
                  AND a.owner_id = :involves_user_id)))
            """;
    final List<String> filters = new ArrayList<>();
    final Map<String, Object> values = new HashMap<>();

    IssueListSql(ReadContext ctx) {
        filters.add("i.workspace_id = :workspace_id");
        values.put("workspace_id", ctx.workspaceId());
        if (!ctx.hiddenProjectIds().isEmpty()) {
            filters.add("NOT (COALESCE(i.project_id, '00000000-0000-0000-0000-000000000000'::uuid)"
                    + " = ANY(:hidden_project_ids::uuid[]))");
            values.put("hidden_project_ids", new SqlArrayValue("uuid", ctx.hiddenProjectIds().toArray()));
        }
    }

    String bind(Object value) {
        String name = "p" + values.size();
        values.put(name, value);
        return ":" + name;
    }

    String array(String type, List<?> values) {
        return bind(new SqlArrayValue(type, values.toArray())) + "::" + type + "[]";
    }

    void equal(String column, Object value) {
        if (value != null) {
            filters.add("i." + column + " = " + bind(value));
        }
    }

    void any(String column, String type, List<?> values) {
        if (!values.isEmpty()) {
            filters.add("i." + column + " = ANY(" + array(type, values) + ")");
        }
    }

    void alternatives(List<String> expressions) {
        if (!expressions.isEmpty()) {
            filters.add("(" + String.join(" OR ", expressions) + ")");
        }
    }

    void createdBy(UUID author) {
        if (author != null) {
            filters.add("((i.creator_type='member' AND i.creator_id=:author) OR i.requester_user_id=:author)");
            values.put("author", author);
        }
    }

    void dates(IssueListParameters.Dates dates) {
        if (dates != null) {
            filters.add("i." + dates.column() + " >= " + bind(dates.start()));
            filters.add("i." + dates.column() + " < " + bind(dates.end()));
        }
    }

    void involved(UUID involved) {
        if (involved != null) {
            filters.add(INVOLVED);
            values.put("involves_user_id", involved);
        }
    }

    String where() {
        return String.join(" AND ", filters);
    }
}
