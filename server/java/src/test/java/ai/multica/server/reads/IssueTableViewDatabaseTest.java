package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class IssueTableViewDatabaseTest extends IssueListFixture {
    private UUID view(String type, UUID scope, String visibility, String query, String display) {
        return jdbc.queryForObject("""
                INSERT INTO issue_view (workspace_id, owner_id, name, scope_type, scope_id, visibility, query, display)
                VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb) RETURNING id
                """, UUID.class, workspace, user, UUID.randomUUID().toString(), type, scope, visibility, query, display);
    }

    private JsonNode read(UUID id, int status, String... filters) throws Exception {
        var request = get("/api/issue-views/" + id + "/issues");
        for (int i = 0; i < filters.length; i += 2) {
            request.queryParam(filters[i], filters[i + 1]);
        }
        return response(request, status);
    }

    @Test
    void projectScopeOverridesStoredProjectFiltersAndCarriesTheTableCursor() throws Exception {
        UUID first = issue(1, "Beta", "todo", project);
        UUID second = issue(2, "Alpha", "done", project);
        issue(3, "Gamma", "todo", project);
        issue(4, "Secret", "todo", hidden);
        jdbc.update("UPDATE issue SET priority='urgent' WHERE id IN (?,?)", first, second);
        var id = view("project", project, "workspace", """
                {"priorityFilters":["urgent"],"projectFilters":["%s"],"negatedFilters":["project"],
                 "advancedFilter":{"type":"group","children":[{"type":"condition","field":"project","values":["%s"]}]}}
                """.formatted(hidden, hidden), "{\"sortBy\":\"title\",\"sortDirection\":\"asc\"}");
        var page = read(id, 200, "limit", "1");
        assertThat(identifiers(page)).containsExactly("LST-2");
        assertThat(page.required("total").intValue()).isEqualTo(2);
        assertThat(page.required("has_more").asBoolean()).isTrue();
        String cursor = page.required("next_cursor").asText();
        var next = read(id, 200, "cursor", cursor, "limit", "1");
        assertThat(identifiers(next)).containsExactly("LST-1");
        assertThat(next.has("total")).isFalse();
        assertThat(next.required("next_cursor").isNull()).isTrue();
        assertThat(next.required("has_more").asBoolean()).isFalse();
        read(id, 400, "today", "02/01/2026");
        read(id, 400, "limit", "101");
        read(id, 400, "limit", "0");
        read(id, 400, "tz", "Local");
        read(id, 400, "tz", "Mars/Olympus");
        jdbc.update("UPDATE issue_view SET query='{}' WHERE id=?", id);
        read(id, 409, "cursor", cursor);
    }

    @Test
    void privateAndHiddenViewsApplyTheSameGuardAsViewDetails() throws Exception {
        UUID mine = view("workspace", null, "private", "{}", "{}");
        UUID restricted = view("project", hidden, "workspace", "{}", "{}");
        read(mine, 200);
        read(restricted, 404);
        UUID other = UUID.randomUUID();
        jdbc.update("INSERT INTO \"user\" (id,name,email) VALUES (?, 'Other', ?)", other, other + "@example.test");
        jdbc.update("INSERT INTO member (workspace_id,user_id,role) VALUES (?, ?, 'member')", workspace, other);
        token = sessions.issue(other, other + "@example.test", "Other");
        read(mine, 404);
        jdbc.update("UPDATE member SET role='guest' WHERE workspace_id=? AND user_id=?", workspace, other);
        read(mine, 403);
    }

    @Test
    void savedPropertiesAndDatePresetsResolveAtReadTime() throws Exception {
        UUID property = jdbc.queryForObject("""
                INSERT INTO issue_property (workspace_id,name,type) VALUES (?, 'Size', 'number') RETURNING id
                """, UUID.class, workspace);
        UUID item = issue(1, "Alpha", "todo", project);
        issue(2, "Beta", "todo", project);
        jdbc.update("UPDATE issue SET properties=jsonb_build_object(?::text,10),due_date='2025-12-31' WHERE id=?",
                property.toString(), item);
        UUID id = view("workspace", null, "workspace", """
                {"dateFilter":{"field":"created_at","preset":"today"},
                 "advancedFilter":{"type":"group","match":"any","children":[
                    {"type":"condition","field":"property:%s","values":[{"op":"gt","value":"5"}]}]}}
                """.formatted(property), "{}");
        assertThat(identifiers(read(id, 200, "today", "2026-01-02", "tz", "Asia/Shanghai"))).containsExactly("LST-1");
        assertThat(identifiers(read(id, 200, "today", "2026-01-02", "tz", "-08:00"))).isEmpty();
        jdbc.update("UPDATE issue_property SET archived_at=now() WHERE id=?", property);
        assertThat(identifiers(read(id, 200, "today", "2026-01-02", "tz", "+08:00"))).containsExactly("LST-1", "LST-2");
        jdbc.update("UPDATE issue_view SET query='{\"dueDateFilters\":[\"overdue\"]}' WHERE id=?", id);
        assertThat(identifiers(read(id, 200, "today", "2026-01-01"))).containsExactly("LST-1");
    }
}
