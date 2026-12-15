package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class IssueTableGroupsDatabaseTest extends IssueTableFixture {
    @Test
    void categoryGroupsIncludeArchivedKeysAndShareCellMembershipWithRows() throws Exception {
        jdbc.update("""
                INSERT INTO issue_status (workspace_id, key, name, category, color, archived_at)
                VALUES (?, 'waiting', 'Waiting', 'started', '#123456', now())
                """, workspace);
        issue(1, "Alpha", "todo", project);
        issue(2, "Beta", "waiting", project);
        issue(3, "Gamma", "blocked", project);
        issue(4, "Hidden", "waiting", hidden);
        var request = rowsRequest();
        var group = request.withObject("/group").put("kind", "status_category").put("category_format", "lifecycle");
        var result = table("groups", request, 200);
        assertThat(result.required("total").intValue()).isEqualTo(3);
        assertThat(result.required("groups").findValuesAsText("key")).containsExactly("status_category:unstarted", "status_category:started");
        assertThat(result.requiredAt("/groups/1/count").intValue()).isEqualTo(2);
        assertThat(result.requiredAt("/groups/1/value/actor").isNull()).isTrue();
        request.put("group_key", "status_category:in_review");
        assertThat(table("rows", request, 200).required("rows").findValuesAsText("identifier")).containsExactly("LST-2", "LST-3");
        request.remove("group_key");
        group.remove("category_format");
        request.withObject("/page").put("limit", 1);
        var first = table("groups", request, 200);
        assertThat(first.requiredAt("/groups/0/key").asText()).isEqualTo("status_category:todo");
        request.withObject("/page").put("cursor", first.required("next_cursor").asText());
        assertThat(table("groups", request, 200).requiredAt("/groups/0/key").asText()).isEqualTo("status_category:in_progress");
        group.put("kind", "status");
        table("groups", request, 409);
    }

    @Test
    void blankCheckboxOptionsAndCompoundProjectCellsCanBeDrilledInto() throws Exception {
        UUID key = jdbc.queryForObject("""
                INSERT INTO issue_property (workspace_id,name,type) VALUES (?, 'Approved', 'checkbox') RETURNING id
                """, UUID.class, workspace);
        UUID first = issue(1, "Alpha", "todo", project);
        issue(2, "Beta", "done", project);
        jdbc.update("UPDATE issue SET properties = jsonb_build_object(?::text, true) WHERE id=?", key.toString(), first);
        var request = rowsRequest();
        request.withObject("/group").put("kind", "property").put("property_id", key.toString()).put("include_empty", true);
        var groups = table("groups", request, 200).required("groups");
        assertThat(groups.size()).isEqualTo(3);
        assertThat(groups.requiredAt("/0/count").intValue()).isZero();
        assertThat(groups.requiredAt("/0/value/value").booleanValue()).isFalse();
        assertThat(groups.requiredAt("/1/value/value").booleanValue()).isTrue();
        request.put("group_key", groups.requiredAt("/1/key").asText());
        assertThat(table("rows", request, 200).requiredAt("/rows/0/issue/id").asText()).isEqualTo(first.toString());

        request = rowsRequest();
        request.withObject("/group").put("kind", "compound").put("primary", "project").put("secondary", "status")
                .putArray("secondary_values").add("todo");
        var result = table("groups", request, 200);
        assertThat(result.required("total").intValue()).isOne();
        assertThat(result.requiredAt("/groups/0/count").intValue()).isEqualTo(2);
        var cell = result.requiredAt("/groups/0/secondary_groups/1");
        assertThat(cell.requiredAt("/value/status").asText()).isEqualTo("todo");
        request.put("group_key", cell.required("key").asText());
        assertThat(table("rows", request, 200).requiredAt("/rows/0/issue/id").asText()).isEqualTo(first.toString());
    }

    @Test
    void hiddenParentNamesAndTitlesStayPrivate() throws Exception {
        UUID secret = issue(1, "Secret parent", "todo", hidden);
        UUID child = issue(2, "Child", "todo", project);
        jdbc.update("UPDATE issue SET parent_issue_id=? WHERE id=?", secret, child);
        var request = rowsRequest();
        request.withObject("/group").put("kind", "parent");
        var group = table("groups", request, 200).requiredAt("/groups/0");
        assertThat(group.requiredAt("/value/value_state").asText()).isEqualTo("unavailable");
        assertThat(group.toString()).doesNotContain("Secret parent");
        jdbc.update("INSERT INTO project_member (workspace_id,project_id,user_id) VALUES (?,?,?)", workspace, hidden, user);
        var visible = table("groups", request, 200);
        assertThat(visible.requiredAt("/groups/1/value/parent/identifier").asText()).isEqualTo("LST-1");
        assertThat(visible.requiredAt("/groups/1/value/parent/title").asText()).isEqualTo("Secret parent");
    }
}
