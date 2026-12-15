package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class IssueTableRowsDatabaseTest extends IssueTableFixture {
    @Test
    void cursorsBindTheWorkspaceCanonicalFiltersAndHierarchy() throws Exception {
        UUID one = issue(1, "Alpha", "todo", project);
        issue(2, "Beta", "todo", project);
        issue(3, "Gamma", "todo", hidden);
        var request = rowsRequest();
        request.withObject("/query/filters").putArray("statuses").add("todo").add("backlog").add("todo");
        request.withObject("/page").put("limit", 1);
        String canonical = """
                {"workspace_id":"%s","query":{"scope":{"kind":"workspace"},"filters":{"statuses":["backlog","todo"]},"sort":{"field":"","direction":""}}}
                """.formatted(workspace).strip();
        String fingerprint = "sha256:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(canonical.getBytes(StandardCharsets.UTF_8)));
        var page = table("rows", request, 200);
        assertThat(page.required("query_fingerprint").asText()).isEqualTo(fingerprint);
        assertThat(page.required("total").intValue()).isEqualTo(2);
        assertThat(page.required("branch_total").intValue()).isOne();
        assertThat(page.requiredAt("/rows/0/issue/id").asText()).isEqualTo(one.toString());
        String cursor = page.required("next_cursor").asText();
        var decoded = json.readTree(Base64.getUrlDecoder().decode(cursor));
        assertThat(decoded.required("branch_identity").asText()).isEqualTo("group:none:hierarchy=false");
        assertThat(decoded.required("row_created_at").asText()).isEqualTo("2026-01-02T00:00:00Z");
        request.withObject("/page").put("cursor", cursor);
        request.withObject("/query/filters").putArray("statuses").add("backlog").add("todo");
        var next = table("rows", request, 200);
        assertThat(next.requiredAt("/rows/0/issue/number").intValue()).isEqualTo(2);
        assertThat(next.required("next_cursor").isNull()).isTrue();
        assertThat(next.required("total").intValue()).isZero();
        request.withObject("/hierarchy").put("enabled", true);
        assertThat(table("rows", request, 409).required("message").asText()).isEqualTo("cursor does not belong to this table branch");
        request.withObject("/query").put("search", "Alpha");
        assertThat(table("rows", request, 409).required("message").asText()).isEqualTo("cursor does not belong to this table query");
        request.withObject("/page").put("cursor", "invalid");
        assertThat(table("rows", request, 400).required("error").asText()).isEqualTo("invalid cursor");
    }

    @Test
    void hierarchyAndParentCountsUseTheSameVisibleMembership() throws Exception {
        UUID root = issue(1, "Parent", "todo", project);
        UUID child = issue(2, "Child", "todo", project);
        UUID other = issue(3, "Different status", "done", project);
        UUID secret = issue(4, "Hidden", "todo", hidden);
        jdbc.update("UPDATE issue SET parent_issue_id=? WHERE id IN (?,?,?)", root, child, other, secret);
        var request = rowsRequest();
        request.withObject("/hierarchy").put("enabled", true);
        request.withObject("/group").put("kind", "status");
        request.put("group_key", "status:todo");
        var first = table("rows", request, 200);
        assertThat(first.required("rows").size()).isOne();
        assertThat(first.requiredAt("/rows/0/direct_child_count").intValue()).isOne();
        assertThat(first.required("total").intValue()).isZero();
        request.put("parent_id", root.toString());
        assertThat(table("rows", request, 200).required("rows").findValuesAsText("identifier")).containsExactly("LST-2");
        request.put("group_key", "status:done");
        assertThat(table("rows", request, 200).required("rows").isEmpty()).isTrue();
        request.remove("parent_id");
        assertThat(table("rows", request, 200).required("rows").findValuesAsText("identifier")).containsExactly("LST-3");
        request.put("group_key", "status:todo");
        request.withObject("/query/filters").putArray("assignees");
        assertThat(table("rows", request, 200).required("rows").isEmpty()).isTrue();
    }

    @Test
    void advancedDateAndRelationsSupportNullAwareNegationAndExplicitEmptyIdSets() throws Exception {
        UUID one = issue(1, "Alpha", "todo", project);
        UUID two = issue(2, "Beta", "done", null);
        jdbc.update("UPDATE issue SET due_date='2026-01-04',assignee_id=?,assignee_type='member' WHERE id=?", user, one);
        jdbc.update("UPDATE issue SET due_date='2026-01-05' WHERE id=?", two);
        var request = rowsRequest();
        var filters = request.withObject("/query/filters");
        filters.put("today", "2026-01-01");
        filters.putArray("due_dates").add("this_week");
        var advanced = filters.putObject("advanced").put("match", "any");
        advanced.putArray("children").addObject().put("field","relations").putArray("values").add("assigned");
        assertThat(table("rows", request, 200).required("rows").findValuesAsText("identifier")).containsExactly("LST-1");
        filters.remove(List.of("due_dates", "advanced"));
        filters.putArray("negate").add("project_ids");
        filters.putArray("project_ids").add(project.toString());
        assertThat(table("rows", request, 200).required("rows").findValuesAsText("identifier")).containsExactly("LST-2");
        for (String key : List.of("working_issue_ids", "unread_issue_ids")) {
            filters.putArray(key);
            assertThat(table("rows", request, 200).required("total").intValue()).isZero();
            filters.remove(key);
        }
        filters.put("idle_only", true).put("working_only", true);
        assertThat(table("rows", request, 400).required("error").asText()).isEqualTo("idle_only cannot be combined with working filters");
    }

    @Test
    void invalidDimensionsAndUnknownInputAreRejected() throws Exception {
        var request = rowsRequest();
        request.withObject("/page").put("limit", 101);
        assertThat(table("rows", request, 400).required("error").asText()).isEqualTo("page.limit must be between 1 and 100");
        assertThat(table("rows", Map.of("unsupported", true), 400).required("error").asText())
                .isEqualTo("invalid issue table query: json: unknown field \"unsupported\"");
        request = rowsRequest();
        request.withObject("/query/filters").putArray("due_dates").add("today");
        assertThat(table("rows", request, 400).required("error").asText()).isEqualTo("filters.today is required for due-date filters");
        request = rowsRequest();
        request.withObject("/group").put("kind", "unsupported");
        request.put("group_key", "x");
        assertThat(table("rows", request, 422).required("code").asText()).isEqualTo("group_kind_unsupported");
    }
}
