package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class IssueTableGroupedDatabaseTest extends IssueListFixture {
    private JsonNode grouped(int expected, String... filters) throws Exception {
        var request = get("/api/issues/grouped");
        for (int i = 0; i < filters.length; i += 2) {
            request.queryParam(filters[i], filters[i + 1]);
        }
        return response(request, expected);
    }

    @Test
    void assigneeWindowsUseIndependentOffsetsAndVisibleTotals() throws Exception {
        UUID one = issue(1, "Beta", "todo", project);
        UUID two = issue(2, "Alpha", "todo", project);
        issue(3, "Unassigned", "todo", null);
        UUID secret = issue(4, "Hidden", "todo", hidden);
        jdbc.update("UPDATE issue SET assignee_type='member', assignee_id=? WHERE id IN (?,?,?)", user, one, two, secret);
        var result = grouped(200, "limit", "1", "sort", "title");
        assertThat(result.has("created_by_user_id")).isFalse();
        var groups = result.required("groups");
        assertThat(groups.size()).isEqualTo(2);
        assertThat(groups.requiredAt("/0/id").asText()).isEqualTo("assignee:member:" + user);
        assertThat(groups.requiredAt("/0/total").intValue()).isEqualTo(2);
        assertThat(identifiers(groups.required(0))).containsExactly("LST-2");
        assertThat(groups.requiredAt("/0/issues/0/labels").isArray()).isTrue();
        assertThat(groups.requiredAt("/0/issues/0").has("description_revision")).isFalse();
        assertThat(groups.requiredAt("/1/id").asText()).isEqualTo("assignee:unassigned");
        assertThat(groups.requiredAt("/1/assignee_id").isNull()).isTrue();
        assertThat(identifiers(groups.required(1))).containsExactly("LST-3");
        var page = grouped(200, "group_by", "assignee", "limit", "1", "offset", "1", "sort", "title");
        assertThat(page.required("groups").size()).isOne();
        assertThat(identifiers(page.requiredAt("/groups/0"))).containsExactly("LST-1");
        assertThat(grouped(200, "group_assignee_type", "none").requiredAt("/groups/0/id").asText())
                .isEqualTo("assignee:unassigned");
        var actor = grouped(200, "group_assignee_type", "member", "group_assignee_id", user.toString(),
                "status_category", "unstarted", "created_by_user_id", user.toString());
        assertThat(actor.required("created_by_user_id").asText()).isEqualTo(user.toString());
        assertThat(actor.required("groups").size()).isOne();
        assertThat(identifiers(actor.requiredAt("/groups/0"))).containsExactly("LST-1", "LST-2");
        jdbc.update("UPDATE member SET role='guest' WHERE user_id=? AND workspace_id=?", user, workspace);
        assertThat(grouped(200).required("groups").isEmpty()).isTrue();
        jdbc.update("INSERT INTO project_member (workspace_id, project_id, user_id) VALUES (?, ?, ?)", workspace, project, user);
        assertThat(grouped(200)).isEqualTo(grouped(200, "group_assignee_type", "member", "group_assignee_id", user.toString()));
        assertThat(grouped(200).required("groups").size()).isOne();
    }

    @Test
    void invalidGroupingAndPartialActorSelectionsAreRejected() throws Exception {
        assertThat(grouped(400, "group_by", "priority").required("error").asText()).isEqualTo("unsupported group_by");
        assertThat(grouped(400, "group_assignee_type", "unknown").required("error").asText())
                .isEqualTo("invalid group_assignee_type");
        assertThat(grouped(400, "group_assignee_type", "member").required("error").asText())
                .isEqualTo("invalid group_assignee_id");
    }
}
