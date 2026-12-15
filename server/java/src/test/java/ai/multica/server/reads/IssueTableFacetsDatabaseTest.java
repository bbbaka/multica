package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class IssueTableFacetsDatabaseTest extends IssueTableFixture {
    @Test
    void eachFacetDropsOnlyItsOwnDimensionAndRetainsProjectionAndVisibility() throws Exception {
        UUID one = issue(1, "Open", "todo", project);
        issue(2, "Closed", "done", null);
        issue(3, "Hidden", "todo", hidden);
        UUID property = jdbc.queryForObject("""
                INSERT INTO issue_property (workspace_id, name, type) VALUES (?, 'Size', 'number') RETURNING id
                """, UUID.class, workspace);
        jdbc.update("UPDATE issue SET properties=jsonb_build_object(?::text,10), priority='urgent' WHERE id=?",
                property.toString(), one);
        var request = json.createObjectNode();
        var query = request.putObject("query");
        query.putObject("scope").put("kind", "workspace");
        var filters = query.putObject("filters");
        filters.putArray("statuses").add("done");
        filters.putArray("negate").add("statuses");
        var facets = request.putArray("facets");
        facets.addObject().put("kind", "status");
        facets.addObject().put("kind", "project");
        facets.addObject().put("kind", "assignee");
        facets.addObject().put("kind", "property").put("property_id", property.toString());
        facets.addObject().put("kind", "priority");
        facets.addObject().put("kind", "label");
        var response = table("facets", request, 200);
        assertThat(response.required("total").asInt()).isOne();
        assertThat(response.requiredAt("/facets/0/values").findValuesAsText("key")).containsExactly("done", "todo");
        assertThat(response.requiredAt("/facets/1/values/0/key").asText()).isEqualTo(project.toString());
        assertThat(response.requiredAt("/facets/2/values/0/key").asText()).isEqualTo("__none__");
        assertThat(response.requiredAt("/facets/3/values/0/key").asText()).isEqualTo("__set__");
        assertThat(response.requiredAt("/facets/4/values/0/key").asText()).isEqualTo("urgent");
        assertThat(response.requiredAt("/facets/5/values").isEmpty()).isTrue();
        request.put("include_total", false);
        filters.removeAll();
        filters.putObject("properties").putArray(property.toString()).add("10");
        var filtered = table("facets", request, 200);
        assertThat(filtered.required("total").asInt()).isZero();
        assertThat(filtered.requiredAt("/facets/3/values").findValuesAsText("key")).containsExactly("__none__", "__set__");
        facets.addObject().put("kind", " status ");
        assertThat(table("facets", request, 400).required("error").asText()).isEqualTo("duplicate table facet");
        assertThat(table("facets", Map.of(), 400).required("error").asText())
                .isEqualTo("facets must contain between 1 and 32 entries");
    }

    @Test
    void onlyEligibleAgentsCountAndIdleFiltersUseTheSameViewer() throws Exception {
        UUID item = issue(1, "Running", "todo", project);
        issue(2, "Idle", "todo", project);
        UUID runtime = jdbc.queryForObject("""
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Runtime', 'cloud', 'isolated_test', 'offline', ?) RETURNING id
                """, UUID.class, workspace, user);
        UUID agent = jdbc.queryForObject("""
                INSERT INTO agent (workspace_id, owner_id, name, runtime_mode, runtime_id)
                VALUES (?, ?, 'Test agent', 'cloud', ?) RETURNING id
                """, UUID.class, workspace, user, runtime);
        jdbc.update("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, 'running', ?, ?)
                """, agent, runtime, item, user, user);
        var request = rowsRequest();
        request.withObject("/query/filters").put("idle_only", true);
        assertThat(table("rows", request, 200).required("rows").findValuesAsText("identifier")).containsExactly("LST-2");
        request.remove("group");
        request.putArray("facets").addObject().put("kind", "working_agents");
        var active = table("facets", request, 200);
        assertThat(active.requiredAt("/facets/0/values/0/key").asText()).isEqualTo(agent.toString());
        assertThat(active.required("total").asInt()).isOne();
        UUID other = UUID.randomUUID();
        jdbc.update("INSERT INTO \"user\" (id,name,email) VALUES (?, 'Other', ?)", other, other + "@example.test");
        jdbc.update("INSERT INTO member (workspace_id,user_id,role) VALUES (?, ?, 'member')", workspace, other);
        token = sessions.issue(other, other + "@example.test", "Other");
        var restricted = table("facets", request, 200);
        assertThat(restricted.requiredAt("/facets/0/values").isEmpty()).isTrue();
        assertThat(restricted.required("total").asInt()).isEqualTo(2);
    }
}
