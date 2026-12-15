package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class QuickActionsDatabaseTest extends IssueListFixture {
    private static final String PATH = "/api/quick-actions";

    private JsonNode send(MockHttpServletRequestBuilder request, Object body, int status) throws Exception {
        return response(request.contentType("application/json").content(json.writeValueAsBytes(body)), status);
    }

    private void role(String role) {
        jdbc.update("UPDATE member SET role=? WHERE workspace_id=? AND user_id=?", role, workspace, user);
    }

    @Test
    void privateActionsAreVisibleToTheirAuthorAndPublicWritesRequireAdmins() throws Exception {
        var input = Map.of("name", "Review", "prompt", "Check");
        send(post(PATH), input, 403);
        var created = send(post(PATH), Map.of("name", "  Mine ", "prompt", " Check ", "visibility", "private"), 201);
        assertThat(created.required("assignee_id").asText()).isEmpty();
        assertThat(created.required("target_public").booleanValue()).isTrue();
        assertThat(created.has("target_name")).isFalse();
        var path = PATH + "/" + created.required("id").asText();
        assertThat(response(get(PATH), 200).required("quick_actions").required(0)).isEqualTo(created);
        send(patch(path), Map.of("visibility", "public"), 403);
        role("owner");
        jdbc.update("UPDATE quick_action SET created_by_id = ? WHERE workspace_id=?", UUID.randomUUID(), workspace);
        assertThat(response(get(PATH), 200).required("quick_actions").size()).isZero();
        send(patch(path), input, 404);
        response(delete(path), 404);
        var publicItem = send(post(PATH + "/"), input, 201);
        var shared = PATH + "/" + publicItem.required("id").asText();
        role("member");
        response(delete(shared), 403);
        role("guest");
        response(get(PATH), 403);
    }

    @Test
    void previewRechecksIssueVisibilitySquadLeaderAndLiveInvocationTargets() throws Exception {
        role("owner");
        issue(1, "Visible", "todo", project);
        issue(2, "Hidden", "todo", hidden);
        UUID owner = UUID.randomUUID();
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Leader', ?)", owner, owner + "@example.test");
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", workspace, owner);
        UUID agent = jdbc.queryForObject("""
                INSERT INTO agent (workspace_id, name, runtime_mode, owner_id, permission_mode)
                VALUES (?, 'Leader', 'local', ?, 'public_to') RETURNING id
                """, UUID.class, workspace, owner);
        UUID squad = jdbc.queryForObject("""
                INSERT INTO squad (workspace_id, name, leader_id, creator_id) VALUES (?, 'Reviewers', ?, ?) RETURNING id
                """, UUID.class, workspace, agent, user);
        var input = Map.of("name", "Review", "prompt", "Check", "assignee_type", "squad", "assignee_id", squad);
        send(post(PATH), input, 400);
        jdbc.update("INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES (?, 'workspace', ?)",
                agent, workspace);
        var created = send(post(PATH), input, 201);
        String suffix = "/quick-actions/" + created.required("id").asText() + "/render";
        String preview = "/api/issues/LST-1" + suffix;
        response(post("/api/issues/LST-2" + suffix), 404);
        assertThat(response(post(preview), 200).required("content").asText())
                .isEqualTo("[@Reviewers](mention://squad/" + squad + ")\n\nCheck");
        jdbc.update("DELETE FROM agent_invocation_target WHERE agent_id=?", agent);
        assertThat(response(post(preview), 403).required("reason_code").asText()).isEqualTo("invocation_not_allowed");
        jdbc.update("INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES (?, 'member', ?)", agent, user);
        response(post(preview), 200);
        jdbc.update("UPDATE agent SET archived_at=now() WHERE id=?", agent);
        assertThat(response(post(preview), 409).required("reason_code").asText()).isEqualTo("target_unavailable");
        assertThat(response(get(PATH), 200).requiredAt("/quick_actions/0/target_missing").booleanValue()).isTrue();
    }

    @Test
    void creationAndReactivationBothRespectTheActiveLimit() throws Exception {
        role("admin");
        String id = send(post(PATH), Map.of("name", "Demo", "prompt", "Hello"), 201).required("id").asText();
        var path = PATH + "/" + id;
        send(patch(path), Map.of("status", "archived"), 200);
        assertThat(response(get(PATH), 200).required("quick_actions").size()).isZero();
        assertThat(response(get(PATH + "?include_archived=true"), 200).required("quick_actions").size()).isOne();
        jdbc.update("""
                INSERT INTO quick_action (workspace_id, name, prompt, created_by_type, created_by_id, assignee_type)
                SELECT ?, n::text, 'Message', 'member', ?, '' FROM generate_series(1,30) n
                """, workspace, user);
        send(post(PATH), Map.of("name", "Last", "prompt", "Check"), 400);
        send(patch(path), Map.of("status", "active"), 400);
        response(delete(path), 204);
        response(delete(path), 404);
    }

    @Test
    void templatesAndSideEffectMentionsAreRejectedButIssueLinksAreAllowed() throws Exception {
        role("admin");
        for (String invalid : List.of("", "hello {{issue}}", "mention://member/x", "mention://agent/x",
                "mention://squad/y", "mention://all/people", "x".repeat(4001))) {
            send(post(PATH), Map.of("name", "Action", "prompt", invalid), 400);
        }
        var allowed = Map.of("name", "🐱".repeat(32), "prompt", "mention://issue/abc");
        send(post(PATH), allowed, 201);
        send(post(PATH), Map.of("name", "🐱".repeat(33), "prompt", "Check"), 400);
        send(post(PATH), Map.of("name", "Review", "prompt", "Check", "assignee_type", "agent",
                "assignee_id", UUID.randomUUID()), 400);
    }
}
