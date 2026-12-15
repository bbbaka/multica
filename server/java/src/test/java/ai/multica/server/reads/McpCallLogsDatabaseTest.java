package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class McpCallLogsDatabaseTest extends IssueListFixture {
    private static final String PATH = "/api/mcp/logs";
    private final UUID comment = UUID.randomUUID();

    private void recordCall(UUID ws, UUID actor, String client, String action, String status) {
        jdbc.update("""
                INSERT INTO mcp_call_log (id, workspace_id, user_id, tool_name, token_name, action_kind, status,
                                          target_type, target_id, created_at)
                VALUES (?, ?, ?, 'example', ?, ?, ?, 'comment', ?, '2026-01-02T01:02:03.456789Z')
                """, UUID.randomUUID(), ws, actor, client, action, status, comment.toString());
    }

    @Test
    void ownerOptsIntoWorkspaceScopeAndFiltersDoNotConstrainClientOptions() throws Exception {
        recordCall(workspace, user, "first", "read", "ok");
        recordCall(workspace, UUID.randomUUID(), "second", "write", "denied");
        recordCall(UUID.randomUUID(), user, "outside", "write", "error");
        response(get(PATH + "?scope=workspace"), 403);
        jdbc.update("UPDATE member SET role = 'owner' WHERE workspace_id = ? AND user_id = ?", workspace, user);
        var mine = response(get(PATH), 200);
        assertThat(mine.required("can_view_workspace").booleanValue()).isTrue();
        assertThat(mine.required("logs").size()).isOne();
        assertThat(mine.requiredAt("/logs/0/token_name").asText()).isEqualTo("first");
        assertThat(mine.requiredAt("/logs/0/client_name").asText()).isEmpty();
        assertThat(mine.requiredAt("/logs/0").has("error_message")).isFalse();
        var all = response(get(PATH + "?scope=workspace&action=write&status=failed&client=second&comment_id=" + comment), 200);
        assertThat(all.required("logs").size()).isOne();
        assertThat(all.requiredAt("/logs/0/status").asText()).isEqualTo("denied");
        assertThat(all.required("clients")).isEqualTo(json.valueToTree(List.of("first", "second")));
        jdbc.update("UPDATE member SET role = 'guest' WHERE workspace_id = ? AND user_id = ?", workspace, user);
        response(get(PATH), 403);
    }

    @Test
    void cursorRetainsMicrosecondsAndBreaksTiesById() throws Exception {
        recordCall(workspace, user, "one", "read", "ok");
        recordCall(workspace, user, "two", "write", "error");
        var first = response(get(PATH + "?limit=1"), 200);
        String cursor = first.required("next_cursor").asText();
        assertThat(cursor).isEqualTo("2026-01-02T01:02:03.456789Z|" + first.requiredAt("/logs/0/id").asText());
        var second = response(get(PATH).param("before", cursor), 200);
        assertThat(second.required("logs").size()).isOne();
        assertThat(second.requiredAt("/logs/0/id")).isNotEqualTo(first.requiredAt("/logs/0/id"));
        assertThat(second.has("next_cursor")).isFalse();
    }

    @Test
    void invalidFiltersAreRejectedAndLargeLimitsAreCapped() throws Exception {
        for (String q : List.of("scope=user", "action=other", "status=other", "comment_id=x", "limit=0", "before=x")) {
            response(get(PATH + "?" + q), 400);
        }
        for (int i = 0; i < 101; i++) recordCall(workspace, user, "same", "write", "ok");
        assertThat(response(get(PATH + "?limit=5000000000"), 200).required("logs").size()).isEqualTo(100);
    }
}
