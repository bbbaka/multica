package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "MULTICA_CLOUD_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class SearchIndexDatabaseTest {
    private static final String BASE = "/api/search-index/";
    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate transactions;
    @Autowired SearchIndexReads reads;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;
    @Autowired ObjectMapper json;
    private final UUID workspace = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final UUID guest = UUID.randomUUID();
    private final UUID outsider = UUID.randomUUID();
    private final UUID hidden = UUID.randomUUID();
    private final UUID visible = UUID.randomUUID();

    @BeforeEach
    void setup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Search', ?, 'IDX')",
                    workspace, "search-" + workspace);
            for (UUID user : List.of(owner, guest, outsider)) {
                jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Client', ?)", user, user + "@example.test");
                if (user.equals(outsider)) {
                    continue;
                }
                jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)",
                        workspace, user, user.equals(owner) ? "owner" : "guest");
            }
            jdbc.update("""
                    INSERT INTO project (workspace_id, id, title, visibility)
                    VALUES (?, ?, 'Secret', 'private'), (?, ?, 'Open', 'workspace')
                    """, workspace, hidden, workspace, visible);
            jdbc.update("INSERT INTO project_member (workspace_id, project_id, user_id) VALUES (?, ?, ?)",
                    workspace, visible, guest);
        });
    }

    @AfterEach
    void cleanup() {
        transactions.executeWithoutResult(tx -> {
            jdbc.execute("SET LOCAL multica.workspace_teardown = 'on'");
            for (var table : List.of("comment", "issue", "project_member", "project", "member",
                    "member_search_access", "search_index_change")) {
                jdbc.update("DELETE FROM " + table + " WHERE workspace_id = ?", workspace);
            }
            jdbc.update("DELETE FROM workspace WHERE id = ?", workspace);
            jdbc.update("DELETE FROM \"user\" WHERE id IN (?, ?, ?)", owner, guest, outsider);
        });
    }

    private UUID issue(int number, UUID project, String title) {
        return jdbc.queryForObject("""
                INSERT INTO issue (workspace_id, number, project_id, title, creator_type, creator_id)
                VALUES (?, ?, ?, ?, 'member', ?) RETURNING id
                """, UUID.class, workspace, number, project, title, owner);
    }

    private UUID comment(UUID issue, String content) {
        return jdbc.queryForObject("""
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content)
                VALUES (?, ?, 'member', ?, ?) RETURNING id
                """, UUID.class, workspace, issue, owner, content);
    }

    private JsonNode request(UUID user, String path, String body, int expected) throws Exception {
        String token = sessions.issue(user, user + "@example.test", "Client");
        var request = body == null ? get(BASE + path) : post(BASE + path).contentType("application/json").content(body);
        var out = mvc.perform(request.header("Authorization", "Bearer " + token)
                        .header("X-Workspace-ID", workspace).header("X-User-ID", UUID.randomUUID()))
                .andExpect(status().is(expected)).andReturn().getResponse();
        return json.readTree(out.getContentAsByteArray());
    }

    private String start(UUID user) throws Exception {
        return request(user, "manifest", null, 200).required("cursor").asText();
    }

    private JsonNode changes(UUID user, String cursor, int limit, int status) throws Exception {
        return request(user, "changes", json.writeValueAsString(Map.of("cursor", cursor, "limit", limit)), status);
    }

    @Test
    void snapshotAdvancesAcrossInvisibleRowsAndNeverLeaksPrivateOrUnassignedGuestData() throws Exception {
        var privateIssue = issue(1, hidden, "private work");
        comment(privateIssue, "unreadable");
        issue(2, null, "unassigned");
        var visibleIssue = issue(3, visible, "café");
        var note = comment(visibleIssue, "note");
        var manifest = request(guest, "manifest", null, 200);
        assertThat(manifest.required("issue_count").asInt()).isOne();
        assertThat(manifest.required("comment_count").asInt()).isOne();
        assertThat(manifest.required("project_count").asInt()).isOne();
        assertThat(manifest.required("text_bytes").asLong()).isEqualTo(13);
        var first = request(guest, "snapshot?limit=2", null, 200);
        assertThat(first.required("issues").size()).isZero();
        assertThat(first.required("comments").size()).isZero();
        assertThat(first.required("projects").size()).isOne();
        assertThat(first.required("next_after_number").asInt()).isEqualTo(2);
        assertThat(first.required("done").asBoolean()).isFalse();
        var next = request(guest, "snapshot?after_number=2", null, 200);
        assertThat(next.required("projects").size()).isZero();
        assertThat(next.requiredAt("/issues/0/identifier").asText()).isEqualTo("IDX-3");
        assertThat(next.requiredAt("/comments/0/id").asText()).isEqualTo(note.toString());
        assertThat(next.required("done").asBoolean()).isTrue();
        var all = request(owner, "snapshot", null, 200);
        assertThat(all.required("issues").size()).isEqualTo(2);
        assertThat(all.toString()).doesNotContain("Secret", "private work", "unreadable");
    }

    @Test
    void changePagesKeepTargetFixedAndReportTombstonesAndInaccessibleContentAsDeleted() throws Exception {
        var open = issue(1, visible, "work");
        var tombstone = comment(open, "removed");
        var cursor = start(owner);
        var secret = issue(2, hidden, "hidden title");
        var note = comment(secret, "hidden comment");
        jdbc.update("UPDATE comment SET content = '', deleted_at = now() WHERE id = ?", tombstone);
        var first = changes(owner, cursor, 1, 200);
        assertThat(first.required("has_more").asBoolean()).isTrue();
        assertThat(first.requiredAt("/deleted/issues/0").asText()).isEqualTo(secret.toString());
        var fresh = issue(3, visible, "after target");
        var second = changes(owner, first.required("cursor").asText(), 100, 200);
        assertThat(second.required("has_more").asBoolean()).isFalse();
        assertThat(second.required("comments").size()).isZero();
        assertThat(second.requiredAt("/deleted/comments").toString()).contains(note.toString(), tombstone.toString());
        assertThat(second.toString()).doesNotContain("hidden title", "hidden comment", "after target");
        var last = changes(owner, second.required("cursor").asText(), 0, 200);
        assertThat(last.requiredAt("/issues/0/id").asText()).isEqualTo(fresh.toString());
    }

    @Test
    void lateCommitIsDeliveredAndRevokedAccessRequiresRebuildOnlyForTheAffectedPerson() throws Exception {
        UUID issue = issue(1, visible, "work");
        String before = start(guest);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var between = transactions.execute(tx -> {
                comment(issue, "late comment");
                try {
                    return executor.submit(() -> changes(guest, before, 500, 200)).get();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            assertThat(between.required("comments").isEmpty()).isTrue();
            var page = changes(guest, between.required("cursor").asText(), 500, 200);
            assertThat(page.requiredAt("/comments/0/content").asText()).isEqualTo("late comment");
            String saved = page.required("cursor").asText();
            transactions.executeWithoutResult(tx -> {
                jdbc.update("DELETE FROM project_member WHERE project_id = ? AND user_id = ?", visible, guest);
                jdbc.update("""
                        INSERT INTO member_search_access (workspace_id, user_id, changed_xid, changed_at)
                        VALUES (?, ?, pg_current_xact_id(), now())
                        ON CONFLICT (workspace_id, user_id) DO UPDATE SET changed_xid = EXCLUDED.changed_xid
                        """, workspace, guest);
            });
            assertThat(changes(guest, saved, 0, 410).required("error").asText()).contains("access changed");
            changes(owner, saved, 0, 200);
            var now = request(guest, "snapshot", null, 200);
            assertThat(now.required("issues").size()).isZero();
            assertThat(now.required("comments").size()).isZero();
        }
    }

    @Test
    void snapshotRechecksGrantsAfterAConcurrentVisibilityChange() throws Exception {
        var initial = new ReadContext(owner, workspace, "owner", "", "", List.of(hidden), false);
        issue(1, visible, "previously shared");
        try (var writer = Executors.newVirtualThreadPerTaskExecutor()) {
            writer.submit(() -> jdbc.update("UPDATE project SET visibility = 'private' WHERE id = ?", visible)).get();
        }
        assertThatThrownBy(() -> reads.snapshot(initial, 0, 10)).isInstanceOf(SearchIndexReads.Failure.class)
                .hasMessageContaining("access changed");
        assertThat(request(owner, "snapshot", null, 200).required("issues").size()).isZero();
    }

    @Test
    void largeFirstUnitAdvancesAloneAndOversizedThreadsDeclineTheWorkspace() throws Exception {
        var issue = issue(1, visible, "large");
        issue(2, visible, "later");
        var note = comment(issue, "initial");
        jdbc.update("UPDATE comment SET content = repeat('x', 4 * 1024 * 1024) WHERE id = ?", note);
        var page = request(owner, "snapshot", null, 200);
        assertThat(page.required("issues").size()).isOne();
        assertThat(page.required("done").asBoolean()).isFalse();
        assertThat(page.required("next_after_number").asInt()).isOne();
        jdbc.update("UPDATE comment SET content = repeat('x', 16 * 1024 * 1024) WHERE id = ?", note);
        request(owner, "manifest", null, 404);
        request(owner, "snapshot", null, 404);
    }

    @Test
    void validatesPageInputsAndAccessRulesAndRefusesUnknownMembers() throws Exception {
        mvc.perform(get(BASE + "manifest").header("X-Workspace-ID", workspace)).andExpect(status().isUnauthorized());
        request(outsider, "manifest", null, 404);
        request(owner, "snapshot?after_number=-1", null, 400);
        request(owner, "snapshot?after_number=2147483648", null, 400);
        request(owner, "snapshot?limit=0", null, 400);
        request(owner, "changes", "{", 400);
        request(owner, "changes", "{\"cursor\":123}", 400);
        changes(owner, "bogus", 0, 400);
        String since = SearchIndexCursor.decode(start(owner)).s();
        String stale = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(
                json.writeValueAsBytes(Map.of("v", 1, "s", since)));
        assertThat(changes(owner, stale, 50, 410).required("error").asText()).contains("access rules changed");
    }
}
