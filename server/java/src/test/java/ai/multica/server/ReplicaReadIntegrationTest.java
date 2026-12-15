package ai.multica.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest(properties = {"JWT_SECRET=replica-integration-test", "REDIS_URL=", "ACCESS_ALLOWED_EMAILS="})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@DirtiesContext
class ReplicaReadIntegrationTest {
    private static final String[] TABLES = {"\"user\"", "workspace", "member", "project", "issue", "comment",
            "inbox_item", "agent_runtime", "agent", "agent_task_queue", "task_message", "chat_session"};
    private static IsolatedTestSchema primary;
    private static IsolatedTestSchema replica;
    private final UUID user = UUID.randomUUID();
    private final UUID workspace = UUID.randomUUID();
    private final UUID issue = UUID.randomUUID();
    private final UUID task = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private String token;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired SessionTokens sessions;
    @Autowired DatabaseReads reads;

    @DynamicPropertySource
    static void route(DynamicPropertyRegistry properties) {
        String first = System.getenv("MULTICA_TEST_DATABASE_URL");
        String second = System.getenv().getOrDefault("MULTICA_TEST_REPLICA_DATABASE_URL", first);
        primary = new IsolatedTestSchema(new Database(first), TABLES);
        replica = new IsolatedTestSchema(new Database(second), TABLES);
        String writer = url(first, primary);
        String reader = url(second, replica) + "&options=-c%20default_transaction_read_only%3Don";
        properties.add("DATABASE_URL", () -> writer);
        properties.add("DATABASE_REPLICA_URL", () -> reader);
    }

    private static String url(String raw, IsolatedTestSchema schema) {
        return raw + (raw.contains("?") ? "&" : "?") + "currentSchema="
                + schema.db.queryForObject("SELECT current_schema()", String.class) + ",public";
    }

    @AfterAll
    static void cleanup() {
        if (replica != null) replica.close();
        if (primary != null) primary.close();
    }

    @BeforeEach
    void setup() {
        seed(primary.db, "writer");
        seed(replica.db, "reader");
        token = sessions.issue(user, user + "@example.com", "Reader");
    }

    private void seed(JdbcTemplate db, String marker) {
        db.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Reader', ?)", user, user + "@example.com");
        db.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, ?, ?, 'TST')",
                workspace, marker, "read-" + workspace);
        db.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", workspace, user);
        db.update("""
                INSERT INTO issue (id, workspace_id, number, title, creator_type, creator_id, status)
                VALUES (?, ?, 1, ?, 'member', ?, ?)
                """, issue, workspace, "sample " + marker, user, marker.equals("reader") ? "todo" : "in_progress");
        db.update("""
                INSERT INTO comment(workspace_id, issue_id, author_type, author_id, content)
                VALUES (?, ?, 'member', ?, ?)
                """, workspace, issue, user, marker + " comment");
        for (boolean archived : new boolean[] {false, true}) {
            db.update("""
                    INSERT INTO inbox_item(workspace_id, recipient_type, recipient_id, issue_id, archived, type,
                                           title, actor_type, read)
                    VALUES (?, 'member', ?, ?, ?, 'mention', ?, 'system', ?)
                    """, workspace, user, archived ? null : issue, archived, marker + " inbox", marker.equals("writer"));
        }
        UUID runtime = db.queryForObject("""
                INSERT INTO agent_runtime(workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Runtime', 'cloud', 'isolated_test', 'offline', ?) RETURNING id
                """, UUID.class, workspace, user);
        db.update("""
                INSERT INTO agent(id, workspace_id, name, runtime_mode, runtime_id, owner_id)
                VALUES (?, ?, 'Example', 'cloud', ?, ?)
                """, agent, workspace, runtime, user);
        db.update("""
                INSERT INTO agent_task_queue(id, agent_id, runtime_id, issue_id, status, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, ?, 'running', ?, ?)
                """, task, agent, runtime, issue, user, user);
        db.update("INSERT INTO task_message(task_id, seq, type, content) VALUES (?, 1, 'text', ?)",
                task, marker + " message");
        db.update("INSERT INTO chat_session(workspace_id, agent_id, creator_id, title, explicitly_created_at)"
                + " VALUES (?, ?, ?, ?, now())",
                workspace, agent, user, marker + " chat");
    }

    @Test
    void pageSearchAndFacetsReadReplicaButIdentifierLookupsStayOnPrimary() throws Exception {
        assertThat(read("/api/issues").requiredAt("/issues/0/title").asText()).isEqualTo("sample reader");
        assertThat(read("/api/issues/search?q=sample").requiredAt("/issues/0/title").asText()).isEqualTo("sample reader");
        assertThat(read("/api/issues/search?q=TST-1").requiredAt("/issues/0/title").asText()).isEqualTo("sample writer");
        assertThat(read("/api/issues/" + issue).path("title").asText()).isEqualTo("sample writer");
        var facets = perform(post("/api/issues/table/facets").contentType(MediaType.APPLICATION_JSON).content("""
                {"query":{"scope":{"kind":"workspace"}},"facets":[{"kind":"status"}]}
                """));
        assertThat(facets.requiredAt("/facets/0/values/0/key").asText()).isEqualTo("todo");
        assertThat(replicaCalls("issue_blockers")).isPositive();
    }

    @Test
    void onlyFullCommentAndMessageReadsAndAllSessionsCanLag() throws Exception {
        String comments = "/api/issues/" + issue + "/comments";
        assertThat(read(comments).toString()).contains("reader comment");
        assertThat(read(comments + "?roots_only=true").toString()).contains("reader comment");
        assertThat(read(comments + "?since=2020-01-01T00:00:00Z").toString()).contains("writer comment");
        assertThat(read(comments + "?recent=1").toString()).contains("writer comment");
        String messages = "/api/tasks/" + task + "/messages";
        assertThat(read(messages).toString()).contains("reader message");
        assertThat(read(messages + "?since=0").toString()).contains("writer message");
        assertThat(read("/api/chat/sessions?status=all").toString()).contains("reader chat");
        assertThat(read("/api/chat/sessions").toString()).contains("writer chat");
    }

    @Test
    void inboxGuardUsesTheChosenConnectionAndKeepsStrongReadsOnPrimary() throws Exception {
        assertThat(read("/api/inbox").toString()).contains("reader inbox");
        assertThat(read("/api/inbox/archived/page").toString()).contains("reader inbox");
        assertThat(read("/api/inbox/archived").toString()).contains("writer inbox");
        assertThat(read("/api/inbox/unread-summary").requiredAt("/0/count").asInt()).isOne();
        assertThat(read("/api/inbox/unread-count").required("count").asInt()).isZero();
    }

    @Test
    void staleReplicaMembershipCannotGrantWorkspaceAccess() throws Exception {
        long before = replicaCalls("issue_list");
        primary.db.update("DELETE FROM member WHERE workspace_id=? AND user_id=?", workspace, user);
        var result = mvc.perform(request(get("/api/issues"))).andExpect(status().isNotFound()).andReturn();
        assertThat(json.readTree(result.getResponse().getContentAsByteArray()).path("error").asText())
                .isEqualTo("workspace not found");
        assertThat(replicaCalls("issue_list")).isEqualTo(before);
    }

    private long replicaCalls(String business) {
        return reads.routes().getOrDefault(new DatabaseReads.Route(business, "replica", "replica_selected"), 0L);
    }

    private JsonNode read(String path) throws Exception {
        return perform(get(path));
    }

    private MockHttpServletRequestBuilder request(MockHttpServletRequestBuilder builder) {
        return builder.header("Authorization", "Bearer " + token).header("X-Workspace-ID", workspace);
    }

    private JsonNode perform(MockHttpServletRequestBuilder builder) throws Exception {
        var result = mvc.perform(request(builder)).andExpect(status().isOk()).andReturn();
        return json.readTree(result.getResponse().getContentAsByteArray());
    }
}
