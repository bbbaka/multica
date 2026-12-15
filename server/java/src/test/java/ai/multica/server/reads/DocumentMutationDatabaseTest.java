package ai.multica.server.reads;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.http.HttpMethod;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class DocumentMutationDatabaseTest extends IssueListFixture {
    private final UUID other = UUID.randomUUID();
    private final UUID guest = UUID.randomUUID();
    private final UUID admin = UUID.randomUUID();

    @BeforeEach
    void members() {
        for (var id : List.of(other, admin, guest)) {
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Reader', ?)", id, id + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)",
                    workspace, id, id.equals(admin) ? "admin" : id.equals(guest) ? "guest" : "member");
        }
    }

    private String session(UUID id) {
        return sessions.issue(id, id + "@example.test", "Reader");
    }

    private JsonNode call(String method, String path, Object body, int code) throws Exception {
        var request = request(HttpMethod.valueOf(method), "/api/" + path)
                .header("X-Workspace-ID", workspace).header("Authorization", "Bearer " + token)
                .header("X-Agent-ID", UUID.randomUUID()).header("X-Actor-Source", "task_token")
                .header("X-Task-ID", UUID.randomUUID());
        if (body != null) {
            request.contentType("application/json").content(body instanceof String raw ? raw : json.writeValueAsString(body));
        }
        var response = mvc.perform(request).andExpect(status().is(code)).andReturn().getResponse();
        return json.readTree(response.getContentAsByteArray());
    }

    private String create(String path, Object body) throws Exception {
        return call("POST", path, body, 201).required("id").asText();
    }

    @Test
    void folderOwnershipInheritanceIsolationAndHumanDeletion() throws Exception {
        String id = create("doc-folders/", Map.of("visibility", "private", "title", " Private "));
        String path = "doc-folders/" + id;
        var renamed = call("PATCH", path, Map.of("title", " N\u0000ame "), 200);
        assertThat(renamed.required("title").asText()).isEqualTo("Name");
        assertThat(renamed.required("created_by_type").asText()).isEqualTo("member");
        var nested = call("POST", "doc-folders", Map.of("parent_id", id, "title", "Nested"), 201);
        assertThat(nested.required("owner_id").asText()).isEqualTo(user.toString());
        var doc = call("POST", "docs", Map.of("folder_id", id, "title", "Guide"), 201);
        assertThat(doc.required("visibility").asText()).isEqualTo("private");
        call("POST", "docs", Map.of("folder_id", id, "visibility", "workspace"), 400);
        assertThat(call("DELETE", path, null, 409).required("code").asText()).isEqualTo("folder_not_empty");
        token = session(admin);
        call("PATCH", path, Map.of("title", "Hidden"), 404);
        call("DELETE", path, null, 404);
        call("POST", "docs", Map.of("folder_id", id), 400);
        call("PATCH", "docs/" + doc.get("id").asText(), Map.of("base_revision", 1, "content", "Hidden"), 404);
        String shared = create("doc-folders", Map.of("title", "Shared"));
        token = session(user);
        call("DELETE", "doc-folders/" + shared, null, 403);
        token = session(guest);
        call("POST", "doc-folders", Map.of("title", "Guest"), 403);
        call("POST", "docs", Map.of(), 403);
        token = session(admin);
        call("DELETE", "doc-folders/" + shared, null, 204);
        call("DELETE", "doc-folders/" + shared, null, 404);
    }

    @Test
    void reorderValidatesEveryIdAndScopeThenMovesWithoutChangingRevision() throws Exception {
        String root = create("doc-folders", Map.of("title", "Root"));
        String child = create("doc-folders", Map.of("title", "Child", "parent_id", root));
        var cycle = Map.of("kind", "folder", "parent_id", child, "ordered_ids", List.of(root));
        assertThat(call("POST", "docs/reorder", cycle, 400).required("code").asText()).isEqualTo("folder_cycle");
        String first = create("docs", Map.of("title", "First"));
        String second = create("docs", Map.of("title", "Second"));
        String privateDoc = create("docs", Map.of("visibility", "private"));
        var crossScope = Map.of("kind", "doc", "parent_id", root, "ordered_ids", List.of(first, privateDoc));
        assertThat(call("POST", "docs/reorder", crossScope, 400).required("code").asText()).isEqualTo("visibility_change_required");
        call("POST", "docs/reorder", Map.of("kind", "doc", "ordered_ids", List.of(first, first)), 400);
        call("POST", "docs/reorder", Map.of("kind", "doc", "ordered_ids", List.of(first, UUID.randomUUID())), 404);
        assertThat(call("GET", "docs/" + first, null, 200).required("folder_id").isNull()).isTrue();
        call("POST", "docs/reorder", Map.of("kind", "doc", "parent_id", root, "ordered_ids", List.of(second, first)), 204);
        call("POST", "docs/reorder", Map.of("kind", "doc", "parent_id", root, "ordered_ids", List.of(first)), 204);
        var doc = call("GET", "docs/" + second, null, 200);
        assertThat(doc.required("folder_id").asText()).isEqualTo(root);
        assertThat(doc.required("position").doubleValue()).isEqualTo(2.0);
        assertThat(doc.required("revision").asInt()).isOne();
        call("POST", "docs/reorder", Map.of("kind", "folder", "ordered_ids", List.of(child, root)), 204);
        var folders = call("GET", "docs", null, 200).required("folders");
        assertThat(folders.findValuesAsText("id")).containsExactly(child, root);
        assertThat(folders.requiredAt("/0/parent_id").isNull()).isTrue();
    }

    @Test
    void snapshotsFoldUnlabelledMemberEditsAndRestoreTheOriginalContent() throws Exception {
        String id = create("docs/", Map.of("title", " Title ", "content", "First", "message", "Start"));
        String path = "docs/" + id;
        var updated = call("PATCH", path, Map.of("base_revision", 1, "content", "Next"), 200);
        assertThat(updated.required("version_count").asInt()).isEqualTo(2);
        var stale = call("PATCH", path, Map.of("base_revision", 1, "content", "Conflict"), 409);
        assertThat(stale.required("code").asText()).isEqualTo("revision_conflict");
        assertThat(stale.required("actual_revision").asInt()).isEqualTo(2);
        token = session(other);
        var changed = call("PATCH", path, Map.of("base_revision", 2, "title", "Changed", "content", "A\u0000B"), 200);
        assertThat(changed.required("revision").asInt()).isEqualTo(3);
        assertThat(changed.required("content").asText()).isEqualTo("AB");
        assertThat(changed.required("version_count").asInt()).isEqualTo(2);
        assertThat(call("PATCH", path, Map.of("base_revision", 3, "content", "AB"), 200)).isEqualTo(changed);
        var merged = call("GET", path + "/versions/2", null, 200);
        assertThat(merged.required("contributors").findValuesAsText("id")).containsExactlyInAnyOrder(user.toString(), other.toString());
        var restore = Map.of("base_revision", 3, "action", "restore", "action_ref", 1, "title", "Ignored");
        var restored = call("PATCH", path, restore, 200);
        assertThat(restored.required("title").asText()).isEqualTo("Title");
        assertThat(restored.required("content").asText()).isEqualTo("First");
        assertThat(restored.required("version_count").asInt()).isEqualTo(3);
        assertThat(jdbc.queryForList("SELECT content FROM doc_revision WHERE doc_id=? ORDER BY revision",
                String.class, UUID.fromString(id))).containsExactly("First", "Next", "AB", "First");
    }

    @Test
    void editBatchesAreAtomicAndCheckCodePointsAndAllocationBeforeExpansion() throws Exception {
        String id = create("docs", Map.of("title", "A", "content", "A A"));
        String path = "docs/" + id + "/edits";
        var ambiguous = call("POST", path, Map.of("edits", List.of(Map.of("old_text", "A"))), 409);
        assertThat(ambiguous.requiredAt("/failure/matches").asInt()).isEqualTo(2);
        var replace = Map.of("old_text", "A", "new_text", "B", "replace_all", true);
        var invalid = call("POST", path, Map.of("edits", List.of(replace, Map.of("old_text", "C"))), 409);
        assertThat(invalid.requiredAt("/failure/index").asInt()).isOne();
        assertThat(invalid.required("content").asText()).isEqualTo("A A");
        var result = call("POST", path, Map.of("edits", List.of(replace, Map.of("old_text", "B B", "new_text", "C"))), 200);
        assertThat(result.required("merged").asBoolean()).isFalse();
        assertThat(result.required("content").asText()).isEqualTo("C");
        String max = "📚".repeat(65536);
        var over = call("POST", "docs", Map.of("content", max + "x"), 413);
        assertThat(over.required("actual_chars").asInt()).isEqualTo(65537);
        var expansion = call("POST", path, Map.of("edits", List.of(Map.of("old_text", "C", "new_text", max + "x"))), 413);
        assertThat(expansion.has("actual_chars")).isFalse();
        jdbc.update("UPDATE doc SET content=repeat('X',65538) WHERE id=?", UUID.fromString(id));
        call("PATCH", "docs/" + id, Map.of("base_revision", 2, "content", max + "x"), 200);
        call("PATCH", "docs/" + id, Map.of("base_revision", 3, "content", max + "xy"), 413);
    }

    @Test
    void discussionResolutionUsesRootAndCurrentDocumentAccess() throws Exception {
        String id = create("docs", Map.of("visibility", "private"));
        String thread = "docs/" + id + "/comments/";
        UUID root = UUID.randomUUID();
        UUID reply = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO doc_comment (id,workspace_id,doc_id,author_type,author_id,content,anchor_quote,parent_id)
                VALUES (?, ?, ?, 'member', ?, 'Root', 'Quote', NULL), (?, ?, ?, 'member', ?, 'Reply', '', ?)
                """, root, workspace, UUID.fromString(id), user, reply, workspace, UUID.fromString(id), user, root);
        var resolved = call("POST", thread + root + "/resolve", null, 200);
        assertThat(resolved.required("resolved_by_id").asText()).isEqualTo(user.toString());
        call("POST", thread + reply + "/resolve", null, 400);
        call("POST", thread + UUID.randomUUID() + "/resolve", null, 404);
        token = session(other);
        call("POST", thread + root + "/reopen", null, 404);
        token = session(user);
        var reopened = call("POST", thread + root + "/reopen", null, 200);
        assertThat(reopened.required("resolved_at").isNull()).isTrue();
        assertThat(reopened.required("resolved_by_type").isNull()).isTrue();
    }

    @Test
    void personalAccessTokensMayRenameButNeverDeleteAndAgentOwnershipFollowsTheCurrentOwner() throws Exception {
        String folder = create("doc-folders", Map.of("title", "Mine"));
        String path = "doc-folders/" + folder;
        token = "mul_" + UUID.randomUUID();
        jdbc.update("""
                INSERT INTO personal_access_token (user_id, name, token_hash, token_prefix)
                VALUES (?, 'Doc actions', ?, ?)
                """, user, HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(token.getBytes(UTF_8))),
                token.substring(0, 12));
        call("PATCH", path, Map.of("title", "Renamed"), 200);
        assertThat(call("DELETE", path, null, 403).required("error").asText()).isEqualTo("only humans can delete folders");
        token = session(user);
        UUID agent = jdbc.queryForObject("""
                INSERT INTO agent(workspace_id,owner_id,name,runtime_mode)
                VALUES (?, ?, 'Writer', 'cloud') RETURNING id
                """, UUID.class, workspace, user);
        jdbc.update("UPDATE doc_folder SET created_by_type='agent',created_by_id=? WHERE id=?", agent, UUID.fromString(folder));
        jdbc.update("UPDATE agent SET owner_id=? WHERE id=?", other, agent);
        call("DELETE", path, null, 403);
        token = session(other);
        call("DELETE", path, null, 204);
    }

    @Test
    void malformedInputsAndCrossWorkspaceReferencesAreRejectedBeforeTheyCanWrite() throws Exception {
        call("POST", "docs", "{", 400);
        call("POST", "docs", Map.of("title", "📚".repeat(301)), 400);
        call("POST", "docs", Map.of("message", "📚".repeat(501)), 400);
        call("POST", "doc-folders", Map.of("title", " ".repeat(8200) + "Draft"), 400);
        call("POST", "doc-folders", Map.of("title", "📚".repeat(201)), 400);
        call("POST", "docs/reorder", Map.of("kind", "folders", "ordered_ids", List.of()), 400);
        call("POST", "docs/reorder", Map.of("kind", "doc", "ordered_ids", List.of()), 400);
        UUID external = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Other', ?)", external, "other-" + external);
        UUID folder = jdbc.queryForObject("""
                INSERT INTO doc_folder(workspace_id, title, created_by_type, created_by_id)
                VALUES (?, 'External', 'member', ?) RETURNING id
                """, UUID.class, external, user);
        call("POST", "docs", Map.of("folder_id", folder), 400);
        call("POST", "doc-folders", Map.of("title", "Hidden", "parent_id", folder), 400);
        call("PATCH", "doc-folders/" + folder, Map.of("title", "Hidden"), 404);
        call("DELETE", "doc-folders/" + folder, null, 404);
        assertThat(jdbc.queryForObject("SELECT title FROM doc_folder WHERE id=?", String.class, folder)).isEqualTo("External");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM doc WHERE workspace_id=?", Long.class, workspace)).isZero();
    }

    @Test
    void taskAuthorshipAndPrivateChatDefaultsRespectTheOriginator() throws Exception {
        UUID runtime = jdbc.queryForObject("""
                INSERT INTO agent_runtime(workspace_id,name,runtime_mode,provider,status,owner_id)
                VALUES (?, 'Docs runtime', 'cloud', 'isolated_test', 'offline', ?) RETURNING id
                """, UUID.class, workspace, other);
        UUID agent = jdbc.queryForObject("""
                INSERT INTO agent(workspace_id,owner_id,name,runtime_mode,runtime_id)
                VALUES (?, ?, 'Author', 'cloud', ?) RETURNING id
                """, UUID.class, workspace, user, runtime);
        UUID chat = jdbc.queryForObject("""
                INSERT INTO chat_session(workspace_id,agent_id,creator_id,title)
                VALUES (?, ?, ?, 'Private') RETURNING id
                """, UUID.class, workspace, agent, user);
        UUID task = jdbc.queryForObject("""
                INSERT INTO agent_task_queue(agent_id,runtime_id,status,chat_session_id,originator_user_id,accountable_user_id)
                VALUES (?, ?, 'running', ?, ?, ?) RETURNING id
                """, UUID.class, agent, runtime, chat, user, user);
        token = "mat_" + UUID.randomUUID();
        jdbc.update("""
                INSERT INTO task_token(token_hash,task_id,agent_id,workspace_id,user_id,expires_at)
                VALUES (?,?,?,?,?,now()+interval '1 day')
                """, HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(token.getBytes(UTF_8))),
                task, agent, workspace, other);
        var doc = call("POST", "docs", Map.of("title", "Draft"), 201);
        assertThat(doc.required("visibility").asText()).isEqualTo("private");
        assertThat(doc.required("owner_id").asText()).isEqualTo(user.toString());
        assertThat(doc.required("created_by_type").asText()).isEqualTo("agent");
        assertThat(doc.required("created_by_id").asText()).isEqualTo(agent.toString());
        var path = "docs/" + doc.required("id").asText();
        assertThat(call("GET", path + "/versions/1", null, 200).required("task_id").asText()).isEqualTo(task.toString());
        String folder = create("doc-folders", Map.of("title", "New"));
        call("DELETE", "doc-folders/" + folder, null, 403);
        jdbc.update("UPDATE agent SET owner_id=? WHERE id=?", other, agent);
        call("PATCH", path, Map.of("title", "No access", "base_revision", 1), 404);
        call("POST", "docs", Map.of("visibility", "private"), 403);
    }
}
