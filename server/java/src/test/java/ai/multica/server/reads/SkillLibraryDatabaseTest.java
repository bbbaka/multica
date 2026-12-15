package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class SkillLibraryDatabaseTest extends IssueListFixture {
    private static final String ROOT = "/api/skills";

    private JsonNode send(MockHttpServletRequestBuilder request, Object body, int status) throws Exception {
        return response(request.contentType("application/json").content(json.writeValueAsBytes(body)), status);
    }

    private String create() throws Exception {
        var row = send(post(ROOT), Map.of("name", "Demo", "description", "Read", "content", "<hello> 🚀",
                "config", Map.of("enabled", true), "files", List.of(Map.of("path", "z.txt", "content", "end"),
                        Map.of("path", "SkILL.md", "content", "ignored"), Map.of("path", "a/b", "content", "例"))), 201);
        assertThat(row.required("revision").longValue()).isOne();
        assertThat(row.required("files").size()).isEqualTo(2);
        return ROOT + "/" + row.required("id").asText();
    }

    @Test
    void fullAndMetadataReadsPreserveUtf8SizesHashesAndSortedFiles() throws Exception {
        String path = create();
        var summaries = response(get(ROOT), 200);
        assertThat(summaries.requiredAt("/0/labels").isEmpty()).isTrue();
        assertThat(summaries.required(0).has("content")).isFalse();
        assertThat(summaries.required(0).has("revision")).isFalse();
        var full = response(get(path + "/"), 200);
        assertThat(full.requiredAt("/files/0/path").asText()).isEqualTo("a/b");
        assertThat(full.required("files")).isEqualTo(response(get(path + "/files?include=content"), 200));
        var metadata = response(get(path + "?include=metadata"), 200);
        assertThat(metadata.has("content")).isFalse();
        assertThat(metadata.required("content_size").longValue()).isEqualTo(12);
        assertThat(metadata.required("content_hash").asText()).isEqualTo(SkillLibrary.hash("<hello> 🚀"));
        assertThat(metadata.requiredAt("/files/0/size").longValue()).isEqualTo(3);
        assertThat(metadata.requiredAt("/files/0/content_hash").asText()).isEqualTo(SkillLibrary.hash("例"));
        assertThat(metadata.required("files")).isEqualTo(response(get(path + "/files?include=metadata"), 200));
        response(get(ROOT + "/invalid?include=bad"), 400);
        response(get(ROOT + "/bad"), 400);
        response(get(ROOT + "/" + UUID.randomUUID()), 404);
    }

    @Test
    void contentSnapshotsDeduplicateConfigOnlyAndIdenticalEditsWithoutLosingRevisions() throws Exception {
        String path = create();
        send(put(path), Map.of("config", Map.of("switched", true), "base_revision", 1), 200);
        var stale = send(put(path), Map.of("name", "outdated", "base_revision", 1), 409);
        assertThat(stale.required("code").asText()).isEqualTo("revision_conflict");
        assertThat(stale.required("actual_revision").longValue()).isEqualTo(2);
        send(put(path), Map.of("content", "<hello> 🚀"), 200);
        assertThat(response(get(path + "/versions"), 200).size()).isOne();
        var edited = send(put(path), Map.of("name", "Changed", "files", List.of(), "base_revision", 3), 200);
        assertThat(edited.required("files").isEmpty()).isTrue();
        var restored = response(post(path + "/versions/1/restore"), 200);
        assertThat(restored.required("name").asText()).isEqualTo("Demo");
        assertThat(restored.required("files").size()).isEqualTo(2);
        assertThat(restored.requiredAt("/config/switched").asBoolean()).isTrue();
        assertThat(restored.required("revision").longValue()).isEqualTo(5);
        var versions = response(get(path + "/versions"), 200);
        assertThat(versions.findValuesAsText("source")).containsExactly("restore", "update", "create");
        assertThat(versions.requiredAt("/0/restored_from_version").intValue()).isOne();
        assertThat(versions.required(0).has("files")).isFalse();
        assertThat(response(get(path + "/versions/1"), 200).requiredAt("/files/0/content").asText()).isEqualTo("例");
        response(get(path + "/versions/0"), 400);
        response(get(path + "/versions/2147483648"), 400);
        response(get(path + "/versions/999"), 404);
    }

    @Test
    void legacyRowsTakeABaselineAndFilesAreScopedToTheirParent() throws Exception {
        String path = create();
        UUID legacy = jdbc.queryForObject("""
                INSERT INTO skill(workspace_id,name,created_by,content,updated_at) VALUES (?, 'Old', ?, 'Previous',
                    '2025-05-01T00:00:00Z') RETURNING id
                """, UUID.class, workspace, user);
        String old = ROOT + "/" + legacy;
        var file = send(put(old + "/files"), Map.of("path", "notes", "content", "a\0b", "base_revision", 1), 200);
        assertThat(file.required("content").asText()).isEqualTo("ab");
        String suffix = "/files/" + file.required("id").asText();
        response(delete(path + suffix), 404);
        response(delete(old + suffix + "?base_revision=1"), 409);
        response(delete(old + suffix + "?base_revision=bad"), 400);
        response(delete(old + suffix + "?base_revision=2"), 204);
        var versions = response(get(old + "/versions"), 200);
        assertThat(versions.findValuesAsText("source")).containsExactly("update", "update", "baseline");
        assertThat(response(get(old + "/versions/1"), 200).required("content").asText()).isEqualTo("Previous");
        response(delete(old), 204);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM skill_version WHERE skill_id=?", Integer.class, legacy)).isZero();
    }

    @Test
    void rejectsUnsafePathsAndRollsBackOversizedOrConflictingEdits() throws Exception {
        String path = create();
        for (String bad : List.of("", "../file", "dir/..", "dir\\a", "a//b", "a/./x", "C:file", "/dev", "x\0y", "SKILL.MD")) {
            send(put(path + "/files"), Map.of("path", bad, "content", "bad"), 400);
        }
        send(put(path), Map.of("base_revision", 0), 400);
        send(post(ROOT), Map.of("name", "Demo"), 409);
        send(post(ROOT), Map.of("name", "Conflict"), 201);
        send(put(path), Map.of("name", "Conflict"), 409);
        send(put(path), Map.of("content", "例".repeat(349526), "files", List.of()), 413);
        assertThat(response(get(path), 200).required("revision").longValue()).isOne();
        assertThat(response(get(path + "/files"), 200).size()).isEqualTo(2);
        assertThat(response(get(path + "/versions"), 200).size()).isOne();
    }

    @Test
    void skillLabelsAreWorkspaceAndResourceBoundAndOnlyManagersMayEdit() throws Exception {
        String path = create();
        UUID label = jdbc.queryForObject("""
                INSERT INTO issue_label (workspace_id, name, color, resource_type) VALUES (?, 'Team', '#123456', 'skill')
                RETURNING id
                """, UUID.class, workspace);
        UUID wrong = jdbc.queryForObject("""
                INSERT INTO issue_label (workspace_id, name, color, resource_type) VALUES (?, 'Issue', '#123456', 'issue')
                RETURNING id
                """, UUID.class, workspace);
        send(post(path + "/labels"), Map.of("label_id", wrong), 404);
        for (int i = 0; i < 2; i++) {
            var rows = send(post(path + "/labels"), Map.of("label_id", label), 200);
            assertThat(rows.required("labels").size()).isOne();
        }
        assertThat(response(get(ROOT), 200).requiredAt("/0/labels/0/name").asText()).isEqualTo("Team");
        assertThat(response(get(path + "/labels"), 200).requiredAt("/labels/0/usage_count").intValue()).isZero();
        jdbc.update("UPDATE skill SET created_by=NULL WHERE workspace_id=?", workspace);
        response(delete(path + "/labels/" + label), 403);
        send(put(path), Map.of("name", "Denied"), 403);
        response(delete(path), 403);
        jdbc.update("UPDATE member SET role='admin' WHERE workspace_id=? AND user_id=?", workspace, user);
        response(delete(path + "/labels/" + label), 200);
        assertThat(response(get(ROOT), 200).requiredAt("/0/labels").isEmpty()).isTrue();
        jdbc.update("UPDATE member SET role='guest' WHERE workspace_id=? AND user_id=?", workspace, user);
        response(get(ROOT), 403);
        response(get(path), 403);
        response(delete(path), 403);
    }
}
