package ai.multica.server.mcpgateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.AccountPolicy;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpMethod;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "JWT_SECRET=mcp-test",
        "ACCESS_ALLOWED_EMAILS=", "S3_BUCKET=", "COLLAB_INTERNAL_URL=", "MULTICA_APP_URL=https://app.example.test/"})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Transactional
class McpGatewayDatabaseTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    private final UUID user = UUID.randomUUID();
    private final UUID ws = UUID.randomUUID();
    private final UUID project = UUID.randomUUID();
    private final String slug = "gateway-" + ws;
    private final String raw = "mul_" + UUID.randomUUID();

    @BeforeEach
    void seed() {
        jdbc.update("INSERT INTO \"user\" (id,name,email) VALUES (?, 'Reader', ?)", user, user + "@example.test");
        jdbc.update("INSERT INTO workspace (id,name,slug,issue_prefix) VALUES (?, 'Gateway', ?, 'GTE')", ws, slug);
        jdbc.update("INSERT INTO member(workspace_id, user_id, role) VALUES (?,?,'owner')", ws, user);
        jdbc.update("INSERT INTO project(id,workspace_id,title) VALUES (?,?,'Gateway plan')", project, ws);
        jdbc.update("""
                INSERT INTO personal_access_token(user_id,workspace_id,name,token_hash,token_prefix,scopes)
                VALUES (?,?,'Example · Fixture',?,?,ARRAY['mcp:read','mcp:write'])
                """, user, ws, AccountPolicy.hash(raw), raw.substring(0, 12));
    }

    private JsonNode call(String path, String method, Map<String, ?> params) throws Exception {
        var body = json.writeValueAsBytes(Map.of("id", 1, "method", method, "params", params));
        var result = mvc.perform(post(path).content(body).header("Authorization", "Bearer " + raw)
                        .header("X-User-ID", UUID.randomUUID()).header("X-Task-ID", UUID.randomUUID())
                        .header("X-Actor-Source", "task_token").header("X-Workspace-ID", UUID.randomUUID()))
                .andExpect(status().isOk()).andReturn().getResponse();
        return json.readTree(result.getContentAsByteArray());
    }

    private JsonNode tool(String name, Map<String, ?> args) throws Exception {
        var response = call("/api/w/" + slug + "/mcp", "tools/call", Map.of("name", name, "arguments", args));
        assertThat(response.at("/result/isError").asBoolean()).as("%s result %s", name, response).isFalse();
        return json.readTree(response.requiredAt("/result/content/0/text").textValue());
    }

    private String toolError(String name, Map<String, ?> args) throws Exception {
        var response = call("/mcp", "tools/call", Map.of("name", name, "arguments", args));
        assertThat(response.at("/result/isError").asBoolean()).isTrue();
        return response.requiredAt("/result/content/0/text").textValue();
    }

    @Test
    void allAliasesAndMethodsApplyTheSameAuthenticationAndCors() throws Exception {
        for (String path : List.of("/mcp", "/api/mcp", "/w/" + slug + "/mcp", "/api/w/" + slug + "/mcp")) {
            for (String verb : List.of("OPTIONS", "GET", "HEAD", "POST", "PATCH", "PUT", "DELETE", "TRACE", "CONNECT", "QUERY")) {
                var method = HttpMethod.valueOf(verb);
                var anon = mvc.perform(request(method, URI.create(path))).andReturn().getResponse();
                assertThat(anon.getStatus()).as("%s %s", verb, path).isEqualTo(verb.equals("OPTIONS") ? 204 : 401);
                assertThat(anon.getHeader("Access-Control-Allow-Origin")).isEqualTo("*");
                if (verb.equals("OPTIONS")) continue;
                assertThat(anon.getHeader("WWW-Authenticate")).contains("/.well-known/oauth-protected-resource" + path);
                if (verb.equals("POST")) {
                    assertThat(call(path, "ping", Map.of()).required("result").isEmpty()).isTrue();
                } else {
                    var blocked = mvc.perform(request(method, URI.create(path)).header("Authorization", "Bearer " + raw))
                            .andExpect(status().isMethodNotAllowed()).andReturn().getResponse();
                    assertThat(blocked.getHeader("Allow")).isEqualTo("POST");
                }
            }
        }
    }

    @Test
    void enforcesWorkspacePinAndScopeBeforeWritingAndRecordsRedactedFailures() throws Exception {
        assertThat(tool("list_workspaces", Map.of()).at("/workspaces/0/id").asText()).isEqualTo(ws.toString());
        assertThat(toolError("list_docs", Map.of("workspace", "another"))).contains("locked to workspace");
        jdbc.update("UPDATE personal_access_token SET scopes=ARRAY['mcp:read'] WHERE user_id=?", user);
        assertThat(toolError("create_issue", Map.of("title", "blocked"))).contains("requires mcp:write");
        assertThat(toolError("unknown mul_fixture", Map.of())).contains("unknown tool");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM issue WHERE workspace_id=?", Integer.class, ws)).isZero();
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM mcp_call_log WHERE workspace_id=? AND user_id=? AND status='denied'
                  AND client_name='Example' AND token_name='Example · Fixture' AND summary='blocked'
                """, Integer.class, ws, user)).isOne();
        assertThat(jdbc.queryForObject("""
                SELECT error_message FROM mcp_call_log WHERE workspace_id=? AND tool_name LIKE 'unknown %'
                """, String.class, ws)).isEqualTo("unknown tool: unknown [redacted]");
        var invalid = call("/mcp", "resources/read", Map.of("uri", "https://example.test"));
        assertThat(invalid.at("/error/code").asInt()).isEqualTo(-32602);
        var denied = call("/mcp", "resources/read", Map.of("uri", "multica://w/another/issues/GTE-1"));
        assertThat(denied.at("/error/code").asInt()).isEqualTo(-32002);
    }

    @Test
    void issuesAndCommentsUseNativeRevisionsIdempotencyAndActorAttribution() throws Exception {
        var issue = tool("create_issue", Map.of("title", "Gateway test", "project_id", project,
                "description", "first")).required("issue");
        String ref = issue.required("identifier").asText();
        assertThat(issue.get("url").asText()).isEqualTo("https://app.example.test/" + slug + "/issues/" + ref);
        var updated = tool("update_issue", Map.of("issue", ref, "expected_revision", issue.get("revision"),
                "title", "Gateway updated", "description_edits", List.of(Map.of("old_text", "first", "new_text", "second"))));
        assertThat(updated.at("/issue/description").asText()).isEqualTo("second");
        assertThat(updated.at("/issue/title").asText()).isEqualTo("Gateway updated");
        var args = Map.of("issue", ref, "content", "A reply", "idempotency_key", "fixture-retry");
        var comment = tool("add_comment", args).required("comment");
        assertThat(tool("add_comment", args).at("/comment/id")).isEqualTo(comment.required("id"));
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM comment WHERE workspace_id=? AND actor_source='mcp' AND actor_source_label='Example'
                """, Integer.class, ws)).isOne();
        assertThat(tool("get_issue", Map.of("issue", ref)).at("/comment_threads/0/id")).isEqualTo(comment.required("id"));
        var list = tool("list_issues", Map.of("open_only", true, "limit", 100));
        assertThat(list.get("limit").asInt()).isEqualTo(50);
        assertThat(list.at("/issues/0/identifier").asText()).isEqualTo(ref);
        assertThat(tool("get_project_context", Map.of("project", "gateway plan")).at("/issues/0/identifier").asText())
                .isEqualTo(ref);
        var resource = call("/mcp", "resources/read", Map.of("uri", "multica://w/" + slug + "/issues/" + ref));
        assertThat(resource.at("/result/contents/0/text").asText()).contains(ref, "Gateway updated", "A reply");
        assertThat(toolError("update_issue", Map.of("issue", ref, "title", "stale", "expected_revision", 1)))
                .contains("API error (409)");
    }

    @Test
    void documentEditsSearchAndResourcesShareAuthorizedData() throws Exception {
        var created = tool("create_doc", Map.of("title", "Gateway notes", "content", "first", "visibility", "workspace"));
        var id = created.at("/doc/id").asText();
        var edited = tool("edit_doc", Map.of("doc_id", id, "edits", List.of(Map.of("old_text", "first", "new_text", "next"))));
        assertThat(edited.at("/doc/content").asText()).isEqualTo("next");
        tool("edit_doc", Map.of("doc_id", id, "base_revision", edited.at("/doc/revision"), "content", "final"));
        assertThat(tool("get_doc", Map.of("doc_id", id)).at("/doc/content").asText()).isEqualTo("final");
        assertThat(tool("list_docs", Map.of()).at("/docs/0/id").asText()).isEqualTo(id);
        assertThat(tool("list_agents_and_squads", Map.of()).required("agents").isArray()).isTrue();
        var search = tool("search", Map.of("query", "Gateway"));
        assertThat(search.at("/docs/0/id").asText()).isEqualTo(id);
        assertThat(search.at("/projects/0/id").asText()).isEqualTo(project.toString());
        var resources = call("/mcp", "resources/list", Map.of()).requiredAt("/result/resources");
        String doc = "multica://w/" + slug + "/docs/" + id;
        String plan = "multica://w/" + slug + "/projects/" + project;
        assertThat(resources.findValuesAsText("uri")).contains(doc, plan);
        assertThat(call("/mcp", "resources/read", Map.of("uri", doc)).at("/result/contents/0/text").asText())
                .contains("# Gateway notes", "final");
        assertThat(call("/mcp", "resources/read", Map.of("uri", plan)).at("/result/contents/0/text").asText())
                .contains("# Gateway plan");
        assertThat(toolError("edit_doc", Map.of("doc_id", id, "base_revision", 1, "content", "conflicting")))
                .contains("API error (409)");
    }
}
