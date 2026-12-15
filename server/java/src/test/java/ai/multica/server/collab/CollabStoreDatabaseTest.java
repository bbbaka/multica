package ai.multica.server.collab;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.ops.IsolatedServer;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "JWT_SECRET=collab-test",
        "COLLAB_CALLBACK_ADDR=127.0.0.1:0", "COLLAB_SECRET=collab-test", "FF_ISSUE_DESCRIPTION_LIVE=true",
        "ACCESS_ALLOWED_EMAILS=", "CLOUDFRONT_KEY_PAIR_ID=", "S3_BUCKET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@DirtiesContext
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class CollabStoreDatabaseTest {
    private static HttpServer service;
    private static final LinkedBlockingQueue<JsonNode> revalidations = new LinkedBlockingQueue<>();
    private static final LinkedBlockingQueue<String> calls = new LinkedBlockingQueue<>();
    @Autowired @Qualifier("collabListener") IsolatedServer listener;
    @Autowired ObjectMapper json;
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;
    @Autowired ApplicationEventPublisher events;
    private final UUID workspace = UUID.randomUUID();
    private final UUID editor = UUID.randomUUID();
    private final UUID doc = UUID.randomUUID();
    private final UUID issue = UUID.randomUUID();
    private final String docs = "/internal/collab/docs/" + doc;
    private final String issues = "/internal/collab/issues/" + issue;
    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void service(DynamicPropertyRegistry registry) throws IOException {
        service = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        service.start();
        registry.add("COLLAB_INTERNAL_URL", () -> "http://127.0.0.1:" + service.getAddress().getPort());
    }

    @AfterAll static void stop() {
        if (service != null) service.stop(0);
    }

    @BeforeEach
    void setup() {
        revalidations.clear();
        calls.clear();
        service.createContext("/internal/", exchange -> {
            try (exchange) {
                if (!"collab-test".equals(exchange.getRequestHeaders().getFirst("X-Collab-Secret"))
                        || exchange.getRequestHeaders().containsKey("Authorization")) {
                    exchange.sendResponseHeaders(401, -1);
                    return;
                }
                var path = exchange.getRequestURI().getPath();
                var body = json.readTree(exchange.getRequestBody());
                JsonNode result;
                int code = 200;
                if (path.equals("/internal/revalidate")) {
                    revalidations.offer(body);
                    result = json.createObjectNode();
                } else {
                    calls.add(path);
                    String value = body.path("content").asText("");
                    if (path.endsWith("/flush")) {
                        result = json.createObjectNode().put("loaded", true);
                    } else if (path.endsWith("/edit")) {
                        result = json.readTree("""
                                {"status":"edit_failed","revision":12,"content":"live","failure":{"reason":"ambiguous","matches":2,"index":0}}
                                """);
                        code = 409;
                    } else if (value.equals("refused")) {
                        exchange.sendResponseHeaders(403, -1);
                        return;
                    } else if (value.equals("unavailable")) {
                        exchange.sendResponseHeaders(503, -1);
                        return;
                    } else if (value.equals("conflict")) {
                        result = json.readTree("""
                                {"status":"conflict","revision":7,"content":"live","conflicts":[{"current":"live","incoming":"conflict"}]}
                                """);
                        code = 409;
                    } else {
                        String target = path.contains("/doc:") ? docs : issues;
                        var snapshot = exchange(target, null, 200);
                        var save = Map.of("base_revision", snapshot.get("revision"), "content", value,
                                "ystate", "Bw==", "contributors", List.of(body.required("actor")));
                        var saved = exchange(target + "/store", save, 200);
                        result = json.createObjectNode().put("status", "ok").set("revision", saved.required("revision"));
                    }
                }
                IsolatedServer.send(exchange, code, "application/json", json.writeValueAsBytes(result));
            } catch (Exception e) {
                throw new IOException("local collaboration fixture failed", e);
            }
        });
        jdbc.update("INSERT INTO workspace(id, name, slug, issue_prefix) VALUES (?, 'Live', ?, 'LVE')", workspace, "live-" + workspace);
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Editor', ?)", editor, editor + "@example.test");
        jdbc.update("INSERT INTO member(workspace_id, user_id, role) VALUES (?,?,'member')", workspace, editor);
        jdbc.update("""
                INSERT INTO doc(id, workspace_id, title, content, created_by_type, created_by_id, updated_by_type, updated_by_id)
                VALUES (?, ?, 'Live document', 'before', 'member', ?, 'member', ?)
                """, doc, workspace, editor, editor);
        jdbc.update("""
                INSERT INTO issue(id,workspace_id,title,number,creator_type,creator_id,description)
                VALUES (?,?,'Live issue',1,'member',?,'before')
                """, issue, workspace, editor);
    }

    @AfterEach
    void cleanup() {
        service.removeContext("/internal/");
        http.close();
        jdbc.update("DELETE FROM doc_revision WHERE doc_id=?", doc);
        for (String table : List.of("doc_collab_state", "doc_version", "doc", "issue_description_collab_state",
                "issue_description_revision", "activity_log", "attachment", "issue", "member")) {
            jdbc.update("DELETE FROM " + table + " WHERE workspace_id=?", workspace);
        }
        jdbc.update("DELETE FROM workspace WHERE id=?", workspace);
        jdbc.update("DELETE FROM \"user\" WHERE id=?", editor);
    }

    private HttpRequest request(String path, Object body) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + listener.address().getPort() + path))
                .header("X-Collab-Secret", "collab-test");
        if (body != null) {
            var bytes = body instanceof byte[] encoded ? encoded : json.writeValueAsBytes(body);
            builder.POST(HttpRequest.BodyPublishers.ofByteArray(bytes));
        }
        return builder.build();
    }

    private JsonNode exchange(String path, Object body, int expected) throws Exception {
        var response = http.send(request(path, body), HttpResponse.BodyHandlers.ofByteArray());
        JsonNode result = json.readTree(response.body());
        assertThat(response.statusCode()).as("callback %s response %s", path, result).isEqualTo(expected);
        return result;
    }

    private List<Map<String, Object>> contributors() {
        return List.of(Map.of("type", "member", "id", UUID.randomUUID()), Map.of("type", "member", "id", editor));
    }

    private JsonNode api(MockHttpServletRequestBuilder request, Map<String, ?> payload, int code) throws Exception {
        var token = sessions.issue(editor, editor + "@example.test", "Editor");
        var response = mvc.perform(request.header("Authorization", "Bearer " + token).header("X-Workspace-ID", workspace)
                .contentType("application/json").content(json.writeValueAsBytes(payload)))
                .andExpect(status().is(code)).andReturn().getResponse();
        return json.readTree(response.getContentAsByteArray());
    }

    @Test
    void liveWritesRoundTripThroughThePrivateSocketAndPinnedWritesRefreshTheOpenEditor() throws Exception {
        String path = "/api/issues/" + issue;
        String endpoint = "/internal/documents/issue:" + issue;
        JsonNode live = api(put(path), Map.of("description", "first", "description_base", "before"), 200);
        assertThat(live.required("description").asText()).isEqualTo("first");
        assertThat(calls.poll()).isEqualTo(endpoint + "/write");
        assertThat(exchange(issues, null, 200).get("ystate").asText()).isEqualTo("Bw==");
        JsonNode ticket = api(post(path + "/collab-ticket"), Map.of("state", true), 200);
        assertThat(ticket.get("state").asText()).isEqualTo("Bw==");
        api(put(path), Map.of("description", "second", "expected_revision", live.required("revision")), 200);
        assertThat(calls.poll()).isEqualTo(endpoint + "/flush");
        assertThat(calls.poll()).isEqualTo(endpoint + "/write");
        var synced = exchange(issues, null, 200);
        assertThat(synced.get("content").asText()).isEqualTo("second");
        assertThat(synced.get("ystate_revision")).isEqualTo(synced.get("revision"));
        var document = api(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch("/api/docs/" + doc),
                Map.of("content", "Doc write", "base_revision", 1), 200);
        assertThat(document.required("content").asText()).isEqualTo("Doc write");
        assertThat(exchange(docs, null, 200).get("ystate").asText()).isEqualTo("Bw==");
    }

    @Test
    void serviceRefusalsAndConflictsMustNeverFallBackToADirectWrite() throws Exception {
        String path = "/api/issues/" + issue;
        api(put(path), Map.of("description", "refused"), 500);
        var conflict = api(put(path), Map.of("description", "conflict"), 409);
        assertThat(conflict.required("code").asText()).isEqualTo("issue_description_merge_conflict");
        assertThat(conflict.required("actual_revision").asInt()).isEqualTo(7);
        var edits = api(post(path + "/description/edits"),
                Map.of("edits", List.of(Map.of("old_text", "before", "new_text", "after"))), 409);
        assertThat(edits.required("code").asText()).isEqualTo("issue_description_edit_failed");
        assertThat(edits.requiredAt("/failure/matches").asInt()).isEqualTo(2);
        assertThat(exchange(issues, null, 200).get("content").asText()).isEqualTo("before");
        api(put(path), Map.of("description", "unavailable"), 200);
        assertThat(exchange(issues, null, 200).get("content").asText()).isEqualTo("unavailable");
    }

    @Test
    void changesToProjectAccessInvalidateTheCorrectEditors() throws Exception {
        events.publishEvent(new WorkspaceEvent(workspace, "project:members_changed", "member", editor, Map.of()));
        var all = revalidations.poll(30, TimeUnit.SECONDS);
        assertThat(all.required("workspace_id").asText()).isEqualTo(workspace.toString());
        assertThat(all.required("type").asText()).isEqualTo("issue");
        events.publishEvent(new WorkspaceEvent(workspace, "issue:updated", "member", editor,
                Map.of("project_changed", true, "issue", Map.of("id", issue))));
        var one = revalidations.poll(30, TimeUnit.SECONDS);
        assertThat(one.required("document").asText()).isEqualTo("issue:" + issue);
        assertThat(one.required("not_before").asLong()).isPositive();
    }

    @Test
    void documentStateOnlyUpdatesAndConflictsCannotOverwriteTextOrUnrelatedVersions() throws Exception {
        JsonNode initial = exchange(docs, null, 200);
        assertThat(initial.required("workspace_id").asText()).isEqualTo(workspace.toString());
        assertThat(initial.required("ystate").isNull()).isTrue();
        assertThat(initial.required("ystate_revision").isNull()).isTrue();
        var first = Map.of("base_revision", 1, "ystate", "AQID", "content", "after",
                "title", "  Next  ", "contributors", contributors());
        var saved = exchange(docs + "/store", first, 200);
        assertThat(saved.get("title").asText()).isEqualTo("Next");
        assertThat(saved.get("revision").asLong()).isEqualTo(2);
        exchange(docs + "/store", Map.of("base_revision", 2, "content", "ignored", "state_only", true, "ystate", "AwQ="), 200);
        var conflict = exchange(docs + "/store", first, 409);
        assertThat(conflict.get("content").asText()).isEqualTo("after");
        var current = exchange(docs, null, 200);
        assertThat(current.get("ystate_revision").asLong()).isEqualTo(2);
        assertThat(current.get("ystate").asText()).isEqualTo("AwQ=");
        assertThat(current.get("content").asText()).isEqualTo("after");
        exchange(docs + "/store", Map.of("base_revision", 2, "content", "again", "ystate", "AQID"), 200);
        assertThat(jdbc.queryForObject("SELECT version_count FROM doc WHERE id=?", Integer.class, doc)).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT jsonb_array_length(contributors) FROM doc_version WHERE doc_id=?",
                Integer.class, doc)).isOne();
        assertThat(jdbc.queryForObject("SELECT author_id FROM doc_version WHERE doc_id=?", UUID.class, doc)).isEqualTo(editor);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM doc_revision WHERE doc_id=?", Integer.class, doc)).isEqualTo(2);
    }

    @Test
    void issueStoreKeepsBothMergeBasesLinksOnlyEligibleUploadsAndReportsMentions() throws Exception {
        UUID owned = UUID.randomUUID();
        UUID unrelated = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO attachment(id,workspace_id,uploader_type,uploader_id,filename,url,content_type,size_bytes)
                VALUES (?,?,'member',?,'one','/one','text/plain',1),(?,?,'member',?,'two','/two','text/plain',1)
                """, owned, workspace, editor, unrelated, workspace, UUID.randomUUID());
        String content = "[Editor](mention://member/" + editor + ") /api/attachments/" + owned
                + "/download /api/attachments/" + unrelated + "/download";
        long revision = exchange(issues, null, 200).required("revision").asLong();
        var body = Map.of("content", content, "base_revision", revision, "ystate", "AQID", "live", true,
                "contributors", contributors(), "seen_mentions", List.of("member:" + editor));
        var result = exchange(issues + "/store", body, 200);
        assertThat(result.get("revision").asLong()).isEqualTo(revision + 1);
        assertThat(result.at("/mentions/0").asText()).isEqualTo("member:" + editor);
        assertThat(jdbc.queryForList("SELECT id FROM attachment WHERE workspace_id=? AND issue_id=?", UUID.class,
                workspace, issue)).containsExactly(owned);
        assertThat(jdbc.queryForList("""
                SELECT content FROM issue_description_revision WHERE issue_id=? ORDER BY revision
                """, String.class, issue)).containsExactly("before", content);
        assertThat(exchange(issues + "/store", body, 409).get("content").asText()).isEqualTo(content);
        var loaded = exchange(issues, null, 200);
        assertThat(loaded.get("ystate").asText()).isEqualTo("AQID");
        assertThat(loaded.get("ystate_revision").asLong()).isEqualTo(revision + 1);
        var state = Map.of("base_revision", revision + 1, "ystate", "BA==", "state_only", true);
        assertThat(exchange(issues + "/store", state, 200).get("mentions").isEmpty()).isTrue();
        assertThat(exchange(issues, null, 200).get("content").asText()).isEqualTo(content);
    }

    @Test
    void concurrentSnapshotsAtOneBaseCannotBothCommit() throws Exception {
        var left = request(docs + "/store", Map.of("base_revision", 1, "content", "left", "ystate", "AQ=="));
        var right = request(docs + "/store", Map.of("base_revision", 1, "content", "right", "ystate", "Ag=="));
        var a = http.sendAsync(left, HttpResponse.BodyHandlers.ofString());
        var b = http.sendAsync(right, HttpResponse.BodyHandlers.ofString());
        assertThat(List.of(a.join().statusCode(), b.join().statusCode())).containsExactlyInAnyOrder(200, 409);
        boolean first = a.join().statusCode() == 200;
        var response = exchange(docs, null, 200);
        assertThat(response.get("revision").asInt()).isEqualTo(2);
        assertThat(response.get("content").asText()).isEqualTo(first ? "left" : "right");
        assertThat(response.get("ystate").asText()).isEqualTo(first ? "AQ==" : "Ag==");
    }

    @Test
    void invalidStoresDoNotModifyEitherSnapshot() throws Exception {
        for (String endpoint : List.of(docs, issues)) {
            var before = exchange(endpoint, null, 200);
            String store = endpoint + "/store";
            exchange(store, new byte[]{'{'}, 400);
            exchange(store, Map.of("ystate", "!!"), 400);
            exchange(store, Map.of("ystate", "AQ==", "contributors", List.of(Map.of("type", "agent", "id", "bad"))), 400);
            JsonNode failure = exchange(store, Map.of("base_revision", before.get("revision"), "ystate", "AA==",
                    "content", "😀".repeat(65_537)), 413);
            assertThat(failure.get("code").asText()).isEqualTo("field_too_long");
            assertThat(failure.get("actual_chars").asInt()).isEqualTo(65_537);
            assertThat(exchange(endpoint, null, 200)).isEqualTo(before);
        }
        exchange(docs + "/store", Map.of("ystate", "AA==", "action", "restore"), 400);
        var tooLarge = exchange(docs + "/store", new byte[(16 << 20) + 1], 413);
        assertThat(tooLarge.get("error").asText()).isEqualTo("request body too large");
    }
}
