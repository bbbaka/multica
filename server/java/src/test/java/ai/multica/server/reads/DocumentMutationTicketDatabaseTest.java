package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=local-ticket-test", "ACCESS_ALLOWED_EMAILS=", "CLOUDFRONT_KEY_PAIR_ID=",
        "COLLAB_INTERNAL_URL=http://127.0.0.1:1", "COLLAB_SECRET=local-collaboration-test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class DocumentMutationTicketDatabaseTest extends IssueListFixture {
    @Autowired ApplicationContext context;
    private static HttpServer service;
    private static final ConcurrentLinkedQueue<Reply> replies = new ConcurrentLinkedQueue<>();
    private static final ConcurrentLinkedQueue<Call> calls = new ConcurrentLinkedQueue<>();
    private record Reply(int status, String body) {}
    private record Call(String path, boolean authenticated, byte[] body) {}

    @DynamicPropertySource
    static void localCollaboration(DynamicPropertyRegistry registry) throws IOException {
        service = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        service.createContext("/", exchange -> {
            try (exchange) {
                calls.add(new Call(exchange.getRequestURI().getPath(),
                        "local-collaboration-test".equals(exchange.getRequestHeaders().getFirst("X-Collab-Secret"))
                                && exchange.getRequestHeaders().getFirst("Authorization") == null
                                && exchange.getRequestHeaders().getFirst("Cookie") == null,
                        exchange.getRequestBody().readAllBytes()));
                Reply reply = replies.poll();
                if (reply == null) {
                    reply = new Reply(403, "{}");
                }
                byte[] body = reply.body().getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(reply.status(), body.length);
                exchange.getResponseBody().write(body);
            }
        });
        service.start();
        registry.add("COLLAB_INTERNAL_URL", () -> "http://127.0.0.1:" + service.getAddress().getPort() + "/instance/");
    }

    @AfterAll
    static void stop() {
        if (service != null) {
            service.stop(0);
        }
    }

    private JsonNode capture(String id, String operation) throws IOException {
        var call = calls.remove();
        assertThat(call.path()).isEqualTo("/instance/internal/documents/doc:" + id + "/" + operation);
        assertThat(call.authenticated()).isTrue();
        return json.readTree(call.body());
    }

    private JsonNode ticket(UUID doc, String body, int code) throws Exception {
        return response(post("/api/docs/" + doc + "/collab-ticket").contentType("application/json").content(body), code);
    }

    @Test
    void liveWritesCarryStoredBasesAndConsultTheServiceBeforeLocalPersistence() throws Exception {
        replies.clear();
        calls.clear();
        var created = response(post("/api/docs").contentType("application/json")
                .content("{\"title\":\"First\",\"content\":\"One\"}"), 201);
        String id = created.required("id").asText();
        String path = "/api/docs/" + id;
        jdbc.update("UPDATE doc SET revision=2, content='Two' WHERE id=?", UUID.fromString(id));
        replies.add(new Reply(409, """
                {"status":"conflict","revision":3,"content":"Current","conflicts":[{"current":"Two","incoming":"Mine"}]}
                """));
        var conflict = response(patch(path).contentType("application/json")
                .content("{\"base_revision\":1,\"content\":\"Mine\"}"), 409);
        assertThat(conflict.required("code").asText()).isEqualTo("doc_merge_conflict");
        assertThat(conflict.requiredAt("/conflicts/0/current").asText()).isEqualTo("Two");
        var write = capture(id, "write");
        assertThat(write.requiredAt("/actor/id").asText()).isEqualTo(user.toString());
        assertThat(write.required("base_content").asText()).isEqualTo("One");
        assertThat(write.required("base_revision").asInt()).isOne();
        assertThat(write.required("content").asText()).isEqualTo("Mine");
        assertThat(write.has("title")).isFalse();
        replies.add(new Reply(409, "{\"status\":\"stale\",\"revision\":4}"));
        var stale = response(patch(path).contentType("application/json")
                .content("{\"base_revision\":2,\"action\":\"restore\",\"action_ref\":1}"), 409);
        assertThat(stale.required("actual_revision").asInt()).isEqualTo(4);
        assertThat(stale.required("code").asText()).isEqualTo("revision_conflict");
        assertThat(capture(id, "write").required("content").asText()).isEqualTo("One");
        var edits = "{\"edits\":[{\"old_text\":\"One\",\"new_text\":\"New\"}]}";
        replies.add(new Reply(409, """
                {"status":"edit_failed","revision":3,"content":"Two","failure":{"index":0,"reason":"not_found"}}
                """));
        var failure = response(post(path + "/edits").contentType("application/json").content(edits), 409);
        assertThat(failure.required("code").asText()).isEqualTo("doc_edit_failed");
        assertThat(failure.required("content").asText()).isEqualTo("Two");
        assertThat(capture(id, "edit").requiredAt("/edits/0/new_text").asText()).isEqualTo("New");
        replies.add(new Reply(413, "{\"status\":\"too_large\"}"));
        assertThat(response(post(path + "/edits").contentType("application/json").content(edits), 413)
                .required("code").asText()).isEqualTo("field_too_long");
        capture(id, "edit");
        replies.add(new Reply(403, "{}"));
        String update = "{\"base_revision\":2,\"title\":\"Changed\"}";
        response(patch(path).contentType("application/json").content(update), 500);
        assertThat(capture(id, "write").has("base_content")).isFalse();
        assertThat(response(get(path), 200).required("title").asText()).isEqualTo("First");
        assertThat(calls).isEmpty();
        replies.add(new Reply(200, "{\"status\":\"ok\",\"revision\":2,\"merged\":true}"));
        var merged = response(patch(path).contentType("application/json").content(update), 200);
        assertThat(merged.required("merged").asBoolean()).isTrue();
        assertThat(merged.required("title").asText()).isEqualTo("First");
        capture(id, "write");
        replies.add(new Reply(503, "{}"));
        var saved = response(patch(path).contentType("application/json").content(update), 200);
        assertThat(saved.required("title").asText()).isEqualTo("Changed");
        assertThat(saved.required("revision").asInt()).isEqualTo(3);
        capture(id, "write");
        replies.add(new Reply(200, "{\"loaded\":true}"));
        response(get(path).queryParam("flush", "true"), 200);
        assertThat(capture(id, "flush").isEmpty()).isTrue();
        jdbc.update("UPDATE doc_revision SET content=repeat('X',65537) WHERE doc_id=? AND revision=1", UUID.fromString(id));
        var old = response(patch(path).contentType("application/json")
                .content("{\"base_revision\":1,\"content\":\"Mine\"}"), 409);
        assertThat(old.required("code").asText()).isEqualTo("revision_conflict");
        jdbc.update("UPDATE doc SET content=repeat('X',65537) WHERE id=?", UUID.fromString(id));
        response(get(path).queryParam("flush", "true"), 200);
        response(patch(path).contentType("application/json").content("{\"base_revision\":3,\"content\":\"Short\"}"), 200);
        assertThat(calls).isEmpty();
    }

    @Test
    void ticketsBindTheHumanAndCurrentRevisionAndLiveConfigurationUsesTheService() throws Exception {
        assertThat(context.getBean(DocumentMutationCollaboration.class).enabled()).isTrue();
        UUID id = jdbc.queryForObject("""
                INSERT INTO doc(workspace_id,title,content,visibility,owner_id,
                                created_by_type,created_by_id,updated_by_type,updated_by_id)
                VALUES (?, 'Guide', 'Hello', 'private', ?, 'member', ?, 'member', ?) RETURNING id
                """, UUID.class, workspace, user, user, user);
        jdbc.update("INSERT INTO doc_collab_state(doc_id,workspace_id,ystate,revision) VALUES (?, ?, ?, 1)",
                id, workspace, new byte[]{1, 2, 3});
        var result = ticket(id, "{\"state\":true}", 200);
        assertThat(result.required("enabled").asBoolean()).isTrue();
        assertThat(result.required("state").asText()).isEqualTo("AQID");
        String token = result.required("token").asText();
        var data = json.readTree(Base64.getUrlDecoder().decode(token.split("\\.")[0]));
        assertThat(data.required("d").asText()).isEqualTo("doc:" + id);
        assertThat(data.required("w").asText()).isEqualTo(workspace.toString());
        assertThat(data.required("i").asText()).isEqualTo(user.toString());
        assertThat(data.required("n").asText()).isEqualTo("Reader");
        assertThat(data.required("t").asText()).isEqualTo("member");
        assertThat(data.required("ro").asBoolean()).isFalse();
        var issued = Instant.ofEpochMilli(data.required("iat").asLong());
        assertThat(data.required("exp").asLong()).isEqualTo(issued.getEpochSecond() + 300);
        assertThat(token).isEqualTo(DocumentMutationTicket.sign("local-collaboration-test", "doc:" + id,
                workspace.toString(), "member", user.toString(), "Reader", issued));
        assertThat(ticket(id, "", 200).has("state")).isFalse();
        jdbc.update("UPDATE doc_collab_state SET revision=2 WHERE doc_id=?", id);
        assertThat(ticket(id, "{\"state\":true}", 200).has("state")).isFalse();
        jdbc.update("UPDATE doc SET content=repeat('X',65537) WHERE id=?", id);
        assertThat(ticket(id, "", 409).required("code").asText()).isEqualTo("doc_too_large_for_live");
        jdbc.update("UPDATE doc SET owner_id=? WHERE id=?", UUID.randomUUID(), id);
        ticket(id, "", 404);
    }
}
