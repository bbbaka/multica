package ai.multica.server.daemon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ai.multica.server.channels.GitHubAndVcsService;
import ai.multica.server.daemon.QoderJournal.Run;
import ai.multica.server.daemon.RuntimeManagementService.QoderStoredSettings;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class QoderBridgeTest {
    private final ObjectMapper json = new ObjectMapper().findAndRegisterModules()
            .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    private final UUID workspace = UUID.randomUUID();
    private final String runtime = UUID.randomUUID().toString();
    private final List<Call> calls = new CopyOnWriteArrayList<>();
    private final QoderConnections store = mock(QoderConnections.class);
    private final GitHubAndVcsService github = mock(GitHubAndVcsService.class);
    private final HttpClient http = HttpClient.newHttpClient();
    private final QoderConnections.Target target = new QoderConnections.Target(workspace, 1);
    private volatile Function<Call, Reply> handler = call -> new Reply(404, Map.of());
    private HttpServer server;
    private String base;
    private QoderSession session;

    record Call(String method, String path, String query, Headers headers, String body) {}
    record Reply(int code, Object body) {}

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                var uri = exchange.getRequestURI();
                var call = new Call(exchange.getRequestMethod(), uri.getPath(), uri.getRawQuery(),
                        exchange.getRequestHeaders(), new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                if (uri.getPath().equals("/api/daemon/heartbeat")) {
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                calls.add(call);
                Reply reply = handler.apply(call);
                if (reply.code() == 302) exchange.getResponseHeaders().set("Location", reply.body().toString());
                byte[] data = reply.body() instanceof byte[] bytes ? bytes : json.writeValueAsBytes(reply.body());
                exchange.sendResponseHeaders(reply.code(), data.length);
                exchange.getResponseBody().write(data);
            }
        });
        server.start();
        base = "http://127.0.0.1:" + server.getAddress().getPort();
        var settings = new QoderStoredSettings("Qoder", base + "/provider", "env_one", "provider-test",
                Map.of("https://github.com/team/example", "repository-test"), "daemon-test", 1, 15);
        var state = QoderJournal.read(json, "", workspace, settings);
        state.runtimeId = runtime;
        when(store.load(target)).thenReturn(new QoderConnections.Snapshot(settings, state));
        when(store.local(base, workspace, "daemon-test")).thenReturn(new QoderApi(http, json, base, "daemon-test", workspace));
        when(store.remote(settings)).thenReturn(new QoderApi(http, json, settings.base_url(), "provider-test", null));
        when(store.acquire(workspace, 1, true)).thenReturn(
                new QoderConnections.Lease(workspace, 1, Timestamp.from(Instant.now().plusSeconds(45))));
        session = new QoderSession(store, target, base);
    }

    @AfterEach
    void stop() {
        if (server != null) server.stop(0);
        http.close();
    }

    private Run run() {
        var run = new Run();
        run.taskId = UUID.randomUUID().toString();
        run.taskToken = "mat_fixture";
        run.agentId = "agent_one";
        run.deadline = Instant.now().plusSeconds(3600);
        run.phase = "prepared";
        run.prompt = "example";
        session.state.runs.add(run);
        return run;
    }

    @Test
    void storageRedirectsAndAbsoluteUrlsNeverReceiveProviderOrTaskCredentials() {
        handler = request -> request.path().equals("/relative") ? new Reply(302, base + "/signed")
                : new Reply(200, new byte[32]);
        assertThat(session.local.download("/relative", 32)).hasSize(32);
        assertThat(session.remote.download(base + "/absolute", 32)).hasSize(32);
        assertThatThrownBy(() -> session.local.download(base + "/large", 31))
                .isInstanceOfSatisfying(QoderApi.Failure.class, error -> assertThat(error.code).isEqualTo("response_too_large"));
        assertThatThrownBy(() -> session.local.download("//invalid.test/file", 10)).isInstanceOf(QoderApi.Failure.class);
        assertThat(calls).extracting(Call::path).containsExactly("/relative", "/signed", "/absolute", "/large");
        assertThat(calls.getFirst().headers().getFirst("Authorization")).isEqualTo("Bearer daemon-test");
        assertThat(calls.getFirst().headers().getFirst("X-Workspace-ID")).isEqualTo(workspace.toString());
        assertThat(calls.subList(1, calls.size())).allSatisfy(call -> {
            assertThat(call.headers().getFirst("Authorization")).isNull();
            assertThat(call.headers().getFirst("X-Workspace-ID")).isNull();
        });
    }

    @Test
    void inputFilesUseUniqueSafeMountsAndImagesStayInTheMessage() throws Exception {
        byte[] png = Base64.getDecoder().decode(
                "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=");
        handler = call -> switch (call.path()) {
            case "/provider/files" -> new Reply(200, Map.of("id", "file_one"));
            case "/image" -> new Reply(200, png);
            case "/missing", "/api/attachments/deleted" -> new Reply(404, Map.of());
            default -> new Reply(200, "bytes".getBytes(StandardCharsets.UTF_8));
        };
        Run run = run();
        JsonNode files = json.readTree("""
                [{"filename":"a/b.txt","download_url":"/first"},
                 {"filename":"a/b.txt","download_url":"/second"},
                 {"filename":"pic.png","content_type":"image/png; name=pic","download_url":"/image"},
                 {"filename":"bad.jpeg","content_type":"image/jpeg","download_url":"/text"},
                 {"filename":"large","size_bytes":5242881,"download_url":"/missing"}]
                """);
        var prompt = new StringBuilder();
        QoderAttachments.append(session, run, prompt, files, false);
        assertThat(run.files).hasSize(2);
        assertThat(run.files.getFirst().path("mount_path").asText()).isEqualTo("/data/attachments/a_b.txt");
        assertThat(run.files.getLast().path("mount_path").asText()).isEqualTo("/data/attachments/a_b-2.txt");
        assertThat(run.images).hasSize(1);
        assertThat(run.images.getFirst().path("data").binaryValue()).isEqualTo(png);
        assertThat(prompt.toString()).contains("bad.jpeg (unreadable image)", "large (file too large)");
        assertThat(calls).extracting(Call::path).doesNotContain("/missing");
        assertThat(calls.getFirst().headers().getFirst("Authorization")).isEqualTo("Bearer mat_fixture");
        assertThat(calls.get(1).headers().getFirst("Authorization")).isEqualTo("Bearer provider-test");
        assertThat(calls.get(1).body()).contains("filename=\"a_b.txt\"", "bytes", "name=\"name\"");
        QoderAttachments.append(session, run, prompt, json.readTree("""
                [{"id":"deleted","filename":"gone.txt"}]
                """), true);
        assertThat(prompt.toString()).contains("gone.txt (deleted)");
    }

    @Test
    void replyFilesAreSessionScopedAndNeverReplayAnUnconfirmedUpload() throws Exception {
        Run run = run();
        run.reply = json.createObjectNode().put("locale", "fr-CA");
        run.sessionId = "s1";
        run.phase = "final";
        run.outcome = "completed";
        for (String id : List.of("other", "unconfirmed", "unconfirmed", "ok", "retry", "restarted")) {
            QoderReplyFiles.add(run, json.createObjectNode().put("file_id", id).put("original_filename", id + "*.md"));
        }
        assertThat(run.reply.path("delivered")).hasSize(5);
        handler = call -> switch (call.path()) {
            case "/provider/files/other" -> new Reply(200, Map.of("scope", Map.of("id", "s2")));
            case "/provider/files/retry" -> new Reply(503, Map.of());
            case "/provider/files/ok", "/provider/files/unconfirmed" -> new Reply(200, Map.of("scope", Map.of("id", "s1")));
            case "/provider/files/ok/content", "/provider/files/unconfirmed/content" -> new Reply(200, Map.of("url", base + "/object"));
            case "/object" -> new Reply(200, new byte[]{1, 2, 3});
            case "/api/upload-file" -> call.body().contains("unconfirmed")
                    ? new Reply(503, Map.of()) : new Reply(200, Map.of("id", "a1"));
            default -> new Reply(404, Map.of());
        };
        Runnable step = () -> session.poll(() -> QoderReplyFiles.attachOne(session, run));
        step.run();
        step.run();
        step.run();
        assertThatThrownBy(step::run).isInstanceOf(QoderApi.Failure.class);
        assertThatThrownBy(step::run).isInstanceOf(QoderApi.Failure.class);
        step.run();
        assertThat(run.hasPendingFiles()).isTrue();
        run.taskToken = "";
        step.run();
        assertThat(run.hasPendingFiles()).isFalse();
        assertThat(run.reply.path("skipped")).hasSize(4);
        assertThat(calls).extracting(Call::path).doesNotContain("/provider/files/other/content", "/provider/files/restarted");
        assertThat(calls.stream().filter(c -> c.path().equals("/api/upload-file")).toList()).hasSize(2).allSatisfy(call -> {
            assertThat(call.body()).contains("name=\"task_id\"", run.taskId);
            assertThat(call.headers().getFirst("Authorization")).isEqualTo("Bearer mat_fixture");
        });
        for (String language : List.of("fr-CA", "zh-CN", "zh-Hant-TW", "ja", "ko")) {
            run.reply.put("locale", language);
            assertThat(QoderReplyFiles.output(run)).contains("other\\*.md").doesNotContain("not attached", "could not be confirmed");
        }
        run.reply.put("locale", "en");
        assertThat(QoderReplyFiles.output(run)).contains("after 3 attempts", "restarted", "delivery could not be confirmed");
    }
}
