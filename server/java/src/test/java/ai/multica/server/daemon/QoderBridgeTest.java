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

    private void step() {
        var execution = new QoderExecution(session, github, json);
        session.poll(execution::step);
    }

    private void restart() throws Exception {
        var state = QoderJournal.read(json, json.writeValueAsString(session.state), workspace, session.settings);
        when(store.load(target)).thenReturn(new QoderConnections.Snapshot(session.settings, state));
        session = new QoderSession(store, target, base);
    }

    private Reply task(Call call) {
        if (call.path().endsWith("/status")) return new Reply(200, Map.of("status", "running"));
        if (call.path().endsWith("/tasks/claim") || call.path().startsWith("/api/daemon/tasks/")) {
            return new Reply(200, Map.of());
        }
        return new Reply(404, Map.of());
    }

    private List<Call> posts(String suffix) {
        return calls.stream().filter(c -> c.method().equals("POST") && c.path().endsWith(suffix)).toList();
    }

    private Map<String, ?> textEvent(String id, String type, String value) {
        return Map.of("id", id, "type", type, "content", List.of(Map.of("type", "text", "text", value)));
    }

    private Map<String, ?> idle() {
        return Map.of("id", "end", "type", "session.status_idle", "stop_reason", Map.of("type", "end_turn"));
    }

    @Test
    void ambiguousSessionCreationIsNeverRepeatedAfterRestart() throws Exception {
        Run first = run();
        handler = call -> call.path().equals("/provider/sessions") ? new Reply(503, Map.of()) : task(call);
        assertThatThrownBy(this::step).isInstanceOf(QoderApi.Failure.class);
        assertThat(first.phase).isEqualTo("creating");
        restart();
        step();
        assertThat(session.state.runs).isEmpty();
        assertThat(posts("/provider/sessions")).hasSize(1);
        assertThat(posts("/fail")).hasSize(1);
        assertThat(posts("/fail").getFirst().body()).contains("creation was not confirmed", "qoder_cloud_execution");
        assertThat(posts("/complete")).isEmpty();
    }

    @Test
    void unconfirmedMessageIsRecoveredFromEventsAndNeverResent() throws Exception {
        var run = run();
        run.resources.add(QoderResources.repository("https://github.com/team/example", "refs/heads/topic"));
        handler = call -> switch (call.path()) {
            case "/provider/sessions" -> new Reply(200, Map.of("id", "s1"));
            case "/provider/sessions/s1/events" -> call.method().equals("POST")
                    ? new Reply(502, Map.of()) : new Reply(200, Map.of("data", List.of(
                            textEvent("e0", "agent.message", "older output"), textEvent("e1", "user.message", "example"),
                            Map.of("type", "agent.tool_use", "id", "e2", "name", "test", "input", Map.of("a", 1)),
                            Map.of("type", "agent.mcp_tool_result", "id", "e3", "tool_use_id", "e2"),
                            Map.of("type", "session.error", "id", "e4", "error", Map.of("message", "retry",
                                    "retry_status", Map.of("type", "retrying"))),
                            Map.of("type", "span.model_request_end", "id", "e5", "model_usage", Map.of("credits", 0.3)),
                            textEvent("e6", "agent.message", "final"), idle())));
            case "/provider/sessions/s1" -> new Reply(200, Map.of("usage", Map.of("total_credits", 0.75)));
            default -> task(call);
        };
        assertThatThrownBy(this::step).isInstanceOf(QoderApi.Failure.class);
        assertThat(run.phase).isEqualTo("sending");
        assertThat(json.writeValueAsString(session.state)).doesNotContain("mat_fixture", "repository-test");
        var create = json.readTree(posts("/provider/sessions").getFirst().body());
        assertThat(create.path("resources").get(0).path("authorization_token").asText()).isEqualTo("repository-test");
        assertThat(create.path("metadata").path("multica_workspace_id").asText()).isEqualTo(workspace.toString());
        restart();
        step();
        assertThat(session.state.runs).isEmpty();
        assertThat(posts("/events")).hasSize(1);
        assertThat(posts("/messages")).hasSize(4);
        for (int i = 0; i < 4; i++) {
            var message = json.readTree(posts("/messages").get(i).body()).path("messages").get(0);
            assertThat(message.path("seq").asInt()).isEqualTo(i + 1);
            assertThat(message.path("idempotency_key").asText()).isEqualTo("qoder:" + List.of("e2", "e3", "e4", "e6").get(i));
        }
        assertThat(posts("/messages").get(1).body()).contains("call_id", "e2");
        assertThat(posts("/usage").getFirst().body()).contains("750000");
        assertThat(posts("/complete")).hasSize(1);
        assertThat(posts("/complete").getFirst().body()).contains("final", "s1").doesNotContain("older output");
    }

    @Test
    void continuationUsesResourceFingerprintLimitsHistoryAndBillsOnlyNewUsage() throws Exception {
        Run run = run();
        run.priorSessionId = "prior";
        var auth = new QoderResources(session, github).authorize(run.resources);
        handler = call -> switch (call.path()) {
            case "/provider/sessions/prior" -> new Reply(200, Map.of(
                    "status", "idle", "agent", Map.of("id", "agent_one"), "environment_id", "env_one",
                    "metadata", Map.of("multica_resources", auth.fingerprint()),
                    "usage", Map.of("total_credits", run.started ? 4.5 : 4.25)));
            case "/provider/sessions/prior/events" -> {
                if (call.method().equals("POST")) yield new Reply(200, Map.of());
                if (call.query().contains("desc")) yield new Reply(200, Map.of("data", List.of(Map.of("id", "base"))));
                if (call.query().contains("after_id=base")) yield new Reply(200, Map.of("data", List.of(
                        textEvent("first", "user.message", "example"), textEvent("next", "agent.message", "one")),
                        "has_more", true, "next_page", "page one"));
                yield new Reply(200, Map.of("data", List.of(textEvent("next", "agent.message", "one"),
                        textEvent("last", "agent.message", "two"), idle())));
            }
            default -> task(call);
        };
        step();
        assertThat(run.continued).isTrue();
        assertThat(run.page).isEqualTo("page one");
        step();
        assertThat(calls).anyMatch(call -> call.query() != null && call.query().contains("page=page+one"));
        assertThat(posts("/provider/sessions")).isEmpty();
        assertThat(posts("/events")).hasSize(1);
        assertThat(posts("/messages")).hasSize(2);
        assertThat(posts("/complete").getFirst().body()).contains("two");
        assertThat(posts("/usage").getFirst().body()).contains("250000");
    }

    @Test
    void deniedOrRateLimitedSubmissionsPreserveTheCorrectRetryBoundary() {
        Run run = run();
        handler = call -> switch (call.path()) {
            case "/provider/sessions" -> new Reply(429, Map.of());
            default -> task(call);
        };
        step();
        assertThat(run.phase).isEqualTo("prepared");
        assertThat(run.retryAt).isAfter(Instant.now());
        step();
        assertThat(posts("/provider/sessions")).hasSize(1);
        run.retryAt = Instant.EPOCH;
        handler = call -> switch (call.path()) {
            case "/provider/sessions" -> new Reply(200, Map.of("id", "s1"));
            case "/provider/sessions/s1/events" -> new Reply(429, Map.of());
            default -> task(call);
        };
        step();
        assertThat(run.phase).isEqualTo("created");
        assertThat(run.submissionDeadline).isNull();
        run.retryAt = Instant.EPOCH;
        handler = call -> call.path().endsWith("/events") ? new Reply(400, Map.of()) : task(call);
        step();
        assertThat(posts("/provider/sessions")).hasSize(2);
        assertThat(posts("/events")).hasSize(2);
        assertThat(posts("/fail").getFirst().body()).contains("rejected the task message");
        assertThat(session.state.runs).isEmpty();
    }

    @Test
    void cancellationIsRecheckedBeforeTransferringAReplyFile() {
        Run run = run();
        run.sessionId = "s1";
        run.reply = json.createObjectNode();
        run.phase = "final";
        run.outcome = "completed";
        QoderReplyFiles.add(run, json.createObjectNode().put("file_id", "file"));
        var execution = new QoderExecution(session, github, json);
        handler = this::task;
        session.poll(execution::step);
        assertThat(run.hasPendingFiles()).isTrue();
        handler = call -> call.path().endsWith("/status") ? new Reply(200, Map.of("status", "cancelled")) : task(call);
        session.poll(execution::step);
        assertThat(posts("/cancel-ack")).hasSize(1);
        assertThat(posts("/complete")).isEmpty();
        assertThat(calls).noneMatch(call -> call.path().contains("/files/"));
        assertThat(session.state.runs).isEmpty();
    }

    @Test
    void channelNoticesRespectRoomLanguageAndPersonalPreferencesOnlyForDirectMessages() {
        assertThat(DaemonTaskPayloadHydrator.noticeLocale("", "", " ja ", "en")).isEqualTo("ja");
        assertThat(DaemonTaskPayloadHydrator.noticeLocale("dingtalk", "group", "ko", "en")).isEqualTo("zh-Hans");
        assertThat(DaemonTaskPayloadHydrator.noticeLocale("wecom", "group", "fr", "en")).isEqualTo("en");
        assertThat(DaemonTaskPayloadHydrator.noticeLocale("lark", "p2p", "fr", "en")).isEqualTo("fr");
        assertThat(DaemonTaskPayloadHydrator.noticeLocale("lark", "p2p", "  ", "en")).isEqualTo("zh-Hans");
        assertThat(DaemonTaskPayloadHydrator.noticeLocale("slack", "group", "fr", "en")).isEqualTo("en");
    }

    private com.fasterxml.jackson.databind.node.ObjectNode claim(Run run) {
        var task = json.createObjectNode().put("id", run.taskId).put("runtime_id", runtime)
                .put("workspace_id", workspace.toString()).put("auth_token", run.taskToken);
        task.putObject("agent").put("id", "agent-local").putObject("runtime_config").put("qoder_agent_id", "agent_one");
        return task;
    }

    @Test
    void quickCreateRetainsUserChoicesAndRecognizesOnlyRetriedDuplicates() throws Exception {
        Run run = run();
        var task = claim(run).put("quick_create_prompt", "Organize output").put("quick_create_priority", "low")
                .put("parent_issue_id", "parent").put("squad_id", "team").put("project_id", "p");
        task.putObject("quick_create_source_context").put("content", "prior");
        new QoderPrompt(session, new QoderResources(session, github)).prepare(run, task);
        assertThat(run.prompt).contains("read-only historical background", "Organize output", "prior");
        run.output = "Here is the issue\n{\"title\":\" Output \",\"description\":\"Summary\",\"priority\":\"urgent\"}\n";
        run.phase = "final";
        run.outcome = "completed";
        var actions = new QoderActions(session, json);
        handler = call -> new Reply(503, Map.of());
        assertThatThrownBy(() -> session.poll(() -> actions.quickIssue(run))).isInstanceOf(QoderApi.Failure.class);
        assertThat(run.quickCreate.path("submitted").asBoolean()).isTrue();
        handler = call -> new Reply(409, Map.of("code", "active_duplicate_issue"));
        session.poll(() -> actions.quickIssue(run));
        assertThat(run.output).isEqualTo("Created issue: Output");
        session.poll(() -> actions.quickIssue(run));
        assertThat(posts("/api/issues")).hasSize(2);
        var body = json.readTree(calls.getFirst().body());
        assertThat(body.path("origin_id").asText()).isEqualTo(run.taskId);
        assertThat(body.path("priority").asText()).isEqualTo("low");
        assertThat(body.path("parent_issue_id").asText()).isEqualTo("parent");
        assertThat(body.path("assignee_type").asText()).isEqualTo("squad");
        assertThat(body.path("assignee_id").asText()).isEqualTo("team");
        run.quickCreate.remove(List.of("submitted", "created"));
        run.output = "{\"title\":\"Another\"}";
        assertThatThrownBy(() -> session.poll(() -> actions.quickIssue(run)))
                .isInstanceOf(QoderSession.Rejected.class).hasMessageContaining("409");
        restart();
        var restored = session.state.runs.getFirst();
        assertThatThrownBy(() -> session.poll(() -> new QoderActions(session, json).quickIssue(restored)))
                .isInstanceOf(QoderSession.Rejected.class).hasMessageContaining("check whether it was created");
        assertThat(posts("/api/issues")).hasSize(3);
    }

    @Test
    void leaderRetriesOnlyTheRateLimitedEvaluationAndReportsBlockedTargets() throws Exception {
        Run run = run();
        run.leader = json.createObjectNode().put("issue_id", "target").put("trigger_comment_id", "parent");
        run.output = "**OUTCOME**: action\n**REASON**: delegate\n[@Ada](mention://agent/ae-123) please check";
        run.phase = "final";
        run.outcome = "completed";
        var actions = new QoderActions(session, json);
        handler = call -> call.path().endsWith("/comments")
                ? new Reply(200, Map.of("trigger_outcomes", List.of(Map.of("status", "blocked",
                        "target_type", "agent", "target_id", "ae-123", "reason_code", "offline"))))
                : new Reply(429, Map.of());
        assertThatThrownBy(() -> session.poll(() -> actions.leader(run))).isInstanceOf(QoderApi.Failure.class);
        handler = call -> new Reply(200, Map.of());
        session.poll(() -> actions.leader(run));
        assertThat(run.leader.path("recorded").asBoolean()).isTrue();
        assertThat(run.outcome).isEqualTo("failed");
        assertThat(run.failure).contains("Ada [ae-123] (offline)", "do not repeat");
        assertThat(posts("/comments")).hasSize(1);
        assertThat(posts("/comments").getFirst().body()).contains("parent_id", "please check").doesNotContain("OUTCOME");
        assertThat(posts("/squad-evaluated")).hasSize(2);
        assertThat(posts("/squad-evaluated").getLast().body()).contains("failed", "offline");
        assertThat(QoderActions.decision("OUTCOME: no_action\nREASON: done\nextra"))
                .isEqualTo(new QoderActions.Decision("no_action", "done", ""));
    }

    @Test
    void missingCredentialOrUnsupportedOverridesNeverReachTheProvider() {
        var prompts = new QoderPrompt(session, new QoderResources(session, github));
        Run run = run();
        var task = claim(run).put("issue_id", "issue").put("auth_token", "daemon-token");
        assertThatThrownBy(() -> prompts.prepare(run, task)).hasMessageContaining("task-scoped");
        task.put("auth_token", "mat_test");
        task.withObject("/agent").put("model", "override");
        assertThatThrownBy(() -> prompts.prepare(run, task)).hasMessageContaining("execution overrides");
        task.withObject("/agent").remove("model");
        task.putArray("remote_mcp_connections").addObject();
        assertThatThrownBy(() -> prompts.prepare(run, task)).hasMessageContaining("runtime MCP tools");
        task.remove("remote_mcp_connections");
        task.put("workspace_id", UUID.randomUUID().toString());
        assertThatThrownBy(() -> prompts.prepare(run, task)).hasMessageContaining("claim identity");
        assertThat(calls).isEmpty();
    }

    @Test
    void expiredAndInterruptedRunsDoNotBlockIndependentClaims() {
        var first = run();
        first.phase = "running";
        first.sessionId = "expired";
        first.deadline = Instant.EPOCH;
        var second = run();
        second.phase = "running";
        second.sessionId = "active";
        second.started = true;
        handler = call -> switch (call.path()) {
            case "/provider/sessions/expired/cancel" -> new Reply(200, Map.of());
            case "/provider/sessions/expired" -> new Reply(200, Map.of("status", "terminated"));
            case "/provider/sessions/active/events" -> new Reply(200, Map.of("data", List.of(idle())));
            default -> call.path().endsWith("/fail") ? new Reply(503, Map.of()) : task(call);
        };
        assertThatThrownBy(this::step).isInstanceOf(QoderApi.Failure.class);
        assertThat(posts("/cancel")).hasSize(1);
        assertThat(posts("/complete").getFirst().path()).contains(second.taskId);
        assertThat(posts("/fail").getFirst().body()).contains("deadline exceeded");
        assertThat(session.state.runs).containsExactly(first);
        assertThat(session.state.cleanup).isEmpty();
    }

    @Test
    void rotatingCredentialsUseInstallationIdentityAndExactRepositoryMatchesAcrossPages() {
        String url = "https://github.com/team/rotating";
        Run run = run();
        run.sessionId = "s1";
        run.phase = "running";
        run.resources.add(QoderResources.repository(url, "main"));
        org.mockito.Mockito.when(github.grantRepository(org.mockito.ArgumentMatchers.eq(workspace),
                org.mockito.ArgumentMatchers.eq("team"), org.mockito.ArgumentMatchers.eq("rotating"),
                org.mockito.ArgumentMatchers.anyLong())).thenReturn(
                        new GitHubAndVcsService.RepositoryGrant(41, "first-value"),
                        new GitHubAndVcsService.RepositoryGrant(41, "second-value"));
        var resources = new QoderResources(session, github);
        var first = resources.authorize(run.resources);
        assertThat(first.fingerprint()).isEqualTo(resources.authorize(run.resources).fingerprint());
        assertThat(first.rotating()).isTrue();
        handler = request -> {
            if (request.method().equals("POST")) return new Reply(200, Map.of());
            if (request.query() == null) return new Reply(200, Map.of("data",
                    List.of(Map.of("type", "github_repository", "id", "wrong", "url", url + "-fork")), "next_page", "2"));
            return new Reply(200, Map.of("data", List.of(
                    Map.of("type", "github_repository", "id", "right", "url", url + ".git"))));
        };
        run.credentialIssuedAt = Instant.now().minusSeconds(46 * 60);
        session.poll(() -> resources.refresh(run));
        assertThat(posts("/resources/right")).hasSize(1);
        assertThat(posts("/resources/right").getFirst().body()).contains("second-value");
        assertThat(posts("/resources/wrong")).isEmpty();
        assertThat(run.resources.getFirst().has("authorization_token")).isFalse();
        session.poll(() -> resources.refresh(run));
        assertThat(posts("/resources/right")).hasSize(1);
    }

    @Test
    void aLostCheckpointStopsThePollBeforeAnyExternalSubmission() {
        Run run = run();
        handler = this::task;
        org.mockito.Mockito.doThrow(new QoderConnections.CheckpointFailure()).when(store)
                .persist(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.same(session.state));
        assertThatThrownBy(this::step).isInstanceOf(QoderConnections.CheckpointFailure.class);
        assertThat(posts("/provider/sessions")).isEmpty();
        assertThat(posts("/events")).isEmpty();
        assertThat(run.phase).isEqualTo("creating");
    }
}
