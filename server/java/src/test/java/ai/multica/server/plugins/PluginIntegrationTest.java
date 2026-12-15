package ai.multica.server.plugins;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.UuidV7;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workers.CronJob;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "ACCESS_ALLOWED_EMAILS=",
        "JWT_SECRET=plugin-integration-test-key", "FF_PLUGINS_V1=true", "MULTICA_CLOUD_URL=", "MULTICA_PLUGIN_DIR=",
        "MULTICA_PLUGIN_SURFACE_ORIGIN=https://plugins.example.test",
        "MULTICA_PLUGIN_SECRET_KEY=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class PluginIntegrationTest {
    private static final String BRIDGE = "/api/plugin-bridge/v1";
    private static final List<String> SCOPES = List.of("issues:read", "issues:write", "comments:read", "comments:write",
            "tasks:read", "storage:user", "storage:workspace", "net:example.com");
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired SessionTokens sessions;
    @Autowired PluginCallbackTokens callbacks;
    @Autowired Environment env;
    @Autowired JdbcClient client;
    @Autowired PluginActionService actions;
    @Autowired @Qualifier("pluginHookScheduleDispatch") CronJob job;
    @MockBean PluginOutboundClient outbound;

    private final UUID ws = UuidV7.next();
    private final UUID owner = UuidV7.next();
    private final UUID issue = UuidV7.next();
    private final String root = "/api/workspaces/" + ws + "/plugins";
    private String bearer;
    private String installation;
    private String path;
    private String packageId;

    @BeforeEach
    void fixture() {
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Plugin', ?, 'PLG')", ws, "plg-" + ws);
        bearer = member(owner, "owner");
        jdbc.update("""
                INSERT INTO issue (id, workspace_id, number, title, status, priority, creator_type, creator_id)
                VALUES (?, ?, 1, 'First', 'in_progress', 'medium', 'member', ?)
                """, issue, ws, owner);
    }

    private String member(UUID id, String role) {
        String email = id + "@example.test";
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, ?, ?)", id, role, email);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)", ws, id, role);
        return "Bearer " + sessions.issue(id, email, role);
    }

    private JsonNode exchange(MockHttpServletRequestBuilder request, int expected) throws Exception {
        var response = mvc.perform(request).andReturn().getResponse();
        if (response.getStatus() != expected) {
            String detail = response.getContentType() != null && response.getContentType().contains("json")
                    ? json.readTree(response.getContentAsByteArray()).path("error").asText() : "";
            assertThat(response.getStatus()).as("Request failed %s", detail).isEqualTo(expected);
        }
        return json.readTree(response.getContentAsByteArray());
    }

    private MockHttpServletRequestBuilder auth(MockHttpServletRequestBuilder request) {
        return request.header("Authorization", bearer);
    }

    private MockHttpServletRequestBuilder bridge(MockHttpServletRequestBuilder request) {
        return auth(request).header(PluginActionService.INSTALLATION_HEADER, installation);
    }

    private byte[] archive() throws Exception {
        String manifest = """
                {"manifest_version":1,"key":"com.example.plugin","name":"Panel","version":"1.0.0",
                 "author":{"name":"Example"},"scopes":%s,
                 "config":{"repo":{"type":"string","label":"Repository"},"token":{"type":"secret","label":"Token"},
                    "heartbeat_credential":{"type":"secret","label":"Credential"}},
                 "contributes":{"surfaces":[{"key":"hello","type":"issue_panel","name":"Hello","entry":"ui/main.js"}],
                   "hooks":[{"key":"heartbeat","name":"Heartbeat","description":"Periodic heartbeat",
                      "triggers":["schedule","manual","agent","event"],"events":["issue.status_changed"],
                      "schedule":{"cron":"0 6 * * *","timezone":"UTC"},
                      "transport":{"type":"http","url":"https://example.com/hooks/heartbeat"}},
                     {"key":"tools","name":"Tools","description":"Workspace tools","triggers":["agent"],
                      "transport":{"type":"mcp","url":"https://example.com/mcp"}}]}}
                """.formatted(json.writeValueAsString(SCOPES));
        var buffer = new ByteArrayOutputStream();
        try (var zip = new ZipOutputStream(buffer)) {
            zip.putNextEntry(new ZipEntry("multica.plugin.json"));
            zip.write(manifest.getBytes(StandardCharsets.UTF_8));
            zip.putNextEntry(new ZipEntry("ui/main.js"));
            zip.write("console.log('v1');".getBytes(StandardCharsets.UTF_8));
        }
        return buffer.toByteArray();
    }

    private void install() throws Exception {
        var bundle = new MockMultipartFile("bundle", "plugin.zip", "application/zip", archive());
        JsonNode published = exchange(auth(multipart(root + "/packages").file(bundle)), 201);
        packageId = published.get("id").asText();
        String version = published.at("/versions/0/id").asText();
        var preview = exchange(auth(post(root + "/preview").content(json.writeValueAsBytes(Map.of("version_id", version)))), 200);
        assertThat(preview.get("version_id").asText()).isEqualTo(version);
        exchange(auth(post(root).content(json.writeValueAsBytes(Map.of("version_id", version, "granted_scopes", List.of())))), 409);
        var installed = exchange(auth(post(root).content(json.writeValueAsBytes(
                Map.of("version_id", version, "granted_scopes", SCOPES)))), 201);
        installation = installed.get("id").asText();
        path = root + "/" + installation;
        assertThat(installed.path("enabled").asBoolean()).isTrue();
        assertThat(installed.at("/hooks/0/schedule/next_run_at").asText()).isNotBlank();
    }

    @Test
    void lifecycleBindsTheSurfaceToTheEnabledInstallationAndDedicatedOrigin() throws Exception {
        install();
        exchange(auth(get(root + "/packages")), 200);
        exchange(auth(delete(root + "/packages/" + packageId)), 409);
        exchange(auth(get(path + "/invocations")), 200);
        exchange(auth(get(path + "/mcp/missing/tools")), 404);
        exchange(auth(put(path + "/mcp/missing/tools").content("{}")), 404);
        String user = member(UuidV7.next(), "member");
        var launch = exchange(get(path + "/surfaces/hello/launch").header("Authorization", user), 200);
        String surface = URI.create(launch.path("url").asText()).getRawPath();
        String host = "plugins.example.test";
        mvc.perform(get(surface)).andExpect(status().isNotFound());
        mvc.perform(get(surface).header("Host", host).header("Cookie", "session=synthetic")).andExpect(status().isBadRequest());
        mvc.perform(auth(get(surface).header("Host", host))).andExpect(status().isBadRequest());
        mvc.perform(auth(get(root).header("Host", host))).andExpect(status().isNotFound());
        var response = mvc.perform(get(surface).header("Host", host)).andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "private, no-store")).andReturn().getResponse();
        assertThat(response.getHeaders("Content-Security-Policy")).hasSize(1);
        assertThat(response.getContentAsString()).contains("multica-surface-code", launch.path("bridge_token").asText());
        exchange(auth(post(path + "/disable")), 200);
        mvc.perform(get(surface).header("Host", host)).andExpect(status().isNotFound());
        exchange(auth(post(path + "/enable")), 200);
        exchange(auth(delete(path)), 204);
        exchange(auth(delete(root + "/packages/" + packageId)), 204);
        assertThat(exchange(auth(get(root)), 200).path("plugins").size()).isZero();
    }

    @Test
    void malformedBundlesRolesAndInstallationBindingAreCheckedBeforeMutation() throws Exception {
        exchange(auth(post(root + "/packages").content("{}")), 413);
        exchange(auth(multipart(root + "/packages").file("other", new byte[1])), 400);
        var large = new MockMultipartFile("bundle", "plugin.zip", "application/zip",
                new byte[PluginContract.MAX_BUNDLE_SIZE + 1]);
        exchange(auth(multipart(root + "/packages").file(large)), 413);
        exchange(auth(post(root + "/packages/local").content("{}")), 400);
        install();
        String user = member(UuidV7.next(), "member");
        String guest = member(UuidV7.next(), "guest");
        exchange(get(root).header("Authorization", user), 200);
        exchange(get(root + "/packages").header("Authorization", user), 403);
        exchange(post(path + "/token").header("Authorization", user), 403);
        exchange(get(root).header("Authorization", guest), 403);
        exchange(auth(get(BRIDGE + "/context")), 400);
        var denied = exchange(get(BRIDGE + "/context").header("Authorization", guest)
                .header(PluginActionService.INSTALLATION_HEADER, installation), 403);
        assertThat(denied.get("code").asText()).isEqualTo("guest_not_allowed");
        UUID other = UuidV7.next();
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Other', ?, 'OTH')", other, "oth-" + other);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')", other, owner);
        exchange(auth(post("/api/workspaces/" + other + "/plugins/" + installation + "/token")), 404);
        var context = exchange(bridge(get(BRIDGE + "/context").header("X-Workspace-ID", other)), 200);
        assertThat(context.at("/workspace/id").asText()).isEqualTo(ws.toString());
    }

    @Test
    void issueRevisionsCommentAuthorsAndStorageAreSharedAcrossTransports() throws Exception {
        install();
        String token = "Bearer " + exchange(auth(post(path + "/token")), 200).get("token").asText();
        var context = exchange(get("/v1/context").header("Authorization", token).param("issue_id", "PLG-1"), 200);
        assertThat(context.at("/issue/id").asText()).isEqualTo(issue.toString());
        assertThat(context.get("actor").asText()).isEqualTo("plugin");
        var result = mvc.perform(bridge(get(BRIDGE + "/issues/PLG-1"))).andExpect(status().isOk()).andReturn().getResponse();
        String etag = result.getHeader("ETag");
        assertThat(etag).isNotBlank();
        var changed = exchange(patch("/v1/issues/" + issue).header("Authorization", token)
                .header("If-Match", etag).content("{\"title\":\"Updated\"}"), 200);
        assertThat(changed.path("title").asText()).isEqualTo("Updated");
        var conflict = exchange(bridge(patch(BRIDGE + "/issues/PLG-1").header("If-Match", etag)
                .content("{\"title\":\"Stale\"}")), 409);
        assertThat(conflict.get("code").asText()).isEqualTo("revision_conflict");
        String comments = "/issues/PLG-1/comments";
        var first = exchange(post("/v1" + comments).header("Authorization", token).content("{\"content\":\"First\"}"), 201);
        assertThat(first.get("author_type").asText()).isEqualTo("plugin");
        var reply = exchange(bridge(post(BRIDGE + comments).content(json.writeValueAsBytes(
                Map.of("content", "Reply", "parent_id", first.get("id").asText())))), 201);
        assertThat(reply.get("author_id").asText()).isEqualTo(owner.toString());
        assertThat(exchange(bridge(get(BRIDGE + comments)), 200).path("comments").size()).isEqualTo(2);
        exchange(bridge(post(BRIDGE + comments).content(new byte[PluginActionService.COMMENT_BODY_MAX_BYTES + 1])), 413);
        exchange(bridge(get(BRIDGE + "/tasks/" + UuidV7.next() + "/messages")), 404);
        exchange(put("/v1/storage/workspace/topic").header("Authorization", token).content("{\"value\":\"note\"}"), 204);
        assertThat(exchange(bridge(get(BRIDGE + "/storage/workspace/topic")), 200).path("value").asText()).isEqualTo("note");
        exchange(bridge(delete(BRIDGE + "/storage/workspace/topic")), 204);
        exchange(get("/v1/storage/workspace/topic").header("Authorization", token), 404);
        var userOnly = exchange(get("/v1/storage/user").header("Authorization", token), 403);
        assertThat(userOnly.get("code").asText()).isEqualTo("member_required");
        exchange(bridge(put(BRIDGE + "/storage/user/topic").content("{\"value\":\"mine\"}")), 204);
        assertThat(exchange(bridge(get(BRIDGE + "/storage/user")), 200).at("/keys/0/key").asText()).isEqualTo("topic");
        exchange(auth(delete(path + "/token")), 204);
        exchange(get("/v1/context").header("Authorization", token), 403);
    }

    @Test
    void memberCallbacksAreIssueBoundAndRecheckCurrentMembership() throws Exception {
        install();
        UUID other = UuidV7.next();
        jdbc.update("""
                INSERT INTO issue (id, workspace_id, number, title, status, priority, creator_type, creator_id)
                VALUES (?, ?, 2, 'Other', 'in_progress', 'medium', 'member', ?)
                """, other, ws, owner);
        String callback = callbacks.issue(UUID.fromString(installation), ws, "heartbeat", "manual",
                new PluginCallbackTokens.HookActor("member", owner), issue);
        try {
            String auth = "Bearer " + callback;
            exchange(get("/v1/issues/" + issue).header("Authorization", auth), 200);
            exchange(get("/v1/issues/" + other).header("Authorization", auth), 404);
            jdbc.update("UPDATE member SET role = 'guest' WHERE workspace_id = ? AND user_id = ?", ws, owner);
            mvc.perform(get("/v1/context").header("Authorization", auth)).andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.code").value("guest_not_allowed"));
            jdbc.update("DELETE FROM member WHERE workspace_id = ? AND user_id = ?", ws, owner);
            mvc.perform(get("/v1/context").header("Authorization", auth)).andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.code").value("actor_membership_revoked"));
        } finally {
            callbacks.revoke(callback);
        }
        exchange(get("/v1/context").header("Authorization", "Bearer " + callback), 403);
    }

    @Test
    void onlyManualOrUiHooksUseTheBridgeAndSecretsStayOffTheWire() throws Exception {
        install();
        String hook = BRIDGE + "/hooks/heartbeat";
        var installationBody = exchange(auth(put(path + "/config").content("""
                {"values":{"repo":"example","token":"synthetic-value"}}
                """)), 200);
        assertThat(installationBody.toString()).doesNotContain("synthetic-value");
        assertThat(installationBody.at("/configured_secrets/0").asText()).isEqualTo("token");
        exchange(bridge(post(hook).content("{\"trigger\":\"schedule\"}")), 400);
        when(outbound.postHookJson(eq("https://example.com/hooks/heartbeat"), any(), any(), any(), any()))
                .thenAnswer(invocation -> {
                    JsonNode sent = json.readTree((byte[]) invocation.getArgument(3));
                    assertThat(sent.toString()).doesNotContain("synthetic-value");
                    assertThat(sent.at("/config/repo").asText()).isEqualTo("example");
                    assertThat(sent.at("/actor/id").asText()).isEqualTo(owner.toString());
                    assertThat(callbacks.resolve(sent.path("callback_token").asText()).issueId()).isEqualTo(issue);
                    return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                });
        var result = exchange(bridge(post(hook).content("{\"trigger\":\"manual\",\"issue_id\":\"PLG-1\"}")), 200);
        assertThat(result.at("/output/ok").asBoolean()).isTrue();
        assertThat(exchange(auth(get(path + "/invocations")), 200).at("/invocations/0/status").asText()).isEqualTo("ok");
    }

    @Test
    void mcpApprovalPinsTheDiscoveredSchemaAndCanBeWithdrawn() throws Exception {
        install();
        var uri = path + "/mcp/tools/tools";
        var original = new PluginOutboundClient.RemoteMcpTool("read", "Read", json.readTree("{}"), "sha256:one", null);
        var revised = new PluginOutboundClient.RemoteMcpTool("read", "Read", json.readTree("{}"), "sha256:two", null);
        when(outbound.discoverMcpTools("https://example.com/mcp", List.of("example.com"), Map.of()))
                .thenReturn(List.of(original));
        assertThat(exchange(auth(get(uri)), 200).at("/tools/0/approved").asBoolean()).isFalse();
        exchange(auth(put(uri).content("{\"tools\":[\"missing\"]}")), 400);
        exchange(auth(put(uri).content("{\"tools\":[\"read\"]}")), 200);
        assertThat(exchange(auth(get(uri)), 200).at("/tools/0/approved").asBoolean()).isTrue();
        when(outbound.discoverMcpTools("https://example.com/mcp", List.of("example.com"), Map.of()))
                .thenReturn(List.of(revised));
        assertThat(exchange(auth(get(uri)), 200).at("/tools/0/drifted").asBoolean()).isTrue();
        exchange(auth(put(uri).content("{\"tools\":[]}")), 200);
        assertThat(exchange(auth(get(uri)), 200).at("/tools/0/approved").asBoolean()).isFalse();
    }

    @Test
    void daemonToolUsesTaskOwnershipAndTheSameSignedCallbackContract() throws Exception {
        install();
        var runtime = UuidV7.next();
        var agent = UuidV7.next();
        var task = UuidV7.next();
        jdbc.update("""
                INSERT INTO agent_runtime (id, workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, ?, 'Plugin Runtime', 'cloud', 'isolated_test', 'online', ?)
                """, runtime, ws, owner);
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status)
                VALUES (?, ?, 'Plugin Agent', 'cloud', ?, ?, 'idle')
                """, agent, ws, runtime, owner);
        jdbc.update("""
                INSERT INTO agent_task_queue (id, agent_id, runtime_id, issue_id, status, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, ?, 'running', ?, ?)
                """, task, agent, runtime, issue, owner, owner);
        var other = member(UuidV7.next(), "member");
        String hooks = "/api/daemon/tasks/" + task + "/plugin-hooks";
        String credential = "/api/daemon/tasks/" + task + "/plugin-mcp/plugin:" + installation + ":heartbeat/credential";
        var request = json.writeValueAsBytes(Map.of("installation_id", installation, "hook_key", "heartbeat",
                "input", Map.of("example", true)));
        exchange(post(hooks).header("Authorization", other).content(request), 404);
        exchange(get(credential).header("Authorization", other), 404);
        exchange(auth(put(path + "/config").content("""
                {"values":{"heartbeat_credential":"synthetic-credential","repo":"example"}}
                """)), 200);
        var grant = exchange(auth(get(credential)), 200);
        assertThat(grant.path("credential_header").asText()).isEqualTo("Authorization");
        assertThat(grant.path("credential").asText()).isEqualTo("synthetic-credential");
        var tokens = new ArrayList<String>();
        when(outbound.postHookJson(eq("https://example.com/hooks/heartbeat"), any(), any(), any(), any()))
                .thenAnswer(invocation -> {
                    byte[] body = invocation.getArgument(3);
                    Map<String, String> headers = invocation.getArgument(2);
                    PluginCrypto.verifyHookSignature(PluginCrypto.hookSigningSecret(new byte[32], UUID.fromString(installation)),
                            headers.get("X-Multica-Timestamp"), body, headers.get("X-Multica-Signature"), Instant.now());
                    JsonNode sent = json.readTree(body);
                    assertThat(sent.at("/actor/type").asText()).isEqualTo("agent");
                    assertThat(sent.at("/actor/id").asText()).isEqualTo(agent.toString());
                    assertThat(sent.at("/config/repo").asText()).isEqualTo("example");
                    assertThat(sent.toString()).doesNotContain("synthetic-credential");
                    String callback = "Bearer " + sent.get("callback_token").asText();
                    tokens.add(callback);
                    var context = exchange(get("/v1/context").header("Authorization", callback), 200);
                    assertThat(context.path("actor").asText()).isEqualTo("plugin");
                    return "{}".getBytes(StandardCharsets.UTF_8);
                });
        assertThat(exchange(auth(post(hooks).content(request)), 200).path("status").asText()).isEqualTo("ok");
        assertThat(tokens).hasSize(1);
        exchange(get("/v1/context").header("Authorization", tokens.getFirst()), 403);
    }

    @Test
    void eventDeliveryIsIssueScopedAndUsesTheInstallationIdentity() throws Exception {
        install();
        var event = new WorkspaceEvent(ws, "issue:updated", "member", owner,
                Map.of("issue", Map.of("id", issue), "status_changed", true));
        var tokens = new ArrayList<String>();
        when(outbound.postHookJson(eq("https://example.com/hooks/heartbeat"), any(), any(), any(), any()))
                .thenAnswer(invocation -> {
                    JsonNode sent = json.readTree((byte[]) invocation.getArgument(3));
                    assertThat(sent.at("/actor/type").asText()).isEqualTo("plugin");
                    assertThat(sent.at("/actor/id").asText()).isEqualTo(installation);
                    assertThat(sent.at("/trigger").asText()).isEqualTo("event");
                    assertThat(sent.at("/event_type").asText()).isEqualTo("issue.status_changed");
                    assertThat(sent.at("/input/issue/id").asText()).isEqualTo(issue.toString());
                    String callback = "Bearer " + sent.get("callback_token").asText();
                    tokens.add(callback);
                    exchange(get("/v1/issues/" + issue).header("Authorization", callback), 200);
                    exchange(get("/v1/issues/" + UuidV7.next()).header("Authorization", callback), 404);
                    return null;
                });
        var dispatcher = new PluginEventDispatcher(env, client, actions, json);
        try {
            var types = PluginEventDispatcher.eventTypes(event);
            assertThat(types).containsExactly("issue.updated", "issue.status_changed");
            types.forEach(type -> dispatcher.dispatch(type, event));
            exchange(auth(post(path + "/disable")), 200);
            dispatcher.dispatch("issue.status_changed", event);
            assertThat(tokens).hasSize(1);
            exchange(get("/v1/context").header("Authorization", tokens.getFirst()), 403);
            var log = exchange(auth(get(path + "/invocations")), 200);
            assertThat(log.at("/invocations/0/event_type").asText()).isEqualTo("issue.status_changed");
        } finally {
            dispatcher.stop();
        }
    }

    @Test
    void aScheduleIsSerialAcrossRetriesAndRotatesGenerationAfterReactivation() throws Exception {
        install();
        var activated = Instant.parse("2025-01-01T00:00:00Z");
        var now = Instant.parse("2025-01-03T06:01:00Z");
        var due = Instant.parse("2025-01-03T06:00:00Z");
        var scope = jdbc.queryForObject("""
                UPDATE plugin_hook_schedule SET activated_at = ?, next_run_at = NULL
                WHERE installation_id = ? AND workspace_id = ? RETURNING id || ':' || generation
                """, (rs, i) -> new CronJob.Scope("plugin_hook_schedule", rs.getString(1)), Timestamp.from(activated),
                UUID.fromString(installation), ws);
        var plan = job.planner().plans(now, s -> Optional.empty()).stream()
                .filter(p -> p.scope().equals(scope)).findFirst().orElseThrow();
        assertThat(plan.time()).isEqualTo(due);
        var messages = new ArrayList<JsonNode>();
        when(outbound.postHookJson(eq("https://example.com/hooks/heartbeat"), any(), any(), any(), any()))
                .thenAnswer(invocation -> {
                    JsonNode sent = json.readTree((byte[]) invocation.getArgument(3));
                    messages.add(sent);
                    assertThat(sent.at("/actor/type").asText()).isEqualTo("plugin");
                    assertThat(sent.at("/actor/id").asText()).isEqualTo(installation);
                    assertThat(sent.at("/schedule/planned_at").asText()).isEqualTo(due.toString());
                    assertThat(callbacks.resolve(sent.get("callback_token").asText()).actor().type()).isEqualTo("plugin");
                    if (messages.size() == 1) {
                        throw PluginException.unavailable("temporary failure");
                    }
                    return null;
                });
        assertThatThrownBy(() -> job.handler().execute(new CronJob.Run(plan, 1, "test", () -> {})))
                .isInstanceOf(PluginException.class);
        var running = new CronJob.Latest(due, "RUNNING", 1, 3, null);
        var failed = new CronJob.Latest(due, "FAILED", 1, 3, now.plusSeconds(30));
        assertThat(job.planner().plans(now, s -> Optional.of(running))).doesNotContain(plan);
        assertThat(job.planner().plans(now, s -> Optional.of(failed))).doesNotContain(plan);
        assertThat(job.planner().plans(now.plusSeconds(30), s -> Optional.of(failed))).contains(plan);
        var result = job.handler().execute(new CronJob.Run(plan, 2, "test", () -> {}));
        assertThat(result.rows()).isOne();
        assertThat(result.details().get("coalesced_occurrences")).isEqualTo(2);
        assertThat(messages).hasSize(2);
        String deliveryId = messages.getFirst().get("delivery_id").asText();
        assertThat(deliveryId).startsWith("psd_").hasSize(68);
        assertThat(messages.getLast().get("delivery_id").asText()).isEqualTo(deliveryId);
        assertThat(messages.getLast().get("attempt").asInt()).isEqualTo(2);
        assertThat(messages.getLast().get("invocation_id")).isNotEqualTo(messages.getFirst().get("invocation_id"));
        assertThat(jdbc.queryForObject("SELECT next_run_at FROM plugin_hook_schedule WHERE installation_id = ?",
                Timestamp.class, UUID.fromString(installation)).toInstant()).isEqualTo(due.plusSeconds(86400));
        assertThat(jdbc.queryForList("""
                SELECT attempt FROM plugin_invocation WHERE installation_id = ? AND delivery_id = ? AND planned_at = ?
                ORDER BY attempt
                """, Integer.class, UUID.fromString(installation), deliveryId, Timestamp.from(due))).containsExactly(1, 2);
        jdbc.update("""
                INSERT INTO plugin_invocation (installation_id, workspace_id, hook_key, trigger, status, attempt, latency_ms)
                SELECT ?, ?, 'heartbeat', 'schedule', 'failed', 1, 0 FROM generate_series(1, 5)
                """, UUID.fromString(installation), ws);
        var next = new CronJob.Plan(scope, due.plusSeconds(86400));
        var skipped = job.handler().execute(new CronJob.Run(next, 1, "test", () -> {}));
        assertThat(skipped.details().get("skipped_reason")).isEqualTo("circuit_open");
        exchange(auth(post(path + "/disable")), 200);
        exchange(auth(post(path + "/enable")), 200);
        var stale = job.handler().execute(new CronJob.Run(next, 1, "test", () -> {}));
        assertThat(stale.details().get("skipped_reason")).isEqualTo("schedule_generation_changed");
        assertThat(messages).hasSize(2);
    }
}
