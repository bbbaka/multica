package ai.multica.server.apps;

import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.Query.LARK;
import static ai.multica.server.apps.AppStore.Query.REMOTE;
import static ai.multica.server.apps.AppStore.values;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.ServerApplication;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.cloud.EntitlementAction;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.EntitlementGate;
import ai.multica.server.cloud.EntitlementReason;
import ai.multica.server.cloud.GateDecision;
import ai.multica.server.cloud.GateName;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpResponse;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(classes = {ServerApplication.class, AppsDatabaseTest.Loopback.class}, properties = {
        "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "ACCESS_ALLOWED_EMAILS=", "JWT_SECRET=local-apps-fixture",
        "MULTICA_JAVA_WORKERS=false", "MULTICA_CLOUD_URL=", "FF_COMPOSIO_MCP_APPS=true",
        "COMPOSIO_API_KEY=fixture", "COMPOSIO_STATE_SECRET=local-state-fixture", "COMPOSIO_CALLBACK_BASE_URL=https://app.example.test",
        "MULTICA_APPS_SECRET_KEY=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class AppsDatabaseTest {
    @TestConfiguration(proxyBeanMethods = false)
    static class Loopback {
        @Bean @Primary
        LocalHttp localAppHttp(AppStore db) {
            return new LocalHttp(db);
        }
    }

    static class LocalHttp extends AppHttp {
        private int port;
        LocalHttp(AppStore db) { super(db); }
        @Override
        HttpResponse<byte[]> send(String method, String url, Map<String, String> headers, byte[] body) {
            return super.send(method, "http://127.0.0.1:" + port + URI.create(url).getRawPath(), headers, body);
        }
    }

    @Autowired LocalHttp http;
    @Autowired MockMvc mvc;
    @Autowired Apps apps;
    @Autowired AppOverlay overlay;
    @Autowired AppStore db;
    @Autowired SessionTokens sessions;
    @Autowired Environment environment;

    private final UUID user = UUID.randomUUID();
    private final UUID ws = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private final UUID task = UUID.randomUUID();
    private final AtomicInteger forwards = new AtomicInteger();
    private final AtomicInteger refreshes = new AtomicInteger();
    private HttpServer provider;
    private String session;
    private String run;

    @BeforeEach
    void setup() throws IOException {
        provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.createContext("/", exchange -> {
            String route = exchange.getRequestURI().getPath();
            String input = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
            String result = switch (route) {
                case "/oauth/v1/device_authorization" -> "{\"device_code\":\"fixture\",\"user_code\":\"abc\"}";
                case "/oauth/v3/token" -> {
                    if (input.contains("refresh_token")) refreshes.incrementAndGet();
                    yield "{\"access_token\":\"fixture-access\",\"refresh_token\":\"fixture-refresh\",\"expires_in\":3600}";
                }
                case "/open-apis/authen/v1/user_info" -> "{\"data\":{\"name\":\"User\"}}";
                case "/open-apis/im/v1/messages" -> {
                    if ("Bearer fixture-access".equals(exchange.getRequestHeaders().getFirst("Authorization"))
                            && !exchange.getRequestHeaders().containsKey("X-Workspace-ID")) forwards.incrementAndGet();
                    yield "{\"code\":0}";
                }
                case "/mcp" -> {
                    JsonNode rpc = db.parse(input);
                    if ("tools/call".equals(rpc.path("method").asText())) forwards.incrementAndGet();
                    yield db.encode(values("jsonrpc", "2.0", "id", rpc.get("id"), "result",
                            Map.of("tools", List.of(Map.of("name", "list_designs")), "content", List.of())));
                }
                default -> "{}";
            };
            byte[] bytes = result.getBytes(UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (exchange) { exchange.getResponseBody().write(bytes); }
        });
        provider.start();
        http.port = provider.getAddress().getPort();
        db.jdbc.sql("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Apps fixture', ?, 'APP')").params(ws, "apps-" + ws).update();
        db.jdbc.sql("INSERT INTO \"user\" (id,name,email) VALUES (?, 'User', ?)").params(user, user + "@example.test").update();
        db.jdbc.sql("INSERT INTO member (workspace_id,user_id,role) VALUES (?,?,'owner')").params(ws, user).update();
        UUID runtime = db.jdbc.sql("""
                INSERT INTO agent_runtime (workspace_id,name,runtime_mode,provider,status,visibility,owner_id)
                VALUES (?,'Fixture','local','codex','online','private',?) RETURNING id
                """).params(ws, user).query(UUID.class).single();
        db.jdbc.sql("""
                INSERT INTO agent (id,workspace_id,name,runtime_mode,runtime_id,owner_id,status)
                VALUES (?,?,'Fixture','local',?,?,'idle')
                """).params(agent, ws, runtime, user).update();
        db.jdbc.sql("""
                INSERT INTO agent_task_queue (id,agent_id,runtime_id,status,originator_user_id,accountable_user_id)
                VALUES (?,?,?,'running',?,?)
                """).params(task, agent, runtime, user, user).update();
        session = sessions.issue(user, user + "@example.test", "User");
        run = overlay.sign(task, Instant.now().plusSeconds(120));
    }

    @AfterEach
    void stop() {
        if (provider != null) provider.stop(0);
    }

    private JsonNode lark(String route, String input, int status) throws Exception {
        var result = mvc.perform(post("/api/apps/lark/" + route).header("X-Workspace-ID", ws)
                        .header("Authorization", "Bearer " + session).contentType("application/json").content(input))
                .andExpect(status().is(status)).andReturn();
        return db.json.readTree(result.getResponse().getContentAsByteArray());
    }

    private void proxy(String target, String path, String credential, int status) throws Exception {
        mvc.perform(post("/api/apps/lark/proxy").header("Authorization", "Bearer " + credential)
                        .header("X-Workspace-ID", ws).header("X-Lark-Proxy-Method", "POST")
                        .header("X-Lark-Proxy-Target", target).header("X-Lark-Proxy-Path", path).content("{}"))
                .andExpect(status().is(status));
    }

    @Test
    void larkSessionIsBoundToRegistrationAndProxyChecksLivePermissionsAndRotatesTokens() throws Exception {
        db.find(APPS, "UpsertAgentApp", ws, agent, "feishu", "personal", "write", user);
        String setup = "{\"app_id\":\"cli_test\",\"app_secret\":\"local-secret\"}";
        lark("manual-app", setup, 200);
        JsonNode begin = lark("auth/begin", "{\"domains\":[\"im\"]}", 200);
        String token = begin.path("session_token").asText();
        assertThat(token).isNotBlank().doesNotContain("local-secret");
        lark("auth/poll", db.encode(values("session_token", token + "x")), 400);
        var response = lark("auth/poll", db.encode(values("session_token", token)), 200);
        assertThat(response.path("status").asText()).isEqualTo("connected");
        assertThat(response.toString()).doesNotContain("fixture-access", "fixture-refresh", "local-secret");
        var row = db.find(LARK, "GetActiveLarkAppConnection", "feishu", "personal", user, ws);
        assertThat(new String(apps.box.open(row.bytes("app_secret")), UTF_8)).isEqualTo("local-secret");
        String target = "https://open.feishu.cn", path = "/open-apis/im/v1/messages";
        proxy(target, path, session, 401);
        proxy("https://example.test", path, run, 403);
        proxy(target, "/open-apis/auth/v3/token", run, 403);
        proxy(target, path, run, 200);
        db.jdbc.sql("UPDATE lark_app_connection SET expires_at=now() WHERE id=?").param(row.id()).update();
        proxy(target, path, run, 200);
        assertThat(refreshes.get()).isEqualTo(1);
        db.find(APPS, "UpsertAppActionRule", ws, "feishu", "send", "block", user, values("owner_user_id", user));
        proxy(target, path, run, 403);
        assertThat(forwards.get()).isEqualTo(2);
        assertThat(db.jdbc.sql("SELECT outcome FROM app_tool_call WHERE task_id=?").param(task).query(String.class).list())
                .containsExactlyInAnyOrder("ok", "ok", "blocked");
    }

    @Test
    void remoteMcpForwardsOnlyAttachedToolsAndSignsOnlyKnownOverlayUrls() throws Exception {
        db.find(APPS, "UpsertAgentApp", ws, agent, "mobbin", "team", "read", user);
        db.find(REMOTE, "UpsertRemoteAppConnection", "mobbin", "team", ws, user, UUID.randomUUID(),
                apps.box.seal("remote-access".getBytes(UTF_8)), null, Timestamp.from(Instant.now().plusSeconds(600)), ws);
        var descriptor = overlay.buildAndSeal(ws, user, agent, user, List.of());
        assertThat(descriptor.sealedOverlayJson()).doesNotContain("mca_", "remote-access");
        var stored = db.parse(descriptor.sealedOverlayJson());
        var authorized = overlay.authorize(task, stored, true);
        String header = authorized.at("/mcpServers/mobbin/headers/Authorization").asText();
        assertThat(overlay.verify(header, Instant.now())).isEqualTo(task);
        assertThat(overlay.authorize(task, stored, false)).isNull();
        var poisoned = db.parse("{\"mcpServers\":{\"multica_apps\":{},\"mobbin\":{\"url\":\"https://example.test/\"}}}");
        assertThat(overlay.authorize(task, poisoned, true).at("/mcpServers/mobbin").isMissingNode()).isTrue();
        String call = "{\"method\":\"tools/call\",\"id\":1,\"params\":{\"name\":\"list_designs\"}}";
        for (boolean attached : List.of(true, false)) {
            if (!attached) db.jdbc.sql("DELETE FROM agent_app WHERE agent_id=?").param(agent).update();
            var result = mvc.perform(post("/api/apps/mcp/mobbin").header("Authorization", header)
                    .contentType("application/json").content(call)).andExpect(status().isOk()).andReturn();
            assertThat(db.json.readTree(result.getResponse().getContentAsByteArray()).at("/result/isError").asBoolean()).isEqualTo(!attached);
        }
        assertThat(forwards.get()).isEqualTo(1);
    }

    @Test
    void quotaIncrementsOnlyOnAdmissionAndRefreshesBeforeRefusal() {
        var client = mock(EntitlementClient.class);
        AppQuota quota = new AppQuota(new Apps(db, client, mock(WorkspaceAccess.class), environment));
        Instant start = Instant.now().minusSeconds(30), end = start.plusSeconds(3600);
        var gate = new EntitlementGate(EntitlementAction.ENFORCE, 1L, start, end, end, null);
        var decision = new GateDecision(gate, EntitlementReason.CACHE_FRESH, false, 1, 1, end);
        when(client.gate(ws, GateName.APP_TOOL_CALLS)).thenReturn(decision);
        when(client.refreshGateNow(ws, GateName.APP_TOOL_CALLS)).thenReturn(decision);
        assertThat(quota.admit(ws).period()).isNotNull();
        assertThat(quota.admit(ws).refusal()).contains("app call limit reached");
        var usage = quota.usage(new ReadContext(user, ws, "owner", "", "", List.of(), false));
        assertThat(usage).containsEntry("used", 1L).containsEntry("reached", true);
    }
}
