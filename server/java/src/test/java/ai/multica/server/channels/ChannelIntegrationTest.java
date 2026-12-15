package ai.multica.server.channels;

import static org.awaitility.Awaitility.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import ai.multica.server.DatabaseReads;
import ai.multica.server.IsolatedTestSchema;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.channels.ChannelCryptoSupport.SecretBox;
import ai.multica.server.channels.GitHubSnapshotRefresh.Address;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.util.UriComponentsBuilder;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=${MULTICA_TEST_REDIS_URL:}", "ACCESS_ALLOWED_EMAILS=",
        "JWT_SECRET=channel-integration-test", "MULTICA_CLOUD_URL=", "MULTICA_JAVA_DOMAIN_LISTENERS=false",
        "MULTICA_APP_URL=https://app.example.test","CHANNEL_WS_LEASE_BACKEND=postgres",
        "MULTICA_LARK_POLL_INTERVAL_MS=50", "MULTICA_WECOM_SOURCE_ID=local",
        "MULTICA_JAVA_WORKERS=false", "MULTICA_VCS_INTEGRATION_ENABLED=true", "MULTICA_WECOM_SCAN_INSTALL_ENABLED=true",
        "GITHUB_APP_SLUG=local", "GITHUB_WEBHOOK_SECRET=fixture", "GITHUB_APP_ID=123",
        "GITHUB_APP_CLIENT_ID=client", "GITHUB_APP_CLIENT_SECRET=local-client"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class ChannelIntegrationTest {
    private static final String KEY = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    private static final ConcurrentLinkedQueue<Call> calls = new ConcurrentLinkedQueue<>();
    private static final ConcurrentLinkedQueue<String> wxUpdates = new ConcurrentLinkedQueue<>();
    private static final ConcurrentLinkedQueue<String> telegramUpdates = new ConcurrentLinkedQueue<>();
    private static final ConcurrentLinkedQueue<String> wxReplies = new ConcurrentLinkedQueue<>();
    private static final ConcurrentLinkedQueue<String> larkPolls = new ConcurrentLinkedQueue<>();
    private record GitHubGrant(int code, String body) {}
    private static final ConcurrentLinkedQueue<GitHubGrant> grants = new ConcurrentLinkedQueue<>();
    private static HttpServer provider;
    private static String base;
    private static volatile String socketUrl = "";
    private static volatile boolean rateLimited;
    private static String pem;
    private static volatile String head = "test-head";
    private static volatile String statusReply;
    private static volatile long installation;
    private static volatile String ownership;

    private record Call(String method, URI target, Headers headers, String body) {
        String path() { return target.getPath(); }
    }

    // No real background jobs run in tests. Drive only the component under test against loopback.
    @TestConfiguration(proxyBeanMethods = false)
    static class ManualQueue {
        @Bean @Primary
        GitHubSnapshotRefresh queue(JdbcClient jdbc) {
            var env = new MockEnvironment().withProperty("GITHUB_APP_ID", "123")
                    .withProperty("GITHUB_APP_PRIVATE_KEY", pem).withProperty("MULTICA_JAVA_WORKERS", "true");
            return new GitHubSnapshotRefresh(jdbc, DatabaseReads.primaryOnly(jdbc), env);
        }
    }

    @DynamicPropertySource
    static void endpoints(DynamicPropertyRegistry properties) throws IOException, GeneralSecurityException {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        pem = "-----BEGIN PRIVATE KEY-----\n" + Base64.getEncoder().encodeToString(
                generator.generateKeyPair().getPrivate().getEncoded()) + "\n-----END PRIVATE KEY-----";
        provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.createContext("/", exchange -> {
            try (exchange) {
                Call call = new Call(exchange.getRequestMethod(), exchange.getRequestURI(), exchange.getRequestHeaders(),
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                calls.add(call);
                if (rateLimited && call.path().startsWith("/conversations.")) {
                    exchange.getResponseHeaders().set("Retry-After", "1");
                    exchange.sendResponseHeaders(429, -1);
                    return;
                }
                if (call.path().equals("/media-redirect")) {
                    exchange.getResponseHeaders().set("Location", "/file/bot123456:dummy_telegram/documents/note.txt");
                    exchange.sendResponseHeaders(302, -1);
                    return;
                }
                if (call.path().endsWith("/access_tokens") && !grants.isEmpty()) {
                    var grant = grants.remove();
                    byte[] body = grant.body().getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(grant.code(), body.length);
                    exchange.getResponseBody().write(body);
                    return;
                }
                String response = reply(call);
                byte[] body = (response == null ? "{}" : response).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(response == null ? 404 : call.path().endsWith("/access_tokens") ? 201 : 200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        provider.start();
        base = "http://127.0.0.1:" + provider.getAddress().getPort();
        for (String name : List.of("GITHUB_API", "GITHUB_OAUTH", "DINGTALK_API", "TELEGRAM_API", "SLACK_API",
                "LARK_ACCOUNTS", "LARK_CALLBACK", "LARK_OPEN", "WEIXIN_API", "WECOM_API")) {
            properties.add("MULTICA_" + name + "_BASE_URL", () -> base);
        }
        properties.add("GITHUB_APP_PRIVATE_KEY", () -> pem);
        properties.add("MULTICA_WECOM_WS_URL", () -> socketUrl.isBlank() ? base + "/wecom" : socketUrl);
        for (String name : List.of("DINGTALK", "WEIXIN", "SLACK", "TELEGRAM", "LARK", "WECOM", "VCS")) {
            properties.add("MULTICA_" + name + "_SECRET_KEY", () -> KEY);
            properties.add("MULTICA_" + name + "_SECRET_KEY_PREVIOUS", () -> "");
        }
    }

    private static String reply(Call call) {
        String path = call.path();
        if (path.equals("/users/local[bot]")) return "{\"id\":23456}";
        if (path.equals("/app/installations/" + installation + "/access_tokens")) {
            return "{\"token\":\"local-installation\",\"permissions\":{\"actions\":\"read\"}}";
        }
        if (path.equals("/user/installations")) {
            String type = switch (ownership) {
                case "owner", "collaborator" -> "User";
                default -> "Organization";
            };
            return """
                    {"installations":[{"id":%d,"account":{"type":"%s","id":%d}}]}
                    """.formatted(installation, type, "owner".equals(ownership) ? 1234567 : 7654321);
        }
        if (path.equals("/user/installations/" + installation + "/repositories")) {
            return switch (ownership) {
                case "empty" -> "{\"total_count\":0,\"repositories\":[]}";
                case "partial" -> "{\"total_count\":1,\"repositories\":[{\"id\":1,\"permissions\":{\"admin\":true}}]}";
                default -> """
                        {"total_count":2,"repositories":[{"id":1,"permissions":{"admin":true}},
                        {"id":%d,"permissions":{"admin":%s}}]}
                        """.formatted("duplicate".equals(ownership) ? 1 : 2, !"read-only".equals(ownership));
            };
        }
        if (path.equals("/installation/repositories")) return "{\"total_count\":2,\"repositories\":[{\"id\":1},{\"id\":2}]}";
        if (path.equals("/app/installations/" + installation)) {
            return "{\"account\":{\"login\":\"tester\",\"type\":\"User\"}}";
        }
        return switch (path) {
            case "/v1.0/oauth2/accessToken" -> "{\"accessToken\":\"success\"}";
            case "/v1.0/robot/messageFiles/download" -> "{\"downloadUrl\":\"" + base + "/media-redirect?token=test\"}";
            case "/v1.0/robot/groups/robots/query" -> """
                    {"chatbotInstanceVOList":[{"robotCode":"other","name":"Other"},{"robotCode":"ding-test","name":"Test Bot"}]}
                    """;
            case "/auth.test" -> "{\"ok\":true,\"team_id\":\"T01\",\"user_id\":\"U01\",\"bot_id\":\"B01\"}";
            case "/bots.info" -> "{\"ok\":true,\"bot\":{\"app_id\":\"A001\"}}";
            case "/apps.connections.open" -> "{\"ok\":true,\"url\":\"" + (socketUrl.isBlank() ? "wss://example.test/" : socketUrl) + "\"}";
            case "/chat.postMessage", "/chat.update" -> "{\"ok\":true,\"ts\":\"15.90\"}";
            case "/conversations.history", "/conversations.replies" -> """
                    {"ok":true,"has_more":true,"messages":[
                      {"ts":"14.20","user":"U01","text":"reply"},
                      {"ts":"13.20","user":"U01","text":"previous context"},
                      {"ts":"12.20","user":"sender","text":"wrong route","metadata":{"event_type":"multica_channel_outbound",
                        "event_payload":{"binding_id":"other"}}},
                      {"ts":"11.20","user":"sender","attachments":[{"title":"Alert","fields":[{"title":"Env","value":"test"}]}],
                        "reply_count":1,"latest_reply":"14.20"},
                      {"ts":"10.20","user":"sender","text":"<@U01> /clear inspect"},
                      {"ts":"9.20","user":"sender","text":"outside context"}
                    ]}
                    """;
            case "/users.info" -> "{\"ok\":true,\"users\":[{\"id\":\"sender\",\"profile\":{\"display_name\":\"Example\"}}]}";
            case "/conversations.info" -> "{\"ok\":true,\"channel\":{\"id\":\"C01\",\"name\":\"news\"}}";
            case "/chat.getPermalink" -> "{\"ok\":true,\"permalink\":\"https://team.slack.com/archives/C01/p1020\"}";
            case "/v1.0/gateway/connections/open" -> "{\"endpoint\":\"" + socketUrl + "\",\"ticket\":\"local\"}";
            case "/v1.0/robot/oToMessages/batchSend" -> "{\"processQueryKey\":\"ding-reply\"}";
            case "/callback/ws/endpoint" -> "{\"code\":0,\"data\":{\"URL\":\"" + socketUrl + "?service_id=7\"}}";
            case "/open-apis/im/v1/messages/om_test/reply" -> "{\"code\":0,\"data\":{\"message_id\":\"om_reply\"}}";
            case "/bot123456:dummy_telegram/getFile" ->
                    "{\"ok\":true,\"result\":{\"file_path\":\"documents/note.txt\"}}";
            case "/file/bot123456:dummy_telegram/documents/note.txt" -> "example document";
            case "/bot123456:dummy_telegram/sendDocument" -> "{\"ok\":true,\"result\":{\"message_id\":91}}";
            case "/bot123456:dummy_telegram/getUpdates" -> telegramUpdates.isEmpty() ?
                    "{\"ok\":true,\"result\":[]}" : telegramUpdates.remove();
            case "/bot123456:dummy_telegram/sendMessage", "/bot123456:dummy_telegram/editMessageText" ->
                    "{\"ok\":true,\"result\":{\"message_id\":90}}";
            case "/ilink/bot/getupdates" -> wxUpdates.isEmpty() ? "{\"ret\":0}" : wxUpdates.remove();
            case "/ilink/bot/sendmessage" -> "{\"ret\":0,\"message_id\":\"sent\"}";
            case "/bot123456:dummy_telegram/getMe" -> "{\"ok\":true,\"result\":{\"username\":\"test_bot\"}}";
            case "/bot123456:dummy_telegram/getWebhookInfo" -> "{\"ok\":true,\"result\":{\"url\":\"\"}}";
            case "/oauth/v1/app/registration" -> {
                if (call.body().contains("action=begin")) yield """
                        {"device_code":"dummy_device","verification_uri_complete":"https://example.test/qr",
                        "expires_in":600,"interval":1}
                        """;
                String reply = larkPolls.poll();
                yield reply != null ? reply : """
                        {"client_id":"lark-fixture","client_secret":"dummy_app_secret","user_info":{"open_id":"lark-id"}}
                        """;
            }
            case "/open-apis/auth/v3/tenant_access_token/internal" -> "{\"tenant_access_token\":\"local\"}";
            case "/open-apis/bot/v3/info" -> "{\"bot\":{\"open_id\":\"open\",\"tenant_key\":\"tenant\"}}";
            case "/ai/qc/generate" -> """
                    {"data":{"scode":"dummy_scan","auth_url":"https://example.test/wecom"}}
                    """;
            case "/ai/qc/query_result" -> """
                    {"data":{"status":"success","bot_info":{"botid":"wx-scan","secret":"dummy_scan_secret"}}}
                    """;
            case "/wecom" -> "{\"errcode\":0}";
            case "/ilink/bot/get_bot_qrcode" -> "{\"qrcode\":\"local-qr\",\"qrcode_img_content\":\"sample://scan\"}";
            case "/ilink/bot/get_qrcode_status" -> !wxReplies.isEmpty() ? wxReplies.remove() : """
                    {"status":"confirmed","bot_token":"dummy_weixin","ilink_bot_id":"bot17","ilink_user_id":"user17"}
                    """;
            case "/api/v1/user" -> "{\"login\":\"tester\"}";
            case "/api/v4/user" -> "{\"username\":\"tester\"}";
            case "/login/oauth/access_token" -> "{\"access_token\":\"local-user\"}";
            case "/user" -> "{\"id\":1234567,\"login\":\"tester\"}";
            case "/applications/client/token", "/installation/token" -> "{}";
            case "/repos/example/sample/pulls/4" -> """
                    {"head":{"sha":"%s"},"mergeable":true,"mergeable_state":"clean"}
                    """.formatted(head);
            case "/repos/example/sample/commits/test-head/check-runs" -> """
                    {"total_count":2,"check_runs":[
                    {"id":10,"name":"old","head_sha":"test-head","status":"completed","conclusion":"cancelled",
                     "app":{"slug":"github-actions"},"check_suite":{"id":10}},
                    {"id":11,"name":"test","head_sha":"test-head","status":"completed","conclusion":"success",
                     "app":{"slug":"github-actions"},"check_suite":{"id":11}}]}
                    """;
            case "/repos/example/sample/commits/test-head/status" -> statusReply;
            case "/repos/example/sample/actions/runs" -> """
                    {"total_count":2,"workflow_runs":[
                    {"id":1,"workflow_id":7,"event":"pull_request","head_sha":"test-head","check_suite_id":10,
                     "status":"completed","conclusion":"cancelled"},
                    {"id":2,"workflow_id":7,"event":"pull_request","head_sha":"test-head","check_suite_id":11,
                     "status":"completed","conclusion":"success"}]}
                    """;
            default -> null;
        };
    }

    @AfterAll
    static void stop() {
        if (provider != null) provider.stop(0);
    }

    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate jdbc;
    @Autowired SessionTokens sessions;
    @Autowired ObjectMapper json;
    @Autowired Environment env;
    @Autowired GitHubSnapshotRefresh queue;
    @Autowired GitHubSnapshotWorker worker;
    @Autowired GitHubAndVcsService github;
    @Autowired ChannelBindingAndPlatformService channels;
    @Autowired LarkInstallSessions lark;
    @Autowired StringRedisTemplate redis;
    @Autowired WecomInstallWorker wecom;
    @Autowired JdbcClient client;
    @Autowired TransactionTemplate tx;
    @Autowired ApplicationEventPublisher events;
    @Autowired ChannelRouter router;
    @Autowired ChannelMediaPromotion promotion;
    @Autowired TelegramProvider telegram;
    @Autowired WeixinProvider weixin;
    @Autowired ChannelTextSender outbound;
    @Autowired ChannelSupervisor supervisor;
    @Autowired org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails database;
    @Autowired SlackProvider slack;
    @Autowired WecomProvider wecomProvider;
    @Autowired DingTalkProvider dingTalk;
    @Autowired LarkProvider feishu;

    private final UUID ws = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private final String workspace = "/api/workspaces/" + ws + "/";
    private String bearer;

    @BeforeEach
    void fixture() {
        grants.clear();
        calls.clear();
        rateLimited = false;
        larkPolls.clear();
        socketUrl = "";
        wxReplies.clear();
        wxUpdates.clear();
        telegramUpdates.clear();
        installation = UUID.randomUUID().getLeastSignificantBits() & Long.MAX_VALUE;
        statusReply = "{\"total_count\":1,\"statuses\":[{\"state\":\"success\",\"context\":\"deploy\"}]}";
        jdbc.update("INSERT INTO workspace (id,name,slug,issue_prefix) VALUES (?, 'Channels', ?, 'CHN')", ws, "ch-" + ws);
        bearer = member(owner, "owner");
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, owner_id, status)
                VALUES (?, ?, 'Channel Agent', 'cloud', ?, 'idle')
                """, agent, ws, owner);
    }

    private String member(UUID id, String role) {
        String email = id + "@example.test";
        jdbc.update("INSERT INTO \"user\" (id,name,email) VALUES (?, ?, ?)", id, role, email);
        jdbc.update("INSERT INTO member (workspace_id,user_id,role) VALUES (?, ?, ?)", ws, id, role);
        return "Bearer " + sessions.issue(id, email, role);
    }

    private MockHttpServletRequestBuilder authorized(MockHttpServletRequestBuilder builder) {
        return builder.header("Authorization", bearer);
    }

    private JsonNode ok(MockHttpServletRequestBuilder builder) throws Exception {
        var exchange = mvc.perform(authorized(builder)).andReturn();
        assertThat(exchange.getResponse().getStatus()).as(exchange.getRequest().getRequestURI()).isEqualTo(200);
        String result = exchange.getResponse().getContentAsString();
        assertThat(result).doesNotContain("dummy_", "xoxb-", "xapp-", "_encrypted");
        return json.readTree(result);
    }

    @Test
    void cryptoAcceptsOnlyGoSecretBoxKeysAndRotatesOldCiphertext() {
        var source = new MockEnvironment().withProperty("KEY", KEY);
        var first = SecretBox.fromEnv(source, "KEY");
        String sealed = first.sealToBase64("sample");
        source.setProperty("KEY_PREVIOUS", KEY);
        source.setProperty("KEY", Base64.getEncoder().encodeToString("A".repeat(32).getBytes(StandardCharsets.UTF_8)));
        assertThat(SecretBox.fromEnv(source, "KEY").openBase64ToString(sealed)).isEqualTo("sample");
        source.setProperty("KEY_PREVIOUS", "malformed");
        assertThat(SecretBox.fromEnv(source, "KEY")).isNull();
        for (String malformed : List.of("x".repeat(32), "0".repeat(64), KEY.substring(0, 43))) {
            assertThat(SecretBox.decodeKey(malformed)).isNull();
        }
    }

    @Test
    void bindingConsumesEachPlatformTokenOnlyOnce() throws Exception {
        for (String platform : List.of("dingtalk", "lark", "slack", "telegram", "wecom")) {
            UUID id = UUID.randomUUID();
            String channel = platform.equals("lark") ? "feishu" : platform;
            String raw = UUID.randomUUID().toString();
            jdbc.update("""
                    INSERT INTO channel_binding_token
                        (token_hash, workspace_id, installation_id, channel_type, channel_user_id, expires_at)
                    VALUES (?, ?, ?, ?, 'channel-user', now() + interval '10 minutes')
                    """, ChannelCryptoSupport.sha256Hex(raw), ws, id, channel);
            String path = "/api/" + platform + "/binding/redeem";
            String body = "{\"token\":\"" + raw + "\"}";
            JsonNode result = ok(post(path).content(body));
            assertThat(result.path("workspace_id").asText()).isEqualTo(ws.toString());
            assertThat(result.path("installation_id").asText()).isEqualTo(id.toString());
            assertThat(result.path(platform.equals("lark") ? "lark_open_id" : platform + "_user_id").asText())
                    .isEqualTo("channel-user");
            assertThat(jdbc.queryForObject("SELECT multica_user_id FROM channel_user_binding WHERE installation_id=?",
                    UUID.class, id)).isEqualTo(owner);
            mvc.perform(authorized(post(path).content(body))).andExpect(status().isGone());
        }
    }

    @Test
    void registerListRevokeAndVerifyProviderAuthentication() throws Exception {
        record Bot(String platform, String input, String configKey, String secret) {}
        for (Bot bot : List.of(
                new Bot("dingtalk", "{\"client_id\":\"dd-test\",\"client_secret\":\"dummy_ding\"}",
                        "app_secret_encrypted", "dummy_ding"),
                new Bot("slack", "{\"bot_token\":\"xoxb-dummy_bot\",\"app_token\":\"xapp-1-A001-dummy_app\"}",
                        "app_token_encrypted", "xapp-1-A001-dummy_app"),
                new Bot("telegram", "{\"bot_token\":\"123456:dummy_telegram\"}",
                        "bot_token_encrypted", "123456:dummy_telegram"),
                new Bot("wecom", "{\"bot_id\":\"wx-test\",\"secret\":\"dummy_wecom\"}",
                        "secret_encrypted", "dummy_wecom"))) {
            String prefix = workspace + bot.platform() + "/";
            String action = bot.platform().equals("telegram") ? "install" : "install/byo";
            JsonNode created = ok(post(prefix + action).param("agent_id", agent.toString()).content(bot.input()));
            UUID id = UUID.fromString(created.path("id").asText());
            String config = jdbc.queryForObject("SELECT config::text FROM channel_installation WHERE id=?", String.class, id);
            assertThat(config).doesNotContain(bot.secret());
            var box = SecretBox.fromEnv(env, "MULTICA_" + bot.platform().toUpperCase(java.util.Locale.ROOT) + "_SECRET_KEY");
            assertThat(box.openBase64ToString(json.readTree(config).path(bot.configKey()).asText())).isEqualTo(bot.secret());
            JsonNode listed = ok(get(prefix + "installations"));
            assertThat(listed.path("installations").get(0).path("agent_id").asText()).isEqualTo(agent.toString());
            mvc.perform(authorized(delete(prefix + "installations/" + id))).andExpect(status().isNoContent());
            assertThat(jdbc.queryForObject("SELECT status FROM channel_installation WHERE id=?", String.class, id))
                    .isEqualTo("revoked");
        }
        assertThat(calls).extracting(Call::path).containsExactly("/v1.0/oauth2/accessToken", "/auth.test",
                "/bots.info", "/apps.connections.open", "/bot123456:dummy_telegram/getMe",
                "/bot123456:dummy_telegram/getWebhookInfo", "/wecom");
        for (Call call : calls) {
            switch (call.path()) {
                case "/v1.0/oauth2/accessToken" -> assertThat(json.readTree(call.body()).path("appSecret").asText())
                        .isEqualTo("dummy_ding");
                case "/auth.test", "/bots.info" -> assertThat(call.headers().getFirst("Authorization"))
                        .isEqualTo("Bearer xoxb-dummy_bot");
                case "/apps.connections.open" -> assertThat(call.headers().getFirst("Authorization"))
                        .isEqualTo("Bearer xapp-1-A001-dummy_app");
                case "/wecom" -> assertThat(json.readTree(call.body()).at("/body/secret").asText()).isEqualTo("dummy_wecom");
            }
        }
    }

    @Test
    void nonOwnerCannotRegisterForAnotherAgentOrManageVcs() throws Exception {
        bearer = member(UUID.randomUUID(), "member");
        for (String path : List.of("dingtalk/install/byo", "slack/install/byo", "telegram/install",
                "wecom/install/byo", "weixin/logins", "vcs/connections")) {
            mvc.perform(authorized(post(workspace + path).param("agent_id", agent.toString()).content("{}")))
                    .andExpect(status().isForbidden());
        }
        mvc.perform(authorized(get(workspace + "github/connect"))).andExpect(status().isForbidden());
        assertThat(calls).isEmpty();
    }

    private boolean hasRedis() {
        return !env.getProperty("REDIS_URL", "").isBlank();
    }

    private void discardLark(String id) {
        if (!hasRedis()) return;
        redis.delete(LarkInstallSessions.PREFIX + id);
        redis.opsForZSet().remove(LarkInstallSessions.DUE, id);
    }

    @Test
    void larkRegionSwitchAndRestartCompleteOnceWithoutLeakingTheDeviceGrant() throws Exception {
        String path = workspace + "lark/install/";
        JsonNode begin = ok(post(path + "begin").param("agent_id", agent.toString()));
        String id = begin.path("session_id").asText();
        String key = LarkInstallSessions.PREFIX + id;
        try {
            assertThat(id).matches("[a-zA-Z0-9_-]{32}");
            assertThat(begin.path("qr_code_url").asText()).contains("from=sdk", "name=Channel+Agent+-+Multica");
            String statusUrl = path + id + "/status";
            assertThat(ok(get(statusUrl)).path("status").asText()).isEqualTo("pending");
            mvc.perform(get(statusUrl).header("Authorization", member(UUID.randomUUID(), "member")))
                    .andExpect(status().isNotFound());
            var box = SecretBox.fromEnv(env, "MULTICA_LARK_SECRET_KEY");
            var recovered = hasRedis() ? new LarkInstallSessions(redis, env) : lark;
            await().until(() -> recovered.due().contains(id));
            var crashed = recovered.claim(id, box);
            assertThat(crashed.job().device()).isEqualTo("dummy_device");
            assertThat(lark.claim(id, box)).isNull();
            if (hasRedis()) {
                assertThat(redis.opsForHash().entries(key).toString()).doesNotContain("dummy_");
                redis.opsForHash().put(key, "d", "0");
                redis.opsForZSet().add(LarkInstallSessions.DUE, id, 0);
            } else {
                assertThat(lark.save(crashed, crashed.job(), box, true)).isTrue();
            }
            var restarted = hasRedis() ? new LarkInstallSessions(redis, env) : recovered;
            await().until(() -> restarted.due().contains(id));
            var service = new ChannelBindingAndPlatformService(client, tx, env, events, restarted);
            larkPolls.add("{\"user_info\":{\"tenant_brand\":\"lark\"}}");
            service.processLarkInstall(id, box);
            lark.finish(id, crashed.lease(), null, "stale", "stale");
            var finished = ok(get(statusUrl));
            assertThat(finished.path("status").asText()).isEqualTo("success");
            assertThat(restarted.due()).doesNotContain(id);
            if (hasRedis()) assertThat(redis.opsForHash().entries(key)).doesNotContainKeys("j", "d", "t");
            UUID installed = UUID.fromString(finished.path("installation_id").asText());
            assertThat(jdbc.queryForObject("""
                    SELECT multica_user_id FROM channel_user_binding
                    WHERE installation_id=? AND channel_user_id='lark-id' AND channel_type='feishu'
                    """, UUID.class, installed)).isEqualTo(owner);
            String config = jdbc.queryForObject("SELECT config::text FROM channel_installation WHERE id=?", String.class, installed);
            assertThat(config).doesNotContain("dummy_");
            assertThat(box.openBase64ToString(json.readTree(config).path("app_secret_encrypted").asText()))
                    .isEqualTo("dummy_app_secret");
            jdbc.update("""
                    UPDATE channel_installation SET config=config || '{"first_message_received_at":"2026-01-01T00:00:00Z"}'::jsonb
                    WHERE id=?
                    """, installed);
            JsonNode listed = ok(get(workspace + "lark/installations")).at("/installations/0");
            assertThat(listed.path("region").asText()).isEqualTo("lark");
            assertThat(listed.path("first_message_received_at").asText()).startsWith("2026-01-01");
            assertThat(calls).extracting(Call::path).containsExactly("/oauth/v1/app/registration",
                    "/oauth/v1/app/registration", "/oauth/v1/app/registration",
                    "/open-apis/auth/v3/tenant_access_token/internal", "/open-apis/bot/v3/info");
            assertThat(calls.stream().toList().getLast().headers().getFirst("Authorization")).isEqualTo("Bearer local");
            mvc.perform(authorized(delete(workspace + "lark/installations/" + installed))).andExpect(status().isNoContent());
        } finally {
            discardLark(id);
        }
    }

    @Test
    void larkRetriesAfterPendingAndRejectsAnUnboundGrant() throws Exception {
        String path = workspace + "lark/install/";
        var box = SecretBox.fromEnv(env, "MULTICA_LARK_SECRET_KEY");
        String id = ok(post(path + "begin").param("agent_id", agent.toString())).path("session_id").asText();
        try {
            larkPolls.add("{\"error\":\"authorization_pending\"}");
            larkPolls.add("{\"client_id\":\"app\",\"client_secret\":\"dummy_secret\"}");
            await().until(() -> lark.due().contains(id));
            channels.processLarkInstall(id, box);
            assertThat(ok(get(path + id + "/status")).path("status").asText()).isEqualTo("pending");
            await().until(() -> lark.due().contains(id));
            channels.processLarkInstall(id, box);
            assertThat(ok(get(path + id + "/status")).path("error_reason").asText()).isEqualTo("lark_protocol_error");
            assertThat(calls).hasSize(3);
            assertThat(ok(get(workspace + "lark/installations")).path("installations")).isEmpty();
        } finally {
            discardLark(id);
        }
    }

    private UUID beginWecomScan() throws Exception {
        String body = mvc.perform(authorized(post(workspace + "wecom/install/begin").param("agent_id", agent.toString())
                        .header("Idempotency-Key", UUID.randomUUID().toString())))
                .andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
        return UUID.fromString(json.readTree(body).path("session_id").asText());
    }

    private WecomInstallWorker.Claim due(WecomInstallWorker worker, UUID id) {
        jdbc.update("UPDATE wecom_install_session SET poll_after=to_timestamp(0) WHERE id=?", id);
        var row = worker.claim();
        assertThat(row.id()).isEqualTo(id);
        return row;
    }

    @Test
    void wecomRestartReclaimsExpiredLeaseAndFencesLateSuccess() throws Exception {
        UUID id = beginWecomScan();
        String path = workspace + "wecom/install/" + id;
        wecom.process(due(wecom, id));
        var pending = ok(get(path));
        assertThat(pending.path("status").asText()).isEqualTo("pending");
        assertThat(pending.path("qr_code_url").asText()).isEqualTo("https://example.test/wecom");
        var stale = due(wecom, id);
        assertThat(stale.encryptedCode()).doesNotContain("dummy_");
        jdbc.update("UPDATE wecom_install_session SET lease_expires_at=now()-interval '1 minute' WHERE id=?", id);
        var restarted = new WecomInstallWorker(client, tx, channels, events, env);
        var active = due(restarted, id);
        assertThat(active.lease()).isNotEqualTo(stale.lease());
        wecom.process(stale);
        assertThat(ok(get(path)).path("status").asText()).isEqualTo("pending");
        assertThat(ok(get(workspace + "wecom/installations")).path("installations")).isEmpty();
        restarted.process(active);
        var finished = ok(get(path));
        assertThat(finished.path("status").asText()).isEqualTo("success");
        var installed = UUID.fromString(finished.path("installation_id").asText());
        assertThat(jdbc.queryForObject("""
                SELECT scode_encrypted IS NULL AND qr_code_url_encrypted IS NULL AND lease_token IS NULL
                FROM wecom_install_session WHERE id=?
                """, Boolean.class, id)).isTrue();
        String config = jdbc.queryForObject("SELECT config::text FROM channel_installation WHERE id=?", String.class, installed);
        assertThat(config).doesNotContain("dummy_").contains("wx-scan");
        assertThat(calls.remove().target().getQuery()).isEqualTo("source=local");
        assertThat(calls.remove().target().getQuery()).isEqualTo("scode=dummy_scan&source=local");
    }

    @Test
    void wecomExpiredQrIsPurgedWithoutContactingTheProvider() throws Exception {
        UUID id = beginWecomScan();
        wecom.process(due(wecom, id));
        jdbc.update("UPDATE wecom_install_session SET expires_at=now()-interval '1 minute' WHERE id=?", id);
        wecom.process(due(wecom, id));
        var failed = ok(get(workspace + "wecom/install/" + id));
        assertThat(failed.path("error_reason").asText()).isEqualTo("expired");
        assertThat(failed.has("qr_code_url")).isFalse();
        assertThat(calls).extracting(Call::path).containsExactly("/ai/qc/generate");
    }

    @Test
    void wecomScanReplayUsesTheSameNoStoreSession() throws Exception {
        String route = workspace + "wecom/install/begin";
        UUID session = null;
        for (int i = 0; i < 2; i++) {
            String body = mvc.perform(authorized(post(route).param("agent_id", agent.toString())
                            .header("Idempotency-Key", "scan")))
                    .andExpect(status().isAccepted()).andExpect(header().string("Cache-Control", "no-store"))
                    .andReturn().getResponse().getContentAsString();
            UUID returned = UUID.fromString(json.readTree(body).path("session_id").asText());
            if (session == null) session = returned;
            else assertThat(returned).isEqualTo(session);
        }
        assertThat(ok(get(workspace + "wecom/install/" + session)).path("status").asText()).isEqualTo("creating");
        assertThat(calls).isEmpty();
    }

    @Test
    void larkRestartAfterDeviceExchangeUsesSavedGrantWithoutRepeatingThePoll() throws Exception {
        String path = workspace + "lark/install/";
        var box = SecretBox.fromEnv(env, "MULTICA_LARK_SECRET_KEY");
        String id = ok(post(path + "begin").param("agent_id", agent.toString())).path("session_id").asText();
        try {
            await().until(() -> lark.due().contains(id));
            var claim = lark.claim(id, box);
            var authorized = claim.job().authorized("lark-saved", "dummy_saved_secret", "installer");
            assertThat(lark.save(claim, authorized, box, !hasRedis())).isTrue();
            if (hasRedis()) {
                String key = LarkInstallSessions.PREFIX + id;
                assertThat(redis.opsForHash().entries(key).toString()).doesNotContain("dummy_", "lark-saved");
                redis.opsForHash().put(key, "d", "0");
                redis.opsForZSet().add(LarkInstallSessions.DUE, id, 0);
            }
            var restored = hasRedis() ? new LarkInstallSessions(redis, env) : lark;
            await().until(() -> restored.due().contains(id));
            var service = new ChannelBindingAndPlatformService(client, tx, env, events, restored);
            service.processLarkInstall(id, box);
            assertThat(ok(get(path + id + "/status")).path("status").asText()).isEqualTo("success");
            assertThat(calls).extracting(Call::path).containsExactly("/oauth/v1/app/registration",
                    "/open-apis/auth/v3/tenant_access_token/internal", "/open-apis/bot/v3/info");
            assertThat(ok(get(workspace + "lark/installations")).at("/installations/0/app_id").asText())
                    .isEqualTo("lark-saved");
        } finally {
            discardLark(id);
        }
    }

    @Test
    void larkWorkerRechecksAuthorizationAfterScan() throws Exception {
        String path = workspace + "lark/install/";
        var box = SecretBox.fromEnv(env, "MULTICA_LARK_SECRET_KEY");
        String id = ok(post(path + "begin").param("agent_id", agent.toString())).path("session_id").asText();
        try {
            jdbc.update("UPDATE agent SET archived_at=now() WHERE id=?", agent);
            await().until(() -> lark.due().contains(id));
            channels.processLarkInstall(id, box);
            assertThat(ok(get(path + id + "/status")).path("error_reason").asText()).isEqualTo("installer_bind_failed");
            assertThat(ok(get(workspace + "lark/installations")).path("installations")).isEmpty();
        } finally {
            discardLark(id);
        }
    }

    private String weixinPollPath() throws Exception {
        var route = workspace + "weixin/logins";
        var login = ok(post(route).param("agent_id", agent.toString()));
        return route + "/" + login.path("id").asText() + "/poll";
    }

    @Test
    void weixinRejectsOffDomainRedirectAndKeepsMatchingAccountAcrossRelogin() throws Exception {
        String poll = weixinPollPath();
        wxReplies.add("{\"status\":\"scaned_but_redirect\",\"redirect_host\":\"invalid.example.test\"}");
        mvc.perform(authorized(post(poll).content("{}"))).andExpect(status().isServiceUnavailable());
        wxReplies.add("{\"status\":\"scaned_but_redirect\",\"redirect_host\":\"region.weixin.qq.com\"}");
        assertThat(ok(post(poll).content("{}")).path("status").asText()).isEqualTo("scaned_but_redirect");
        var confirmed = ok(post(poll).content("{}"));
        assertThat(confirmed.path("status").asText()).isEqualTo("confirmed");
        UUID id = UUID.fromString(confirmed.path("installation_id").asText());
        String config = "SELECT config::text FROM channel_installation WHERE id=?";
        String original = jdbc.queryForObject(config, String.class, id);
        assertThat(original).contains("region.weixin.qq.com");
        poll = weixinPollPath();
        var request = calls.stream().toList().getLast();
        assertThat(json.readTree(request.body()).at("/local_token_list/0").asText()).isEqualTo("dummy_weixin");
        wxReplies.add("{\"status\":\"binded_redirect\"}");
        assertThat(ok(post(poll).content("{}")).path("installation_id").asText()).isEqualTo(id.toString());
        assertThat(jdbc.queryForObject(config, String.class, id)).isEqualTo(original);
        poll = weixinPollPath();
        jdbc.update("UPDATE channel_installation SET config=config || '{\"revision\":2}'::jsonb WHERE id=?", id);
        wxReplies.add("{\"status\":\"binded_redirect\"}");
        mvc.perform(authorized(post(poll).content("{}"))).andExpect(status().isForbidden());
        assertThat(jdbc.queryForObject(config, String.class, id)).contains("revision");
    }

    @Test
    void weixinWillNotReplaceAnotherActiveAccount() throws Exception {
        UUID id = UUID.fromString(ok(post(weixinPollPath()).content("{}")).path("installation_id").asText());
        String path = weixinPollPath();
        wxReplies.add("""
                {"status":"confirmed","bot_token":"dummy_new","ilink_bot_id":"bot18","ilink_user_id":"user18"}
                """);
        mvc.perform(authorized(post(path).content("{}"))).andExpect(status().isConflict());
        assertThat(jdbc.queryForObject("SELECT bot_id FROM weixin_account_state WHERE installation_id=?", String.class, id))
                .isEqualTo("bot17");
    }

    @Test
    void weixinLoginConfirmationCreatesBoundAccountAndRevocationClearsState() throws Exception {
        String route = workspace + "weixin/logins";
        JsonNode login = ok(post(route).param("agent_id", agent.toString()));
        assertThat(login.path("status").asText()).isEqualTo("wait");
        String poll = route + "/" + login.path("id").asText() + "/poll";
        String other = member(UUID.randomUUID(), "member");
        mvc.perform(post(poll).header("Authorization", other).content("{}")).andExpect(status().isNotFound());
        JsonNode confirmed = ok(post(poll).content("{\"verify_code\":\"123\"}"));
        assertThat(confirmed.path("status").asText()).isEqualTo("confirmed");
        UUID id = UUID.fromString(ok(get(workspace + "weixin/installations")).at("/installations/0/id").asText());
        assertThat(jdbc.queryForObject("SELECT bot_id FROM weixin_account_state WHERE installation_id=?", String.class, id))
                .isEqualTo("bot17");
        mvc.perform(authorized(delete(workspace + "weixin/installations/" + id))).andExpect(status().isNoContent());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM weixin_account_state WHERE installation_id=?", Integer.class, id))
                .isZero();
        assertThat(calls).extracting(Call::path).containsExactly("/ilink/bot/get_bot_qrcode", "/ilink/bot/get_qrcode_status");
    }

    @Test
    void githubPersonalOAuthRejectsInvalidStateAndRevokesTemporaryToken() throws Exception {
        String url = ok(get("/api/me/github/connect")).path("url").asText();
        String state = UriComponentsBuilder.fromUri(URI.create(url)).build().getQueryParams().getFirst("state");
        state = java.net.URLDecoder.decode(state, StandardCharsets.UTF_8);
        mvc.perform(get("/api/github/setup").param("state", state + "x").param("code", "code"))
                .andExpect(status().isFound());
        assertThat(calls).isEmpty();
        String result = mvc.perform(get("/api/github/setup").param("state", state).param("code", "code"))
                .andExpect(status().isFound()).andReturn().getResponse().getRedirectedUrl();
        assertThat(result).contains("github_linked=1");
        assertThat(calls).extracting(Call::path).containsExactly("/login/oauth/access_token", "/user", "/applications/client/token");
        assertThat(calls.remove().method()).isEqualTo("POST");
        assertThat(calls.remove().headers().getFirst("Authorization")).isEqualTo("Bearer local-user");
        assertThat(calls.remove().method()).isEqualTo("DELETE");
        String identity = "SELECT github_login FROM \"user\" WHERE id=?";
        assertThat(jdbc.queryForObject(identity, String.class, owner)).isEqualTo("tester");
        ok(delete("/api/me/github"));
        assertThat(jdbc.queryForObject(identity, String.class, owner)).isNull();
    }

    @Test
    void vcsVerifiesProviderTokenAndRotatesOneTimeWebhookSecret() throws Exception {
        for (String name : List.of("gitea", "forgejo", "gitlab")) {
            boolean gitlab = name.equals("gitlab");
            String route = workspace + "vcs/connections";
            String body = json.writeValueAsString(Map.of("provider", name, "instance_url", base, "access_token", "dummy_key"));
            JsonNode connection = ok(post(route).content(body));
            String id = connection.path("id").asText();
            String secret = connection.path("webhook_secret").asText();
            assertThat(secret).hasSize(64);
            Call call = calls.remove();
            assertThat(call.path()).isEqualTo(gitlab ? "/api/v4/user" : "/api/v1/user");
            assertThat(call.headers().getFirst(gitlab ? "PRIVATE-TOKEN" : "Authorization"))
                    .isEqualTo(gitlab ? "dummy_key" : "token dummy_key");
            assertThat(ok(get(route)).toString()).doesNotContain(secret);
            String webhook = "/api/webhooks/vcs/" + id;
            String header = gitlab ? "X-Gitlab-Token" : name.equals("gitea") ? "X-Gitea-Signature" : "X-Forgejo-Signature";
            String sig = gitlab ? secret : ChannelCryptoSupport.hmacSha256Hex(secret, "{}".getBytes(StandardCharsets.UTF_8));
            mvc.perform(post(webhook).header(header, "invalid").content("{}")).andExpect(status().isUnauthorized());
            mvc.perform(post(webhook).header(header, sig).content("{}")).andExpect(status().isAccepted());
            JsonNode rotated = ok(post(route + "/" + id + "/rotate-webhook"));
            assertThat(rotated.path("webhook_secret").asText()).hasSize(64).isNotEqualTo(secret);
            mvc.perform(post(webhook).header(header, sig).content("{}")).andExpect(status().isUnauthorized());
            mvc.perform(authorized(delete(route + "/" + id))).andExpect(status().isNoContent());
            mvc.perform(post(webhook).header(header, sig).content("{}")).andExpect(status().isNotFound());
        }
    }

    private MockHttpServletRequestBuilder hook(String name, String body) {
        return post("/api/webhooks/github").header("X-GitHub-Event", name)
                .header("X-Hub-Signature-256", "sha256=" + ChannelCryptoSupport.hmacSha256Hex(
                        "fixture", body.getBytes(StandardCharsets.UTF_8))).content(body);
    }

    @Test
    void githubWebhookNeedsSignatureAndKeepsInstallationMetadata() throws Exception {
        String body = """
                {"action":"created","installation":{"id":%s,"account":{"login":"demo","type":"User"}}}
                """.formatted(installation);
        mvc.perform(hook("installation", body).content(body + " ")).andExpect(status().isUnauthorized());
        mvc.perform(hook("ping", "{}")).andExpect(status().isOk()).andExpect(jsonPath("$.ok").value("pong"));
        mvc.perform(hook("installation", body)).andExpect(status().isAccepted());
        assertThat(jdbc.queryForObject("SELECT account_login FROM github_pending_installation WHERE installation_id=?",
                String.class, installation)).isEqualTo("demo");
        mvc.perform(hook("installation", body.replace("created", "deleted"))).andExpect(status().isAccepted());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM github_pending_installation WHERE installation_id=?",
                Integer.class, installation)).isZero();
    }

    @Test
    void githubRefreshIsConsumerGatedDeduplicatedAndGuardedByHead() throws Exception {
        jdbc.update("INSERT INTO github_installation (workspace_id,installation_id,account_login) VALUES (?,?,?)",
                ws, installation, "example");
        String address = """
                "installation":{"id":%s},"repository":{"owner":{"login":"example"},"name":"sample"}
                """.formatted(installation);
        String status = "{" + address + ",\"sha\":\"test-head\"}";
        String direct = "{" + address + ",\"workflow_run\":{\"pull_requests\":[{\"number\":4},{\"number\":4}]}}";
        String pull = """
                {%s,"action":"opened","pull_request":{"number":4,"title":"No issue","state":"open",
                "html_url":"https://example.test/pull/4","head":{"sha":"test-head","ref":"topic"},
                "created_at":"2025-01-01T00:00:00Z","updated_at":"2025-01-01T00:00:00Z"}}
                """.formatted(address);
        mvc.perform(hook("pull_request", pull)).andExpect(status().isAccepted());
        UUID id = jdbc.queryForObject("SELECT id FROM github_pull_request WHERE workspace_id=? AND pr_number=4",
                UUID.class, ws);
        mvc.perform(hook("status", status)).andExpect(status().isAccepted());
        mvc.perform(hook("workflow_run", direct)).andExpect(status().isAccepted());
        assertThat(queue.next(Instant.now())).isNull();
        assertThat(calls).isEmpty();
        UUID issue = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO issue (id, workspace_id, number, title, status, priority, creator_type, creator_id)
                VALUES (?, ?, 1, 'Issue', 'in_progress', 'medium', 'member', ?)
                """, issue, ws, owner);
        mvc.perform(hook("pull_request", pull.replace("No issue", "CHN-1"))).andExpect(status().isAccepted());
        assertThat(jdbc.queryForObject("SELECT issue_id FROM issue_pull_request WHERE pull_request_id=?", UUID.class, id))
                .isEqualTo(issue);
        mvc.perform(hook("status", status)).andExpect(status().isAccepted());
        Address expected = new Address(installation, "example", "sample", 4);
        Address active = queue.next(Instant.now());
        assertThat(active).isEqualTo(expected);
        mvc.perform(hook("workflow_run", direct)).andExpect(status().isAccepted());
        mvc.perform(hook("workflow_run", direct)).andExpect(status().isAccepted());
        assertThat(queue.next(Instant.now())).isNull();
        worker.refresh(active);
        assertThat(calls.remove().headers().getFirst("Authorization")).startsWith("Bearer ey");
        assertThat(calls).hasSize(5);
        assertThat(calls).allMatch(call -> "Bearer local-installation".equals(call.headers().getFirst("Authorization")));
        assertThat(jdbc.queryForObject("SELECT checks_rollup_state FROM github_pull_request WHERE id=?", String.class, id))
                .isEqualTo("SUCCESS");
        String names = "SELECT name FROM github_pull_request_check_run WHERE pr_id=? ORDER BY ordinal";
        assertThat(jdbc.queryForList(names, String.class, id)).containsExactly("test", "deploy");
        // A malformed collection cannot replace the last good result. A trailing notification runs only once.
        statusReply = "{\"total_count\":3,\"statuses\":[]}";
        active = queue.next(Instant.now());
        assertThat(active).isEqualTo(expected);
        worker.refresh(active);
        assertThat(queue.next(Instant.now())).isNull();
        assertThat(jdbc.queryForList(names, String.class, id)).containsExactly("test", "deploy");
        jdbc.update("UPDATE github_pull_request SET head_sha='new' WHERE id=?", id);
        var stale = new GitHubSnapshotClient.Snapshot("test-head", "UNKNOWN", "UNKNOWN", List.of());
        assertThat(worker.apply(id, ws, stale)).isFalse();
        assertThat(jdbc.queryForList(names, String.class, id)).containsExactly("test", "deploy");
        mvc.perform(hook("status", status.replace("test-head", "new"))).andExpect(status().isAccepted());
        assertThat(queue.next(Instant.now())).isEqualTo(expected);
        queue.finish(expected, false, null);
    }

    @Test
    void dingtalkVisibilityHidesGroupsBotsCountsAndAccountIdsFromOtherMembers() throws Exception {
        String route = workspace + "dingtalk/";
        UUID id = UUID.randomUUID();
        UUID person = UUID.randomUUID();
        String other = member(person, "member");
        jdbc.update("""
                INSERT INTO channel_installation(id, workspace_id, agent_id, channel_type, config, installer_user_id)
                VALUES (?, ?, ?, 'dingtalk', '{"app_id":"test-group"}', ?)
                """, id, ws, agent, owner);
        jdbc.update("""
                INSERT INTO channel_user_binding(workspace_id, multica_user_id, installation_id, channel_type, channel_user_id)
                VALUES (?, ?, ?, 'dingtalk', 'bound-id')
                """, ws, person, id);
        jdbc.update("""
                INSERT INTO dingtalk_group_presence(workspace_id, installation_id, conversation_id, last_active_at)
                VALUES (?, ?, 'group+active', now()), (?, ?, 'archive', NULL), (?, ?, 'archive2', NULL)
                """, ws, id, ws, id, ws, id);
        jdbc.update("INSERT INTO dingtalk_bot_identity(workspace_id,installation_id,bot_name) VALUES (?,?,?)", ws, id, "Sample");
        String groups = route + "groups";
        JsonNode inventory = ok(get(groups));
        assertThat(inventory.at("/groups/0/conversation_id").asText()).isEqualTo("group+active");
        assertThat(inventory.path("inactive_group_counts").path(id.toString()).asInt()).isEqualTo(2);
        assertThat(inventory.path("bot_identities").path(id.toString()).path("bot_name").asText()).isEqualTo("Sample");
        assertThat(ok(get(groups).param("activity", "inactive").param("installation_id", id.toString())
                .param("limit", "1")).path("next_offset").asInt()).isEqualTo(1);
        mvc.perform(authorized(get(groups).param("activity", "inactive").param("installation_id", id.toString())
                .param("limit", "0"))).andExpect(status().isBadRequest());
        String admin = bearer;
        bearer = other;
        assertThat(ok(get(route + "installations")).path("installations")).isEmpty();
        for (String activity : List.of("", "inactive")) {
            var hidden = ok(get(groups).param("activity", activity).param("installation_id", id.toString()));
            for (String key : List.of("groups", "inactive_group_counts", "bot_identities", "next_offset")) {
                assertThat(hidden.path(key).size()).isZero();
            }
            assertThat(hidden.has("next_offset")).isFalse();
        }
        jdbc.update("UPDATE agent SET permission_mode='public_to' WHERE id=?", agent);
        jdbc.update("INSERT INTO agent_invocation_target(agent_id,target_type,target_id) VALUES (?, 'member', ?)", agent, person);
        JsonNode visible = ok(get(route + "installations")).at("/installations/0");
        assertThat(visible.path("agent_id").asText()).isEqualTo(agent.toString());
        assertThat(visible.has("bound_dingtalk_user_ids")).isFalse();
        assertThat(ok(get(groups)).path("groups").size()).isOne();
        String forget = route + "installations/" + id + "/groups/group+active";
        mvc.perform(authorized(delete(forget))).andExpect(status().isForbidden());
        bearer = admin;
        mvc.perform(authorized(delete(forget))).andExpect(status().isNoContent());
        assertThat(ok(get(groups)).path("groups")).isEmpty();
    }

    private String connectWorkspace() throws Exception {
        String url = ok(get(workspace + "github/connect")).path("url").asText();
        String state = UriComponentsBuilder.fromUri(URI.create(url)).build().getQueryParams().getFirst("state");
        return mvc.perform(get("/api/github/setup").param("state", state).param("code", "setup")
                        .param("installation_id", Long.toString(installation)))
                .andExpect(status().isFound()).andReturn().getResponse().getRedirectedUrl();
    }

    @Test
    void workspaceGitHubRequiresAccountOwnershipOrCompleteAdminAccess() throws Exception {
        String route = workspace + "github/installations";
        for (String fixture : List.of("collaborator", "read-only", "partial", "duplicate", "empty")) {
            ownership = fixture;
            calls.clear();
            assertThat(connectWorkspace()).contains("github_error=installation_not_authorized");
            assertThat(ok(get(route)).path("installations")).isEmpty();
            assertThat(calls).extracting(Call::path).endsWith("/applications/client/token");
        }
        for (String fixture : List.of("owner", "admin")) {
            ownership = fixture;
            calls.clear();
            assertThat(connectWorkspace()).contains("github_connected=1");
            JsonNode connected = ok(get(route)).at("/installations/0");
            assertThat(connected.path("installation_id").asLong()).isEqualTo(installation);
            if ("admin".equals(fixture)) {
                assertThat(calls).extracting(Call::path).containsSubsequence("/user/installations/" + installation + "/repositories",
                        "/installation/repositories", "/installation/token", "/applications/client/token");
            }
            String item = route + "/" + connected.path("id").asText();
            calls.clear();
            assertThat(ok(get(item + "/repositories")).path("total_count").asInt()).isEqualTo(2);
            assertThat(calls).extracting(Call::path).containsExactly("/app/installations/" + installation + "/access_tokens",
                    "/installation/repositories", "/installation/token");
            assertThat(json.readTree(calls.remove().body()).at("/permissions/metadata").asText()).isEqualTo("read");
            mvc.perform(authorized(delete(item))).andExpect(status().isNoContent());
        }
    }

    private void enableRuntime() {
        var runtime = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent_runtime (id,workspace_id,name,runtime_mode,provider,status,owner_id)
                VALUES (?,?,'Channel Runtime','cloud','isolated_test','online',?)
                """, runtime, ws, owner);
        jdbc.update("UPDATE agent SET runtime_id=? WHERE id=?", runtime, agent);
    }

    private ChannelProvider.Installation row(UUID id) {
        return client.sql("SELECT * FROM channel_installation WHERE id=?").param(id)
                .query((rs, i) -> ChannelTextGateway.read(rs)).single();
    }

    private ChannelProvider.Installation telegramBot() throws Exception {
        var result = ok(post(workspace + "telegram/install").param("agent_id", agent.toString())
                .content("{\"bot_token\":\"123456:dummy_telegram\"}"));
        calls.clear();
        return row(UUID.fromString(result.path("id").asText()));
    }

    private void bind(UUID installation, UUID user, String sender) {
        jdbc.update("""
                INSERT INTO channel_user_binding(workspace_id,multica_user_id,installation_id,channel_type,channel_user_id)
                VALUES (?,?,?,'telegram',?)
                """, ws, user, installation, sender);
    }

    private JsonNode telegramPrivate(long id, String text) {
        var message = json.createObjectNode().put("message_id", id).put("text", text);
        message.putObject("chat").put("id", 800).put("type", "private");
        message.putObject("from").put("id", 800);
        return message;
    }

    @Test
    void telegramLongPollSealsOneChatBatchAndRepliesToTheOriginalThread() throws Exception {
        enableRuntime();
        var row = telegramBot();
        bind(row.id(), owner, "800");
        telegramUpdates.add("""
                {"ok":true,"result":[
                {"update_id":101,"message":{"message_id":8,"from":{"id":800},"chat":{"id":-12,"type":"supergroup"},
                "is_topic_message":true,"message_thread_id":2,"text":"ignored"}},
                {"update_id":102,"message":{"message_id":9,"from":{"id":800},"chat":{"id":-12,"type":"supergroup"},
                "is_topic_message":true,"message_thread_id":2,"text":"@test_bot begin",
                "entities":[{"offset":0,"length":9,"type":"mention"}]}},
                {"update_id":103,"message":{"message_id":10,"from":{"id":800},"chat":{"id":-12,"type":"supergroup"},
                "is_topic_message":true,"message_thread_id":2,"reply_to_message":{"from":{"id":123456}},"text":"continue"}},
                {"update_id":104,"message":{"message_id":10,"from":{"id":800},"chat":{"id":-12,"type":"supergroup"},
                "is_topic_message":true,"message_thread_id":2,"reply_to_message":{"from":{"id":123456}},"text":"continue"}}]}
                """);
        telegram.connect(row, () -> calls.stream().filter(c -> c.path().endsWith("/getUpdates")).count() < 2);
        assertThat(json.readTree(calls.remove().body()).path("offset").asLong()).isZero();
        assertThat(json.readTree(calls.remove().body()).path("offset").asLong()).isEqualTo(105);
        UUID session = jdbc.queryForObject("""
                SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=? AND channel_chat_id='-12:2'
                """, UUID.class, row.id());
        assertThat(jdbc.queryForList("SELECT drop_reason FROM channel_inbound_audit WHERE installation_id=?", String.class, row.id()))
                .containsExactlyInAnyOrder("duplicate", "not_addressed_in_group");
        UUID task = router.flush(session, 1);
        assertThat(task).isNotNull();
        assertThat(router.flush(session, 1)).isNull();
        assertThat(jdbc.queryForList("SELECT content FROM chat_message WHERE task_id=? ORDER BY id", String.class, task))
                .containsExactly("begin", "continue");
        assertThat(jdbc.queryForObject("SELECT channel_message_id FROM channel_task_delivery WHERE task_id=?", String.class, task))
                .isEqualTo("-12:10");
        assertThat(outbound.send(task, "answer", "")).isEqualTo("90");
        var sent = json.readTree(calls.remove().body());
        assertThat(sent.path("chat_id").asLong()).isEqualTo(-12);
        assertThat(sent.path("message_thread_id").asLong()).isEqualTo(2);
        assertThat(sent.at("/reply_parameters/message_id").asLong()).isEqualTo(10);
        assertThat(outbound.send(task, "updated", "90")).isEqualTo("90");
        assertThat(calls.remove().path()).endsWith("/editMessageText");
        jdbc.update("UPDATE channel_installation SET status='revoked' WHERE id=?", row.id());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> outbound.send(task, "late", ""))
                .isInstanceOf(ChannelTextSender.DeliveryException.class);
        assertThat(calls).isEmpty();
    }

    @Test
    void telegramBindingPromptOnlyExposesTokenPrivatelyAndHonorsGuestAndAgentGates() throws Exception {
        var row = telegramBot();
        telegram.dispatch(row, json.readTree("""
                {"message_id":1,"from":{"id":800},"chat":{"id":-12,"type":"group"},
                 "reply_to_message":{"from":{"id":123456}},"text":"link"}
                """));
        assertThat(calls.remove().body()).doesNotContain("token=");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM channel_binding_token WHERE installation_id=?", Integer.class, row.id())).isZero();
        telegram.dispatch(row, telegramPrivate(2, "link"));
        String reply = json.readTree(calls.remove().body()).path("text").asText();
        assertThat(reply).contains("https://app.example.test/telegram/bind?token=");
        String token = reply.substring(reply.indexOf("token=") + 6);
        UUID other = UUID.randomUUID();
        bearer = member(other, "member");
        ok(post("/api/telegram/binding/redeem").content(json.writeValueAsString(Map.of("token", token))));
        telegram.dispatch(row, telegramPrivate(3, "denied"));
        assertThat(calls.remove().body()).contains("permission");
        jdbc.update("UPDATE member SET role='guest' WHERE workspace_id=? AND user_id=?", ws, other);
        telegram.dispatch(row, telegramPrivate(4, "guest"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM chat_session WHERE workspace_id=?", Integer.class, ws)).isZero();
        jdbc.update("DELETE FROM member WHERE workspace_id=? AND user_id=?", ws, other);
        telegram.dispatch(row, telegramPrivate(5, "after removal"));
        assertThat(jdbc.queryForList("SELECT drop_reason FROM channel_inbound_audit WHERE installation_id=?", String.class, row.id()))
                .contains("unbound_user", "invocation_not_allowed", "non_workspace_member");
    }

    @Test
    void chatControlRotatesRouteAndIssueCommandKeepsSessionOrigin() throws Exception {
        enableRuntime();
        var row = telegramBot();
        bind(row.id(), owner, "800");
        telegram.dispatch(row, telegramPrivate(1, "start"));
        telegram.dispatch(row, telegramPrivate(2, "/clear"));
        telegram.dispatch(row, telegramPrivate(3, "fresh"));
        String current = "SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=? AND retired_at IS NULL";
        UUID old = jdbc.queryForObject(current, UUID.class, row.id());
        UUID fresh = router.flush(old, 2);
        assertThat(jdbc.queryForObject("SELECT force_fresh_session FROM agent_task_queue WHERE id=?", Boolean.class, fresh)).isTrue();
        assertThat(jdbc.queryForList("SELECT content FROM chat_message WHERE task_id=?", String.class, fresh)).containsExactly("fresh");
        telegram.dispatch(row, telegramPrivate(4, "/new hello"));
        UUID session = jdbc.queryForObject(current, UUID.class, row.id());
        assertThat(session).isNotEqualTo(old);
        telegram.dispatch(row, telegramPrivate(5, "/issue Sample\nDescription"));
        UUID issue = jdbc.queryForObject("""
                SELECT id FROM issue WHERE workspace_id=? AND origin_id=? AND origin_type='telegram_chat'
                 AND assignee_id=? AND title='Sample' AND description='Description'
                """, UUID.class, ws, session, agent);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_task_queue WHERE issue_id=?", Integer.class, issue)).isOne();
        UUID task = router.flush(session, 1);
        assertThat(jdbc.queryForList("SELECT content FROM chat_message WHERE task_id=?", String.class, task)).containsExactly("hello");
        assertThat(jdbc.queryForObject("SELECT channel_message_id FROM channel_task_delivery WHERE task_id=?", String.class, task))
                .isEqualTo("800:4");
    }

    @Test
    void weixinPollSavesCursorAndEncryptedContextBeforeSendingReply() throws Exception {
        enableRuntime();
        UUID id = UUID.fromString(ok(post(weixinPollPath()).content("{}")).path("installation_id").asText());
        var row = row(id);
        calls.clear();
        wxUpdates.add("""
                {"ret":0,"get_updates_buf":"cursor","msgs":[
                {"message_id":"1","message_type":1,"message_state":1,"from_user_id":"user17","to_user_id":"bot17",
                 "item_list":[{"type":1,"text_item":{"text":"partial"}}]},
                {"message_id":"1","message_type":1,"message_state":2,"from_user_id":"user17","to_user_id":"bot17",
                 "create_time_ms":10,"context_token":"dummy_context","item_list":[{"type":1,"text_item":{"text":"complete"}}]},
                {"message_id":"2","message_type":1,"message_state":2,"from_user_id":"other","to_user_id":"bot17",
                 "create_time_ms":15,"context_token":"wrong","item_list":[{"type":1,"text_item":{"text":"other user"}}]}]}
                """);
        assertThat(weixin.poll(row, "", () -> true)).isEqualTo("cursor");
        var poll = calls.remove();
        assertThat(poll.headers().getFirst("Authorization")).isEqualTo("Bearer dummy_weixin");
        assertThat(jdbc.queryForObject("SELECT get_updates_buf FROM weixin_account_state WHERE installation_id=?", String.class, id))
                .isEqualTo("cursor");
        UUID session = jdbc.queryForObject("SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=?", UUID.class, id);
        UUID task = router.flush(session, 1);
        assertThat(jdbc.queryForList("SELECT content FROM chat_message WHERE task_id=?", String.class, task)).containsExactly("complete");
        assertThat(outbound.send(task, "answer", "")).isEqualTo("sent");
        var reply = json.readTree(calls.remove().body());
        assertThat(reply.at("/msg/item_list/0/text_item/text").asText()).isEqualTo("answer");
        assertThat(reply.at("/msg/context_token").asText()).isEqualTo("dummy_context");
        assertThat(reply.at("/msg/to_user_id").asText()).isEqualTo("user17");
    }

    @Test
    void supervisorLeaseFencesOldOwnerAcrossPostgresAndRedis() throws Exception {
        var row = telegramBot();
        assertThat(supervisor.lease(row.id(), "old", "acquire")).isTrue();
        assertThat(supervisor.lease(row.id(), "new", "acquire")).isFalse();
        jdbc.update("UPDATE channel_installation SET ws_lease_expires_at=now()-interval '1 minute' WHERE id=?", row.id());
        assertThat(supervisor.lease(row.id(), "new", "acquire")).isTrue();
        assertThat(supervisor.lease(row.id(), "old", "release")).isFalse();
        assertThat(supervisor.lease(row.id(), "new", "release")).isTrue();
        var source = new MockEnvironment().withProperty("CHANNEL_WS_LEASE_BACKEND", "redis");
        var invalid = new ChannelSupervisor(client, redis, source, List.of());
        assertThat(invalid.lease(row.id(), "old", "acquire")).isFalse();
        if (hasRedis()) {
            source.withProperty("REDIS_URL", env.getProperty("REDIS_URL")).withProperty("CHANNEL_WS_LEASE_NAMESPACE", "channel-test");
            var store = new ChannelSupervisor(client, redis, source, List.of());
            assertThat(store.lease(row.id(), "first", "acquire")).isTrue();
            try {
                assertThat(store.lease(row.id(), "second", "acquire")).isFalse();
                assertThat(store.lease(row.id(), "second", "renew")).isFalse();
                assertThat(store.lease(row.id(), "first", "renew")).isTrue();
                assertThat(store.lease(row.id(), "second", "release")).isFalse();
            } finally {
                assertThat(store.lease(row.id(), "first", "release")).isTrue();
            }
        }
    }

    private ChannelProvider.Installation bot(String platform, String body) throws Exception {
        var created = ok(post(workspace + platform + "/install/byo").param("agent_id", agent.toString()).content(body));
        var row = row(UUID.fromString(created.path("id").asText()));
        jdbc.update("""
                INSERT INTO channel_user_binding(workspace_id,multica_user_id,installation_id,channel_type,channel_user_id)
                VALUES (?,?,?,?,'sender')
                """, ws, owner, row.id(), row.platform());
        calls.clear();
        return row;
    }

    private UUID runChannelTask(ChannelProvider.Installation row, String key) {
        UUID session = jdbc.queryForObject("""
                SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=? AND channel_chat_id=?
                """, UUID.class, row.id(), key);
        UUID task = router.flush(session, 1);
        assertThat(task).isNotNull();
        return task;
    }

    @Test
    void wecomWebSocketCorrelatesSubscriptionAndReplyOnlyWhileLeaseIsOwned() throws Exception {
        enableRuntime();
        var row = bot("wecom", "{\"bot_id\":\"wx-test\",\"secret\":\"dummy_wecom\"}");
        assertThat(outbound.ownsConnection(row.id())).isFalse();
        try (var peer = new LoopbackSocket(socket -> {
            var subscribe = socket.json();
            assertThat(subscribe.path("cmd").asText()).isEqualTo("aibot_subscribe");
            assertThat(subscribe.at("/body/bot_id").asText()).isEqualTo("wx-test");
            assertThat(subscribe.at("/body/secret").asText()).isEqualTo("dummy_wecom");
            socket.write(Map.of("headers", subscribe.path("headers"), "errcode", 0));
            for (String text : List.of("hello", "/help")) {
                socket.write(Map.of("cmd", "aibot_msg_callback", "body", Map.of(
                        "aibotid", "wx-test", "msgid", text, "chattype", "single", "from", Map.of("userid", "sender"),
                        "msgtype", "text", "text", Map.of("content", text))));
            }
            JsonNode response = socket.json();
            assertThat(outbound.ownsConnection(row.id())).isTrue();
            assertThat(response.path("cmd").asText()).isEqualTo("aibot_send_msg");
            assertThat(response.at("/body/chatid").asText()).isEqualTo("sender");
            assertThat(response.at("/body/markdown/content").asText()).contains("/new", "/issue");
            socket.write(Map.of("headers", response.path("headers"), "errcode", 0));
            socket.write(Map.of("cmd", "aibot_event_callback", "body", Map.of("event", Map.of("eventtype", "disconnected_event"))));
        })) {
            socketUrl = peer.endpoint();
            peer.run(wecomProvider, row);
        }
        assertThat(outbound.ownsConnection(row.id())).isFalse();
        UUID task = runChannelTask(row, "sender");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> outbound.send(task, "after disconnect", ""))
                .isInstanceOfSatisfying(ChannelTextSender.DeliveryException.class,
                        error -> assertThat(error.kind()).isEqualTo(ChannelTextSender.Kind.NOT_OWNER));
    }

    @Test
    void dispatchRecoverySkipsAnsweredInputsAndDebouncesUnownedMessages() throws Exception {
        enableRuntime();
        var row = telegramBot();
        bind(row.id(), owner, "800");
        telegram.dispatch(row, telegramPrivate(1, "old"));
        UUID session = jdbc.queryForObject("SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=?",
                UUID.class, row.id());
        jdbc.update("UPDATE chat_message SET created_at=now()-interval '2 minutes' WHERE chat_session_id=?", session);
        jdbc.update("""
                INSERT INTO chat_message(id,chat_session_id,role,content,created_at)
                VALUES (?,?,'assistant','completed',now()-interval '1 minute')
                """, UUID.randomUUID(), session);
        router.dispatchDue(Set.of(row.id()));
        assertThat(router.flush(session, 1)).isNull();
        telegram.dispatch(row, telegramPrivate(2, "current"));
        router.dispatchDue(Set.of(row.id()));
        String count = "SELECT count(*) FROM agent_task_queue WHERE chat_session_id=?";
        assertThat(jdbc.queryForObject(count, Integer.class, session)).isZero();
        jdbc.update("""
                UPDATE chat_message SET created_at=now()-interval '10 seconds',channel_context_revision=NULL
                WHERE chat_session_id=? AND content='current'
                """, session);
        router.dispatchDue(Set.of(row.id()));
        router.dispatchDue(Set.of(row.id()));
        assertThat(jdbc.queryForObject(count, Integer.class, session)).isOne();
        assertThat(jdbc.queryForList("SELECT content FROM chat_message WHERE chat_session_id=? AND task_id IS NOT NULL",
                String.class, session)).containsExactly("current");
    }

    @Test
    void dispatchRecoveryPagesBeyondUnavailableGenerations() throws Exception {
        enableRuntime();
        var row = telegramBot();
        bind(row.id(), owner, "800");
        telegram.dispatch(row, telegramPrivate(1, "available"));
        UUID session = jdbc.queryForObject("SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=?",
                UUID.class, row.id());
        jdbc.update("UPDATE channel_chat_session_binding SET context_revision=129 WHERE chat_session_id=?", session);
        jdbc.update("UPDATE channel_chat_context_generation SET revision=129 WHERE chat_session_id=?", session);
        jdbc.update("""
                UPDATE chat_message SET channel_context_revision=129,created_at=now()-interval '10 seconds'
                WHERE chat_session_id=?
                """, session);
        jdbc.update("""
                INSERT INTO chat_message(id,chat_session_id,role,content,channel_context_revision,channel_ingested,created_at)
                SELECT gen_random_uuid(),?,'user','unavailable',n,true,now()-interval '10 seconds'
                FROM generate_series(1,128) n
                """, session);
        router.dispatchDue(Set.of(row.id()));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_task_queue WHERE chat_session_id=?", Integer.class, session))
                .isZero();
        router.dispatchDue(Set.of(row.id()));
        assertThat(jdbc.queryForList("SELECT content FROM chat_message WHERE chat_session_id=? AND task_id IS NOT NULL",
                String.class, session)).containsExactly("available");
    }

    @Test
    void senderRevokedBetweenIngestionEnqueueAndDeliveryBlocksTheOldRoute() throws Exception {
        enableRuntime();
        var row = telegramBot();
        bind(row.id(), owner, "800");
        telegram.dispatch(row, telegramPrivate(10, "request"));
        UUID session = jdbc.queryForObject("SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=?",
                UUID.class, row.id());
        jdbc.update("DELETE FROM channel_user_binding WHERE installation_id=?", row.id());
        assertThat(router.flush(session, 1)).isNull();
        bind(row.id(), owner, "800");
        UUID task = router.flush(session, 1);
        assertThat(task).isNotNull();
        jdbc.update("DELETE FROM channel_user_binding WHERE installation_id=?", row.id());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> outbound.send(task, "stale", ""))
                .isInstanceOfSatisfying(ChannelTextSender.DeliveryException.class,
                        failure -> assertThat(failure.kind()).isEqualTo(ChannelTextSender.Kind.REJECTED));
        assertThat(calls).isEmpty();
    }

    @Test
    void slackTokenRotationKeepsBindingsButAnotherTeamClearsRoutesAndPreservesChat() throws Exception {
        enableRuntime();
        String tokens = "{\"bot_token\":\"xoxb-dummy_bot\",\"app_token\":\"xapp-1-A001-dummy_app\"}";
        var row = bot("slack", tokens);
        var message = new ChannelProvider.Inbound(new ChannelProvider.Target("D01", "", "10", "sender", false),
                "preserve", true);
        var received = router.receive(row, message);
        UUID task = router.flush(received.session(), 1);
        String route = workspace + "slack/install/byo";
        ok(post(route).param("agent_id", agent.toString()).content(tokens));
        var stale = router.receive(row, new ChannelProvider.Inbound(
                new ChannelProvider.Target("D01", "", "11", "sender", false), "old token", true));
        assertThat(stale.message()).isNull();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM channel_user_binding WHERE installation_id=?", Integer.class, row.id())).isOne();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM channel_task_delivery WHERE task_id=?", Integer.class, task)).isOne();
        jdbc.update("UPDATE channel_installation SET config=config||'{\"team_id\":\"other\"}'::jsonb WHERE id=?", row.id());
        ok(post(route).param("agent_id", agent.toString()).content(tokens));
        for (String table : List.of("channel_user_binding", "channel_chat_session_binding", "channel_task_delivery",
                "channel_inbound_message_dedup")) {
            assertThat(jdbc.queryForObject("SELECT count(*) FROM " + table + " WHERE installation_id=?", Integer.class, row.id()))
                    .as(table).isZero();
        }
        assertThat(jdbc.queryForObject("SELECT content FROM chat_message WHERE id=?", String.class, received.message()))
                .isEqualTo("preserve");
    }

    @Test
    void slackHistoryScopesLiveTaskTokensToTheFrozenChannelRouteAndInputGeneration() throws Exception {
        enableRuntime();
        var row = bot("slack", "{\"bot_token\":\"xoxb-dummy_bot\",\"app_token\":\"xapp-1-A001-dummy_app\"}");
        var result = router.receive(row, new ChannelProvider.Inbound(
                new ChannelProvider.Target("C01", "10.20", "10.20", "sender", true), "/clear inspect", true));
        UUID task = router.flush(result.session(), 2);
        assertThat(task).isNotNull();
        jdbc.update("UPDATE agent_task_queue SET status='running' WHERE id=?", task);
        jdbc.update("""
                INSERT INTO chat_message(id,chat_session_id,role,content,task_id,channel_outbound_type,
                  channel_outbound_installation_id,channel_outbound_chat_id,channel_outbound_message_ids)
                VALUES (?,?,'assistant','reply',?,'slack',?,'C01',ARRAY['14.20'])
                """, UUID.randomUUID(), result.session(), task, row.id());
        String token = "mat_" + UUID.randomUUID();
        jdbc.update("""
                INSERT INTO task_token(token_hash,task_id,agent_id,workspace_id,user_id,expires_at)
                VALUES (?,?,?,?,?,now()+interval '1 hour')
                """, ChannelCryptoSupport.sha256Hex(token), task, agent, ws, owner);
        mvc.perform(authorized(get("/api/chat/history").header("X-Workspace-ID", ws).header("X-Task-ID", task)
                .header("X-Actor-Source", "task_token"))).andExpect(status().isForbidden());
        assertThat(calls).isEmpty();
        bearer = "Bearer " + token;
        var history = ok(get("/api/chat/history").header("X-Workspace-ID", ws).param("channel", "C99"));
        assertThat(history.path("channel_type").asText()).isEqualTo("slack");
        assertThat(history.path("messages").size()).isEqualTo(3);
        assertThat(history.at("/messages/0/text").asText()).isEqualTo("inspect");
        assertThat(history.at("/messages/0/author").asText()).isEqualTo("Example");
        assertThat(history.at("/messages/1/text").asText()).isEqualTo("Alert\nEnv test");
        assertThat(history.at("/messages/1/thread_id").asText()).isEqualTo("11.20");
        assertThat(history.at("/messages/2/role").asText()).isEqualTo("assistant");
        assertThat(history.toString()).doesNotContain("wrong route", "outside context", "previous context");
        var sent = calls.remove();
        assertThat(sent.path()).isEqualTo("/conversations.history");
        assertThat(sent.body()).contains("channel=C01", "oldest=10.20", "inclusive=true", "limit=20").doesNotContain("C99");
        assertThat(sent.headers().getFirst("Authorization")).isEqualTo("Bearer xoxb-dummy_bot");
        assertThat(calls.remove().path()).isEqualTo("/users.info");
        var thread = ok(get("/api/chat/thread").header("X-Workspace-ID", ws).param("limit", "90"));
        assertThat(thread.path("channel_name").asText()).isEqualTo("news");
        assertThat(thread.path("thread_id").asText()).isEqualTo("10.20");
        assertThat(thread.path("permalink").asText()).isEqualTo("https://team.slack.com/archives/C01/p1020");
        assertThat(calls.remove().body()).contains("ts=10.20", "limit=50", "channel=C01");
        calls.clear();
        var stopped = ok(get("/api/chat/history").header("X-Workspace-ID", ws).param("before", "10.20"));
        assertThat(stopped.path("messages").size()).isZero();
        assertThat(calls).isEmpty();
        rateLimited = true;
        mvc.perform(authorized(get("/api/chat/history").header("X-Workspace-ID", ws))).andExpect(status().isBadGateway());
        assertThat(calls.remove().path()).isEqualTo("/conversations.history");
        jdbc.update("UPDATE channel_installation SET status='revoked' WHERE id=?", row.id());
        var local = ok(get("/api/chat/history").header("X-Workspace-ID", ws).param("before", "stale"));
        assertThat(local.path("messages").size()).isEqualTo(2);
        assertThat(calls).isEmpty();
    }

    @Test
    void slackThreadSourcesRejectMismatchedChannelsAndUnknownQueryFields() {
        String url = "https://team.slack.com/archives/C01/p1020";
        assertThat(SlackChatHistory.safeLink("C01", url + "?cid=C01&thread_ts=10.20")).isNotNull();
        for (String invalid : List.of(url.replace("C01", "C02"), url + "?other=1", url.replace("team.slack.com", "slack.com.example"),
                url + "?cid=C01&cid=C01", url + "#unexpected", url.replace("https", "http"))) {
            assertThat(SlackChatHistory.safeLink("C01", invalid)).isNull();
        }
    }

    @Test
    void slackSlashIssueInAChannelEnqueuesOneAttributedQuickCreateAndNoChat() throws Exception {
        enableRuntime();
        var row = bot("slack", "{\"bot_token\":\"xoxb-dummy_bot\",\"app_token\":\"xapp-1-A001-dummy_app\"}");
        var frame = json.readTree("""
                {"type":"slash_commands","envelope_id":"envelope-1","payload":{"team_id":"T01","api_app_id":"A001",
                  "channel_id":"C01","user_id":"sender","command":"/issue","text":"review launch checklist"}}
                """);
        assertThat(slack.dispatch(row, frame).reply()).contains("queued");
        slack.dispatch(row, frame);
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM agent_task_queue WHERE agent_id=? AND originator_user_id=? AND accountable_user_id=?
                  AND issue_id IS NULL AND chat_session_id IS NULL AND status='queued' AND originator_source='direct_human'
                  AND context->>'type'='quick_create' AND context->>'requester_id'=? AND context->>'workspace_id'=?
                  AND context->>'prompt'='review launch checklist'
                """, Integer.class, agent, owner, owner, owner.toString(), ws.toString())).isOne();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM chat_session WHERE workspace_id=?", Integer.class, ws)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM issue WHERE workspace_id=?", Integer.class, ws)).isZero();
        assertThat(calls).isEmpty();
    }

    @Test
    void slackSocketModeAcknowledgesAndThreadsMessagesAfterValidatingAppAndTeam() throws Exception {
        enableRuntime();
        var row = bot("slack", "{\"bot_token\":\"xoxb-dummy_bot\",\"app_token\":\"xapp-1-A001-dummy_app\"}");
        try (var peer = new LoopbackSocket(socket -> {
            for (String team : List.of("other", "T01")) {
                socket.write(Map.of("type", "events_api", "envelope_id", team,
                        "payload", Map.of("team_id", team, "api_app_id", "A001",
                                "event", Map.of("type", "app_mention", "channel", "C01", "user", "sender",
                                        "ts", "T01".equals(team) ? "10.20" : "12.30", "text", "<@U01> Hello"))));
                assertThat(socket.json().path("envelope_id").asText()).isEqualTo(team);
            }
            socket.write(Map.of("type", "disconnect"));
        })) {
            socketUrl = peer.endpoint();
            peer.run(slack, row);
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM channel_chat_session_binding WHERE installation_id=?", Integer.class, row.id()))
                .isOne();
        UUID task = runChannelTask(row, "C01:10.20");
        assertThat(outbound.send(task, "one", "")).isEqualTo("15.90");
        assertThat(outbound.send(task, "two", "15.90")).isEqualTo("15.90");
        assertThat(calls.remove().headers().getFirst("Authorization")).isEqualTo("Bearer xapp-1-A001-dummy_app");
        var sent = calls.remove();
        assertThat(sent.headers().getFirst("Authorization")).isEqualTo("Bearer xoxb-dummy_bot");
        assertThat(json.readTree(sent.body()).path("thread_ts").asText()).isEqualTo("10.20");
        assertThat(calls.remove().path()).isEqualTo("/chat.update");
    }

    @Test
    void signedMediaChecksEveryRedirectAndKeepsApiCredentialsOffTheDownload() throws Exception {
        var row = bot("dingtalk", "{\"client_id\":\"ding-test\",\"client_secret\":\"dummy_ding\"}");
        var target = new ChannelProvider.Target("dm", "", "id", "sender", false);
        var input = dingTalk.parse(row, target, json.readTree("""
                {"msgtype":"richText","content":{"richText":[{"text":"describe "},
                {"type":"picture","downloadCode":"valid","pictureDownloadCode":"ignore"}]}}
                """));
        assertThat(input.text()).isEqualTo("describe [Image]");
        assertThat(input.command()).isEqualTo("describe");
        assertThat(input.attachments()).hasSize(1);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> input.attachments().getFirst().downloader().fetch())
                .isInstanceOf(IOException.class).hasMessageNotContaining("token=");
        assertThat(calls.remove().path()).isEqualTo("/v1.0/oauth2/accessToken");
        var exchange = calls.remove();
        assertThat(exchange.path()).isEqualTo("/v1.0/robot/messageFiles/download");
        assertThat(exchange.headers().getFirst("x-acs-dingtalk-access-token")).isEqualTo("success");
        assertThat(exchange.body()).contains("valid", "ding-test").doesNotContain("ignore");
        assertThat(calls).isEmpty();

        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var local = new SignedMediaDownload(false, address -> {
            checks.incrementAndGet();
            return address.isLoopbackAddress();
        });
        assertThat(new String(local.fetch(base + "/media-redirect?sig=one%2Btwo", 100).bytes(), StandardCharsets.UTF_8))
                .isEqualTo("example document");
        assertThat(checks.get()).isEqualTo(2);
        assertThat(calls.remove().target().getRawQuery()).isEqualTo("sig=one%2Btwo");
        var download = calls.remove();
        assertThat(download.target().getRawQuery()).isNull();
        assertThat(download.headers().getFirst("x-acs-dingtalk-access-token")).isNull();
        assertThat(download.headers().getFirst("Authorization")).isNull();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> local.fetch(base + "/media-redirect?token=secret", 1))
                .isInstanceOf(IOException.class).hasMessageNotContaining("token=");
    }

    @Test
    void wecomMediaAcceptsPaddedAndUnpaddedKeysAndRejectsDamagedContent() throws Exception {
        byte[] key = new byte[32];
        java.util.Arrays.fill(key, (byte) 0xff);
        byte[] message = "sample".getBytes(StandardCharsets.UTF_8);
        byte[] raw = java.util.Arrays.copyOf(message, 32);
        java.util.Arrays.fill(raw, message.length, 32, (byte) (32 - message.length));
        var cipher = javax.crypto.Cipher.getInstance("AES/CBC/NoPadding");
        cipher.init(javax.crypto.Cipher.ENCRYPT_MODE, new javax.crypto.spec.SecretKeySpec(key, "AES"),
                new javax.crypto.spec.IvParameterSpec(key, 0, 16));
        String encoded = Base64.getEncoder().encodeToString(key);
        byte[] encrypted = cipher.doFinal(raw);
        assertThat(WecomProvider.decrypt(encoded, encrypted)).isEqualTo(message);
        assertThat(WecomProvider.decrypt(Base64.getUrlEncoder().withoutPadding().encodeToString(key), encrypted))
                .isEqualTo(message);
        encrypted[0] ^= 1;
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> WecomProvider.decrypt(encoded, encrypted))
                .isInstanceOf(IOException.class);
        var guarded = new SignedMediaDownload(false, "::/0, 0.0.0.0/0");
        for (String host : List.of("127.0.0.1", "[::1]", "169.254.169.254", "[64:ff9b::1]", "[2002::1]", "10.0.0.1")) {
            assertThat(guarded.allowed(java.net.InetAddress.getByName(host))).isFalse();
        }
        assertThat(new SignedMediaDownload(true, "").target("http://example.test/test?sig=one%2Btwo").toString())
                .isEqualTo("https://example.test/test?sig=one%2Btwo");
    }

    @Test
    void dingTalkGroupDiscoveryUsesTheExactBotAndCountsOnlyDurableMentions() throws Exception {
        enableRuntime();
        var row = bot("dingtalk", "{\"client_id\":\"ding-test\",\"client_secret\":\"dummy_ding\"}");
        var message = json.readTree("""
                {"msgtype":"text","senderStaffId":"sender","conversationType":"2",
                 "conversationId":"groupA","conversationTitle":"Team","isInAtList":true,"msgId":"one",
                 "text":{"content":"@Test Bot inspect @Other @Test Bot-dev"}}
                """);
        dingTalk.dispatch(row, message);
        dingTalk.dispatch(row, message);
        assertThat(calls.remove().path()).isEqualTo("/v1.0/oauth2/accessToken");
        var lookup = calls.remove();
        assertThat(lookup.path()).isEqualTo("/v1.0/robot/groups/robots/query");
        assertThat(json.readTree(lookup.body()).path("openConversationId").asText()).isEqualTo("groupA");
        assertThat(calls).isEmpty();
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM dingtalk_group_presence WHERE workspace_id=? AND installation_id=?
                  AND conversation_id='groupA' AND conversation_title='Team' AND bot_name='Test Bot'
                  AND mention_count=1 AND last_active_at IS NOT NULL
                """, Integer.class, ws, row.id())).isOne();
        UUID task = runChannelTask(row, "groupA");
        assertThat(jdbc.queryForObject("SELECT content FROM chat_message WHERE task_id=?", String.class, task))
                .isEqualTo("inspect @Other @Test Bot-dev");
    }

    @Test
    void dingTalkStreamAcknowledgesPingAndDeliversToBoundStaffMember() throws Exception {
        enableRuntime();
        var row = bot("dingtalk", "{\"client_id\":\"ding-test\",\"client_secret\":\"dummy_ding\"}");
        try (var peer = new LoopbackSocket(socket -> {
            assertThat(socket.request()).contains("ticket=local");
            socket.write(Map.of("type", "SYSTEM", "headers", Map.of("topic", "ping", "messageId", "one"), "data", "abc"));
            assertThat(socket.json().path("data").asText()).isEqualTo("abc");
            String data = """
                    {"conversationType":"1","conversationId":"conv1","msgId":"msg1","senderStaffId":"sender",
                     "msgtype":"text","text":{"content":"hello"}}
                    """;
            socket.write(Map.of("type", "CALLBACK", "data", data, "headers",
                    Map.of("messageId", "two", "topic", "/v1.0/im/bot/messages/get")));
            assertThat(socket.json().at("/headers/messageId").asText()).isEqualTo("two");
            socket.write(Map.of("type", "SYSTEM", "headers", Map.of("topic", "disconnect", "messageId", "three")));
            assertThat(socket.json().path("code").asInt()).isEqualTo(200);
        })) {
            socketUrl = peer.endpoint();
            peer.run(dingTalk, row);
        }
        assertThat(outbound.send(runChannelTask(row, "conv1"), "done", "")).isEqualTo("ding-reply");
        assertThat(calls.remove().path()).isEqualTo("/v1.0/gateway/connections/open");
        assertThat(calls.remove().path()).isEqualTo("/v1.0/oauth2/accessToken");
        var sent = calls.remove();
        assertThat(sent.headers().getFirst("x-acs-dingtalk-access-token")).isEqualTo("success");
        assertThat(json.readTree(sent.body()).at("/userIds/0").asText()).isEqualTo("sender");
    }

    @Test
    void larkBinarySocketReassemblesFragmentsBeforeAckAndRepliesInTopic() throws Exception {
        enableRuntime();
        String id = ok(post(workspace + "lark/install/begin").param("agent_id", agent.toString())).path("session_id").asText();
        try {
            await().until(() -> lark.due().contains(id));
            channels.processLarkInstall(id, SecretBox.fromEnv(env, "MULTICA_LARK_SECRET_KEY"));
        } finally {
            discardLark(id);
        }
        var row = row(jdbc.queryForObject("SELECT id FROM channel_installation WHERE workspace_id=? AND channel_type='feishu'",
                UUID.class, ws));
        calls.clear();
        try (var peer = new LoopbackSocket(socket -> {
            socket.write(LarkFrame.control(7, "ping").encode());
            assertThat(LarkFrame.decode(socket.read()).headers()).containsEntry("type", "pong");
            var event = """
                    {"header":{"app_id":"lark-fixture","tenant_key":"tenant","event_type":"im.message.receive_v1","event_id":"evt"},
                     "event":{"sender":{"sender_type":"user","sender_id":{"open_id":"lark-id"}},
                     "message":{"chat_id":"group1","thread_id":"topic","chat_type":"group","message_id":"om_test",
                     "message_type":"text","content":"{\\"text\\":\\"@_user_1 hello\\"}",
                     "mentions":[{"key":"@_user_1","id":{"open_id":"open"}}]}}}
                    """.getBytes(StandardCharsets.UTF_8);
            for (int part : List.of(1, 0)) {
                var headers = Map.of("type", "event", "message_id", "frame", "sum", "2", "seq", Integer.toString(part));
                var bytes = java.util.Arrays.copyOfRange(event, part == 0 ? 0 : 32, part == 0 ? 32 : event.length);
                socket.write(new LarkFrame(7, 1, headers, bytes).encode());
            }
            var ack = LarkFrame.decode(socket.read());
            assertThat(ack.headers().get("message_id")).isEqualTo("frame");
            assertThat(json.readTree(ack.payload()).path("code").asInt()).isEqualTo(200);
        })) {
            socketUrl = peer.endpoint();
            peer.run(feishu, row);
        }
        assertThat(row(row.id()).config().path("first_message_received_at").asText("")).isNotBlank();
        assertThat(outbound.send(runChannelTask(row, "group1:topic"), "reply", "")).isEqualTo("om_reply");
        assertThat(calls.remove().path()).isEqualTo("/callback/ws/endpoint");
        assertThat(calls.remove().path()).endsWith("/tenant_access_token/internal");
        var sent = calls.remove();
        assertThat(sent.headers().getFirst("Authorization")).isEqualTo("Bearer local");
        assertThat(json.readTree(sent.body()).path("reply_in_thread").asBoolean()).isTrue();
        jdbc.update("""
                UPDATE channel_installation SET config=(config-'first_message_received_at')||'{"binding_generation":"new"}'::jsonb
                WHERE id=?
                """, row.id());
        feishu.dispatch(row, json.readTree("""
                {"header":{"app_id":"lark-fixture","tenant_key":"tenant","event_type":"im.message.receive_v1","event_id":"old"},
                 "event":{"sender":{"sender_type":"user","sender_id":{"open_id":"lark-id"}},
                 "message":{"chat_id":"dm","chat_type":"p2p","message_id":"om_old","message_type":"text",
                 "content":"{\\"text\\":\\"stale\\"}"}}}
                """));
        assertThat(row(row.id()).config().has("first_message_received_at")).isFalse();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM channel_chat_session_binding WHERE installation_id=?", Integer.class, row.id()))
                .isOne();
    }

    @Test
    void issueAndChatWaitForTheirOwnMediaThenPromoteWithoutWaitingForTheDeadline() throws Exception {
        enableRuntime();
        var row = telegramBot();
        bind(row.id(), owner, "800");
        var files = List.of(new ChannelProvider.Attachment("note.txt", "text/plain", "[File]", () -> new byte[]{1}));
        java.util.function.BiFunction<String, String, ChannelRouter.Outcome> inbound = (id, text) ->
                router.receive(row, new ChannelProvider.Inbound(
                        new ChannelProvider.Target("800", "", "800:" + id, "800", false), text, text, true, files));
        var first = inbound.apply("1", "read [File]");
        var second = inbound.apply("2", "compare [File]");
        UUID chatTask = router.flush(first.session(), 1);
        var command = inbound.apply("3", "/issue Inspect\n[File]");
        assertThat(command.issueTask()).isNotNull();
        String status = "SELECT status FROM agent_task_queue WHERE id=?";
        String release = "UPDATE chat_message SET channel_media_pending_until=NULL WHERE id=?";
        promotion.ready(ws, command);
        assertThat(jdbc.queryForObject(status, String.class, command.issueTask())).isEqualTo("deferred");
        jdbc.update(release, first.message());
        promotion.ready(ws, first);
        assertThat(jdbc.queryForObject(status, String.class, chatTask)).isEqualTo("deferred");
        jdbc.update(release, command.message());
        promotion.ready(ws, command);
        assertThat(jdbc.queryForObject(status, String.class, command.issueTask())).isEqualTo("queued");
        assertThat(jdbc.queryForObject(status, String.class, chatTask)).isEqualTo("deferred");
        jdbc.update(release, second.message());
        promotion.ready(ws, second);
        promotion.ready(ws, command);
        assertThat(jdbc.queryForObject(status, String.class, chatTask)).isEqualTo("queued");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_task_queue WHERE id IN (?,?) AND fire_at IS NULL",
                Integer.class, chatTask, command.issueTask())).isEqualTo(2);
    }

    @Test
    void telegramMediaRoundTripUsesTheWorkspaceLedgerAndMultipartUpload(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws Exception {
        var row = telegramBot();
        try (var schema = new IsolatedTestSchema(database, "channel_media_pending_object", "chat_message", "chat_session",
                "attachment", "issue", "comment", "channel_installation", "channel_chat_session_binding", "agent_task_queue")) {
            var media = new ai.multica.server.channels.media.ChannelMediaService(schema.client, schema.transactions,
                    new ai.multica.server.storage.LocalObjectStorage(dir, ""));
            var posted = new ConcurrentLinkedQueue<Object>();
            var notifications = new ConcurrentLinkedQueue<UUID>();
            var wakeups = new ai.multica.server.tasks.TaskWakeupBroadcaster() {
                public void notifyTaskAvailable(UUID runtimeId, UUID agentId, UUID id) { notifications.add(id); }
                public void notifyTaskSupplementAvailable(UUID runtimeId, UUID taskId) {}
                public void notifyRuntimeMayHaveWork(UUID runtimeId) {}
                public void notifyTaskTerminal(UUID runtimeId, UUID agentId, UUID id) {}
            };
            var ready = new ChannelMediaPromotion(schema.client, posted::add, wakeups);
            var pipeline = new ChannelMediaPipeline(media, ready);
            try {
                UUID session = UUID.randomUUID(), message = UUID.randomUUID();
                schema.db.update("""
                        INSERT INTO channel_installation(id,workspace_id,agent_id,installer_user_id,channel_type)
                        VALUES (?,?,?,?,'telegram')
                        """, row.id(), ws, agent, owner);
                schema.db.update("INSERT INTO chat_session(id,workspace_id,agent_id,creator_id) VALUES (?,?,?,?)",
                        session, ws, agent, owner);
                schema.db.update("""
                        INSERT INTO channel_chat_session_binding(chat_session_id,installation_id,channel_type,channel_chat_id,chat_type)
                        VALUES (?,?,'telegram','800','p2p')
                        """, session, row.id());
                schema.db.update("""
                        INSERT INTO chat_message(id,chat_session_id,role,content,channel_ingested,channel_media_pending_until)
                        VALUES (?,?,'user','[File]',true,now()+interval '45 seconds')
                        """, message, session);
                var transport = new TelegramProvider(new ProviderHttp(env, media), router, schema.client);
                var target = new ChannelProvider.Target("800", "", "800:1", "800", false);
                var files = transport.attachments(row, json.readTree("""
                        {"document":{"file_id":"item","file_name":"note.txt","mime_type":"text/plain"}}
                        """));
                var input = new ChannelProvider.Inbound(target, "[File]", "", true, files);
                UUID task = UUID.randomUUID();
                schema.db.update("""
                        INSERT INTO agent_task_queue(id, agent_id, runtime_id, chat_session_id, status, fire_at)
                        VALUES (?, ?, ?, ?, 'deferred', now()+interval '45 seconds')
                        """, task, agent, UUID.randomUUID(), session);
                schema.db.update("UPDATE chat_message SET task_id=? WHERE id=?", task, message);
                var result = new ChannelRouter.Outcome(session, message, owner, null, null, "");
                ready.ready(ws, result);
                assertThat(notifications).isEmpty();
                java.util.concurrent.CompletableFuture.runAsync(() -> pipeline.submit(row, input, result)).get();
                await().until(() -> schema.db.queryForObject("""
                        SELECT channel_media_pending_until IS NULL FROM chat_message WHERE id=?
                        """, Boolean.class, message));
                await().until(() -> notifications.contains(task));
                ready.ready(ws, result);
                assertThat(notifications).containsExactly(task);
                assertThat(posted).hasSize(1);
                assertThat(((ai.multica.server.reads.WorkspaceEvent) posted.element()).type()).isEqualTo("task:queued");
                UUID id = schema.db.queryForObject("SELECT id FROM attachment WHERE chat_message_id=?", UUID.class, message);
                assertThat(new String(media.read(ws, id), StandardCharsets.UTF_8)).isEqualTo("example document");
                assertThat(schema.db.queryForObject("SELECT content FROM chat_message WHERE id=?", String.class, message))
                        .contains("/api/attachments/" + id + "/download");
                assertThat(transport.sendAttachment(row, target, id, "../note.txt", "text/plain")).isEqualTo("91");
                assertThat(calls.remove().path()).endsWith("/getFile");
                assertThat(calls.remove().path()).endsWith("/documents/note.txt");
                var sent = calls.remove();
                assertThat(sent.path()).endsWith("/sendDocument");
                assertThat(sent.headers().getFirst("Content-Type")).startsWith("multipart/form-data; boundary=");
                assertThat(sent.body()).contains("filename=\"note.txt\"", "example document", "name=\"chat_id\"")
                        .doesNotContain("../");
            } finally {
                pipeline.close();
            }
        }
    }

    @Test
    void gitCommitIdentityLooksUpAndCachesOnlyThePublicBotAccount() {
        var first = github.botIdentity();
        assertThat(first.login()).isEqualTo("local[bot]");
        assertThat(first.email()).isEqualTo("23456+local[bot]@users.noreply.github.com");
        assertThat(github.botIdentity()).isEqualTo(first);
        assertThat(calls).hasSize(1);
        var lookup = calls.remove();
        assertThat(lookup.path()).isEqualTo("/users/local[bot]");
        assertThat(lookup.headers().getFirst("Authorization")).isNull();
    }

    @Test
    void repositoryGrantsRestrictTheInstallationAndRetryOnlyOptionalIssuesPermission() throws Exception {
        jdbc.update("INSERT INTO github_installation (workspace_id,installation_id,account_login) VALUES (?,?,?)",
                ws, installation, "CaseOrg");
        long deadline = System.nanoTime() + java.time.Duration.ofMinutes(1).toNanos();
        assertThat(github.grantRepository(UUID.randomUUID(), "caseorg", "one", deadline)).isNull();
        assertThat(github.grantRepository(ws, "other", "one", deadline)).isNull();
        assertThat(calls).isEmpty();
        var denied = new GitHubGrant(422, """
                {"message":"Permissions requested are not granted to this installation"}
                """);
        grants.add(denied);
        grants.add(new GitHubGrant(201, """
                {"token":"temporary-value","repositories":[{"name":"One","owner":{"login":"CaseOrg"}}]}
                """));
        var issued = github.grantRepository(ws, "caseorg", "one", deadline);
        assertThat(issued.installation()).isEqualTo(installation);
        assertThat(issued.token()).isEqualTo("temporary-value");
        assertThat(issued.toString()).doesNotContain("temporary-value");
        assertThat(calls).hasSize(2);
        for (boolean issues : List.of(true, false)) {
            Call call = calls.remove();
            assertThat(call.method()).isEqualTo("POST");
            assertThat(call.path()).isEqualTo("/app/installations/" + installation + "/access_tokens");
            var body = json.readTree(call.body());
            assertThat(body.path("repositories")).isEqualTo(json.valueToTree(List.of("one")));
            var permissions = body.path("permissions");
            assertThat(permissions.size()).isEqualTo(issues ? 4 : 3);
            assertThat(permissions.path("contents").asText()).isEqualTo("write");
            assertThat(permissions.path("pull_requests").asText()).isEqualTo("write");
            assertThat(permissions.path("metadata").asText()).isEqualTo("read");
            assertThat(permissions.path("issues").asText("")).isEqualTo(issues ? "write" : "");
        }
        grants.add(new GitHubGrant(201, """
                {"token":"wrong-scope","repositories":[{"name":"two","owner":{"login":"CaseOrg"}}]}
                """));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> github.grantRepository(ws, "caseorg", "one", deadline))
                .isInstanceOf(GitHubAndVcsService.GrantFailure.class).hasMessageContaining("scope mismatch");
        grants.add(new GitHubGrant(404, "{}"));
        assertThat(github.grantRepository(ws, "caseorg", "one", deadline)).isNull();
        grants.add(new GitHubGrant(429, "{}"));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> github.grantRepository(ws, "caseorg", "one", deadline))
                .isInstanceOf(GitHubAndVcsService.GrantFailure.class).hasMessageContaining("429");
        grants.add(denied);
        grants.add(denied);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> github.grantRepository(ws, "caseorg", "one", deadline))
                .isInstanceOf(GitHubAndVcsService.GrantFailure.class).hasMessageContaining("write permissions");
        assertThat(calls).hasSize(5);
        assertThat(grants).isEmpty();
    }

    @Test
    void queuePausesOnlyTheRateLimitedInstallationAndStopsWhenDisabled() throws Exception {
        var config = new MockEnvironment().withProperty("GITHUB_APP_ID", "123")
                .withProperty("GITHUB_APP_PRIVATE_KEY", pem);
        var disabled = new GitHubSnapshotRefresh(client, DatabaseReads.primaryOnly(client), config);
        assertThat(disabled.enabled()).isFalse();
        assertThat(disabled.configured()).isTrue();
        config.withProperty("MULTICA_JAVA_WORKERS", "true").withProperty("GITHUB_APP_PRIVATE_KEY", "invalid");
        assertThat(new GitHubSnapshotRefresh(client, DatabaseReads.primaryOnly(client), config).enabled()).isFalse();
        UUID issue = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO issue (id, workspace_id, number, title, status, priority, creator_type, creator_id)
                VALUES (?, ?, 1, 'Issue', 'in_progress', 'medium', 'member', ?)
                """, issue, ws, owner);
        var paused = new Address(installation, "example", "first", 4);
        var ready = new Address(installation + 1, "another", "second", 5);
        for (Address address : List.of(paused, ready)) {
            jdbc.update("INSERT INTO github_installation (workspace_id,installation_id,account_login) VALUES (?,?,?)",
                    ws, address.installationId(), address.owner());
            String payload = """
                    {"installation":{"id":%d},"repository":{"owner":{"login":"%s"},"name":"%s"},
                    "action":"opened","pull_request":{"number":%d,"title":"CHN-1","state":"open",
                    "html_url":"https://example.test/pull/%d","head":{"sha":"test-head","ref":"topic"},
                    "created_at":"2025-01-01T00:00:00Z","updated_at":"2025-01-01T00:00:00Z"}}
                    """.formatted(address.installationId(), address.owner(), address.repo(), address.number(), address.number());
            mvc.perform(hook("pull_request", payload)).andExpect(status().isAccepted());
            disabled.onPullRequest(address.installationId(), address.owner(), address.repo(), address.number(), false);
        }
        assertThat(disabled.next(Instant.now())).isNull();
        assertThat(queue.next(Instant.now())).isEqualTo(paused);
        queue.finish(paused, false, java.time.Duration.ofSeconds(90));
        queue.onPullRequest(paused.installationId(), paused.owner(), paused.repo(), paused.number(), false);
        assertThat(queue.next(Instant.now())).isEqualTo(ready);
        queue.finish(ready, false, null);
        assertThat(queue.next(Instant.now())).isNull();
        assertThat(queue.next(Instant.now().plusSeconds(91))).isEqualTo(paused);
        queue.finish(paused, false, null);
        assertThat(calls).isEmpty();
    }
}
