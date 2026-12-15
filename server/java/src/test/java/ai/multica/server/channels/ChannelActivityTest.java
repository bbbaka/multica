package ai.multica.server.channels;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ai.multica.server.IsolatedTestSchema;
import ai.multica.server.channels.ChannelProvider.Inbound;
import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelProvider.Target;
import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.env.MockEnvironment;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=activity-fixture",
        "MULTICA_JAVA_WORKERS=false", "MULTICA_JAVA_DOMAIN_LISTENERS=false"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class ChannelActivityTest {
    @Autowired JdbcConnectionDetails database;
    private IsolatedTestSchema schema;
    private HttpServer server;
    private ChannelActivity activity;
    private ChannelActivityClient api;
    private final UUID workspace = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final UUID installation = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private final UUID session = UUID.randomUUID();
    private final MockEnvironment settings = new MockEnvironment().withProperty("MULTICA_JAVA_WORKERS", "true");
    private final LinkedBlockingQueue<Call> calls = new LinkedBlockingQueue<>();
    private record Call(String method, String path, String auth, JsonNode body) {}

    @BeforeEach
    void start() throws Exception {
        schema = new IsolatedTestSchema(database, "channel_installation", "agent", "chat_session", "chat_message",
                "channel_chat_session_binding", "channel_reply_delivery", "channel_typing_reaction",
                "agent_task_queue", "weixin_account_state");
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                var body = ChannelCryptoSupport.JSON.readTree(exchange.getRequestBody());
                var headers = exchange.getRequestHeaders();
                String auth = headers.getFirst("Authorization");
                if (auth == null) auth = headers.getFirst("x-acs-dingtalk-access-token");
                calls.add(new Call(exchange.getRequestMethod(), path, auth, body));
                String reply = switch (path) {
                    case "/ilink/bot/getconfig" -> "{\"typing_ticket\":\"local-ticket\"}";
                    case "/v1.0/oauth2/accessToken" -> "{\"accessToken\":\"local-token\"}";
                    case "/open-apis/auth/v3/tenant_access_token/internal" -> "{\"code\":0,\"tenant_access_token\":\"lark-token\"}";
                    case "/open-apis/im/v1/messages/om_message/reactions" -> exchange.getRequestMethod().equals("POST")
                            ? "{\"code\":0,\"data\":{\"reaction_id\":\"owned\"}}" : """
                            {"code":0,"data":{"items":[
                             {"reaction_id":"another","operator":{"operator_id":"other","operator_type":"app"},"reaction_type":{"emoji_type":"Typing"}},
                             {"reaction_id":"user","operator":{"operator_id":"123","operator_type":"user"},"reaction_type":{"emoji_type":"Typing"}},
                             {"reaction_id":"owned","operator":{"operator_id":"123","operator_type":"app"},"reaction_type":{"emoji_type":"Typing"}}
                            ]}}
                            """;
                    default -> "{\"ok\":true,\"code\":0,\"success\":true,\"ret\":0}";
                };
                byte[] bytes = reply.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        for (String name : List.of("SLACK", "TELEGRAM", "LARK", "DINGTALK", "WEIXIN")) {
            settings.setProperty("MULTICA_" + name + "_SECRET_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
            String provider = "LARK".equals(name) ? "LARK_OPEN" : name + "_API";
            settings.setProperty("MULTICA_" + provider + "_BASE_URL", "http://127.0.0.1:" + server.getAddress().getPort());
        }
        api = new ChannelActivityClient(new ProviderHttp(settings, null));
        activity = new ChannelActivity(api, schema.client, settings);
    }

    @AfterEach
    void close() {
        if (activity != null) activity.stop();
        if (server != null) server.stop(0);
        if (schema != null) schema.close();
    }

    private Installation install(String platform) {
        var cfg = ChannelCryptoSupport.JSON.createObjectNode().put("app_id", "123").put("user_id", "sender");
        var row = new Installation(installation, workspace, agent, user, platform, cfg);
        cfg.put("app_secret_encrypted", row.box(settings).sealToBase64("fixture-secret"));
        cfg.put("bot_token_encrypted", row.box(settings).sealToBase64("123:local-token"));
        var db = schema.db;
        db.update("INSERT INTO agent(id,workspace_id,name,runtime_mode) VALUES (?,?,'Test','cloud')", agent, workspace);
        db.update("INSERT INTO chat_session(id,workspace_id,agent_id,creator_id) VALUES (?,?,?,?)", session, workspace, agent, user);
        db.update("""
                INSERT INTO channel_installation(id,workspace_id,agent_id,installer_user_id,channel_type,status,config)
                VALUES (?,?,?,?,?,'active',?::jsonb)
                """, installation, workspace, agent, user, platform, cfg.toString());
        db.update("""
                INSERT INTO channel_chat_session_binding(chat_session_id,installation_id,channel_type,channel_chat_id,chat_type)
                VALUES (?,?,?,'sender','p2p')
                """, session, installation, platform);
        return row;
    }

    private UUID ingest(Installation row, String id) {
        UUID message = UUID.randomUUID();
        Target target = "telegram".equals(row.platform())
                ? new Target("-11", "77", id, "sender", true) : new Target("sender", "", id, "sender", false);
        schema.transactions.executeWithoutResult(tx -> {
            schema.db.update("""
                    INSERT INTO chat_message(id,chat_session_id,role,content,channel_ingested,channel_context_revision)
                    VALUES (?,?,'user','message',true,1)
                    """, message, session);
            activity.submit(row, new Inbound(target, "message", true),
                    new ChannelRouter.Outcome(session, message, user, null, null, ""));
            assertThat(calls).isEmpty();
        });
        return message;
    }

    private void settle(UUID message) {
        schema.db.update("UPDATE chat_message SET channel_typing_settled=true WHERE id=?", message);
    }

    private Call next() {
        await().until(() -> !calls.isEmpty());
        return calls.remove();
    }

    @Test
    void slackUsesOriginalReactionAnchorAndRemovesItWhenInputSettles() throws Exception {
        var row = install("slack");
        String id = Instant.now().getEpochSecond() + ".110";
        UUID message = ingest(row, id);
        var add = next();
        assertThat(add.path()).isEqualTo("/reactions.add");
        assertThat(add.auth()).isEqualTo("Bearer 123:local-token");
        assertThat(add.body().path("timestamp").asText()).isEqualTo(id);
        assertThat(add.body().path("name").asText()).isEqualTo("eyes");
        settle(message);
        await().until(() -> { activity.sweep(); return !calls.isEmpty(); });
        var remove = next();
        assertThat(remove.path()).isEqualTo("/reactions.remove");
        assertThat(remove.body()).isEqualTo(add.body());
    }

    @Test
    void telegramTypingUsesTheCorrectForumTopic() {
        ingest(install("telegram"), "-11:44");
        var call = next();
        assertThat(call.path()).endsWith("/sendChatAction");
        assertThat(call.body().path("action").asText()).isEqualTo("typing");
        assertThat(call.body().path("chat_id").asLong()).isEqualTo(-11);
        assertThat(call.body().path("message_thread_id").asLong()).isEqualTo(77);
    }

    @Test
    void weixinKeepsOneTicketPerActiveSessionAndStopsItOnClear() throws Exception {
        var row = install("weixin");
        schema.db.update("""
                INSERT INTO weixin_account_state(installation_id,bot_id,user_id,context_token_encrypted)
                VALUES (?,'123','sender',?)
                """, installation, row.box(settings).seal("context".getBytes(StandardCharsets.UTF_8)));
        UUID id = ingest(row, "wx1");
        var ticket = next();
        assertThat(ticket.path()).endsWith("/getconfig");
        assertThat(ticket.body().path("context_token").asText()).isEqualTo("context");
        var first = next();
        assertThat(first.path()).endsWith("/sendtyping");
        assertThat(first.body().path("typing_ticket").asText()).isEqualTo("local-ticket");
        assertThat(first.body().path("status").asInt()).isEqualTo(1);
        activity.sweep();
        assertThat(next().body()).isEqualTo(first.body());
        settle(id);
        activity.sweep();
        assertThat(next().body().path("status").asInt()).isEqualTo(2);
        activity.sweep();
        assertThat(calls).isEmpty();
    }

    @Test
    void dingTalkClearsAcknowledgementWithoutClaimingAnUndeliveredReply() throws Exception {
        UUID id = ingest(install("dingtalk"), "msg");
        assertThat(next().path()).endsWith("/accessToken");
        var reply = next();
        assertThat(reply.path()).endsWith("/emotion/reply");
        assertThat(reply.auth()).isEqualTo("local-token");
        assertThat(reply.body().path("openConversationId").asText()).isEqualTo("sender");
        assertThat(reply.body().path("openMsgId").asText()).isEqualTo("msg");
        settle(id);
        await().until(() -> { activity.sweep(); return !calls.isEmpty(); });
        assertThat(next().path()).endsWith("/accessToken");
        assertThat(next().path()).endsWith("/emotion/recall");
        activity.sweep();
        assertThat(calls).isEmpty();
    }

    @Test
    void larkCleanupSurvivesRestartAndWipesTheEncryptedSnapshot() throws Exception {
        UUID id = ingest(install("feishu"), "om_message");
        assertThat(next().path()).endsWith("/tenant_access_token/internal");
        var reaction = next();
        assertThat(reaction.body().at("/reaction_type/emoji_type").asText()).isEqualTo("Typing");
        String query = "SELECT installation_snapshot::text FROM channel_typing_reaction WHERE chat_message_id=?";
        await().until(() -> schema.db.queryForObject("""
                SELECT add_finished FROM channel_typing_reaction WHERE chat_message_id=?
                """, Boolean.class, id));
        assertThat(schema.db.queryForObject(query, String.class, id)).contains("AppSecretEncrypted").doesNotContain("fixture-secret");
        settle(id);
        schema.db.update("DELETE FROM channel_installation WHERE id=?", installation);
        activity.stop();
        activity = new ChannelActivity(api, schema.client, settings);
        activity.cleanupLark();
        assertThat(next().path()).endsWith("/tenant_access_token/internal");
        var remove = next();
        assertThat(remove.method()).isEqualTo("DELETE");
        assertThat(remove.path()).endsWith("/reactions/owned");
        assertThat(schema.db.queryForObject(query, String.class, id)).isEqualTo("{}");
    }

    @Test
    void larkLostResponseSweepOnlyRemovesThisBotsTypingReaction() throws Exception {
        api.clearLark(install("feishu"), "om_message", "");
        assertThat(next().path()).endsWith("/tenant_access_token/internal");
        assertThat(next().method()).isEqualTo("GET");
        var removed = next();
        assertThat(removed.method()).isEqualTo("DELETE");
        assertThat(removed.path()).endsWith("/reactions/owned");
        assertThat(calls).isEmpty();
    }
}
