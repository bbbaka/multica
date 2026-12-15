package ai.multica.server.channels;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.IsolatedTestSchema;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=activity-fixture",
        "MULTICA_JAVA_WORKERS=false", "MULTICA_JAVA_DOMAIN_LISTENERS=false"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class WecomStreamTest {
    @Autowired JdbcConnectionDetails database;
    private final UUID installation = UUID.randomUUID();
    private final UUID session = UUID.randomUUID();
    private final UUID binding = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();

    private UUID message(IsolatedTestSchema schema, int revision) {
        return schema.db.queryForObject("""
                INSERT INTO chat_message(chat_session_id,role,content,channel_ingested,channel_context_revision)
                VALUES (?,'user','hello',true,?) RETURNING id
                """, UUID.class, session, revision);
    }

    private UUID seal(IsolatedTestSchema schema, int revision) {
        UUID task = UUID.randomUUID();
        schema.db.update("INSERT INTO agent_task_queue(id,agent_id,chat_session_id,status) VALUES (?,?,?,'running')",
                task, agent, session);
        schema.db.update("""
                INSERT INTO channel_task_delivery(task_id,binding_id,installation_id,channel_type,channel_chat_id,
                    chat_type,route_revision) VALUES (?,?,?,'wecom','dm','p2p',1)
                """, task, binding, installation);
        schema.db.update("UPDATE chat_message SET task_id=? WHERE chat_session_id=? AND channel_context_revision=? AND task_id IS NULL",
                task, session, revision);
        return task;
    }

    @Test
    void streamRequestAndAnswerStayWithTheSealedInputsAcrossOverlappingTurns() throws Exception {
        var captured = new CompletableFuture<List<JsonNode>>();
        try (var schema = new IsolatedTestSchema(database, "channel_chat_session_binding", "chat_message",
                "channel_task_delivery", "agent_task_queue", "channel_reply_delivery");
             var server = new LoopbackSocket(peer -> {
                 try {
                     var messages = new ArrayList<JsonNode>();
                     for (int n = 0; n < 6; n++) {
                         JsonNode frame = peer.json();
                         messages.add(frame);
                         peer.write(Map.of("headers", frame.path("headers"), "errcode", n == 5 ? 846608 : 0,
                                 "body", Map.of("msgid", "response-" + n)));
                     }
                     captured.complete(messages);
                 } catch (Throwable error) {
                     captured.completeExceptionally(error);
                 }
             }); var socket = new ChannelSocket(server.endpoint())) {
            schema.db.update("""
                    INSERT INTO channel_chat_session_binding(id,chat_session_id,installation_id,channel_type,
                        channel_chat_id,chat_type,route_revision) VALUES (?,?,?,'wecom','dm','p2p',1)
                    """, binding, session, installation);
            var streams = new WecomStreams(schema.client, installation, socket, () -> true);
            streams.open("first", "dm", session, message(schema, 1));
            streams.open("coalesced", "dm", session, message(schema, 1));
            var first = seal(schema, 1);
            streams.open("second", "dm", session, message(schema, 2));
            var second = seal(schema, 2);
            assertThat(streams.finish(first, "another-chat", "wrong address")).isNull();
            assertThat(streams.finish(first, "dm", "one <think>sample</think>")).isEqualTo("response-2");
            assertThat(streams.finish(first, "dm", "another chunk")).isNull();
            schema.db.update("UPDATE agent_task_queue SET status='cancelled' WHERE id=?", second);
            streams.sweep();
            streams.open("third", "dm", session, message(schema, 3));
            var third = seal(schema, 3);
            assertThat(streams.finish(third, "dm", "expired request")).isNull();
            List<JsonNode> events = captured.get(15, TimeUnit.SECONDS);
            assertThat(events).extracting(e -> e.at("/headers/req_id").asText())
                    .containsExactly("first", "second", "first", "second", "third", "third");
            assertThat(events).allMatch(e -> e.path("cmd").asText().equals("aibot_respond_msg"));
            assertThat(events.get(0).at("/body/stream/finish").asBoolean()).isFalse();
            assertThat(events.get(2).at("/body/stream/finish").asBoolean()).isTrue();
            assertThat(events.get(0).at("/body/stream/id")).isEqualTo(events.get(2).at("/body/stream/id"));
            assertThat(events.get(1).at("/body/stream/id")).isEqualTo(events.get(3).at("/body/stream/id"));
            assertThat(events.get(2).at("/body/stream/content").asText()).doesNotContain("<think>", "</think>");
            assertThat(events.get(3).at("/body/stream/content").asText()).contains("cancelled");
        }
    }
}
