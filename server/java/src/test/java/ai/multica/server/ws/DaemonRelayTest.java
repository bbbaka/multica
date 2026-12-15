package ai.multica.server.ws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ai.multica.server.daemon.DaemonAccessService;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService;
import ai.multica.server.daemon.DaemonModels.RuntimeLease;
import ai.multica.server.daemon.DaemonWebSocketHub;
import ai.multica.server.daemon.RuntimeRedisStores;
import ai.multica.server.tasks.DaemonWakeupEvent;
import ai.multica.server.workspaces.DaemonWorkspacesChanged;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

class DaemonRelayTest {
    private final UUID workspace = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final UUID runtime = UUID.randomUUID();
    private final ObjectMapper json = new ObjectMapper();
    private final RealtimeMetrics metrics = new RealtimeMetrics();
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final MockEnvironment env = new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true")
            .withProperty("REDIS_URL", "redis://localhost:1");
    private final ShardedRedisRealtimeRelay relay = new ShardedRedisRealtimeRelay(redis,
            mock(ClientRealtimeHub.class), metrics, json, mock(ApplicationEventPublisher.class), env);
    private final DaemonWebSocketHub hub = new DaemonWebSocketHub(mock(JdbcClient.class),
            mock(DaemonAccessService.class), mock(DaemonClaimAndLifecycleService.class),
            mock(RuntimeRedisStores.class), json, metrics, relay, mock(ApplicationEventPublisher.class));

    private LinkedBlockingQueue<JsonNode> connect() throws Exception {
        var sent = new LinkedBlockingQueue<JsonNode>();
        var session = mock(WebSocketSession.class);
        var identity = new DaemonAccessService.DaemonPrincipal("session", null, "", null, "", user, null, "", "");
        var lease = new RuntimeLease(runtime, workspace, "fixture", user, "online", Instant.now());
        var state = new DaemonWebSocketHub.WsHandshakeState(identity, Map.of(runtime, lease), Set.of(workspace));
        when(session.getAttributes()).thenReturn(Map.of(DaemonWebSocketHub.ATTR_CONNECTION_STATE, state));
        when(session.isOpen()).thenReturn(true);
        when(session.getId()).thenReturn(UUID.randomUUID().toString());
        doAnswer(call -> {
            TextMessage message = call.getArgument(0);
            sent.add(json.readTree(message.getPayload()));
            return null;
        }).when(session).sendMessage(any(TextMessage.class));
        hub.afterConnectionEstablished(session);
        return sent;
    }

    @AfterEach
    void stop() {
        hub.shutdown();
        relay.destroy();
    }

    private JsonNode receive(LinkedBlockingQueue<JsonNode> sent, String type) throws InterruptedException {
        JsonNode frame = sent.poll(10, TimeUnit.SECONDS);
        assertThat(frame).isNotNull();
        assertThat(frame.path("type").textValue()).isEqualTo(type);
        return frame.path("payload");
    }

    @Test
    void socketReceivesLocalHintsEvenIfRedisAppendFails() throws Exception {
        when(redis.getStringSerializer()).thenReturn(StringRedisSerializer.UTF_8);
        when(redis.execute(ArgumentMatchers.<RedisCallback<Void>>any()))
                .thenThrow(new RedisConnectionFailureException("disconnected"));
        var sent = connect();
        var task = UUID.randomUUID();
        hub.onDaemonWakeup(new DaemonWakeupEvent(runtime, null, task, DaemonWakeupEvent.KIND_TASK_AVAILABLE));
        hub.onDaemonWakeup(new DaemonWakeupEvent(
                runtime, null, task, DaemonWakeupEvent.KIND_TASK_SUPPLEMENT_AVAILABLE));
        hub.onWorkspacesChanged(new DaemonWorkspacesChanged(user));
        hub.notifyRuntimeGone(runtime);
        assertThat(receive(sent, "daemon:task_available").path("task_id").textValue()).isEqualTo(task.toString());
        assertThat(receive(sent, "daemon:task_supplement_available").path("runtime_id").textValue()).isEqualTo(runtime.toString());
        receive(sent, "daemon:workspaces_changed");
        assertThat(receive(sent, "daemon:heartbeat_ack").path("runtime_gone").booleanValue()).isTrue();
        assertThat(metrics.daemonSnapshot()).containsEntry("wakeup_publish_errors", 3L)
                .containsEntry("runtime_gone_publish_errors", 1L).containsEntry("wakeup_published_total", 0L);
    }

    @Test
    void duplicateInvalidationsStillRemoveNewConnectionsAndOrdinaryAcksCannotRevoke() throws Exception {
        var first = connect();
        var gone = new DaemonRelayFrame(runtime.toString(), UlidGenerator.next(), """
                {"type":"daemon:heartbeat_ack","payload":{"runtime_id":"%s","status":"runtime_gone","runtime_gone":true}}
                """.formatted(runtime));
        var work = new DaemonRelayFrame(runtime.toString(), UlidGenerator.next(), """
                {"type":"daemon:pending_work","payload":{"runtime_id":"%s"}}
                """.formatted(runtime));
        hub.onDaemonRelay(new DaemonRelayFrame(runtime.toString(), UlidGenerator.next(), """
                {"type":"daemon:heartbeat_ack","payload":{"runtime_id":"%s","status":"ok","runtime_gone":true}}
                """.formatted(runtime)));
        hub.onDaemonRelay(work);
        hub.onDaemonRelay(work);
        hub.onDaemonRelay(gone);
        hub.onDaemonRelay(gone);
        receive(first, "daemon:pending_work");
        receive(first, "daemon:heartbeat_ack");
        var next = connect();
        hub.onDaemonRelay(gone);
        hub.onDaemonRelay(work);
        receive(next, "daemon:heartbeat_ack");
        hub.onDaemonRelay(new DaemonRelayFrame(user.toString(), UlidGenerator.next(),
                "{\"type\":\"daemon:workspaces_changed\",\"payload\":{}}"));
        receive(first, "daemon:workspaces_changed");
        receive(next, "daemon:workspaces_changed");
        assertThat(metrics.daemonSnapshot()).containsEntry("runtime_gone_delivered_hit_total", 2L)
                .containsEntry("runtime_gone_delivered_miss_total", 1L);
    }
}
