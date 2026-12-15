package ai.multica.server.channels.delivery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import ai.multica.server.channels.ChannelTestSchema;
import ai.multica.server.channels.ChannelTextSender;
import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.ws.ClientRealtimeHub;
import ai.multica.server.ws.RealtimeMetrics;
import ai.multica.server.ws.ShardedRedisRealtimeRelay;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=${MULTICA_TEST_REDIS_URL:}", "JWT_SECRET=reply-test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class ChannelReplyDatabaseTest {
    @Autowired JdbcConnectionDetails database;
    @Autowired ObjectMapper json;
    @Autowired(required = false) RedisConnectionFactory factory;
    private ChannelTestSchema schema;
    private JdbcTemplate db;
    private ChannelReplyStore store;
    private final UUID workspace = UUID.randomUUID();
    private final UUID session = UUID.randomUUID();
    private final UUID installation = UUID.randomUUID();
    private final UUID binding = UUID.randomUUID();
    private final UUID agent = UUID.randomUUID();
    private final UUID task = UUID.randomUUID();
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final ChannelTextSender provider = (id, text, previous) -> {
        calls.add(previous + ":" + text);
        return previous.isEmpty() ? "post-" + calls.size() : previous;
    };

    @BeforeEach
    void prepare() {
        schema = new ChannelTestSchema(database, "workspace", "agent", "agent_task_queue", "task_message",
                "chat_session", "chat_message", "attachment", "channel_installation", "channel_chat_session_binding",
                "channel_reply_delivery", "channel_task_delivery", "channel_outbound_message");
        db = schema.db;
        store = new ChannelReplyStore(schema.client, schema.transactions);
        db.update("INSERT INTO workspace (id,name,slug) VALUES (?,'Example','example')", workspace);
        db.update("INSERT INTO agent (id,workspace_id,name,runtime_mode) VALUES (?,?,'Agent','cloud')", agent, workspace);
        db.update("""
                INSERT INTO chat_session (id, workspace_id, agent_id, creator_id) VALUES (?,?,?,gen_random_uuid())
                """, session, workspace, agent);
        db.update("""
                INSERT INTO channel_installation (id, workspace_id, agent_id, installer_user_id, channel_type, status)
                VALUES (?, ?, ?, gen_random_uuid(), 'telegram', 'active')
                """, installation, workspace, agent);
        db.update("""
                INSERT INTO channel_chat_session_binding (id,chat_session_id,installation_id,channel_type,
                    channel_chat_id,chat_type,route_revision) VALUES (?,?,?,'telegram','-42','group',1)
                """, binding, session, installation);
        start(task, null);
    }

    @AfterEach
    void cleanUp() {
        if (schema != null) schema.close();
    }

    @Test
    void automaticRetryEditsTheSamePlaceholderAndLateFramesDoNotReopenIt() throws Exception {
        var delivery = delivery(provider);
        delivery.partial(target(task), "pré");
        assertThat(state()).isEqualTo("streaming:known:0:");
        status(task, "failed");
        UUID retry = UUID.randomUUID();
        start(retry, task);
        assertThat(store.resolve(workspace, task)).isEmpty();
        delivery.partial(target(retry), "retry");
        complete(retry, "final");
        delivery.terminal(target(retry));
        delivery.terminal(target(retry));
        delivery.partial(target(retry), "late");
        assertThat(calls).containsExactly(":pré", "post-1:retry", "post-1:final");
        assertThat(state()).isEqualTo("settled:known:1:delivered");
        assertThat(db.queryForObject("SELECT turn_id FROM channel_reply_delivery", UUID.class)).isEqualTo(task);
        assertThat(db.queryForObject("SELECT attempt_depth FROM channel_reply_delivery", Integer.class)).isEqualTo(1);
        assertThat(db.queryForObject("SELECT channel_outbound_message_ids[1] FROM chat_message", String.class))
                .isEqualTo("-42:post-1");
    }

    @Test
    void equalTelegramMessageNumbersInDifferentChatsKeepSeparateProvenance() throws Exception {
        var delivery = delivery((id, body, previous) -> "17");
        complete(task, "one");
        delivery.terminal(target(task));
        UUID other = UUID.randomUUID();
        start(other, null);
        db.update("UPDATE channel_chat_session_binding SET channel_chat_id='-28:topic'");
        db.update("""
                UPDATE channel_task_delivery SET channel_chat_id='-28:topic',config='{"chat_id":"-28"}'
                WHERE task_id=?
                """, other);
        complete(other, "two");
        delivery.terminal(target(other));
        assertThat(db.queryForList("SELECT channel_message_id FROM channel_outbound_message", String.class))
                .containsExactlyInAnyOrder("-42:17", "-28:17");
        assertThat(db.queryForList("SELECT channel_outbound_message_ids[1] FROM chat_message", String.class))
                .containsExactlyInAnyOrder("-42:17", "-28:17");
        assertThat(db.queryForList("SELECT message_id FROM channel_reply_delivery", String.class))
                .containsExactly("17", "17");
    }

    @Test
    void pendingReplyCommitsWithTaskAndRecoversWithoutAnAfterCommitNotification() throws Exception {
        var dispatcher = new ChannelReplyDispatcher(store, provider, mock(ShardedRedisRealtimeRelay.class), null, json);
        var pending = new ChannelReplyPending(workspace, task);
        schema.transactions.executeWithoutResult(tx -> {
            complete(task, "rolled back");
            dispatcher.reserve(pending);
            assertThat(store.recoverable(Set.of())).containsExactly(task);
            tx.setRollbackOnly();
        });
        assertThat(store.recoverable(Set.of())).isEmpty();
        assertThat(target(task).status()).isEqualTo("running");
        schema.transactions.executeWithoutResult(tx -> {
            complete(task, "committed");
            dispatcher.reserve(pending);
        });
        dispatcher.start();
        try {
            dispatcher.recoverChannelDeliveries().action().run();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(state()).isEqualTo("settled:known:1:delivered"));
            dispatcher.reserve(pending);
            dispatcher.recoverChannelDeliveries().action().run();
        } finally {
            dispatcher.stop();
        }
        assertThat(calls).containsExactly(":committed");
    }

    @Test
    void reservingARetryDoesNotRevokeAnInFlightPlaceholder() throws Exception {
        var lease = store.acquire(target(task), false).orElseThrow();
        assertThat(store.markSending(lease)).isTrue();
        status(task, "failed");
        UUID retry = UUID.randomUUID();
        start(retry, task);
        complete(retry, "second attempt");
        store.reserve(target(retry));
        assertThat(store.recoverable(Set.of())).isEmpty();
        assertThat(store.placeholder(lease, "early")).isTrue();
        store.release(lease);
        assertThat(store.recoverable(Set.of())).containsExactly(retry);
        delivery(provider).terminal(target(retry));
        assertThat(calls).containsExactly("early:second attempt");
    }

    @Test
    void repeatedRateLimitsDoNotRestartTheRetryBudget() throws Exception {
        complete(task, "content");
        db.update("UPDATE agent_task_queue SET completed_at=now()-interval '4 minutes'");
        var limited = delivery((id, body, previous) -> {
            throw new DeliveryException(Kind.RETRY, Duration.ofSeconds(65));
        });
        assertThat(limited.terminal(target(task))).isZero();
        assertThat(store.recoverable(Set.of())).isEmpty();
        assertThat(state()).isEqualTo("settled:none:0:retry_expired");
    }

    @Test
    void oneLeaseOwnerSendsAndNoRedispatchAfterOwnerLossInFlight() throws Exception {
        complete(task, "answer");
        CountDownLatch sending = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var first = delivery((id, body, previous) -> {
            sending.countDown();
            release.await();
            return "late";
        });
        var second = delivery(provider);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var attempt = pool.submit(() -> first.terminal(target(task)));
            try {
                assertThat(sending.await(30, TimeUnit.SECONDS)).isTrue();
                assertThat(second.terminal(target(task))).isPositive();
                assertThat(state()).isEqualTo("terminal:in_flight:0:");
                expire();
                second.terminal(target(task));
                assertThat(state()).isEqualTo("settled:unknown:0:send_result_unknown");
            } finally {
                release.countDown();
            }
            attempt.get();
        }
        assertThat(calls).isEmpty();
        assertThat(state()).isEqualTo("settled:unknown:0:send_result_unknown");
        assertThat(db.queryForObject("SELECT count(*) FROM channel_outbound_message", Integer.class)).isZero();
    }

    @Test
    void uncertainPlaceholderCanNeverBecomeASecondMessage() throws Exception {
        delivery((id, text, previous) -> { throw new DeliveryException(Kind.UNKNOWN); }).partial(target(task), "first");
        complete(task, "answer");
        delivery(provider).terminal(target(task));
        assertThat(state()).isEqualTo("settled:unknown:0:send_result_unknown");
        assertThat(calls).isEmpty();
    }

    @Test
    void resumesAtFirstUnconfirmedChunkWithoutSplittingSurrogatePairs() throws Exception {
        String prefix = "é".repeat(3499);
        complete(task, prefix + "🙂end");
        var rateLimited = new AtomicBoolean(true);
        var delivery = delivery((id, text, previous) -> {
            if (text.equals("🙂end") && rateLimited.getAndSet(false)) {
                throw new DeliveryException(Kind.RETRY, Duration.ofSeconds(7));
            }
            return provider.send(id, text, previous);
        });
        assertThat(delivery.terminal(target(task))).isEqualTo(Duration.ofSeconds(7));
        assertThat(state()).isEqualTo("terminal:known:1:");
        assertThat(store.recoverable(Set.of())).isEmpty();
        expire();
        assertThat(store.recoverable(Set.of())).containsExactly(task);
        delivery.terminal(target(task));
        assertThat(calls).containsExactly(":" + prefix, ":🙂end");
        assertThat(state()).isEqualTo("settled:known:2:delivered");
        assertThat(store.recoverable(Set.of())).isEmpty();
    }

    @Test
    void terminalAndEmptyStatesPreventLateStreamingAndNeverDiscloseFailureDetails() throws Exception {
        var delivery = delivery(provider);
        status(task, "cancelled");
        delivery.terminal(target(task));
        assertThat(state()).isEqualTo("settled:none:0:cancelled");
        UUID silent = UUID.randomUUID();
        start(silent, null);
        status(silent, "completed");
        delivery.terminal(target(silent));
        delivery.partial(target(silent), "late");
        assertThat(calls).isEmpty();
        UUID failed = UUID.randomUUID();
        start(failed, null);
        status(failed, "failed");
        db.update("UPDATE agent_task_queue SET error='private provider details' WHERE id=?", failed);
        delivery.terminal(target(failed));
        assertThat(calls).containsExactly(":❌ The agent run failed. Please try again.");
        assertThat(db.queryForList("SELECT settled_reason FROM channel_reply_delivery", String.class))
                .containsExactlyInAnyOrder("empty_reply", "cancelled", "failure_notice");
    }

    @Test
    void attachmentOnlyReplyUsesThePersistedAssistantAndWorkspace() throws Exception {
        UUID assistant = complete(task, "");
        UUID permitted = file(assistant, workspace);
        file(assistant, UUID.randomUUID());
        file(UUID.randomUUID(), workspace);
        var uploaded = new ArrayList<UUID>();
        ChannelTextSender sender = new ChannelTextSender() {
            public String send(UUID id, String text, String previous) {
                throw new AssertionError("No synthetic text for an attachment-only reply");
            }

            public String sendAttachment(UUID id, UUID attachment, String name, String type) {
                assertThat(id).isEqualTo(task);
                assertThat(name).isEqualTo("report.pdf");
                assertThat(type).isEqualTo("application/pdf");
                uploaded.add(attachment);
                return "file-1";
            }
        };
        delivery(sender).terminal(target(task));
        delivery(sender).terminal(target(task));
        assertThat(uploaded).containsExactly(permitted);
        assertThat(state()).isEqualTo("settled:known:1:delivered");
    }

    @Test
    void missingTenantRevokedInstallationAndMovedRouteCannotPublish() {
        assertThat(store.resolve(UUID.randomUUID(), task)).isEmpty();
        db.update("UPDATE channel_chat_session_binding SET route_revision=2");
        assertThat(store.resolve(workspace, task)).isEmpty();
        db.update("UPDATE channel_chat_session_binding SET route_revision=1");
        db.update("UPDATE channel_installation SET status='revoked'");
        assertThat(store.resolve(workspace, task)).isEmpty();
    }

    @Test
    void rejectedEditDoesNotPostAnUnrelatedMessage() throws Exception {
        delivery(provider).partial(target(task), "…");
        complete(task, "answer");
        delivery((id, body, previous) -> {
            assertThat(previous).isEqualTo("post-1");
            throw new DeliveryException(Kind.REJECTED);
        }).terminal(target(task));
        assertThat(state()).isEqualTo("settled:known:0:edit_rejected");
        assertThat(calls).containsExactly(":…");
    }

    @Test
    void eventsRebuildOnlyVisibleProseFromDurableFragmentsAndKeepTerminalOrder() throws Exception {
        db.update("""
                INSERT INTO task_message (task_id,seq,type,content,input,output) VALUES
                  (?,1,'text','Public',NULL,NULL),(?,2,'tool_use','hidden','{"token":"hidden"}',NULL),
                  (?,3,'tool_result',NULL,NULL,'hidden output'),(?,4,'text','answer',NULL,NULL)
                """, task, task, task, task);
        var relay = mock(ShardedRedisRealtimeRelay.class);
        var dispatcher = new ChannelReplyDispatcher(store, provider, relay, null, json);
        dispatcher.start();
        try {
            dispatcher.event(event(task, "task:message", Map.of("type", "tool_result", "output", "hidden output")));
            dispatcher.event(event(task, "task:message", Map.of("type", "text", "content", "untrusted")));
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(calls).containsExactly(":Public\n\nanswer"));
            complete(task, "final");
            dispatcher.event(event(task, "chat:done", Map.of("content", "untrusted")));
            dispatcher.event(event(task, "chat:done", Map.of("content", "duplicate")));
            UUID next = UUID.randomUUID();
            start(next, null);
            complete(next, "next answer");
            dispatcher.event(event(next, "chat:done", Map.of()));
        } finally {
            dispatcher.stop();
        }
        assertThat(calls).containsExactly(":Public\n\nanswer", "post-1:final", ":next answer");
        assertThat(db.queryForObject("SELECT count(*) FROM channel_reply_delivery WHERE phase='settled'", Integer.class))
                .isEqualTo(2);
    }

    @Test
    void suppressesRetryPendingFailuresAndEventsForOtherSessions() {
        status(task, "failed");
        var dispatcher = new ChannelReplyDispatcher(store, provider, mock(ShardedRedisRealtimeRelay.class), null, json);
        dispatcher.start();
        try {
            dispatcher.event(event(task, "task:failed", Map.of("retry_pending", true)));
            dispatcher.event(event(task, "task:failed", Map.of("chat_session_id", UUID.randomUUID())));
        } finally {
            dispatcher.stop();
        }
        assertThat(calls).isEmpty();
        assertThat(db.queryForObject("SELECT count(*) FROM channel_reply_delivery", Integer.class)).isZero();
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MULTICA_TEST_REDIS_URL", matches = ".+")
    void onlyTheWecomConnectionHolderCanConsumeAReplyAndRedisClaimsSurviveReplays() throws Exception {
        for (String table : List.of("channel_installation", "channel_chat_session_binding", "channel_task_delivery")) {
            db.update("UPDATE " + table + " SET channel_type='wecom'");
        }
        complete(task, "trusted");
        String prefix = "test:wecom:" + UUID.randomUUID() + ":";
        var keys = new StringRedisSerializer() {
            @Override public byte[] serialize(String value) {
                return super.serialize(prefix + value);
            }
        };
        var redis = new StringRedisTemplate(factory);
        redis.setKeySerializer(keys);
        // XADD uses raw serialized stream keys. Keep Lua source serialization unmodified on the claim client.
        var streams = new StringRedisTemplate(factory);
        streams.setKeySerializer(keys);
        streams.setStringSerializer(keys);
        var env = new MockEnvironment().withProperty("MULTICA_JAVA_PRIMARY", "true")
                .withProperty("REDIS_URL", "redis://localhost:1").withProperty("REALTIME_RELAY_SHARDS", "1")
                .withProperty("REALTIME_RELAY_STREAM_TTL_ENABLED", "true");
        var events = new LinkedBlockingQueue<Object>();
        var hub = mock(ClientRealtimeHub.class);
        var transport = new ShardedRedisRealtimeRelay(streams, hub, new RealtimeMetrics(), json, events::add, env);
        var nonOwner = mock(ChannelTextSender.class);
        var origin = new ChannelReplyDispatcher(store, nonOwner, transport, redis, json);
        var receiver = new ChannelReplyDispatcher(store, provider, transport, redis, json);
        String key = "wecom:outbound:claim:wecom:chat:done:" + task;
        try {
            transport.start();
            origin.start();
            receiver.start();
            origin.event(event(task, "chat:done", Map.of("content", "untrusted")));
            var frame = (WecomRelayFrame) events.poll(30, TimeUnit.SECONDS);
            assertThat(frame).isNotNull();
            assertThat(store.recoverable(Set.of())).isEmpty();
            assertThat(store.recoverable(Set.of(installation))).containsExactly(task);
            assertThat(frame.eventId()).isEqualTo("wecom:chat:done:" + task);
            assertThat(json.readTree(frame.payloadJson()).path("content").asText()).isEqualTo("trusted");
            receiver.relayed(new WecomRelayFrame(UUID.randomUUID().toString(), frame.eventId(), frame.payloadJson()));
            receiver.relayed(new WecomRelayFrame(frame.scopeId(), "wrong", frame.payloadJson()));
            receiver.stop();
            assertThat(calls).isEmpty();
            receiver.start();
            receiver.relayed(new WecomRelayFrame(frame.scopeId(), frame.eventId(),
                    frame.payloadJson().replace("trusted", "forged")));
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(redis.opsForValue().get(key)).isEqualTo("settled"));
            assertThat(redis.getExpire(key)).isBetween(1L, 3600L);
            receiver.relayed(frame);
            origin.relayed(frame);
            receiver.stop();
            assertThat(calls).containsExactly(":trusted");
            verifyNoInteractions(hub);
        } finally {
            origin.stop();
            receiver.stop();
            transport.destroy();
            redis.delete(List.of(key, "ws:relay:shard:0"));
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MULTICA_TEST_REDIS_URL", matches = ".+")
    void redisClaimOwnedByPeerIsRespectedAndGoSettlementSurvivesExpiry() throws Exception {
        var redis = new StringRedisTemplate(factory);
        var sharded = mock(ShardedRedisRealtimeRelay.class);
        when(sharded.supportsShardedRelay()).thenReturn(true);
        when(sharded.replayGrace()).thenReturn(Duration.ofSeconds(30));
        var relay = new WecomReplyRelay(sharded, redis, json, store);
        for (String table : List.of("channel_installation", "channel_chat_session_binding", "channel_task_delivery")) {
            db.update("UPDATE " + table + " SET channel_type='wecom'");
        }
        complete(task, "trusted");
        var t = target(task);
        store.reserve(t);
        String key = "wecom:outbound:claim:wecom:chat:done:" + task;
        try {
            redis.opsForValue().set(key, "peer", Duration.ofSeconds(30));
            relay.deliver(t, delivery(provider));
            assertThat(redis.opsForValue().get(key)).isEqualTo("peer");
            assertThat(state()).isEqualTo("terminal:none:0:");
            redis.opsForValue().set(key, "settled", Duration.ofSeconds(30));
            relay.deliver(t, delivery(provider));
            assertThat(state()).isEqualTo("settled:none:0:relay_settled");
            redis.delete(key);
            relay.deliver(t, delivery(provider));
            assertThat(calls).isEmpty();
        } finally {
            redis.delete(key);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MULTICA_TEST_REDIS_URL", matches = ".+")
    void interruptedWecomSendCannotBeReplayedEvenAfterClaimExpiry() throws Exception {
        var redis = new StringRedisTemplate(factory);
        var sharded = mock(ShardedRedisRealtimeRelay.class);
        when(sharded.supportsShardedRelay()).thenReturn(true);
        when(sharded.replayGrace()).thenReturn(Duration.ofSeconds(30));
        var relay = new WecomReplyRelay(sharded, redis, json, store);
        for (String table : List.of("channel_installation", "channel_chat_session_binding", "channel_task_delivery")) {
            db.update("UPDATE " + table + " SET channel_type='wecom'");
        }
        complete(task, "reply");
        var t = target(task);
        store.reserve(t);
        String key = "wecom:outbound:claim:wecom:chat:done:" + task;
        var sending = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        try {
            var worker = Thread.ofVirtual().start(() -> {
                try {
                    relay.deliver(t, delivery((id, text, previous) -> {
                        sending.countDown();
                        finish.await();
                        return "interrupted";
                    }));
                } catch (InterruptedException expected) {
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(sending.await(30, TimeUnit.SECONDS)).isTrue();
            worker.interrupt();
            assertThat(worker.join(Duration.ofSeconds(30))).isTrue();
            assertThat(state()).isEqualTo("settled:unknown:0:send_result_unknown");
            assertThat(redis.opsForValue().get(key)).isEqualTo("settled");
            redis.delete(key);
            relay.deliver(t, delivery(provider));
            assertThat(calls).isEmpty();
        } finally {
            finish.countDown();
            redis.delete(key);
        }
    }

    private WorkspaceEvent event(UUID id, String type, Map<String, Object> extras) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("task_id", id.toString());
        payload.put("chat_session_id", session.toString());
        payload.putAll(extras);
        return new WorkspaceEvent(workspace, type, "system", null, payload);
    }

    private UUID file(UUID assistant, UUID tenant) {
        return db.queryForObject("""
                INSERT INTO attachment (workspace_id,chat_session_id,chat_message_id,task_id,uploader_type,uploader_id,
                    filename,url,content_type,size_bytes) VALUES (?,?,?,?,'agent',?,'report.pdf','url','application/pdf',3)
                RETURNING id
                """, UUID.class, tenant, session, assistant, task, agent);
    }

    private void start(UUID id, UUID parent) {
        db.update("""
                INSERT INTO agent_task_queue(id,agent_id,chat_session_id,status,retry_of_task_id)
                VALUES (?,?,?,'running',?)
                """, id, agent, session, parent);
        db.update("""
                INSERT INTO channel_task_delivery(task_id,binding_id,installation_id,channel_type,channel_chat_id,
                    chat_type,route_revision) VALUES (?,?,?,'telegram','-42','group',1)
                """, id, binding, installation);
    }

    private UUID complete(UUID id, String body) {
        status(id, "completed");
        return db.queryForObject("""
                INSERT INTO chat_message (chat_session_id,task_id,role,content)
                VALUES (?,?,'assistant',?) RETURNING id
                """, UUID.class, session, id, body);
    }

    private void status(UUID id, String status) {
        db.update("UPDATE agent_task_queue SET status=?,completed_at=now() WHERE id=?", status, id);
    }

    private void expire() {
        db.update("UPDATE channel_reply_delivery SET owner_expires_at=now()-interval '1 second'");
    }

    private String state() {
        return db.queryForObject("""
                SELECT phase||':'||send_state||':'||chunks_sent||':'||settled_reason FROM channel_reply_delivery
                """, String.class);
    }

    private ChannelReplyStore.Target target(UUID id) {
        return store.resolve(workspace, id).orElseThrow();
    }

    private ChannelReplyDelivery delivery(ChannelTextSender sender) {
        return new ChannelReplyDelivery(store, sender);
    }
}
