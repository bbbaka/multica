package ai.multica.server.channels;

import ai.multica.server.UuidV7;
import ai.multica.server.channels.ChannelProvider.Inbound;
import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelProvider.Target;
import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.ReplicaJob;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** A pending indicator belongs to one provider input. Never target a newer message by reading the session cursor. */
@Component
final class ChannelActivity {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelActivity.class);
    private static final SqlcQueries TYPING = SqlcQueries.load("channel_typing.sql");
    private static final String ACTIVE = SqlcQueries.load("channel.sql").statement("IsChannelMessageTypingActive");
    private static final String WEIXIN = SqlcQueries.load("weixin.sql").statement("IsWeixinTypingActive");
    private static final Set<String> ENABLED = Set.of("telegram", "slack", "feishu", "dingtalk", "weixin");
    private final ChannelActivityClient api;
    private final JdbcClient jdbc;
    private final Environment env;
    private final Map<UUID, Pending> pending = new ConcurrentHashMap<>();
    private final java.util.concurrent.ExecutorService jobs = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore slots = new Semaphore(16);

    private record Source(Installation row, Target target, UUID session, UUID message) {}
    private record Pending(Source source, String ticket, Instant expiry) {
        @Override public String toString() { return "Activity for " + source.message(); }
    }
    private record Reaction(UUID id, UUID installation, UUID workspace, String message, String reaction, String snapshot) {
        @Override public String toString() { return "Reaction " + id; }
    }

    ChannelActivity(ChannelActivityClient api, JdbcClient jdbc, Environment env) {
        this.api = api;
        this.jdbc = jdbc;
        this.env = env;
    }

    void submit(Installation row, Inbound input, ChannelRouter.Outcome outcome) {
        if (!env.getProperty("MULTICA_JAVA_WORKERS", Boolean.class, false) || outcome.message() == null
                || outcome.issue() != null || !ENABLED.contains(row.platform())
                || input.target().message().startsWith("slash:")) return;
        var source = new Source(row, input.target(), outcome.session(), outcome.message());
        Runnable enqueue = () -> {
            if (jobs.isShutdown() || !slots.tryAcquire()) return;
            try {
                jobs.submit(() -> {
                    try {
                        start(source);
                    } catch (InterruptedException stopped) {
                        Thread.currentThread().interrupt();
                    } catch (DeliveryException | RuntimeException failure) {
                        LOG.debug("Could not show {} activity for {}", row.platform(), source.message());
                    } finally {
                        slots.release();
                    }
                });
            } catch (java.util.concurrent.RejectedExecutionException closed) {
                slots.release();
            }
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { enqueue.run(); }
            });
        } else {
            enqueue.run();
        }
    }

    private boolean active(Source source) {
        Installation row = source.row();
        if ("weixin".equals(row.platform())) {
            return jdbc.sql(WEIXIN).param("installation_id", row.id()).param("chat_session_id", source.session())
                    .param("config", row.config().toString(), Types.OTHER).query(Boolean.class).single();
        }
        return jdbc.sql(ACTIVE).param("message_id", source.message()).param("chat_session_id", source.session())
                .param("workspace_id", row.workspace()).param("installation_id", row.id()).param("channel_type", row.platform())
                .query(Boolean.class).single();
    }

    private void start(Source source) throws InterruptedException, DeliveryException {
        var row = source.row();
        var target = source.target();
        if (!active(source)) return;
        switch (row.platform()) {
            case "telegram" -> api.telegram(row, target);
            case "feishu" -> addLark(source);
            case "slack", "dingtalk" -> {
                if (pending.size() >= 4096) return;
                if ("slack".equals(row.platform())) {
                    if (tooOld(target.message())) return;
                    api.slack(row, target, false);
                } else {
                    api.dingTalk(row, target, false, false);
                }
                var entry = new Pending(source, "", Instant.now().plusSeconds(7200));
                pending.put(source.message(), entry);
                if (!active(source)) clear(source.message(), entry);
            }
            case "weixin" -> startWeixin(source);
        }
    }

    private static boolean tooOld(String timestamp) {
        try {
            return Double.parseDouble(timestamp) < Instant.now().getEpochSecond() - 120;
        } catch (NumberFormatException ignored) {
            return false;
        }
    }

    private void startWeixin(Source source) throws DeliveryException, InterruptedException {
        var row = source.row();
        String user = source.target().chat();
        if (!user.equals(row.config().path("user_id").asText()) || pending.containsKey(source.session()) || pending.size() >= 4096) return;
        byte[] encrypted = jdbc.sql("""
                SELECT context_token_encrypted FROM weixin_account_state WHERE installation_id=? AND bot_id=? AND user_id=?
                """).params(row.id(), row.app(), user).query(byte[].class).optional().orElse(null);
        if (encrypted == null || row.box(env) == null) return;
        String context = new String(row.box(env).open(encrypted), StandardCharsets.UTF_8);
        String ticket = api.ticket(row, user, context);
        if (ticket.isBlank()) return;
        var entry = new Pending(source, ticket, Instant.now().plusSeconds(7200));
        if (pending.putIfAbsent(source.session(), entry) == null) api.weixin(row, user, ticket, false);
    }

    private void clear(UUID key, Pending entry) throws DeliveryException, InterruptedException {
        if (!pending.remove(key, entry)) return;
        Source source = entry.source();
        var row = source.row();
        var target = source.target();
        switch (row.platform()) {
            case "slack" -> api.slack(row, target, true);
            case "dingtalk" -> {
                api.dingTalk(row, target, true, false);
                boolean delivered = jdbc.sql("""
                        SELECT EXISTS (SELECT 1 FROM chat_message m JOIN channel_reply_delivery r ON r.turn_id=m.task_id
                          WHERE m.id=? AND r.installation_id=? AND r.phase='settled' AND r.settled_reason='delivered')
                        """).params(source.message(), row.id()).query(Boolean.class).single();
                if (delivered) api.dingTalk(row, target, false, true);
            }
            case "weixin" -> api.weixin(row, target.chat(), entry.ticket(), true);
        }
    }

    @Bean
    ReplicaJob channelActivitySweep() {
        return new ReplicaJob("channel-activity", Duration.ofSeconds(1), Duration.ofSeconds(5), Duration.ofSeconds(20), this::sweep);
    }

    void sweep() throws InterruptedException {
        for (var item : pending.entrySet()) {
            var entry = item.getValue();
            Source source = entry.source();
            try {
                if (Instant.now().isAfter(entry.expiry()) || !active(source)) {
                    clear(item.getKey(), entry);
                } else if ("weixin".equals(source.row().platform())) {
                    api.weixin(source.row(), source.target().chat(), entry.ticket(), false);
                }
            } catch (DeliveryException | RuntimeException ignored) {
                LOG.debug("Channel activity update failed for {}", source.message());
            }
        }
    }

    private void addLark(Source source) throws DeliveryException, InterruptedException {
        var row = source.row();
        var box = row.box(env);
        if (box == null) return;
        var secret = box.openBase64ToString(row.config().path("app_secret_encrypted").asText(""));
        // Match the Go cleanup ledger's Installation JSON. The stored secret is always sealed with the active key.
        var snapshot = ChannelCryptoSupport.JSON.createObjectNode().put("ID", row.id().toString())
                .put("WorkspaceID", row.workspace().toString()).put("AppID", row.app())
                .put("Region", row.config().path("region").asText("")).put("TenantKey", row.config().path("tenant_key").asText(""))
                .put("AppSecretEncrypted", box.sealToBase64(secret));
        UUID id = UuidV7.next();
        var skip = jdbc.sql(TYPING.statement("RegisterChannelTypingReaction"))
                .param("id", id).param("workspace_id", row.workspace()).param("chat_session_id", source.session())
                .param("chat_message_id", source.message()).param("installation_id", row.id())
                .param("channel_message_id", source.target().message()).param("installation_snapshot", snapshot.toString(), Types.OTHER)
                .query((rs, i) -> rs.getBoolean("cleanup_required")).optional().orElse(null);
        if (skip == null) return;
        if (skip || !active(source)) {
            jdbc.sql(TYPING.statement("SkipChannelTypingReactionAdd", "id")).param("id", id).update();
            return;
        }
        String reaction = api.addLark(row, source.target().message());
        jdbc.sql(TYPING.statement("FinishChannelTypingReactionAdd")).param("id", id)
                .param("reaction_id", reaction).param("cleanup_required", !active(source))
                .query((rs, i) -> true).optional();
    }

    @Bean
    ReplicaJob channelReactionCleanup() {
        return new ReplicaJob("channel-reaction-cleanup", Duration.ZERO, Duration.ofSeconds(30),
                Duration.ofSeconds(25), this::cleanupLark);
    }

    void cleanupLark() throws InterruptedException {
        if (ChannelCryptoSupport.SecretBox.fromEnv(env, "MULTICA_LARK_SECRET_KEY") == null) return;
        jdbc.sql(TYPING.statement("ExpireChannelTypingReactionCleanup")).query((rs, i) -> true).list();
        jdbc.sql(TYPING.statement("PruneChannelTypingReactionCleanup")).update();
        var rows = jdbc.sql(TYPING.statement("ClaimChannelTypingReactionCleanup"))
                .param("chat_session_id", null, Types.OTHER)
                .query((rs, i) -> new Reaction(rs.getObject("id", UUID.class), rs.getObject("installation_id", UUID.class),
                        rs.getObject("workspace_id", UUID.class), rs.getString("channel_message_id"),
                        rs.getString("reaction_id"), rs.getString("installation_snapshot"))).list();
        for (var entry : rows) {
            if (Thread.currentThread().isInterrupted()) return;
            try {
                var snapshot = ChannelCryptoSupport.JSON.readTree(entry.snapshot());
                if (!entry.installation().toString().equals(snapshot.path("ID").asText())
                        || !entry.workspace().toString().equals(snapshot.path("WorkspaceID").asText())) continue;
                var config = ChannelCryptoSupport.JSON.createObjectNode().put("app_id", snapshot.path("AppID").asText(""))
                        .put("app_secret_encrypted", snapshot.path("AppSecretEncrypted").asText(""))
                        .put("region", snapshot.path("Region").asText(""));
                var row = new Installation(entry.installation(), entry.workspace(), null, null, "feishu", config);
                api.clearLark(row, entry.message(), entry.reaction());
                jdbc.sql(TYPING.statement("AcknowledgeChannelTypingReactionCleanup")).param("id", entry.id())
                        .param("reaction_id", entry.reaction()).update();
            } catch (DeliveryException | IOException | RuntimeException failure) {
                LOG.debug("Reaction cleanup deferred for {}", entry.id());
            }
        }
    }

    @PreDestroy
    void stop() {
        jobs.shutdownNow();
    }
}
