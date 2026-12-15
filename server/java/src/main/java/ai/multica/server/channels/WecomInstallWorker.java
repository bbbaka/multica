package ai.multica.server.channels;

import ai.multica.server.ProviderResponses;
import ai.multica.server.channels.ChannelCryptoSupport.ChannelApiException;
import ai.multica.server.channels.ChannelCryptoSupport.SecretBox;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workers.ReplicaJob;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** QR generation and polling resume from PostgreSQL on any worker replica. */
@Component
final class WecomInstallWorker {
    private static final SqlcQueries SQL = SqlcQueries.load("wecom_install_session.sql");
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(TIMEOUT)
            .followRedirects(HttpClient.Redirect.NEVER).build();
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ChannelBindingAndPlatformService channels;
    private final ApplicationEventPublisher events;
    private final Environment env;

    WecomInstallWorker(JdbcClient jdbc, TransactionTemplate tx, ChannelBindingAndPlatformService channels,
            ApplicationEventPublisher events, Environment env) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.channels = channels;
        this.events = events;
        this.env = env;
    }

    record Claim(UUID id, UUID workspace, UUID agent, UUID initiator, String status, String lease,
                 String encryptedCode, Timestamp created, Timestamp expires) {}

    @Bean
    ReplicaJob wecomInstallPoll() {
        return new ReplicaJob("wecom_install_poll", Duration.ZERO, Duration.ofSeconds(1), Duration.ofMinutes(2), () -> {
            if (SecretBox.fromEnv(env, "MULTICA_WECOM_SECRET_KEY") == null) return;
            while (!Thread.currentThread().isInterrupted()) {
                Claim row = claim();
                if (row == null) break;
                process(row);
            }
        });
    }

    @Bean
    ReplicaJob wecomInstallPurge() {
        return new ReplicaJob("wecom_install_purge", Duration.ofMinutes(1), Duration.ofMinutes(1),
                Duration.ofSeconds(30), () -> {
                    if (SecretBox.fromEnv(env, "MULTICA_WECOM_SECRET_KEY") == null) return;
                    Instant now = Instant.now();
                    jdbc.sql(SQL.statement("PurgeTerminalWecomInstallSessions"))
                            .param("terminal_cutoff", Timestamp.from(now.minusSeconds(1800)))
                            .param("creating_cutoff", Timestamp.from(now.minusSeconds(60))).update();
                });
    }

    Claim claim() {
        return jdbc.sql(SQL.statement("ClaimDueWecomInstallSession"))
                .param("lease_token", ChannelCryptoSupport.randomHex(16))
                .param("lease_expires_at", Timestamp.from(Instant.now().plusSeconds(30)))
                .query((rs, i) -> new Claim(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                        rs.getObject("agent_id", UUID.class), rs.getObject("initiator_user_id", UUID.class),
                        rs.getString("status"), rs.getString("lease_token"), rs.getString("scode_encrypted"),
                        rs.getTimestamp("created_at"), rs.getTimestamp("expires_at"))).optional().orElse(null);
    }

    void process(Claim row) throws InterruptedException {
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_WECOM_SECRET_KEY");
        if (box == null || !channels.isWecomScanSupported()) {
            fail(row, "integration_unconfigured", "WeCom install is not enabled on this server");
            return;
        }
        boolean creating = "creating".equals(row.status());
        try {
            if (creating) {
                if (row.created().toInstant().isBefore(Instant.now().minusSeconds(30))) {
                    fail(row, "generate_failed", "Failed to generate WeCom QR code in time");
                    return;
                }
                JsonNode result = provider("generate", null);
                String code = result.path("scode").asText(""), qr = result.path("auth_url").asText("");
                if (code.isBlank() || qr.isBlank()) throw new IOException("Missing WeCom QR code");
                defer(row, "pending", box.sealToBase64(code), box.sealToBase64(qr));
                return;
            }
            if (expired(row)) return;
            String code;
            try {
                code = box.openBase64ToString(row.encryptedCode());
            } catch (ChannelApiException e) {
                fail(row, "internal_error", "Install session state could not be decrypted");
                return;
            }
            JsonNode result = provider("query_result", code);
            if (expired(row)) return;
            switch (result.path("status").asText("")) {
                case "init", "pending" -> defer(row, "pending", null, null);
                case "success" -> {
                    String botId = result.at("/bot_info/botid").asText("").strip();
                    String secret = result.at("/bot_info/secret").asText("").strip();
                    if (botId.isEmpty() || secret.isEmpty()) {
                        throw new IOException("Incomplete WeCom credentials");
                    }
                    complete(row, box, botId, secret);
                }
                default -> throw new IOException("Unknown WeCom status");
            }
        } catch (IOException | IllegalArgumentException ignored) {
            // The provider URL carries the polling credential. Never log transport exceptions.
            defer(row, row.status(), null, null);
        }
    }

    private boolean expired(Claim row) {
        if (row.expires() != null && row.expires().toInstant().isAfter(Instant.now())) return false;
        fail(row, "expired", "The WeCom QR code has expired");
        return true;
    }

    private JsonNode provider(String operation, String code) throws IOException, InterruptedException {
        String base = ChannelCryptoSupport.propOrDefault(env, "MULTICA_WECOM_API_BASE_URL", "https://work.weixin.qq.com");
        String source = ChannelCryptoSupport.propOrDefault(env, "MULTICA_WECOM_SOURCE_ID", "multica");
        String query = (code == null ? "" : "scode=" + URLEncoder.encode(code, StandardCharsets.UTF_8) + "&")
                + "source=" + URLEncoder.encode(source, StandardCharsets.UTF_8);
        var request = HttpRequest.newBuilder(URI.create(base.replaceAll("/+$", "") + "/ai/qc/" + operation + "?" + query))
                .timeout(TIMEOUT).header("Accept", "application/json").GET().build();
        var response = http.send(request, ProviderResponses.bounded(64 << 10, TIMEOUT));
        if (response.statusCode() / 100 != 2) throw new IOException("WeCom provider unavailable");
        var body = ChannelCryptoSupport.JSON.readTree(response.body());
        if (body == null || !body.path("data").isObject()) throw new IOException("Invalid WeCom response");
        return body.get("data");
    }

    private void complete(Claim row, SecretBox box, String botId, String secret) {
        try {
            String sealed = channels.verifyWecomBot(row.workspace(), row.agent(), botId, secret, box);
            tx.executeWithoutResult(status -> {
                // A late worker may not write credentials after a different replica took the lease.
                boolean owned = jdbc.sql("""
                        SELECT true FROM wecom_install_session
                        WHERE id=? AND status='pending' AND lease_token=? AND lease_expires_at>now()
                        FOR UPDATE
                        """).params(row.id(), row.lease()).query(Boolean.class).optional().orElse(false);
                if (!owned) return;
                boolean allowed = jdbc.sql("""
                        SELECT EXISTS (
                          SELECT 1 FROM agent a JOIN member m ON m.workspace_id=a.workspace_id
                          WHERE a.workspace_id=? AND a.id=? AND a.archived_at IS NULL
                            AND m.user_id=? AND m.role IN ('owner','admin'))
                        """).params(row.workspace(), row.agent(), row.initiator()).query(Boolean.class).single();
                if (!allowed) {
                    fail(row, "bind_failed", "Workspace or agent access changed");
                    return;
                }
                var installation = channels.saveWecomBot(row.workspace(), row.agent(), row.initiator(), botId, sealed, "");
                int updated = jdbc.sql(SQL.statement("CompleteWecomInstallSession"))
                        .param("installation_id", installation.id()).param("id", row.id()).param("lease_token", row.lease())
                        .update();
                if (updated != 1) {
                    status.setRollbackOnly();
                    return;
                }
                WorkspaceEvent.publish(events, new WorkspaceEvent("wecom_installation:created", row.workspace(), "system",
                        row.initiator(), Map.of("installation_id", installation.id().toString(), "agent_id", row.agent().toString()), null));
            });
        } catch (RuntimeException failure) {
            boolean conflict = failure instanceof ChannelApiException api && api.status() == 409;
            fail(row, conflict ? "installation_conflict" : "bind_failed", "Could not finalize the WeCom install");
        }
    }

    private void defer(Claim row, String status, String code, String qr) {
        Instant now = Instant.now();
        jdbc.sql(SQL.statement("DeferClaimedWecomInstallSession"))
                .param("id", row.id()).param("lease_token", row.lease()).param("status", status)
                .param("poll_after", Timestamp.from(now.plusSeconds("creating".equals(status) ? 1 : 2)))
                .param("scode_encrypted", code).param("qr_code_url_encrypted", qr)
                .param("expires_at", code == null ? null : Timestamp.from(now.plusSeconds(300))).update();
    }

    private void fail(Claim row, String reason, String message) {
        jdbc.sql(SQL.statement("FailWecomInstallSession")).param("id", row.id()).param("lease_token", row.lease())
                .param("error_reason", reason).param("error_message", message).update();
    }
}
