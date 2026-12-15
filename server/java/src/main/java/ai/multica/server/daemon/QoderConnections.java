package ai.multica.server.daemon;

import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.RuntimeManagementService.QoderStoredSettings;
import ai.multica.server.workspaces.CredentialCacheInvalidator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.net.http.HttpClient;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Managed bridge leases and encrypted checkpoints shared with the Go supervisor. */
@Component
public final class QoderConnections {
    private static final Logger LOG = LoggerFactory.getLogger(QoderConnections.class);
    private static final String ACTIVE = """
            c.enabled AND EXISTS (SELECT 1 FROM member m WHERE m.workspace_id=c.workspace_id
                AND m.user_id=c.owner_id AND m.role IN ('owner', 'admin'))
            """;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final VcsSecretBox secrets;
    private final CredentialCacheInvalidator cache;
    private final DaemonClaimAndLifecycleService tasks;
    private final ObjectMapper json;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER).build();
    private volatile Set<String> testEndpoints = Set.of();

    QoderConnections(JdbcClient jdbc, PlatformTransactionManager manager, VcsSecretBox secrets,
            CredentialCacheInvalidator cache, DaemonClaimAndLifecycleService tasks, ObjectMapper json) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.secrets = secrets;
        this.cache = cache;
        this.tasks = tasks;
        this.json = json;
    }

    @PreDestroy
    void close() {
        http.shutdownNow();
    }

    void setTestEndpoints(Set<String> urls) {
        testEndpoints = urls == null ? Set.of() : Set.copyOf(urls);
    }

    boolean allowed(String base) {
        return RuntimeManagementService.OFFICIAL_QODER_URLS.contains(base) || testEndpoints.contains(base);
    }

    QoderApi remote(QoderStoredSettings settings) {
        if (!allowed(settings.base_url())) throw new IllegalArgumentException("Invalid managed provider endpoint");
        return new QoderApi(http, json, settings.base_url(), settings.qoder_token(), null);
    }

    boolean configured() {
        return secrets.isVcsConfigured();
    }

    QoderApi local(String url, UUID workspace, String token) {
        return new QoderApi(http, json, url, token, workspace);
    }

    record Target(UUID workspace, long revision) {}

    Map<UUID, Target> refresh(JdbcClient leader) {
        leader.sql("""
                UPDATE daemon_token d SET expires_at=now()+interval '1 hour'
                FROM cloud_agent_connection c WHERE c.provider='qoder_cloud' AND d.id=c.token_id
                  AND d.expires_at<now()+interval '30 minutes' AND (%s)
                """.formatted(ACTIVE)).update();
        var hashes = leader.sql("""
                DELETE FROM daemon_token d USING cloud_agent_connection c
                WHERE c.provider='qoder_cloud' AND d.id=c.token_id AND NOT (%s)
                RETURNING d.token_hash
                """.formatted(ACTIVE)).query(String.class).list();
        cache.invalidateDaemonTokenHashes(hashes);
        Map<UUID, Target> targets = new LinkedHashMap<>();
        leader.sql("""
                SELECT c.workspace_id, c.revision FROM cloud_agent_connection c
                JOIN workspace w ON w.id=c.workspace_id
                WHERE c.provider='qoder_cloud' AND (%s)
                """.formatted(ACTIVE))
                .query((rs, i) -> new Target(rs.getObject(1, UUID.class), rs.getLong(2)))
                .list().forEach(target -> targets.put(target.workspace(), target));
        return targets;
    }

    void cleanupInactive(JdbcClient leader) {
        var inactive = leader.sql("""
                SELECT workspace_id FROM cloud_agent_connection c
                WHERE c.provider='qoder_cloud' AND c.journal_encrypted<>'' AND NOT (%s)
                """.formatted(ACTIVE)).query(UUID.class).list();
        for (var workspace : inactive) {
            if (Thread.currentThread().isInterrupted()) break;
            cleanup(workspace);
        }
    }

    record Snapshot(QoderStoredSettings settings, QoderJournal journal) {}

    Snapshot load(Target target) {
        return jdbc.sql("""
                SELECT config_encrypted, journal_encrypted FROM cloud_agent_connection c
                WHERE c.provider='qoder_cloud' AND c.workspace_id=? AND c.revision=? AND (%s)
                """.formatted(ACTIVE)).params(target.workspace(), target.revision()).query((rs, index) -> {
                    var config = settings(rs.getString(1));
                    String sealed = rs.getString(2);
                    String raw = sealed.isEmpty() ? "" : secrets.openVcsBase64(sealed);
                    return new Snapshot(config, QoderJournal.read(json, raw, target.workspace(), config));
                }).single();
    }

    static final class CheckpointFailure extends RuntimeException {
        CheckpointFailure() {
            super("Cannot persist managed execution state");
        }
    }

    void persist(Lease lease, QoderJournal journal) {
        try {
            String encrypted = secrets.sealVcsBase64(json.writeValueAsString(journal));
            int count = jdbc.sql("""
                    UPDATE cloud_agent_connection SET journal_encrypted=?
                    WHERE provider='qoder_cloud' AND workspace_id=? AND revision=? AND busy_until=? AND busy_until>now()
                    """).params(encrypted, lease.workspace(), lease.revision(), lease.until()).update();
            if (count != 1) throw new CheckpointFailure();
        } catch (Exception error) {
            // A retry must reload the durable phase before making another provider request.
            throw new CheckpointFailure();
        }
    }

    void status(Target target, String status, String message) {
        jdbc.sql("""
                UPDATE cloud_agent_connection SET status=?, last_error=?
                WHERE provider='qoder_cloud' AND workspace_id=? AND revision=? AND enabled
                """).params(status, message, target.workspace(), target.revision()).update();
    }

    void ready(Lease lease, UUID runtime) {
        tx.executeWithoutResult(transaction -> {
            int count = jdbc.sql("""
                    UPDATE agent_runtime r SET visibility='public', owner_id=c.owner_id
                    FROM cloud_agent_connection c WHERE c.workspace_id=? AND c.revision=? AND c.busy_until=?
                      AND c.provider='qoder_cloud' AND (%s) AND r.workspace_id=c.workspace_id
                      AND r.id=? AND r.provider=c.provider AND r.daemon_id='qoder-managed-' || c.workspace_id::text
                    """.formatted(ACTIVE)).params(lease.workspace(), lease.revision(), lease.until(), runtime).update();
            if (count != 1) throw new IllegalStateException("Managed runtime registration changed");
            status(new Target(lease.workspace(), lease.revision()), "online", "");
        });
    }

    QoderStoredSettings settings(String encrypted) {
        try {
            return json.readValue(secrets.openVcsBase64(encrypted), QoderStoredSettings.class).withDefaults();
        } catch (Exception e) {
            throw new DaemonApiException(500, "cannot read Qoder Cloud Agents configuration");
        }
    }

    void revokeToken(UUID workspace) {
        var revoked = jdbc.sql("""
                DELETE FROM daemon_token d USING cloud_agent_connection c
                WHERE c.provider='qoder_cloud' AND c.workspace_id=? AND d.id=c.token_id
                RETURNING d.token_hash
                """).param(workspace).query(String.class).list();
        if (revoked.isEmpty()) return;
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() {
                cache.invalidateDaemonTokenHashes(revoked);
            }
        });
    }

    record Lease(UUID workspace, long revision, Timestamp until) {}

    // Commit the short lease before any HTTP call. A stale release cannot remove a newer lease.
    Lease acquire(UUID workspace, long revision, boolean active) {
        return tx.execute(status -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 19))")
                    .param(workspace.toString()).query((rs, i) -> true).single();
            return jdbc.sql("""
                    UPDATE cloud_agent_connection c SET busy_until=now()+interval '45 seconds'
                    WHERE c.provider='qoder_cloud' AND c.workspace_id=? AND c.revision=?
                      AND (c.busy_until IS NULL OR c.busy_until < now()) AND (%s) = ?
                    RETURNING busy_until
                    """.formatted(ACTIVE)).params(workspace, revision, active)
                    .query((rs, i) -> new Lease(workspace, revision, rs.getTimestamp(1))).optional().orElse(null);
        });
    }

    void release(Lease lease) {
        jdbc.sql("""
                UPDATE cloud_agent_connection SET busy_until=NULL
                WHERE provider='qoder_cloud' AND workspace_id=? AND revision=? AND busy_until=?
                """).params(lease.workspace(), lease.revision(), lease.until()).update();
    }

    /** Report pending until both local termination and remote cancellation are durable. */
    public boolean cleanup(UUID workspace) {
        try {
            var revision = jdbc.sql("""
                    SELECT revision FROM cloud_agent_connection
                    WHERE provider='qoder_cloud' AND workspace_id=? AND journal_encrypted<>''
                    """).param(workspace).query(Long.class).optional();
            if (revision.isEmpty()) return true;
            Lease lease = acquire(workspace, revision.get(), false);
            if (lease == null) return false;
            try {
                return retire(lease);
            } finally {
                release(lease);
            }
        } catch (Exception error) {
            LOG.warn("Managed execution cleanup pending for workspace {} ({})",
                    workspace, error.getClass().getSimpleName());
            return false;
        }
    }

    private boolean retire(Lease lease) throws Exception {
        record Stored(String config, String journal) {}
        Stored stored = jdbc.sql("""
                SELECT config_encrypted, journal_encrypted FROM cloud_agent_connection
                WHERE provider='qoder_cloud' AND workspace_id=? AND revision=? AND busy_until=?
                """).params(lease.workspace(), lease.revision(), lease.until())
                .query((rs, i) -> new Stored(rs.getString(1), rs.getString(2))).single();
        if (stored.journal().isEmpty()) return true;
        JsonNode state = json.readTree(secrets.openVcsBase64(stored.journal()));
        if (!state.isObject() || state.hasNonNull("runs") && !state.path("runs").isArray()
                || state.hasNonNull("cleanup") && !state.path("cleanup").isArray()) return false;
        Set<String> sessions = new LinkedHashSet<>();
        for (var session : state.path("cleanup")) {
            if (!session.isTextual() || session.asText().isBlank()) return false;
            sessions.add(session.asText());
        }
        List<JsonNode> runs = new ArrayList<>();
        state.path("runs").forEach(runs::add);
        if (state.hasNonNull("run")) runs.add(state.get("run"));
        for (var run : runs) {
            String session = run.path("session_id").asText("");
            if (!session.isEmpty()) sessions.add(session);
            UUID task = UUID.fromString(run.path("task_id").asText());
            tasks.failRetiredQoderTask(lease.workspace(), task, session);
        }
        if (!sessions.isEmpty()) {
            QoderApi provider = remote(settings(stored.config()));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            for (String session : sessions) {
                if (!provider.cancelSession(session, deadline)) return false;
            }
        }
        return jdbc.sql("""
                UPDATE cloud_agent_connection SET journal_encrypted=''
                WHERE provider='qoder_cloud' AND workspace_id=? AND revision=? AND busy_until=? AND journal_encrypted=?
                """).params(lease.workspace(), lease.revision(), lease.until(), stored.journal()).update() == 1;
    }
}
