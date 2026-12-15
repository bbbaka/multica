package ai.multica.server.daemon;

import ai.multica.server.daemon.QoderConnections.Lease;
import ai.multica.server.daemon.QoderConnections.Target;
import ai.multica.server.daemon.QoderJournal.Run;
import ai.multica.server.daemon.RuntimeManagementService.QoderStoredSettings;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** One workspace bridge. Registration and every execution step are fenced by the saved connection revision. */
final class QoderSession {
    static final class Rejected extends RuntimeException {
        Rejected(String message) { super(message); }
    }

    private final QoderConnections store;
    private final Target target;
    private Lease lease;
    final QoderStoredSettings settings;
    final QoderJournal state;
    final QoderApi local;
    final QoderApi remote;
    final UUID workspace;

    QoderSession(QoderConnections store, Target target, String serverUrl) {
        this.store = store;
        this.target = target;
        this.workspace = target.workspace();
        var snapshot = store.load(target);
        settings = snapshot.settings();
        state = snapshot.journal();
        local = store.local(serverUrl, workspace, settings.multica_token());
        remote = store.remote(settings);
        if (settings.environment_id().isBlank() || settings.max_concurrency() < 1
                || settings.max_concurrency() > RuntimeManagementService.QODER_MAX_CONCURRENCY_LIMIT
                || settings.run_timeout_minutes() < 1) {
            throw new IllegalArgumentException("Invalid execution configuration");
        }
    }

    void register() {
        guarded(() -> {
            if (state.runs.isEmpty()) {
                var environment = remote.get("/environments/" + QoderApi.segment(settings.environment_id()));
                if (!settings.environment_id().equals(environment.path("id").asText())) {
                    throw new IllegalStateException("Unexpected environment identity");
                }
            }
            String name = settings.name().isEmpty() ? "Qoder Cloud Agents" : settings.name();
            var result = local.post("/api/daemon/register", Map.of(
                    "workspace_id", workspace, "daemon_id", "qoder-managed-" + workspace, "device_name", name,
                    "runtimes", List.of(Map.of("name", name, "type", "qoder_cloud", "status", "online",
                            "runtime_mode", "cloud"))));
            var runtimes = result.path("runtimes");
            String id = runtimes.path(0).path("id").asText();
            if (runtimes.size() != 1 || id.isEmpty() || !"qoder_cloud".equals(runtimes.path(0).path("provider").asText())) {
                throw new IllegalStateException("Invalid runtime registration response");
            }
            if (!state.runs.isEmpty() && !state.runtimeId.isEmpty() && !state.runtimeId.equals(id)) {
                throw new IllegalStateException("Active journal belongs to a deleted runtime");
            }
            state.runtimeId = id;
            persist();
            store.ready(lease, UUID.fromString(id));
        });
    }

    void poll(Runnable step) {
        try {
            local.post("/api/daemon/heartbeat", Map.of("runtime_id", state.runtimeId));
        } catch (QoderApi.Failure error) {
            if (Set.of(401, 403, 404).contains(error.status)) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                for (Run r : state.runs) {
                    if (!r.sessionId.isEmpty() && !"final".equals(r.phase)
                            && !remote.cancelSession(r.sessionId, deadline)) {
                        throw new QoderApi.Failure(0, "cancellation_pending");
                    }
                }
                throw new IllegalStateException("Managed runtime access lost");
            }
            throw error;
        }
        guarded(() -> {
            cleanup();
            step.run();
        });
    }

    private void guarded(Runnable action) {
        lease = store.acquire(workspace, target.revision(), true);
        if (lease == null) throw new IllegalStateException("Managed execution lease unavailable");
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            local.deadline(until);
            remote.deadline(until);
            action.run();
        } finally {
            local.deadline(0);
            remote.deadline(0);
            store.release(lease);
            lease = null;
        }
    }

    void persist() {
        if (lease == null) throw new IllegalStateException("No active execution lease");
        store.persist(lease, state);
    }

    void remove(Run run) {
        state.runs.remove(run);
        persist();
    }

    void queueCleanup(String session) {
        if (session.isEmpty()) return;
        if (!state.cleanup.contains(session)) state.cleanup.add(session);
        persist();
        cleanup();
    }

    private void cleanup() {
        if (state.cleanup.isEmpty()) return;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try {
            if (remote.cancelSession(state.cleanup.getFirst(), deadline)) {
                state.cleanup.removeFirst();
                persist();
            }
        } catch (QoderApi.Failure pending) {
            // Retain the session ID for the next poll even if the task has already been removed.
        }
    }
}
