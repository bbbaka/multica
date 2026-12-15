package ai.multica.server.plugins;

import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Deliver committed workspace events only when Java owns the domain listeners. */
@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_DOMAIN_LISTENERS", havingValue = "true")
class PluginEventDispatcher {
    private static final Logger LOG = LoggerFactory.getLogger(PluginEventDispatcher.class);
    private static final SqlcQueries SQL = SqlcQueries.load("plugin.sql");
    private static final String INSTALLATIONS = SQL.statement("ListWorkspacePluginInstallations", "workspace_id");
    private static final String SWEEP = SQL.statement("DeleteExpiredPluginInvocations", "cutoff");
    private final ThreadPoolExecutor queue = new ThreadPoolExecutor(4, 4, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(512), Thread.ofVirtual().name("plugin-event-", 0).factory());
    private final ScheduledThreadPoolExecutor timer =
            new ScheduledThreadPoolExecutor(1, Thread.ofVirtual().name("plugin-event-timer").factory());
    private final Environment env;
    private final JdbcClient jdbc;
    private final PluginActionService actions;
    private final ObjectMapper json;

    PluginEventDispatcher(Environment env, JdbcClient jdbc, PluginActionService actions, ObjectMapper json) {
        this.env = env;
        this.jdbc = jdbc;
        this.actions = actions;
        this.json = json;
    }

    @PostConstruct
    void start() {
        timer.setRemoveOnCancelPolicy(true);
        timer.scheduleWithFixedDelay(() -> {
            try {
                if (ProblemResponses.pluginsV1Enabled(env)) {
                    jdbc.sql(SWEEP).param("cutoff", Timestamp.from(Instant.now().minus(Duration.ofDays(7)))).update();
                }
            } catch (RuntimeException e) {
                LOG.warn("Plugin invocation cleanup failed ({})", e.getClass().getSimpleName());
            }
        }, 1, 1, TimeUnit.HOURS);
    }

    @PreDestroy
    void stop() {
        queue.shutdownNow();
        timer.shutdownNow();
    }

    @EventListener
    public void onWorkspaceEvent(WorkspaceEvent event) {
        if (event.workspaceId() == null || event.memberPrivateUserId() != null || event.type() == null) {
            return;
        }
        for (var type : eventTypes(event)) {
            try {
                queue.execute(() -> {
                    var timeout = timer.schedule(Thread.currentThread()::interrupt, 2, TimeUnit.MINUTES);
                    try {
                        dispatch(type, event);
                    } catch (RuntimeException e) {
                        LOG.warn("Plugin event {} failed ({})", type, e.getClass().getSimpleName());
                    } finally {
                        timeout.cancel(false);
                    }
                });
            } catch (RejectedExecutionException e) {
                LOG.warn("Plugin event queue unavailable, dropping {}", type);
            }
        }
    }

    static List<String> eventTypes(WorkspaceEvent event) {
        return switch (event.type()) {
            case "issue:created" -> List.of("issue.created");
            case "issue:updated" -> event.payload() != null && Boolean.TRUE.equals(event.payload().get("status_changed"))
                    ? List.of("issue.updated", "issue.status_changed") : List.of("issue.updated");
            case "comment:created" -> List.of("comment.created");
            case "task:running" -> List.of("task.started");
            case "task:completed" -> List.of("task.completed");
            case "task:failed" -> List.of("task.failed");
            default -> List.of();
        };
    }

    void dispatch(String type, WorkspaceEvent event) {
        if (!ProblemResponses.pluginsV1Enabled(env)) {
            return;
        }
        JsonNode payload = json.valueToTree(event.payload());
        UUID issue = issueId(payload);
        var installations = jdbc.sql(INSTALLATIONS).param("workspace_id", event.workspaceId())
                .query(PluginManagementService::readInstallationRow).list();
        for (var installation : installations) {
            if (!installation.enabled()) {
                continue;
            }
            PluginContract.Manifest manifest;
            try {
                manifest = PluginContract.parseStoredManifest(installation.manifestJson());
            } catch (PluginException ignored) {
                continue;
            }
            var hooks = manifest.contributes().hooks();
            if (hooks == null) {
                continue;
            }
            for (var hook : hooks) {
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
                if (hook.triggers().contains(PluginContract.TRIGGER_EVENT) && hook.events() != null
                        && hook.events().contains(type) && !actions.circuitOpen(installation.id(), hook.key())) {
                    deliver(installation, hook, type, issue, payload);
                }
            }
        }
    }

    private static UUID issueId(JsonNode payload) {
        for (String path : List.of("/issue/id", "/comment/issue_id", "/issue_id")) {
            var id = ReadContext.parseId(payload.at(path).asText(null));
            if (id != null) {
                return id;
            }
        }
        return null;
    }

    private void deliver(PluginManagementService.PluginInstallationRow installation, PluginContract.Hook hook,
                         String type, UUID issue, JsonNode payload) {
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                actions.invokeBackgroundHook(installation, hook,
                        new PluginActionService.Delivery(attempt, null, null, type), issue, payload);
                return;
            } catch (PluginException e) {
                if (e.kind() == PluginErrorKind.FORBIDDEN || e.kind() == PluginErrorKind.QUOTA
                        || e.kind() == PluginErrorKind.INCOMPATIBLE || attempt == 3) {
                    return;
                }
                try {
                    Thread.sleep(Duration.ofSeconds(2L * attempt));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }
}
