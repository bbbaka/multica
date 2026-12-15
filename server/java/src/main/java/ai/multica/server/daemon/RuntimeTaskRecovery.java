package ai.multica.server.daemon;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.RuntimeOverlaySealer;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
final class RuntimeTaskRecovery {
    private static final Logger LOG = LoggerFactory.getLogger(RuntimeTaskRecovery.class);
    private static final SqlcQueries AGENT = SqlcQueries.load("agent.sql");
    private static final SqlcQueries RUNTIME = SqlcQueries.load("runtime.sql");
    private static final SqlcQueries SUPPLEMENT = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries CHAT_SUPPLEMENT = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries CLEANUP = SqlcQueries.load("task_cleanup.sql");
    private static final SqlcQueries BLOCKER = SqlcQueries.load("issue_blocker.sql");
    private static final SqlcQueries ISSUE = SqlcQueries.load("issue.sql");
    private static final SqlcQueries CHANNEL = SqlcQueries.load("channel.sql");
    private static final SqlcQueries SOURCE = SqlcQueries.load("source_context.sql");
    private static final SqlcQueries TOKEN = SqlcQueries.load("task_token.sql");
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final TaskQueueService queue;
    private final RuntimeChatRecovery chats;
    private final DelegatedFailureRecovery delegated;
    private final RuntimeRecoveryEvents events;
    private final ApplicationEventPublisher publisher;
    private final RuntimeOverlaySealer overlays;
    private final ObjectMapper json;

    RuntimeTaskRecovery(JdbcClient jdbc, PlatformTransactionManager manager, TaskQueueService queue,
            RuntimeChatRecovery chats, DelegatedFailureRecovery delegated, RuntimeRecoveryEvents events,
            ApplicationEventPublisher publisher, RuntimeOverlaySealer overlays, ObjectMapper json) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.queue = queue;
        this.chats = chats;
        this.delegated = delegated;
        this.events = events;
        this.publisher = publisher;
        this.overlays = overlays;
        this.json = json;
    }

    void failOffline(double grace) {
        terminate(jdbc.sql(RUNTIME.statement("FailTasksForOfflineRuntimes"))
                .param("reconnect_grace_secs", grace).param("max_per_tick", 500));
    }

    void expireReconnectRetries(double grace) {
        terminate(jdbc.sql(AGENT.statement("FailExpiredRuntimeReconnectRetries"))
                .param("reconnect_grace_secs", grace).param("max_per_tick", 500));
    }

    void failUndelivered(double grace) {
        terminate(jdbc.sql(AGENT.statement("FailUndeliveredDispatchedTasks"))
                .param("delivery_window_secs", 600.0).param("dispatch_timeout_secs", 300.0)
                .param("runtime_reconnect_grace_secs", grace));
    }

    void failStale(double grace) {
        terminate(jdbc.sql(AGENT.statement("FailStaleTasks"))
                .param("dispatch_timeout_secs", 300.0).param("running_timeout_secs", 9000.0)
                .param("runtime_reconnect_grace_secs", grace));
    }

    void expireQueued(double grace) {
        terminate(jdbc.sql(AGENT.statement("ExpireStaleQueuedTasks"))
                .param("reconnect_grace_secs", grace).param("max_per_tick", 500));
    }

    Map<String, Object> recoverOrphans(UUID runtimeId) {
        return terminate(jdbc.sql(AGENT.statement("RecoverOrphanedTasksForRuntime", "runtime"))
                .param("runtime", runtimeId));
    }

    private Map<String, Object> terminate(JdbcClient.StatementSpec statement) {
        List<TaskRecord> queued = new ArrayList<>();
        List<TaskRecord> failed = tx.execute(status -> {
            var rows = new ArrayList<>(statement.query((rs, i) -> TaskRecord.fromResultSet(rs)).list());
            if (rows.isEmpty()) return rows;
            // A Muse process can outlive its daemon. A start receipt disables automatic retry.
            Object[] started = rows.stream().filter(t -> t.startedAt() != null).map(TaskRecord::id).toArray();
            if (started.length > 0) {
                var changed = new HashMap<UUID, TaskRecord>();
                jdbc.sql(CLEANUP.statement("MarkMuseAppRecoveryCleanupUnconfirmed"))
                        .param("task_ids", new SqlArrayValue("uuid", started))
                        .query((rs, i) -> TaskRecord.fromResultSet(rs)).list().forEach(t -> changed.put(t.id(), t));
                rows.replaceAll(t -> changed.getOrDefault(t.id(), t));
            }
            jdbc.sql(SUPPLEMENT.statement("SettleTerminalTaskSupplements"))
                    .param("task_ids", new SqlArrayValue("uuid", rows.stream().map(TaskRecord::id).toArray())).update();
            for (TaskRecord t : rows) {
                if (t.chatSessionId() != null) {
                    if (eligible(t, context(t))) {
                        retainChatForRetry(t);
                    }
                    queued.addAll(chats.requeueSupplements(t));
                }
                if (!t.deliveredCommentIds().isEmpty()) {
                    jdbc.sql(AGENT.statement("SettleDelegatedFailureRecoveriesForTask")).param("task_id", t.id()).update();
                }
                jdbc.sql(TOKEN.statement("DeleteTaskTokensByTask", "id")).param("id", t.id()).update();
            }
            return rows;
        });
        queued.forEach(events::queued);
        Set<UUID> agents = new HashSet<>();
        Set<UUID> processed = new HashSet<>();
        int retried = 0;
        for (TaskRecord task : failed) {
            agents.add(task.agentId());
            TaskRecord child = retry(task);
            if (child != null) {
                retried++;
                events.queued(child);
            } else {
                RuntimeWorkers.stage("delegated failure", () -> recoverDelegation(task));
                RuntimeWorkers.stage("failure comment", () -> delegated.reportFailure(task));
            }
            if (task.issueId() != null && processed.add(task.issueId()) && child == null) {
                RuntimeWorkers.stage("issue reset", () -> resetIssue(task));
            }
            events.failed(task, child != null);
        }
        for (UUID agent : agents) queue.reconcileAgentStatus(agent);
        return Map.of("orphaned", failed.size(), "retried", retried);
    }

    void recoverDelegation(TaskRecord task) {
        if (!"cleanup_unconfirmed".equals(task.failureReason()) && !"cleanup_blocked".equals(task.failureReason())
                && task.delegatedFromTaskId() != null) {
            delegated.recover(task.id());
        }
    }

    void publishQueued(TaskRecord task) {
        events.queued(task);
    }

    void retainChatForRetry(TaskRecord task) {
        jdbc.sql(CHAT_SUPPLEMENT.statement("RetainChatTaskSupplementsForRetry", "id"))
                .param("id", task.id()).update();
    }

    private JsonNode context(TaskRecord task) {
        try {
            return json.readTree(task.contextJson() == null ? "{}" : task.contextJson());
        } catch (JsonProcessingException ignored) {
            return json.createObjectNode();
        }
    }

    private static final Set<String> RETRYABLE = Set.of("runtime_offline", "runtime_recovery", "timeout",
            "codex_semantic_inactivity", "agent_error.provider_network", "provider_network", "skill_bundle_unavailable");

    private static int attemptCeiling(TaskRecord task) {
        if (task.maxAttempts() > 1 && ("provider_network".equals(task.failureReason())
                || "agent_error.provider_network".equals(task.failureReason()))) return Math.max(3, task.maxAttempts());
        return task.maxAttempts();
    }

    private static boolean eligible(TaskRecord task, JsonNode context) {
        if (task.failureReason() == null || !RETRYABLE.contains(task.failureReason())) return false;
        if (task.attempt() >= attemptCeiling(task) || task.autopilotRunId() != null
                || "triage".equals(context.path("type").asText())) return false;
        return task.issueId() != null || task.chatSessionId() != null || task.docId() != null
                || ("quick_create".equals(context.path("type").asText()) && !context.path("source_context_id").asText("").isEmpty());
    }

    private TaskRecord retry(TaskRecord task) {
        if (!eligible(task, context(task))) return null;
        try {
            return tx.execute(status -> retryInTransaction(task));
        } catch (RuntimeException error) {
            LOG.warn("Automatic retry failed for {} ({})", task.id(), error.getClass().getSimpleName());
            return null;
        }
    }

    TaskRecord retryInTransaction(TaskRecord task) {
        JsonNode ctx = context(task);
        if (!eligible(task, ctx)) return null;
        record Owner(UUID workspace, UUID user) {}
        Owner agent = jdbc.sql("SELECT workspace_id,owner_id FROM agent WHERE id=?").param(task.agentId())
                .query((rs, i) -> new Owner(rs.getObject("workspace_id", UUID.class), rs.getObject("owner_id", UUID.class)))
                .optional().orElse(null);
        if (agent == null) return null;
        var overlay = overlays.buildAndSeal(agent.workspace(), task.originatorUserId(), task.agentId(), agent.user(), List.of());
        if (task.issueId() != null) {
            if (jdbc.sql(BLOCKER.statement("GetIssueRunAdmission")).param("issue_id", task.issueId())
                    .query((rs, i) -> rs.getString("triage_state") != null || rs.getBoolean("blocked"))
                    .optional().orElse(false)) return null;
            boolean pending = jdbc.sql(AGENT.statement("HasPendingTaskForIssueAndAgentInThread", "issue", "agent"))
                    .param("issue", task.issueId()).param("agent", task.agentId())
                    .param("thread_comment_id", task.triggerCommentId(), Types.OTHER)
                    .param("head_sha", null, Types.VARCHAR).query(Boolean.class).single();
            if (pending) return null;
        }
        if (jdbc.sql(AGENT.statement("LockAgentForTaskEnqueue", "id")).param("id", task.agentId())
                .query(UUID.class).optional().isEmpty()) return null;
        int delay = switch (task.failureReason()) {
            case "runtime_offline" -> 1;
            case "provider_network", "agent_error.provider_network" -> task.attempt() >= 2 ? 5 : 0;
            default -> 0;
        };
        OffsetDateTime fire = delay == 0 ? null : OffsetDateTime.now(ZoneOffset.UTC).plusSeconds(delay);
        TaskRecord next = jdbc.sql(AGENT.statement("CreateRetryTask", "parent"))
                .param("parent", task.id()).param("new_task_id", UuidV7.next())
                .param("fire_at", fire, Types.TIMESTAMP_WITH_TIMEZONE).param("max_attempts", attemptCeiling(task))
                .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                .query((rs, i) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
        if (next == null) return null;
        if ("quick_create".equals(ctx.path("type").asText()) && ctx.hasNonNull("source_context_id")) {
            boolean moved = jdbc.sql(SOURCE.statement("TransferPendingIssueSourceContextTask"))
                    .param("workspace_id", UUID.fromString(ctx.path("workspace_id").asText()))
                    .param("id", UUID.fromString(ctx.path("source_context_id").asText()))
                    .param("new_task_id", next.id()).param("old_task_id", task.id())
                    .query((rs, i) -> true).optional().orElse(false);
            if (!moved) {
                if (jdbc.sql(AGENT.statement("DeleteUnstartedQuickCreateRetryTask"))
                        .param("task_id", next.id()).update() != 1) {
                    throw new IllegalStateException("Could not discard a retry without source context");
                }
                return null;
            }
        }
        jdbc.sql(CHANNEL.statement("CopyChannelTaskDelivery"))
                .param("child_task_id", next.id()).param("parent_task_id", task.id()).update();
        return next;
    }

    private void resetIssue(TaskRecord task) {
        tx.executeWithoutResult(status -> {
            UUID workspace = jdbc.sql("SELECT workspace_id FROM issue WHERE id = ? AND status = 'in_progress' FOR NO KEY UPDATE")
                    .param(task.issueId()).query(UUID.class).optional().orElse(null);
            if (workspace == null || jdbc.sql(AGENT.statement("HasActiveTaskForIssue", "issue"))
                    .param("issue", task.issueId()).query(Boolean.class).single()) return;
            var issue = jdbc.sql(ISSUE.statement("UpdateIssueStatus", "issue", "status", "workspace"))
                    .param("issue", task.issueId()).param("status", "todo").param("workspace", workspace)
                    .param("source_task_id", task.id()).query((rs, i) -> Map.of("id", task.issueId().toString(),
                            "workspace_id", workspace.toString(), "status", "todo", "revision", rs.getLong("revision"),
                            "title", rs.getString("title"))).single();
            WorkspaceEvent.publish(publisher, new WorkspaceEvent("issue:updated", workspace, "system", null,
                    Map.of("issue", issue, "previous_status", "in_progress"), null));
        });
    }
}
