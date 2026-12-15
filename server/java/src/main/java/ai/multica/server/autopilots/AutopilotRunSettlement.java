package ai.multica.server.autopilots;

import ai.multica.server.autopilots.AutopilotModels.AutopilotRunRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Resolves run-only tasks and the original task/retry chain of issue-backed runs. */
@Component
final class AutopilotRunSettlement {
    private static final Logger LOG = LoggerFactory.getLogger(AutopilotRunSettlement.class);
    private static final String LINK = SqlcQueries.load("autopilot.sql")
            .statement("SetAutopilotRunDispatchTask", "id", "task_id");
    private static final Set<String> TERMINAL = Set.of("completed", "failed", "cancelled");
    private final JdbcClient jdbc;
    private final AutopilotDispatchService dispatch;
    private final ObjectMapper json;
    private final TransactionTemplate newTx;
    private final boolean enabled;

    AutopilotRunSettlement(JdbcClient jdbc, AutopilotDispatchService dispatch,
            ObjectMapper json, PlatformTransactionManager manager, Environment env) {
        this.jdbc = jdbc;
        this.dispatch = dispatch;
        this.json = json;
        this.newTx = new TransactionTemplate(manager);
        newTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.enabled = env.getProperty("MULTICA_JAVA_DOMAIN_LISTENERS", Boolean.class, false);
    }

    @EventListener
    public void onEvent(WorkspaceEvent event) {
        if (!enabled || event.workspaceId() == null || event.payload() == null) return;
        if (!Set.of("task:completed", "task:failed", "task:cancelled", "issue:updated").contains(event.type())) return;
        try {
            // A delivery can originate inside an afterCommit callback. Use an independent transaction.
            newTx.executeWithoutResult(tx -> settle(event));
        } catch (RuntimeException e) {
            LOG.warn("Unable to settle an autopilot run after {} ({})", event.type(), e.getClass().getSimpleName());
        }
    }

    void settle(WorkspaceEvent event) {
        UUID workspace = event.workspaceId();
        if ("issue:updated".equals(event.type())) {
            if (!Boolean.TRUE.equals(event.payload().get("status_changed"))) return;
            var issue = json.valueToTree(event.payload().get("issue"));
            UUID id = ReadContext.parseId(issue.path("id").asText());
            if (id != null) settleIssue(workspace, id, null);
            return;
        }
        UUID id = ReadContext.parseId(String.valueOf(event.payload().get("task_id")));
        if (id == null) return;
        var task = jdbc.sql("""
                SELECT t.* FROM agent_task_queue t JOIN agent a ON a.id=t.agent_id
                WHERE t.id=? AND a.workspace_id=? AND (t.autopilot_run_id IS NOT NULL OR t.issue_id IS NOT NULL)
                """).params(id, workspace).query((rs, i) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
        if (task == null || !TERMINAL.contains(task.status())) return;
        if (task.autopilotRunId() != null) {
            var run = lock(workspace, task.autopilotRunId(), null);
            if (run != null) dispatch.syncRunFromTask(workspace, task);
        } else if (!"task:cancelled".equals(event.type()) && !"cancelled".equals(task.status())) {
            settleIssue(workspace, task.issueId(), task);
        }
    }

    private AutopilotRunRow lock(UUID workspace, UUID id, UUID issue) {
        // Serialize competing issue updates, task completions and retries before publishing a terminal event.
        String filter = id == null ? "r.issue_id=?" : "r.id=?";
        return jdbc.sql("""
                SELECT r.* FROM autopilot_run r JOIN autopilot a ON a.id=r.autopilot_id
                WHERE a.workspace_id=? AND r.status IN ('issue_created','running','pending') AND
                """ + filter + " LIMIT 1 FOR UPDATE OF r")
                .params(workspace, id == null ? issue : id)
                .query((rs, i) -> AutopilotRunRow.fromResultSet(rs)).optional().orElse(null);
    }

    private record Issue(String status, String effective, String assignee, String creatorType, UUID creator) {}

    private void settleIssue(UUID workspace, UUID id, TaskRecord reported) {
        var run = lock(workspace, null, id);
        if (run == null || "pending".equals(run.status())) return;
        var issue = jdbc.sql("""
                SELECT status, issue_effective_status(workspace_id,status), assignee_type, creator_type, creator_id
                FROM issue WHERE workspace_id=? AND id=? AND origin_type='autopilot'
                """).params(workspace, id)
                .query((rs, i) -> new Issue(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        rs.getObject(5, UUID.class))).optional().orElse(null);
        if (issue == null) return;
        if (reported == null) {
            if ("cancelled".equals(issue.effective())) {
                dispatch.settleLinkedRun(workspace, run.id(), "issue " + issue.status());
                return;
            }
            if (!Set.of("in_review", "done").contains(issue.effective())) return;
        }
        List<TaskRecord> chain = chain(workspace, run, issue);
        boolean active = chain.stream().anyMatch(task -> !TERMINAL.contains(task.status()));
        if (reported != null) {
            if (chain.stream().noneMatch(task -> reported.id().equals(task.id()))) return;
            if ("failed".equals(reported.status()) && active) return;
        } else {
            if (active) return;
            if (chain.isEmpty() && ("agent".equals(issue.assignee()) || "squad".equals(issue.assignee()))) return;
        }
        TaskRecord last = reported == null && !chain.isEmpty() ? chain.getLast() : reported;
        String failure = last != null && "failed".equals(last.status()) ? AutopilotDispatchService.failure(last) : null;
        dispatch.settleLinkedRun(workspace, run.id(), failure);
    }

    private List<TaskRecord> chain(UUID workspace, AutopilotRunRow run, Issue issue) {
        var tasks = jdbc.sql("""
                SELECT t.* FROM agent_task_queue t JOIN agent a ON a.id=t.agent_id
                WHERE t.issue_id=? AND a.workspace_id=? ORDER BY t.created_at, t.id
                """).params(run.issueId(), workspace).query((rs, i) -> TaskRecord.fromResultSet(rs)).list();
        UUID root = run.taskId();
        if (root == null && "agent".equals(issue.creatorType())) {
            for (var task : tasks) {
                if (task.retryOfTaskId() == null && task.agentId().equals(issue.creator())) {
                    root = task.id();
                    jdbc.sql(LINK).param("id", run.id()).param("task_id", root).update();
                    break;
                }
            }
        }
        if (root == null) return List.of();
        var seen = new HashSet<UUID>();
        var chain = new ArrayList<TaskRecord>();
        for (var task : tasks) {
            if (root.equals(task.id()) || seen.contains(task.retryOfTaskId())) {
                chain.add(task);
                seen.add(task.id());
            }
        }
        return chain;
    }
}
