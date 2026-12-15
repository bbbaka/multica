package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Types;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Only a Qoder run that moved its issue into progress can move it into review. */
@Component
public final class QoderIssueLifecycle {
    private static final SqlcQueries QODER = SqlcQueries.load("qoder_issue_lifecycle.sql");
    private static final String UPDATE = SqlcQueries.load("issue.sql")
            .statement("UpdateIssueStatus", "issue", "status", "workspace");
    private static final String ACTIVITY = SqlcQueries.load("activity.sql")
            .statement("CreateActivity", "workspace", "issue", "actor_type", "actor_id", "action", "details");
    private final JdbcClient jdbc;
    private final IssueDomainProjection projection;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;

    QoderIssueLifecycle(JdbcClient jdbc, IssueDomainProjection projection, ObjectMapper json,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.projection = projection;
        this.json = json;
        this.events = events;
    }

    // The transition already holds the task lock. The shared query checks runtime, assignment and newer tasks.
    public void transition(TaskRecord task, boolean completing) {
        if (task.issueId() == null || task.runtimeId() == null) return;
        var issue = jdbc.sql(QODER.statement("LockQoderTaskIssue")).param("task_id", task.id())
                .query(projection::readIssueRow).optional().orElse(null);
        if (issue == null) return;
        if (completing) {
            long revision = ownedRevision(task);
            if (revision == 0 || revision != issue.revision() || !"in_progress".equals(issue.status())) return;
        } else {
            mark(task.id(), 0);
            if (issue.triageState() != null || !Set.of("todo", "backlog").contains(issue.status())) return;
        }

        String target = completing ? "in_review" : "in_progress";
        UUID workspace = issue.workspaceId();
        var updated = jdbc.sql(UPDATE).param("issue", issue.id()).param("workspace", workspace)
                .param("status", target).param("source_task_id", task.id()).query(projection::readIssueRow).single();
        if (!completing) mark(task.id(), updated.revision());

        Map<String, Object> details = Map.of("from", issue.status(), "to", target, "source", "qoder_cloud",
                "task_id", task.id().toString());
        UUID id = UuidV7.next();
        String created = jdbc.sql(ACTIVITY).param("id", id).param("workspace", workspace).param("issue", issue.id())
                .param("actor_type", "agent").param("actor_id", task.agentId()).param("action", "status_changed")
                .param("details", json.valueToTree(details).toString(), Types.OTHER)
                .query((rs, index) -> rs.getTimestamp("created_at").toInstant().toString()).single();
        WorkspaceEvent.publish(events, new WorkspaceEvent(workspace, "issue:updated", "system", null,
                Map.of("issue", projection.projectIssueUnfiltered(workspace, updated),
                        "status_changed", true, "prev_status", issue.status())));
        WorkspaceEvent.publish(events, new WorkspaceEvent(workspace, "activity:created", "agent", task.agentId(),
                Map.of("issue_id", issue.id().toString(), "entry", Map.of("id", id.toString(), "type", "activity",
                        "actor_type", "agent", "actor_id", task.agentId().toString(), "action", "status_changed",
                        "details", details, "created_at", created))));
    }

    private void mark(UUID task, long revision) {
        jdbc.sql(QODER.statement("SetQoderIssueRevision")).param("task_id", task).param("revision", revision).update();
    }

    private long ownedRevision(TaskRecord task) {
        if (task.contextJson() == null) return 0;
        try {
            var value = json.readTree(task.contextJson()).path("qoder_issue_revision");
            return value.isIntegralNumber() && value.canConvertToLong() ? value.longValue() : 0;
        } catch (JsonProcessingException ignored) {
            return 0;
        }
    }
}
