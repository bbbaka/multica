package ai.multica.server.reads;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.ProjectMutationAccess.Failure;
import ai.multica.server.reads.ProjectReads.Project;
import ai.multica.server.reads.ProjectReads.Row;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class ProjectMutationEffects {
    private static final Logger LOG = LoggerFactory.getLogger(ProjectMutationEffects.class);
    private static final SqlcQueries SQL = SqlcQueries.load("project.sql");
    private static final String ARCHIVE = SQL.statement("ArchiveProject", "id", "workspace_id");
    private static final String RESTORE = SQL.statement("RestoreProject", "id", "workspace_id");
    private static final String PAUSE = SqlcQueries.load("autopilot.sql").statement("PauseAutopilotsByArchivedProject");
    private static final String INBOX = InboxReads.INBOX.statement("CreateInboxItem", "workspace_id", "recipient_type",
            "recipient_id", "type", "severity", "issue_id", "title", "body", "actor_type", "actor_id", "details");
    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;
    private final ObjectMapper json;
    private final TransactionTemplate transactions;

    ProjectMutationEffects(JdbcClient jdbc, ApplicationEventPublisher events, ObjectMapper json, PlatformTransactionManager manager) {
        this.jdbc = jdbc;
        this.events = events;
        this.json = json;
        this.transactions = new TransactionTemplate(manager);
        this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    record Autopilot(UUID id, UUID workspaceId, String title, String description, UUID projectId, String assigneeType,
                     UUID assigneeId, String status, String pauseReason, String executionMode, String issueTitleTemplate,
                     String createdByType, UUID createdById, String lastRunAt, String createdAt, String updatedAt,
                     List<?> subscribers) {}
    record State(Row project, List<Autopilot> paused) {}
    record Archived(@JsonUnwrapped Project project, List<UUID> pausedAutopilotIds) {}

    State archive(Row project, TaskActor task, UUID user, boolean archive) {
        UUID id = project.fields().id();
        UUID workspace = project.fields().workspaceId();
        var update = jdbc.sql(archive ? ARCHIVE : RESTORE).param("id", id).param("workspace_id", workspace);
        if (archive) {
            update.param("archived_by_type", task == null ? "member" : "agent")
                    .param("archived_by_id", task == null ? user : task.agentId());
        }
        var row = update.query(ProjectReads::mapRow).optional().orElseThrow(() ->
                new Failure(409, archive ? "project is already archived" : "project is not archived"));
        if (!archive) {
            // Restoring a project never resumes an automation.
            return new State(row, List.of());
        }
        try {
            var paused = jdbc.sql(PAUSE).param("workspace_id", workspace).param("project_id", id)
                    .query(ProjectMutationEffects::autopilot).list();
            return new State(row, paused);
        } catch (DataAccessException e) {
            throw new Failure(500, "failed to pause project autopilots");
        }
    }

    private static Autopilot autopilot(ResultSet rs, int index) throws SQLException {
        String type = rs.getString("assignee_type");
        return new Autopilot(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                rs.getString("title"), rs.getString("description"), rs.getObject("project_id", UUID.class),
                type == null || type.isEmpty() ? "agent" : type, rs.getObject("assignee_id", UUID.class),
                rs.getString("status"), rs.getString("pause_reason"), rs.getString("execution_mode"),
                rs.getString("issue_title_template"), rs.getString("created_by_type"), rs.getObject("created_by_id", UUID.class),
                ReadContext.timestamp(rs.getTimestamp("last_run_at")), ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")), List.of());
    }

    void publishArchive(ReadContext ctx, TaskActor task, Project project, List<Autopilot> paused) {
        UUID actor = task == null ? ctx.userId() : task.agentId();
        String type = task == null ? "member" : "agent";
        WorkspaceEvent.publish(events, new WorkspaceEvent("project:updated", ctx.workspaceId(), type, actor,
                Map.of("project", project), null));
        for (var automation : paused) {
            WorkspaceEvent.publish(events, new WorkspaceEvent("autopilot:updated", ctx.workspaceId(), type, actor,
                    Map.of("autopilot", automation), null));
        }
    }

    void ownerNotices(ReadContext ctx, Row project, List<UUID> previous) {
        if (previous.isEmpty()) {
            return;
        }
        String name = "A workspace owner";
        try {
            name = transactions.execute(tx -> jdbc.sql("SELECT name FROM \"user\" WHERE id = ?")
                    .param(ctx.userId()).query(String.class).optional().filter(value -> !value.isEmpty()).orElse("A workspace owner"));
        } catch (DataAccessException | TransactionException e) {
            LOG.warn("Could not resolve the joining workspace owner's display name");
        }
        var fields = project.fields();
        var details = Map.of("project_id", fields.id().toString(), "project_title", fields.title(), "joined_by", name);
        String body = name + " is a workspace owner and added themselves to this private project. They can now see its issues.";
        for (UUID recipient : previous) {
            if (!recipient.equals(ctx.userId())) {
                deliver(ctx, recipient, fields, body, details);
            }
        }
    }

    // Owner recovery notices have no issue group, no snooze, and no mute preference.
    private void deliver(ReadContext ctx, UUID recipient, ProjectReads.Fields project, String body, Map<String, String> details) {
        try {
            var item = transactions.execute(tx -> {
                // A member may have been removed while the join was committing.
                if (jdbc.sql("""
                        SELECT 1 FROM project_member WHERE workspace_id = ? AND project_id = ? AND user_id = ? FOR SHARE
                        """).params(ctx.workspaceId(), project.id(), recipient).query(Integer.class).optional().isEmpty()) {
                    return null;
                }
                return jdbc.sql(INBOX).param("id", IssueAttributeEffects.newId()).param("workspace_id", ctx.workspaceId())
                        .param("recipient_type", "member").param("recipient_id", recipient)
                        .param("type", "project_owner_joined").param("severity", "info").param("issue_id", null, Types.OTHER)
                        .param("title", project.title()).param("body", body).param("actor_type", "member")
                        .param("actor_id", ctx.userId()).param("details", json.valueToTree(details).toString(), Types.OTHER)
                        .query((rs, i) -> {
                            var fields = new LinkedHashMap<String, Object>();
                            for (String key : new String[]{"id", "workspace_id", "recipient_type", "recipient_id", "type",
                                    "severity", "issue_id", "title", "body", "read", "archived", "actor_type", "actor_id"}) {
                                fields.put(key, rs.getObject(key));
                            }
                            fields.put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")));
                            fields.put("details", details);
                            return fields;
                        }).optional().orElse(null);
            });
            if (item != null) {
                WorkspaceEvent.publish(events, ctx, "inbox:new", Map.of("item", item), recipient);
            }
        } catch (DataAccessException | TransactionException e) {
            LOG.warn("Could not deliver a private project owner notice");
        }
    }
}
