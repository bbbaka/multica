package ai.multica.server.daemon;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import ai.multica.server.UuidV7;
import ai.multica.server.issues.CommentReconciliation;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.ProjectAccessDeniedException;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskAttribution;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

@Component
final class DelegatedFailureRecovery implements CommentReconciliation.DelegatedRecovery {
    private static final SqlcQueries AGENT = SqlcQueries.load("agent.sql");
    private static final SqlcQueries COMMENT = SqlcQueries.load("comment.sql");
    private static final SqlcQueries ACTIVITY = SqlcQueries.load("activity.sql");
    private static final SqlcQueries INBOX = SqlcQueries.load("inbox.sql");
    private static final int MAX_ATTEMPTS = 3;
    private static final UUID SYSTEM = new UUID(0, 0);
    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;
    private final TransactionTemplate tx;
    private final TaskQueueService queue;
    private final RuntimeRecoveryEvents events;
    private final ApplicationEventPublisher publisher;
    private final ObjectMapper json;

    DelegatedFailureRecovery(JdbcClient jdbc, DatabaseReads databaseReads, PlatformTransactionManager manager, TaskQueueService queue,
            RuntimeRecoveryEvents events, ApplicationEventPublisher publisher, ObjectMapper json) {
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.queue = queue;
        this.events = events;
        this.publisher = publisher;
        this.json = json;
    }

    private record Issue(UUID id, UUID workspace, UUID project, String title, String status, String priority,
                         boolean runnable) {}
    private record Target(TaskRecord failed, TaskRecord source, Issue issue, UUID coordinator,
                          String name, UUID leaderSquad) {}
    private record Pending(UUID id, UUID failed) {}
    private record Comment(UUID id, String content) {}

    void sweep() {
        List<Pending> pending = databaseReads.read(Business.DELEGATED_FAILURE_RECOVERY,
                db -> db.sql(AGENT.statement("ListPendingDelegatedFailureRecoveries"))
                        .param("max_per_tick", 100)
                        .query((rs, i) -> new Pending(rs.getObject("id", UUID.class), rs.getObject("source_task_id", UUID.class)))
                        .list());
        for (Pending candidate : pending) RuntimeWorkers.stage("delegated replay", () -> dispatch(candidate));
    }

    void recover(UUID failedId) {
        // The comment is the durable replay record. It must survive a dispatch error.
        Pending pending = tx.execute(status -> {
            Target t = target(failedId);
            if (t == null) return null;
            UUID comment = existing(t, "GetDelegatedFailureRecoveryComment");
            if (comment == null) {
                comment = createComment(t.issue(), t.failed(), SYSTEM, "progress_update", summary(t, false), parent(t));
                if (t.leaderSquad() != null) recordHandoff(t, comment);
            }
            return new Pending(comment, failedId);
        });
        if (pending != null) dispatch(pending);
    }

    void reportFailure(TaskRecord failed) {
        if (failed.issueId() == null || failed.error() == null || failed.error().isEmpty()) return;
        Issue issue = issue(failed.issueId());
        if (issue != null) createComment(issue, failed, failed.agentId(), "system", failed.error(), failed.triggerCommentId());
    }

    private Issue issue(UUID id) {
        return jdbc.sql("""
                SELECT i.*, i.triage_state IS NULL AND i.status <> 'backlog' AND
                  CASE WHEN i.status IN ('todo','in_progress','in_review','blocked') THEN true
                       WHEN i.status IN ('done','cancelled') THEN false
                       ELSE s.category IN ('unstarted','started') END AS runnable
                FROM issue i LEFT JOIN issue_status s ON s.workspace_id=i.workspace_id AND s.key=i.status
                WHERE i.id = ?
                """).param(id).query((rs, i) -> new Issue(id, rs.getObject("workspace_id", UUID.class),
                        rs.getObject("project_id", UUID.class), rs.getString("title"), rs.getString("status"),
                        rs.getString("priority"), rs.getBoolean("runnable"))).optional().orElse(null);
    }

    private Target target(UUID failedId) {
        TaskRecord failed = jdbc.sql(AGENT.statement("GetAgentTaskForDelegatedFailureUpdate", "id"))
                .param("id", failedId).query((rs, i) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
        if (failed == null || !"failed".equals(failed.status()) || failed.delegatedFromTaskId() == null
                || failed.autopilotRunId() != null || "delegated_failure".equals(failed.triggerEvidenceKind())) return null;
        if (jdbc.sql(AGENT.statement("HasRetryTaskForParent", "id")).param("id", failedId)
                .query(Boolean.class).single()) return null;
        TaskRecord source = jdbc.sql(AGENT.statement("GetAgentTask", "id")).param("id", failed.delegatedFromTaskId())
                .query((rs, i) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
        if (source == null || source.autopilotRunId() != null || source.issueId() == null
                || source.agentId().equals(failed.agentId())) return null;
        Issue issue = issue(source.issueId());
        if (issue == null) return null;
        record Leader(UUID squad, UUID agent) {}
        Leader leader = source.isLeaderTask() || !issue.id().equals(failed.issueId()) ? null : jdbc.sql("""
                SELECT s.id, s.leader_id FROM issue i JOIN squad s ON i.assignee_type='squad'
                  AND s.id=i.assignee_id AND s.workspace_id=i.workspace_id AND s.archived_at IS NULL
                  AND s.handoff_mode='direct' AND s.leader_id NOT IN (:source,:failed)
                WHERE i.id=:issue AND EXISTS (SELECT 1 FROM squad_member m WHERE m.squad_id=s.id
                  AND m.member_type='agent' AND m.member_id=:source)
                """).param("source", source.agentId()).param("failed", failed.agentId()).param("issue", issue.id())
                .query((rs, i) -> new Leader(rs.getObject("id", UUID.class), rs.getObject("leader_id", UUID.class)))
                .optional().orElse(null);
        UUID coordinator = leader == null ? source.agentId() : leader.agent();
        return jdbc.sql("""
                SELECT name FROM agent WHERE id=? AND workspace_id=? AND archived_at IS NULL AND runtime_id IS NOT NULL
                """).params(coordinator, issue.workspace())
                .query((rs, i) -> new Target(failed, source, issue, coordinator, rs.getString("name").strip(),
                        leader == null ? null : leader.squad())).optional().orElse(null);
    }

    private UUID parent(Target t) {
        UUID trigger = t.failed().triggerCommentId();
        if (trigger != null && t.issue().id().equals(t.failed().issueId()) && jdbc.sql("""
                SELECT EXISTS(SELECT 1 FROM comment WHERE id=? AND workspace_id=? AND issue_id=?)
                """).params(trigger, t.issue().workspace(), t.issue().id()).query(Boolean.class).single()) return trigger;
        return t.source().triggerCommentId();
    }

    private String summary(Target t, boolean exhausted) {
        String name = jdbc.sql("SELECT name FROM agent WHERE id=? AND workspace_id=?")
                .params(t.failed().agentId(), t.issue().workspace()).query(String.class).optional().orElse("").strip();
        String issue = t.failed().issueId() == null || t.issue().id().equals(t.failed().issueId()) ? "" : jdbc.sql("""
                SELECT w.issue_prefix || '-' || i.number FROM issue i JOIN workspace w ON w.id=i.workspace_id
                LEFT JOIN project p ON p.id=i.project_id AND p.workspace_id=w.id
                WHERE i.id=:id AND w.id=:ws AND (i.project_id IS NULL OR i.project_id=:project OR p.visibility<>'private')
                """).param("id", t.failed().issueId()).param("ws", t.issue().workspace())
                .param("project", t.issue().project(), Types.OTHER).query(String.class).optional().orElse("");
        String subject = name.isBlank() ? (exhausted ? "the" : "A") + " delegated run"
                : name + "'s " + (issue.isBlank() ? "delegated run" : "run");
        if (!issue.isBlank()) subject += " on " + issue;
        String coordinator = t.name().isBlank() ? "the coordinator" : t.name();
        if (exhausted) return "Automatic recovery stopped after " + MAX_ATTEMPTS + " attempts to notify " + coordinator
                + " about " + subject + ". No more automatic retries will be created; please retry or handle the task manually.";
        return subject + " failed; " + coordinator + " was notified to resume.";
    }

    private UUID existing(Target t, String statement) {
        return jdbc.sql(COMMENT.statement(statement)).param("issue_id", t.issue().id())
                .param("workspace_id", t.issue().workspace()).param("source_task_id", t.failed().id())
                .query((rs, i) -> rs.getObject("id", UUID.class)).optional().orElse(null);
    }

    private UUID createComment(Issue issue, TaskRecord failed, UUID actor, String type, String body, UUID parent) {
        UUID id = UuidV7.next();
        String author = SYSTEM.equals(actor) ? "system" : "agent";
        var comment = jdbc.sql(COMMENT.statement("CreateComment")).param("id", id).param("issue_id", issue.id())
                .param("workspace_id", issue.workspace()).param("author_type", author).param("author_id", actor)
                .param("type", type).param("content", body).param("source_task_id", failed.id())
                .param("parent_id", parent, Types.OTHER).param("quick_action_id", null, Types.OTHER)
                .param("via_plugin_id", null, Types.OTHER).param("actor_source", null, Types.VARCHAR)
                .param("actor_source_label", null, Types.VARCHAR).param("suppressed_agent_ids", null, Types.ARRAY)
                .query((rs, i) -> {
                    var fields = new LinkedHashMap<String, Object>();
                    fields.put("id", id);
                    fields.put("issue_id", issue.id());
                    fields.put("workspace_id", issue.workspace());
                    fields.put("author_type", author);
                    fields.put("author_id", actor);
                    fields.put("type", type);
                    fields.put("content", body);
                    fields.put("source_task_id", failed.id());
                    fields.put("created_at", rs.getTimestamp("created_at").toInstant().toString());
                    fields.put("revision", rs.getLong("revision"));
                    if (parent != null) fields.put("parent_id", parent);
                    return fields;
                }).single();
        WorkspaceEvent.publish(publisher, new WorkspaceEvent("comment:created", issue.workspace(), author,
                SYSTEM.equals(actor) ? null : actor, Map.of("comment", comment, "issue_title", issue.title(),
                "issue_status", issue.status()), null));
        return id;
    }

    private void recordHandoff(Target t, UUID comment) {
        var details = Map.of("squad_id", t.leaderSquad(), "comment_id", comment, "kind", "leader",
                "to_type", "agent", "to_id", t.coordinator(), "reason", "run_failed");
        UUID id = UuidV7.next();
        jdbc.sql(ACTIVITY.statement("CreateActivity", "ws", "issue", "actor", "agent", "action", "details"))
                .param("id", id).param("ws", t.issue().workspace()).param("issue", t.issue().id())
                .param("actor", "agent").param("agent", t.failed().agentId()).param("action", "squad_handoff")
                .param("details", json.valueToTree(details).toString(), Types.OTHER)
                .query((rs, i) -> rs.getObject("id", UUID.class)).single();
        WorkspaceEvent.publish(publisher, new WorkspaceEvent("activity:created", t.issue().workspace(), "agent",
                t.failed().agentId(), Map.of("issue_id", t.issue().id(), "entry", Map.of("id", id, "type", "activity",
                "actor_type", "agent", "actor_id", t.failed().agentId(), "action", "squad_handoff", "details", details)), null));
    }

    private static TaskAttribution attribution(Target t) {
        TaskRecord origin = t.failed();
        if (origin.originatorUserId() == null && origin.accountableUserId() == null) origin = t.source();
        UUID user = origin.originatorUserId();
        UUID accountable = user == null ? origin.accountableUserId() : user;
        UUID rule = t.failed().ruleVersionId() == null ? t.source().ruleVersionId() : t.failed().ruleVersionId();
        return new TaskAttribution(user, accountable, accountable == null ? "unattributed" : "delegation",
                "delegated_failure", t.failed().id(), t.failed().id(), rule);
    }

    @Override
    public void replay(UUID commentId, UUID failedTaskId, UUID completedTaskId) {
        dispatch(new Pending(commentId, failedTaskId), completedTaskId);
    }

    private void dispatch(Pending candidate) {
        dispatch(candidate, null);
    }

    private void dispatch(Pending candidate, UUID completedTaskId) {
        tx.executeWithoutResult(status -> {
            Target t = target(candidate.failed());
            if (t == null || !t.issue().runnable()) return;
            Comment comment = jdbc.sql("""
                    SELECT id,content FROM comment WHERE id=? AND issue_id=? AND workspace_id=? AND source_task_id=?
                      AND author_type='system' AND type='progress_update' AND deleted_at IS NULL
                      AND recovery_settled_at IS NULL
                    """).params(candidate.id(), t.issue().id(), t.issue().workspace(), candidate.failed())
                    .query((rs, i) -> new Comment(candidate.id(), rs.getString("content"))).optional().orElse(null);
            if (comment == null) return;
            submit(status, t, comment, completedTaskId);
        });
    }

    private void submit(TransactionStatus status, Target t, Comment comment, UUID completedTaskId) {
        Map<String, Object> params = Map.of("issue_id", t.issue().id(), "agent_id", t.coordinator(), "comment_id", comment.id());
        String summary = TaskQueueService.truncateForSummary(comment.content(), 200);
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            if (jdbc.sql(AGENT.statement("HasTaskCoveringDelegatedFailureComment")).params(params)
                    .param("exclude_task_id", completedTaskId, Types.OTHER).query(Boolean.class).single()) return;
            if (jdbc.sql(AGENT.statement("CountDelegatedFailureRecoveryTasks")).param("failed_task_id", t.failed().id())
                    .query(Integer.class).single() >= MAX_ATTEMPTS) {
                exhaust(t, comment.id());
                return;
            }
            TaskRecord merged = jdbc.sql(AGENT.statement("MergeDelegatedFailureCommentIntoPendingTask")).params(params)
                    .param("trigger_summary", summary).query((rs, i) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
            if (merged != null) {
                events.publish("task:coalesced", merged, Map.of("coalesced_comment_ids", merged.coalescedCommentIds()));
                return;
            }
            var request = new IssueTaskEnqueueRequest(t.issue().workspace(), t.issue().id(), t.coordinator(),
                    t.issue().priority(), RunOrigin.DERIVED, null, comment.id(), List.of(), false,
                    t.leaderSquad() != null || t.source().isLeaderTask(),
                    t.leaderSquad() == null ? t.source().squadId() : t.leaderSquad(),
                    null, null, null, false, false, null, null, false);
            Object savepoint = status.createSavepoint();
            try {
                queue.createDelegatedRecoveryTask(request, attribution(t), summary, t.source().id());
                status.releaseSavepoint(savepoint);
                return;
            } catch (ProjectAccessDeniedException denied) {
                status.rollbackToSavepoint(savepoint);
                return;
            } catch (DuplicateKeyException conflict) {
                status.rollbackToSavepoint(savepoint);
                if (jdbc.sql(AGENT.statement("RegisterPlannedCommentForActiveTask")).params(params)
                        .param("head_sha", null, Types.VARCHAR).query((rs, i) -> rs.getObject("id", UUID.class))
                        .optional().isPresent()) return;
            }
        }
        throw new IllegalStateException("Unable to acquire coordinator task slot");
    }

    private void exhaust(Target t, UUID comment) {
        jdbc.sql(AGENT.statement("AcknowledgeExhaustedDelegatedFailureRecovery"))
                .param("failed_task_id", t.failed().id()).param("comment_id", comment).param("max_attempts", MAX_ATTEMPTS)
                .query((rs, i) -> rs.getObject("id", UUID.class)).single();
        jdbc.sql(AGENT.statement("SettleDelegatedFailureRecoveryComment")).param("comment_id", comment).update();
        if (existing(t, "GetDelegatedFailureRecoveryExhaustionComment") != null) return;
        String body = summary(t, true);
        createComment(t.issue(), t.failed(), SYSTEM, "system", body, parent(t));
        UUID recipient = attribution(t).accountableUserId();
        if (recipient == null) return;
        var details = Map.of("failed_task_id", t.failed().id(), "source_task_id", t.source().id(),
                "coordinator_agent_id", t.coordinator(), "max_attempts", MAX_ATTEMPTS);
        var inbox = jdbc.sql(INBOX.statement("CreateInboxItem", "ws", "type", "recipient", "kind", "severity",
                        "issue", "title", "body", "actor", "actor_id", "details"))
                .param("id", UuidV7.next()).param("ws", t.issue().workspace()).param("type", "member")
                .param("recipient", recipient).param("kind", "task_failed").param("severity", "action_required")
                .param("issue", t.issue().id()).param("title", t.issue().title()).param("body", body)
                .param("actor", "system").param("actor_id", null, Types.OTHER)
                .param("details", json.valueToTree(details).toString(), Types.OTHER)
                .query((rs, i) -> rs.getObject("id", UUID.class)).optional();
        inbox.ifPresent(id -> WorkspaceEvent.publish(publisher, new WorkspaceEvent("inbox:new", t.issue().workspace(),
                "system", null, Map.of("id", id, "issue_id", t.issue().id(), "type", "task_failed"), recipient)));
    }
}
