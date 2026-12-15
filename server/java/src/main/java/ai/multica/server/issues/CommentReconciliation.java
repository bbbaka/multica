package ai.multica.server.issues;

import ai.multica.server.issues.IssueDomainProjection.CommentRow;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.TaskRecord;
import java.sql.Types;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

/** Recheck undelivered inputs after the terminal transition has committed. */
@Service
public final class CommentReconciliation {
    private static final Logger LOG = LoggerFactory.getLogger(CommentReconciliation.class);
    private static final String COMMENTS = SqlcQueries.load("comment.sql").statement("ListReconcilableCommentsForIssueSince");
    private static final SqlcQueries SUPPLEMENTS = SqlcQueries.load("supplement.sql");
    private static final String UNREAD = SUPPLEMENTS.statement("ListUndeliveredTaskSupplementCommentIDs");
    private static final String RETIRE = SUPPLEMENTS.statement("DeleteUndeliveredTaskSupplementForRun");

    public interface DelegatedRecovery {
        void replay(UUID commentId, UUID failedTaskId, UUID completedTaskId);
    }

    private final JdbcClient jdbc;
    private final IssueDomainProjection projection;
    private final CommentTriggerService triggers;
    private final IssueActorSupport actors;
    private final DelegatedRecovery recovery;

    CommentReconciliation(JdbcClient jdbc, IssueDomainProjection projection, CommentTriggerService triggers,
            IssueActorSupport actors, DelegatedRecovery recovery) {
        this.jdbc = jdbc;
        this.projection = projection;
        this.triggers = triggers;
        this.actors = actors;
        this.recovery = recovery;
    }

    public void reconcile(UUID workspace, TaskRecord task) {
        if (task.issueId() == null || task.agentId() == null || task.createdAt() == null) {
            return;
        }
        var planned = new HashSet<>(task.coalescedCommentIds());
        if (task.triggerCommentId() != null) {
            planned.add(task.triggerCommentId());
        }
        var comments = jdbc.sql(COMMENTS)
                .param("issue_id", task.issueId())
                .param("agent_id", task.agentId())
                .param("task_id", task.id())
                .param("comment_thread_id", task.commentThreadId(), Types.OTHER)
                .param("since", task.createdAt().atOffset(ZoneOffset.UTC))
                .param("planned_comment_ids", new SqlArrayValue("uuid", planned.toArray()))
                .query(projection::readCommentRow).list();
        if (comments.isEmpty()) {
            return;
        }
        IssueRow issue = projection.loadRawIssueInWorkspace(workspace, task.issueId());
        if (issue == null) {
            return;
        }
        Set<UUID> delivered = Set.copyOf(task.deliveredCommentIds());
        Set<UUID> unread = Set.copyOf(jdbc.sql(UNREAD).param("task_id", task.id()).query(UUID.class).list());
        for (CommentRow comment : comments) {
            if (!workspace.equals(comment.workspaceId()) || delivered.contains(comment.id())
                    || CommentTriggerService.isNoteComment(comment.content())) {
                continue;
            }
            try {
                replay(issue, task, comment, planned.contains(comment.id()), unread.contains(comment.id()));
            } catch (RuntimeException failure) {
                LOG.warn("Unable to reconcile comment {} for task {} ({})",
                        comment.id(), task.id(), failure.getClass().getSimpleName());
            }
        }
    }

    private void replay(IssueRow issue, TaskRecord task, CommentRow comment, boolean planned, boolean unread) {
        if ("system".equals(comment.authorType()) && "progress_update".equals(comment.type())
                && comment.sourceTaskId() != null) {
            recovery.replay(comment.id(), comment.sourceTaskId(), task.id());
            return;
        }
        CommentRow parent = comment.parentId() == null ? null
                : projection.loadCommentInWorkspace(issue.workspaceId(), comment.parentId());
        if (!triggers.replay(issue, comment, parent, task.agentId(), planned || unread)) {
            return;
        }
        if (unread && "agent".equals(comment.authorType()) && jdbc.sql(RETIRE)
                .param("comment_id", comment.id()).param("task_id", task.id()).update() > 0) {
            actors.publishTaskSupplementChange(issue.workspaceId(), comment.id());
        }
    }
}
