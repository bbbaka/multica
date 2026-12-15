package ai.multica.server.tasks;

import ai.multica.server.reads.SqlcQueries;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Resolves human attribution chains (MUL-4302 / MUL-6951) and private-project principal bounds
 * (MUL-8472 / MUL-9420) before enqueueing or merging agent runs.
 */
final class TaskAttributionResolver {
    private static final SqlcQueries WORKSPACE_SQL = SqlcQueries.load("workspace.sql");
    private static final SqlcQueries COMMENT_SQL = SqlcQueries.load("comment.sql");
    private static final SqlcQueries AUTOPILOT_SQL = SqlcQueries.load("autopilot.sql");

    private static final String GET_ATTRIBUTION_FAIL_CLOSED =
            WORKSPACE_SQL.statement("GetWorkspaceAttributionFailClosed", "id");
    private static final String GET_COMMENT_IN_WORKSPACE =
            COMMENT_SQL.statement("GetCommentInWorkspace", "id", "workspace_id");
    private static final String GET_LATEST_AUTOPILOT_RUN_FOR_ISSUE =
            AUTOPILOT_SQL.statement("GetLatestAutopilotRunForIssueAttribution");
    private static final String GET_AUTOPILOT_TRIGGER_FOR_AUTOPILOT =
            AUTOPILOT_SQL.statement("GetAutopilotTriggerForAutopilot", "id", "autopilot_id", "workspace_id");
    private static final String GET_ACTIVE_AUTOPILOT_RULE_VERSION =
            AUTOPILOT_SQL.statement("GetActiveAutopilotRuleVersion", "workspace_id", "autopilot_id");

    private static final Set<String> KNOWN_MEMBER_ROLES = Set.of("owner", "admin", "member", "guest");

    private final JdbcClient jdbc;

    TaskAttributionResolver(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    record AgentRow(
            UUID id,
            UUID workspaceId,
            UUID runtimeId,
            UUID ownerId,
            Instant archivedAt,
            String name,
            String status,
            String kind,
            List<String> composioToolkitAllowlist) {

        static AgentRow fromResultSet(ResultSet rs) throws SQLException {
            Timestamp archived = rs.getTimestamp("archived_at");
            return new AgentRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("runtime_id", UUID.class),
                    rs.getObject("owner_id", UUID.class),
                    archived == null ? null : archived.toInstant(),
                    rs.getString("name"),
                    rs.getString("status"),
                    rs.getString("kind"),
                    stringList(rs.getArray("composio_toolkit_allowlist")));
        }

        private static List<String> stringList(Array arr) throws SQLException {
            if (arr == null) {
                return List.of();
            }
            Object raw = arr.getArray();
            if (!(raw instanceof Object[] items) || items.length == 0) {
                return List.of();
            }
            List<String> out = new ArrayList<>(items.length);
            for (Object item : items) {
                if (item != null) {
                    out.add(item.toString());
                }
            }
            return List.copyOf(out);
        }
    }

    record IssueRow(
            UUID id,
            UUID workspaceId,
            UUID projectId,
            String status,
            String priority,
            String assigneeType,
            UUID assigneeId,
            String creatorType,
            UUID creatorId,
            String originType,
            UUID originId,
            String triageState,
            long revision) {

        static IssueRow fromResultSet(ResultSet rs) throws SQLException {
            return new IssueRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("project_id", UUID.class),
                    rs.getString("status"),
                    rs.getString("priority"),
                    rs.getString("assignee_type"),
                    rs.getObject("assignee_id", UUID.class),
                    rs.getString("creator_type"),
                    rs.getObject("creator_id", UUID.class),
                    rs.getString("origin_type"),
                    rs.getObject("origin_id", UUID.class),
                    rs.getString("triage_state"),
                    rs.getLong("revision"));
        }
    }

    record CommentRow(
            UUID id,
            UUID workspaceId,
            UUID issueId,
            UUID parentId,
            String authorType,
            UUID authorId,
            String content,
            UUID sourceTaskId,
            Instant createdAt,
            Instant deletedAt) {

        static CommentRow fromResultSet(ResultSet rs) throws SQLException {
            Timestamp deleted = rs.getTimestamp("deleted_at");
            return new CommentRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("issue_id", UUID.class),
                    rs.getObject("parent_id", UUID.class),
                    rs.getString("author_type"),
                    rs.getObject("author_id", UUID.class),
                    rs.getString("content"),
                    rs.getObject("source_task_id", UUID.class),
                    rs.getTimestamp("created_at").toInstant(),
                    deleted == null ? null : deleted.toInstant());
        }
    }

    record DocCommentRow(
            UUID id,
            UUID workspaceId,
            UUID docId,
            UUID parentId,
            String authorType,
            UUID authorId,
            String content,
            UUID sourceTaskId,
            Instant createdAt) {

        static DocCommentRow fromResultSet(ResultSet rs) throws SQLException {
            return new DocCommentRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("doc_id", UUID.class),
                    rs.getObject("parent_id", UUID.class),
                    rs.getString("author_type"),
                    rs.getObject("author_id", UUID.class),
                    rs.getString("content"),
                    rs.getObject("source_task_id", UUID.class),
                    rs.getTimestamp("created_at").toInstant());
        }
    }

    private record ParentTaskPeople(UUID id, UUID originatorUserId, UUID accountableUserId, UUID squadId, UUID usageSquadId) {}

    private record AutopilotRunInfo(UUID id, UUID triggerId) {}

    private record RuleVersionInfo(UUID id, String publishedByType, UUID publishedById) {}

    TaskAttribution resolveForIssueTask(
            UUID workspaceId,
            IssueRow issue,
            AgentRow agent,
            UUID actorUserId,
            UUID triggerCommentId,
            boolean isMention) {
        TaskAttribution raw = classifyIssueTask(workspaceId, issue, actorUserId, triggerCommentId, isMention);
        return applyAttributionFallback(workspaceId, raw, agent);
    }

    TaskAttribution resolveForMergedComment(
            UUID workspaceId, UUID commentId, boolean isMention, AgentRow agent) {
        String hopSource = isMention ? TaskAttribution.SOURCE_DELEGATION : TaskAttribution.SOURCE_COMMENT_SOURCE;
        TaskAttribution raw = attributionFromIssueComment(workspaceId, commentId, hopSource);
        return applyAttributionFallback(workspaceId, raw, agent);
    }

    TaskAttribution resolveForDocComment(UUID workspaceId, DocCommentRow comment, AgentRow agent) {
        TaskAttribution raw = classifyCommentFacts(
                workspaceId,
                comment.id(),
                TaskAttribution.EVIDENCE_DOC_COMMENT,
                comment.authorType(),
                comment.authorId(),
                comment.sourceTaskId(),
                comment.createdAt(),
                TaskAttribution.SOURCE_DELEGATION);
        return applyAttributionFallback(workspaceId, raw, agent);
    }

    TaskAttribution resolveForAutopilotTask(
            UUID workspaceId,
            UUID autopilotId,
            UUID autopilotRunId,
            UUID triggerId,
            UUID actorUserId,
            AgentRow agent) {
        TaskAttribution raw;
        if (actorUserId != null) {
            raw = TaskAttribution.directHuman(actorUserId, TaskAttribution.EVIDENCE_AUTOPILOT_RUN, autopilotRunId);
        } else {
            raw = resolveAutopilotProvenance(workspaceId, autopilotId, autopilotRunId, triggerId);
        }
        return applyAttributionFallback(workspaceId, raw, agent);
    }

    private TaskAttribution classifyIssueTask(
            UUID workspaceId,
            IssueRow issue,
            UUID actorUserId,
            UUID triggerCommentId,
            boolean isMention) {
        if (actorUserId != null) {
            return TaskAttribution.directHuman(actorUserId, TaskAttribution.EVIDENCE_ISSUE_ASSIGNMENT, issue.id());
        }
        if (triggerCommentId != null) {
            CommentRow comment = loadCommentInWorkspace(workspaceId, triggerCommentId);
            if (comment == null) {
                return TaskAttribution.unattributed();
            }
            if (!"system".equals(comment.authorType())) {
                String hopSource = isMention ? TaskAttribution.SOURCE_DELEGATION : TaskAttribution.SOURCE_COMMENT_SOURCE;
                return classifyCommentFacts(
                        workspaceId,
                        comment.id(),
                        TaskAttribution.EVIDENCE_COMMENT,
                        comment.authorType(),
                        comment.authorId(),
                        comment.sourceTaskId(),
                        comment.createdAt(),
                        hopSource);
            }
            // System-authored comments carry no human actor; fall through to issue provenance.
        }
        if ("autopilot".equals(issue.originType()) && issue.originId() != null) {
            AutopilotRunInfo run = jdbc.sql(GET_LATEST_AUTOPILOT_RUN_FOR_ISSUE)
                    .param("issue_id", issue.id())
                    .param("autopilot_id", issue.originId())
                    .param("workspace_id", workspaceId)
                    .query((rs, i) -> new AutopilotRunInfo(
                            rs.getObject("id", UUID.class),
                            rs.getObject("trigger_id", UUID.class)))
                    .optional()
                    .orElse(null);
            UUID evidenceRunId = run != null ? run.id() : issue.originId();
            UUID triggerId = run != null ? run.triggerId() : null;
            return resolveAutopilotProvenance(workspaceId, issue.originId(), evidenceRunId, triggerId);
        }
        if ("member".equals(issue.creatorType()) && issue.creatorId() != null) {
            return new TaskAttribution(issue.creatorId(), issue.creatorId(), TaskAttribution.SOURCE_DIRECT_HUMAN,
                    TaskAttribution.EVIDENCE_ISSUE_ASSIGNMENT, issue.id(), null, null);
        }
        if (("quick_create".equals(issue.originType()) || "agent_create".equals(issue.originType()))
                && issue.originId() != null) {
            ParentTaskPeople parent = loadTaskPeopleInWorkspace(workspaceId, issue.originId());
            if (parent != null) {
                if (parent.originatorUserId() != null) {
                    return new TaskAttribution(
                            parent.originatorUserId(),
                            parent.originatorUserId(),
                            TaskAttribution.SOURCE_DELEGATION,
                            TaskAttribution.EVIDENCE_ISSUE_ASSIGNMENT,
                            issue.id(),
                            parent.id(),
                            null);
                }
                if (parent.accountableUserId() != null) {
                    return new TaskAttribution(
                            null,
                            parent.accountableUserId(),
                            TaskAttribution.SOURCE_DELEGATION,
                            TaskAttribution.EVIDENCE_ISSUE_ASSIGNMENT,
                            issue.id(),
                            parent.id(),
                            null);
                }
            }
        }
        return TaskAttribution.unattributed();
    }

    private TaskAttribution attributionFromIssueComment(UUID workspaceId, UUID commentId, String agentAuthoredSource) {
        CommentRow comment = loadCommentInWorkspace(workspaceId, commentId);
        if (comment == null) {
            return TaskAttribution.unattributed();
        }
        return classifyCommentFacts(
                workspaceId,
                comment.id(),
                TaskAttribution.EVIDENCE_COMMENT,
                comment.authorType(),
                comment.authorId(),
                comment.sourceTaskId(),
                comment.createdAt(),
                agentAuthoredSource);
    }

    private TaskAttribution classifyCommentFacts(
            UUID workspaceId,
            UUID commentId,
            String evidenceKind,
            String authorType,
            UUID authorId,
            UUID sourceTaskId,
            Instant createdAt,
            String agentAuthoredSource) {
        if ("member".equals(authorType) && authorId != null) {
            return TaskAttribution.directHuman(authorId, evidenceKind, commentId, createdAt);
        }
        if ("agent".equals(authorType) && sourceTaskId != null) {
            ParentTaskPeople parent = loadTaskPeopleInWorkspace(workspaceId, sourceTaskId);
            if (parent != null) {
                if (parent.originatorUserId() != null) {
                    return new TaskAttribution(
                            parent.originatorUserId(),
                            parent.originatorUserId(),
                            agentAuthoredSource,
                            evidenceKind,
                            commentId,
                            parent.id(),
                            null);
                }
                if (parent.accountableUserId() != null) {
                    return new TaskAttribution(
                            null,
                            parent.accountableUserId(),
                            agentAuthoredSource,
                            evidenceKind,
                            commentId,
                            parent.id(),
                            null);
                }
            }
        }
        return TaskAttribution.unattributed();
    }

    private TaskAttribution resolveAutopilotProvenance(
            UUID workspaceId, UUID autopilotId, UUID evidenceRunId, UUID triggerId) {
        if (triggerId != null) {
            UUID triggerCreator = jdbc.sql(GET_AUTOPILOT_TRIGGER_FOR_AUTOPILOT)
                    .param("id", triggerId)
                    .param("autopilot_id", autopilotId)
                    .param("workspace_id", workspaceId)
                    .query((rs, i) -> "member".equals(rs.getString("created_by_type"))
                            ? rs.getObject("created_by_id", UUID.class)
                            : null)
                    .optional()
                    .orElse(null);
            if (triggerCreator != null && isActiveWorkspaceMember(workspaceId, triggerCreator)) {
                return new TaskAttribution(
                        triggerCreator,
                        triggerCreator,
                        TaskAttribution.SOURCE_TRIGGER_OWNER,
                        TaskAttribution.EVIDENCE_AUTOPILOT_RUN,
                        evidenceRunId,
                        null,
                        null);
            }
        }
        RuleVersionInfo rule = jdbc.sql(GET_ACTIVE_AUTOPILOT_RULE_VERSION)
                .param("workspace_id", workspaceId)
                .param("autopilot_id", autopilotId)
                .query((rs, i) -> new RuleVersionInfo(
                        rs.getObject("id", UUID.class),
                        rs.getString("published_by_type"),
                        rs.getObject("published_by_id", UUID.class)))
                .optional()
                .orElse(null);
        if (rule != null && "member".equals(rule.publishedByType()) && rule.publishedById() != null) {
            return new TaskAttribution(
                    null,
                    rule.publishedById(),
                    TaskAttribution.SOURCE_RULE_OWNER,
                    TaskAttribution.EVIDENCE_AUTOPILOT_RUN,
                    evidenceRunId,
                    null,
                    rule.id());
        }
        return TaskAttribution.unattributed();
    }

    TaskAttribution applyAttributionFallback(UUID workspaceId, TaskAttribution attr, AgentRow agent) {
        if (!attr.isUnattributed()) {
            return attr;
        }
        Boolean failClosed = jdbc.sql(GET_ATTRIBUTION_FAIL_CLOSED)
                .param("id", workspaceId)
                .query(Boolean.class)
                .optional()
                .orElse(false);
        if (Boolean.TRUE.equals(failClosed)) {
            throw new AttributionFailClosedException("workspace requires precise human attribution for agent runs");
        }
        if (agent.ownerId() == null) {
            throw new AttributionFailClosedException("agent has no owner for attribution fallback");
        }
        return TaskAttribution.ownerFallback(agent.ownerId(), agent.id());
    }

    /**
     * Enforces private-project and guest visibility across every bounding human principal of an
     * agent run (the run's originator/accountable user and the agent's owner), matching Go's
     * {@code projectaccess.ForPrincipals}.
     */
    void guardRunProjectAccess(UUID workspaceId, UUID projectId, TaskAttribution attr, UUID agentOwnerId) {
        String projectVisibility = null;
        if (projectId != null) {
            projectVisibility = jdbc.sql("SELECT visibility FROM project WHERE id = :id AND workspace_id = :ws")
                    .param("id", projectId)
                    .param("ws", workspaceId)
                    .query(String.class)
                    .optional()
                    .orElse(null);
            if (projectVisibility == null) {
                throw new ProjectAccessDeniedException();
            }
        }
        boolean isPrivateProject = "private".equals(projectVisibility);

        LinkedHashSet<UUID> principals = new LinkedHashSet<>();
        UUID human = attr.effectiveHumanPrincipal();
        if (human != null) {
            principals.add(human);
        }
        if (agentOwnerId != null) {
            principals.add(agentOwnerId);
        }

        if (principals.isEmpty()) {
            if (isPrivateProject) {
                throw new ProjectAccessDeniedException();
            }
            return;
        }

        for (UUID principal : principals) {
            String role = jdbc.sql("SELECT role FROM member WHERE workspace_id = :ws AND user_id = :uid")
                    .param("ws", workspaceId)
                    .param("uid", principal)
                    .query(String.class)
                    .optional()
                    .orElse(null);
            if (role == null || !KNOWN_MEMBER_ROLES.contains(role)) {
                if (isPrivateProject) {
                    throw new ProjectAccessDeniedException();
                }
                continue;
            }
            if ("guest".equals(role)) {
                if (projectId == null || !isProjectMember(projectId, principal)) {
                    throw new ProjectAccessDeniedException();
                }
            } else if (isPrivateProject && !isProjectMember(projectId, principal)) {
                throw new ProjectAccessDeniedException();
            }
        }
    }

    /**
     * Resolves {@code usage_squad_id} inherited by a worker run from either its explicit
     * {@code squadId}, the triggering agent comment's parent task, or the issue's origin task.
     */
    UUID resolveInheritedSquadId(UUID workspaceId, IssueRow issue, UUID explicitSquadId, UUID triggerCommentId) {
        if (explicitSquadId != null) {
            return explicitSquadId;
        }
        if (triggerCommentId != null) {
            CommentRow comment = loadCommentInWorkspace(workspaceId, triggerCommentId);
            if (comment != null && "agent".equals(comment.authorType()) && comment.sourceTaskId() != null) {
                ParentTaskPeople parent = loadTaskPeopleInWorkspace(workspaceId, comment.sourceTaskId());
                if (parent != null) {
                    return parent.usageSquadId() != null ? parent.usageSquadId() : parent.squadId();
                }
            }
        }
        if (("quick_create".equals(issue.originType()) || "agent_create".equals(issue.originType()))
                && issue.originId() != null) {
            ParentTaskPeople origin = loadTaskPeopleInWorkspace(workspaceId, issue.originId());
            if (origin != null) {
                return origin.usageSquadId() != null ? origin.usageSquadId() : origin.squadId();
            }
        }
        return null;
    }

    CommentRow loadCommentInWorkspace(UUID workspaceId, UUID commentId) {
        return jdbc.sql(GET_COMMENT_IN_WORKSPACE)
                .param("id", commentId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> CommentRow.fromResultSet(rs))
                .optional()
                .orElse(null);
    }

    private ParentTaskPeople loadTaskPeopleInWorkspace(UUID workspaceId, UUID taskId) {
        return jdbc.sql("""
                SELECT t.id, t.originator_user_id, t.accountable_user_id, t.squad_id, t.usage_squad_id
                FROM agent_task_queue t
                JOIN agent a ON a.id = t.agent_id
                WHERE t.id = :task_id AND a.workspace_id = :workspace_id
                """)
                .param("task_id", taskId)
                .param("workspace_id", workspaceId)
                .query((rs, i) -> new ParentTaskPeople(
                        rs.getObject("id", UUID.class),
                        rs.getObject("originator_user_id", UUID.class),
                        rs.getObject("accountable_user_id", UUID.class),
                        rs.getObject("squad_id", UUID.class),
                        rs.getObject("usage_squad_id", UUID.class)))
                .optional()
                .orElse(null);
    }

    private boolean isActiveWorkspaceMember(UUID workspaceId, UUID userId) {
        return Boolean.TRUE.equals(jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM member
                    WHERE workspace_id = :ws AND user_id = :uid
                      AND role IN ('owner', 'admin', 'member', 'guest')
                )
                """)
                .param("ws", workspaceId)
                .param("uid", userId)
                .query(Boolean.class)
                .single());
    }

    private boolean isProjectMember(UUID projectId, UUID userId) {
        return Boolean.TRUE.equals(jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM project_member
                    WHERE project_id = :pid AND user_id = :uid
                )
                """)
                .param("pid", projectId)
                .param("uid", userId)
                .query(Boolean.class)
                .single());
    }
}
