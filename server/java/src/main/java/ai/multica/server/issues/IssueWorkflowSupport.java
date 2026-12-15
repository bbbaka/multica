package ai.multica.server.issues;

import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ProjectWorkflowBrief;
import ai.multica.server.reads.ProjectWorkflowBrief.Definition;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.sql.Timestamp;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/**
 * Resolves workspace custom/built-in issue statuses, enforces custom status archive race locks,
 * validates project workflow step memberships and agent workflow step fences, computes workflow
 * step handoffs and briefs, and serves {@code GET /api/issues/{id}/workflow-handoff}.
 */
@Service
class IssueWorkflowSupport {
    static final List<String> CANONICAL_STATUSES =
            List.of("backlog", "todo", "in_progress", "in_review", "blocked", "done", "cancelled");

    private static final SqlcQueries STATUS_SQL = SqlcQueries.load("issue_status.sql");
    private static final String LOCK_CATALOG_SHARED =
            STATUS_SQL.statement("LockIssueStatusCatalogShared", "workspace_id");
    private static final String LIST_STATUS_ENTRIES = STATUS_SQL.statement("ListIssueStatusEntries");

    private static final String ASSIGNEE_RUNS =
            SqlcQueries.load("workflow_handoff.sql").statement("ListAssigneeRunsForHandoff");

    private final JdbcClient jdbc;
    private final ProjectWorkflowBrief workflows;

    IssueWorkflowSupport(JdbcClient jdbc, ProjectWorkflowBrief workflows) {
        this.jdbc = jdbc;
        this.workflows = workflows;
    }

    record StatusEntry(String key, String name, String category, boolean isSystem, boolean archived) {
        boolean isTerminal() {
            return "done".equals(category) || "closed".equals(category);
        }
    }

    record ResolvedHandoff(Definition workflow, String status, String assigneeType, UUID assigneeId) {
        boolean startsTask() {
            return "agent".equals(assigneeType) || "squad".equals(assigneeType);
        }
    }

    record WorkflowHandoffRun(String taskId, String agentId, String status, String startedAt) {}

    record WorkflowHandoffPreviewResponse(
            boolean handoff,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String workflowName,
            String fromStatus,
            String toStatus,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String handlerType,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String handlerId,
            String previousAssigneeType,
            String previousAssigneeId,
            List<WorkflowHandoffRun> previousRuns,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String brief) {}

    record ResolvedStatus(String key, boolean custom, String lifecycleCategory) {}

    ResolvedStatus resolveActiveStatusOrThrow(UUID workspaceId, String rawInput) {
        if (rawInput == null || rawInput.isBlank()) {
            throw invalidStatusError(workspaceId, rawInput == null ? "" : rawInput);
        }
        String normalized = rawInput.strip().toLowerCase(Locale.ROOT);
        if (CANONICAL_STATUSES.contains(normalized)) {
            return new ResolvedStatus(normalized, false, builtInLifecycleCategory(normalized));
        }
        Map<String, StatusEntry> catalog = loadStatusCatalog(workspaceId, false);
        StatusEntry exact = catalog.get(normalized);
        if (exact != null && !exact.archived()) {
            return new ResolvedStatus(exact.key(), !exact.isSystem(), exact.category());
        }
        for (StatusEntry entry : catalog.values()) {
            if (!entry.archived() && entry.name() != null && entry.name().strip().equalsIgnoreCase(rawInput.strip())) {
                return new ResolvedStatus(entry.key(), !entry.isSystem(), entry.category());
            }
        }
        throw invalidStatusError(workspaceId, rawInput);
    }

    void assertCustomStatusStillActiveInTx(UUID workspaceId, String statusKey) {
        if (statusKey == null || statusKey.isEmpty() || CANONICAL_STATUSES.contains(statusKey)) {
            return;
        }
        jdbc.sql(LOCK_CATALOG_SHARED).param("workspace_id", workspaceId).query((rs, i) -> true).optional();
        Boolean active = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM issue_status
                    WHERE workspace_id = ? AND key = ? AND archived_at IS NULL
                )
                """)
                .params(workspaceId, statusKey)
                .query(Boolean.class)
                .single();
        if (!Boolean.TRUE.equals(active)) {
            throw IssueApiException.conflict("issue status was archived while the write was in flight");
        }
    }

    String lifecycleCategory(UUID workspaceId, String statusKey) {
        if (statusKey == null || statusKey.isEmpty()) {
            return "unstarted";
        }
        if (CANONICAL_STATUSES.contains(statusKey)) {
            return builtInLifecycleCategory(statusKey);
        }
        String raw = jdbc.sql("""
                SELECT category FROM issue_status
                WHERE workspace_id = ? AND key = ?
                """)
                .params(workspaceId, statusKey)
                .query(String.class)
                .optional()
                .orElse("unstarted");
        return normalizeLifecycleCategory(raw);
    }

    boolean isTerminalStatus(UUID workspaceId, String statusKey) {
        String cat = lifecycleCategory(workspaceId, statusKey);
        return "done".equals(cat) || "closed".equals(cat);
    }

    String effectiveBuiltInStatus(UUID workspaceId, String statusKey) {
        if (CANONICAL_STATUSES.contains(statusKey)) {
            return statusKey;
        }
        return switch (lifecycleCategory(workspaceId, statusKey)) {
            case "backlog" -> "backlog";
            case "started" -> "in_progress";
            case "done" -> "done";
            case "closed" -> "cancelled";
            default -> "todo";
        };
    }

    static String builtInLifecycleCategory(String builtIn) {
        return switch (builtIn) {
            case "backlog" -> "backlog";
            case "todo" -> "unstarted";
            case "in_progress", "in_review", "blocked" -> "started";
            case "done" -> "done";
            case "cancelled" -> "closed";
            default -> "unstarted";
        };
    }

    private static String normalizeLifecycleCategory(String raw) {
        if (raw == null) {
            return "unstarted";
        }
        return switch (raw) {
            case "backlog" -> "backlog";
            case "todo", "unstarted" -> "unstarted";
            case "in_progress", "in_review", "blocked", "started" -> "started";
            case "done" -> "done";
            case "cancelled", "closed" -> "closed";
            default -> "unstarted";
        };
    }

    Map<String, StatusEntry> loadStatusCatalog(UUID workspaceId, boolean includeArchived) {
        Map<String, StatusEntry> map = new LinkedHashMap<>();
        for (String builtIn : CANONICAL_STATUSES) {
            map.put(
                    builtIn,
                    new StatusEntry(builtIn, builtIn, builtInLifecycleCategory(builtIn), true, false));
        }
        try {
            jdbc.sql(LIST_STATUS_ENTRIES)
                    .param("workspace_id", workspaceId)
                    .param("include_archived", includeArchived)
                    .query(rs -> {
                        String key = rs.getString("key");
                        boolean isSystem = rs.getBoolean("is_system");
                        boolean archived = rs.getTimestamp("archived_at") != null;
                        String cat = normalizeLifecycleCategory(rs.getString("category"));
                        map.put(key, new StatusEntry(key, rs.getString("name"), cat, isSystem, archived));
                    });
        } catch (DataAccessException ignored) {
            // Fall back to canonical statuses.
        }
        return map;
    }

    private IssueApiException invalidStatusError(UUID workspaceId, String invalidInput) {
        Map<String, StatusEntry> catalog = loadStatusCatalog(workspaceId, false);
        Set<String> labels = new LinkedHashSet<>();
        for (StatusEntry entry : catalog.values()) {
            if (!entry.archived()) {
                if (entry.isSystem() || entry.name() == null || entry.name().equalsIgnoreCase(entry.key())) {
                    labels.add(entry.key());
                } else {
                    labels.add(entry.key() + " (" + entry.name() + ")");
                }
            }
        }
        if (labels.isEmpty()) {
            labels.addAll(CANONICAL_STATUSES);
        }
        return IssueApiException.badRequest(
                "invalid status \"" + invalidInput + "\"; valid values: " + String.join(", ", labels));
    }

    Definition loadProjectWorkflow(UUID workspace, UUID project) {
        return workflows.forProject(workspace, project);
    }

    private void requireStatus(Definition def, String status, boolean outside) {
        if (def != null && !def.hasStatus(status)) {
            throw new IssueApiException(400, Map.of(
                    "code", "status_not_in_workflow", "error", def.invalidStatus(status, outside),
                    "workflow_name", def.name(), "allowed_statuses", def.statusKeys()));
        }
    }

    private void guardBoundStep(Actor actor, IssueRow issue, Definition def) {
        if (actor == null || !actor.isAgent() || actor.sourceTaskId() == null || !def.bindsRuns()) return;
        String bound = jdbc.sql("""
                SELECT workflow_step FROM agent_task_queue WHERE id=? AND issue_id=? AND workflow_step IS NOT NULL
                """).params(actor.sourceTaskId(), issue.id()).query(String.class).optional().orElse(null);
        if (bound != null && !bound.equals(issue.status())) {
            throw IssueApiException.conflict(Map.of(
                    "error", workflows.movedMessage(issue.workspaceId(), issue.id(), def, bound, issue.status()),
                    "code", "workflow_step_moved", "step", bound, "current_status", issue.status()));
        }
    }

    private String moveTarget(UUID workspace, Definition def, String previous) {
        var categories = loadStatusCategoryCache(workspace);
        categories.put("backlog", "unstarted");
        String category = categories.get(previous);
        if (category != null) {
            for (String key : def.statusKeys()) {
                if (category.equals(categories.get(key))) return key;
            }
        }
        return "todo";
    }

    ResolvedHandoff startingStep(UUID workspace, UUID project, String status, boolean assigned,
            String creatorType, UUID creatorId) {
        var def = loadProjectWorkflow(workspace, project);
        requireStatus(def, status, project == null);
        if (def == null || project == null || assigned) return null;
        return resolve(workspace, def, status, creatorType, creatorId);
    }

    record Transition(String status, ResolvedHandoff handoff) {}

    Transition transition(IssueRow issue, UUID project, String requestedStatus, boolean explicitStatus,
            boolean assigneeTouched, boolean enterOnMove, Actor actor) {
        String previous = issue.status();
        String status = requestedStatus == null ? previous : requestedStatus;
        boolean changing = !status.equals(previous);
        boolean moving = !Objects.equals(project, issue.projectId());
        if (!changing && !moving) return new Transition(status, null);
        UUID workspace = issue.workspaceId();
        Definition def = loadProjectWorkflow(workspace, project);
        if (project == null || def == null) {
            if (changing) requireStatus(def, status, true);
            return new Transition(status, null);
        }
        if (moving && !explicitStatus && !def.isDefault() && !def.hasStatus(previous)) {
            status = moveTarget(workspace, def, previous);
        }
        if (changing || moving && !def.isDefault()) requireStatus(def, status, false);
        if (explicitStatus && changing) guardBoundStep(actor, issue, def);
        boolean entering = moving ? enterOnMove : explicitStatus && changing;
        if (!entering || assigneeTouched || issue.triageState() != null) return new Transition(status, null);
        return new Transition(status, resolve(workspace, def, status, issue.creatorType(), issue.creatorId()));
    }

    private ResolvedHandoff resolve(UUID workspace, Definition def, String status, String creatorType, UUID creatorId) {
        var target = def.target(status, creatorType, creatorId);
        if (target == null) return null;
        String sql = switch (target.type()) {
            case "agent" -> """
                    SELECT 1 FROM agent WHERE workspace_id=? AND id=? AND kind='user' AND archived_at IS NULL
                    """;
            case "squad" -> """
                    SELECT 1 FROM squad s JOIN agent a ON a.workspace_id=s.workspace_id AND a.id=s.leader_id
                    WHERE s.workspace_id=? AND s.id=? AND s.archived_at IS NULL
                      AND a.kind='user' AND a.archived_at IS NULL
                    """;
            case "member" -> "SELECT 1 FROM member WHERE workspace_id=? AND user_id=?";
            default -> null;
        };
        if (sql == null || jdbc.sql(sql).params(workspace, target.id()).query(Integer.class).optional().isEmpty()) {
            return null;
        }
        return new ResolvedHandoff(def, status, target.type(), target.id());
    }

    String handoffBrief(IssueRow issue, ResolvedHandoff handoff) {
        if (!handoff.startsTask()) return "";
        return workflows.forHandoff(issue.workspaceId(), issue.id(), handoff.workflow(), handoff.status());
    }

    WorkflowHandoffPreviewResponse previewWorkflowHandoff(
            ReadContext ctx, IssueRow issue, String statusParam, String projectParam) {
        String status = statusParam == null ? "" : statusParam;
        String projectRaw = projectParam == null ? "" : projectParam;
        if (status.isEmpty() && projectRaw.isEmpty()) {
            throw IssueApiException.badRequest("status is required");
        }
        UUID targetProjectId = issue.projectId();
        boolean enterOnMove = false;
        if (!projectRaw.isEmpty()) {
            targetProjectId = IssueJsonSupport.parseUuidOrBadRequest(projectRaw, "project_id");
            Boolean exists = jdbc.sql("SELECT EXISTS (SELECT 1 FROM project WHERE id = ? AND workspace_id = ?)")
                    .params(targetProjectId, issue.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (!Boolean.TRUE.equals(exists) || !IssueDomainProjection.isProjectVisible(ctx, targetProjectId)) {
                throw IssueApiException.notFound("project not found");
            }
            enterOnMove = true;
        }
        Transition transition = transition(issue, targetProjectId, status.isEmpty() ? null : status,
                !status.isEmpty(), false, enterOnMove, null);
        String targetStatus = transition.status();
        ResolvedHandoff handoff = transition.handoff();
        String prevAssigneeId = issue.assigneeId() == null ? null : issue.assigneeId().toString();
        if (handoff == null) {
            return new WorkflowHandoffPreviewResponse(
                    false,
                    "",
                    issue.status(),
                    targetStatus,
                    "",
                    "",
                    issue.assigneeType(),
                    prevAssigneeId,
                    List.of(),
                    "");
        }

        List<WorkflowHandoffRun> activeRuns = List.of();
        if (!Objects.equals(issue.assigneeType(), handoff.assigneeType())
                || !Objects.equals(issue.assigneeId(), handoff.assigneeId())) {
            activeRuns = findAssigneeActiveRuns(issue);
        }

        return new WorkflowHandoffPreviewResponse(
                true,
                handoff.workflow().name(),
                issue.status(),
                targetStatus,
                handoff.assigneeType(),
                handoff.assigneeId().toString(),
                issue.assigneeType(),
                prevAssigneeId,
                activeRuns,
                handoffBrief(issue, handoff));
    }

    List<WorkflowHandoffRun> findAssigneeActiveRuns(IssueRow issue) {
        if (issue.assigneeId() == null
                || !("agent".equals(issue.assigneeType()) || "squad".equals(issue.assigneeType()))) {
            return List.of();
        }
        return jdbc.sql(ASSIGNEE_RUNS).param("issue_id", issue.id())
                .param("assignee_id", issue.assigneeId()).param("assignee_type", issue.assigneeType())
                .query((rs, i) -> {
                    Timestamp started = rs.getTimestamp("started_at");
                    return new WorkflowHandoffRun(
                            rs.getString("id"), rs.getString("agent_id"), rs.getString("status"),
                            ReadContext.timestamp(started != null ? started : rs.getTimestamp("created_at")));
                }).list();
    }

    UUID resolveAssigneeAgentId(UUID workspaceId, String assigneeType, UUID assigneeId) {
        if (assigneeType == null || assigneeId == null) {
            return null;
        }
        if ("agent".equals(assigneeType)) {
            return assigneeId;
        }
        if ("squad".equals(assigneeType)) {
            return jdbc.sql("SELECT leader_id FROM squad WHERE id = ? AND workspace_id = ?")
                    .params(assigneeId, workspaceId)
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
        }
        return null;
    }

    Map<String, String> loadStatusCategoryCache(UUID workspaceId) {
        Map<String, String> cache = new HashMap<>();
        for (var e : loadStatusCatalog(workspaceId, true).entrySet()) {
            cache.put(e.getKey(), e.getValue().category());
        }
        return cache;
    }
}
