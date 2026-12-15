package ai.multica.server.issues;

import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.util.ArrayList;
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

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final IssueActorSupport actors;

    IssueWorkflowSupport(JdbcClient jdbc, ObjectMapper json, IssueActorSupport actors) {
        this.jdbc = jdbc;
        this.json = json;
        this.actors = actors;
    }

    record StatusEntry(String key, String name, String category, boolean isSystem, boolean archived) {
        boolean isTerminal() {
            return "done".equals(category) || "closed".equals(category);
        }
    }

    record WorkflowHandler(String type, String id) {}

    record WorkflowStep(
            String statusKey,
            WorkflowHandler handler,
            String instructions,
            String nextStatusKey,
            String backStatusKey) {

        boolean handsOff() {
            String t = handler == null || handler.type() == null ? "none" : handler.type();
            return "agent".equals(t)
                    || "squad".equals(t)
                    || "member".equals(t)
                    || "project_lead".equals(t)
                    || "creator".equals(t);
        }
    }

    record WorkflowDefinition(
            UUID id, String name, String description, boolean isDefault, List<WorkflowStep> steps) {
        WorkflowStep step(String statusKey) {
            for (WorkflowStep s : steps) {
                if (s.statusKey().equals(statusKey)) {
                    return s;
                }
            }
            return null;
        }

        boolean hasStatus(String statusKey) {
            return step(statusKey) != null;
        }
    }

    record ResolvedHandoff(
            WorkflowDefinition workflow,
            WorkflowStep step,
            String assigneeType,
            UUID assigneeId,
            String brief) {}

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

    /**
     * Checks whether the calling agent run is fenced to an earlier workflow step. If the run had
     * {@code workflow_step} recorded and the issue has already moved off that step, refuses the
     * status transition with {@code 409 workflow_step_changed}.
     */
    void guardAgentWorkflowStepFence(Actor actor, IssueRow currentIssue) {
        if (!actor.isAgent() || actor.sourceTaskId() == null) {
            return;
        }
        String taskStep = jdbc.sql("""
                SELECT workflow_step FROM agent_task_queue
                WHERE id = ? AND issue_id = ?
                """)
                .params(actor.sourceTaskId(), currentIssue.id())
                .query(String.class)
                .optional()
                .orElse(null);
        if (taskStep != null && !taskStep.isEmpty() && !taskStep.equals(currentIssue.status())) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("error", "issue has moved from \"" + taskStep + "\" to \"" + currentIssue.status() + "\"");
            body.put("code", "workflow_step_changed");
            body.put("expected_status", taskStep);
            body.put("actual_status", currentIssue.status());
            throw IssueApiException.conflict(body);
        }
    }

    WorkflowDefinition loadProjectWorkflow(UUID workspaceId, UUID projectId) {
        if (projectId == null) {
            return loadDefaultWorkflow(workspaceId);
        }
        UUID wfId = jdbc.sql("""
                SELECT workflow_id FROM project
                WHERE id = ? AND workspace_id = ?
                """)
                .params(projectId, workspaceId)
                .query(UUID.class)
                .optional()
                .orElse(null);
        if (wfId != null) {
            WorkflowDefinition custom = loadWorkflowById(workspaceId, wfId);
            if (custom != null) {
                return custom;
            }
        }
        return loadDefaultWorkflow(workspaceId);
    }

    private WorkflowDefinition loadDefaultWorkflow(UUID workspaceId) {
        return jdbc.sql("""
                SELECT id, name, description, is_default, steps
                FROM issue_workflow
                WHERE workspace_id = ? AND is_default = TRUE
                LIMIT 1
                """)
                .param(workspaceId)
                .query((rs, i) -> decodeWorkflow(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        rs.getString("description"),
                        rs.getBoolean("is_default"),
                        rs.getString("steps")))
                .optional()
                .orElse(null);
    }

    private WorkflowDefinition loadWorkflowById(UUID workspaceId, UUID workflowId) {
        return jdbc.sql("""
                SELECT id, name, description, is_default, steps
                FROM issue_workflow
                WHERE id = ? AND workspace_id = ?
                """)
                .params(workflowId, workspaceId)
                .query((rs, i) -> decodeWorkflow(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        rs.getString("description"),
                        rs.getBoolean("is_default"),
                        rs.getString("steps")))
                .optional()
                .orElse(null);
    }

    private WorkflowDefinition decodeWorkflow(
            UUID id, String name, String description, boolean isDefault, String rawSteps) {
        List<WorkflowStep> steps = new ArrayList<>();
        if (rawSteps != null && !rawSteps.isBlank()) {
            try {
                JsonNode arr = json.readTree(rawSteps);
                if (arr != null && arr.isArray()) {
                    for (JsonNode item : arr) {
                        String statusKey = item.path("status_key").asText("");
                        if (statusKey.isEmpty()) {
                            continue;
                        }
                        JsonNode hNode = item.path("handler");
                        String hType = hNode.isObject() ? hNode.path("type").asText("none") : "none";
                        String hId = hNode.isObject() ? hNode.path("id").asText("") : "";
                        steps.add(new WorkflowStep(
                                statusKey,
                                new WorkflowHandler(hType.isEmpty() ? "none" : hType, hId),
                                item.path("instructions").asText(""),
                                item.path("next_status_key").asText(""),
                                item.path("back_status_key").asText("")));
                    }
                }
            } catch (JsonProcessingException ignored) {
                // Corrupt step payload falls back to empty step list.
            }
        }
        return new WorkflowDefinition(
                id, name == null ? "" : name, description == null ? "" : description, isDefault, steps);
    }

    /**
     * Validates a target status against the project's custom workflow (Default workflow accepts
     * every active catalog status) and resolves any step handoff assignee & brief.
     */
    ResolvedHandoff applyProjectWorkflow(
            UUID workspaceId,
            UUID targetProjectId,
            String previousStatus,
            String targetStatus,
            boolean statusExplicitlyTouched,
            boolean assigneeExplicitlyTouched,
            boolean enterStepOnMoveOrCreate,
            String creatorType,
            UUID creatorId) {
        WorkflowDefinition wf = loadProjectWorkflow(workspaceId, targetProjectId);
        if (wf == null) {
            return null;
        }
        if (!wf.isDefault() && !wf.steps().isEmpty() && !wf.hasStatus(targetStatus)) {
            throw IssueApiException.badRequest(
                    "status_not_in_workflow",
                    "status \"" + targetStatus + "\" is not part of workflow \"" + wf.name() + "\"");
        }
        boolean enteredStep = enterStepOnMoveOrCreate
                || (statusExplicitlyTouched && !Objects.equals(previousStatus, targetStatus));
        if (!enteredStep) {
            return null;
        }
        WorkflowStep step = wf.step(targetStatus);
        if (step == null || !step.handsOff()) {
            return null;
        }

        TargetAssignee resolvedTarget =
                resolveStepTarget(workspaceId, targetProjectId, step, creatorType, creatorId);
        if (resolvedTarget == null) {
            return null;
        }

        String brief = buildHandoffBrief(workspaceId, wf, step);
        if (assigneeExplicitlyTouched) {
            // Caller explicitly chose the assignee; no automatic reassignment, only step validation.
            return null;
        }
        return new ResolvedHandoff(wf, step, resolvedTarget.type(), resolvedTarget.id(), brief);
    }

    private record TargetAssignee(String type, UUID id) {}

    private TargetAssignee resolveStepTarget(
            UUID workspaceId, UUID projectId, WorkflowStep step, String creatorType, UUID creatorId) {
        String type = step.handler().type();
        return switch (type) {
            case "agent" -> {
                UUID id = ReadContext.parseId(step.handler().id());
                if (id == null) yield null;
                Boolean ok = jdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM agent
                            WHERE id = ? AND workspace_id = ? AND kind = 'user' AND archived_at IS NULL
                        )
                        """)
                        .params(id, workspaceId)
                        .query(Boolean.class)
                        .single();
                yield Boolean.TRUE.equals(ok) ? new TargetAssignee("agent", id) : null;
            }
            case "squad" -> {
                UUID id = ReadContext.parseId(step.handler().id());
                if (id == null) yield null;
                Boolean ok = jdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM squad
                            WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                        )
                        """)
                        .params(id, workspaceId)
                        .query(Boolean.class)
                        .single();
                yield Boolean.TRUE.equals(ok) ? new TargetAssignee("squad", id) : null;
            }
            case "member" -> {
                UUID id = ReadContext.parseId(step.handler().id());
                if (id == null) yield null;
                yield actors.isActiveNonGuestMember(workspaceId, id) ? new TargetAssignee("member", id) : null;
            }
            case "project_lead" -> {
                if (projectId == null) yield null;
                yield jdbc.sql("""
                        SELECT lead_type, lead_id FROM project
                        WHERE id = ? AND workspace_id = ?
                        """)
                        .params(projectId, workspaceId)
                        .query((rs, i) -> {
                            String lt = rs.getString("lead_type");
                            UUID lid = rs.getObject("lead_id", UUID.class);
                            return (lt != null && !lt.isEmpty() && lid != null)
                                    ? new TargetAssignee(lt, lid)
                                    : null;
                        })
                        .optional()
                        .orElse(null);
            }
            case "creator" -> (creatorType != null && !creatorType.isEmpty() && creatorId != null)
                    ? new TargetAssignee(creatorType, creatorId)
                    : null;
            default -> null;
        };
    }

    private String buildHandoffBrief(UUID workspaceId, WorkflowDefinition wf, WorkflowStep step) {
        StringBuilder sb = new StringBuilder();
        sb.append("Workflow: ").append(wf.name().isEmpty() ? "Default" : wf.name());
        sb.append(" (step: ").append(step.statusKey()).append(")");
        if (step.instructions() != null && !step.instructions().isBlank()) {
            sb.append("\n\n").append(step.instructions().strip());
        }
        if (step.nextStatusKey() != null && !step.nextStatusKey().isBlank()) {
            sb.append("\nNext status when complete: ").append(step.nextStatusKey());
        }
        if (step.backStatusKey() != null && !step.backStatusKey().isBlank()) {
            sb.append("\nReturn status if changes needed: ").append(step.backStatusKey());
        }
        return sb.toString();
    }

    WorkflowHandoffPreviewResponse previewWorkflowHandoff(
            ReadContext ctx, IssueRow issue, String statusParam, String projectParam) {
        String status = statusParam == null ? "" : statusParam.strip();
        String projectRaw = projectParam == null ? "" : projectParam.strip();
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
        String targetStatus = status.isEmpty()
                ? issue.status()
                : resolveActiveStatusOrThrow(issue.workspaceId(), status).key();

        WorkflowDefinition wf = loadProjectWorkflow(issue.workspaceId(), targetProjectId);
        if (wf != null && !wf.isDefault() && !wf.steps().isEmpty() && status.isEmpty() && enterOnMove) {
            if (!wf.hasStatus(targetStatus)) {
                targetStatus = wf.steps().getFirst().statusKey();
            }
        }

        ResolvedHandoff handoff = applyProjectWorkflow(
                issue.workspaceId(),
                targetProjectId,
                issue.status(),
                targetStatus,
                !status.isEmpty(),
                false,
                enterOnMove,
                issue.creatorType(),
                issue.creatorId());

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
                handoff.brief());
    }

    List<WorkflowHandoffRun> findAssigneeActiveRuns(IssueRow issue) {
        UUID activeAgentId = resolveAssigneeAgentId(issue.workspaceId(), issue.assigneeType(), issue.assigneeId());
        if (activeAgentId == null) {
            return List.of();
        }
        return jdbc.sql("""
                SELECT id, agent_id, status, COALESCE(started_at, created_at) AS effective_started_at
                FROM agent_task_queue
                WHERE issue_id = ? AND agent_id = ?
                  AND status IN ('queued', 'deferred', 'dispatched', 'running', 'waiting_local_directory')
                ORDER BY created_at ASC
                """)
                .params(issue.id(), activeAgentId)
                .query((rs, i) -> {
                    Timestamp ts = rs.getTimestamp("effective_started_at");
                    return new WorkflowHandoffRun(
                            rs.getObject("id", UUID.class).toString(),
                            rs.getObject("agent_id", UUID.class).toString(),
                            rs.getString("status"),
                            ReadContext.timestamp(ts));
                })
                .list();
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
