package ai.multica.server.issues;

import ai.multica.server.crypto.DataKeyException;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.issues.IssueDomainProjection.IssueRunOutcome;
import ai.multica.server.issues.IssueWorkflowSupport.ResolvedHandoff;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.AgentRuntimeReadiness;
import ai.multica.server.tasks.AttributionFailClosedException;
import ai.multica.server.tasks.DuplicatePendingTaskException;
import ai.multica.server.tasks.IssueInTriageException;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.ProjectAccessDeniedException;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskQueueException;
import ai.multica.server.tasks.TaskQueueService;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/** One assignment and backlog-promotion policy for the preview, write and batch paths. */
@Service
final class IssueRunService {
    private static final int MAX_PREVIEW = 500;
    private static final SqlcQueries AGENT = SqlcQueries.load("agent.sql");
    private static final String UNSTARTED = AGENT.statement("HasUnstartedTaskForIssueAndAgent", "issue_id", "agent_id");
    private static final String PENDING = AGENT.statement("HasPendingTaskForIssueAndAgent", "issue_id", "agent_id");
    private static final String ACTIVE = AGENT.statement("HasActiveTaskForIssueAndAgent", "issue_id", "agent_id");
    private static final String REVIEW_HEAD = SqlcQueries.load("github.sql").statement("GetIssueReviewHeadSha", "issue_id");
    private static final SqlcQueries BLOCKERS = SqlcQueries.load("issue_blocker.sql");
    private static final String BLOCKED = BLOCKERS.statement("HasOpenIssueBlockers");
    private static final String DISMISS_RELEASE = BLOCKERS.statement("DismissIssueBlockerRelease");

    record PreviewInput(List<String> issueIds, boolean isCreate, String assigneeType, String assigneeId,
            String status, String projectId) {}
    record Trigger(String issueId, String agentId, String source) {}
    record Preview(List<Trigger> triggers, int totalCount) {}

    private record Candidate(UUID issueId, String status, String previousStatus, String assigneeType, UUID assigneeId,
            boolean assignmentChanged, boolean inTriage, boolean handoff) {}
    record Decision(UUID agent, String source, String decline) {
        static Decision declined(String reason) {
            return new Decision(null, null, reason);
        }
    }

    private final JdbcClient jdbc;
    private final IssueDomainProjection projection;
    private final IssueActorSupport actors;
    private final IssueWorkflowSupport workflows;
    private final AgentRuntimeReadiness readiness;
    private final TriggerNotices notices;
    private final TaskQueueService queue;

    IssueRunService(JdbcClient jdbc, IssueDomainProjection projection, IssueActorSupport actors,
            IssueWorkflowSupport workflows, AgentRuntimeReadiness readiness, TriggerNotices notices, TaskQueueService queue) {
        this.jdbc = jdbc;
        this.projection = projection;
        this.actors = actors;
        this.workflows = workflows;
        this.readiness = readiness;
        this.notices = notices;
        this.queue = queue;
    }

    Preview preview(HttpServletRequest request, ReadContext ctx, PreviewInput input) {
        List<String> ids = input.issueIds() == null ? List.of() : input.issueIds();
        if (ids.size() > MAX_PREVIEW) {
            throw IssueApiException.badRequest("too many issue_ids");
        }
        boolean assigned = present(input.assigneeType()) && present(input.assigneeId());
        UUID assignee = assigned ? IssueJsonSupport.parseUuidOrBadRequest(input.assigneeId(), "assignee_id") : null;
        Actor actor = actors.resolveActor(request, ctx);
        List<Trigger> triggers = new ArrayList<>();
        if (input.isCreate()) {
            String status = present(input.status()) ? input.status() : "todo";
            UUID project = ReadContext.parseId(input.projectId());
            ResolvedHandoff handoff = assigned || project == null || !IssueDomainProjection.isProjectVisible(ctx, project)
                    ? null : previewHandoff(ctx.workspaceId(), project, null, status, actor.type(), actor.id());
            var candidate = new Candidate(null, status, null,
                    handoff != null ? handoff.assigneeType() : input.assigneeType(),
                    handoff != null ? handoff.assigneeId() : assignee, true, false, false);
            append(triggers, request, ctx, actor, candidate);
        } else {
            for (String raw : ids) {
                IssueRow issue = projection.loadIssueById(ctx, ReadContext.parseId(raw));
                if (issue == null) {
                    continue;
                }
                String status = present(input.status()) ? input.status() : issue.status();
                ResolvedHandoff handoff = assigned || !present(input.status()) ? null
                        : previewHandoff(ctx.workspaceId(), issue.projectId(), issue, status,
                                issue.creatorType(), issue.creatorId());
                String type = assigned ? input.assigneeType() : issue.assigneeType();
                UUID id = assigned ? assignee : issue.assigneeId();
                boolean changed = !Objects.equals(type, issue.assigneeType()) || !Objects.equals(id, issue.assigneeId());
                if (handoff != null) {
                    type = handoff.assigneeType();
                    id = handoff.assigneeId();
                }
                append(triggers, request, ctx, actor, new Candidate(issue.id(), status, issue.status(), type, id,
                        changed || handoff != null, issue.triageState() != null, handoff != null));
            }
        }
        return new Preview(triggers, triggers.size());
    }

    private static boolean present(String value) {
        return value != null && !value.isEmpty();
    }

    private ResolvedHandoff previewHandoff(UUID workspace, UUID project, IssueRow previous, String status,
            String creatorType, UUID creatorId) {
        if (project == null) return null;
        try {
            return previous == null
                    ? workflows.startingStep(workspace, project, status, false, creatorType, creatorId)
                    : workflows.transition(previous, project, status, true, false, false, null).handoff();
        } catch (IssueApiException invalidStep) {
            return null;
        }
    }

    private void append(List<Trigger> result, HttpServletRequest request, ReadContext ctx, Actor actor, Candidate candidate) {
        Decision decision = evaluate(request, ctx, actor, candidate);
        if (decision != null && decision.decline() == null) {
            result.add(new Trigger(candidate.issueId() == null ? "" : candidate.issueId().toString(),
                    decision.agent().toString(), decision.source()));
        }
    }

    private Decision evaluate(HttpServletRequest request, ReadContext ctx, Actor actor, Candidate input) {
        if (input.assigneeId() == null || !("agent".equals(input.assigneeType()) || "squad".equals(input.assigneeType()))) {
            return null;
        }
        boolean assignment = input.assignmentChanged();
        if (!assignment && Objects.equals(input.status(), input.previousStatus())) return null;
        UUID workspace = ctx.workspaceId();
        String status = workflows.effectiveBuiltInStatus(workspace, input.status());
        if (!assignment && (!"backlog".equals(workflows.effectiveBuiltInStatus(workspace, input.previousStatus()))
                || Set.of("backlog", "done", "cancelled").contains(status))) {
            return null;
        }
        UUID issue = input.issueId();
        if (issue != null && jdbc.sql(BLOCKED).param("workspace_id", workspace).param("issue_id", issue)
                .query(Boolean.class).single()) {
            return null;
        }
        if (input.inTriage()) return Decision.declined("issue_in_triage");
        if (assignment && "backlog".equals(status)) return Decision.declined("deferred");
        UUID agentId = workflows.resolveAssigneeAgentId(workspace, input.assigneeType(), input.assigneeId());
        if (agentId == null) return Decision.declined("target_unavailable");
        record Target(UUID runtime, UUID owner, boolean archived) {}
        Target agent = jdbc.sql("""
                SELECT runtime_id, owner_id, archived_at IS NOT NULL AS archived
                FROM agent WHERE id=? AND workspace_id=? AND kind='user'
                """).params(agentId, workspace).query((rs, i) -> new Target(rs.getObject("runtime_id", UUID.class),
                        rs.getObject("owner_id", UUID.class), rs.getBoolean("archived"))).optional().orElse(null);
        if (agent == null || agent.archived()) return Decision.declined("target_unavailable");
        if (!actors.canInvokeAgent(request, ctx, agentId)) return Decision.declined("invocation_not_allowed");
        boolean squad = "squad".equals(input.assigneeType());
        if (squad) {
            var verdict = readiness.evaluate(workspace, agent.owner(), agent.runtime());
            if (verdict.availability() != AgentRuntimeReadiness.Availability.READY) {
                return Decision.declined(verdict.reasonCode());
            }
        } else if (agent.runtime() == null) {
            return Decision.declined("agent_runtime_required");
        }
        if (!assignment && actor.isAgent() && actor.sourceTaskId() != null
                && jdbc.sql("SELECT EXISTS (SELECT 1 FROM agent_task_queue WHERE id=? AND issue_id=? AND agent_id=?)")
                        .params(actor.sourceTaskId(), issue, agentId).query(Boolean.class).single()) {
            return Decision.declined("already_active");
        }
        if (assignment && issue != null && !squad && !input.handoff() && actor.isAgent() && agentId.equals(actor.id())
                && jdbc.sql(ACTIVE).param("issue_id", issue).param("agent_id", agentId).query(Boolean.class).single()) {
            return Decision.declined("already_active");
        }
        if (issue != null && (!assignment || (!squad && input.handoff()))) {
            String head = jdbc.sql(REVIEW_HEAD).param("issue_id", issue).query(String.class).optional().orElse("");
            if (jdbc.sql(assignment ? PENDING : UNSTARTED).param("issue_id", issue)
                    .param("agent_id", agentId).param("head_sha", head).query(Boolean.class).single()) {
                return Decision.declined("coalesced");
            }
        }
        return new Decision(agentId, assignment ? "assign" : "status", null);
    }

    Decision plan(HttpServletRequest request, ReadContext ctx, Actor actor, IssueRow issue,
            String previousStatus, boolean assignmentChanged, boolean handoff) {
        var input = new Candidate(issue.id(), issue.status(), previousStatus, issue.assigneeType(), issue.assigneeId(),
                assignmentChanged, issue.triageState() != null, handoff);
        try {
            return evaluate(request, ctx, actor, input);
        } catch (DataAccessException failure) {
            return Decision.declined("internal_error");
        }
    }

    IssueRunOutcome dispatch(HttpServletRequest request, ReadContext ctx, Actor actor, IssueRow issue,
            Decision decision, boolean handoff, boolean suppressed, String note) {
        if (decision == null) return null;
        try {
            String reason = decision.decline();
            if (reason == null && suppressed) reason = "run_suppressed";
            if ("run_suppressed".equals(reason) || "invocation_not_allowed".equals(reason)) {
                jdbc.sql(DISMISS_RELEASE).param("issue_id", issue.id()).update();
            }
            if ("invocation_not_allowed".equals(reason) && !suppressed) {
                notices.assignmentDenied(issue);
            }
            if (reason != null) {
                UUID assignee = workflows.resolveAssigneeAgentId(ctx.workspaceId(), issue.assigneeType(), issue.assigneeId());
                if (assignee != null && !actors.canInvokeAgent(request, ctx, assignee)) {
                    return outcome(issue, "invocation_not_allowed");
                }
                return outcome(issue, reason);
            }
            boolean squad = "squad".equals(issue.assigneeType());
            queue.enqueueIssueTask(new IssueTaskEnqueueRequest(
                    ctx.workspaceId(), issue.id(), decision.agent(), issue.priority(), RunOrigin.DERIVED,
                    "member".equals(actor.type()) ? actor.id() : null, null, List.of(), false,
                    squad, squad ? issue.assigneeId() : null, note, issue.status(),
                    handoff && squad ? issue.revision() : null, false, false, null, null, false));
            actors.maybeAutoArchiveActorInboxOnAgentTrigger(ctx.workspaceId(), issue.id(), actor);
            return outcome(issue, "queued");
        } catch (DuplicatePendingTaskException duplicate) {
            return outcome(issue, "coalesced");
        } catch (IssueInTriageException triage) {
            return outcome(issue, "issue_in_triage");
        } catch (AttributionFailClosedException noAuthority) {
            return outcome(issue, "attribution_blocked");
        } catch (ProjectAccessDeniedException denied) {
            return outcome(issue, "project_access_blocked");
        } catch (TaskQueueException | DataAccessException | DataKeyException failure) {
            return outcome(issue, "internal_error");
        }
    }

    private static IssueRunOutcome outcome(IssueRow issue, String reason) {
        String status = switch (reason) {
            case "queued", "coalesced" -> reason;
            case "deferred", "already_active", "run_suppressed" -> "deferred";
            default -> "blocked";
        };
        return new IssueRunOutcome(issue.assigneeType(), issue.assigneeId().toString(), status, reason);
    }
}
