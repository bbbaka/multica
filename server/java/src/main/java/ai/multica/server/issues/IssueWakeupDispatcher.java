package ai.multica.server.issues;

import static ai.multica.server.issues.IssueWakeup.SQL;
import static ai.multica.server.issues.IssueWakeup.object;

import ai.multica.server.autopilots.CronEvaluator;
import ai.multica.server.events.InboxDeliverySupport;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.issues.IssueWakeup.Receipt;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.ProjectAccessDeniedException;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskAttribution;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** The task, inbox notification, activity, rule state and receipt consumption share a transaction. */
@Service
public final class IssueWakeupDispatcher {
    private static final Logger LOG = LoggerFactory.getLogger(IssueWakeupDispatcher.class);
    private static final String BLOCKERS = "All issues this issue was waiting for have ended or were removed from its dependencies. "
            + "The trigger facts list their statuses. Check cancelled or deleted work before continuing. "
            + "Start the current assignee's work, using the current project workflow step when present. "
            + "The platform has not changed this issue's status; if it is blocked, check whether any external wait still applies.";
    private static final int HOURLY_LIMIT = 12;
    private final JdbcClient jdbc;
    private final TransactionTemplate dispatchTx;
    private final TransactionTemplate transactions;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final IssueWorkflowSupport workflows;
    private final TaskQueueService tasks;
    private final WakeupConditions conditions;
    private final WakeupReceipts receipts;
    private final WakeupTimeline timeline;
    private final InboxDeliverySupport inbox;

    IssueWakeupDispatcher(JdbcClient jdbc, TransactionTemplate transactions, IssueActorSupport actors,
            IssueDomainProjection projection, IssueWorkflowSupport workflows, TaskQueueService tasks,
            WakeupConditions conditions, WakeupReceipts receipts, WakeupTimeline timeline,
            ApplicationEventPublisher events, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.dispatchTx = new TransactionTemplate(Objects.requireNonNull(transactions.getTransactionManager()));
        this.dispatchTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.dispatchTx.setTimeout(2);
        this.actors = actors;
        this.projection = projection;
        this.workflows = workflows;
        this.tasks = tasks;
        this.conditions = conditions;
        this.receipts = receipts;
        this.timeline = timeline;
        this.inbox = new InboxDeliverySupport(jdbc, transactions, events, mapper);
    }

    public boolean checkClaim(TaskRecord task, UUID workspaceId) {
        var context = IssueWakeup.parse(task.contextJson());
        if (context == null || context.path("wakeup_id").asText("").isEmpty()) return true;
        UUID id = WakeupReceipts.uuid(context.path("wakeup_id"));
        if (id == null) return false;
        var w = jdbc.sql(SQL.statement("LocklessWakeup")).param("id", id).query(IssueWakeup::read).optional().orElse(null);
        if (w == null || !w.workspace().equals(workspaceId) || w.disabled() != null || !w.issue().equals(task.issueId())
                || w.revision() != context.path("wakeup_revision").asLong()) return false;
        if (runtime(workspaceId, task.agentId()) == null) return false;
        if (w.system()) return w.enabled();
        if (!task.agentId().equals(w.agent()) || !Objects.equals(w.creator(), task.originatorUserId())) return false;
        return authorized(w) && attribution(w, task.agentId()) != null;
    }

    public JsonNode joinWaitingWakeups(TaskRecord task, UUID workspaceId) {
        if (task.issueId() == null || task.originatorUserId() == null || !"dispatched".equals(task.status())) return null;
        return transactions.execute(tx -> {
            var issue = projection.loadRawIssueInWorkspace(workspaceId, task.issueId());
            if (issue == null) return null;
            return receipts.join(task, w -> {
                if (!w.workspace().equals(workspaceId) || workflows.isTerminalStatus(workspaceId, issue.status())) return null;
                if (w.system()) {
                    if (!w.enabled() || dormant(issue) || conditions.blocked(workspaceId, issue.id())) return null;
                } else if ((w.once() && w.lastTask() != null) || !authorized(w)) return null;
                if (!task.agentId().equals(target(w, issue).agent())) return null;
                var attr = attribution(w, task.agentId());
                if (attr == null || !task.originatorUserId().equals(attr.originatorUserId())) return null;
                return instruction(w);
            });
        });
    }

    private boolean authorized(IssueWakeup w) {
        return w.creator() != null && w.agent() != null
                && jdbc.sql("SELECT EXISTS(SELECT 1 FROM member WHERE workspace_id=? AND user_id=?)")
                        .params(w.workspace(), w.creator()).query(Boolean.class).single()
                && actors.invokableAgentIdsForUser(w.workspace(), w.creator(), List.of(w.agent())).contains(w.agent());
    }

    private TaskAttribution attribution(IssueWakeup w, UUID agent) {
        try {
            return tasks.resolveWakeupAttribution(w.workspace(), w.issue(), agent, w.creator(), w.source(), w.id());
        } catch (ProjectAccessDeniedException ex) {
            return null;
        }
    }

    private UUID runtime(UUID workspace, UUID agent) {
        if (agent == null) return null;
        return jdbc.sql("""
                SELECT runtime_id FROM agent WHERE id=? AND workspace_id=? AND archived_at IS NULL AND runtime_id IS NOT NULL
                """).params(agent, workspace).query(UUID.class).optional().orElse(null);
    }

    private record Target(String type, UUID id, UUID agent, UUID runtime, UUID squad) {}

    private Target target(IssueWakeup w, IssueRow issue) {
        String type = w.system() ? issue.assigneeType() : "agent";
        UUID id = w.system() ? issue.assigneeId() : w.agent();
        if (type == null || id == null) return new Target("none", null, null, null, null);
        UUID agent = "agent".equals(type) ? id : null, squad = null;
        if ("squad".equals(issue.assigneeType()) && issue.assigneeId() != null) {
            UUID leader = jdbc.sql("""
                    SELECT leader_id FROM squad WHERE id=? AND workspace_id=? AND (archived_at IS NULL OR ?)
                    """).params(issue.assigneeId(), issue.workspaceId(), w.system()).query(UUID.class).optional().orElse(null);
            if (w.system()) agent = leader;
            if (leader != null && leader.equals(agent)) squad = issue.assigneeId();
        }
        UUID runtime = runtime(w.workspace(), agent);
        return new Target(type, id, runtime == null ? null : agent, runtime, squad);
    }

    private String instruction(IssueWakeup w) {
        if (w.blockers()) return BLOCKERS;
        if (!w.system() || !w.instruction().isBlank()) return w.instruction().strip();
        return jdbc.sql("SELECT settings->>'system_wakeup_child_done_instruction' FROM workspace WHERE id=?")
                .param(w.workspace()).query(String.class).optional().map(String::strip)
                .filter(s -> !s.isBlank()).orElse(IssueWakeupSupport.CHILD_DONE_DEFAULT_INSTRUCTION);
    }

    boolean dormant(IssueRow issue) {
        return issue.triageState() != null || "backlog".equals(workflows.effectiveBuiltInStatus(issue.workspaceId(), issue.status()));
    }

    void immediate(IssueWakeup w) {
        try {
            dispatch(w);
        } catch (RuntimeException e) {
            LOG.info("Wakeup {} retained for the scheduler", w.id(), e);
        }
    }

    void dispatch(IssueWakeup previous) {
        dispatchTx.executeWithoutResult(tx -> {
            jdbc.sql("SET LOCAL lock_timeout='50ms'").update();
            IssueRow snapshot = projection.loadRawIssueInWorkspace(previous.workspace(), previous.issue());
            if (snapshot == null) {
                jdbc.sql("DELETE FROM issue_wakeup_receipt WHERE wakeup_id=?").param(previous.id()).update();
                jdbc.sql("DELETE FROM issue_wakeup WHERE id=?").param(previous.id()).update();
                return;
            }
            Target candidate = target(previous, snapshot);
            if (candidate.agent() != null) {
                // Match enqueue and daemon delivery: agent first, then workspace/issue/runtime.
                if (jdbc.sql("SELECT id FROM agent WHERE workspace_id=? AND id=? FOR NO KEY UPDATE")
                        .params(previous.workspace(), candidate.agent()).query(UUID.class).optional().isEmpty()) return;
                if (!jdbc.sql("SELECT lock_task_owner_rows(?,?,?)").params(candidate.agent(), previous.issue(),
                        candidate.runtime()).query(Boolean.class).single()) return;
            } else if (jdbc.sql("SELECT id FROM workspace WHERE id=? FOR KEY SHARE").param(previous.workspace())
                    .query(UUID.class).optional().isEmpty()) return;
            IssueRow issue = jdbc.sql(SQL.statement("LockWakeupIssue")).param("id", previous.issue())
                    .query(projection::readIssueRow).optional().orElse(null);
            var w = jdbc.sql(SQL.statement("LockIssueWakeup")).param("id", previous.id())
                    .query(IssueWakeup::read).optional().orElse(null);
            if (issue == null || w == null || w.revision() != previous.revision()
                    || !w.workspace().equals(issue.workspaceId()) || !candidate.equals(target(w, issue))) return;
            jdbc.sql("""
                    UPDATE issue_wakeup_receipt SET processed_at=now()
                    WHERE wakeup_id=? AND revision<>? AND processed_at IS NULL
                    """).params(w.id(), w.revision()).update();
            var now = jdbc.sql("SELECT now()").query(Timestamp.class).single().toInstant();
            boolean active = !workflows.isTerminalStatus(w.workspace(), issue.status());
            if (w.system()) {
                jdbc.sql("UPDATE issue_wakeup SET last_error=NULL WHERE id=? AND last_error IS NOT NULL").param(w.id()).update();
                if (!active || !w.enabled()) {
                    discard(w);
                    return;
                }
                boolean blocked = conditions.blocked(w.workspace(), issue.id());
                if (dormant(issue) || blocked) {
                    conditions.consumeHints(w.id());
                    if (blocked || w.blockers()) {
                        discard(w);
                        conditions.saveState(w.id(), "", null);
                    }
                    return;
                }
                conditions.poll(w, now);
                deliver(issue, w, candidate, null, now, new Schedule(true, null, false));
            } else {
                TaskAttribution attr = w.disabled() == null && active && candidate.agent() != null && authorized(w)
                        ? attribution(w, candidate.agent()) : null;
                if (attr == null) {
                    jdbc.sql("""
                            UPDATE issue_wakeup SET enabled=false,disabled_at=COALESCE(disabled_at,now()),
                                last_error='Wakeup disabled: issue closed or permission unavailable' WHERE id=?
                            """).param(w.id()).update();
                    discard(w);
                    jdbc.sql(SQL.statement("CancelUnstartedWakeupTasks")).param("wakeup_id", w.id().toString())
                            .query((rs, i) -> rs.getObject("id", UUID.class)).list();
                    return;
                }
                if (w.once() && w.lastTask() != null) {
                    discard(w);
                    return;
                }
                deliver(issue, w, candidate, attr, now, schedule(w, now));
            }
        });
    }

    private record Schedule(boolean enabled, Instant next, boolean expired) {}

    private Schedule schedule(IssueWakeup w, Instant now) {
        boolean expired = w.enabled() && w.expires() != null && !w.expires().isAfter(now);
        if (expired && "event".equals(w.kind()) && "wake".equals(w.timeout())) {
            String deadline = w.expires().truncatedTo(ChronoUnit.SECONDS).toString();
            var payload = object().put("expires_at", deadline).put("note",
                    "The deadline passed before a subscribed event arrived. Read current state, then escalate, extend or stop.");
            w.events().forEach(payload.putArray("event_types")::add);
            w.record(jdbc, "timeout:" + deadline, "wakeup.timeout", payload);
        }
        Instant next = w.next();
        boolean enabled = w.enabled() && !expired;
        if (w.condition() != null) {
            if (enabled) next = conditions.poll(w, now);
            else conditions.consumeHints(w.id());
        }
        if (enabled && !"event".equals(w.kind()) && next != null && !next.isAfter(now)) {
            Instant planned = next;
            switch (w.kind()) {
                case "at" -> { enabled = false; next = null; }
                case "every" -> {
                    long interval = w.interval();
                    planned = next.plusSeconds(ChronoUnit.SECONDS.between(next, now) / interval * interval);
                    next = planned.plusSeconds(interval);
                }
                case "cron" -> {
                    next = CronEvaluator.nextOccurrenceAfterUtc(w.cron(), w.timezone(), now).orElse(null);
                    enabled = next != null;
                }
                default -> throw new IllegalArgumentException("Unsupported wakeup schedule");
            }
            String key = WakeupEvidence.nano(planned);
            w.record(jdbc, key, "time.due", object().put("planned_at", planned.truncatedTo(ChronoUnit.SECONDS).toString())
                    .put("kind", w.kind()));
            jdbc.sql("""
                    DELETE FROM issue_wakeup_receipt WHERE wakeup_id=? AND event_type='time.due'
                    AND processed_at IS NULL AND (revision<>? OR event_key<>?)
                    """).params(w.id(), w.revision(), key).update();
        }
        return new Schedule(enabled, expired ? null : next, expired);
    }

    private void deliver(IssueRow issue, IssueWakeup w, Target target, TaskAttribution attr, Instant now, Schedule schedule) {
        TaskRecord pending = w.system() ? null : receipts.queued(w);
        if (pending != null && "dispatched".equals(pending.status())) {
            String error = null;
            if (pending.dispatchedAt() != null && !pending.dispatchedAt().plusSeconds(90).isAfter(now)
                    && jdbc.sql("""
                            SELECT prepare_lease_expires_at IS NULL OR prepare_lease_expires_at<=now()
                            FROM agent_task_queue WHERE id=?
                            """).param(pending.id()).query(Boolean.class).single()) {
                error = "Waiting for claimed run " + pending.id() + " to start or recover; new trigger inputs are retained.";
            }
            advance(w, w.enabled(), schedule.next(), null, error);
            timeout(w, schedule);
            return;
        }
        var batch = receipts.settle(w);
        int fires = w.fireCount();
        for (var run : batch.taken()) {
            IssueWakeup.consume(jdbc, run.inputs(), run.task());
            var facts = facts(w, target, run.inputs());
            if (w.system() && !run.agent().equals(target.agent())) {
                facts.put("target_type", "agent");
                facts.put("target_id", run.agent());
            }
            facts.put("task_id", run.task());
            facts.put("outcome", "merged");
            count(w);
            fires++;
            timeline.note(w, "wakeup_triggered", facts);
            advance(w, !w.once() && w.enabled(), w.once() ? null : schedule.next(), run.task(), null);
        }
        if (!batch.taken().isEmpty() && (w.once() || atLimit(w, fires))) {
            discard(w);
            if (atLimit(w, fires)) pause(w, "max_fires", w.maxFires());
            timeout(w, schedule);
            return;
        }
        var inputs = batch.free();
        if (inputs.isEmpty()) {
            timeout(w, schedule);
            return;
        }
        var facts = facts(w, target, inputs);
        if (w.system() && target.agent() == null) {
            facts.put("outcome", "none");
            if ("member".equals(target.type())) {
                facts.put("outcome", "notified");
                if (!inbox.deliverWakeup(w.workspace(), target.id(), w.blockers() ? "blockers_done" : "children_done",
                        w.issue(), issue.title(), facts)) facts.put("outcome", "none");
            } else if (w.blockers()) facts.put("reason", "assignee_unavailable");
            acknowledge(w, inputs, facts);
            return;
        }
        if (w.system()) pending = receipts.queued(w);
        if (pending != null && "dispatched".equals(pending.status())) return;
        boolean enabled = !w.once() && schedule.enabled();
        Instant next = w.once() ? null : schedule.next();
        var evidence = WakeupEvidence.merge(w, instruction(w), pending, inputs);
        if (pending != null) {
            jdbc.sql(SQL.statement("ReplaceWakeupEvidence")).param("id", pending.id()).param("handoff_note", evidence.note())
                    .param("wakeup_evidence", evidence.value().toString(), Types.OTHER)
                    .query((rs, n) -> rs.getObject("id", UUID.class)).single();
            IssueWakeup.consume(jdbc, inputs, pending.id());
            if (!w.system()) advance(w, enabled, next, pending.id(), null);
            timeout(w, schedule);
            return;
        }
        if (receipts.self(w, target.agent(), inputs) || (w.blockers() && running(w, target.agent()))) {
            if (!w.system()) {
                if ("event".equals(w.kind()) && w.once() && w.condition() == null && !schedule.expired()) enabled = w.enabled();
                advance(w, enabled, next, null, null);
                timeout(w, schedule);
            }
            facts.put("outcome", "acknowledged");
            acknowledge(w, inputs, facts);
            return;
        }
        if (w.system()) attr = attribution(w, target.agent());
        if (attr == null) {
            facts.put("outcome", "none");
            facts.put("reason", "project_access_blocked");
            acknowledge(w, inputs, facts);
            return;
        }
        if (attr.originatorUserId() != null && jdbc.sql(SQL.statement("FindWaitingIssueRun"))
                .param("issue_id", w.issue()).param("agent_id", target.agent()).param("originator_user_id", attr.originatorUserId())
                .query(UUID.class).optional().isPresent()) {
            if (!w.system()) advance(w, w.enabled(), schedule.next(), null, null);
            timeout(w, schedule);
            return;
        }
        var chain = w.system() ? null : receipts.chain(w, inputs);
        boolean manual = inputs.stream().allMatch(r -> "wakeup.manual".equals(r.type()));
        if (!manual && !w.blockers() && "event".equals(w.kind())) {
            if (chain != null && chain.loop()) {
                pause(w, "loop", HOURLY_LIMIT);
                return;
            }
            if (jdbc.sql(SQL.statement("CountRecentWakeupTasks")).param("wakeup_id", w.id().toString())
                    .param("issue_id", w.issue()).param("since", Timestamp.from(now.minusSeconds(3600)))
                    .query(Integer.class).single() >= HOURLY_LIMIT) {
                pause(w, "rate", HOURLY_LIMIT);
                return;
            }
        }
        var context = object().put("wakeup_id", w.id().toString()).put("wakeup_revision", w.revision());
        context.set("wakeup_evidence", evidence.value());
        if (w.system()) context.put("wakeup_system", w.systemRule());
        else chain.ids().forEach(context.putArray("wakeup_chain")::add);
        String summary = w.system() ? (w.blockers() ? "Wakeup: blockers ended" : "Wakeup: sub-issues closed")
                : "Wakeup: " + TaskQueueService.truncateForSummary(w.instruction(), 160);
        var request = new IssueTaskEnqueueRequest(w.workspace(), w.issue(), target.agent(), issue.priority(),
                RunOrigin.DERIVED, w.creator(), w.comment(), List.of(), false, target.squad() != null,
                target.squad(), evidence.note(), null, null, false, false, null, null, false);
        var task = tasks.createWakeupTask(request, attr, summary, context.toString());
        IssueWakeup.consume(jdbc, inputs, task.id());
        advance(w, enabled, next, task.id(), null);
        timeout(w, schedule);
        count(w);
        if (!w.scheduled()) {
            if (w.system()) facts.put("outcome", "woke");
            facts.put("task_id", task.id());
            timeline.note(w, "wakeup_triggered", facts);
        }
        if (enabled && atLimit(w, fires + 1)) pause(w, "max_fires", w.maxFires());
    }

    private static Map<String, Object> facts(IssueWakeup w, Target target, List<Receipt> inputs) {
        var facts = WakeupTimeline.facts(w, inputs);
        if (w.system() && target.id() != null) {
            facts.put("target_type", target.type());
            facts.put("target_id", target.id());
        }
        return facts;
    }

    private void acknowledge(IssueWakeup w, List<Receipt> inputs, Map<String, ?> facts) {
        IssueWakeup.consume(jdbc, inputs, null);
        timeline.note(w, "wakeup_triggered", facts);
    }

    private boolean running(IssueWakeup w, UUID agent) {
        return jdbc.sql("""
                SELECT EXISTS(SELECT 1 FROM agent_task_queue WHERE issue_id=? AND agent_id=?
                AND status IN ('queued','deferred','dispatched','running','waiting_local_directory'))
                """).params(w.issue(), agent).query(Boolean.class).single();
    }

    private void advance(IssueWakeup w, boolean enabled, Instant next, UUID task, String error) {
        jdbc.sql(SQL.statement("AdvanceIssueWakeup")).param("id", w.id()).param("enabled", enabled)
                .param("next_fire_at", next == null ? null : next.atOffset(java.time.ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("last_task_id", task, Types.OTHER).param("last_error", error, Types.VARCHAR).update();
    }

    private void timeout(IssueWakeup w, Schedule schedule) {
        if (!schedule.expired()) return;
        jdbc.sql(SQL.statement("MarkWakeupTimedOut")).param("id", w.id()).update();
        timeline.note(w, "wakeup_timed_out", Map.of("woke", "event".equals(w.kind()) && "wake".equals(w.timeout())));
    }

    private boolean atLimit(IssueWakeup w, int count) {
        return w.enabled() && w.maxFires() != null && count >= w.maxFires();
    }

    private void count(IssueWakeup w) {
        jdbc.sql(SQL.statement("CountWakeupFires")).param("id", w.id()).update();
    }

    private void discard(IssueWakeup w) {
        jdbc.sql(SQL.statement("DiscardWakeupReceipts")).param("id", w.id()).update();
    }

    private void pause(IssueWakeup w, String reason, int limit) {
        boolean block = !"max_fires".equals(reason);
        jdbc.sql(SQL.statement("PauseIssueWakeup")).param("id", w.id()).param("paused_reason", reason)
                .param("block_runs", block).update();
        if (block) discard(w);
        timeline.note(w, "wakeup_paused", Map.of("reason", reason, "limit", limit));
    }
}
