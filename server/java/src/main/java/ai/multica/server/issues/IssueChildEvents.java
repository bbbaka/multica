package ai.multica.server.issues;

import static ai.multica.server.issues.IssueWakeup.SYSTEM_SQL;
import static ai.multica.server.issues.IssueWakeupSupport.SYSTEM_RULE_CHILD_DONE;

import ai.multica.server.UuidV7;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** PostgreSQL records child changes in the writer's transaction. Both paths claim the same durable rows. */
@Component
final class IssueChildEvents {
    private static final Logger LOG = LoggerFactory.getLogger(IssueChildEvents.class);
    private final JdbcClient jdbc;
    private final TransactionTemplate claim;
    private final IssueDomainProjection projection;
    private final IssueWorkflowSupport workflows;
    private final WakeupConditions conditions;
    private final IssueWakeupDispatcher dispatcher;
    private volatile boolean backfilled;

    IssueChildEvents(JdbcClient jdbc, TransactionTemplate transactions, IssueDomainProjection projection,
            IssueWorkflowSupport workflows, WakeupConditions conditions, IssueWakeupDispatcher dispatcher) {
        this.jdbc = jdbc;
        this.claim = new TransactionTemplate(Objects.requireNonNull(transactions.getTransactionManager()));
        this.claim.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.projection = projection;
        this.workflows = workflows;
        this.conditions = conditions;
        this.dispatcher = dispatcher;
    }

    void ensure(IssueRow parent) {
        if (jdbc.sql(SYSTEM_SQL.statement("GetSystemWakeup")).param("issue_id", parent.id())
                .param("system_rule", SYSTEM_RULE_CHILD_DONE).query(IssueWakeup::read).optional().isPresent()) return;
        boolean enabled = jdbc.sql("""
                SELECT (settings->'system_wakeup_child_done') IS DISTINCT FROM 'false'::jsonb FROM workspace WHERE id=?
                """).param(parent.workspaceId()).query(Boolean.class).single();
        String baseline = conditions.baselineChildren(parent.workspaceId(), parent.id(), true);
        jdbc.sql(SYSTEM_SQL.statement("CreateSystemWakeup")).param("id", UuidV7.next())
                .param("workspace_id", parent.workspaceId()).param("issue_id", parent.id())
                .param("event_types", new SqlArrayValue("text", "issue.status_changed"))
                .param("condition", "{\"type\":\"children_done\",\"each_stage\":true}", Types.OTHER)
                .param("condition_state", baseline).param("enabled", enabled).param("system_rule", SYSTEM_RULE_CHILD_DONE)
                .query(IssueWakeup::read).optional();
    }

    private record Change(UUID id, UUID workspace, String kind, UUID source) {}

    void process(UUID workspace, UUID parent) {
        List<IssueWakeup> rules = claim.execute(tx -> {
            var changes = jdbc.sql(SYSTEM_SQL.statement("ClaimChildEvents")).param("parent_id", parent)
                    .query((rs, i) -> new Change(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                            rs.getString("kind"), rs.getObject("source_task_id", UUID.class))).list();
            if (changes.isEmpty()) return List.of();
            if (workspace != null && !changes.getFirst().workspace().equals(workspace)) {
                tx.setRollbackOnly();
                return List.of();
            }
            var issue = projection.loadRawIssueInWorkspace(changes.getFirst().workspace(), parent);
            List<IssueWakeup> targets = List.of();
            if (issue != null && !workflows.isTerminalStatus(issue.workspaceId(), issue.status())) {
                ensure(issue);
                targets = jdbc.sql(SYSTEM_SQL.statement("ListChildConditionWakeups")).param("issue_id", parent)
                        .query(IssueWakeup::read).list();
                var kinds = new LinkedHashSet<String>();
                var sources = new ArrayList<UUID>();
                boolean complete = true;
                for (var change : changes) {
                    kinds.add(change.kind());
                    if ("attached".equals(change.kind()) || "reopened".equals(change.kind())) continue;
                    if (change.source() != null) sources.add(change.source());
                    else complete = false;
                }
                var hint = IssueWakeup.object();
                kinds.forEach(hint.putArray("changes")::add);
                if (complete && !sources.isEmpty()) sources.stream().map(UUID::toString).forEach(hint.putArray("source_task_ids")::add);
                String key = "children:" + changes.getLast().id();
                for (var rule : targets) rule.record(jdbc, key, "children.changed", hint);
            }
            jdbc.sql(SYSTEM_SQL.statement("FinishChildEvents"))
                    .param("ids", new SqlArrayValue("uuid", changes.stream().map(Change::id).toArray())).update();
            return targets;
        });
        // User subscriptions run first so the system rule can join the resulting run.
        rules.forEach(dispatcher::immediate);
    }

    int sweep(UUID scope) {
        if (!backfilled || scope != null) {
            try {
                String sql = SYSTEM_SQL.statement("ListParentsWithoutSystemWakeup");
                if (scope != null) sql = sql.replace("WHERE NOT EXISTS", "WHERE p.workspace_id=:ws AND NOT EXISTS");
                var stmt = jdbc.sql(sql).param("system_rule", SYSTEM_RULE_CHILD_DONE).param("page_limit", 200);
                if (scope != null) stmt.param("ws", scope);
                var parents = stmt.query(projection::readIssueRow).list();
                for (var p : parents) claim.executeWithoutResult(tx -> ensure(p));
                if (scope == null && parents.isEmpty()) backfilled = true;
            } catch (RuntimeException e) {
                LOG.warn("Child rule backfill deferred", e);
            }
        }
        String sql = SYSTEM_SQL.statement("ListStaleChildEventParents");
        if (scope != null) sql = sql.replace("WHERE processed_at", "WHERE workspace_id=:ws AND processed_at");
        var stmt = jdbc.sql(sql);
        if (scope != null) stmt.param("ws", scope);
        var ids = stmt.query(UUID.class).list();
        List<RuntimeException> failures = new ArrayList<>();
        for (var parent : ids) {
            try {
                process(scope, parent);
            } catch (RuntimeException e) {
                failures.add(e);
            }
        }
        if (scope == null) jdbc.sql(SYSTEM_SQL.statement("DeleteProcessedChildEvents"))
                .param("cutoff", Timestamp.from(Instant.now().minus(Duration.ofDays(7)))).update();
        if (!failures.isEmpty()) {
            var error = new IllegalStateException("Failed to process " + failures.size() + " child event groups");
            failures.forEach(error::addSuppressed);
            throw error;
        }
        return ids.size();
    }
}
