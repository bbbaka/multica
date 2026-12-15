package ai.multica.server.issues;

import static ai.multica.server.issues.IssueWakeup.SQL;

import ai.multica.server.issues.IssueWakeup.Receipt;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;

@Component
final class WakeupReceipts {
    private final JdbcClient jdbc;

    WakeupReceipts(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    record Taken(UUID task, UUID agent, List<Receipt> inputs) {}
    record Batch(List<Receipt> free, List<Taken> taken) {}
    record Chain(List<String> ids, boolean loop) {}

    private List<Receipt> pending(IssueWakeup w) {
        return jdbc.sql(SQL.statement("ListPendingWakeupReceipts")).param("wakeup_id", w.id())
                .param("revision", w.revision()).query(Receipt::read).list();
    }

    TaskRecord queued(IssueWakeup w) {
        return jdbc.sql(SQL.statement("FindPendingWakeupTask")).param("wakeup_id", w.id().toString())
                .query((rs, n) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
    }

    private void release(List<UUID> ids) {
        if (!ids.isEmpty()) jdbc.sql(SQL.statement("ReleaseWakeupReceipts"))
                .param("ids", new SqlArrayValue("uuid", ids.toArray())).update();
    }

    /** A claim reserves evidence. It counts as consumed only after its task actually starts. */
    Batch settle(IssueWakeup w) {
        var pending = pending(w);
        Map<UUID, List<Receipt>> held = new LinkedHashMap<>();
        pending.stream().filter(r -> r.task() != null)
                .forEach(r -> held.computeIfAbsent(r.task(), ignored -> new ArrayList<>()).add(r));
        Set<UUID> released = new HashSet<>();
        List<Taken> taken = new ArrayList<>();
        for (var e : held.entrySet()) {
            var task = jdbc.sql("SELECT * FROM agent_task_queue WHERE id=? AND issue_id=?")
                    .params(e.getKey(), w.issue()).query((rs, n) -> TaskRecord.fromResultSet(rs)).optional().orElse(null);
            if (task != null && (task.startedAt() != null || "running".equals(task.status()))) {
                taken.add(new Taken(task.id(), task.agentId(), e.getValue()));
            } else if (task == null || Set.of("completed", "cancelled", "failed").contains(task.status())) {
                release(e.getValue().stream().map(Receipt::id).toList());
                released.add(e.getKey());
            }
        }
        return new Batch(pending.stream().filter(r -> r.task() == null || released.contains(r.task())).toList(), taken);
    }

    boolean self(IssueWakeup w, UUID agent, List<Receipt> inputs) {
        if (inputs.isEmpty()) return false;
        Set<UUID> causes = new HashSet<>();
        for (var input : inputs) {
            JsonNode p = input.payload();
            if ("condition.met".equals(input.type())) {
                if (!w.system() && (w.source() == null || !jdbc.sql("""
                        SELECT EXISTS(SELECT 1 FROM agent_task_queue WHERE id=? AND agent_id=?)
                        """).params(w.source(), agent).query(Boolean.class).single())) return false;
                if (p.path("source_task_ids").isEmpty()) return false;
                for (var source : p.path("source_task_ids")) {
                    UUID id = uuid(source);
                    if (id == null) return false;
                    causes.add(id);
                }
            } else if (input.type().startsWith("task.") || Set.of("time.due", "wakeup.manual", "wakeup.timeout")
                    .contains(input.type())) return false;
            else {
                if ("agent".equals(w.actorType()) && agent.equals(w.actorId())) return false;
                String actor = p.path("actor_type").asText(), id = p.path("actor_id").asText();
                if (actor.isBlank() && p.hasNonNull("agent_id")) {
                    actor = "agent";
                    id = p.path("agent_id").asText();
                }
                if (p.path("coalesced_count").asInt() > 1 || !"agent".equals(actor) || !agent.toString().equals(id)) {
                    return false;
                }
            }
        }
        return causes.isEmpty() || jdbc.sql(SQL.statement("CountActiveIssueRunsOfAgent"))
                .param("agent_id", agent).param("issue_id", w.issue())
                .param("ids", new SqlArrayValue("uuid", causes.toArray())).query(Integer.class).single() == causes.size();
    }

    static UUID uuid(JsonNode node) {
        try {
            return UUID.fromString(node.asText());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    Chain chain(IssueWakeup w, List<Receipt> inputs) {
        Set<UUID> sources = new HashSet<>();
        for (var input : inputs) {
            for (String field : List.of("source_task_id", "task_id")) {
                UUID source = uuid(input.payload().path(field));
                if (source != null) sources.add(source);
            }
        }
        String id = w.id().toString();
        List<String> upstream = new ArrayList<>();
        if (!sources.isEmpty()) {
            var candidates = jdbc.sql(SQL.statement("ListWakeupChains")).param("ids", new SqlArrayValue("uuid", sources.toArray()))
                    .query((rs, n) -> {
                        List<String> chain = new ArrayList<>();
                        IssueWakeup.parse(rs.getString("chain")).forEach(entry -> chain.add(entry.asText()));
                        String last = rs.getString("wakeup_id");
                        if (!last.isEmpty() && (chain.isEmpty() || !last.equals(chain.getLast()))) chain.add(last);
                        return chain;
                    }).list();
            for (List<String> candidate : candidates) {
                int diff = Collections.frequency(candidate, id) - Collections.frequency(upstream, id);
                if (diff > 0 || (diff == 0 && candidate.size() > upstream.size())) upstream = candidate;
            }
        }
        if (Collections.frequency(upstream, id) >= 2) return new Chain(upstream, true);
        upstream.add(id);
        return new Chain(tail(upstream), false);
    }

    private static List<String> tail(List<String> chain) {
        return chain.subList(Math.max(0, chain.size() - 32), chain.size());
    }

    JsonNode join(TaskRecord task, Function<IssueWakeup, String> allowedInstruction) {
        JsonNode initial = IssueWakeup.parse(task.contextJson());
        var context = initial instanceof ObjectNode node ? node : IssueWakeup.object();
        Map<UUID, JsonNode> rules = new LinkedHashMap<>();
        for (JsonNode previous : context.path("wakeup_joined")) {
            UUID id = uuid(previous.path("wakeup_id"));
            if (id != null) rules.put(id, previous);
        }
        jdbc.sql(SQL.statement("ListWaitingWakeups")).param("issue_id", task.issueId()).param("agent_id", task.agentId())
                .query(UUID.class).list().forEach(id -> rules.putIfAbsent(id, null));
        if (rules.isEmpty() && !context.has("wakeup_joined")) return null;
        var joined = context.arrayNode();
        List<String> chain = new ArrayList<>();
        context.path("wakeup_chain").forEach(n -> chain.add(n.asText()));
        for (var e : rules.entrySet()) {
            var rule = jdbc.sql(SQL.statement("TryLockIssueWakeup")).param("id", e.getKey())
                    .query(IssueWakeup::read).optional().orElse(null);
            if (rule == null) {
                if (e.getValue() != null && jdbc.sql("SELECT EXISTS(SELECT 1 FROM issue_wakeup WHERE id=?)")
                        .param(e.getKey()).query(Boolean.class).single()) joined.add(e.getValue());
                continue;
            }
            var available = pending(rule).stream().filter(r -> r.task() == null || task.id().equals(r.task()))
                    .filter(r -> rule.condition() == null || Set.of("condition.met", "wakeup.timeout", "wakeup.manual").contains(r.type()))
                    .toList();
            var held = available.stream().filter(r -> r.task() != null).map(Receipt::id).toList();
            String instruction = null;
            if (!available.isEmpty() && rule.disabled() == null && task.issueId().equals(rule.issue()) && queued(rule) == null) {
                instruction = allowedInstruction.apply(rule);
            }
            if (instruction == null || self(rule, task.agentId(), available)) {
                release(held);
                continue;
            }
            var causes = chain(rule, available);
            if (causes.loop()) {
                release(held);
                continue;
            }
            var free = available.stream().filter(r -> r.task() == null).map(Receipt::id).toArray();
            if (free.length > 0) jdbc.sql(SQL.statement("ReserveWakeupReceipts"))
                    .param("task_id", task.id()).param("ids", new SqlArrayValue("uuid", free)).update();
            var entry = joined.addObject().put("wakeup_id", rule.id().toString()).put("wakeup_revision", rule.revision())
                    .put("note", WakeupEvidence.joined(rule, instruction, available));
            if (e.getValue() == null || e.getValue().path("wakeup_revision").asLong() != rule.revision()
                    || !e.getValue().path("note").equals(entry.get("note"))) chain.addAll(causes.ids());
            else joined.set(joined.size() - 1, e.getValue());
        }
        if (joined.equals(context.path("wakeup_joined")) || (joined.isEmpty() && !context.has("wakeup_joined"))) return null;
        context.set("wakeup_joined", joined);
        if (!chain.isEmpty()) tail(chain).forEach(context.putArray("wakeup_chain")::add);
        return jdbc.sql(SQL.statement("SetClaimedTaskContext")).param("context", context.toString())
                .param("id", task.id()).param("dispatched_at", Timestamp.from(task.dispatchedAt()))
                .query((rs, i) -> IssueWakeup.parse(rs.getString("context"))).single();
    }
}
