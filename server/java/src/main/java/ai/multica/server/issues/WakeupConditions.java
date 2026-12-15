package ai.multica.server.issues;

import static ai.multica.server.issues.IssueWakeup.object;

import ai.multica.server.channels.GitHubSnapshotRefresh;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Types;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class WakeupConditions {
    private static final String HINT = """
            wakeup_id = ? AND processed_at IS NULL
            AND event_type NOT IN ('condition.met','wakeup.timeout','wakeup.manual')
            """;
    private static final String SNAPSHOTS_UNAVAILABLE = "PR checks cannot be evaluated: GitHub snapshot refresh is unavailable on this server; ask the server administrator to configure the GitHub App snapshot client";
    private final JdbcClient jdbc;
    private final IssueWorkflowSupport workflows;
    private final GitHubSnapshotRefresh snapshots;

    WakeupConditions(JdbcClient jdbc, IssueWorkflowSupport workflows, GitHubSnapshotRefresh snapshots) {
        this.jdbc = jdbc;
        this.workflows = workflows;
        this.snapshots = snapshots;
    }

    record Observation(String state, ObjectNode facts, String diagnostic) {
        Observation(String state, ObjectNode facts) {
            this(state, facts, null);
        }
        static Observation pending(String message) {
            return new Observation("", object(), "Condition pending: " + message);
        }
    }

    record Hints(boolean present, boolean onlyAdded, List<String> sources) {}

    Hints consumeHints(UUID id) {
        var hints = jdbc.sql("UPDATE issue_wakeup_receipt SET processed_at=now() WHERE " + HINT + " RETURNING *")
                .param(id).query(IssueWakeup.Receipt::read).list();
        boolean onlyAdded = !hints.isEmpty(), complete = true;
        List<String> sources = new ArrayList<>();
        for (var h : hints) {
            JsonNode p = h.payload();
            if (p.path("coalesced_count").asInt() <= 1 && !p.path("source_task_id").asText("").isBlank()) {
                sources.add(p.get("source_task_id").asText());
            } else if (!p.path("source_task_ids").isEmpty()) {
                p.path("source_task_ids").forEach(n -> sources.add(n.asText()));
            } else {
                complete = false;
            }
            if (!"children.changed".equals(h.type()) || p.path("changes").isEmpty()) onlyAdded = false;
            for (var change : p.path("changes")) {
                if (!Set.of("attached", "reopened").contains(change.asText())) onlyAdded = false;
            }
        }
        return new Hints(!hints.isEmpty(), onlyAdded, complete ? sources : List.of());
    }

    void baseline(IssueWakeup rule, Instant now) {
        var obs = evaluate(rule);
        saveDiagnostic(rule, obs);
        saveState(rule.id(), obs.state(), now.plusSeconds(30));
    }

    Instant poll(IssueWakeup w, Instant now) {
        Hints hints = consumeHints(w.id());
        if (!w.system() && !hints.present() && w.next() != null && w.next().isAfter(now)) return w.next();
        Observation obs = evaluate(w);
        if (!w.system()) saveDiagnostic(w, obs);
        String state = obs.state();
        if (w.blockers() && state.isEmpty()) {
            jdbc.sql(IssueWakeup.SQL.statement("DiscardWakeupReceipts")).param("id", w.id()).update();
        }
        if (!state.isEmpty() && newlyMet(w.state(), state)) {
            if (w.system() && hints.onlyAdded()) {
                // A close may have landed between claiming the hints and reading the current child state.
                if (jdbc.sql("SELECT EXISTS(SELECT 1 FROM issue_wakeup_receipt WHERE " + HINT + """
                        ) OR EXISTS (SELECT 1 FROM issue_child_event WHERE parent_id = ? AND processed_at IS NULL
                            AND kind NOT IN ('attached','reopened'))
                        """).params(w.id(), w.issue()).query(Boolean.class).single()) state = w.state();
            } else {
                ObjectNode facts = object().put("observed_at", now.truncatedTo(ChronoUnit.SECONDS).toString());
                facts.set("condition", w.publicCondition());
                facts.set("observed", obs.facts());
                if (!hints.sources().isEmpty()) hints.sources().forEach(facts.putArray("source_task_ids")::add);
                w.record(jdbc, "condition:" + WakeupEvidence.nano(now), "condition.met", facts);
            }
        }
        Instant next = w.system() ? null : now.plusSeconds(30);
        saveState(w.id(), state, next);
        return next;
    }

    void saveState(UUID id, String state, Instant next) {
        jdbc.sql(IssueWakeup.SQL.statement("SetWakeupConditionState")).param("id", id).param("condition_state", state)
                .param("next_fire_at", next == null ? null : next.atOffset(java.time.ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE).update();
    }

    private void saveDiagnostic(IssueWakeup w, Observation obs) {
        jdbc.sql("UPDATE issue_wakeup SET last_error=:error WHERE id=:id AND last_error IS DISTINCT FROM :error")
                .param("error", obs.diagnostic(), Types.VARCHAR).param("id", w.id()).update();
    }

    static boolean newlyMet(String previous, String current) {
        if (!current.startsWith("pr:")) return !current.equals(previous);
        var seen = new ArrayList<>(prKeys(previous));
        return prKeys(current).stream().anyMatch(key -> !seen.remove(key));
    }

    private static List<String> prKeys(String state) {
        return state.startsWith("pr:") && state.length() > 3 ? Arrays.asList(state.substring(3).split(",")) : List.of();
    }

    Observation evaluate(IssueWakeup w) {
        JsonNode c = w.condition();
        return switch (c.path("type").asText()) {
            case "blockers_done" -> blockers(w);
            case "children_done" -> {
                var children = children(w.workspace(), w.issue(), Set.of());
                yield c.path("each_stage").asBoolean() ? stages(children) : childrenDone(children, c);
            }
            case "issue_field" -> field(w);
            case "other_issue" -> otherIssue(w);
            case "pull_request" -> pullRequests(w);
            default -> throw new IllegalArgumentException("Unknown issue wakeup condition");
        };
    }

    private Observation field(IssueWakeup w) {
        JsonNode c = w.condition();
        String label = c.path("label_id").asText(), property = c.path("property_id").asText();
        return jdbc.sql("""
                SELECT status, COALESCE(assignee_type,''), COALESCE(assignee_id::text,''),
                    COALESCE(properties->(?::text),'null'::jsonb),
                    EXISTS(SELECT 1 FROM issue_to_label l WHERE l.issue_id=issue.id AND l.label_id::text=?)
                FROM issue WHERE id=? AND workspace_id=?
                """).params(property, label, w.issue(), w.workspace()).query((rs, i) -> {
                    String status = rs.getString(1), type = rs.getString(2), id = rs.getString(3);
                    return switch (c.path("field").asText()) {
                        case "status" -> new Observation(status.equals(c.path("value").asText()) ? "status:" + status : "",
                                object().put("status", status));
                        case "assignee" -> new Observation(type.equals(c.path("assignee_type").asText())
                                && id.equals(c.path("assignee_id").asText()) ? "assignee:" + type + ":" + id : "",
                                object().put("assignee_type", type).put("assignee_id", id));
                        case "label" -> new Observation(rs.getBoolean(5) ? "label" : "",
                                object().put("label_id", label).put("attached", rs.getBoolean(5)));
                        case "property" -> {
                            JsonNode value = IssueWakeup.parse(rs.getString(4));
                            yield new Observation(value.equals(c.path("value")) ? "property:" + WakeupEvidence.canonical(value) : "",
                                    object().put("property_id", property).set("value", value));
                        }
                        default -> throw new IllegalArgumentException("Unknown field");
                    };
                }).single();
    }

    private Observation otherIssue(IssueWakeup w) {
        JsonNode c = w.condition();
        UUID id = UUID.fromString(c.path("issue_id").asText());
        String status = jdbc.sql("SELECT status FROM issue WHERE id=? AND workspace_id=?").params(id, w.workspace())
                .query(String.class).optional().orElse(null);
        if (status == null) return new Observation("", object().put("deleted", true));
        String category = workflows.lifecycleCategory(w.workspace(), status);
        boolean matches = switch (c.path("state").asText()) {
            case "done" -> "done".equals(category);
            case "ended" -> "done".equals(category) || "closed".equals(category);
            case "in_review", "blocked" -> status.equals(c.path("state").asText());
            default -> false;
        };
        return new Observation(matches ? "issue:" + status : "", object().put("issue_id", id.toString()).put("status", status));
    }

    boolean blocked(UUID workspace, UUID issue) {
        return jdbc.sql("SELECT issue_has_open_blockers(?,?)").params(workspace, issue).query(Boolean.class).single();
    }

    private Observation blockers(IssueWakeup w) {
        // The private-project snapshot is retained when a dependency is removed or deleted.
        var list = jdbc.sql("""
                SELECT CASE WHEN COALESCE(p.visibility='private',(b.value->>'private')::boolean,false)
                    THEN jsonb_build_object('restricted',true,'status','ended')
                    ELSE (b.value-'private'-'project_id') || jsonb_build_object('status',COALESCE(i.status,'deleted'),
                        'removed',NOT EXISTS(SELECT 1 FROM effective_issue_blocker e WHERE e.workspace_id=:ws
                            AND e.issue_id=:issue AND e.blocker_issue_id=(b.value->>'id')::uuid)) END
                FROM jsonb_array_elements(COALESCE(:condition::jsonb->'blockers','[]'::jsonb)) b
                LEFT JOIN issue i ON i.id=(b.value->>'id')::uuid AND i.workspace_id=:ws
                JOIN issue owner ON owner.id=:issue AND owner.workspace_id=:ws
                LEFT JOIN project p ON p.id=COALESCE(i.project_id,(b.value->>'project_id')::uuid) AND p.workspace_id=:ws
                """).param("ws", w.workspace()).param("issue", w.issue()).param("condition", w.condition().toString())
                .query((rs, n) -> IssueWakeup.parse(rs.getString(1))).list();
        ObjectNode facts = object();
        facts.putArray("blockers").addAll(list);
        return new Observation(blocked(w.workspace(), w.issue()) ? "" : "ready", facts);
    }

    record Child(Integer stage, boolean closed, boolean cancelled, boolean backlog) {}

    String baselineChildren(UUID workspace, UUID parent, boolean retainPending) {
        Set<UUID> closing = retainPending
                ? new HashSet<>(jdbc.sql(IssueWakeup.SYSTEM_SQL.statement("ListUnprocessedClosedChildren"))
                        .param("parent_id", parent).query(UUID.class).list())
                : Set.of();
        return stages(children(workspace, parent, closing)).state();
    }

    private List<Child> children(UUID workspace, UUID parent, Set<UUID> closing) {
        Map<String, String> categories = new HashMap<>();
        return jdbc.sql("SELECT id,stage,status FROM issue WHERE workspace_id=? AND parent_issue_id=? ORDER BY id")
                .params(workspace, parent).query((rs, i) -> {
                    String status = rs.getString("status");
                    String category = closing.contains(rs.getObject("id", UUID.class)) ? ""
                            : categories.computeIfAbsent(status, key -> workflows.lifecycleCategory(workspace, key));
                    return new Child(rs.getObject("stage", Integer.class), Set.of("done", "closed").contains(category),
                            "closed".equals(category), "backlog".equals(status));
                }).list();
    }

    static Observation childrenDone(List<Child> children, JsonNode condition) {
        Integer stage = condition.hasNonNull("stage") ? condition.path("stage").asInt() : null;
        int total = 0, done = 0, inStage = 0;
        for (Child ch : children) {
            if (stage != null && (ch.stage() == null || ch.stage() > stage)) continue;
            if (stage != null && stage.equals(ch.stage())) inStage++;
            total++;
            if (ch.closed()) done++;
        }
        boolean met = total > 0 && done == total && (stage == null || inStage > 0);
        return new Observation(met ? "children:" + total : "", object().put("finished", done).put("total", total));
    }

    static Observation stages(List<Child> children) {
        ObjectNode facts = object();
        ArrayNode ordered = facts.putArray("stages");
        var counts = new TreeMap<Integer, ObjectNode>();
        Set<Integer> waiting = new HashSet<>();
        int closed = 0, cancelled = 0;
        for (Child ch : children) {
            int stage = ch.stage() == null ? 0 : ch.stage();
            var count = counts.computeIfAbsent(stage, k -> object().put("total", 0).put("closed", 0).put("cancelled", 0));
            count.put("total", count.path("total").asInt() + 1);
            if (ch.closed()) {
                closed++;
                count.put("closed", count.path("closed").asInt() + 1);
            } else if (ch.backlog()) waiting.add(stage);
            if (ch.cancelled()) {
                cancelled++;
                count.put("cancelled", count.path("cancelled").asInt() + 1);
            }
        }
        facts.put("total", children.size()).put("closed", closed).put("cancelled", cancelled);
        if (counts.containsKey(0)) facts.set("unstaged", counts.remove(0));
        Integer frontier = null, next = null;
        for (var entry : counts.entrySet()) {
            var count = entry.getValue();
            ordered.add(count.put("stage", entry.getKey()));
            if (next == null) {
                if (count.path("closed").asInt() == count.path("total").asInt()) frontier = entry.getKey();
                else next = entry.getKey();
            }
        }
        if (closed > 0 && closed == children.size()) return new Observation("all", facts.put("all", true));
        if (frontier != null && next != null && waiting.contains(next)) {
            return new Observation("stage:" + frontier, facts.put("stage", frontier).put("next_stage", next));
        }
        return new Observation("", facts);
    }

    private Observation pullRequests(IssueWakeup w) {
        String event = w.condition().path("event").asText();
        boolean checksEnabled = "merged".equals(event) || snapshots.enabled();
        List<String> previous = prKeys(w.state()), keys = new ArrayList<>();
        ObjectNode facts = object();
        ArrayNode prs = facts.putArray("pull_requests");
        var github = jdbc.sql("""
                SELECT pr.pr_number,pr.state,COALESCE(pr.snapshot_head_sha,''),COALESCE(pr.checks_rollup_state,''),
                    pr.head_sha,COALESCE(pr.api_mergeable,''),pr.id::text,
                    (SELECT count(*) FROM github_pull_request_check_run cr
                     WHERE cr.pr_id=pr.id AND cr.head_sha=pr.snapshot_head_sha)
                FROM github_pull_request pr JOIN issue_pull_request ipr ON ipr.pull_request_id=pr.id
                WHERE ipr.issue_id=?
                """).param(w.issue()).query((rs, i) -> {
                    int number = rs.getInt(1);
                    String state = rs.getString(2), head = rs.getString(3), checks = rs.getString(4);
                    String current = rs.getString(5), mergeable = rs.getString(6);
                    if ("merged".equals(event)) {
                        if ("merged".equals(state)) {
                            keys.add(Integer.toString(number));
                            prs.addObject().put("number", number).put("state", state);
                        }
                    } else if (checksEnabled && "checks_finished".equals(event)) {
                        if (head.isEmpty() || (!current.isEmpty() && !head.equals(current))) return true;
                        if (Set.of("SUCCESS", "FAILURE", "ERROR").contains(checks)) {
                            keys.add(number + "@" + head + ":" + checkKey(checks, rs.getLong(8)));
                            prs.addObject().put("number", number).put("head_sha", head)
                                    .put("checks", checks.toLowerCase(Locale.ROOT));
                        }
                    } else if (checksEnabled && "conflicts".equals(event) && Set.of("open", "draft").contains(state)) {
                        if (head.isEmpty() || !head.equals(current)) return true;
                        String key = rs.getString(7) + "@" + head + ":conflicting";
                        if ("CONFLICTING".equals(mergeable)
                                || (Set.of("", "UNKNOWN").contains(mergeable) && previous.contains(key))) {
                            keys.add(key);
                            prs.addObject().put("number", number).put("head_sha", head).put("mergeable", "conflicting");
                        }
                    }
                    return false;
                }).list();
        var vcs = jdbc.sql("""
                SELECT pr.id,pr.pr_number,pr.provider,pr.state,pr.head_sha,
                    count(*) FILTER (WHERE cs.state='failed'),count(*) FILTER (WHERE cs.state='pending'),count(cs.state)
                FROM vcs_pull_request pr JOIN issue_vcs_pull_request ipr ON ipr.pull_request_id=pr.id
                LEFT JOIN vcs_commit_status cs ON cs.connection_id=pr.connection_id AND cs.sha=pr.head_sha AND pr.head_sha<>''
                WHERE ipr.issue_id=? GROUP BY pr.id
                """).param(w.issue()).query((rs, i) -> {
                    String id = rs.getString(1), provider = rs.getString(3), state = rs.getString(4), head = rs.getString(5);
                    int number = rs.getInt(2);
                    if ("merged".equals(event) && "merged".equals(state)) {
                        keys.add("vcs:" + id);
                        prs.addObject().put("number", number).put("provider", provider).put("state", state);
                    } else if ("checks_finished".equals(event)) {
                        long total = rs.getLong(8);
                        String checks = rs.getLong(6) > 0 ? "FAILURE" : total > 0 && rs.getLong(7) == 0 ? "SUCCESS" : "";
                        if (!head.isEmpty() && !checks.isEmpty()) {
                            keys.add("vcs:" + id + "@" + head + ":" + checkKey(checks, total));
                            prs.addObject().put("number", number).put("provider", provider).put("head_sha", head)
                                    .put("checks", checks.toLowerCase(Locale.ROOT));
                        }
                    }
                    return id;
                }).list();
        if (keys.isEmpty()) {
            if (github.isEmpty() && vcs.isEmpty()) {
                if (!checksEnabled && (!"checks_finished".equals(event)
                        || !jdbc.sql("SELECT EXISTS(SELECT 1 FROM vcs_connection WHERE workspace_id=?)")
                                .param(w.workspace()).query(Boolean.class).single())) {
                    return Observation.pending(SNAPSHOTS_UNAVAILABLE);
                }
                return Observation.pending("No pull request is linked to this issue; link the PR to this issue (a parent issue's PR is not included), or wait for the linking webhook");
            }
            if (!checksEnabled && !github.isEmpty()) return Observation.pending(SNAPSHOTS_UNAVAILABLE);
            if ("conflicts".equals(event) && github.isEmpty()) {
                return Observation.pending("Merge conflicts can only be detected on GitHub pull requests; this issue links only self-hosted (Forgejo/Gitea/GitLab) pull requests");
            }
            if (github.contains(true)) {
                return Observation.pending("PR check snapshot is not available yet; inspect this issue's pull-requests snapshot_available field and ask the server administrator to check snapshot refresh if it persists");
            }
            return new Observation("", facts);
        }
        Collections.sort(keys);
        return new Observation("pr:" + String.join(",", keys), facts);
    }

    private static String checkKey(String checks, long total) {
        return "SUCCESS".equals(checks) ? checks + ":" + total : checks;
    }
}
