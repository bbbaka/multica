package ai.multica.server.chat;

import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Observations are scoped to the workspace and must be authorized before dispatch and delivery. */
@Component
final class ChatWakeupConditions {
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final ChatAccessSupport access;

    ChatWakeupConditions(JdbcClient jdbc, ObjectMapper json, ChatAccessSupport access) {
        this.jdbc = jdbc;
        this.json = json;
        this.access = access;
    }

    record Observation(boolean met, String fingerprint, Map<String, Object> data, String pending) {
        static Observation pending(String error) {
            return new Observation(false, "", Map.of(), error);
        }

        static Observation result(boolean met, String state, Map<String, Object> data) {
            return new Observation(met, met ? state : "", data, null);
        }
    }

    JsonNode parse(String condition) {
        if (condition == null) return null;
        try {
            return json.readTree(condition);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid stored chat wakeup condition", e);
        }
    }

    boolean visible(UUID workspace, UUID requester, UUID owner, JsonNode c) {
        if (c == null) return true;
        return switch (c.path("type").asText()) {
            case "issue", "issue_reply", "children_done" ->
                issueVisible(workspace, requester, owner, UUID.fromString(c.path("issue_id").asText()), false);
            case "run" -> runVisible(workspace, requester, owner, UUID.fromString(c.path("task_id").asText()));
            case "pull_request" -> true;
            default -> false;
        };
    }

    private boolean runVisible(UUID workspace, UUID requester, UUID owner, UUID task) {
        record Source(UUID issue, UUID session, UUID autopilot, UUID project, String context) {}
        var source = jdbc.sql("""
                SELECT t.issue_id, t.chat_session_id, t.autopilot_run_id, p.project_id, t.context
                FROM agent_task_queue t JOIN agent a ON a.id=t.agent_id
                LEFT JOIN autopilot_run r ON r.id=t.autopilot_run_id
                LEFT JOIN autopilot p ON p.id=r.autopilot_id AND p.workspace_id=a.workspace_id
                WHERE t.id=? AND a.workspace_id=?
                """).params(task, workspace)
                .query((rs, i) -> new Source(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                        rs.getObject(3, UUID.class), rs.getObject(4, UUID.class), rs.getString(5)))
                .optional().orElse(null);
        if (source == null || source.session() != null && source.issue() == null) return true;
        if (source.issue() != null) return issueVisible(workspace, requester, owner, source.issue(), true);
        if (source.autopilot() != null) return visibleProject(workspace, requester, owner, source.project());
        JsonNode context = parse(source.context());
        if (context == null || !"quick_create".equals(context.path("type").asText())) return true;
        UUID parent = ReadContext.parseId(context.path("parent_issue_id").asText());
        UUID project = ReadContext.parseId(context.path("project_id").asText());
        return visibleProject(workspace, requester, owner, project)
                && (parent == null || issueVisible(workspace, requester, owner, parent, false));
    }

    private boolean issueVisible(UUID workspace, UUID requester, UUID owner, UUID issue, boolean requireIssue) {
        record Project(UUID id) {}
        Project project = jdbc.sql("SELECT project_id FROM issue WHERE id=? AND workspace_id=?")
                .params(issue, workspace).query((rs, i) -> new Project(rs.getObject(1, UUID.class)))
                .optional().orElse(null);
        return project == null ? !requireIssue : visibleProject(workspace, requester, owner, project.id());
    }

    private boolean visibleProject(UUID workspace, UUID requester, UUID owner, UUID project) {
        if (project == null) return true;
        return !jdbc.sql("SELECT EXISTS(SELECT 1 FROM project WHERE id=? AND workspace_id=? AND visibility='private')")
                .params(project, workspace).query(Boolean.class).single()
                || (access.userCanSeePrivateProject(workspace, project, requester)
                    && (owner == null || access.userCanSeePrivateProject(workspace, project, owner)));
    }

    Observation evaluate(UUID workspace, JsonNode c) {
        return switch (c.path("type").asText()) {
            case "issue" -> issue(workspace, c);
            case "children_done" -> children(workspace, c);
            case "run" -> run(workspace, c);
            case "issue_reply" -> reply(workspace, c);
            case "pull_request" -> pullRequest(workspace, c);
            default -> throw new IllegalArgumentException("Unknown chat wakeup condition");
        };
    }

    private Observation issue(UUID workspace, JsonNode c) {
        String issue = c.path("identifier").asText();
        return jdbc.sql("""
                SELECT status, issue_effective_status(workspace_id, status)
                FROM issue WHERE id=? AND workspace_id=?
                """).params(UUID.fromString(c.path("issue_id").asText()), workspace)
                .query((rs, i) -> {
                    String status = rs.getString(1);
                    String effective = rs.getString(2);
                    String state = c.path("state").asText();
                    boolean met = c.hasNonNull("status") ? status.equals(c.path("status").asText()) : switch (state) {
                        case "done" -> effective.equals("done");
                        case "ended" -> Set.of("done", "cancelled").contains(effective);
                        case "in_review", "blocked" -> status.equals(state);
                        default -> false;
                    };
                    return Observation.result(met, "status:" + status, Map.of("issue", issue, "status", status));
                }).optional().orElseGet(() -> Observation.result(true, "deleted", Map.of("issue", issue, "deleted", true)));
    }

    private Observation children(UUID workspace, JsonNode c) {
        Integer stage = c.hasNonNull("stage") ? c.path("stage").asInt() : null;
        return jdbc.sql("""
                SELECT count(*) AS total,
                       count(*) FILTER (WHERE issue_effective_status(workspace_id, status) IN ('done','cancelled')) AS done,
                       count(*) FILTER (WHERE stage=:stage) AS at_stage
                FROM issue WHERE parent_issue_id=:parent AND workspace_id=:workspace
                  AND (:stage::integer IS NULL OR stage<=:stage)
                """).param("stage", stage, java.sql.Types.INTEGER).param("workspace", workspace)
                .param("parent", UUID.fromString(c.path("issue_id").asText()))
                .query((rs, i) -> {
                    int total = rs.getInt("total"), done = rs.getInt("done");
                    boolean met = total > 0 && total == done && (stage == null || rs.getInt("at_stage") > 0);
                    return Observation.result(met, "children:" + total, Map.of("issue", c.path("identifier").asText(),
                            "finished", done, "total", total));
                }).single();
    }

    private Observation run(UUID workspace, JsonNode c) {
        String task = c.path("task_id").asText();
        return jdbc.sql("""
                SELECT t.status, t.issue_id FROM agent_task_queue t JOIN agent a ON a.id=t.agent_id
                WHERE t.id=? AND a.workspace_id=?
                """).params(UUID.fromString(task), workspace)
                .query((rs, i) -> {
                    String status = rs.getString(1), issue = rs.getString(2);
                    Map<String, Object> data = new HashMap<>(Map.of("run", task, "status", status));
                    if (issue != null) data.put("issue_id", issue);
                    return Observation.result(terminal(status), "run:" + status, data);
                }).optional().orElseGet(() -> Observation.result(true, "deleted", Map.of("run", task, "deleted", true)));
    }

    static boolean terminal(String status) {
        return Set.of("completed", "failed", "cancelled").contains(status);
    }

    private Observation reply(UUID workspace, JsonNode c) {
        return jdbc.sql("""
                SELECT c.id, COALESCE(u.name,''), left(c.content,500)
                FROM comment c LEFT JOIN "user" u ON u.id=c.author_id
                WHERE c.issue_id=:issue AND c.workspace_id=:workspace AND c.deleted_at IS NULL
                  AND c.author_type='member' AND c.created_at>:since AND (:author='' OR c.author_id::text=:author)
                ORDER BY c.created_at ASC LIMIT 1
                """).param("issue", UUID.fromString(c.path("issue_id").asText())).param("workspace", workspace)
                .param("since", OffsetDateTime.parse(c.path("since").asText())).param("author", c.path("author_id").asText(""))
                .query((rs, i) -> Observation.result(true, "comment:" + rs.getString(1),
                        Map.of("issue", c.path("identifier").asText(), "comment_id", rs.getString(1),
                                "author", rs.getString(2), "excerpt", rs.getString(3))))
                .optional().orElseGet(() -> Observation.pending(null));
    }

    private Observation pullRequest(UUID workspace, JsonNode c) {
        String repo = c.path("repo").asText();
        String[] parts = repo.split("/", 2);
        int number = c.path("number").asInt();
        return jdbc.sql("""
                SELECT state, head_sha, snapshot_head_sha, COALESCE(checks_rollup_state,''), html_url, title,
                       (SELECT count(*) FROM github_pull_request_check_run cr
                        WHERE cr.pr_id=pr.id AND cr.head_sha=pr.snapshot_head_sha)
                FROM github_pull_request pr
                WHERE workspace_id=? AND lower(repo_owner)=lower(?) AND lower(repo_name)=lower(?) AND pr_number=?
                ORDER BY updated_at DESC LIMIT 1
                """).params(workspace, parts[0], parts[1], number)
                .query((rs, i) -> {
                    String state = rs.getString(1), head = rs.getString(2), snapshot = rs.getString(3);
                    Map<String, Object> data = new HashMap<>(Map.of("pull_request", repo + "#" + number,
                            "title", rs.getString(6), "url", rs.getString(5), "state", state));
                    if (!"checks_finished".equals(c.path("event").asText())) {
                        boolean met = "merged".equals(state)
                                || ("closed".equals(state) && "closed".equals(c.path("event").asText()));
                        return Observation.result(met, "pr:" + state, data);
                    }
                    if (snapshot == null || snapshot.isEmpty() || !snapshot.equals(head)) {
                        return Observation.pending("Waiting for a check snapshot of the pull request's current head");
                    }
                    String checks = rs.getString(4);
                    data.put("head_sha", head);
                    data.put("checks", checks.toLowerCase(Locale.ROOT));
                    String key = "SUCCESS".equals(checks) ? checks + ":" + rs.getLong(7) : checks;
                    boolean finished = Set.of("SUCCESS", "FAILURE", "ERROR").contains(checks);
                    return Observation.result(finished, "checks:" + head + ":" + key, data);
                }).optional().orElseGet(() -> Observation.pending(
                        "The pull request is no longer mirrored in this workspace; check the GitHub integration"));
    }
}
