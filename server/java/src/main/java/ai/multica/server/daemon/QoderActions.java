package ai.multica.server.daemon;

import ai.multica.server.daemon.QoderJournal.Run;
import ai.multica.server.daemon.QoderSession.Rejected;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Translate structured final replies into task-scoped Multica actions. */
final class QoderActions {
    private static final Set<String> PRIORITY = Set.of("urgent", "high", "medium", "low");
    private static final Pattern OUTCOME = Pattern.compile(
            "(?im)^\\s*\\**OUTCOME\\**\\s*:\\s*\\**\\s*(action|no_action|failed)\\b.*$");
    private static final Pattern REASON = Pattern.compile("(?im)^\\s*\\**REASON\\**\\s*:\\s*\\**\\s*(.*)$");
    private static final Pattern MENTION = Pattern.compile(
            "\\[@?(.+?)\\]\\(mention://(member|agent|squad|issue|all)/([0-9a-fA-F-]+|all)\\)");
    private static final String UNCERTAIN_COMMENT = "squad leader comment delivery could not be confirmed; "
            + "check the issue comments before retrying, because members may already be running";
    private static final String UNCERTAIN_EVALUATION = "squad evaluation delivery could not be confirmed; "
            + "check the issue activity before retrying and do not repeat the delegation";
    private final QoderSession session;
    private final ObjectMapper json;

    QoderActions(QoderSession session, ObjectMapper json) {
        this.session = session;
        this.json = json;
    }

    void quickIssue(Run run) {
        var quick = run.quickCreate;
        if (quick == null || quick.path("created").asBoolean()) return;
        boolean submitted = quick.path("submitted").asBoolean();
        if (run.taskToken.isEmpty()) {
            throw new Rejected(submitted
                    ? "the Qoder bridge restarted while creating the issue; check whether it was created before retrying quick-create"
                    : "the Qoder bridge restarted before the issue was created; retry quick-create");
        }
        int start = run.output.indexOf('{');
        int end = run.output.lastIndexOf('}');
        String invalid = "the Qoder agent did not return an issue draft";
        if (start < 0 || end < start) throw new Rejected(invalid);
        JsonNode draft;
        try {
            draft = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(run.output.substring(start, end + 1));
        } catch (JsonProcessingException e) {
            throw new Rejected(invalid);
        }
        for (String field : List.of("title", "description", "priority")) {
            if (draft.hasNonNull(field) && !draft.path(field).isTextual()) throw new Rejected(invalid);
        }
        String title = draft.path("title").asText("").strip();
        if (title.isEmpty()) throw new Rejected("the Qoder agent returned an issue draft without a title");
        var body = JsonNodeFactory.instance.objectNode().put("title", title)
                .put("description", draft.path("description").asText(""))
                .put("origin_type", "quick_create").put("origin_id", run.taskId);
        String priority = draft.path("priority").asText("");
        if (PRIORITY.contains(priority)) body.put("priority", priority);
        for (String field : List.of("priority", "due_date", "project_id", "parent_issue_id", "assignee_type", "assignee_id")) {
            if (!quick.path(field).asText("").isEmpty()) body.set(field, quick.get(field));
        }
        if (!quick.path("attachment_ids").isEmpty()) body.set("attachment_ids", quick.get("attachment_ids"));
        quick.put("submitted", true);
        session.persist();
        try {
            var result = session.local.withToken(run.taskToken).post("/api/issues", body);
            run.output = "Created issue " + result.path("identifier").asText("") + ": " + title;
        } catch (QoderApi.Failure error) {
            if (submitted && error.status == 409 && "active_duplicate_issue".equals(error.code)) {
                run.output = "Created issue: " + title;
            } else if (error.rejected()) {
                throw new Rejected("Multica rejected the issue: " + error.getMessage());
            } else {
                throw error;
            }
        }
        quick.put("created", true);
        session.persist();
    }

    record Decision(String outcome, String reason, String comment) {}

    static Decision decision(String text) {
        var match = OUTCOME.matcher(text);
        if (!match.find()) return new Decision("action", "", text.strip());
        String outcome = match.group(1).toLowerCase(Locale.ROOT);
        String rest = text.substring(match.end());
        String reason = "";
        var line = REASON.matcher(rest);
        if (line.find() && rest.substring(0, line.start()).isBlank()) {
            reason = line.group(1).replaceAll("^\\*+|\\*+$", "").strip();
            rest = rest.substring(line.end());
        }
        return new Decision(outcome, reason, "no_action".equals(outcome) ? "" : rest.strip());
    }

    void leader(Run run) {
        var leader = run.leader;
        if (leader == null || leader.path("recorded").asBoolean()) return;
        boolean submitted = leader.path("comment_submitted").asBoolean();
        boolean commented = leader.path("commented").asBoolean();
        if (run.taskToken.isEmpty()) {
            throw new Rejected(submitted || commented
                    ? "the bridge restarted during squad leader delivery; check the issue comments and activity before retrying, "
                            + "because members may already be running"
                    : "the bridge restarted before the squad leader turn was delivered; trigger the leader again");
        }
        var api = session.local.withToken(run.taskToken);
        var decision = decision(run.output);
        String path = "/api/issues/" + QoderApi.segment(leader.path("issue_id").asText());
        if ("action".equals(decision.outcome()) && decision.comment().isEmpty() && run.failure.isEmpty()) {
            run.failure = "the squad leader reported action without a delegation comment";
        }
        if (submitted && !commented && run.failure.isEmpty()) run.failure = UNCERTAIN_COMMENT;
        if (!commented && !decision.comment().isEmpty() && run.failure.isEmpty()) {
            var body = JsonNodeFactory.instance.objectNode().put("content", decision.comment()).put("type", "comment");
            String parent = leader.path("trigger_comment_id").asText("");
            if (!parent.isEmpty()) body.put("parent_id", parent);
            leader.put("comment_submitted", true);
            session.persist();
            try {
                var result = api.post(path + "/comments", body);
                leader.put("commented", true);
                run.failure = blocked(decision.comment(), result.path("trigger_outcomes"));
            } catch (QoderApi.Failure error) {
                if (error.status == 429) {
                    leader.put("comment_submitted", false);
                    session.persist();
                    throw error;
                }
                run.failure = error.rejected() ? "Multica rejected the squad leader comment: " + error.getMessage()
                        : UNCERTAIN_COMMENT;
            }
            session.persist();
        }
        String outcome = run.failure.isEmpty() ? decision.outcome() : "failed";
        String reason = run.failure.isEmpty() ? decision.reason() : run.failure;
        if (reason.isEmpty()) reason = "Recorded by the Qoder Cloud Agents bridge (" + outcome + ")";
        if (leader.path("evaluation_submitted").asBoolean()) throw new Rejected(UNCERTAIN_EVALUATION);
        leader.put("evaluation_submitted", true);
        session.persist();
        try {
            api.post(path + "/squad-evaluated", Map.of("outcome", outcome, "reason", reason));
        } catch (QoderApi.Failure error) {
            if (error.status == 429) {
                leader.put("evaluation_submitted", false);
                session.persist();
                throw error;
            }
            String detail = error.rejected() ? "Multica rejected the squad leader evaluation: " + error.getMessage()
                    : UNCERTAIN_EVALUATION;
            throw new Rejected(run.failure.isEmpty() ? detail : run.failure + "; " + detail);
        }
        leader.put("recorded", true);
        if ("failed".equals(outcome)) run.reject(reason);
        session.persist();
    }

    private static String blocked(String comment, JsonNode targets) {
        Map<String, String> names = new HashMap<>();
        var mention = MENTION.matcher(comment);
        while (mention.find()) {
            names.put(mention.group(2) + ":" + mention.group(3).toLowerCase(Locale.ROOT), mention.group(1).strip());
        }
        List<String> blocked = new ArrayList<>();
        for (var target : targets) {
            if (!"blocked".equals(target.path("status").asText())) continue;
            String id = target.path("target_id").asText("");
            String name = names.get(target.path("target_type").asText() + ":" + id.toLowerCase(Locale.ROOT));
            String label = name == null || name.isEmpty() ? id : name + " [" + id + "]";
            blocked.add(label + " (" + target.path("reason_code").asText("") + ")");
        }
        return blocked.isEmpty() ? "" : "squad delegation blocked for " + String.join(", ", blocked)
                + "; other targets may already be running, so do not repeat the delegation";
    }
}
