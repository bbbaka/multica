package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.events.MentionParser;
import ai.multica.server.events.MentionParser.Mention;
import ai.multica.server.issues.IssueDomainProjection.CommentRow;
import ai.multica.server.issues.IssueDomainProjection.CommentTriggerOutcome;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.AgentRuntimeReadiness.Verdict;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
final class TriggerNotices {
    private static final Logger LOG = LoggerFactory.getLogger(TriggerNotices.class);
    private static final SqlcQueries COMMENT = SqlcQueries.load("comment.sql");
    private static final String LOCK_PARENT = COMMENT.statement("LockLiveComment");
    private static final String CREATE = COMMENT.statement("CreateComment");
    private static final UUID SYSTEM = new UUID(0, 0);
    private static final DateTimeFormatter SUBMITTED = DateTimeFormatter
            .ofPattern("MMM d, uuuu 'at' HH:mm:ss z", Locale.US).withZone(ZoneId.of("UTC"));
    private static final String PRIVATE = template("private");
    private static final String UNUSABLE = template("unusable");
    private static final String REPAIR = template("repair");
    private static final String PROFILE = template("profile");
    private static final String TRUNCATED = "\n\n… (truncated)";

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final IssueDomainProjection projection;
    private final IssueActorSupport actors;

    TriggerNotices(JdbcClient jdbc, TransactionTemplate transactions, IssueDomainProjection projection,
            IssueActorSupport actors) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.projection = projection;
        this.actors = actors;
    }

    private static String template(String name) {
        try {
            return new ClassPathResource("runtime_notices/" + name + ".txt")
                    .getContentAsString(StandardCharsets.UTF_8).stripTrailing();
        } catch (IOException error) {
            throw new IllegalStateException("Missing runtime notice " + name, error);
        }
    }

    static String runtimeNotice(String name, Verdict verdict) {
        if (name == null || name.isEmpty()) name = "The assigned agent";
        return switch (verdict.reasonCode()) {
            case "runtime_access_denied" -> PRIVATE.formatted(name);
            case "runtime_profile_missing" -> PROFILE.formatted(name);
            case "runtime_unusable" -> verdict.repair() == null ? UNUSABLE.formatted(name)
                    : REPAIR.formatted(name, "powershell".equals(verdict.repair().shell()) ? "powershell" : "bash",
                            verdict.repair().command());
            default -> null;
        };
    }

    void assignmentDenied(IssueRow issue) {
        post(issue, null, "This change did not start the assignee: whoever made it is not allowed to invoke it, "
                + "and it will not start on its own when blockers finish. Someone allowed to invoke it can start it, "
                + "for example by mentioning it in a comment.");
    }

    void mentionsDenied(IssueRow issue, CommentRow comment, List<CommentTriggerOutcome> outcomes) {
        var denied = outcomes.stream().filter(o -> "blocked".equals(o.status())
                && ("invocation_not_allowed".equals(o.reasonCode()) || "target_unavailable".equals(o.reasonCode())))
                .toList();
        if (denied.isEmpty()) return;
        var labels = MentionParser.firstLabels(comment.content());
        var text = new StringBuilder("These mentions did not start when the parent comment was submitted on ")
                .append(SUBMITTED.format(Instant.parse(comment.updatedAt()))).append(":\n");
        for (var outcome : denied) {
            var key = new Mention(outcome.targetType(), outcome.targetId());
            String label = labels.getOrDefault(key, key.type() + " " + key.id());
            text.append("\n- **");
            for (int i = 0; i < label.length(); i++) {
                char c = label.charAt(i);
                if ("\\`*_~[]<".indexOf(c) >= 0) text.append('\\');
                text.append(c);
            }
            text.append("**: Target not found or permission not granted.");
        }
        post(issue, comment.id(), text.toString());
    }

    private record Saved(CommentRow comment, long revision, String updated, String activity) {}

    void post(IssueRow issue, UUID parent, String message) {
        try {
            Saved saved = transactions.execute(tx -> {
                if (parent != null) {
                    UUID parentIssue = jdbc.sql(LOCK_PARENT).param("id", parent)
                            .param("workspace_id", issue.workspaceId())
                            .query((rs, i) -> rs.getObject("issue_id", UUID.class)).optional().orElse(null);
                    if (!issue.id().equals(parentIssue)) return null;
                }
                return jdbc.sql(CREATE)
                        .param("id", UuidV7.next()).param("issue_id", issue.id()).param("workspace_id", issue.workspaceId())
                        .param("author_type", "system").param("author_id", SYSTEM)
                        .param("content", truncate(message)).param("type", "system").param("parent_id", parent, Types.OTHER)
                        .param("source_task_id", null, Types.OTHER).param("quick_action_id", null, Types.OTHER)
                        .param("via_plugin_id", null, Types.OTHER).param("actor_source", null, Types.VARCHAR)
                        .param("actor_source_label", null, Types.VARCHAR).param("suppressed_agent_ids", null, Types.ARRAY)
                        .query((rs, i) -> new Saved(projection.readCommentRow(rs, i), rs.getLong("issue_revision"),
                                ReadContext.timestamp(rs.getTimestamp("issue_updated_at")),
                                ReadContext.timestamp(rs.getTimestamp("issue_last_activity_at"))))
                        .optional().orElse(null);
            });
            if (saved == null) return;
            var payload = new LinkedHashMap<String, Object>();
            payload.put("comment", projection.projectComment(
                    issue.workspaceId(), saved.comment(), null, saved.revision(), null, List.of()));
            payload.put("issue_title", issue.title());
            payload.put("issue_assignee_type", issue.assigneeType());
            payload.put("issue_assignee_id", issue.assigneeId());
            payload.put("issue_status", issue.status());
            payload.put("issue_revision", saved.revision());
            payload.put("issue_updated_at", saved.updated());
            payload.put("issue_last_activity_at", saved.activity());
            actors.publishDomainEvent(new WorkspaceEvent("comment:created", issue.workspaceId(), "system", null, payload, null));
        } catch (RuntimeException failure) {
            LOG.warn("Unable to post issue trigger notice for {} ({})", issue.id(), failure.getClass().getSimpleName());
        }
    }

    private static String truncate(String message) {
        int limit = IssueApiException.COMMENT_CONTENT_MAX_CHARS;
        if (message.codePointCount(0, message.length()) <= limit) return message;
        return message.substring(0, message.offsetByCodePoints(0, limit - TRUNCATED.length())) + TRUNCATED;
    }
}
