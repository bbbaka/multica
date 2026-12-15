package ai.multica.server.daemon;

import ai.multica.server.events.InboxDeliverySupport;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.redact.Redact;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Reports the durable result of a quick creation after its terminal transition commits. */
@Service
final class QuickCreateOutcome {
    private static final Logger LOG = LoggerFactory.getLogger(QuickCreateOutcome.class);
    private static final String BY_ORIGIN = SqlcQueries.load("issue.sql")
            .statement("GetIssueByOrigin", "workspace_id", "origin_type", "origin_id");
    private static final String CAPTURE = SqlcQueries.load("source_context.sql").statement("GetIssueSourceContextByID");
    private static final String LINK = SqlcQueries.load("agent.sql").statement("LinkTaskToIssue", "id", "issue_id");
    private static final String UNCONFIRMED = "Couldn't confirm whether the issue was created. "
            + "Check your recent issues before retrying — creating it again may produce a duplicate.";
    private static final String OVERSIZED = "Quick create failed, but the agent's output was too large "
            + "to show the reason safely. Check the task's execution log for details.";

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final InboxDeliverySupport inbox;

    QuickCreateOutcome(JdbcClient jdbc, ObjectMapper json, PlatformTransactionManager manager,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.json = json;
        var tx = new TransactionTemplate(manager);
        tx.setTimeout(5);
        this.inbox = new InboxDeliverySupport(jdbc, tx, events, json);
    }

    private record Created(UUID id, String title, int number) {}

    void report(UUID workspace, TaskRecord task, String output) {
        if (task.issueId() != null || task.chatSessionId() != null || task.autopilotRunId() != null
                || task.contextJson() == null) return;
        JsonNode context;
        try {
            context = json.readTree(task.contextJson());
        } catch (JsonProcessingException invalid) {
            return;
        }
        if (context == null || !"quick_create".equals(context.path("type").textValue())
                || !workspace.toString().equals(context.path("workspace_id").textValue())) return;
        UUID recipient = ReadContext.parseId(context.path("requester_id").textValue());
        if (recipient == null) return;

        boolean completed = "completed".equals(task.status());
        Created created;
        try {
            // A failed run can still have committed a captured sub-issue. A lookup failure
            // must not advise a retry that could duplicate work.
            boolean checkIssue = completed || attached(workspace, task.id(), context);
            created = checkIssue ? jdbc.sql(BY_ORIGIN)
                    .param("workspace_id", workspace).param("origin_type", "quick_create").param("origin_id", task.id())
                    .query((rs, n) -> new Created(rs.getObject("id", UUID.class),
                            rs.getString("title"), rs.getInt("number"))).optional().orElse(null) : null;
        } catch (DataAccessException failure) {
            LOG.warn("Quick create result lookup failed for task {}", task.id(), failure);
            notifyFailure(workspace, task, recipient, context, UNCONFIRMED, true);
            return;
        }
        if (created == null) {
            String detail = completed ? failureDetail(output) : Objects.toString(task.error(), "");
            notifyFailure(workspace, task, recipient, context, detail, false);
            return;
        }
        RuntimeWorkers.stage("link quick-create task", () -> jdbc.sql(LINK)
                .param("id", task.id()).param("issue_id", created.id()).update());
        String prefix = jdbc.sql("SELECT issue_prefix FROM workspace WHERE id=?").param(workspace)
                .query(String.class).optional().orElse("");
        inbox.deliverQuickCreate(workspace, recipient, task.agentId(), "quick_create_done", created.id(),
                created.title(), null, Map.of("task_id", task.id(), "agent_id", task.agentId(),
                        "issue_id", created.id(), "identifier", prefix + "-" + created.number(),
                        "original_prompt", context.path("prompt").asText("")));
    }

    private boolean attached(UUID workspace, UUID task, JsonNode context) {
        UUID id = ReadContext.parseId(context.path("source_context_id").textValue());
        if (id == null) return false;
        return jdbc.sql(CAPTURE).param("workspace_id", workspace).param("id", id)
                .query((rs, n) -> "attached".equals(rs.getString("state")) && rs.getObject("issue_id") != null
                        && task.equals(rs.getObject("origin_task_id", UUID.class))).optional().orElse(false);
    }

    private static String failureDetail(String output) {
        String text = DaemonChatCompletion.decodeParagraphs(Objects.toString(output, "")).strip();
        return text.codePointCount(0, text.length()) > 2000 ? OVERSIZED : text;
    }

    private void notifyFailure(UUID workspace, TaskRecord task, UUID recipient, JsonNode context,
            String message, boolean unconfirmed) {
        String detail = message.isEmpty() ? "Quick create did not finish successfully" : Redact.text(message);
        var facts = new LinkedHashMap<String, Object>();
        facts.put("task_id", task.id());
        facts.put("agent_id", task.agentId());
        facts.put("original_prompt", context.path("prompt").asText(""));
        facts.put("error", detail);
        facts.put("source_context_id", context.path("source_context_id").asText(""));
        for (String key : List.of("project_id", "parent_issue_id", "squad_id", "priority", "due_date")) {
            String value = context.path(key).asText("");
            if (!value.isEmpty()) facts.put(key, value);
        }
        var ids = context.path("attachment_ids");
        if (ids.isArray() && !ids.isEmpty()) facts.put("attachment_ids", ids);
        inbox.deliverQuickCreate(workspace, recipient, task.agentId(),
                unconfirmed ? "quick_create_unconfirmed" : "quick_create_failed", null,
                unconfirmed ? "Quick create needs a check" : "Quick create failed", detail, facts);
    }
}
