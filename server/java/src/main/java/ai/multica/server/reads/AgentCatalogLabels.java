package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.AgentCatalogAccess.Agent;
import ai.multica.server.reads.LabelReads.Label;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/agents/{id}/labels")
class AgentCatalogLabels {
    private static final SqlcQueries LABELS = SqlcQueries.load("issue_label.sql");
    private static final String GET = LABELS.statement("GetLabel", "id", "workspace_id")
            .replace("SELECT *", "SELECT *, 0 AS usage_count");
    private static final String LIST = LABELS.statement("ListLabelsByAgent")
            .replace("SELECT l.*", "SELECT l.*, 0 AS usage_count");
    private static final String ADD = LABELS.statement("AttachLabelToAgent");
    private static final String REMOVE = LABELS.statement("DetachLabelFromAgent");
    private final JdbcClient jdbc;
    private final AgentCatalogAccess access;
    private final ApplicationEventPublisher events;

    AgentCatalogLabels(JdbcClient jdbc, AgentCatalogAccess access, ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.access = access;
        this.events = events;
    }

    private record Attach(String labelId) {}

    @TaskPermission
    @GetMapping
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        // Label assignments are workspace data. They do not expose the agent configuration.
        return access.handle(request, id, false, this::labels);
    }

    private ResponseEntity<?> labels(ReadContext ctx, Agent agent) {
        try {
            var labels = jdbc.sql(LIST).param("agent_id", agent.id()).param("workspace_id", ctx.workspaceId())
                    .query(LabelReads::mapLabel).list();
            return ResponseEntity.ok(Map.of("labels", labels));
        } catch (DataAccessException e) {
            return error(500, "failed to list agent labels");
        }
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping
    ResponseEntity<?> add(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, true, (ctx, agent) -> {
            Attach body;
            try {
                body = RequestJson.read(request, Attach.class);
            } catch (IOException e) {
                return error(400, "label_id is required");
            }
            if (body == null || body.labelId() == null || body.labelId().isEmpty()) {
                return error(400, "label_id is required");
            }
            UUID label = ReadContext.parseId(body.labelId());
            if (label == null) {
                return error(400, "invalid label_id");
            }
            Label value;
            try {
                value = jdbc.sql(GET).param("id", label).param("workspace_id", ctx.workspaceId())
                        .query(LabelReads::mapLabel).optional().orElse(null);
            } catch (DataAccessException e) {
                return error(404, "agent label not found");
            }
            if (value == null || !"agent".equals(value.resourceType())) {
                return error(404, "agent label not found");
            }
            return mutate(request, ctx, agent, label, true, Map.of("label", value));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{labelId}")
    ResponseEntity<?> remove(HttpServletRequest request, @PathVariable String id, @PathVariable String labelId) {
        return access.handle(request, id, true, (ctx, agent) -> {
            UUID label = ReadContext.parseId(labelId);
            if (label == null) {
                return error(400, "invalid label id");
            }
            return mutate(request, ctx, agent, label, false, Map.of("label_id", label, "resource_type", "agent"));
        });
    }

    private ResponseEntity<?> mutate(HttpServletRequest request, ReadContext ctx, Agent agent, UUID label,
                                     boolean attach, Map<String, Object> payload) {
        try {
            jdbc.sql(attach ? ADD : REMOVE).param("agent_id", agent.id()).param("label_id", label)
                    .param("workspace_id", ctx.workspaceId()).update();
        } catch (DataAccessException e) {
            return error(500, attach ? "failed to attach agent label" : "failed to detach agent label");
        }
        // Repeated writes also invalidate the label list for installed clients.
        WorkspaceEvent.publish(events, ctx, "label:updated", payload, null);
        return access.handle(request, ctx.id(), false, this::labels);
    }
}
