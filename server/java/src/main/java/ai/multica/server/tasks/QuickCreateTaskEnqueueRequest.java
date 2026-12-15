package ai.multica.server.tasks;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.UUID;

public record QuickCreateTaskEnqueueRequest(
        UUID workspaceId,
        UUID requesterId,
        UUID agentId,
        UUID squadId,
        String prompt,
        String priority,
        String dueDate,
        UUID projectId,
        UUID parentIssueId,
        List<UUID> attachmentIds,
        UUID sourceContextId) {

    String contextJson(ObjectMapper json) {
        var context = json.createObjectNode()
                .put("type", "quick_create")
                .put("requester_id", requesterId.toString())
                .put("workspace_id", workspaceId.toString())
                .put("prompt", prompt);
        if (!priority.isEmpty()) context.put("priority", priority);
        if (!dueDate.isEmpty()) context.put("due_date", dueDate);
        if (projectId != null) context.put("project_id", projectId.toString());
        if (squadId != null) context.put("squad_id", squadId.toString());
        if (parentIssueId != null) context.put("parent_issue_id", parentIssueId.toString());
        if (sourceContextId != null) context.put("source_context_id", sourceContextId.toString());
        if (!attachmentIds.isEmpty()) {
            var ids = context.putArray("attachment_ids");
            attachmentIds.forEach(id -> ids.add(id.toString()));
        }
        return context.toString();
    }
}
