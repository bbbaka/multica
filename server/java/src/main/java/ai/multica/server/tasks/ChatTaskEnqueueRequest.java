package ai.multica.server.tasks;

import java.time.Instant;
import java.util.UUID;

/** Parameters for enqueueing a chat session task. */
public record ChatTaskEnqueueRequest(
        UUID workspaceId,
        UUID chatSessionId,
        UUID agentId,
        UUID initiatorUserId,
        Integer priorityOverride,
        boolean forceFreshSession,
        boolean lockSessionForRuntimeBind,
        Instant fireAt,
        Long channelContextRevision,
        String contextJson) {

    public static ChatTaskEnqueueRequest standard(
            UUID workspaceId, UUID chatSessionId, UUID agentId, UUID initiatorUserId) {
        return new ChatTaskEnqueueRequest(
                workspaceId, chatSessionId, agentId, initiatorUserId, null, false, false, null, null, null);
    }

    public static ChatTaskEnqueueRequest directSend(
            UUID workspaceId, UUID chatSessionId, UUID agentId, UUID initiatorUserId) {
        return new ChatTaskEnqueueRequest(
                workspaceId, chatSessionId, agentId, initiatorUserId, null, false, true, null, null, null);
    }
}
