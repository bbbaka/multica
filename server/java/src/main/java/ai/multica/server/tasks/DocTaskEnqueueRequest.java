package ai.multica.server.tasks;

import java.util.UUID;

/** Parameters for enqueueing or coalescing a document discussion comment task. */
public record DocTaskEnqueueRequest(
        UUID workspaceId,
        UUID docId,
        UUID docCommentId,
        UUID agentId) {}
