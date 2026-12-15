package ai.multica.server.tasks;

import java.util.List;
import java.util.UUID;

/** Details of a user chat message settled during task cancellation. */
public record CancelledChatMessageResult(
        UUID chatSessionId,
        UUID messageId,
        String content,
        boolean restoreToInput,
        List<UUID> detachedAttachmentIds) {}
