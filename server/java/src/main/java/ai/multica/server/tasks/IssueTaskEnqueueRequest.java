package ai.multica.server.tasks;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Parameters for enqueueing an issue-linked agent task. */
public record IssueTaskEnqueueRequest(
        UUID workspaceId,
        UUID issueId,
        UUID agentId,
        String priority,
        RunOrigin origin,
        UUID actorUserId,
        UUID triggerCommentId,
        List<UUID> coalescedCommentIds,
        boolean isMention,
        boolean isLeaderTask,
        UUID squadId,
        String handoffNote,
        String workflowStep,
        Long workflowHandoffRevision,
        boolean forceFreshSession,
        boolean freshRerun,
        UUID rerunOfTaskId,
        Instant fireAt,
        boolean deferredChannelMedia) {

    public static IssueTaskEnqueueRequest directAssign(
            UUID workspaceId, UUID issueId, UUID agentId, String priority, UUID actorUserId) {
        return new IssueTaskEnqueueRequest(
                workspaceId,
                issueId,
                agentId,
                priority,
                RunOrigin.DERIVED,
                actorUserId,
                null,
                List.of(),
                false,
                false,
                null,
                null,
                null,
                null,
                false,
                false,
                null,
                null,
                false);
    }

    public static IssueTaskEnqueueRequest mention(
            UUID workspaceId, UUID issueId, UUID agentId, String priority, UUID triggerCommentId) {
        return new IssueTaskEnqueueRequest(
                workspaceId,
                issueId,
                agentId,
                priority,
                RunOrigin.NAMED,
                null,
                triggerCommentId,
                List.of(),
                true,
                false,
                null,
                null,
                null,
                null,
                false,
                false,
                null,
                null,
                false);
    }
}
