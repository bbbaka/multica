package ai.multica.server.tasks;

import java.time.Instant;
import java.util.UUID;

/**
 * Options controlling single-task cancellation, including CAS queue edit/remove
 * ({@code ?expected_status=queued&chat_session_id=...&queue_action=edit|remove}),
 * server refusal reasons, and claim-generation SHARE fencing.
 */
public record CancelTaskOptions(
        TaskCancellationActor actor,
        boolean queuedOnly,
        UUID expectedChatSessionId,
        String queueAction,
        boolean clientSupportsDraftRestore,
        String refusalReason,
        String refusalMessage,
        UUID claimRuntimeId,
        Instant claimDispatchedAt) {

    public static final String QUEUE_ACTION_EDIT = "edit";
    public static final String QUEUE_ACTION_REMOVE = "remove";

    public static CancelTaskOptions standard(TaskCancellationActor actor) {
        return new CancelTaskOptions(actor, false, null, null, false, null, null, null, null);
    }

    public static CancelTaskOptions standardWithDraftRestore(
            TaskCancellationActor actor, boolean clientSupportsDraftRestore) {
        return new CancelTaskOptions(actor, false, null, null, clientSupportsDraftRestore, null, null, null, null);
    }

    public static CancelTaskOptions queuedCas(
            TaskCancellationActor actor, UUID expectedChatSessionId, String queueAction) {
        return new CancelTaskOptions(actor, true, expectedChatSessionId, queueAction, false, null, null, null, null);
    }

    public static CancelTaskOptions queuedChatCas(
            TaskCancellationActor actor, UUID expectedChatSessionId, String queueAction) {
        return queuedCas(actor, expectedChatSessionId, queueAction);
    }

    public static CancelTaskOptions serverRefusal(String failureReason, String errorMessage) {
        return new CancelTaskOptions(
                TaskCancellationActor.SYSTEM, false, null, null, false, failureReason, errorMessage, null, null);
    }
}
