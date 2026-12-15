package ai.multica.server.tasks;

/** Outcome of cancelling a single task. */
public record CancelTaskResult(TaskRecord task, CancelledChatMessageResult cancelledChatMessage) {}
