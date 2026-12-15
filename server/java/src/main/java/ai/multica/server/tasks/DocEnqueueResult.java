package ai.multica.server.tasks;

/** Outcome of enqueueing a document comment task: either newly queued or merged into an unclaimed run. */
public record DocEnqueueResult(TaskRecord task, boolean merged) {}
