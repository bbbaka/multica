package ai.multica.server.tasks;

/** Outcome of atomically reassigning a queued issue task to another agent. */
public record ReassignTaskResult(
        TaskRecord cancelledTask,
        TaskRecord replacementTask,
        boolean coalesced,
        boolean issueAssigneeUpdated) {}
