package ai.multica.server.tasks;

/** Raised when a pending task slot unique index rejects a duplicate pending run (SQLState 23505). */
public class DuplicatePendingTaskException extends TaskQueueException {
    public DuplicatePendingTaskException() {
        super(409, "duplicate_pending_task", "a pending task for this issue and agent already exists");
    }

    public DuplicatePendingTaskException(Throwable cause) {
        super(409, "duplicate_pending_task", "a pending task for this issue and agent already exists", cause);
    }
}
