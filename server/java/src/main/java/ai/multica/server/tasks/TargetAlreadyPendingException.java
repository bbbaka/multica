package ai.multica.server.tasks;

/** Raised when reassigning a queued task to an agent that already holds a non-queued pending slot. */
public class TargetAlreadyPendingException extends TaskQueueException {
    public TargetAlreadyPendingException() {
        super(409, "target_already_pending", "target agent already has a pending run for this thread");
    }

    public TargetAlreadyPendingException(Throwable cause) {
        super(409, "target_already_pending", "target agent already has a pending run for this thread", cause);
    }
}
