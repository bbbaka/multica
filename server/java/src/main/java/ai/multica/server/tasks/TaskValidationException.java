package ai.multica.server.tasks;

/** Raised when task enqueue/cancel/rerun/reassign inputs fail validation (HTTP 400). */
public class TaskValidationException extends TaskQueueException {
    public TaskValidationException(String message) {
        super(400, "bad_request", message);
    }
}
