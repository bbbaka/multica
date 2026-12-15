package ai.multica.server.tasks;

/** Raised when an operation on a task or agent is forbidden (HTTP 403). */
public class TaskForbiddenException extends TaskQueueException {
    public TaskForbiddenException(String errorCode, String message) {
        super(403, errorCode, message);
    }

    public TaskForbiddenException(String message) {
        super(403, "forbidden", message);
    }
}
