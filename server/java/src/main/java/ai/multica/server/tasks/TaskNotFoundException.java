package ai.multica.server.tasks;

/** Raised when a target task, issue, agent, or session is not found (HTTP 404). */
public class TaskNotFoundException extends TaskQueueException {
    public TaskNotFoundException(String message) {
        super(404, "not_found", message);
    }
}
