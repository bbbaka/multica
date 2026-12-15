package ai.multica.server.tasks;

/** Raised when a CAS queue edit/remove or task reassignment sees a task that is no longer queued. */
public class TaskNoLongerQueuedException extends TaskQueueException {
    public TaskNoLongerQueuedException() {
        super(409, "task_no_longer_queued", "task is no longer queued");
    }
}
