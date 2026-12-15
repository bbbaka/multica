package ai.multica.server.tasks;

/** Raised when either the run's human or the agent's owner lacks visibility into a private project. */
public class ProjectAccessDeniedException extends TaskQueueException {
    public ProjectAccessDeniedException() {
        super(403, "project_access_blocked", "run principal cannot access the issue's private project");
    }
}
