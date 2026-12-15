package ai.multica.server.tasks;

/** Raised when a derived run is requested on an issue blocked by open dependencies. */
public class IssueHasBlockersException extends TaskQueueException {
    public IssueHasBlockersException() {
        super(409, "issue_has_blockers", "the issue is waiting for unfinished blockers");
    }
}
