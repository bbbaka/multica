package ai.multica.server.tasks;

/** Raised when a derived run is requested on an issue still in triage (MUL-7189). */
public class IssueInTriageException extends TaskQueueException {
    public IssueInTriageException() {
        super(403, "issue_in_triage", "the issue is in triage, so nothing derived from it runs");
    }
}
