package ai.multica.server.tasks;

/** Raised when the acting member is not permitted to invoke the target agent. */
public class InvocationNotAllowedException extends TaskQueueException {
    public InvocationNotAllowedException() {
        super(403, "invocation_not_allowed", "you do not have permission to run this agent");
    }
}
