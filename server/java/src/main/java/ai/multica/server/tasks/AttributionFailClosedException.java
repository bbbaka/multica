package ai.multica.server.tasks;

/** Raised when an agent run cannot be attributed to a human and the workspace forbids owner fallback. */
public class AttributionFailClosedException extends TaskQueueException {
    public AttributionFailClosedException() {
        super(403, "attribution_blocked", "run attribution could not resolve a responsible human");
    }

    public AttributionFailClosedException(String message) {
        super(403, "attribution_blocked", message);
    }
}
