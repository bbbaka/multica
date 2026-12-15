package ai.multica.server.cloud;

import java.time.Instant;
import java.util.Objects;

/**
 * Evaluated decision for one {@link GateName}.
 */
public record GateDecision(
        EntitlementGate gate,
        EntitlementReason reason,
        boolean downgraded,
        long policyRevision,
        long subscriptionVersion,
        Instant cloudValidUntil) {

    public GateDecision {
        Objects.requireNonNull(gate, "gate must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
    }

    public static GateDecision off(EntitlementReason reason) {
        return new GateDecision(EntitlementGate.off(), reason, false, 0L, 0L, null);
    }

    public EntitlementAction action() {
        return gate.action();
    }

    public Long limit() {
        return gate.limit();
    }

    public boolean enforced() {
        return gate.action() == EntitlementAction.ENFORCE;
    }
}
