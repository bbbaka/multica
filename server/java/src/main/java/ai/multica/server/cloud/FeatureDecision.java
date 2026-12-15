package ai.multica.server.cloud;

import java.time.Instant;
import java.util.Objects;

/**
 * Evaluated restriction on one paid {@link FeatureName}.
 */
public record FeatureDecision(
        EntitlementAction action,
        EntitlementReason reason,
        boolean downgraded,
        long policyRevision,
        long subscriptionVersion,
        Instant cloudValidUntil) {

    public FeatureDecision {
        Objects.requireNonNull(action, "action must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
    }

    public static FeatureDecision off(EntitlementReason reason) {
        return new FeatureDecision(EntitlementAction.OFF, reason, false, 0L, 0L, null);
    }

    public boolean restricted() {
        return action == EntitlementAction.ENFORCE;
    }
}
