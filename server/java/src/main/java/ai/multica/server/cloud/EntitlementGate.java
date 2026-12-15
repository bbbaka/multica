package ai.multica.server.cloud;

import java.time.Instant;
import java.util.Objects;

/**
 * Effective instruction for one metered or ceiling entitlement gate.
 *
 * <p>{@code limit} uses 64-bit {@link Long} so byte-denominated ceilings such as
 * {@code storage_bytes} (e.g. 5 GiB = 5,368,709,120) do not overflow 32-bit integers.
 */
public record EntitlementGate(
        EntitlementAction action,
        Long limit,
        Instant periodStart,
        Instant periodEnd,
        Instant resetAt,
        NotificationPolicy notifications) {

    public static final String NOTIFICATION_FIRST_REJECTION_PER_PERIOD = "first_rejection_per_period";
    public static final String NOTIFICATION_FIRST_REJECTION_PER_LIMIT = "first_rejection_per_limit";

    public record NotificationPolicy(String onRejection) {
        public NotificationPolicy {
            Objects.requireNonNull(onRejection, "onRejection must not be null");
        }
    }

    public EntitlementGate {
        Objects.requireNonNull(action, "action must not be null");
    }

    public static EntitlementGate off() {
        return new EntitlementGate(EntitlementAction.OFF, null, null, null, null, null);
    }

    public Integer limitInt() {
        return limit == null ? null : Math.toIntExact(limit);
    }

    EntitlementGate withAction(EntitlementAction nextAction) {
        return new EntitlementGate(nextAction, limit, periodStart, periodEnd, resetAt, notifications);
    }
}
