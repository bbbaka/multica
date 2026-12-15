package ai.multica.server.cloud;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

/**
 * Purchased seat capacity evaluation returned by Multica Cloud's internal seat protocol.
 */
public record SeatCapacityDecision(
        @JsonProperty("managed") boolean managed,
        @JsonProperty("allowed") boolean allowed,
        @JsonProperty("reason") String reason,
        @JsonProperty("operation") Operation operation,
        @JsonProperty("capacity") Capacity capacity) {

    public record Capacity(
            @JsonProperty("purchased_seats") int purchasedSeats,
            @JsonProperty("used_seats") int usedSeats,
            @JsonProperty("reserved_seats") int reservedSeats,
            @JsonProperty("version") long version) {}

    public record Operation(
            @JsonProperty("token") UUID token,
            @JsonProperty("workspace_id") UUID workspaceId,
            @JsonProperty("kind") String kind,
            @JsonProperty("subject_id") UUID subjectId,
            @JsonProperty("state") String state,
            @JsonProperty("expires_at") Instant expiresAt) {}

    public SeatCapacityDecision {
        reason = reason == null ? "" : reason;
    }

    public static SeatCapacityDecision unmanaged() {
        return new SeatCapacityDecision(false, true, "", null, null);
    }

    public boolean isCapacityFull() {
        return managed && !allowed && "capacity_full".equals(reason);
    }

    /**
     * Enforces reservation admission rules (invitation creation): {@code reason == "capacity_full"}
     * raises {@code 409 seat_capacity_full}; any other rejected reservation state fails closed with
     * {@code 503 seat_capacity_unavailable}.
     */
    public SeatCapacityDecision requireReservationAllowed() {
        if (!managed || allowed) {
            return this;
        }
        if ("capacity_full".equals(reason)) {
            throw SeatCapacityException.capacityFull();
        }
        throw SeatCapacityException.unavailable("reservation rejected in state " + reason, null);
    }

    /**
     * Enforces consume / share-join admission rules: any managed rejection raises
     * {@code 409 seat_capacity_full}.
     */
    public SeatCapacityDecision requireAdmissionAllowed() {
        if (!managed || allowed) {
            return this;
        }
        throw SeatCapacityException.capacityFull();
    }
}
