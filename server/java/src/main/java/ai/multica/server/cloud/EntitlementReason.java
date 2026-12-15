package ai.multica.server.cloud;

/**
 * Audit reason explaining why an entitlement gate or paid feature decision was reached.
 */
public enum EntitlementReason {
    DISABLED("disabled"),
    INVALID_WORKSPACE("invalid_workspace"),
    UNKNOWN_GATE("unknown_gate"),
    CACHE_FRESH("cache_fresh"),
    REFRESHED("refreshed"),
    STALE("stale"),
    UNAVAILABLE("unavailable"),
    INVALID_POLICY("invalid_policy"),
    VERSION_REGRESSION("version_regression"),
    STUB("stub"),
    FEATURE_MISSING("feature_missing"),
    FEATURE_INVALID("feature_invalid"),
    GATE_MISSING("gate_missing"),
    GATE_INVALID("gate_invalid");

    private final String wireValue;

    EntitlementReason(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }
}
