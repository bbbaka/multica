package ai.multica.server.cloud;

/**
 * Low-cardinality instrumentation seam for {@link EntitlementClient}.
 */
public interface EntitlementObserver {
    void recordEntitlementCache(String outcome);

    void recordEntitlementRefresh(String outcome, double durationSeconds);

    void recordEntitlementDecision(String gate, String action, String reason);

    void recordEntitlementVersionRegression();
}
