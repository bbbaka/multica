package ai.multica.server.cloud;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Thread-safe bounded LRU cache of workspace entitlement policy snapshots.
 *
 * <p>Entries are keyed strictly by requested workspace UUID and never inferred from response data.
 */
final class PolicyCache {

    static final class VersionRegressionException extends Exception {
        static final VersionRegressionException INSTANCE = new VersionRegressionException();

        private VersionRegressionException() {
            super("entitlement subscription version regression", null, false, false);
        }
    }

    record FeatureEntry(EntitlementAction action, EntitlementReason fallbackReason) {}

    record PolicySnapshot(
            long policyRevision,
            long subscriptionVersion,
            Instant cloudValidUntil,
            Map<GateName, EntitlementGate> gates,
            Map<GateName, EntitlementReason> gateReasons,
            Map<FeatureName, FeatureEntry> features) {}

    record CacheEntry(
            boolean hasPolicy,
            PolicySnapshot policy,
            Instant receivedAt,
            Instant freshUntil,
            Instant staleUntil,
            Instant retryAfter) {

        static CacheEntry failureOnly(Instant retryAfter) {
            return new CacheEntry(false, null, null, null, null, retryAfter);
        }

        CacheEntry withRetryAfter(Instant nextRetryAfter) {
            return new CacheEntry(hasPolicy, policy, receivedAt, freshUntil, staleUntil, nextRetryAfter);
        }
    }

    private final Map<UUID, CacheEntry> entries;

    PolicyCache(int maxEntries) {
        int cap = Math.max(1, maxEntries);
        this.entries = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<UUID, CacheEntry> eldest) {
                return size() > cap;
            }
        };
    }

    synchronized CacheEntry get(UUID workspaceId) {
        return entries.get(workspaceId);
    }

    synchronized CacheEntry put(UUID workspaceId, CacheEntry entry, Instant receivedAt)
            throws VersionRegressionException {
        CacheEntry current = entries.get(workspaceId);
        if (current != null) {
            boolean guardVersions = current.hasPolicy()
                    && current.staleUntil() != null
                    && receivedAt.isBefore(current.staleUntil());
            if (guardVersions
                    && entry.policy().subscriptionVersion() < current.policy().subscriptionVersion()) {
                throw VersionRegressionException.INSTANCE;
            }
        }
        entries.put(workspaceId, entry);
        return entry;
    }

    synchronized void markFailure(UUID workspaceId, Instant retryAfter) {
        CacheEntry current = entries.get(workspaceId);
        if (current != null) {
            entries.put(workspaceId, current.withRetryAfter(retryAfter));
            return;
        }
        entries.put(workspaceId, CacheEntry.failureOnly(retryAfter));
    }

    synchronized int size() {
        return entries.size();
    }
}
