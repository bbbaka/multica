package ai.multica.server.cloud;

import java.util.Map;
import java.util.Objects;
import org.springframework.http.ResponseEntity;

/**
 * Result of checking whether a workspace may add to a paid feature's configuration.
 *
 * <p>When {@code allowed} is {@code false}, {@code rejectionResponse} carries the exact
 * {@code 403 feature_locked} payload expected by Multica clients.
 */
public record PaidFeatureCheck(
        boolean allowed,
        FeatureName feature,
        FeatureDecision decision,
        ResponseEntity<Map<String, String>> rejectionResponse) {

    public PaidFeatureCheck {
        Objects.requireNonNull(decision, "decision must not be null");
    }

    public boolean rejected() {
        return !allowed;
    }
}
