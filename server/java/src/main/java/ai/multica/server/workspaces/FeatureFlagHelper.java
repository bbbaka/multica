package ai.multica.server.workspaces;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * Evaluates server-side feature flags (such as {@code billing_workspace_subscriptions}) from
 * {@code FF_<UPPER_SNAKE_KEY>} environment overrides and {@code MULTICA_FEATURE_FLAGS_FILE}.
 */
@Component
class FeatureFlagHelper {
    static final String BILLING_WORKSPACE_SUBSCRIPTIONS = "billing_workspace_subscriptions";
    private static final Duration RELOAD_INTERVAL = Duration.ofSeconds(5);

    private final Environment env;
    private final ObjectMapper json;
    private final Path file;

    private volatile Instant checkedAt = Instant.EPOCH;
    private volatile FileTime modifiedAt;
    private volatile long fileSize = -1L;
    private volatile JsonNode cachedFlags;

    FeatureFlagHelper(Environment env, ObjectMapper json) {
        this.env = env;
        this.json = json;
        String configured = env.getProperty("MULTICA_FEATURE_FLAGS_FILE", "").strip();
        this.file = configured.isEmpty() ? null : Path.of(configured);
    }

    boolean billingWorkspaceSubscriptionsEnabled(UUID userId, UUID workspaceId) {
        return enabled(BILLING_WORKSPACE_SUBSCRIPTIONS, userId, workspaceId);
    }

    boolean enabled(String key, UUID userId, UUID workspaceId) {
        Boolean fromEnv = parseBoolean(env.getProperty("FF_" + key.toUpperCase(Locale.ROOT)));
        if (fromEnv != null) {
            return fromEnv;
        }
        JsonNode flags = loadFlags();
        if (flags == null || !flags.isObject()) {
            return false;
        }
        JsonNode entry = flags.get(key);
        if (entry == null || entry.isNull()) {
            return false;
        }
        if (entry.isBoolean()) {
            return entry.asBoolean();
        }
        if (entry.isObject()) {
            if (!entry.path("enabled").asBoolean(false)) {
                return false;
            }
            boolean hasUserTargets = entry.has("user_ids") && entry.get("user_ids").isArray() && !entry.get("user_ids").isEmpty();
            boolean hasWsTargets = entry.has("workspace_ids") && entry.get("workspace_ids").isArray() && !entry.get("workspace_ids").isEmpty();
            if (!hasUserTargets && !hasWsTargets) {
                return true;
            }
            if (userId != null && hasUserTargets && containsText(entry.get("user_ids"), userId.toString())) {
                return true;
            }
            if (workspaceId != null && hasWsTargets && containsText(entry.get("workspace_ids"), workspaceId.toString())) {
                return true;
            }
            return false;
        }
        return false;
    }

    private synchronized JsonNode loadFlags() {
        if (file == null) {
            return null;
        }
        Instant now = Instant.now();
        if (Duration.between(checkedAt, now).compareTo(RELOAD_INTERVAL) < 0) {
            return cachedFlags;
        }
        checkedAt = now;
        try {
            if (!Files.exists(file)) {
                cachedFlags = null;
                modifiedAt = null;
                fileSize = -1L;
                return null;
            }
            FileTime mtime = Files.getLastModifiedTime(file);
            long size = Files.size(file);
            if (!mtime.equals(modifiedAt) || size != fileSize) {
                JsonNode root = json.readTree(Files.readAllBytes(file));
                if (root != null && root.isObject()) {
                    cachedFlags = root.has("flags") && root.get("flags").isObject() ? root.get("flags") : root;
                    modifiedAt = mtime;
                    fileSize = size;
                }
            }
        } catch (IOException ignored) {
            // Preserve last known good snapshot on transient read failure.
        }
        return cachedFlags;
    }

    private static boolean containsText(JsonNode array, String expected) {
        for (JsonNode item : array) {
            if (item != null && item.isTextual() && expected.equals(item.asText().strip())) {
                return true;
            }
        }
        return false;
    }

    private static Boolean parseBoolean(String raw) {
        if (raw == null) {
            return null;
        }
        return switch (raw.strip().toLowerCase(Locale.ROOT)) {
            case "1", "t", "true" -> true;
            case "0", "f", "false" -> false;
            default -> null;
        };
    }
}
