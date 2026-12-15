package ai.multica.server.workspaces;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Propagates PAT, daemon-token, and deleted-account tombstones to Redis when {@code REDIS_URL} is
 * configured so rolling or side-by-side Go replicas immediately evict cached credentials.
 */
@Component
public class CredentialCacheInvalidator {
    private static final Logger LOG = LoggerFactory.getLogger(CredentialCacheInvalidator.class);
    private static final Duration PAT_REVOKED_TTL = Duration.ofMinutes(10);
    private static final Duration DAEMON_REVOKED_TTL = Duration.ofMinutes(10);
    private static final Duration ACCOUNT_DELETED_TTL = Duration.ofSeconds(2_678_400L);

    private final StringRedisTemplate redis;
    private final boolean enabled;

    CredentialCacheInvalidator(StringRedisTemplate redis, @Value("${REDIS_URL:}") String redisUrl) {
        this.redis = redis;
        this.enabled = !redisUrl.isBlank() && redis != null;
    }

    void invalidatePatHashes(Collection<String> hashes) {
        if (!enabled || hashes == null || hashes.isEmpty()) {
            return;
        }
        for (String hash : hashes) {
            if (hash == null || hash.isBlank()) {
                continue;
            }
            List<String> stale = new ArrayList<>();
            stale.add("mul:auth:pat:" + hash);
            for (String version : List.of("v4:", "v3:", "v2:")) {
                String key = "mul:auth:pat:" + version + hash;
                try {
                    redis.opsForValue().set(key, "revoked", PAT_REVOKED_TTL);
                } catch (RuntimeException e) {
                    LOG.warn("Failed to mark revoked PAT in Redis, falling back to delete");
                    stale.add(key);
                }
            }
            for (String key : stale) {
                try {
                    redis.delete(key);
                } catch (RuntimeException e) {
                    LOG.debug("Failed to delete PAT cache key");
                }
            }
        }
    }

    public void invalidateDaemonTokenHashes(Collection<String> hashes) {
        if (!enabled || hashes == null || hashes.isEmpty()) {
            return;
        }
        for (String hash : hashes) {
            if (hash == null || hash.isBlank()) {
                continue;
            }
            for (String key : List.of("mul:auth:dt:v1:" + hash, "mul:auth:dt:" + hash)) {
                try {
                    redis.opsForValue().set(key, "revoked", DAEMON_REVOKED_TTL);
                } catch (RuntimeException e) {
                    try {
                        redis.delete(key);
                    } catch (RuntimeException ignored) {
                        LOG.debug("Failed to invalidate daemon token cache key");
                    }
                }
            }
        }
    }

    void markAccountDeleted(UUID userId) {
        if (!enabled || userId == null) {
            return;
        }
        String key = "mul:auth:account_deleted:v1:" + userId.toString().toLowerCase(Locale.ROOT);
        try {
            redis.opsForValue().set(key, "1", ACCOUNT_DELETED_TTL);
        } catch (RuntimeException e) {
            LOG.warn("Failed to write account_deleted tombstone to Redis");
        }
    }
}
