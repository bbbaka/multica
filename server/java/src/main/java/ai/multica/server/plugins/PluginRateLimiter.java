package ai.multica.server.plugins;

import jakarta.servlet.http.HttpServletRequest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;

/**
 * Per-token fixed-window rate limiter for {@code /v1/*} ({@code RATE_LIMIT_PLUGIN_API},
 * default {@code 120}/min) backed by Redis ({@code mul:ratelimit:plugin:<sha256_hex>})
 * with an in-memory fallback when {@code REDIS_URL} is unconfigured.
 */
@Component
public class PluginRateLimiter {
    private static final Logger LOG = LoggerFactory.getLogger(PluginRateLimiter.class);
    private static final int DEFAULT_LIMIT = 120;
    private static final int WINDOW_SECONDS = 60;
    private static final long WINDOW_NANOS = 60_000_000_000L;

    private static final RedisScript<Long> INCREMENT = RedisScript.of("""
            local count = redis.call('INCR', KEYS[1])
            if count == 1 then
                redis.call('EXPIRE', KEYS[1], ARGV[1])
            end
            return count
            """, Long.class);

    private record Window(long startNanos, long count) {}

    private final StringRedisTemplate redis;
    private final Environment env;
    private final Map<String, Window> localWindows = new LinkedHashMap<>();

    public PluginRateLimiter(StringRedisTemplate redis, Environment env) {
        this.redis = redis;
        this.env = env;
    }

    public ResponseEntity<ProblemResponses.Problem> check(HttpServletRequest request, String bearerToken) {
        if (bearerToken == null || bearerToken.isEmpty()) {
            return null;
        }
        long limit = resolveLimit();
        if (limit <= 0) {
            return null;
        }
        String key = "mul:ratelimit:plugin:" + PluginCrypto.sha256Hex(bearerToken);
        boolean exceeded;
        if (redisConfigured()) {
            try {
                Long count = redis.execute(INCREMENT, List.of(key), Integer.toString(WINDOW_SECONDS));
                exceeded = count != null && count > limit;
            } catch (DataAccessException e) {
                LOG.warn("plugin ratelimit: redis error; allowing request ({})", e.getClass().getSimpleName());
                exceeded = false;
            }
        } else {
            exceeded = localExceeded(key, limit, System.nanoTime());
        }
        if (!exceeded) {
            return null;
        }
        HttpHeaders headers = new HttpHeaders();
        headers.set("Retry-After", Integer.toString(WINDOW_SECONDS));
        return ProblemResponses.problem(
                request, 429, "rate_limited", "Plugin API rate limit exceeded", null, headers);
    }

    private boolean redisConfigured() {
        String url = env != null ? env.getProperty("REDIS_URL") : null;
        if (url == null) {
            url = System.getenv("REDIS_URL");
        }
        return url != null && !url.isBlank();
    }

    private long resolveLimit() {
        String raw = env != null ? env.getProperty("RATE_LIMIT_PLUGIN_API") : null;
        if (raw == null || raw.isBlank()) {
            raw = System.getenv("RATE_LIMIT_PLUGIN_API");
        }
        if (raw == null || raw.isBlank()) {
            return DEFAULT_LIMIT;
        }
        try {
            long parsed = Long.parseLong(raw.strip());
            return parsed > 0 ? parsed : DEFAULT_LIMIT;
        } catch (NumberFormatException e) {
            return DEFAULT_LIMIT;
        }
    }

    private synchronized boolean localExceeded(String key, long limit, long nowNanos) {
        var it = localWindows.entrySet().iterator();
        while (it.hasNext()) {
            if (nowNanos - it.next().getValue().startNanos() >= WINDOW_NANOS) {
                it.remove();
            } else {
                break;
            }
        }
        Window prev = localWindows.get(key);
        if (prev == null && localWindows.size() >= 100_000) {
            return true;
        }
        Window next = prev == null ? new Window(nowNanos, 1) : new Window(prev.startNanos(), prev.count() + 1);
        localWindows.put(key, next);
        return next.count() > limit;
    }
}
