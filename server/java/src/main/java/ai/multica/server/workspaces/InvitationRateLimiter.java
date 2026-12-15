package ai.multica.server.workspaces;

import ai.multica.server.ops.BusinessEvent;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * Three-window sliding rate limiter for workspace invitations (actor 10/10m, workspace 50/24h,
 * recipient SHA-256 email 6/24h), supporting both Redis ZSET atomic windows and an in-memory
 * fallback when Redis is unconfigured.
 */
@Component
class InvitationRateLimiter {
    private static final Logger LOG = LoggerFactory.getLogger(InvitationRateLimiter.class);

    private static final Duration TEN_MINUTES = Duration.ofMinutes(10);
    private static final Duration TWENTY_FOUR_HOURS = Duration.ofHours(24);

    // KEYS[1] = ZSET key, ARGV[1] = nowMillis, ARGV[2] = windowMillis, ARGV[3] = limit,
    // ARGV[4] = consume ("1" or "0"), ARGV[5] = unique member id
    private static final DefaultRedisScript<Long> SLIDING_WINDOW_SCRIPT = new DefaultRedisScript<>(
            """
            local key = KEYS[1]
            local now = tonumber(ARGV[1])
            local window = tonumber(ARGV[2])
            local limit = tonumber(ARGV[3])
            local consume = ARGV[4] == "1"
            local member = ARGV[5]
            redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
            local count = redis.call('ZCARD', key)
            if count >= limit then
                local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
                if oldest ~= nil and #oldest >= 2 then
                    local retryMs = (tonumber(oldest[2]) + window) - now
                    return retryMs > 0 and retryMs or 1000
                end
                return 1000
            end
            if consume then
                redis.call('ZADD', key, now, member)
                redis.call('PEXPIRE', key, window + 60000)
            end
            return 0
            """,
            Long.class);

    record Decision(boolean allowed, int retryAfterSeconds) {
        static final Decision ALLOWED = new Decision(true, 0);
    }

    private final StringRedisTemplate redis;
    private final boolean redisEnabled;
    private final int actorLimit;
    private final int workspaceLimit;
    private final int recipientLimit;
    private final LongSupplier clockMillis;
    private final Consumer<String> rateLimited;
    private final AtomicLong seq = new AtomicLong();
    private final Map<String, Deque<Long>> localWindows = new ConcurrentHashMap<>();

    @Autowired
    InvitationRateLimiter(Environment env, StringRedisTemplate redis, ApplicationEventPublisher events) {
        this(
                redis,
                !env.getProperty("REDIS_URL", "").isBlank(),
                parseLimit(env.getProperty("RATE_LIMIT_INVITATION_ACTOR_10M"), 10),
                parseLimit(env.getProperty("RATE_LIMIT_INVITATION_WORKSPACE_24H"), 50),
                parseLimit(env.getProperty("RATE_LIMIT_INVITATION_RECIPIENT_24H"), 6),
                System::currentTimeMillis,
                gate -> BusinessEvent.EMAIL_RATE_LIMITED.record(events, "workspace_invitation", gate));
    }

    InvitationRateLimiter(
            StringRedisTemplate redis,
            boolean redisEnabled,
            int actorLimit,
            int workspaceLimit,
            int recipientLimit,
            LongSupplier clockMillis,
            Consumer<String> rateLimited) {
        this.rateLimited = rateLimited;
        this.redis = redis;
        this.redisEnabled = redisEnabled && redis != null;
        this.actorLimit = actorLimit;
        this.workspaceLimit = workspaceLimit;
        this.recipientLimit = recipientLimit;
        this.clockMillis = clockMillis;
    }

    Decision checkAdmission(UUID actorUserId, UUID workspaceId, String normalizedEmail) {
        int retry = 0;
        if (actorLimit > 0) {
            Decision d = evaluate(actorKey(actorUserId), TEN_MINUTES, actorLimit, false);
            if (!d.allowed()) {
                retry = Math.max(retry, d.retryAfterSeconds());
                rateLimited.accept("actor");
            }
        }
        if (workspaceLimit > 0) {
            Decision d = evaluate(workspaceKey(workspaceId), TWENTY_FOUR_HOURS, workspaceLimit, false);
            if (!d.allowed()) {
                retry = Math.max(retry, d.retryAfterSeconds());
                rateLimited.accept("workspace");
            }
        }
        if (recipientLimit > 0) {
            Decision d = evaluate(recipientKey(normalizedEmail), TWENTY_FOUR_HOURS, recipientLimit, false);
            if (!d.allowed()) {
                retry = Math.max(retry, d.retryAfterSeconds());
                rateLimited.accept("recipient");
            }
        }
        return retry > 0 ? new Decision(false, retry) : Decision.ALLOWED;
    }

    Decision checkActorOnly(UUID actorUserId) {
        if (actorLimit <= 0) {
            return Decision.ALLOWED;
        }
        return evaluate(actorKey(actorUserId), TEN_MINUTES, actorLimit, false);
    }

    void consumeActorOnly(UUID actorUserId) {
        if (actorLimit > 0) {
            evaluate(actorKey(actorUserId), TEN_MINUTES, Integer.MAX_VALUE, true);
        }
    }

    void consumeAll(UUID actorUserId, UUID workspaceId, String normalizedEmail) {
        if (actorLimit > 0) {
            evaluate(actorKey(actorUserId), TEN_MINUTES, Integer.MAX_VALUE, true);
        }
        if (workspaceLimit > 0) {
            evaluate(workspaceKey(workspaceId), TWENTY_FOUR_HOURS, Integer.MAX_VALUE, true);
        }
        if (recipientLimit > 0) {
            evaluate(recipientKey(normalizedEmail), TWENTY_FOUR_HOURS, Integer.MAX_VALUE, true);
        }
    }

    private Decision evaluate(String key, Duration window, int limit, boolean consume) {
        long now = clockMillis.getAsLong();
        long windowMs = window.toMillis();
        String member = now + ":" + seq.incrementAndGet() + ":" + UUID.randomUUID();
        if (redisEnabled) {
            try {
                Long retryMs = redis.execute(
                        SLIDING_WINDOW_SCRIPT,
                        java.util.List.of(key),
                        Long.toString(now),
                        Long.toString(windowMs),
                        Integer.toString(limit),
                        consume ? "1" : "0",
                        member);
                if (retryMs != null && retryMs > 0L) {
                    int retrySec = (int) Math.max(1L, (retryMs + 999L) / 1000L);
                    return new Decision(false, retrySec);
                }
                return Decision.ALLOWED;
            } catch (RuntimeException e) {
                LOG.warn("Redis invitation rate limiter unavailable, falling back to local memory");
            }
        }
        Deque<Long> bucket = localWindows.computeIfAbsent(key, k -> new ArrayDeque<>());
        synchronized (bucket) {
            long cutoff = now - windowMs;
            while (!bucket.isEmpty() && bucket.peekFirst() <= cutoff) {
                bucket.pollFirst();
            }
            if (!consume && bucket.size() >= limit) {
                long oldest = bucket.peekFirst();
                long retryMs = (oldest + windowMs) - now;
                int retrySec = (int) Math.max(1L, (retryMs + 999L) / 1000L);
                return new Decision(false, retrySec);
            }
            if (consume) {
                bucket.addLast(now);
            }
            return Decision.ALLOWED;
        }
    }

    private static String actorKey(UUID userId) {
        return "mul:rl:invite:actor:v1:" + userId;
    }

    private static String workspaceKey(UUID workspaceId) {
        return "mul:rl:invite:ws:v1:" + workspaceId;
    }

    private static String recipientKey(String email) {
        String normalized = email == null ? "" : email.strip().toLowerCase(Locale.ROOT);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(normalized.getBytes(StandardCharsets.UTF_8));
            return "mul:rl:invite:rcpt:v1:" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int parseLimit(String raw, int defaultLimit) {
        if (raw == null || raw.isBlank()) {
            return defaultLimit;
        }
        try {
            int parsed = Integer.parseInt(raw.strip());
            return parsed <= 0 ? 0 : parsed;
        } catch (NumberFormatException e) {
            return defaultLimit;
        }
    }
}
