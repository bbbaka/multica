package ai.multica.server.channels;

import ai.multica.server.channels.ChannelCryptoSupport.ChannelApiException;
import ai.multica.server.channels.ChannelCryptoSupport.SecretBox;
import ai.multica.server.reads.ReadContext;
import java.io.IOException;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * The public status hash uses the Go install-session fields. Only Java jobs have the extra
 * encrypted payload, next poll time and lease. A Go session can be read but never claimed.
 */
@Component
final class LarkInstallSessions {
    static final String PREFIX = "mul:lark:install:";
    static final String DUE = "mul:lark:polling";
    private static final long RETENTION = 1800;
    private static final long LEASE = 60_000;
    private static final DefaultRedisScript<Long> CREATE = new DefaultRedisScript<>("""
            if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
            redis.call('HSET', KEYS[1], 'w', ARGV[1], 'i', ARGV[2], 'e', ARGV[3], 'j', ARGV[4], 'd', ARGV[5])
            redis.call('EXPIRE', KEYS[1], ARGV[6])
            return 1
            """, Long.class);
    private static final DefaultRedisScript<String> CLAIM = new DefaultRedisScript<>("""
            local job = redis.call('HGET', KEYS[1], 'j')
            if not job or redis.call('HEXISTS', KEYS[1], 's') == 1 then return 'gone' end
            if tonumber(redis.call('HGET', KEYS[1], 'd')) > tonumber(ARGV[1]) then return nil end
            redis.call('HSET', KEYS[1], 'd', ARGV[2], 't', ARGV[3])
            return job
            """, String.class);
    private static final DefaultRedisScript<Long> SAVE = new DefaultRedisScript<>("""
            if redis.call('HGET', KEYS[1], 't') ~= ARGV[1] then return 0 end
            if redis.call('HEXISTS', KEYS[1], 's') == 1 then return 0 end
            redis.call('HSET', KEYS[1], 'j', ARGV[2], 'd', ARGV[3])
            if ARGV[4] == 'release' then redis.call('HDEL', KEYS[1], 't') end
            return 1
            """, Long.class);
    private static final DefaultRedisScript<Long> FINISH = new DefaultRedisScript<>("""
            if redis.call('HGET', KEYS[1], 't') ~= ARGV[1] then return 0 end
            if redis.call('HEXISTS', KEYS[1], 's') == 1 then return 0 end
            redis.call('HSET', KEYS[1], 's', ARGV[2], 'n', ARGV[3], 'r', ARGV[4], 'm', ARGV[5])
            redis.call('HDEL', KEYS[1], 'j', 't', 'd')
            redis.call('EXPIRE', KEYS[1], ARGV[6])
            return 1
            """, Long.class);

    record Job(String id, UUID workspace, UUID agent, UUID user, String region, long expires,
               long interval, String device, String clientId, String secret, String openId) {
        Job retry(String nextRegion, long delay) {
            return new Job(id, workspace, agent, user, nextRegion, expires, delay, device, clientId, secret, openId);
        }

        Job authorized(String app, String appSecret, String installer) {
            return new Job(id, workspace, agent, user, region, expires, interval, "", app, appSecret, installer);
        }

        @Override public String toString() { return "Lark install " + id; }
    }

    record Claim(Job job, String lease) {}

    private final StringRedisTemplate redis;
    private final Map<String, Map<String, String>> local = new ConcurrentHashMap<>();

    LarkInstallSessions(StringRedisTemplate redis, Environment env) {
        this.redis = env.getProperty("REDIS_URL", "").isBlank() ? null : redis;
    }

    private static String encode(Job job, SecretBox box) {
        try {
            return box.sealToBase64(ChannelCryptoSupport.JSON.writeValueAsString(job));
        } catch (IOException e) {
            throw new ChannelApiException(500, "could not persist Lark install session");
        }
    }

    String begin(ReadContext ctx, UUID agent, String region, String device, int expiresIn, long interval, SecretBox box) {
        String id = Base64.getUrlEncoder().withoutPadding().encodeToString(HexFormat.of().parseHex(ChannelCryptoSupport.randomHex(24)));
        Instant expires = Instant.now().plusSeconds(expiresIn);
        Job job = new Job(id, ctx.workspaceId(), agent, ctx.userId(), region, expires.toEpochMilli(), interval, device, "", "", "");
        String sealed = encode(job, box);
        long due = System.currentTimeMillis() + interval;
        if (redis == null) {
            local.put(id, new HashMap<>(Map.of("w", ctx.workspaceId().toString(), "i", ctx.userId().toString(),
                    "e", expires.toString(), "j", sealed, "d", Long.toString(due),
                    "until", Long.toString(expires.plusSeconds(RETENTION).toEpochMilli()))));
        } else {
            Long created = redis.execute(CREATE, List.of(PREFIX + id), ctx.workspaceId().toString(), ctx.userId().toString(),
                    expires.toString(), sealed, Long.toString(due), Long.toString(expiresIn + RETENTION));
            if (!Long.valueOf(1).equals(created)) throw new ChannelApiException(502, "could not register Lark session");
            // The index is only a hint. Each hash independently fences the next poll, even across Redis slots.
            redis.opsForZSet().add(DUE, id, due);
        }
        return id;
    }

    private synchronized Map<String, String> read(String id) {
        if (redis != null) return redis.<String, String>opsForHash().entries(PREFIX + id);
        Map<String, String> state = local.get(id);
        if (state == null) return Map.of();
        if (Long.parseLong(state.get("until")) < System.currentTimeMillis()) {
            local.remove(id);
            return Map.of();
        }
        return Map.copyOf(state);
    }

    Map<String, Object> status(ReadContext ctx, String id) {
        if (!id.matches("[A-Za-z0-9_-]{1,64}")) throw new ChannelApiException(404, "install session not found");
        var fields = read(id);
        if (!ctx.workspaceId().toString().equals(fields.get("w"))
                || !("owner".equals(ctx.role()) || "admin".equals(ctx.role()) || ctx.userId().toString().equals(fields.get("i")))) {
            throw new ChannelApiException(404, "install session not found");
        }
        String status = fields.getOrDefault("s", "pending");
        if ("pending".equals(status) && !Instant.parse(fields.get("e")).isAfter(Instant.now())) {
            return Map.of("status", "error", "error_reason", "expired", "error_message", "QR code expired");
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", status);
        if (!fields.getOrDefault("n", "").isEmpty()) out.put("installation_id", fields.get("n"));
        if (!fields.getOrDefault("r", "").isEmpty()) out.put("error_reason", fields.get("r"));
        if (!fields.getOrDefault("m", "").isEmpty()) out.put("error_message", fields.get("m"));
        return out;
    }

    List<String> due() {
        long now = System.currentTimeMillis();
        if (redis != null) {
            var ids = redis.opsForZSet().rangeByScore(DUE, 0, now, 0, 128);
            return ids == null ? List.of() : List.copyOf(ids);
        }
        return local.keySet().stream().filter(id -> {
            var data = read(id);
            return data.containsKey("j") && Long.parseLong(data.get("d")) <= now;
        }).limit(128).toList();
    }

    Claim claim(String id, SecretBox box) {
        long now = System.currentTimeMillis();
        String lease = ChannelCryptoSupport.randomHex(16);
        String sealed;
        if (redis != null) {
            sealed = redis.execute(CLAIM, List.of(PREFIX + id), Long.toString(now), Long.toString(now + LEASE), lease);
            if (sealed == null) return null;
            if ("gone".equals(sealed)) {
                redis.opsForZSet().remove(DUE, id);
                return null;
            }
            redis.opsForZSet().add(DUE, id, now + LEASE);
        } else {
            synchronized (this) {
                var state = local.get(id);
                if (state == null || !state.containsKey("j") || Long.parseLong(state.get("d")) > now) return null;
                state.put("t", lease);
                state.put("d", Long.toString(now + LEASE));
                sealed = state.get("j");
            }
        }
        try {
            Job job = ChannelCryptoSupport.JSON.readValue(box.openBase64ToString(sealed), Job.class);
            if (!id.equals(job.id())) throw new IOException("Mismatched session");
            return new Claim(job, lease);
        } catch (IOException | ChannelApiException ignored) {
            finish(id, lease, null, "internal_error", "Install session state could not be decrypted");
            return null;
        }
    }

    boolean save(Claim claim, Job job, SecretBox box, boolean release) {
        String sealed = encode(job, box);
        long due = System.currentTimeMillis() + (release ? job.interval() : LEASE);
        if (redis != null) {
            Long updated = redis.execute(SAVE, List.of(PREFIX + job.id()), claim.lease(), sealed, Long.toString(due),
                    release ? "release" : "renew");
            if (!Long.valueOf(1).equals(updated)) return false;
            redis.opsForZSet().add(DUE, job.id(), due);
            return true;
        }
        synchronized (this) {
            var state = local.get(job.id());
            if (state == null || !claim.lease().equals(state.get("t"))) return false;
            state.put("j", sealed);
            state.put("d", Long.toString(due));
            if (release) state.remove("t");
            return true;
        }
    }

    void finish(String id, String lease, UUID installation, String reason, String message) {
        String status = installation == null ? "error" : "success";
        String installed = installation == null ? "" : installation.toString();
        if (redis != null) {
            Long updated = redis.execute(FINISH, List.of(PREFIX + id), lease, status, installed, reason, message, Long.toString(RETENTION));
            if (Long.valueOf(1).equals(updated)) redis.opsForZSet().remove(DUE, id);
            return;
        }
        synchronized (this) {
            var state = local.get(id);
            if (state == null || !lease.equals(state.get("t"))) return;
            state.keySet().removeAll(List.of("t", "j", "d"));
            state.putAll(Map.of("s", status, "n", installed, "r", reason, "m", message,
                    "until", Long.toString(Instant.now().plusSeconds(RETENTION).toEpochMilli())));
        }
    }
}
