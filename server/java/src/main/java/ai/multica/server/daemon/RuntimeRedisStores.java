package ai.multica.server.daemon;

import ai.multica.server.UuidV7;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.DaemonModels.PendingIdHint;
import ai.multica.server.daemon.DaemonModels.PendingSkillImportHint;
import ai.multica.server.daemon.DaemonModels.PendingUpdateHint;
import ai.multica.server.daemon.DaemonModels.RuntimeRow;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * Redis-backed (with automatic in-memory fallback when {@code REDIS_URL} is blank) runtime liveness,
 * claim caches, model catalog cache, and pending-work stores for local skills, skill imports,
 * model lists, and CLI updates.
 */
@Component
public class RuntimeRedisStores {
    public static final Duration LIVENESS_TTL = Duration.ofSeconds(90);
    public static final Duration LOCAL_SKILL_PENDING_TIMEOUT = Duration.ofMinutes(3);
    public static final Duration LOCAL_SKILL_RUNNING_TIMEOUT = Duration.ofSeconds(60);
    public static final Duration MODEL_LIST_PENDING_TIMEOUT = Duration.ofSeconds(30);
    public static final Duration MODEL_LIST_RUNNING_TIMEOUT = Duration.ofSeconds(60);
    public static final Duration MODEL_CATALOG_TTL = Duration.ofHours(24);
    public static final Duration MODEL_CATALOG_REVALIDATE_AFTER = Duration.ofSeconds(60);
    public static final Duration UPDATE_PENDING_TIMEOUT = Duration.ofSeconds(120);
    public static final Duration UPDATE_SCHEDULED_TIMEOUT = Duration.ofHours(24);
    public static final Duration UPDATE_RUNNING_TIMEOUT = Duration.ofSeconds(150);
    public static final int MAX_LOCAL_SKILL_IMPORT_BATCH = 10;

    private static final DefaultRedisScript<Long> CLAIM_PENDING_LUA = new DefaultRedisScript<>(
            "if redis.call('ZREM', KEYS[1], ARGV[1]) == 1 then "
                    + "redis.call('SET', KEYS[2], ARGV[2], 'EX', tonumber(ARGV[3])); return 1 "
                    + "else return 0 end",
            Long.class);

    private static final DefaultRedisScript<Long> CREATE_UPDATE_LUA = new DefaultRedisScript<>(
            "local active = redis.call('GET', KEYS[1]); "
                    + "if active then "
                    + "  local existingKey = 'mul:{runtime_pending}:update:req:' .. active; "
                    + "  if redis.call('EXISTS', existingKey) == 1 then return 0 end; "
                    + "  redis.call('DEL', KEYS[1]); "
                    + "end; "
                    + "redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[3])); "
                    + "redis.call('SET', KEYS[2], ARGV[2], 'EX', tonumber(ARGV[3])); "
                    + "redis.call('ZADD', KEYS[3], tonumber(ARGV[4]), ARGV[1]); "
                    + "redis.call('EXPIRE', KEYS[3], tonumber(ARGV[3])); "
                    + "return 1",
            Long.class);

    private static final DefaultRedisScript<Long> CAS_LUA = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                    + "redis.call('SET', KEYS[1], ARGV[2], 'EX', tonumber(ARGV[3])); return 1 "
                    + "else return 0 end",
            Long.class);

    private static final DefaultRedisScript<Long> DELETE_IF_VALUE_LUA = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end",
            Long.class);

    private final StringRedisTemplate redis;
    private final boolean useRedis;
    private final ObjectMapper json;

    // In-memory fallbacks when REDIS_URL is blank.
    private final Map<UUID, Instant> memLiveness = new ConcurrentHashMap<>();
    private final Map<String, LocalSkillListEnvelope> memSkillLists = new ConcurrentHashMap<>();
    private final Map<UUID, Deque<String>> memSkillListsPending = new ConcurrentHashMap<>();
    private final Map<String, LocalSkillImportEnvelope> memSkillImports = new ConcurrentHashMap<>();
    private final Map<UUID, Deque<String>> memSkillImportsPending = new ConcurrentHashMap<>();
    private final Map<String, ModelListEnvelope> memModelLists = new ConcurrentHashMap<>();
    private final Map<UUID, Deque<String>> memModelListsPending = new ConcurrentHashMap<>();
    private final Map<UUID, ModelCatalogSnapshot> memModelCatalog = new ConcurrentHashMap<>();
    private final Map<String, UpdateEnvelope> memUpdates = new ConcurrentHashMap<>();
    private final Map<String, String> memActiveUpdates = new ConcurrentHashMap<>();
    private final Map<UUID, Deque<String>> memUpdatesPending = new ConcurrentHashMap<>();
    private final Map<UUID, AtomicLong> memClaimVersions = new ConcurrentHashMap<>();
    private final Map<UUID, EmptyClaimMarker> memEmptyClaims = new ConcurrentHashMap<>();
    private final Map<UUID, Instant> memReclaimBackstop = new ConcurrentHashMap<>();
    private final Map<UUID, AtomicLong> memSupplementGateVersion = new ConcurrentHashMap<>();
    private final Map<UUID, SupplementIdleMarker> memSupplementIdle = new ConcurrentHashMap<>();

    @Autowired
    public RuntimeRedisStores(
            Environment env,
            ObjectProvider<StringRedisTemplate> redisProvider,
            ObjectMapper json) {
        String redisUrl = env == null ? "" : env.getProperty("REDIS_URL", "").strip();
        StringRedisTemplate candidate = redisProvider == null ? null : redisProvider.getIfAvailable();
        this.useRedis = candidate != null && !redisUrl.isEmpty();
        this.redis = this.useRedis ? candidate : null;
        this.json = json;
    }

    public static RuntimeRedisStores inMemory(ObjectMapper json) {
        return new RuntimeRedisStores(null, null, json);
    }

    public boolean isUsingRedis() {
        return useRedis;
    }

    // =========================================================================
    // 1. Runtime Liveness Store (mul:runtime:hb:<runtimeId>)
    // =========================================================================

    public void recordHeartbeat(UUID runtimeId) {
        if (runtimeId == null) {
            return;
        }
        if (useRedis) {
            try {
                redis.opsForValue().set("mul:runtime:hb:" + runtimeId, "1", LIVENESS_TTL);
                return;
            } catch (RuntimeException ignored) {
                // Fall back to in-memory record on transient Redis unavailability in non-strict mode.
            }
        }
        memLiveness.put(runtimeId, Instant.now().plus(LIVENESS_TTL));
    }

    public void forgetLiveness(UUID runtimeId) {
        if (runtimeId == null) {
            return;
        }
        memLiveness.remove(runtimeId);
        if (useRedis) {
            try {
                redis.delete("mul:runtime:hb:" + runtimeId);
            } catch (RuntimeException ignored) {
            }
        }
    }

    // Pipeline independent GETs because heartbeat keys do not share a Redis Cluster slot.
    // As in the Go sweeper, a failed batch leaves the PostgreSQL freshness check authoritative.
    Set<UUID> liveRuntimeIds(List<UUID> candidates) {
        if (!useRedis || candidates.isEmpty()) return Set.of();
        try {
            List<Object> values = redis.executePipelined((RedisCallback<Object>) connection -> {
                for (UUID id : candidates) {
                    connection.stringCommands().get(redis.getStringSerializer().serialize("mul:runtime:hb:" + id));
                }
                return null;
            });
            if (values.size() != candidates.size()) return Set.of();
            Set<UUID> live = new HashSet<>();
            for (int i = 0; i < values.size(); i++) {
                if (values.get(i) != null) live.add(candidates.get(i));
            }
            return live;
        } catch (RuntimeException e) {
            org.slf4j.LoggerFactory.getLogger(RuntimeRedisStores.class)
                    .warn("Runtime heartbeat read failed, using database freshness ({})", e.getClass().getSimpleName());
            return Set.of();
        }
    }

    public boolean isAlive(UUID runtimeId) {
        if (runtimeId == null) {
            return false;
        }
        if (useRedis) {
            try {
                return "1".equals(redis.opsForValue().get("mul:runtime:hb:" + runtimeId));
            } catch (RuntimeException ignored) {
            }
        }
        Instant expires = memLiveness.get(runtimeId);
        return expires != null && expires.isAfter(Instant.now());
    }

    // =========================================================================
    // 2. EmptyClaimCache & ReclaimCheckCache & TaskSupplementClaimGate
    // =========================================================================

    private record EmptyClaimMarker(long version, Instant expiresAt) {}

    public record SupplementIdleMarker(
            long version,
            UUID workspaceId,
            UUID runtimeId,
            String runtimeDaemonId,
            UUID runtimeOwnerId,
            Instant expiresAt) {}

    public void bumpClaimVersion(UUID runtimeId) {
        if (runtimeId == null) {
            return;
        }
        memClaimVersions.computeIfAbsent(runtimeId, k -> new AtomicLong()).incrementAndGet();
        memEmptyClaims.remove(runtimeId);
        if (useRedis) {
            try {
                String verKey = "mul:claim:runtime:version:" + runtimeId;
                redis.opsForValue().increment(verKey);
                redis.expire(verKey, Duration.ofHours(24));
                redis.delete("mul:claim:runtime:empty:" + runtimeId);
            } catch (RuntimeException ignored) {
            }
        }
    }

    public long currentClaimVersion(UUID runtimeId) {
        if (useRedis) {
            try {
                String raw = redis.opsForValue().get("mul:claim:runtime:version:" + runtimeId);
                return raw == null ? 0L : Long.parseLong(raw);
            } catch (RuntimeException ignored) {
            }
        }
        AtomicLong v = memClaimVersions.get(runtimeId);
        return v == null ? 0L : v.get();
    }

    public boolean isKnownEmptyClaim(UUID runtimeId) {
        if (runtimeId == null) {
            return false;
        }
        if (useRedis) {
            try {
                List<String> vals = redis.opsForValue().multiGet(List.of(
                        "mul:claim:runtime:version:" + runtimeId,
                        "mul:claim:runtime:empty:" + runtimeId));
                if (vals != null && vals.size() == 2 && vals.get(1) != null) {
                    String currentVer = vals.get(0) == null ? "0" : vals.get(0);
                    return currentVer.equals(vals.get(1));
                }
                return false;
            } catch (RuntimeException ignored) {
            }
        }
        EmptyClaimMarker marker = memEmptyClaims.get(runtimeId);
        if (marker == null || !marker.expiresAt().isAfter(Instant.now())) {
            return false;
        }
        return marker.version() == currentClaimVersion(runtimeId);
    }

    public void markEmptyClaim(UUID runtimeId, long observedVersion) {
        if (runtimeId == null) {
            return;
        }
        if (currentClaimVersion(runtimeId) != observedVersion) {
            return;
        }
        memEmptyClaims.put(runtimeId, new EmptyClaimMarker(observedVersion, Instant.now().plus(Duration.ofMinutes(3))));
        if (useRedis) {
            try {
                redis.opsForValue().set(
                        "mul:claim:runtime:empty:" + runtimeId,
                        Long.toString(observedVersion),
                        Duration.ofMinutes(3));
            } catch (RuntimeException ignored) {
            }
        }
    }

    public void forgetReclaimHint(UUID runtimeId, UUID taskId) {
        if (runtimeId == null) {
            return;
        }
        memReclaimBackstop.remove(runtimeId);
        if (useRedis && taskId != null) {
            try {
                redis.opsForZSet().remove("mul:claim:runtime:reclaim-schedule:" + runtimeId, taskId.toString());
            } catch (RuntimeException ignored) {
            }
        }
    }

    public void bumpSupplementGate(UUID taskId) {
        if (taskId == null) {
            return;
        }
        memSupplementGateVersion.computeIfAbsent(taskId, k -> new AtomicLong()).incrementAndGet();
        memSupplementIdle.remove(taskId);
        if (useRedis) {
            try {
                String verKey = "mul:task_supplement_gate:{" + taskId + "}:version";
                redis.opsForValue().increment(verKey);
                redis.expire(verKey, Duration.ofHours(24));
                redis.delete("mul:task_supplement_gate:{" + taskId + "}:idle");
            } catch (RuntimeException ignored) {
            }
        }
    }

    public long currentSupplementGateVersion(UUID taskId) {
        if (useRedis) {
            try {
                String raw = redis.opsForValue().get("mul:task_supplement_gate:{" + taskId + "}:version");
                return raw == null ? 0L : Long.parseLong(raw);
            } catch (RuntimeException ignored) {
            }
        }
        AtomicLong v = memSupplementGateVersion.get(taskId);
        return v == null ? 0L : v.get();
    }

    public SupplementIdleMarker checkSupplementIdle(UUID taskId) {
        SupplementIdleMarker m = memSupplementIdle.get(taskId);
        if (m != null && m.expiresAt().isAfter(Instant.now()) && m.version() == currentSupplementGateVersion(taskId)) {
            return m;
        }
        return null;
    }

    public void markSupplementIdle(
            UUID taskId,
            long observedVersion,
            UUID workspaceId,
            UUID runtimeId,
            String runtimeDaemonId,
            UUID runtimeOwnerId) {
        if (taskId == null || currentSupplementGateVersion(taskId) != observedVersion) {
            return;
        }
        memSupplementIdle.put(taskId, new SupplementIdleMarker(
                observedVersion,
                workspaceId,
                runtimeId,
                runtimeDaemonId,
                runtimeOwnerId,
                Instant.now().plus(Duration.ofMinutes(5))));
    }

    // =========================================================================
    // 3. Local Skill List Store
    // =========================================================================

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record LocalSkillListView(
            String id,
            String runtime_id,
            String status,
            JsonNode skills,
            boolean supported,
            JsonNode mcp_servers,
            boolean mcp_supported,
            String error,
            String created_at,
            String updated_at) {}

    private record LocalSkillListEnvelope(LocalSkillListView r, String s) {}

    private static String skillListReqKey(String reqId) {
        return "mul:{runtime_pending}:local_skill:list:" + reqId;
    }

    private static String skillListPendingKey(UUID runtimeId) {
        return "mul:{runtime_pending}:local_skill:list:pending:" + runtimeId;
    }

    public LocalSkillListView createLocalSkillListRequest(UUID runtimeId) {
        String id = UuidV7.next().toString();
        String now = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        LocalSkillListView view = new LocalSkillListView(
                id, runtimeId.toString(), "pending", null, false, null, false, null, now, now);
        LocalSkillListEnvelope env = new LocalSkillListEnvelope(view, null);
        saveSkillListEnvelope(id, env);
        if (useRedis) {
            String zkey = skillListPendingKey(runtimeId);
            redis.opsForZSet().add(zkey, id, System.nanoTime());
            redis.expire(zkey, Duration.ofMinutes(10));
        } else {
            memSkillListsPending.computeIfAbsent(runtimeId, k -> new ConcurrentLinkedDeque<>()).addLast(id);
        }
        return view;
    }

    public LocalSkillListView getLocalSkillListRequest(UUID runtimeId, String reqId) {
        LocalSkillListEnvelope env = loadSkillListEnvelope(reqId);
        if (env == null || env.r() == null || !runtimeId.toString().equals(env.r().runtime_id())) {
            return null;
        }
        return applySkillListLazyTimeout(reqId, env);
    }

    public PendingIdHint popPendingLocalSkillList(UUID runtimeId) {
        Instant now = Instant.now();
        if (useRedis) {
            Set<String> candidates = redis.opsForZSet().range(skillListPendingKey(runtimeId), 0, 4);
            if (candidates == null || candidates.isEmpty()) {
                return null;
            }
            for (String reqId : candidates) {
                LocalSkillListEnvelope env = loadSkillListEnvelope(reqId);
                if (env == null || env.r() == null || !"pending".equals(env.r().status())) {
                    redis.opsForZSet().remove(skillListPendingKey(runtimeId), reqId);
                    continue;
                }
                LocalSkillListView checked = applySkillListLazyTimeout(reqId, env);
                if (!"pending".equals(checked.status())) {
                    redis.opsForZSet().remove(skillListPendingKey(runtimeId), reqId);
                    continue;
                }
                String ts = DaemonRuntimeCatalog.formatRfc3339(now);
                LocalSkillListView running = new LocalSkillListView(
                        checked.id(), checked.runtime_id(), "running", null, false, null, false, null, checked.created_at(), ts);
                LocalSkillListEnvelope next = new LocalSkillListEnvelope(running, ts);
                Long claimed = redis.execute(
                        CLAIM_PENDING_LUA,
                        List.of(skillListPendingKey(runtimeId), skillListReqKey(reqId)),
                        reqId,
                        toJson(next),
                        "300");
                if (Long.valueOf(1L).equals(claimed)) {
                    return new PendingIdHint(reqId);
                }
            }
            return null;
        }
        Deque<String> q = memSkillListsPending.get(runtimeId);
        if (q == null) {
            return null;
        }
        String reqId;
        while ((reqId = q.pollFirst()) != null) {
            LocalSkillListEnvelope env = memSkillLists.get(reqId);
            if (env == null || env.r() == null) {
                continue;
            }
            LocalSkillListView checked = applySkillListLazyTimeout(reqId, env);
            if (!"pending".equals(checked.status())) {
                continue;
            }
            String ts = DaemonRuntimeCatalog.formatRfc3339(now);
            LocalSkillListView running = new LocalSkillListView(
                    checked.id(), checked.runtime_id(), "running", null, false, null, false, null, checked.created_at(), ts);
            memSkillLists.put(reqId, new LocalSkillListEnvelope(running, ts));
            return new PendingIdHint(reqId);
        }
        return null;
    }

    public boolean reportLocalSkillListResult(
            UUID runtimeId,
            String reqId,
            String status,
            JsonNode skills,
            boolean supported,
            JsonNode mcpServers,
            boolean mcpSupported,
            String error) {
        LocalSkillListEnvelope env = loadSkillListEnvelope(reqId);
        if (env == null || env.r() == null || !runtimeId.toString().equals(env.r().runtime_id())) {
            return false;
        }
        LocalSkillListView current = env.r();
        if ("completed".equals(current.status()) || "failed".equals(current.status()) || "timeout".equals(current.status())) {
            return true; // Idempotent 200 if already terminal.
        }
        removePendingZset(skillListPendingKey(runtimeId), memSkillListsPending.get(runtimeId), reqId);
        String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        LocalSkillListView updated;
        if ("completed".equals(status)) {
            updated = new LocalSkillListView(
                    current.id(),
                    current.runtime_id(),
                    "completed",
                    skills == null || skills.isNull() ? json.createArrayNode() : skills,
                    supported,
                    mcpServers == null || mcpServers.isNull() ? json.createArrayNode() : mcpServers,
                    mcpSupported,
                    null,
                    current.created_at(),
                    ts);
        } else {
            updated = new LocalSkillListView(
                    current.id(),
                    current.runtime_id(),
                    "failed",
                    null,
                    false,
                    null,
                    false,
                    error == null || error.isBlank() ? "local skill discovery failed" : error,
                    current.created_at(),
                    ts);
        }
        saveSkillListEnvelope(reqId, new LocalSkillListEnvelope(updated, env.s()));
        return true;
    }

    private LocalSkillListView applySkillListLazyTimeout(String reqId, LocalSkillListEnvelope env) {
        LocalSkillListView v = env.r();
        Instant now = Instant.now();
        if ("pending".equals(v.status())) {
            Instant created = DaemonRuntimeCatalog.parseRfc3339(v.created_at());
            if (created != null && Duration.between(created, now).compareTo(LOCAL_SKILL_PENDING_TIMEOUT) > 0) {
                LocalSkillListView timedOut = new LocalSkillListView(
                        v.id(), v.runtime_id(), "timeout", null, false, null, false,
                        "daemon did not respond within 3 minutes", v.created_at(), DaemonRuntimeCatalog.formatRfc3339(now));
                saveSkillListEnvelope(reqId, new LocalSkillListEnvelope(timedOut, env.s()));
                return timedOut;
            }
        } else if ("running".equals(v.status())) {
            Instant started = DaemonRuntimeCatalog.parseRfc3339(env.s() != null ? env.s() : v.updated_at());
            if (started != null && Duration.between(started, now).compareTo(LOCAL_SKILL_RUNNING_TIMEOUT) > 0) {
                LocalSkillListView timedOut = new LocalSkillListView(
                        v.id(), v.runtime_id(), "timeout", null, false, null, false,
                        "daemon did not finish within 60 seconds", v.created_at(), DaemonRuntimeCatalog.formatRfc3339(now));
                saveSkillListEnvelope(reqId, new LocalSkillListEnvelope(timedOut, env.s()));
                return timedOut;
            }
        }
        return v;
    }

    private void saveSkillListEnvelope(String reqId, LocalSkillListEnvelope env) {
        if (useRedis) {
            redis.opsForValue().set(skillListReqKey(reqId), toJson(env), Duration.ofMinutes(5));
        } else {
            memSkillLists.put(reqId, env);
        }
    }

    private LocalSkillListEnvelope loadSkillListEnvelope(String reqId) {
        if (useRedis) {
            String raw = redis.opsForValue().get(skillListReqKey(reqId));
            return raw == null ? null : fromJson(raw, LocalSkillListEnvelope.class);
        }
        return memSkillLists.get(reqId);
    }

    // =========================================================================
    // 4. Local Skill Import Store
    // =========================================================================

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record SkillImportConflictView(
            String existing_skill_id,
            String existing_created_by,
            boolean can_overwrite) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record LocalSkillImportView(
            String id,
            String runtime_id,
            String workspace_id,
            String skill_key,
            String name,
            String description,
            String action,
            String target_skill_id,
            Boolean supports_conflict,
            String status,
            JsonNode skill,
            SkillImportConflictView conflict,
            String error,
            String created_at,
            String updated_at) {}

    public record LocalSkillImportEnvelope(LocalSkillImportView r, String c, String s) {}

    private static String skillImportReqKey(String reqId) {
        return "mul:{runtime_pending}:local_skill:import:" + reqId;
    }

    private static String skillImportPendingKey(UUID runtimeId) {
        return "mul:{runtime_pending}:local_skill:import:pending:" + runtimeId;
    }

    public LocalSkillImportView createLocalSkillImportRequest(
            UUID runtimeId,
            UUID workspaceId,
            UUID creatorId,
            String skillKey,
            String name,
            String description,
            String action,
            UUID targetSkillId,
            boolean supportsConflict) {
        String id = UuidV7.next().toString();
        String now = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        LocalSkillImportView view = new LocalSkillImportView(
                id,
                runtimeId.toString(),
                workspaceId.toString(),
                skillKey,
                name == null || name.isBlank() ? null : name,
                description == null || description.isBlank() ? null : description,
                action == null || action.isBlank() ? "create" : action,
                targetSkillId == null ? null : targetSkillId.toString(),
                supportsConflict,
                "pending",
                null,
                null,
                null,
                now,
                now);
        LocalSkillImportEnvelope env = new LocalSkillImportEnvelope(view, creatorId.toString(), null);
        saveSkillImportEnvelope(id, env);
        if (useRedis) {
            String zkey = skillImportPendingKey(runtimeId);
            redis.opsForZSet().add(zkey, id, System.nanoTime());
            redis.expire(zkey, Duration.ofMinutes(10));
        } else {
            memSkillImportsPending.computeIfAbsent(runtimeId, k -> new ConcurrentLinkedDeque<>()).addLast(id);
        }
        return view;
    }

    public LocalSkillImportEnvelope getLocalSkillImportEnvelope(UUID runtimeId, String reqId) {
        LocalSkillImportEnvelope env = loadSkillImportEnvelope(reqId);
        if (env == null || env.r() == null || !runtimeId.toString().equals(env.r().runtime_id())) {
            return null;
        }
        LocalSkillImportView checked = applySkillImportLazyTimeout(reqId, env);
        return checked == env.r() ? env : new LocalSkillImportEnvelope(checked, env.c(), env.s());
    }

    public List<PendingSkillImportHint> popPendingLocalSkillImports(UUID runtimeId, int maxCount) {
        int limit = Math.max(1, Math.min(maxCount, MAX_LOCAL_SKILL_IMPORT_BATCH));
        List<PendingSkillImportHint> popped = new ArrayList<>();
        Instant now = Instant.now();

        if (useRedis) {
            Set<String> candidates = redis.opsForZSet().range(skillImportPendingKey(runtimeId), 0, limit + 5L);
            if (candidates == null || candidates.isEmpty()) {
                return List.of();
            }
            for (String reqId : candidates) {
                if (popped.size() >= limit) {
                    break;
                }
                LocalSkillImportEnvelope env = loadSkillImportEnvelope(reqId);
                if (env == null || env.r() == null || !"pending".equals(env.r().status())) {
                    redis.opsForZSet().remove(skillImportPendingKey(runtimeId), reqId);
                    continue;
                }
                LocalSkillImportView checked = applySkillImportLazyTimeout(reqId, env);
                if (!"pending".equals(checked.status())) {
                    redis.opsForZSet().remove(skillImportPendingKey(runtimeId), reqId);
                    continue;
                }
                String ts = DaemonRuntimeCatalog.formatRfc3339(now);
                LocalSkillImportView running = new LocalSkillImportView(
                        checked.id(), checked.runtime_id(), checked.workspace_id(), checked.skill_key(),
                        checked.name(), checked.description(), checked.action(), checked.target_skill_id(),
                        checked.supports_conflict(), "running", null, null, null, checked.created_at(), ts);
                LocalSkillImportEnvelope next = new LocalSkillImportEnvelope(running, env.c(), ts);
                Long claimed = redis.execute(
                        CLAIM_PENDING_LUA,
                        List.of(skillImportPendingKey(runtimeId), skillImportReqKey(reqId)),
                        reqId,
                        toJson(next),
                        "300");
                if (Long.valueOf(1L).equals(claimed)) {
                    popped.add(new PendingSkillImportHint(reqId, checked.skill_key()));
                }
            }
            return List.copyOf(popped);
        }

        Deque<String> q = memSkillImportsPending.get(runtimeId);
        if (q == null) {
            return List.of();
        }
        String reqId;
        while (popped.size() < limit && (reqId = q.pollFirst()) != null) {
            LocalSkillImportEnvelope env = memSkillImports.get(reqId);
            if (env == null || env.r() == null) {
                continue;
            }
            LocalSkillImportView checked = applySkillImportLazyTimeout(reqId, env);
            if (!"pending".equals(checked.status())) {
                continue;
            }
            String ts = DaemonRuntimeCatalog.formatRfc3339(now);
            LocalSkillImportView running = new LocalSkillImportView(
                    checked.id(), checked.runtime_id(), checked.workspace_id(), checked.skill_key(),
                    checked.name(), checked.description(), checked.action(), checked.target_skill_id(),
                    checked.supports_conflict(), "running", null, null, null, checked.created_at(), ts);
            memSkillImports.put(reqId, new LocalSkillImportEnvelope(running, env.c(), ts));
            popped.add(new PendingSkillImportHint(reqId, checked.skill_key()));
        }
        return List.copyOf(popped);
    }

    public void completeLocalSkillImport(UUID runtimeId, String reqId, JsonNode skillPayload) {
        LocalSkillImportEnvelope env = loadSkillImportEnvelope(reqId);
        if (env == null || env.r() == null) {
            return;
        }
        removePendingZset(skillImportPendingKey(runtimeId), memSkillImportsPending.get(runtimeId), reqId);
        LocalSkillImportView cur = env.r();
        String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        LocalSkillImportView updated = new LocalSkillImportView(
                cur.id(), cur.runtime_id(), cur.workspace_id(), cur.skill_key(),
                cur.name(), cur.description(), cur.action(), cur.target_skill_id(),
                cur.supports_conflict(), "completed", skillPayload, null, null, cur.created_at(), ts);
        saveSkillImportEnvelope(reqId, new LocalSkillImportEnvelope(updated, env.c(), env.s()));
    }

    public void conflictLocalSkillImport(UUID runtimeId, String reqId, SkillImportConflictView conflict, String message) {
        LocalSkillImportEnvelope env = loadSkillImportEnvelope(reqId);
        if (env == null || env.r() == null) {
            return;
        }
        removePendingZset(skillImportPendingKey(runtimeId), memSkillImportsPending.get(runtimeId), reqId);
        LocalSkillImportView cur = env.r();
        String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        LocalSkillImportView updated = new LocalSkillImportView(
                cur.id(), cur.runtime_id(), cur.workspace_id(), cur.skill_key(),
                cur.name(), cur.description(), cur.action(), cur.target_skill_id(),
                cur.supports_conflict(), "conflict", null, conflict, message, cur.created_at(), ts);
        saveSkillImportEnvelope(reqId, new LocalSkillImportEnvelope(updated, env.c(), env.s()));
    }

    public void failLocalSkillImport(UUID runtimeId, String reqId, String error) {
        LocalSkillImportEnvelope env = loadSkillImportEnvelope(reqId);
        if (env == null || env.r() == null) {
            return;
        }
        removePendingZset(skillImportPendingKey(runtimeId), memSkillImportsPending.get(runtimeId), reqId);
        LocalSkillImportView cur = env.r();
        String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        LocalSkillImportView updated = new LocalSkillImportView(
                cur.id(), cur.runtime_id(), cur.workspace_id(), cur.skill_key(),
                cur.name(), cur.description(), cur.action(), cur.target_skill_id(),
                cur.supports_conflict(), "failed", null, null,
                error == null || error.isBlank() ? "local skill import failed" : error,
                cur.created_at(), ts);
        saveSkillImportEnvelope(reqId, new LocalSkillImportEnvelope(updated, env.c(), env.s()));
    }

    private LocalSkillImportView applySkillImportLazyTimeout(String reqId, LocalSkillImportEnvelope env) {
        LocalSkillImportView v = env.r();
        Instant now = Instant.now();
        if ("pending".equals(v.status())) {
            Instant created = DaemonRuntimeCatalog.parseRfc3339(v.created_at());
            if (created != null && Duration.between(created, now).compareTo(LOCAL_SKILL_PENDING_TIMEOUT) > 0) {
                LocalSkillImportView timedOut = new LocalSkillImportView(
                        v.id(), v.runtime_id(), v.workspace_id(), v.skill_key(),
                        v.name(), v.description(), v.action(), v.target_skill_id(), v.supports_conflict(),
                        "timeout", null, null, "daemon did not respond within 3 minutes",
                        v.created_at(), DaemonRuntimeCatalog.formatRfc3339(now));
                saveSkillImportEnvelope(reqId, new LocalSkillImportEnvelope(timedOut, env.c(), env.s()));
                return timedOut;
            }
        } else if ("running".equals(v.status())) {
            Instant started = DaemonRuntimeCatalog.parseRfc3339(env.s() != null ? env.s() : v.updated_at());
            if (started != null && Duration.between(started, now).compareTo(LOCAL_SKILL_RUNNING_TIMEOUT) > 0) {
                LocalSkillImportView timedOut = new LocalSkillImportView(
                        v.id(), v.runtime_id(), v.workspace_id(), v.skill_key(),
                        v.name(), v.description(), v.action(), v.target_skill_id(), v.supports_conflict(),
                        "timeout", null, null, "daemon did not finish within 60 seconds",
                        v.created_at(), DaemonRuntimeCatalog.formatRfc3339(now));
                saveSkillImportEnvelope(reqId, new LocalSkillImportEnvelope(timedOut, env.c(), env.s()));
                return timedOut;
            }
        }
        return v;
    }

    private void saveSkillImportEnvelope(String reqId, LocalSkillImportEnvelope env) {
        if (useRedis) {
            redis.opsForValue().set(skillImportReqKey(reqId), toJson(env), Duration.ofMinutes(5));
        } else {
            memSkillImports.put(reqId, env);
        }
    }

    private LocalSkillImportEnvelope loadSkillImportEnvelope(String reqId) {
        if (useRedis) {
            String raw = redis.opsForValue().get(skillImportReqKey(reqId));
            return raw == null ? null : fromJson(raw, LocalSkillImportEnvelope.class);
        }
        return memSkillImports.get(reqId);
    }

    // =========================================================================
    // 5. Model List Store & Model Catalog Cache
    // =========================================================================

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ModelListView(
            String id,
            String runtime_id,
            String status,
            JsonNode models,
            JsonNode unavailable_models,
            boolean supported,
            Boolean cached,
            String cached_at,
            Boolean effort_discovery_incomplete,
            String error,
            String created_at,
            String updated_at) {}

    public record ModelCatalogSnapshot(
            JsonNode models,
            JsonNode unavailable_models,
            boolean supported,
            boolean effort_discovery_incomplete,
            String stored_at) {}

    private record ModelListEnvelope(ModelListView r, String s) {}

    private static String modelListReqKey(String reqId) {
        return "mul:{runtime_pending}:model_list:req:" + reqId;
    }

    private static String modelListPendingKey(UUID runtimeId) {
        return "mul:{runtime_pending}:model_list:pending:" + runtimeId;
    }

    private static String modelCatalogKey(UUID runtimeId) {
        return "mul:runtime_model_catalog:" + runtimeId;
    }

    public ModelCatalogSnapshot getCachedModelCatalog(UUID runtimeId) {
        if (useRedis) {
            String raw = redis.opsForValue().get(modelCatalogKey(runtimeId));
            return raw == null ? null : fromJson(raw, ModelCatalogSnapshot.class);
        }
        return memModelCatalog.get(runtimeId);
    }

    public boolean hasPendingModelList(UUID runtimeId) {
        if (useRedis) {
            Long card = redis.opsForZSet().zCard(modelListPendingKey(runtimeId));
            return card != null && card > 0;
        }
        Deque<String> q = memModelListsPending.get(runtimeId);
        return q != null && !q.isEmpty();
    }

    public ModelListView createModelListRequest(UUID runtimeId) {
        String id = UuidV7.next().toString();
        String now = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        ModelListView view = new ModelListView(
                id, runtimeId.toString(), "pending", null, null, false, null, null, null, null, now, now);
        saveModelListEnvelope(id, new ModelListEnvelope(view, null));
        if (useRedis) {
            String zkey = modelListPendingKey(runtimeId);
            redis.opsForZSet().add(zkey, id, System.nanoTime());
            redis.expire(zkey, Duration.ofMinutes(4));
        } else {
            memModelListsPending.computeIfAbsent(runtimeId, k -> new ConcurrentLinkedDeque<>()).addLast(id);
        }
        return view;
    }

    public ModelListView getModelListRequest(UUID runtimeId, String reqId) {
        ModelListEnvelope env = loadModelListEnvelope(reqId);
        if (env == null || env.r() == null || !runtimeId.toString().equals(env.r().runtime_id())) {
            return null;
        }
        return applyModelListLazyTimeout(reqId, env);
    }

    public PendingIdHint popPendingModelList(UUID runtimeId) {
        Instant now = Instant.now();
        if (useRedis) {
            Set<String> candidates = redis.opsForZSet().range(modelListPendingKey(runtimeId), 0, 4);
            if (candidates == null || candidates.isEmpty()) {
                return null;
            }
            for (String reqId : candidates) {
                ModelListEnvelope env = loadModelListEnvelope(reqId);
                if (env == null || env.r() == null || !"pending".equals(env.r().status())) {
                    redis.opsForZSet().remove(modelListPendingKey(runtimeId), reqId);
                    continue;
                }
                ModelListView checked = applyModelListLazyTimeout(reqId, env);
                if (!"pending".equals(checked.status())) {
                    redis.opsForZSet().remove(modelListPendingKey(runtimeId), reqId);
                    continue;
                }
                String ts = DaemonRuntimeCatalog.formatRfc3339(now);
                ModelListView running = new ModelListView(
                        checked.id(), checked.runtime_id(), "running", null, null, false, null, null, null, null,
                        checked.created_at(), ts);
                ModelListEnvelope next = new ModelListEnvelope(running, ts);
                Long claimed = redis.execute(
                        CLAIM_PENDING_LUA,
                        List.of(modelListPendingKey(runtimeId), modelListReqKey(reqId)),
                        reqId,
                        toJson(next),
                        "120");
                if (Long.valueOf(1L).equals(claimed)) {
                    return new PendingIdHint(reqId);
                }
            }
            return null;
        }
        Deque<String> q = memModelListsPending.get(runtimeId);
        if (q == null) {
            return null;
        }
        String reqId;
        while ((reqId = q.pollFirst()) != null) {
            ModelListEnvelope env = memModelLists.get(reqId);
            if (env == null || env.r() == null) {
                continue;
            }
            ModelListView checked = applyModelListLazyTimeout(reqId, env);
            if (!"pending".equals(checked.status())) {
                continue;
            }
            String ts = DaemonRuntimeCatalog.formatRfc3339(now);
            ModelListView running = new ModelListView(
                    checked.id(), checked.runtime_id(), "running", null, null, false, null, null, null, null,
                    checked.created_at(), ts);
            memModelLists.put(reqId, new ModelListEnvelope(running, ts));
            return new PendingIdHint(reqId);
        }
        return null;
    }

    public boolean reportModelListResult(
            UUID runtimeId,
            String reqId,
            String status,
            JsonNode models,
            JsonNode unavailableModels,
            boolean supported,
            String error,
            boolean fallback,
            boolean effortDiscoveryIncomplete) {
        ModelListEnvelope env = loadModelListEnvelope(reqId);
        if (env == null || env.r() == null || !runtimeId.toString().equals(env.r().runtime_id())) {
            return false;
        }
        ModelListView cur = env.r();
        if ("completed".equals(cur.status()) || "failed".equals(cur.status()) || "timeout".equals(cur.status())) {
            return true;
        }
        removePendingZset(modelListPendingKey(runtimeId), memModelListsPending.get(runtimeId), reqId);
        String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        ModelListView updated;
        if ("completed".equals(status)) {
            JsonNode resolvedModels = models == null || models.isNull() ? json.createArrayNode() : models;
            JsonNode resolvedUnavail = unavailableModels == null || unavailableModels.isNull()
                    ? null : unavailableModels;
            boolean hasModels = resolvedModels.isArray() && !resolvedModels.isEmpty();

            if (fallback && !effortDiscoveryIncomplete) {
                ModelCatalogSnapshot cached = getCachedModelCatalog(runtimeId);
                if (cached != null) {
                    resolvedModels = cached.models();
                    resolvedUnavail = cached.unavailable_models();
                    supported = cached.supported();
                }
            } else if (supported && !fallback && hasModels) {
                ModelCatalogSnapshot snap = new ModelCatalogSnapshot(
                        resolvedModels, resolvedUnavail, true, effortDiscoveryIncomplete, ts);
                if (useRedis) {
                    redis.opsForValue().set(modelCatalogKey(runtimeId), toJson(snap), MODEL_CATALOG_TTL);
                } else {
                    memModelCatalog.put(runtimeId, snap);
                }
            } else if (!fallback && (!supported || !hasModels)) {
                if (useRedis) {
                    redis.delete(modelCatalogKey(runtimeId));
                } else {
                    memModelCatalog.remove(runtimeId);
                }
            }

            updated = new ModelListView(
                    cur.id(),
                    cur.runtime_id(),
                    "completed",
                    resolvedModels,
                    resolvedUnavail,
                    supported,
                    null,
                    null,
                    effortDiscoveryIncomplete ? Boolean.TRUE : null,
                    null,
                    cur.created_at(),
                    ts);
        } else {
            updated = new ModelListView(
                    cur.id(),
                    cur.runtime_id(),
                    "failed",
                    null,
                    null,
                    false,
                    null,
                    null,
                    null,
                    error == null || error.isBlank() ? "model discovery failed" : error,
                    cur.created_at(),
                    ts);
        }
        saveModelListEnvelope(reqId, new ModelListEnvelope(updated, env.s()));
        return true;
    }

    private ModelListView applyModelListLazyTimeout(String reqId, ModelListEnvelope env) {
        ModelListView v = env.r();
        Instant now = Instant.now();
        if ("pending".equals(v.status())) {
            Instant created = DaemonRuntimeCatalog.parseRfc3339(v.created_at());
            if (created != null && Duration.between(created, now).compareTo(MODEL_LIST_PENDING_TIMEOUT) > 0) {
                ModelListView timedOut = new ModelListView(
                        v.id(), v.runtime_id(), "timeout", null, null, false, null, null, null,
                        "daemon did not respond within 30 seconds",
                        v.created_at(), DaemonRuntimeCatalog.formatRfc3339(now));
                saveModelListEnvelope(reqId, new ModelListEnvelope(timedOut, env.s()));
                return timedOut;
            }
        } else if ("running".equals(v.status())) {
            Instant started = DaemonRuntimeCatalog.parseRfc3339(env.s() != null ? env.s() : v.updated_at());
            if (started != null && Duration.between(started, now).compareTo(MODEL_LIST_RUNNING_TIMEOUT) > 0) {
                ModelListView timedOut = new ModelListView(
                        v.id(), v.runtime_id(), "timeout", null, null, false, null, null, null,
                        "daemon did not finish within 60 seconds",
                        v.created_at(), DaemonRuntimeCatalog.formatRfc3339(now));
                saveModelListEnvelope(reqId, new ModelListEnvelope(timedOut, env.s()));
                return timedOut;
            }
        }
        return v;
    }

    private void saveModelListEnvelope(String reqId, ModelListEnvelope env) {
        if (useRedis) {
            redis.opsForValue().set(modelListReqKey(reqId), toJson(env), Duration.ofMinutes(2));
        } else {
            memModelLists.put(reqId, env);
        }
    }

    private ModelListEnvelope loadModelListEnvelope(String reqId) {
        if (useRedis) {
            String raw = redis.opsForValue().get(modelListReqKey(reqId));
            return raw == null ? null : fromJson(raw, ModelListEnvelope.class);
        }
        return memModelLists.get(reqId);
    }

    // =========================================================================
    // 6. Runtime CLI Update Store (mul:{runtime_pending}:update:*)
    // =========================================================================

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record UpdateView(
            String id,
            String runtime_id,
            String status,
            String target_version,
            String output,
            String error,
            Integer active_tasks,
            boolean cancellable,
            String created_at,
            String updated_at) {}

    public record UpdateEnvelope(
            UpdateView r,
            String s,
            String u,
            String m,
            boolean q) {}

    public static String updateMachineKey(RuntimeRow rt) {
        if (rt.daemonId() != null && !rt.daemonId().isBlank()) {
            String owner = rt.ownerId() == null ? "" : rt.ownerId().toString();
            return rt.workspaceId() + ":" + owner + ":" + rt.daemonId();
        }
        return "runtime:" + rt.id();
    }

    private static String updateActiveKey(String machineKey) {
        return "mul:{runtime_pending}:update:active:" + machineKey;
    }

    private static String updateReqKey(String updateId) {
        return "mul:{runtime_pending}:update:req:" + updateId;
    }

    private static String updatePendingKey(UUID runtimeId) {
        return "mul:{runtime_pending}:update:pending:" + runtimeId;
    }

    public UpdateView createUpdate(
            UUID runtimeId,
            String machineKey,
            String targetVersion,
            UUID initiatorUserId,
            boolean queueWhenBusy) {
        // Ensure lazy timeout clears any expired active slot first.
        getActiveUpdate(machineKey);

        String id = UuidV7.next().toString();
        String now = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
        UpdateView view = new UpdateView(
                id, runtimeId.toString(), "pending", targetVersion, null, null, null, true, now, now);
        UpdateEnvelope env = new UpdateEnvelope(
                view, null, initiatorUserId == null ? "" : initiatorUserId.toString(), machineKey, queueWhenBusy);
        long waitingTtlSec = Duration.ofHours(24).plusMinutes(5).toSeconds();

        if (useRedis) {
            Long created = redis.execute(
                    CREATE_UPDATE_LUA,
                    List.of(updateActiveKey(machineKey), updateReqKey(id), updatePendingKey(runtimeId)),
                    id,
                    toJson(env),
                    Long.toString(waitingTtlSec),
                    Long.toString(System.nanoTime()));
            if (!Long.valueOf(1L).equals(created)) {
                throw new DaemonApiException(409, "an update is already in progress or queued on this machine");
            }
            return view;
        }

        synchronized (memActiveUpdates) {
            String activeId = memActiveUpdates.get(machineKey);
            if (activeId != null) {
                UpdateEnvelope existing = memUpdates.get(activeId);
                if (existing != null && !isUpdateTerminal(applyUpdateLazyTimeout(activeId, existing).status())) {
                    throw new DaemonApiException(409, "an update is already in progress or queued on this machine");
                }
            }
            memActiveUpdates.put(machineKey, id);
            memUpdates.put(id, env);
            memUpdatesPending.computeIfAbsent(runtimeId, k -> new ConcurrentLinkedDeque<>()).addLast(id);
        }
        return view;
    }

    public UpdateView getActiveUpdate(String machineKey) {
        String activeId = useRedis ? redis.opsForValue().get(updateActiveKey(machineKey)) : memActiveUpdates.get(machineKey);
        if (activeId == null || activeId.isBlank()) {
            return null;
        }
        UpdateEnvelope env = loadUpdateEnvelope(activeId);
        if (env == null || env.r() == null) {
            releaseUpdateActiveSlot(machineKey, activeId);
            return null;
        }
        UpdateView checked = applyUpdateLazyTimeout(activeId, env);
        if (isUpdateTerminal(checked.status())) {
            releaseUpdateActiveSlot(machineKey, activeId);
            return null;
        }
        return checked;
    }

    public UpdateEnvelope getUpdateEnvelope(String updateId) {
        UpdateEnvelope env = loadUpdateEnvelope(updateId);
        if (env == null || env.r() == null) {
            return null;
        }
        UpdateView checked = applyUpdateLazyTimeout(updateId, env);
        return checked == env.r() ? env : new UpdateEnvelope(checked, env.s(), env.u(), env.m(), env.q());
    }

    public PendingUpdateHint popPendingUpdate(UUID runtimeId, boolean supportsQueuedUpdate) {
        if (useRedis) {
            Set<String> candidates = redis.opsForZSet().range(updatePendingKey(runtimeId), 0, 4);
            if (candidates == null || candidates.isEmpty()) {
                return null;
            }
            for (String updateId : candidates) {
                UpdateEnvelope env = loadUpdateEnvelope(updateId);
                if (env == null || env.r() == null) {
                    redis.opsForZSet().remove(updatePendingKey(runtimeId), updateId);
                    continue;
                }
                UpdateView checked = applyUpdateLazyTimeout(updateId, env);
                if (isUpdateTerminal(checked.status())) {
                    redis.opsForZSet().remove(updatePendingKey(runtimeId), updateId);
                    releaseUpdateActiveSlot(env.m(), updateId);
                    continue;
                }
                boolean deferrable = env.q() && supportsQueuedUpdate;
                if (deferrable) {
                    if ("pending".equals(checked.status()) || "scheduled".equals(checked.status())) {
                        return new PendingUpdateHint(updateId, checked.target_version(), Boolean.TRUE);
                    }
                    continue;
                }
                if (!"pending".equals(checked.status())) {
                    redis.opsForZSet().remove(updatePendingKey(runtimeId), updateId);
                    continue;
                }
                String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
                UpdateView running = new UpdateView(
                        checked.id(), checked.runtime_id(), "running", checked.target_version(),
                        checked.output(), checked.error(), checked.active_tasks(), false, checked.created_at(), ts);
                UpdateEnvelope next = new UpdateEnvelope(running, ts, env.u(), env.m(), env.q());
                Long claimed = redis.execute(
                        CLAIM_PENDING_LUA,
                        List.of(updatePendingKey(runtimeId), updateReqKey(updateId)),
                        updateId,
                        toJson(next),
                        Long.toString(Duration.ofMinutes(10).toSeconds()));
                if (Long.valueOf(1L).equals(claimed)) {
                    return new PendingUpdateHint(updateId, checked.target_version(), null);
                }
            }
            return null;
        }

        synchronized (memActiveUpdates) {
            Deque<String> q = memUpdatesPending.get(runtimeId);
            if (q == null) {
                return null;
            }
            for (String updateId : new ArrayList<>(q)) {
                UpdateEnvelope env = memUpdates.get(updateId);
                if (env == null || env.r() == null) {
                    q.remove(updateId);
                    continue;
                }
                UpdateView checked = applyUpdateLazyTimeout(updateId, env);
                if (isUpdateTerminal(checked.status())) {
                    q.remove(updateId);
                    releaseUpdateActiveSlot(env.m(), updateId);
                    continue;
                }
                boolean deferrable = env.q() && supportsQueuedUpdate;
                if (deferrable) {
                    if ("pending".equals(checked.status()) || "scheduled".equals(checked.status())) {
                        return new PendingUpdateHint(updateId, checked.target_version(), Boolean.TRUE);
                    }
                    continue;
                }
                if (!"pending".equals(checked.status())) {
                    q.remove(updateId);
                    continue;
                }
                q.remove(updateId);
                String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
                UpdateView running = new UpdateView(
                        checked.id(), checked.runtime_id(), "running", checked.target_version(),
                        checked.output(), checked.error(), checked.active_tasks(), false, checked.created_at(), ts);
                memUpdates.put(updateId, new UpdateEnvelope(running, ts, env.u(), env.m(), env.q()));
                return new PendingUpdateHint(updateId, checked.target_version(), null);
            }
            return null;
        }
    }

    public UpdateView reportUpdateResult(
            UUID runtimeId,
            String updateId,
            String newStatus,
            String output,
            String error,
            Integer activeTasks) {
        if (!Set.of("scheduled", "running", "completed", "failed").contains(newStatus)) {
            throw new DaemonApiException(400, "status must be scheduled, running, completed, or failed");
        }
        for (int attempt = 0; attempt < 5; attempt++) {
            String rawBefore = useRedis ? redis.opsForValue().get(updateReqKey(updateId)) : null;
            UpdateEnvelope env = useRedis
                    ? (rawBefore == null ? null : fromJson(rawBefore, UpdateEnvelope.class))
                    : memUpdates.get(updateId);
            if (env == null || env.r() == null || !runtimeId.toString().equals(env.r().runtime_id())) {
                throw new DaemonApiException(404, "update not found");
            }
            UpdateView cur = applyUpdateLazyTimeout(updateId, env);
            if (("scheduled".equals(newStatus) || "running".equals(newStatus)) && isUpdateTerminal(cur.status())) {
                throw new DaemonApiException(409, "this update was cancelled, expired, or has already finished");
            }
            if (isUpdateTerminal(cur.status()) && isUpdateTerminal(newStatus)) {
                return cur;
            }
            String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
            boolean cancellable = "scheduled".equals(newStatus);
            UpdateView updated = new UpdateView(
                    cur.id(),
                    cur.runtime_id(),
                    newStatus,
                    cur.target_version(),
                    output != null && !output.isEmpty() ? output : cur.output(),
                    error != null && !error.isEmpty() ? error : ("completed".equals(newStatus) ? null : cur.error()),
                    activeTasks != null ? activeTasks : cur.active_tasks(),
                    cancellable,
                    cur.created_at(),
                    ts);
            String runStarted = "running".equals(newStatus) ? (env.s() != null ? env.s() : ts) : env.s();
            UpdateEnvelope next = new UpdateEnvelope(updated, runStarted, env.u(), env.m(), env.q());
            long ttlSec = isUpdateTerminal(newStatus)
                    ? Duration.ofMinutes(5).toSeconds()
                    : Duration.ofHours(24).plusMinutes(5).toSeconds();

            if (useRedis) {
                if (rawBefore == null) {
                    continue;
                }
                Long ok = redis.execute(CAS_LUA, List.of(updateReqKey(updateId)), rawBefore, toJson(next), Long.toString(ttlSec));
                if (!Long.valueOf(1L).equals(ok)) {
                    continue;
                }
                if ("running".equals(newStatus) || isUpdateTerminal(newStatus)) {
                    redis.opsForZSet().remove(updatePendingKey(runtimeId), updateId);
                }
                if (isUpdateTerminal(newStatus)) {
                    releaseUpdateActiveSlot(env.m(), updateId);
                }
                return updated;
            }

            synchronized (memActiveUpdates) {
                UpdateEnvelope latest = memUpdates.get(updateId);
                if (!Objects.equals(latest, env)) {
                    continue;
                }
                memUpdates.put(updateId, next);
                if ("running".equals(newStatus) || isUpdateTerminal(newStatus)) {
                    Deque<String> q = memUpdatesPending.get(runtimeId);
                    if (q != null) {
                        q.remove(updateId);
                    }
                }
                if (isUpdateTerminal(newStatus)) {
                    releaseUpdateActiveSlot(env.m(), updateId);
                }
                return updated;
            }
        }
        throw new DaemonApiException(409, "concurrent update state transition; retry");
    }

    public UpdateView cancelUpdate(UUID runtimeId, String machineKey, String updateId) {
        for (int attempt = 0; attempt < 5; attempt++) {
            String rawBefore = useRedis ? redis.opsForValue().get(updateReqKey(updateId)) : null;
            UpdateEnvelope env = useRedis
                    ? (rawBefore == null ? null : fromJson(rawBefore, UpdateEnvelope.class))
                    : memUpdates.get(updateId);
            if (env == null || env.r() == null
                    || (!runtimeId.toString().equals(env.r().runtime_id()) && !Objects.equals(machineKey, env.m()))) {
                throw new DaemonApiException(404, "update not found");
            }
            UpdateView cur = applyUpdateLazyTimeout(updateId, env);
            if (!"pending".equals(cur.status()) && !"scheduled".equals(cur.status())) {
                throw new DaemonApiException(409, "this update can no longer be cancelled");
            }
            String ts = DaemonRuntimeCatalog.formatRfc3339(Instant.now());
            UpdateView cancelled = new UpdateView(
                    cur.id(), cur.runtime_id(), "cancelled", cur.target_version(),
                    cur.output(), cur.error(), cur.active_tasks(), false, cur.created_at(), ts);
            UpdateEnvelope next = new UpdateEnvelope(cancelled, env.s(), env.u(), env.m(), env.q());
            long ttlSec = Duration.ofMinutes(5).toSeconds();

            if (useRedis) {
                if (rawBefore == null) {
                    continue;
                }
                Long ok = redis.execute(CAS_LUA, List.of(updateReqKey(updateId)), rawBefore, toJson(next), Long.toString(ttlSec));
                if (!Long.valueOf(1L).equals(ok)) {
                    continue;
                }
                UUID targetRt = UUID.fromString(cur.runtime_id());
                redis.opsForZSet().remove(updatePendingKey(targetRt), updateId);
                releaseUpdateActiveSlot(env.m(), updateId);
                return cancelled;
            }

            synchronized (memActiveUpdates) {
                UpdateEnvelope latest = memUpdates.get(updateId);
                if (!Objects.equals(latest, env)) {
                    continue;
                }
                memUpdates.put(updateId, next);
                UUID targetRt = UUID.fromString(cur.runtime_id());
                Deque<String> q = memUpdatesPending.get(targetRt);
                if (q != null) {
                    q.remove(updateId);
                }
                releaseUpdateActiveSlot(env.m(), updateId);
                return cancelled;
            }
        }
        throw new DaemonApiException(409, "this update can no longer be cancelled");
    }

    private UpdateView applyUpdateLazyTimeout(String updateId, UpdateEnvelope env) {
        UpdateView v = env.r();
        Instant now = Instant.now();
        if ("pending".equals(v.status())) {
            Instant created = DaemonRuntimeCatalog.parseRfc3339(v.created_at());
            if (created != null && Duration.between(created, now).compareTo(UPDATE_PENDING_TIMEOUT) > 0) {
                return expireOrTimeoutUpdate(updateId, env, "timeout", "daemon did not pick up update within 120 seconds", now);
            }
        } else if ("scheduled".equals(v.status())) {
            Instant created = DaemonRuntimeCatalog.parseRfc3339(v.created_at());
            if (created != null && Duration.between(created, now).compareTo(UPDATE_SCHEDULED_TIMEOUT) > 0) {
                return expireOrTimeoutUpdate(updateId, env, "expired", "scheduled update expired after 24 hours", now);
            }
        } else if ("running".equals(v.status())) {
            Instant started = DaemonRuntimeCatalog.parseRfc3339(env.s() != null ? env.s() : v.updated_at());
            if (started != null && Duration.between(started, now).compareTo(UPDATE_RUNNING_TIMEOUT) > 0) {
                return expireOrTimeoutUpdate(updateId, env, "timeout", "update did not finish within 150 seconds", now);
            }
        }
        return v;
    }

    private UpdateView expireOrTimeoutUpdate(
            String updateId,
            UpdateEnvelope env,
            String terminalStatus,
            String message,
            Instant now) {
        UpdateView v = env.r();
        UpdateView timedOut = new UpdateView(
                v.id(), v.runtime_id(), terminalStatus, v.target_version(),
                v.output(), message, v.active_tasks(), false, v.created_at(), DaemonRuntimeCatalog.formatRfc3339(now));
        UpdateEnvelope next = new UpdateEnvelope(timedOut, env.s(), env.u(), env.m(), env.q());
        if (useRedis) {
            redis.opsForValue().set(updateReqKey(updateId), toJson(next), Duration.ofMinutes(5));
            redis.opsForZSet().remove(updatePendingKey(UUID.fromString(v.runtime_id())), updateId);
        } else {
            memUpdates.put(updateId, next);
            Deque<String> q = memUpdatesPending.get(UUID.fromString(v.runtime_id()));
            if (q != null) {
                q.remove(updateId);
            }
        }
        releaseUpdateActiveSlot(env.m(), updateId);
        return timedOut;
    }

    private static boolean isUpdateTerminal(String status) {
        return "completed".equals(status)
                || "failed".equals(status)
                || "cancelled".equals(status)
                || "timeout".equals(status)
                || "expired".equals(status);
    }

    private void releaseUpdateActiveSlot(String machineKey, String updateId) {
        if (machineKey == null || machineKey.isEmpty()) {
            return;
        }
        if (useRedis) {
            redis.execute(DELETE_IF_VALUE_LUA, List.of(updateActiveKey(machineKey)), updateId);
        } else {
            memActiveUpdates.remove(machineKey, updateId);
        }
    }

    private UpdateEnvelope loadUpdateEnvelope(String updateId) {
        if (useRedis) {
            String raw = redis.opsForValue().get(updateReqKey(updateId));
            return raw == null ? null : fromJson(raw, UpdateEnvelope.class);
        }
        return memUpdates.get(updateId);
    }

    private void removePendingZset(String redisZsetKey, Deque<String> memQueue, String id) {
        if (useRedis) {
            try {
                redis.opsForZSet().remove(redisZsetKey, id);
            } catch (RuntimeException ignored) {
            }
        } else if (memQueue != null) {
            memQueue.remove(id);
        }
    }

    private String toJson(Object obj) {
        try {
            return json.writeValueAsString(obj);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize store envelope", e);
        }
    }

    private <T> T fromJson(String raw, Class<T> type) {
        try {
            return json.readValue(raw, type);
        } catch (Exception e) {
            return null;
        }
    }

    public ObjectNode toObjectNode(Object value) {
        return json.valueToTree(value);
    }
}
