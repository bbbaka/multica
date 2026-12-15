package ai.multica.server.daemon;

import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Redis protocol shared with Go's RedisTaskSupplementClaimGate. PostgreSQL remains authoritative. */
final class TaskSupplementGate {
    record Idle(UUID workspaceId, String runtimeDaemonId, UUID runtimeOwnerId) {}
    record Snapshot(String version, Idle idle) {}

    private static final Snapshot UNAVAILABLE = new Snapshot(null, null);
    private final StringRedisTemplate redis;
    private final ObjectMapper json;

    TaskSupplementGate(StringRedisTemplate redis, ObjectMapper json) {
        this.redis = redis;
        this.json = json;
    }

    private static String prefix(UUID taskId) {
        return "mul:task_supplement_gate:{" + taskId + "}:";
    }

    void signal(UUID taskId) {
        if (redis == null || taskId == null) return;
        try {
            redis.opsForValue().set(prefix(taskId) + "version", UUID.randomUUID().toString(), Duration.ofHours(24));
        } catch (RuntimeException ignored) {
            // The pending row survives an outage. Any existing idle marker expires in five minutes.
        }
    }

    Snapshot load(UUID taskId, boolean includeAgentAuthored) {
        if (redis == null) return UNAVAILABLE;
        try {
            String prefix = prefix(taskId);
            var values = redis.opsForValue().multiGet(List.of(prefix + "version", prefix + "idle"));
            if (values == null || values.size() != 2) return UNAVAILABLE;
            String version = Objects.toString(values.get(0), "");
            return new Snapshot(version, readIdle(values.get(1), version, includeAgentAuthored));
        } catch (RuntimeException ignored) {
            return UNAVAILABLE;
        }
    }

    private Idle readIdle(String raw, String version, boolean includeAgentAuthored) {
        if (raw == null) return null;
        try {
            JsonNode idle = json.readTree(raw);
            if (!version.equals(idle.path("v").textValue())
                    || !idle.path("a").isBoolean() || idle.path("a").booleanValue() != includeAgentAuthored
                    || (idle.has("d") && !idle.path("d").isTextual())) {
                return null;
            }
            UUID workspace = ReadContext.parseId(idle.path("w").textValue());
            UUID owner = ReadContext.parseId(idle.path("o").textValue());
            if (workspace == null || (idle.has("o") && owner == null)) return null;
            return new Idle(workspace, idle.path("d").textValue(), owner);
        } catch (JsonProcessingException ignored) {
            return null;
        }
    }

    void markIdle(UUID taskId, String observedVersion, boolean includeAgentAuthored,
            UUID workspaceId, String runtimeDaemonId, UUID runtimeOwnerId) {
        if (redis == null || observedVersion == null || workspaceId == null) return;
        // Preserve the pre-query version. If signal races the query, even a later write is stale.
        var idle = json.createObjectNode().put("v", observedVersion)
                .put("a", includeAgentAuthored).put("w", workspaceId.toString());
        if (runtimeDaemonId != null && !runtimeDaemonId.isEmpty()) idle.put("d", runtimeDaemonId);
        if (runtimeOwnerId != null) idle.put("o", runtimeOwnerId.toString());
        try {
            redis.opsForValue().set(prefix(taskId) + "idle", idle.toString(), Duration.ofMinutes(5));
        } catch (RuntimeException ignored) {
            // A miss falls back to a database read on the next poll.
        }
    }
}
