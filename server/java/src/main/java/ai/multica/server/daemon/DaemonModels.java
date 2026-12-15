package ai.multica.server.daemon;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;

/**
 * Core records, database row projections, JSON mappers, and structured HTTP exceptions for
 * the Daemon, Runtimes, Runtime Profiles, and Qoder APIs.
 */
public final class DaemonModels {

    private DaemonModels() {}

    public static final class DaemonApiException extends RuntimeException {
        private final int status;
        private final Map<String, Object> body;

        public DaemonApiException(int status, String error) {
            super(error);
            this.status = status;
            this.body = Map.of("error", error);
        }

        public DaemonApiException(int status, String error, String code) {
            super(error);
            this.status = status;
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("error", error);
            if (code != null && !code.isEmpty()) {
                map.put("code", code);
            }
            this.body = Collections.unmodifiableMap(map);
        }

        public DaemonApiException(int status, Map<String, Object> body) {
            super(String.valueOf(body.getOrDefault("error", "request failed")));
            this.status = status;
            this.body = body;
        }

        public int status() {
            return status;
        }

        public Map<String, Object> body() {
            return body;
        }

        public ResponseEntity<Map<String, Object>> toResponse() {
            return ResponseEntity.status(status).body(body);
        }
    }

    public record RuntimeRow(
            UUID id,
            UUID workspaceId,
            String daemonId,
            String name,
            String customName,
            String runtimeMode,
            String provider,
            String status,
            String deviceInfo,
            String metadataJson,
            UUID ownerId,
            String legacyDaemonId,
            String visibility,
            List<UUID> sharedWith,
            UUID profileId,
            Integer maxConcurrentTasks,
            Instant lastSeenAt,
            Instant createdAt,
            Instant updatedAt) {

        public static RuntimeRow fromResultSet(ResultSet rs) throws SQLException {
            return new RuntimeRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getString("daemon_id"),
                    rs.getString("name"),
                    rs.getString("custom_name"),
                    rs.getString("runtime_mode"),
                    rs.getString("provider"),
                    rs.getString("status"),
                    rs.getString("device_info"),
                    rs.getString("metadata"),
                    rs.getObject("owner_id", UUID.class),
                    rs.getString("legacy_daemon_id"),
                    rs.getString("visibility"),
                    readUuidArray(rs.getArray("shared_with")),
                    rs.getObject("profile_id", UUID.class),
                    rs.getObject("max_concurrent_tasks", Integer.class),
                    toInstant(rs.getTimestamp("last_seen_at")),
                    toInstant(rs.getTimestamp("created_at")),
                    toInstant(rs.getTimestamp("updated_at")));
        }

        public ObjectNode toResponse(ObjectMapper json) {
            ObjectNode out = json.createObjectNode();
            out.put("id", id.toString());
            out.put("workspace_id", workspaceId.toString());
            if (daemonId != null && !daemonId.isEmpty()) {
                out.put("daemon_id", daemonId);
            } else {
                out.putNull("daemon_id");
            }
            out.put("name", name == null ? "" : name);
            if (customName != null && !customName.isEmpty()) {
                out.put("custom_name", customName);
            } else {
                out.putNull("custom_name");
            }
            out.put("runtime_mode", runtimeMode == null ? "local" : runtimeMode);
            out.put("provider", provider == null ? "" : provider);
            out.put("launch_header", DaemonRuntimeCatalog.launchHeader(provider));
            out.put("status", status == null ? "offline" : status);
            out.put("device_info", deviceInfo == null ? "" : deviceInfo);
            out.set("metadata", parseJsonOrObject(json, metadataJson));
            if (ownerId != null) {
                out.put("owner_id", ownerId.toString());
            } else {
                out.putNull("owner_id");
            }
            out.put("visibility", visibility == null ? "private" : visibility);
            ArrayNode shared = out.putArray("shared_with");
            for (UUID uid : sharedWith) {
                shared.add(uid.toString());
            }
            if (profileId != null) {
                out.put("profile_id", profileId.toString());
            } else {
                out.putNull("profile_id");
            }
            if (maxConcurrentTasks != null) {
                out.put("max_concurrent_tasks", maxConcurrentTasks);
            } else {
                out.putNull("max_concurrent_tasks");
            }
            if (lastSeenAt != null) {
                out.put("last_seen_at", DaemonRuntimeCatalog.formatRfc3339(lastSeenAt));
            } else {
                out.putNull("last_seen_at");
            }
            out.put("created_at", DaemonRuntimeCatalog.formatRfc3339(createdAt));
            out.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(updatedAt));
            return out;
        }
    }

    public record RuntimeLease(
            UUID id,
            UUID workspaceId,
            String daemonId,
            UUID ownerId,
            String status,
            Instant lastSeenAt) {
        public static RuntimeLease fromResultSet(ResultSet rs) throws SQLException {
            return new RuntimeLease(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getString("daemon_id"),
                    rs.getObject("owner_id", UUID.class),
                    rs.getString("status"),
                    toInstant(rs.getTimestamp("last_seen_at")));
        }
    }

    public record RuntimeProfileRow(
            UUID id,
            UUID workspaceId,
            String daemonId,
            String displayName,
            String protocolFamily,
            String runtimeType,
            String commandName,
            String description,
            String fixedArgsJson,
            String visibility,
            UUID createdBy,
            boolean enabled,
            Instant createdAt,
            Instant updatedAt) {

        public static RuntimeProfileRow fromResultSet(ResultSet rs) throws SQLException {
            return new RuntimeProfileRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getString("daemon_id"),
                    rs.getString("display_name"),
                    rs.getString("protocol_family"),
                    rs.getString("runtime_type"),
                    rs.getString("command_name"),
                    rs.getString("description"),
                    rs.getString("fixed_args"),
                    rs.getString("visibility"),
                    rs.getObject("created_by", UUID.class),
                    rs.getBoolean("enabled"),
                    toInstant(rs.getTimestamp("created_at")),
                    toInstant(rs.getTimestamp("updated_at")));
        }

        public List<String> fixedArgsList(ObjectMapper json) {
            if (fixedArgsJson == null || fixedArgsJson.isBlank()) {
                return List.of();
            }
            try {
                JsonNode node = json.readTree(fixedArgsJson);
                if (node != null && node.isArray()) {
                    List<String> out = new ArrayList<>(node.size());
                    for (JsonNode elem : node) {
                        if (elem != null && elem.isTextual()) {
                            out.add(elem.asText());
                        }
                    }
                    return List.copyOf(out);
                }
            } catch (Exception ignored) {
            }
            return List.of();
        }

        public ObjectNode toResponse(ObjectMapper json) {
            ObjectNode out = json.createObjectNode();
            out.put("id", id.toString());
            out.put("workspace_id", workspaceId.toString());
            if (daemonId != null && !daemonId.isEmpty()) {
                out.put("daemon_id", daemonId);
            } else {
                out.putNull("daemon_id");
            }
            out.put("display_name", displayName == null ? "" : displayName);
            out.put("protocol_family", protocolFamily == null ? "" : protocolFamily);
            out.put("runtime_type", DaemonRuntimeCatalog.profileRuntimeType(runtimeType, protocolFamily));
            out.put("command_name", commandName == null ? "" : commandName);
            if (description != null && !description.isEmpty()) {
                out.put("description", description);
            } else {
                out.putNull("description");
            }
            ArrayNode args = out.putArray("fixed_args");
            for (String arg : fixedArgsList(json)) {
                args.add(arg);
            }
            out.put("visibility", visibility == null ? "workspace" : visibility);
            if (createdBy != null) {
                out.put("created_by", createdBy.toString());
            } else {
                out.putNull("created_by");
            }
            out.put("enabled", enabled);
            out.put("created_at", DaemonRuntimeCatalog.formatRfc3339(createdAt));
            out.put("updated_at", DaemonRuntimeCatalog.formatRfc3339(updatedAt));
            return out;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record PendingUpdateHint(String id, String target_version, Boolean deferrable) {}

    public record PendingIdHint(String id) {}

    public record PendingSkillImportHint(String id, String skill_key) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record HeartbeatResponse(
            String runtime_id,
            String status,
            List<String> server_capabilities,
            Boolean runtime_gone,
            PendingUpdateHint pending_update,
            PendingIdHint pending_model_list,
            PendingIdHint pending_local_skills,
            PendingSkillImportHint pending_local_skill_import,
            List<PendingSkillImportHint> pending_local_skill_imports) {}

    public static List<UUID> readUuidArray(Array sqlArray) throws SQLException {
        if (sqlArray == null) {
            return List.of();
        }
        try {
            Object raw = sqlArray.getArray();
            if (!(raw instanceof Object[] items) || items.length == 0) {
                return List.of();
            }
            List<UUID> out = new ArrayList<>(items.length);
            for (Object item : items) {
                if (item instanceof UUID u) {
                    out.add(u);
                } else if (item != null) {
                    UUID parsed = ai.multica.server.reads.ReadContext.parseId(item.toString());
                    if (parsed != null) {
                        out.add(parsed);
                    }
                }
            }
            return List.copyOf(out);
        } finally {
            try {
                sqlArray.free();
            } catch (SQLException ignored) {
            }
        }
    }

    public static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    public static JsonNode parseJsonOrObject(ObjectMapper json, String raw) {
        if (raw == null || raw.isBlank()) {
            return json.createObjectNode();
        }
        try {
            JsonNode node = json.readTree(raw);
            return node == null || node.isNull() ? json.createObjectNode() : node;
        } catch (Exception e) {
            return json.createObjectNode();
        }
    }
}
