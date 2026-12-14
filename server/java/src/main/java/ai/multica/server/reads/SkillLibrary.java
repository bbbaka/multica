package ai.multica.server.reads;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

@Service
class SkillLibrary {
    static final SqlcQueries SKILLS = SqlcQueries.load("skill.sql");
    static final SqlcQueries LABELS = SqlcQueries.load("issue_label.sql");
    private static final String LIST = SKILLS.statement("ListSkillSummariesByWorkspace", "workspace_id");
    private static final String GET = SKILLS.statement("GetSkillInWorkspace", "skill_id", "workspace_id");
    private static final String FILES = SKILLS.statement("ListSkillFiles", "skill_id");
    private static final String METADATA = SKILLS.statement("ListSkillFileMetadata", "skill_id");
    private static final String VERSIONS = SKILLS.statement("ListSkillVersions", "skill_id", "workspace_id");
    private static final String VERSION = SKILLS.statement("GetSkillVersion", "skill_id", "workspace_id", "version");
    private static final String CHIPS = LABELS.statement("ListLabelsBySkill");
    private static final String BATCH = LABELS.statement("ListLabelsForSkills");
    private final JdbcClient jdbc;
    private final ObjectMapper json;

    SkillLibrary(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    record Skill(UUID id, UUID workspace, UUID creator, ObjectNode summary, String content, long revision,
                 boolean plugin, Timestamp updatedAt) {}
    record File(UUID id, UUID skillId, String path, String content, String createdAt, String updatedAt) {}
    record Metadata(UUID id, UUID skillId, String path, long size, String contentHash, String createdAt, String updatedAt) {}
    record SnapshotFile(String path, String content) {
        SnapshotFile {
            path = path == null ? "" : path;
            content = clean(content);
        }
    }
    record VersionHeader(UUID id, UUID skillId, int version, String name, String source, Integer restoredFromVersion,
                         UUID createdBy, String createdAt) {}
    record Version(@JsonUnwrapped VersionHeader header, String description, String content, List<SnapshotFile> files) {}

    static final class Failure extends RuntimeException {
        final ResponseEntity<?> response;

        Failure(int status, String message) {
            this(status, Map.of("error", message));
        }

        Failure(int status, Map<String, Object> body) {
            super((String) body.get("error"));
            response = ResponseEntity.status(status).body(body);
        }
    }

    static String clean(String value) {
        return value == null ? "" : value.replace("\0", "");
    }

    static String hash(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static UUID parse(String raw, String field) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) throw new Failure(400, "invalid " + field);
        return id;
    }

    ObjectNode summary(ResultSet rs) throws SQLException {
        var result = json.createObjectNode().put("id", rs.getString("id")).put("workspace_id", rs.getString("workspace_id"))
                .put("name", rs.getString("name")).put("description", rs.getString("description"))
                .put("created_by", rs.getString("created_by")).put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")))
                .put("updated_at", ReadContext.timestamp(rs.getTimestamp("updated_at")));
        String raw = rs.getString("config");
        try {
            var value = raw == null ? null : json.readTree(raw);
            result.set("config", value == null || value.isNull() ? json.createObjectNode() : value);
        } catch (JsonProcessingException e) {
            throw new SQLException("Invalid skill configuration", e);
        }
        return result;
    }

    Skill skill(ResultSet rs, int row) throws SQLException {
        return new Skill(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                rs.getObject("created_by", UUID.class), summary(rs), rs.getString("content"), rs.getLong("revision"),
                rs.getObject("plugin_installation_id") != null, rs.getTimestamp("updated_at"));
    }

    private record Chip(UUID id, LabelReads.Label label) {}

    List<ObjectNode> list(ReadContext ctx) {
        var items = jdbc.sql(LIST).param("workspace_id", ctx.workspaceId()).query((rs, i) -> summary(rs)).list();
        if (items.isEmpty()) return items;
        var byId = new java.util.HashMap<UUID, ObjectNode>();
        for (var item : items) {
            item.putArray("labels");
            byId.put(UUID.fromString(item.required("id").textValue()), item);
        }
        try {
            var chips = jdbc.sql(BATCH).param("workspace_id", ctx.workspaceId())
                    .param("skill_ids", new SqlArrayValue("uuid", byId.keySet().toArray()))
                    .query((rs, i) -> new Chip(rs.getObject("skill_id", UUID.class), IssueDetailsProjection.label(rs))).list();
            chips.forEach(chip -> byId.get(chip.id()).withArray("labels")
                    .add(json.<JsonNode>valueToTree(chip.label())));
        } catch (DataAccessException ignored) {
            // The catalog is still available if the batch label lookup fails.
        }
        return items;
    }

    Skill load(ReadContext ctx, boolean lock) {
        UUID id = parse(ctx.id(), "skill id");
        String sql = lock ? GET.replaceFirst(";$", "") + " FOR UPDATE" : GET;
        return jdbc.sql(sql).param("skill_id", id).param("workspace_id", ctx.workspaceId())
                .query(this::skill).optional().orElseThrow(() -> new Failure(404, "skill not found"));
    }

    static File file(ResultSet rs, int row) throws SQLException {
        return new File(rs.getObject("id", UUID.class), rs.getObject("skill_id", UUID.class),
                rs.getString("path"), rs.getString("content"), ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")));
    }

    List<File> files(UUID id) {
        return jdbc.sql(FILES).param("skill_id", id).query(SkillLibrary::file).list();
    }

    ObjectNode detail(Skill skill, List<File> files) {
        var item = skill.summary().deepCopy().put("revision", skill.revision()).put("content", skill.content());
        item.set("files", json.valueToTree(files));
        return item;
    }

    Object display(ReadContext ctx, String include, boolean filesOnly) {
        boolean metadata = switch (include.strip()) {
            case "", "content" -> false;
            case "metadata" -> true;
            default -> throw new Failure(400, "invalid include: expected \"content\" or \"metadata\"");
        };
        Skill skill = load(ctx, false);
        if (!metadata) {
            var files = files(skill.id());
            return filesOnly ? files : detail(skill, files);
        }
        var files = jdbc.sql(METADATA).param("skill_id", skill.id()).query((rs, i) -> new Metadata(
                rs.getObject("id", UUID.class), skill.id(), rs.getString("path"), rs.getLong("size"),
                rs.getString("content_hash"), ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")))).list();
        if (filesOnly) return files;
        var result = skill.summary().deepCopy().put("revision", skill.revision())
                .put("content_size", skill.content().getBytes(UTF_8).length).put("content_hash", hash(skill.content()));
        result.set("files", json.valueToTree(files));
        return result;
    }

    Map<String, ?> labels(Skill skill) {
        return Map.of("labels", scoped(CHIPS, skill).query((rs, i) -> IssueDetailsProjection.label(rs)).list());
    }

    JdbcClient.StatementSpec scoped(String sql, Skill skill) {
        return jdbc.sql(sql).param("skill_id", skill.id()).param("workspace_id", skill.workspace());
    }

    private static VersionHeader header(ResultSet rs, int row) throws SQLException {
        return new VersionHeader(rs.getObject("id", UUID.class), rs.getObject("skill_id", UUID.class),
                rs.getInt("version"), rs.getString("name"), rs.getString("source"),
                rs.getObject("restored_from_version", Integer.class), rs.getObject("created_by", UUID.class),
                ReadContext.timestamp(rs.getTimestamp("created_at")));
    }

    List<VersionHeader> versions(Skill skill) {
        return scoped(VERSIONS, skill).query(SkillLibrary::header).list();
    }

    Version version(Skill skill, String raw) {
        int version;
        try {
            version = Integer.parseInt(raw);
            if (version < 1) throw new NumberFormatException();
        } catch (NumberFormatException e) {
            throw new Failure(400, "invalid version");
        }
        return scoped(VERSION, skill).param("version", version).query((rs, i) -> {
            try {
                List<SnapshotFile> files = json.readerForListOf(SnapshotFile.class).readValue(rs.getString("files"));
                return new Version(header(rs, i), rs.getString("description"), rs.getString("content"), files);
            } catch (JsonProcessingException e) {
                throw new Failure(500, "failed to decode skill version");
            }
        }).optional().orElseThrow(() -> new Failure(404, "skill version not found"));
    }
}
