package ai.multica.server.reads;

import static ai.multica.server.reads.SkillLibrary.SKILLS;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.GoJson;
import ai.multica.server.reads.SkillLibrary.Failure;
import ai.multica.server.reads.SkillLibrary.File;
import ai.multica.server.reads.SkillLibrary.Skill;
import ai.multica.server.reads.SkillLibrary.SnapshotFile;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class SkillSnapshots {
    private static final String LATEST = SKILLS.statement("GetLatestSkillVersion", "skill_id");
    private static final String APPEND = SKILLS.statement("CreateSkillVersion");
    private static final JsonMapper JSON = JsonMapper.builder().disable(JsonWriteFeature.WRITE_HEX_UPPER_CASE).build();
    private static final int MAX_FILE = 1 << 20;
    private static final int MAX_BUNDLE = 8 << 20;
    private static final int MAX_FILES = 512;
    private final JdbcClient jdbc;
    private final SkillLibrary library;

    SkillSnapshots(JdbcClient jdbc, SkillLibrary library) {
        this.jdbc = jdbc;
        this.library = library;
    }

    private record Latest(int number, String digest) {}

    // Callers hold the skill row lock from baseline capture through the final snapshot.
    void baseline(Skill skill, Long revision) {
        if (revision != null && revision <= 0) {
            throw new Failure(400, "base_revision must be a positive revision from GET /api/skills/{id}");
        }
        if (revision != null && revision != skill.revision()) {
            throw new Failure(409, Map.of("error", "resource changed since it was loaded", "code", "revision_conflict",
                    "resource_type", "skill", "resource_id", skill.id(), "expected_revision", revision,
                    "actual_revision", skill.revision()));
        }
        if (!skill.plugin()) append(skill, "baseline", skill.creator(), null);
    }

    void append(Skill skill, String source, UUID user, Integer restored) {
        if (skill.plugin()) return;
        var latest = jdbc.sql(LATEST).param("skill_id", skill.id())
                .query((rs, i) -> new Latest(rs.getInt("version"), rs.getString("content_hash"))).optional().orElse(null);
        boolean baseline = "baseline".equals(source);
        if (baseline && latest != null) return;
        // Read back in database path order. Duplicate input paths have already collapsed to the final value.
        var files = snapshot(library.files(skill.id()));
        String name = skill.summary().required("name").asText();
        String description = skill.summary().required("description").asText();
        String digest = digest(name, description, skill.content(), files);
        if (latest != null && digest.equals(latest.digest())) return;
        library.scoped(APPEND, skill).param("version", latest == null ? 1 : latest.number() + 1)
                .param("name", name).param("description", description).param("content", skill.content())
                .param("files", encode(files), Types.OTHER).param("content_hash", digest).param("source", source)
                .param("restored_from_version", restored, Types.INTEGER).param("created_by", user, Types.OTHER)
                .param("created_at", baseline ? skill.updatedAt() : null, Types.TIMESTAMP)
                .query((rs, i) -> rs.getObject("id", UUID.class)).single();
    }

    static List<SnapshotFile> snapshot(List<File> files) {
        return files.stream().map(f -> new SnapshotFile(f.path(), f.content())).toList();
    }

    // Go hashes this struct in declaration order. The hash omits config, revision, and file identities.
    static String digest(String name, String description, String content, List<SnapshotFile> files) {
        var fields = new LinkedHashMap<String, Object>();
        fields.put("name", name);
        fields.put("description", description);
        fields.put("content", content);
        fields.put("files", files);
        return SkillLibrary.hash(GoJson.htmlSafe(encode(fields)));
    }

    private static String encode(Object value) {
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to encode skill snapshot", e);
        }
    }

    static boolean safe(String path) {
        if (path == null || path.isEmpty() || path.indexOf('\0') >= 0 || path.indexOf('\\') >= 0
                || (path.length() >= 2 && path.charAt(1) == ':' && path.substring(0, 1).matches("[a-zA-Z]"))) {
            return false;
        }
        for (String part : path.split("/", -1)) {
            if (part.isEmpty() || ".".equals(part) || "..".equals(part)) return false;
        }
        return true;
    }

    static boolean reserved(String path) {
        return "SKILL.md".equalsIgnoreCase(path);
    }

    static void validatePaths(List<SnapshotFile> files) {
        if (files == null) return;
        for (var file : files) {
            String path = file == null ? "" : file.path();
            if (!safe(path)) throw new Failure(400, "invalid file path: " + path);
        }
    }

    static void budget(String content, List<SnapshotFile> files) {
        var items = new LinkedHashMap<String, String>();
        items.put("SKILL.md", SkillLibrary.clean(content));
        if (files != null) {
            for (var file : files) {
                if (!reserved(file.path())) items.put(file.path(), file.content());
            }
        }
        if (items.size() - 1 > MAX_FILES) {
            throw new Failure(413, "skill exceeds the " + MAX_FILES + " supporting file limit");
        }
        long total = 0;
        for (var item : items.entrySet()) {
            int size = item.getValue().getBytes(UTF_8).length;
            if (size > MAX_FILE) {
                throw new Failure(413, "skill file " + ProjectQuery.quote(item.getKey()) + " is " + size
                        + " bytes, exceeding the " + MAX_FILE + " byte per-file limit");
            }
            if (!"SKILL.md".equals(item.getKey())) total += size;
        }
        if (total > MAX_BUNDLE) {
            throw new Failure(413, "skill supporting files total " + total + " bytes, exceeding the "
                    + MAX_BUNDLE + " byte total limit");
        }
    }
}
