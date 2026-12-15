package ai.multica.server.agents;

import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.GoJson;
import ai.multica.server.agents.SkillBundleParser.BundleBuilder;
import ai.multica.server.agents.SkillBundleParser.Frontmatter;
import ai.multica.server.agents.SkillBundleParser.ImportedSkill;
import ai.multica.server.agents.SkillBundleParser.SupportingFile;
import ai.multica.server.agents.SsrfSafeHttpFetcher.FetchedResponse;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportCapExceededException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportInputException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportSourceUnavailableException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.SsrfBlockedException;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Upstream fetcher (ClawHub, GitHub, skills.sh, and direct HTTPS skill URLs)
 * and transactional persistence + {@code skill_version} snapshot recorder
 * for {@code POST /api/skills/import} and {@code POST /api/skills/{id}/refresh}.
 */
@Service
class SkillImportService {
    private static final Logger LOG = LoggerFactory.getLogger(SkillImportService.class);

    static final String NOT_REFRESHABLE_MESSAGE =
            "this skill was not imported from a refreshable source (GitHub, skills.sh, or ClawHub)";
    static final int MAX_RENAME_ATTEMPTS = 50;

    private static final String CLAWHUB_API_BASE = "https://clawhub.ai/api/v1";
    private static final String GITHUB_API_BASE = "https://api.github.com";
    private static final String GITHUB_RAW_BASE = "https://raw.githubusercontent.com";

    private static final JsonMapper SNAPSHOT_JSON =
            JsonMapper.builder().disable(JsonWriteFeature.WRITE_HEX_UPPER_CASE).build();

    private static final SqlcQueries SKILLS = SqlcQueries.load("skill.sql");
    private static final String GET_BY_WORKSPACE_AND_NAME =
            SKILLS.statement("GetSkillByWorkspaceAndName", "workspace_id", "name");
    private static final String GET_IN_WORKSPACE =
            SKILLS.statement("GetSkillInWorkspace", "skill_id", "workspace_id");
    private static final String CREATE_SKILL =
            SKILLS.statement("CreateSkill", "workspace_id", "name", "description", "content", "config", "created_by");
    private static final String UPDATE_SKILL =
            SKILLS.statement("UpdateSkill", "id");
    private static final String LIST_FILES =
            SKILLS.statement("ListSkillFiles", "skill_id");
    private static final String UPSERT_FILE =
            SKILLS.statement("UpsertSkillFile", "skill_id", "path", "content");
    private static final String CLEAR_FILES =
            SKILLS.statement("DeleteSkillFilesBySkill", "skill_id");
    private static final String LATEST_VERSION =
            SKILLS.statement("GetLatestSkillVersion", "skill_id");
    private static final String APPEND_VERSION =
            SKILLS.statement("CreateSkillVersion");

    private final SsrfSafeHttpFetcher fetcher;
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;
    private final TransactionTemplate tx;
    private final String githubToken;

    @Autowired
    SkillImportService(
            SsrfSafeHttpFetcher fetcher,
            JdbcClient jdbc,
            ObjectMapper json,
            ApplicationEventPublisher events,
            PlatformTransactionManager transactionManager,
            Environment environment) {
        this(
                fetcher,
                jdbc,
                json,
                events,
                transactionManager,
                environment == null ? "" : environment.getProperty("GITHUB_TOKEN", ""));
    }

    SkillImportService(
            SsrfSafeHttpFetcher fetcher,
            JdbcClient jdbc,
            ObjectMapper json,
            ApplicationEventPublisher events,
            PlatformTransactionManager transactionManager,
            String githubToken) {
        this.fetcher = fetcher;
        this.jdbc = jdbc;
        this.json = json;
        this.events = events;
        this.tx = new TransactionTemplate(transactionManager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.githubToken = githubToken == null ? "" : githubToken.strip();
    }

    enum SourceKind {
        CLAWHUB("clawhub"),
        SKILLS_SH("skills_sh"),
        GITHUB("github"),
        GITHUB_RAW("github"),
        DIRECT_HTTPS("https");

        private final String originType;

        SourceKind(String originType) {
            this.originType = originType;
        }

        String originType() {
            return originType;
        }
    }

    record DetectedSource(SourceKind kind, String normalizedUrl) {}

    record StoredSkillRow(
            UUID id,
            UUID workspaceId,
            String name,
            String description,
            String content,
            String configRaw,
            long revision,
            UUID createdBy,
            boolean plugin,
            Timestamp createdAt,
            Timestamp updatedAt) {}

    record SkillFileDto(
            UUID id,
            UUID skillId,
            String path,
            String content,
            String createdAt,
            String updatedAt) {}

    record SnapshotFileEntry(String path, String content) {}

    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    record ExistingSkillIdentity(
            String id,
            String name,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String createdBy,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean canOverwrite) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record SkillImportResult(
            String status,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String reason,
            ObjectNode skill,
            ExistingSkillIdentity existingSkill) {}

    static final class SkillNotRefreshableException extends RuntimeException {
        SkillNotRefreshableException() {
            super(NOT_REFRESHABLE_MESSAGE);
        }
    }

    private static final class RawHttpStatusException extends IOException {
        final int statusCode;

        RawHttpStatusException(int statusCode) {
            super("HTTP " + statusCode);
            this.statusCode = statusCode;
        }
    }

    private static final class OverwriteAbort extends RuntimeException {
        final int status;
        final String reason;

        OverwriteAbort(int status, String reason) {
            super(reason);
            this.status = status;
            this.reason = reason;
        }
    }

    DetectedSource detectImportSource(String rawInput) {
        String raw = rawInput == null ? "" : rawInput.strip();
        if (raw.isEmpty()) {
            throw new IllegalArgumentException("empty URL");
        }
        String lowerRaw = raw.toLowerCase(Locale.ROOT);
        if (lowerRaw.startsWith("http://")) {
            throw new IllegalArgumentException("only HTTPS URLs are allowed");
        }
        if (!lowerRaw.startsWith("https://")) {
            if (lowerRaw.contains("://")) {
                throw new IllegalArgumentException("only HTTPS URLs are allowed");
            }
            if (!raw.contains("/") || !raw.contains(".")) {
                return new DetectedSource(SourceKind.CLAWHUB, raw);
            }
            raw = "https://" + raw;
        }

        URI parsed;
        try {
            parsed = URI.create(raw);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid URL: " + e.getMessage(), e);
        }

        try {
            SsrfSafeHttpFetcher.validatePublicHttpsUri(parsed, fetcher.dnsResolver());
        } catch (SsrfBlockedException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }

        String host = parsed.getHost().toLowerCase(Locale.ROOT);
        return switch (host) {
            case "clawhub.ai", "www.clawhub.ai" -> new DetectedSource(SourceKind.CLAWHUB, raw);
            case "skills.sh", "www.skills.sh" -> new DetectedSource(SourceKind.SKILLS_SH, raw);
            case "github.com", "www.github.com" -> new DetectedSource(SourceKind.GITHUB, raw);
            case "raw.githubusercontent.com" -> new DetectedSource(SourceKind.GITHUB_RAW, raw);
            default -> new DetectedSource(SourceKind.DIRECT_HTTPS, raw);
        };
    }

    ImportedSkill fetchFromDetectedSource(DetectedSource source, Instant deadline) throws IOException {
        return switch (source.kind()) {
            case CLAWHUB -> fetchFromClawHub(source.normalizedUrl(), deadline);
            case SKILLS_SH -> fetchFromSkillsSh(source.normalizedUrl(), deadline);
            case GITHUB -> fetchFromGitHub(source.normalizedUrl(), deadline);
            case GITHUB_RAW -> fetchFromGitHubRaw(source.normalizedUrl(), deadline);
            case DIRECT_HTTPS -> fetchFromDirectHttps(source.normalizedUrl(), deadline);
        };
    }

    ImportedSkill fetchFromStoredOrigin(String configRaw, Instant deadline) throws IOException {
        if (configRaw == null || configRaw.isBlank()) {
            throw new SkillNotRefreshableException();
        }
        JsonNode root;
        try {
            root = json.readTree(configRaw);
        } catch (JsonProcessingException e) {
            throw new SkillNotRefreshableException();
        }
        if (root == null || !root.isObject()) {
            throw new SkillNotRefreshableException();
        }
        JsonNode origin = root.get("origin");
        if (origin == null || !origin.isObject()) {
            throw new SkillNotRefreshableException();
        }
        String originType = origin.path("type").asText("");
        String sourceUrl = origin.path("source_url").asText("").strip();
        if (originType.isEmpty() || sourceUrl.isEmpty()) {
            throw new SkillNotRefreshableException();
        }
        boolean refreshableType = switch (originType) {
            case "clawhub", "skills_sh", "github", "https" -> true;
            default -> false;
        };
        if (!refreshableType) {
            throw new SkillNotRefreshableException();
        }
        DetectedSource detected;
        try {
            detected = detectImportSource(sourceUrl);
        } catch (IllegalArgumentException e) {
            throw new SkillNotRefreshableException();
        }
        if (!originType.equals(detected.kind().originType())) {
            throw new SkillNotRefreshableException();
        }
        return fetchFromDetectedSource(detected, deadline);
    }

    StoredSkillRow loadSkill(UUID workspaceId, UUID skillId, boolean lock) {
        String sql = lock ? GET_IN_WORKSPACE.replaceFirst(";$", "") + " FOR UPDATE" : GET_IN_WORKSPACE;
        return jdbc.sql(sql)
                .param("skill_id", skillId)
                .param("workspace_id", workspaceId)
                .query(SkillImportService::mapStoredSkill)
                .optional()
                .orElse(null);
    }

    StoredSkillRow lookupSkillByName(UUID workspaceId, String name) {
        return jdbc.sql(GET_BY_WORKSPACE_AND_NAME)
                .param("workspace_id", workspaceId)
                .param("name", name)
                .query(SkillImportService::mapStoredSkill)
                .optional()
                .orElse(null);
    }

    ResponseEntity<?> finishImport(
            ReadContext ctx,
            TaskActor actor,
            String strategy,
            boolean structuredResult,
            ImportedSkill imported) {
        String cleanName = SkillBundleParser.sanitizeText(imported.name());
        if (cleanName.isEmpty()) {
            return AgentMutationSupport.error(400, "name is required");
        }

        Map<String, Object> configMap = new LinkedHashMap<>();
        if (imported.origin() != null) {
            configMap.put("origin", imported.origin());
        }

        if (structuredResult) {
            StoredSkillRow existing;
            try {
                existing = lookupSkillByName(ctx.workspaceId(), cleanName);
            } catch (DataAccessException e) {
                return ResponseEntity.status(500).body(new SkillImportResult(
                        "failed", "failed to check for existing skill", null, null));
            }
            if (existing != null) {
                return resolveImportConflict(ctx, actor, strategy, cleanName, imported, configMap, existing);
            }
        }

        try {
            SkillTxResult created = createImportedSkillWithName(ctx, cleanName, imported, configMap);
            publishSkillEvent("skill:created", ctx, actor, created.skillId(), created.summary());
            if (structuredResult) {
                return ResponseEntity.status(201).body(new SkillImportResult(
                        "created", null, created.detail(), null));
            }
            return ResponseEntity.status(201).body(created.detail());
        } catch (DuplicateKeyException dup) {
            StoredSkillRow existing = null;
            try {
                existing = lookupSkillByName(ctx.workspaceId(), cleanName);
            } catch (DataAccessException ignored) {
                existing = null;
            }
            if (structuredResult && existing != null) {
                return resolveImportConflict(ctx, actor, strategy, cleanName, imported, configMap, existing);
            }
            if (existing != null) {
                return ResponseEntity.status(409).body(Map.of(
                        "error", "a skill with this name already exists",
                        "existing_skill", existingIdentity(existing, null, null)));
            }
            return AgentMutationSupport.error(409, "a skill with this name already exists");
        } catch (DataAccessException | TransactionException e) {
            LOG.warn("create imported skill failed workspace_id={} error={}", ctx.workspaceId(), e.getMessage());
            return AgentMutationSupport.error(500, "failed to create skill");
        }
    }

    ResponseEntity<?> applyRefresh(
            ReadContext ctx,
            TaskActor actor,
            StoredSkillRow initialSkill,
            ImportedSkill imported) {
        String newName = SkillBundleParser.sanitizeText(imported.name());
        if (newName.isEmpty()) {
            newName = initialSkill.name();
        }
        Map<String, Object> mergedConfig = mergeSkillConfigOrigin(initialSkill.configRaw(), imported.origin());
        boolean isAdmin = AgentMutationSupport.isManager(ctx);
        final String finalNewName = newName;

        try {
            SkillTxResult updated = tx.execute(status -> {
                StoredSkillRow locked = loadSkill(ctx.workspaceId(), initialSkill.id(), true);
                if (locked == null) {
                    throw new OverwriteAbort(404, "skill not found");
                }
                boolean isCreator = AgentMutationSupport.requestRepresentsUser(ctx, actor, locked.createdBy());
                if (!isAdmin && !isCreator) {
                    throw new OverwriteAbort(
                            403, "only the skill creator or a workspace admin can update this skill from its source");
                }
                recordBaselineIfNeeded(locked);
                String configJson = writeJson(mergedConfig);
                StoredSkillRow after;
                try {
                    after = jdbc.sql(UPDATE_SKILL)
                            .param("id", locked.id())
                            .param("name", finalNewName)
                            .param("description", SkillBundleParser.sanitizeText(imported.description()))
                            .param("content", SkillBundleParser.sanitizeText(imported.content()))
                            .param("config", configJson, Types.OTHER)
                            .query(SkillImportService::mapStoredSkill)
                            .single();
                } catch (DuplicateKeyException dup) {
                    throw new OverwriteAbort(
                            409, "a skill named \"" + finalNewName + "\" already exists in this workspace");
                }
                jdbc.sql(CLEAR_FILES).param("skill_id", after.id()).update();
                List<SkillFileDto> savedFiles = insertSupportingFiles(after.id(), imported.files());
                appendSkillVersion(after, "refresh", ctx.userId());
                return toTxResult(after, savedFiles);
            });

            publishSkillEvent("skill:updated", ctx, actor, updated.skillId(), updated.summary());
            return ResponseEntity.ok(updated.detail());
        } catch (OverwriteAbort e) {
            return AgentMutationSupport.error(e.status, e.reason);
        } catch (DataAccessException | TransactionException e) {
            LOG.warn("refresh skill failed skill_id={} error={}", initialSkill.id(), e.getMessage());
            return AgentMutationSupport.error(500, "failed to update skill from source");
        }
    }

    private ResponseEntity<?> resolveImportConflict(
            ReadContext ctx,
            TaskActor actor,
            String strategy,
            String name,
            ImportedSkill imported,
            Map<String, Object> configMap,
            StoredSkillRow existing) {
        ExistingSkillIdentity existingInfo = existingIdentity(existing, ctx, actor);
        return switch (strategy) {
            case "skip" -> ResponseEntity.ok(new SkillImportResult(
                    "skipped", "a skill with this name already exists", null, existingInfo));
            case "overwrite" -> {
                if (!existingInfo.canOverwrite()) {
                    yield ResponseEntity.status(403).body(new SkillImportResult(
                            "failed", "only the skill creator can overwrite this skill", null, existingInfo));
                }
                try {
                    SkillTxResult overwritten = tx.execute(status -> {
                        StoredSkillRow locked = loadSkill(ctx.workspaceId(), existing.id(), true);
                        if (locked == null) {
                            throw new OverwriteAbort(409, "target skill no longer exists");
                        }
                        if (!Objects.equals(name, locked.name())) {
                            throw new OverwriteAbort(409, "target skill name no longer matches the imported skill");
                        }
                        if (!AgentMutationSupport.requestRepresentsUser(ctx, actor, locked.createdBy())) {
                            throw new OverwriteAbort(403, "only the skill creator can overwrite this skill");
                        }
                        recordBaselineIfNeeded(locked);
                        StoredSkillRow after = jdbc.sql(UPDATE_SKILL)
                                .param("id", locked.id())
                                .param("name", name)
                                .param("description", SkillBundleParser.sanitizeText(imported.description()))
                                .param("content", SkillBundleParser.sanitizeText(imported.content()))
                                .param("config", writeJson(configMap), Types.OTHER)
                                .query(SkillImportService::mapStoredSkill)
                                .single();
                        jdbc.sql(CLEAR_FILES).param("skill_id", after.id()).update();
                        List<SkillFileDto> savedFiles = insertSupportingFiles(after.id(), imported.files());
                        appendSkillVersion(after, "import", ctx.userId());
                        return toTxResult(after, savedFiles);
                    });
                    publishSkillEvent("skill:updated", ctx, actor, overwritten.skillId(), overwritten.summary());
                    yield ResponseEntity.ok(new SkillImportResult("updated", null, overwritten.detail(), null));
                } catch (OverwriteAbort e) {
                    yield ResponseEntity.status(e.status).body(new SkillImportResult(
                            "failed", e.reason, null, existingInfo));
                } catch (DataAccessException | TransactionException e) {
                    LOG.warn("overwrite imported skill failed skill_id={} error={}", existing.id(), e.getMessage());
                    yield ResponseEntity.status(500).body(new SkillImportResult(
                            "failed", "failed to overwrite skill", null, existingInfo));
                }
            }
            case "rename" -> {
                for (int suffix = 2; suffix < MAX_RENAME_ATTEMPTS + 2; suffix++) {
                    String candidate = name + "-" + suffix;
                    try {
                        SkillTxResult renamed = createImportedSkillWithName(ctx, candidate, imported, configMap);
                        publishSkillEvent("skill:created", ctx, actor, renamed.skillId(), renamed.summary());
                        yield ResponseEntity.status(201).body(new SkillImportResult(
                                "created", "renamed to avoid an existing skill", renamed.detail(), existingInfo));
                    } catch (DuplicateKeyException ignored) {
                        // Try next suffix.
                    } catch (DataAccessException | TransactionException e) {
                        LOG.warn("create renamed skill failed workspace_id={} error={}",
                                ctx.workspaceId(), e.getMessage());
                        yield ResponseEntity.status(500).body(new SkillImportResult(
                                "failed", "failed to create renamed skill", null, existingInfo));
                    }
                }
                yield ResponseEntity.status(500).body(new SkillImportResult(
                        "failed", "failed to create renamed skill", null, existingInfo));
            }
            default -> ResponseEntity.status(409).body(new SkillImportResult(
                    "conflict",
                    "a skill with this name already exists; use --on-conflict overwrite to replace it or --on-conflict rename to import a copy",
                    null,
                    existingInfo));
        };
    }

    private record SkillTxResult(UUID skillId, ObjectNode summary, ObjectNode detail) {}

    private SkillTxResult createImportedSkillWithName(
            ReadContext ctx,
            String name,
            ImportedSkill imported,
            Map<String, Object> configMap) {
        return tx.execute(status -> {
            StoredSkillRow created = jdbc.sql(CREATE_SKILL)
                    .param("workspace_id", ctx.workspaceId())
                    .param("name", SkillBundleParser.sanitizeText(name))
                    .param("description", SkillBundleParser.sanitizeText(imported.description()))
                    .param("content", SkillBundleParser.sanitizeText(imported.content()))
                    .param("config", writeJson(configMap), Types.OTHER)
                    .param("created_by", ctx.userId())
                    .query(SkillImportService::mapStoredSkill)
                    .single();
            List<SkillFileDto> savedFiles = insertSupportingFiles(created.id(), imported.files());
            appendSkillVersion(created, "import", ctx.userId());
            return toTxResult(created, savedFiles);
        });
    }

    private List<SkillFileDto> insertSupportingFiles(UUID skillId, List<SupportingFile> files) {
        List<SkillFileDto> out = new ArrayList<>();
        if (files == null) {
            return out;
        }
        for (SupportingFile file : files) {
            if (file == null
                    || !SkillBundleParser.isSafeFilePath(file.path())
                    || SkillBundleParser.isReservedContentPath(file.path())) {
                continue;
            }
            SkillFileDto saved = jdbc.sql(UPSERT_FILE)
                    .param("skill_id", skillId)
                    .param("path", file.path())
                    .param("content", SkillBundleParser.sanitizeText(file.content()))
                    .query(SkillImportService::mapSkillFile)
                    .single();
            out.add(saved);
        }
        return out;
    }

    private void recordBaselineIfNeeded(StoredSkillRow skill) {
        if (skill.plugin()) {
            return;
        }
        appendSkillVersion(skill, "baseline", skill.createdBy());
    }

    private void appendSkillVersion(StoredSkillRow skill, String source, UUID userId) {
        if (skill.plugin()) {
            return;
        }
        record Latest(int version, String digest) {}
        Latest latest = jdbc.sql(LATEST_VERSION)
                .param("skill_id", skill.id())
                .query((rs, i) -> new Latest(rs.getInt("version"), rs.getString("content_hash")))
                .optional()
                .orElse(null);
        boolean baseline = "baseline".equals(source);
        if (baseline && latest != null) {
            return;
        }
        List<SnapshotFileEntry> dbFiles = jdbc.sql(LIST_FILES)
                .param("skill_id", skill.id())
                .query((rs, i) -> new SnapshotFileEntry(
                        rs.getString("path"),
                        SkillBundleParser.sanitizeText(rs.getString("content"))))
                .list();
        String digest = snapshotDigest(skill.name(), skill.description(), skill.content(), dbFiles);
        if (latest != null && digest.equals(latest.digest())) {
            return;
        }
        jdbc.sql(APPEND_VERSION)
                .param("skill_id", skill.id())
                .param("workspace_id", skill.workspaceId())
                .param("version", latest == null ? 1 : latest.version() + 1)
                .param("name", skill.name())
                .param("description", skill.description())
                .param("content", skill.content())
                .param("files", encodeSnapshotJson(dbFiles), Types.OTHER)
                .param("content_hash", digest)
                .param("source", source)
                .param("restored_from_version", null, Types.INTEGER)
                .param("created_by", userId, Types.OTHER)
                .param("created_at", baseline ? skill.updatedAt() : null, Types.TIMESTAMP)
                .query((rs, i) -> rs.getObject("id", UUID.class))
                .single();
    }

    static String snapshotDigest(
            String name, String description, String content, List<SnapshotFileEntry> files) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("name", name);
        fields.put("description", description);
        fields.put("content", content);
        fields.put("files", files);
        return sha256Hex(GoJson.htmlSafe(encodeSnapshotJson(fields)));
    }

    private static String encodeSnapshotJson(Object value) {
        try {
            return SNAPSHOT_JSON.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to encode skill snapshot", e);
        }
    }

    private static String sha256Hex(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private SkillTxResult toTxResult(StoredSkillRow skill, List<SkillFileDto> files) {
        ObjectNode summary = json.createObjectNode()
                .put("id", skill.id().toString())
                .put("workspace_id", skill.workspaceId().toString())
                .put("name", skill.name())
                .put("description", skill.description())
                .put("created_by", skill.createdBy() == null ? null : skill.createdBy().toString())
                .put("created_at", ReadContext.timestamp(skill.createdAt()))
                .put("updated_at", ReadContext.timestamp(skill.updatedAt()));
        JsonNode cfgNode = null;
        if (skill.configRaw() != null && !skill.configRaw().isBlank()) {
            try {
                cfgNode = json.readTree(skill.configRaw());
            } catch (JsonProcessingException ignored) {
                cfgNode = null;
            }
        }
        summary.set("config", cfgNode == null || cfgNode.isNull() ? json.createObjectNode() : cfgNode);

        ObjectNode detail = summary.deepCopy()
                .put("revision", skill.revision())
                .put("content", skill.content());
        detail.set("files", json.valueToTree(files));
        return new SkillTxResult(skill.id(), summary, detail);
    }

    private void publishSkillEvent(
            String eventType, ReadContext ctx, TaskActor actor, UUID skillId, ObjectNode summary) {
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        eventType,
                        ctx.workspaceId(),
                        actor == null ? "member" : "agent",
                        actor == null ? ctx.userId() : actor.agentId(),
                        Map.of("skill_id", skillId.toString(), "skill", summary),
                        null));
    }

    private ExistingSkillIdentity existingIdentity(StoredSkillRow row, ReadContext ctx, TaskActor actor) {
        boolean canOverwrite = ctx != null
                && row.createdBy() != null
                && AgentMutationSupport.requestRepresentsUser(ctx, actor, row.createdBy());
        return new ExistingSkillIdentity(
                row.id().toString(),
                row.name(),
                row.createdBy() == null ? null : row.createdBy().toString(),
                canOverwrite);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> mergeSkillConfigOrigin(String existingConfigRaw, Map<String, Object> origin) {
        Map<String, Object> config = new LinkedHashMap<>();
        if (existingConfigRaw != null && !existingConfigRaw.isBlank()) {
            try {
                Map<String, Object> decoded = json.readValue(existingConfigRaw, Map.class);
                if (decoded != null) {
                    config.putAll(decoded);
                }
            } catch (IOException ignored) {
                // Replace malformed config with fresh map.
            }
        }
        if (origin != null) {
            config.put("origin", origin);
        }
        return config;
    }

    private String writeJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            return "{}";
        }
    }

    // ── Upstream Fetchers ────────────────────────────────────────────────

    private ImportedSkill fetchFromClawHub(String rawUrl, Instant deadline) throws IOException {
        String slug = parseClawHubSlug(rawUrl);

        URI detailUri = URI.create(CLAWHUB_API_BASE + "/skills/" + urlSegment(slug));
        FetchedResponse detailResp = fetcher.get(detailUri, Map.of("Accept", "application/json"),
                SkillBundleParser.MAX_FILE_BYTES, deadline);
        if (detailResp.statusCode() == 404) {
            throw new ImportInputException("skill not found on ClawHub: " + slug);
        }
        if (detailResp.statusCode() != 200) {
            throw new IOException("ClawHub returned status " + detailResp.statusCode());
        }

        JsonNode chRoot = json.readTree(detailResp.body());
        JsonNode chSkill = chRoot.path("skill");
        String displayName = chSkill.path("displayName").asText("");
        String summary = chSkill.path("summary").asText("");
        String latestVersion = chSkill.path("tags").path("latest").asText("");
        if (latestVersion.isEmpty()) {
            latestVersion = chRoot.path("latestVersion").path("version").asText("");
        }

        List<String> filePaths = new ArrayList<>();
        if (!latestVersion.isEmpty()) {
            URI verUri = URI.create(CLAWHUB_API_BASE + "/skills/" + urlSegment(slug)
                    + "/versions/" + urlSegment(latestVersion));
            FetchedResponse verResp = fetcher.get(verUri, Map.of("Accept", "application/json"),
                    SkillBundleParser.MAX_FILE_BYTES, deadline);
            if (verResp.statusCode() != 200) {
                throw new IOException("ClawHub returned status " + verResp.statusCode()
                        + " for version " + latestVersion + " of " + slug);
            }
            JsonNode verRoot = json.readTree(verResp.body());
            JsonNode filesNode = verRoot.path("version").path("files");
            if (filesNode.isArray()) {
                for (JsonNode f : filesNode) {
                    String fp = f.path("path").asText("");
                    if (!fp.isEmpty()) {
                        filePaths.add(fp);
                    }
                }
            }
        }

        Map<String, Object> origin = new LinkedHashMap<>();
        origin.put("type", "clawhub");
        origin.put("source_url", rawUrl);
        origin.put("slug", slug);

        BundleBuilder builder = new BundleBuilder(
                displayName.isEmpty() ? slug : displayName, summary, origin);

        for (String fp : filePaths) {
            if (SkillBundleParser.isLikelyBinaryFilePath(fp)) {
                continue;
            }
            String fileUrl = CLAWHUB_API_BASE + "/skills/" + urlSegment(slug)
                    + "/file?path=" + queryParam(fp);
            if (!latestVersion.isEmpty()) {
                fileUrl += "&version=" + queryParam(latestVersion);
            }
            byte[] body = fetchRawFile(URI.create(fileUrl), deadline);
            String text = decodeUtf8(body);
            if (SkillBundleParser.CONTENT_FILENAME.equals(fp)) {
                builder.content(text);
            } else {
                builder.addFile(fp, text);
            }
        }

        if (builder.content().isEmpty()) {
            throw new ImportInputException("clawhub import: SKILL.md is empty or missing for " + slug);
        }
        return builder.build();
    }

    private static String parseClawHubSlug(String raw) {
        if (!raw.startsWith("http://") && !raw.startsWith("https://")) {
            if (raw.isBlank() || raw.contains("/")) {
                throw new ImportInputException("could not extract skill slug from URL: " + raw);
            }
            return raw;
        }
        URI uri;
        try {
            uri = URI.create(raw);
        } catch (IllegalArgumentException e) {
            throw new ImportInputException("invalid URL: " + raw);
        }
        String trimmedPath = trimSlashes(uri.getPath());
        if (trimmedPath.isEmpty()) {
            throw new ImportInputException("missing skill slug in URL");
        }
        String[] parts = trimmedPath.split("/");
        if (parts.length == 2 && !parts[1].isEmpty()) {
            return parts[1];
        }
        if (parts.length == 1 && !parts[0].isEmpty()) {
            return parts[0];
        }
        throw new ImportInputException("could not extract skill slug from URL: " + raw);
    }

    private ImportedSkill fetchFromSkillsSh(String rawUrl, Instant deadline) throws IOException {
        URI uri = URI.create(rawUrl);
        String trimmedPath = trimSlashes(uri.getPath());
        String[] parts = trimmedPath.isEmpty() ? new String[0] : trimmedPath.split("/");
        if (parts.length != 3 || parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) {
            throw new ImportInputException(
                    "expected URL format: skills.sh/{owner}/{repo}/{skill-name}, got: " + uri.getPath());
        }
        String owner = parts[0];
        String repo = parts[1];
        String skillName = parts[2];

        String defaultBranch = fetchGitHubDefaultBranch(owner, repo, deadline);
        String rawPrefix = GITHUB_RAW_BASE + "/" + urlSegment(owner) + "/" + urlSegment(repo)
                + "/" + escapeRefPath(defaultBranch);

        GitHubTreeResult treeResult;
        try {
            treeResult = fetchGitHubTree(owner, repo, defaultBranch, deadline);
        } catch (IOException e) {
            throw new ImportSourceUnavailableException(
                    "could not read the " + owner + "/" + repo + " repository tree: " + e.getMessage());
        }

        ResolvedSkillDir resolved = resolveSkillDirFromTree(
                owner, repo, rawPrefix, skillName, treeResult, deadline);

        Frontmatter fm = SkillBundleParser.parseFrontmatter(resolved.skillMdContent());
        String finalName = fm.name().isEmpty() ? skillName : fm.name();
        Map<String, Object> origin = new LinkedHashMap<>();
        origin.put("type", "skills_sh");
        origin.put("source_url", rawUrl);
        origin.put("owner", owner);
        origin.put("repo", repo);
        origin.put("skill", skillName);

        BundleBuilder builder = new BundleBuilder(finalName, fm.description(), origin)
                .content(resolved.skillMdContent());

        if (treeResult.truncated()) {
            addSupportingFilesViaCrawl(builder, owner, repo, defaultBranch, resolved.skillDir(), deadline);
        } else {
            addSupportingFilesFromTree(builder, treeResult.entries(), rawPrefix, resolved.skillDir(), deadline);
        }
        return builder.build();
    }

    private ImportedSkill fetchFromGitHub(String rawUrl, Instant deadline) throws IOException {
        GitHubSpec spec = parseGitHubUrl(rawUrl);
        if (!spec.refSegments().isEmpty()) {
            spec = resolveGitHubRefAndPath(spec, deadline);
        }
        String ref = spec.ref().isEmpty()
                ? fetchGitHubDefaultBranch(spec.owner(), spec.repo(), deadline)
                : spec.ref();
        String skillDir = spec.skillDir();

        String rawPrefix = GITHUB_RAW_BASE + "/" + urlSegment(spec.owner()) + "/" + urlSegment(spec.repo())
                + "/" + escapeRefPath(ref);
        String skillMdPath = skillDir.isEmpty() ? "SKILL.md" : skillDir + "/SKILL.md";

        byte[] skillMdBytes;
        try {
            skillMdBytes = fetchRawFile(URI.create(buildRawGitHubUrl(rawPrefix, skillMdPath)), deadline);
        } catch (RawHttpStatusException statusErr) {
            if (statusErr.statusCode == 404) {
                if (skillDir.isEmpty()) {
                    throw new ImportInputException("SKILL.md not found at the root of "
                            + spec.owner() + "/" + spec.repo() + "@" + ref);
                }
                throw new ImportInputException("SKILL.md not found at " + skillMdPath + " in "
                        + spec.owner() + "/" + spec.repo() + "@" + ref);
            }
            throw new IOException("could not fetch " + skillMdPath + " from GitHub: " + statusErr.getMessage(),
                    statusErr);
        }

        String skillMdContent = decodeUtf8(skillMdBytes);
        Frontmatter fm = SkillBundleParser.parseFrontmatter(skillMdContent);
        String derivedName = fm.name();
        if (derivedName.isEmpty()) {
            derivedName = skillDir.isEmpty() ? spec.repo() : lastPathSegment(skillDir);
        }

        Map<String, Object> origin = new LinkedHashMap<>();
        origin.put("type", "github");
        origin.put("source_url", rawUrl);
        origin.put("owner", spec.owner());
        origin.put("repo", spec.repo());
        origin.put("ref", ref);
        origin.put("path", skillDir);

        BundleBuilder builder = new BundleBuilder(derivedName, fm.description(), origin)
                .content(skillMdContent);

        try {
            GitHubTreeResult tree = fetchGitHubTree(spec.owner(), spec.repo(), ref, deadline);
            if (!tree.truncated()) {
                addSupportingFilesFromTree(builder, tree.entries(), rawPrefix, skillDir, deadline);
                return builder.build();
            }
        } catch (IOException ignored) {
            // Fall back to per-directory contents crawl when recursive tree API fails.
        }
        addSupportingFilesViaCrawl(builder, spec.owner(), spec.repo(), ref, skillDir, deadline);
        return builder.build();
    }

    private ImportedSkill fetchFromGitHubRaw(String rawUrl, Instant deadline) throws IOException {
        URI uri = URI.create(rawUrl);
        String trimmed = trimSlashes(uri.getPath());
        String[] parts = trimmed.isEmpty() ? new String[0] : trimmed.split("/");
        if (parts.length < 4) {
            throw new ImportInputException(
                    "expected raw.githubusercontent.com/{owner}/{repo}/{ref}/{path.../SKILL.md}");
        }
        String owner = parts[0];
        String repo = parts[1];
        String ref = parts[2];
        String rest = String.join("/", Arrays.copyOfRange(parts, 3, parts.length));
        String skillDir;
        URI targetSkillMdUri;
        if (SkillBundleParser.CONTENT_FILENAME.equalsIgnoreCase(lastPathSegment(rest))) {
            int slash = rest.lastIndexOf('/');
            skillDir = slash < 0 ? "" : rest.substring(0, slash);
            targetSkillMdUri = uri;
        } else {
            skillDir = rest;
            String rawPrefix = GITHUB_RAW_BASE + "/" + urlSegment(owner) + "/" + urlSegment(repo)
                    + "/" + escapeRefPath(ref);
            targetSkillMdUri = URI.create(buildRawGitHubUrl(rawPrefix, skillDir + "/SKILL.md"));
        }

        byte[] skillMdBytes;
        try {
            skillMdBytes = fetchRawFile(targetSkillMdUri, deadline);
        } catch (RawHttpStatusException statusErr) {
            if (statusErr.statusCode == 404) {
                throw new ImportInputException("SKILL.md not found at " + targetSkillMdUri);
            }
            throw statusErr;
        }

        String skillMdContent = decodeUtf8(skillMdBytes);
        Frontmatter fm = SkillBundleParser.parseFrontmatter(skillMdContent);
        String derivedName = fm.name();
        if (derivedName.isEmpty()) {
            derivedName = skillDir.isEmpty() ? repo : lastPathSegment(skillDir);
        }

        Map<String, Object> origin = new LinkedHashMap<>();
        origin.put("type", "github");
        origin.put("source_url", rawUrl);
        origin.put("owner", owner);
        origin.put("repo", repo);
        origin.put("ref", ref);
        origin.put("path", skillDir);

        BundleBuilder builder = new BundleBuilder(derivedName, fm.description(), origin)
                .content(skillMdContent);

        String rawPrefix = GITHUB_RAW_BASE + "/" + urlSegment(owner) + "/" + urlSegment(repo)
                + "/" + escapeRefPath(ref);
        try {
            GitHubTreeResult tree = fetchGitHubTree(owner, repo, ref, deadline);
            if (!tree.truncated()) {
                addSupportingFilesFromTree(builder, tree.entries(), rawPrefix, skillDir, deadline);
            }
        } catch (IOException ignored) {
            // Raw single-file URL remains usable when repository tree metadata is not exposed.
        }
        return builder.build();
    }

    private ImportedSkill fetchFromDirectHttps(String rawUrl, Instant deadline) throws IOException {
        URI uri = URI.create(rawUrl);
        String path = uri.getPath() == null ? "" : uri.getPath();
        String lowerPath = path.toLowerCase(Locale.ROOT);
        boolean archiveUrl = lowerPath.endsWith(".zip") || lowerPath.endsWith(".skill");
        int cap = archiveUrl ? SkillBundleParser.MAX_ARCHIVE_UPLOAD_BYTES : SkillBundleParser.MAX_FILE_BYTES;

        FetchedResponse resp = fetcher.get(uri, Map.of("Accept", "text/markdown, text/plain, application/zip, */*"),
                cap, deadline);
        if (resp.statusCode() == 404 && !lowerPath.endsWith("skill.md") && !archiveUrl) {
            String base = rawUrl.endsWith("/") ? rawUrl : rawUrl + "/";
            URI fallbackUri = URI.create(base + "SKILL.md");
            resp = fetcher.get(fallbackUri, Map.of("Accept", "text/markdown, text/plain, */*"),
                    SkillBundleParser.MAX_FILE_BYTES, deadline);
        }
        if (resp.statusCode() == 404) {
            throw new ImportInputException("SKILL.md not found at " + rawUrl);
        }
        if (resp.statusCode() != 200) {
            throw new IOException("upstream returned HTTP " + resp.statusCode());
        }

        byte[] body = resp.body();
        Map<String, Object> origin = new LinkedHashMap<>();
        origin.put("type", "https");
        origin.put("source_url", rawUrl);

        if (isZipSignature(body)) {
            ImportedSkill parsed;
            try {
                parsed = SkillBundleParser.parseArchive(body, lastPathSegment(trimSlashes(path)));
            } catch (SkillBundleParser.ArchiveParseException e) {
                throw new ImportInputException(e.getMessage());
            }
            return new ImportedSkill(
                    parsed.name(), parsed.description(), parsed.content(), parsed.files(), origin);
        }

        if (body.length > SkillBundleParser.MAX_FILE_BYTES) {
            throw new ImportCapExceededException(
                    "file exceeds " + SkillBundleParser.MAX_FILE_BYTES + " byte limit");
        }
        String text = decodeUtf8Strict(body);
        if (text.isBlank()) {
            throw new ImportInputException("SKILL.md is empty at " + rawUrl);
        }

        Frontmatter fm = SkillBundleParser.parseFrontmatter(text);
        String derivedName = fm.name();
        if (derivedName.isEmpty()) {
            derivedName = deriveNameFromUrlPath(uri);
        }
        return new BundleBuilder(derivedName, fm.description(), origin).content(text).build();
    }

    private static boolean isZipSignature(byte[] data) {
        return data != null
                && data.length >= 4
                && data[0] == 'P'
                && data[1] == 'K'
                && ((data[2] == 3 && data[3] == 4) || (data[2] == 5 && data[3] == 6));
    }

    private static String deriveNameFromUrlPath(URI uri) {
        String trimmed = trimSlashes(uri.getPath());
        if (trimmed.isEmpty()) {
            return uri.getHost();
        }
        String[] parts = trimmed.split("/");
        String last = parts[parts.length - 1];
        if (SkillBundleParser.CONTENT_FILENAME.equalsIgnoreCase(last) && parts.length >= 2) {
            return parts[parts.length - 2];
        }
        int dot = last.lastIndexOf('.');
        if (dot > 0) {
            last = last.substring(0, dot);
        }
        return last.isEmpty() ? uri.getHost() : last;
    }

    // ── GitHub Helpers ───────────────────────────────────────────────────

    private record GitHubSpec(
            String owner, String repo, String ref, String skillDir, List<String> refSegments) {}

    private record GitHubTreeEntry(String path, String type, long size) {}

    private record GitHubTreeResult(List<GitHubTreeEntry> entries, boolean truncated) {}

    private record ResolvedSkillDir(String skillDir, String skillMdContent) {}

    private static GitHubSpec parseGitHubUrl(String rawUrl) {
        URI uri;
        try {
            uri = URI.create(rawUrl);
        } catch (IllegalArgumentException e) {
            throw new ImportInputException("invalid GitHub URL: " + rawUrl);
        }
        String trimmed = trimSlashes(uri.getPath());
        String[] parts = trimmed.isEmpty() ? new String[0] : trimmed.split("/");
        if (parts.length < 2 || parts[0].isEmpty() || parts[1].isEmpty()) {
            throw new ImportInputException("expected github.com/{owner}/{repo}");
        }
        String owner = parts[0];
        String repo = parts[1].endsWith(".git")
                ? parts[1].substring(0, parts[1].length() - 4)
                : parts[1];
        if (parts.length == 2) {
            return new GitHubSpec(owner, repo, "", "", List.of());
        }
        String kind = parts[2];
        if ("tree".equals(kind)) {
            if (parts.length < 4) {
                return new GitHubSpec(owner, repo, "", "", List.of());
            }
            List<String> segs = List.of(Arrays.copyOfRange(parts, 3, parts.length));
            String optimisticRef = segs.getFirst();
            String optimisticDir = segs.size() == 1 ? "" : String.join("/", segs.subList(1, segs.size()));
            return new GitHubSpec(owner, repo, optimisticRef, optimisticDir, segs);
        }
        if ("blob".equals(kind)) {
            if (parts.length < 5
                    || !SkillBundleParser.CONTENT_FILENAME.equalsIgnoreCase(parts[parts.length - 1])) {
                throw new ImportInputException(
                        "GitHub blob URL must point to SKILL.md (github.com/{owner}/{repo}/blob/{ref}/.../SKILL.md)");
            }
            List<String> segs = List.of(Arrays.copyOfRange(parts, 3, parts.length - 1));
            String optimisticRef = segs.getFirst();
            String optimisticDir = segs.size() == 1 ? "" : String.join("/", segs.subList(1, segs.size()));
            return new GitHubSpec(owner, repo, optimisticRef, optimisticDir, segs);
        }
        throw new ImportInputException(
                "unsupported GitHub URL path; expected /tree/{ref}/{path} or /blob/{ref}/{path}/SKILL.md");
    }

    private GitHubSpec resolveGitHubRefAndPath(GitHubSpec spec, Instant deadline) throws IOException {
        List<String> segs = spec.refSegments();
        if (segs.isEmpty()) {
            return spec;
        }
        List<String> tried = new ArrayList<>(segs.size());
        boolean blocked = false;
        for (int n = segs.size(); n >= 1; n--) {
            String candidate = String.join("/", segs.subList(0, n));
            tried.add(candidate);
            URI apiUri = URI.create(GITHUB_API_BASE + "/repos/" + urlSegment(spec.owner())
                    + "/" + urlSegment(spec.repo()) + "/commits/" + escapeRefPath(candidate));
            Map<String, String> headers = githubHeaders("application/vnd.github.v3.sha");
            FetchedResponse resp = fetcher.get(apiUri, headers, SkillBundleParser.MAX_FILE_BYTES, deadline);
            int code = resp.statusCode();
            if (code == 200) {
                String dir = n == segs.size() ? "" : String.join("/", segs.subList(n, segs.size()));
                return new GitHubSpec(spec.owner(), spec.repo(), candidate, dir, List.of());
            }
            if (code == 404 || code == 422) {
                continue;
            }
            if (code == 401 || code == 403 || code == 429) {
                blocked = true;
                continue;
            }
            throw new IOException("github API returned status " + code + " for ref \"" + candidate + "\"");
        }
        if (blocked) {
            return new GitHubSpec(spec.owner(), spec.repo(), spec.ref(), spec.skillDir(), List.of());
        }
        throw new ImportInputException("could not resolve ref in github.com/" + spec.owner() + "/" + spec.repo()
                + " URL — tried: " + String.join(", ", tried));
    }

    private String fetchGitHubDefaultBranch(String owner, String repo, Instant deadline) {
        try {
            URI uri = URI.create(GITHUB_API_BASE + "/repos/" + urlSegment(owner) + "/" + urlSegment(repo));
            FetchedResponse resp = fetcher.get(
                    uri, githubHeaders("application/vnd.github+json"), SkillBundleParser.MAX_FILE_BYTES, deadline);
            if (resp.statusCode() == 200) {
                String branch = json.readTree(resp.body()).path("default_branch").asText("");
                if (!branch.isEmpty()) {
                    return branch;
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // Fall back to "main".
        }
        return "main";
    }

    private GitHubTreeResult fetchGitHubTree(String owner, String repo, String ref, Instant deadline)
            throws IOException {
        URI uri = URI.create(GITHUB_API_BASE + "/repos/" + urlSegment(owner) + "/" + urlSegment(repo)
                + "/git/trees/" + escapeRefPath(ref) + "?recursive=1");
        FetchedResponse resp = fetcher.get(
                uri, githubHeaders("application/vnd.github+json"), 8 << 20, deadline);
        if (resp.statusCode() != 200) {
            throw new IOException("GitHub tree API returned HTTP " + resp.statusCode());
        }
        JsonNode root = json.readTree(resp.body());
        boolean truncated = root.path("truncated").asBoolean(false);
        List<GitHubTreeEntry> entries = new ArrayList<>();
        JsonNode treeNode = root.path("tree");
        if (treeNode.isArray()) {
            for (JsonNode item : treeNode) {
                entries.add(new GitHubTreeEntry(
                        item.path("path").asText(""),
                        item.path("type").asText(""),
                        item.path("size").asLong(0L)));
            }
        }
        return new GitHubTreeResult(entries, truncated);
    }

    private ResolvedSkillDir resolveSkillDirFromTree(
            String owner,
            String repo,
            String rawPrefix,
            String skillName,
            GitHubTreeResult tree,
            Instant deadline) throws IOException {
        List<String> exactDirs = new ArrayList<>();
        List<String> allSkillDirs = new ArrayList<>();
        boolean hasRootSkillMd = false;

        for (GitHubTreeEntry entry : tree.entries()) {
            if (!"blob".equals(entry.type())) {
                continue;
            }
            String p = entry.path();
            if (SkillBundleParser.CONTENT_FILENAME.equals(p)) {
                hasRootSkillMd = true;
                allSkillDirs.add("");
            } else if (p.endsWith("/" + SkillBundleParser.CONTENT_FILENAME)) {
                String dir = p.substring(0, p.length() - SkillBundleParser.CONTENT_FILENAME.length() - 1);
                allSkillDirs.add(dir);
                if (skillName.equalsIgnoreCase(lastPathSegment(dir))) {
                    exactDirs.add(dir);
                }
            }
        }

        // Prefer conventional paths first when multiple exact leaf matches exist.
        List<String> preferred = List.of(
                "skills/" + skillName,
                skillName,
                ".claude/skills/" + skillName,
                ".agents/skills/" + skillName);
        for (String pref : preferred) {
            if (exactDirs.contains(pref)) {
                byte[] body = fetchRawFile(URI.create(buildRawGitHubUrl(rawPrefix, pref + "/SKILL.md")), deadline);
                return new ResolvedSkillDir(pref, decodeUtf8(body));
            }
        }
        if (exactDirs.size() == 1) {
            String dir = exactDirs.getFirst();
            byte[] body = fetchRawFile(URI.create(buildRawGitHubUrl(rawPrefix, dir + "/SKILL.md")), deadline);
            return new ResolvedSkillDir(dir, decodeUtf8(body));
        }
        if (hasRootSkillMd && (allSkillDirs.size() == 1 || repo.equalsIgnoreCase(skillName))) {
            byte[] body = fetchRawFile(URI.create(buildRawGitHubUrl(rawPrefix, "SKILL.md")), deadline);
            String text = decodeUtf8(body);
            Frontmatter fm = SkillBundleParser.parseFrontmatter(text);
            if (fm.name().isEmpty() || fm.name().equalsIgnoreCase(skillName) || repo.equalsIgnoreCase(skillName)) {
                return new ResolvedSkillDir("", text);
            }
        }
        // Check frontmatter name across remaining SKILL.md candidates in the repository.
        for (String dir : allSkillDirs) {
            String mdPath = dir.isEmpty() ? "SKILL.md" : dir + "/SKILL.md";
            byte[] body = fetchRawFile(URI.create(buildRawGitHubUrl(rawPrefix, mdPath)), deadline);
            String text = decodeUtf8(body);
            Frontmatter fm = SkillBundleParser.parseFrontmatter(text);
            if (skillName.equalsIgnoreCase(fm.name())) {
                return new ResolvedSkillDir(dir, text);
            }
        }
        throw new ImportInputException(
                "SKILL.md not found in repository " + owner + "/" + repo + " for skill " + skillName);
    }

    private void addSupportingFilesFromTree(
            BundleBuilder builder,
            List<GitHubTreeEntry> tree,
            String rawPrefix,
            String skillDir,
            Instant deadline) throws IOException {
        String prefix = skillDir.isEmpty() ? "" : skillDir + "/";
        List<GitHubTreeEntry> eligible = new ArrayList<>();
        long precheckTotal = 0L;

        for (GitHubTreeEntry entry : tree) {
            if (!"blob".equals(entry.type())) {
                continue;
            }
            if (!prefix.isEmpty() && !entry.path().startsWith(prefix)) {
                continue;
            }
            String rel = entry.path().substring(prefix.length());
            if (rel.isEmpty()
                    || SkillBundleParser.CONTENT_FILENAME.equalsIgnoreCase(lastPathSegment(rel))
                    || SkillBundleParser.isIgnoredArchiveEntry(rel)
                    || SkillBundleParser.isLikelyBinaryFilePath(rel)
                    || !SkillBundleParser.isSafeFilePath(rel)) {
                continue;
            }
            if (entry.size() > SkillBundleParser.MAX_FILE_BYTES) {
                throw new ImportCapExceededException(
                        "file \"" + rel + "\" exceeds " + SkillBundleParser.MAX_FILE_BYTES + " byte limit");
            }
            eligible.add(new GitHubTreeEntry(rel, "blob", entry.size()));
            precheckTotal += entry.size();
            if (eligible.size() > SkillBundleParser.MAX_FILE_COUNT) {
                throw new ImportCapExceededException(
                        "import bundle exceeds " + SkillBundleParser.MAX_FILE_COUNT + " file limit");
            }
            if (precheckTotal > SkillBundleParser.MAX_BUNDLE_BYTES) {
                throw new ImportCapExceededException(
                        "import bundle exceeds " + SkillBundleParser.MAX_BUNDLE_BYTES + " byte limit");
            }
        }

        for (GitHubTreeEntry item : eligible) {
            String fullRepoPath = prefix + item.path();
            byte[] bytes = fetchRawFile(URI.create(buildRawGitHubUrl(rawPrefix, fullRepoPath)), deadline);
            builder.addFile(item.path(), decodeUtf8(bytes));
        }
    }

    private void addSupportingFilesViaCrawl(
            BundleBuilder builder,
            String owner,
            String repo,
            String ref,
            String skillDir,
            Instant deadline) throws IOException {
        crawlGitHubDirectory(builder, owner, repo, ref, skillDir, skillDir.isEmpty() ? "" : skillDir + "/", deadline);
    }

    private void crawlGitHubDirectory(
            BundleBuilder builder,
            String owner,
            String repo,
            String ref,
            String dirPath,
            String rootPrefix,
            Instant deadline) throws IOException {
        String encodedDir = dirPath.isEmpty() ? "" : "/" + escapeRefPath(dirPath);
        URI apiUri = URI.create(GITHUB_API_BASE + "/repos/" + urlSegment(owner) + "/" + urlSegment(repo)
                + "/contents" + encodedDir + "?ref=" + queryParam(ref));
        FetchedResponse resp;
        try {
            resp = fetcher.get(
                    apiUri, githubHeaders("application/vnd.github+json"), SkillBundleParser.MAX_FILE_BYTES, deadline);
        } catch (IOException e) {
            throw new ImportSourceUnavailableException("listing " + apiUri + ": " + e.getMessage());
        }
        if (resp.statusCode() != 200) {
            throw new ImportSourceUnavailableException("listing " + apiUri + ": HTTP " + resp.statusCode());
        }
        JsonNode entries = json.readTree(resp.body());
        if (!entries.isArray()) {
            throw new ImportSourceUnavailableException("directory " + apiUri + " is not a file list");
        }
        for (JsonNode entry : entries) {
            String type = entry.path("type").asText("");
            String entryPath = entry.path("path").asText("");
            if ("dir".equals(type)) {
                String relDir = entryPath.startsWith(rootPrefix) ? entryPath.substring(rootPrefix.length()) : entryPath;
                if (!SkillBundleParser.isIgnoredArchiveEntry(relDir)) {
                    crawlGitHubDirectory(builder, owner, repo, ref, entryPath, rootPrefix, deadline);
                }
            } else if ("file".equals(type)) {
                String rel = entryPath.startsWith(rootPrefix) ? entryPath.substring(rootPrefix.length()) : entryPath;
                if (rel.isEmpty()
                        || SkillBundleParser.CONTENT_FILENAME.equalsIgnoreCase(lastPathSegment(rel))
                        || SkillBundleParser.isIgnoredArchiveEntry(rel)
                        || SkillBundleParser.isLikelyBinaryFilePath(rel)
                        || !SkillBundleParser.isSafeFilePath(rel)) {
                    continue;
                }
                long size = entry.path("size").asLong(0L);
                if (size > SkillBundleParser.MAX_FILE_BYTES) {
                    throw new ImportCapExceededException(
                            "file \"" + rel + "\" exceeds " + SkillBundleParser.MAX_FILE_BYTES + " byte limit");
                }
                String downloadUrl = entry.path("download_url").asText("");
                if (downloadUrl.isEmpty()) {
                    continue;
                }
                byte[] bytes = fetchRawFile(URI.create(downloadUrl), deadline);
                builder.addFile(rel, decodeUtf8(bytes));
            }
        }
    }

    private byte[] fetchRawFile(URI uri, Instant deadline) throws IOException {
        Map<String, String> headers = "raw.githubusercontent.com".equalsIgnoreCase(uri.getHost())
                ? githubHeaders(null)
                : Map.of();
        FetchedResponse resp = fetcher.get(uri, headers, SkillBundleParser.MAX_FILE_BYTES, deadline);
        if (resp.statusCode() != 200) {
            throw new RawHttpStatusException(resp.statusCode());
        }
        return resp.body();
    }

    private Map<String, String> githubHeaders(String accept) {
        Map<String, String> headers = new LinkedHashMap<>();
        if (accept != null && !accept.isEmpty()) {
            headers.put("Accept", accept);
        }
        if (!githubToken.isEmpty()) {
            headers.put("Authorization", "Bearer " + githubToken);
        }
        return headers;
    }

    private static String buildRawGitHubUrl(String rawPrefix, String repoRelativePath) {
        return rawPrefix + "/" + escapeRefPath(repoRelativePath);
    }

    private static String escapeRefPath(String path) {
        String[] parts = path.split("/");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                sb.append('/');
            }
            sb.append(urlSegment(parts[i]));
        }
        return sb.toString();
    }

    private static String urlSegment(String raw) {
        return URLEncoder.encode(raw, UTF_8).replace("+", "%20");
    }

    private static String queryParam(String raw) {
        return URLEncoder.encode(raw, UTF_8);
    }

    private static String trimSlashes(String path) {
        if (path == null) {
            return "";
        }
        int start = 0;
        int end = path.length();
        while (start < end && path.charAt(start) == '/') {
            start++;
        }
        while (end > start && path.charAt(end - 1) == '/') {
            end--;
        }
        return path.substring(start, end);
    }

    private static String lastPathSegment(String path) {
        int slash = path.lastIndexOf('/');
        return slash < 0 ? path : path.substring(slash + 1);
    }

    private static String decodeUtf8(byte[] bytes) {
        return SkillBundleParser.sanitizeText(new String(bytes, UTF_8));
    }

    private static String decodeUtf8Strict(byte[] bytes) {
        for (byte b : bytes) {
            if (b == 0) {
                throw new ImportInputException("binary content cannot be imported as SKILL.md");
            }
        }
        try {
            return UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new ImportInputException("invalid UTF-8 content in SKILL.md");
        }
    }

    private static StoredSkillRow mapStoredSkill(ResultSet rs, int row) throws SQLException {
        return new StoredSkillRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getString("name"),
                rs.getString("description"),
                rs.getString("content"),
                rs.getString("config"),
                rs.getLong("revision"),
                rs.getObject("created_by", UUID.class),
                rs.getObject("plugin_installation_id") != null,
                rs.getTimestamp("created_at"),
                rs.getTimestamp("updated_at"));
    }

    private static SkillFileDto mapSkillFile(ResultSet rs, int row) throws SQLException {
        return new SkillFileDto(
                rs.getObject("id", UUID.class),
                rs.getObject("skill_id", UUID.class),
                rs.getString("path"),
                rs.getString("content"),
                ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")));
    }
}
