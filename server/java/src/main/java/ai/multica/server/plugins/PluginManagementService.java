package ai.multica.server.plugins;

import ai.multica.server.plugins.PluginContract.Bundle;
import ai.multica.server.plugins.PluginContract.BundleFile;
import ai.multica.server.plugins.PluginContract.Capabilities;
import ai.multica.server.plugins.PluginContract.ConfigField;
import ai.multica.server.plugins.PluginContract.Hook;
import ai.multica.server.plugins.PluginContract.Manifest;
import ai.multica.server.plugins.PluginContract.PluginConfigFieldDto;
import ai.multica.server.plugins.PluginContract.Resource;
import ai.multica.server.plugins.PluginContract.Surface;
import ai.multica.server.plugins.PluginCrypto.SecretBox;
import ai.multica.server.plugins.PluginOutboundClient.RemoteMcpTool;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

/**
 * Owns plugin package publishing, preview/install/upgrade/uninstall lifecycle,
 * encrypted secret configuration, hook schedule reconciliation, standing token
 * rotation/revocation, MCP hook tool discovery/approval, and hosted surface launch/serving.
 */
@Service
public class PluginManagementService {
    private static final DateTimeFormatter RFC3339_UTC =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);
    private static final Pattern SKILL_FRONTMATTER =
            Pattern.compile("(?s)\\A---\\r?\\n(.*?\\r?\\n)---");
    private static final Duration SURFACE_LAUNCH_TTL = Duration.ofMinutes(2);
    private static final int SURFACE_PROTOCOL_VERSION = 2;
    private static final String SURFACE_CONNECT_MESSAGE = "multica:plugin-bridge-connect";
    private static final String SURFACE_PORT_GLOBAL = "__multicaPluginBridgePortV2";
    private static final int MAX_PLUGIN_SECRET_BYTES = 8192;

    private static final SqlcQueries SQL = SqlcQueries.load("plugin.sql");
    private static final String LOCK_PACKAGE_KEY = SQL.statement("LockPluginPackageKey", "lock_key");
    private static final String CREATE_PACKAGE =
            SQL.statement("CreatePluginPackage", "workspace_id", "plugin_key", "name", "created_by");
    private static final String UPDATE_PACKAGE_NAME =
            SQL.statement("UpdatePluginPackageName", "id", "name");
    private static final String GET_PACKAGE_BY_KEY =
            SQL.statement("GetWorkspacePluginPackageByKey", "workspace_id", "plugin_key");
    private static final String GET_PACKAGE =
            SQL.statement("GetWorkspacePluginPackage", "workspace_id", "id");
    private static final String LIST_PACKAGES =
            SQL.statement("ListWorkspacePluginPackages", "workspace_id");
    private static final String DELETE_PACKAGE = SQL.statement("DeletePluginPackage", "id");
    private static final String CREATE_VERSION = SQL.statement(
            "CreatePluginPackageVersion",
            "package_id",
            "workspace_id",
            "version",
            "manifest",
            "digest",
            "size_bytes",
            "published_by");
    private static final String LIST_VERSIONS = SQL.statement("ListPluginPackageVersions", "package_id");
    private static final String GET_VERSION =
            SQL.statement("GetWorkspacePluginPackageVersion", "workspace_id", "id");
    private static final String DELETE_VERSIONS_BY_PACKAGE =
            SQL.statement("DeletePluginPackageVersionsByPackage", "package_id");
    private static final String COUNT_INSTALLATIONS_OF_PACKAGE =
            SQL.statement("CountInstallationsOfPackageVersions", "package_id");
    private static final String CREATE_FILE =
            SQL.statement("CreatePluginPackageFile", "version_id", "path", "content", "size_bytes", "sha256");
    private static final String GET_FILE =
            SQL.statement("GetPluginPackageFile", "version_id", "path");
    private static final String DELETE_FILES_BY_PACKAGE =
            SQL.statement("DeletePluginPackageFilesByPackage", "package_id");

    private static final String CREATE_INSTALLATION = SQL.statement(
            "CreatePluginInstallation",
            "workspace_id",
            "plugin_key",
            "package_version_id",
            "version",
            "manifest",
            "granted_scopes",
            "installed_by");
    private static final String UPDATE_INSTALLATION_MANIFEST = SQL.statement(
            "UpdatePluginInstallationManifest",
            "id",
            "package_version_id",
            "version",
            "manifest",
            "granted_scopes",
            "config");
    private static final String UPDATE_INSTALLATION_CONFIG =
            SQL.statement("UpdatePluginInstallationConfig", "id", "config");
    private static final String SET_INSTALLATION_ENABLED =
            SQL.statement("SetPluginInstallationEnabled", "id", "enabled");
    private static final String GET_WORKSPACE_INSTALLATION =
            SQL.statement("GetWorkspacePluginInstallation", "workspace_id", "id");
    private static final String GET_WORKSPACE_INSTALLATION_BY_KEY =
            SQL.statement("GetWorkspacePluginInstallationByKey", "workspace_id", "plugin_key");
    private static final String LIST_WORKSPACE_INSTALLATIONS =
            SQL.statement("ListWorkspacePluginInstallations", "workspace_id");
    private static final String DELETE_INSTALLATION =
            SQL.statement("DeletePluginInstallation", "id");

    private static final String CREATE_HOOK_SCHEDULE = SQL.statement(
            "CreatePluginHookSchedule",
            "installation_id",
            "workspace_id",
            "hook_key",
            "cron_expression",
            "timezone",
            "enabled");
    private static final String LIST_HOOK_SCHEDULES =
            SQL.statement("ListPluginHookSchedulesByInstallation", "installation_id");
    private static final String UPDATE_HOOK_SCHEDULE_DEF = SQL.statement(
            "UpdatePluginHookScheduleDefinition", "id", "cron_expression", "timezone", "enabled");
    private static final String DISABLE_HOOK_SCHEDULES =
            SQL.statement("DisablePluginHookSchedules", "installation_id");
    private static final String REACTIVATE_HOOK_SCHEDULE =
            SQL.statement("ReactivatePluginHookSchedule", "id");
    private static final String DELETE_HOOK_SCHEDULE =
            SQL.statement("DeletePluginHookSchedule", "id");
    private static final String DELETE_HOOK_SCHEDULES_BY_INSTALLATION =
            SQL.statement("DeletePluginHookSchedulesByInstallation", "installation_id");

    private static final String DELETE_STORAGE_BY_INSTALLATION =
            SQL.statement("DeletePluginStorageByInstallation", "installation_id");
    private static final String UPSERT_SECRET =
            SQL.statement("UpsertPluginSecret", "installation_id", "key", "ciphertext");
    private static final String LIST_SECRET_KEYS =
            SQL.statement("ListPluginSecretKeys", "installation_id");
    private static final String GET_SECRET =
            SQL.statement("GetPluginSecret", "installation_id", "key");
    private static final String DELETE_SECRET =
            SQL.statement("DeletePluginSecret", "installation_id", "key");
    private static final String DELETE_SECRETS_BY_INSTALLATION =
            SQL.statement("DeletePluginSecretsByInstallation", "installation_id");

    private static final String SET_INSTALLATION_TOKEN =
            SQL.statement("SetPluginInstallationToken", "id", "token_hash");
    private static final String LIST_INVOCATIONS =
            SQL.statement("ListPluginInvocations", "installation_id", "limit");
    private static final String DELETE_INVOCATIONS_BY_INSTALLATION =
            SQL.statement("DeletePluginInvocationsByInstallation", "installation_id");

    private static final String UPSERT_PLUGIN_SKILL = SQL.statement(
            "UpsertPluginSkill",
            "workspace_id",
            "name",
            "description",
            "content",
            "plugin_installation_id");
    private static final String DELETE_SKILLS_BY_INSTALLATION =
            SQL.statement("DeletePluginSkillsByInstallation", "installation_id");
    private static final String DELETE_SKILLS_NOT_IN =
            SQL.statement("DeletePluginSkillsNotIn", "plugin_installation_id");
    private static final String SET_MCP_APPROVALS =
            SQL.statement("SetPluginMCPApprovals", "id", "mcp_approvals");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final Environment env;
    private final PluginOutboundClient outbound;
    private final Capabilities hostCapabilities = PluginContract.hostCapabilities();

    public PluginManagementService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            Environment env,
            PluginOutboundClient outbound) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.env = env;
        this.outbound = outbound;
    }

    // =========================================================================
    // Database Row Models & Response DTOs
    // =========================================================================

    public record PluginPackageRow(
            UUID id,
            UUID workspaceId,
            String pluginKey,
            String name,
            UUID createdBy,
            Timestamp createdAt,
            Timestamp updatedAt) {}

    public record PluginPackageVersionRow(
            UUID id,
            UUID packageId,
            UUID workspaceId,
            String version,
            String manifestJson,
            String digest,
            long sizeBytes,
            UUID publishedBy,
            Timestamp createdAt) {}

    public record PluginPackageFileRow(
            UUID id,
            UUID versionId,
            String path,
            byte[] content,
            long sizeBytes,
            String sha256) {}

    public record PluginInstallationRow(
            UUID id,
            UUID workspaceId,
            String pluginKey,
            UUID packageVersionId,
            String version,
            String manifestJson,
            String grantedScopesJson,
            String configJson,
            boolean enabled,
            UUID installedBy,
            String tokenHash,
            String mcpApprovalsJson,
            Timestamp createdAt,
            Timestamp updatedAt) {}

    public record PluginHookScheduleRow(
            UUID id,
            UUID installationId,
            UUID workspaceId,
            String hookKey,
            String cronExpression,
            String timezone,
            UUID generation,
            Timestamp activatedAt,
            Timestamp nextRunAt,
            boolean enabled) {}

    @JsonPropertyOrder({"id", "version", "digest", "size_bytes", "published_at", "installed"})
    public record PluginPackageVersionSummary(
            @JsonProperty("id") String id,
            @JsonProperty("version") String version,
            @JsonProperty("digest") String digest,
            @JsonProperty("size_bytes") long sizeBytes,
            @JsonProperty("published_at") String publishedAt,
            @JsonProperty("installed") boolean installed) {}

    @JsonPropertyOrder({"id", "plugin_key", "name", "versions", "created_at"})
    public record PluginPackageSummary(
            @JsonProperty("id") String id,
            @JsonProperty("plugin_key") String pluginKey,
            @JsonProperty("name") String name,
            @JsonProperty("versions") List<PluginPackageVersionSummary> versions,
            @JsonProperty("created_at") String createdAt) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({
        "manifest", "scopes", "config_schema", "version_id", "version", "digest",
        "installed", "installed_version", "added_scopes"
    })
    public record PluginPreviewResponse(
            @JsonProperty("manifest") Manifest manifest,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("scopes") List<String> scopes,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("config_schema")
                    List<PluginConfigFieldDto> configSchema,
            @JsonProperty("version_id") String versionId,
            @JsonProperty("version") String version,
            @JsonProperty("digest") String digest,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("installed") boolean installed,
            @JsonProperty("installed_version") String installedVersion,
            @JsonProperty("added_scopes") List<String> addedScopes) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"cron", "timezone", "next_run_at"})
    public record PluginHookScheduleResponse(
            @JsonProperty("cron") String cron,
            @JsonProperty("timezone") String timezone,
            @JsonProperty("next_run_at") String nextRunAt) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"key", "name", "description", "triggers", "events", "transport", "schedule"})
    public record PluginHookResponse(
            @JsonProperty("key") String key,
            @JsonProperty("name") String name,
            @JsonProperty("description") String description,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("triggers") List<String> triggers,
            @JsonProperty("events") List<String> events,
            @JsonProperty("transport") String transport,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("schedule") PluginHookScheduleResponse schedule) {}

    @JsonPropertyOrder({
        "id", "plugin_key", "name", "description", "version", "package_version_id",
        "enabled", "granted_scopes", "config_schema", "config", "configured_secrets",
        "surfaces", "hooks", "resources", "created_at", "updated_at"
    })
    public record PluginInstallationResponse(
            @JsonProperty("id") String id,
            @JsonProperty("plugin_key") String pluginKey,
            @JsonProperty("name") String name,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("description") String description,
            @JsonProperty("version") String version,
            @JsonProperty("package_version_id") String packageVersionId,
            @JsonProperty("enabled") boolean enabled,
            @JsonProperty("granted_scopes") List<String> grantedScopes,
            @JsonProperty("config_schema") List<PluginConfigFieldDto> configSchema,
            @JsonProperty("config") Map<String, Object> config,
            @JsonProperty("configured_secrets") List<String> configuredSecrets,
            @JsonProperty("surfaces") List<Surface> surfaces,
            @JsonProperty("hooks") List<PluginHookResponse> hooks,
            @JsonProperty("resources") List<Resource> resources,
            @JsonProperty("created_at") String createdAt,
            @JsonProperty("updated_at") String updatedAt) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"token", "signing_secret"})
    public record PluginTokenResponse(
            @JsonProperty("token") String token,
            @JsonProperty("signing_secret") String signingSecret) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonPropertyOrder({
        "id", "hook_key", "trigger", "status", "event_type",
        "attempt", "latency_ms", "error", "delivery_id", "planned_at", "created_at"
    })
    public record PluginInvocationResponse(
            @JsonProperty("id") String id,
            @JsonProperty("hook_key") String hookKey,
            @JsonProperty("trigger") String trigger,
            @JsonProperty("status") String status,
            @JsonProperty("event_type") String eventType,
            @JsonProperty("attempt") int attempt,
            @JsonProperty("latency_ms") int latencyMs,
            @JsonProperty("error") String error,
            @JsonProperty("delivery_id") String deliveryId,
            @JsonProperty("planned_at") String plannedAt,
            @JsonProperty("created_at") String createdAt) {}

    @JsonPropertyOrder({"name", "description", "schema_digest", "approved", "drifted"})
    public record PluginMcpToolResponse(
            @JsonProperty("name") String name,
            @JsonProperty("description") String description,
            @JsonProperty("schema_digest") String schemaDigest,
            @JsonProperty("approved") boolean approved,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) @JsonProperty("drifted") boolean drifted) {}

    @JsonPropertyOrder({"tools", "approved_at", "approved_by"})
    public record PluginMcpApproval(
            @JsonProperty("tools") List<RemoteMcpTool> tools,
            @JsonProperty("approved_at") String approvedAt,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("approved_by") String approvedBy) {}

    public record PluginSurfaceScript(String code, String version, String digest) {}

    @JsonPropertyOrder({"url", "bridge_token", "version", "digest"})
    public record PluginSurfaceLaunchResponse(
            @JsonProperty("url") String url,
            @JsonProperty("bridge_token") String bridgeToken,
            @JsonProperty("version") String version,
            @JsonProperty("digest") String digest) {}

    @JsonPropertyOrder({
        "workspace_id", "installation_id", "version_id",
        "surface_key", "digest", "challenge", "expires_at"
    })
    record SurfaceLaunchClaims(
            @JsonProperty("workspace_id") String workspaceId,
            @JsonProperty("installation_id") String installationId,
            @JsonProperty("version_id") String versionId,
            @JsonProperty("surface_key") String surfaceKey,
            @JsonProperty("digest") String digest,
            @JsonProperty("challenge") String challenge,
            @JsonProperty("expires_at") long expiresAt) {}

    // =========================================================================
    // Installation Lookup & Payload Serialization
    // =========================================================================

    public List<PluginInstallationResponse> listInstallations(UUID workspaceId) {
        List<PluginInstallationRow> rows = jdbc.sql(LIST_WORKSPACE_INSTALLATIONS)
                .param("workspace_id", workspaceId)
                .query(PluginManagementService::readInstallationRow)
                .list();
        List<PluginInstallationResponse> out = new ArrayList<>(rows.size());
        for (PluginInstallationRow row : rows) {
            out.add(toInstallationPayload(row));
        }
        return out;
    }

    public PluginInstallationRow installationForWorkspace(UUID workspaceId, String installationIdStr) {
        UUID parsed = ReadContext.parseId(installationIdStr == null ? "" : installationIdStr.strip());
        if (parsed == null) {
            throw PluginException.notFound("plugin installation not found");
        }
        PluginInstallationRow row = jdbc.sql(GET_WORKSPACE_INSTALLATION)
                .param("workspace_id", workspaceId)
                .param("id", parsed)
                .query(PluginManagementService::readInstallationRow)
                .optional()
                .orElse(null);
        if (row == null) {
            throw PluginException.notFound("plugin installation not found");
        }
        return row;
    }

    public PluginPackageVersionRow versionForWorkspace(UUID workspaceId, String versionIdStr) {
        UUID parsed = ReadContext.parseId(versionIdStr == null ? "" : versionIdStr.strip());
        if (parsed == null) {
            throw PluginException.notFound("published plugin version not found");
        }
        PluginPackageVersionRow row = jdbc.sql(GET_VERSION)
                .param("workspace_id", workspaceId)
                .param("id", parsed)
                .query(PluginManagementService::readVersionRow)
                .optional()
                .orElse(null);
        if (row == null) {
            throw PluginException.notFound("published plugin version not found");
        }
        return row;
    }

    public PluginInstallationResponse toInstallationPayload(PluginInstallationRow row) {
        Manifest manifest = PluginContract.parseStoredManifest(row.manifestJson());
        List<String> secrets = configuredSecretKeys(row.id());
        Map<String, Object> config = decodeConfigMap(row.configJson());
        List<String> granted = decodeScopesList(row.grantedScopesJson());

        List<PluginHookScheduleRow> scheduleRows = jdbc.sql(LIST_HOOK_SCHEDULES)
                .param("installation_id", row.id())
                .query(PluginManagementService::readScheduleRow)
                .list();
        Map<String, PluginHookScheduleRow> schedulesByHook = new LinkedHashMap<>();
        for (PluginHookScheduleRow s : scheduleRows) {
            schedulesByHook.put(s.hookKey(), s);
        }

        List<Hook> manifestHooks = manifest.contributes().hooks() == null
                ? List.of()
                : manifest.contributes().hooks();
        List<PluginHookResponse> hooks = new ArrayList<>(manifestHooks.size());
        for (Hook hook : manifestHooks) {
            PluginHookScheduleResponse scheduleDto = null;
            PluginHookScheduleRow sRow = schedulesByHook.get(hook.key());
            if (sRow != null) {
                scheduleDto = new PluginHookScheduleResponse(
                        sRow.cronExpression(),
                        sRow.timezone(),
                        sRow.nextRunAt() == null ? null : formatRfc3339Utc(sRow.nextRunAt()));
            }
            hooks.add(new PluginHookResponse(
                    hook.key(),
                    hook.name(),
                    hook.description(),
                    hook.triggers(),
                    hook.events(),
                    hook.transport().type(),
                    scheduleDto));
        }

        List<Surface> surfaces = manifest.contributes().surfaces() == null
                ? List.of()
                : manifest.contributes().surfaces();
        List<Resource> resources = manifest.contributes().resources() == null
                ? List.of()
                : manifest.contributes().resources();

        return new PluginInstallationResponse(
                row.id().toString(),
                row.pluginKey(),
                manifest.name(),
                manifest.description(),
                row.version(),
                row.packageVersionId().toString(),
                row.enabled(),
                granted,
                manifest.configSchemaDtos(),
                config,
                secrets,
                surfaces,
                hooks,
                resources,
                formatRfc3339Utc(row.createdAt()),
                formatRfc3339Utc(row.updatedAt()));
    }

    public List<String> configuredSecretKeys(UUID installationId) {
        return jdbc.sql(LIST_SECRET_KEYS)
                .param("installation_id", installationId)
                .query((rs, i) -> rs.getString("key"))
                .list();
    }

    // =========================================================================
    // Package Publishing, Listing & Deletion
    // =========================================================================

    public List<PluginPackageSummary> listPackages(UUID workspaceId) {
        List<PluginPackageRow> pkgs = jdbc.sql(LIST_PACKAGES)
                .param("workspace_id", workspaceId)
                .query(PluginManagementService::readPackageRow)
                .list();
        List<PluginPackageSummary> out = new ArrayList<>(pkgs.size());
        for (PluginPackageRow pkg : pkgs) {
            out.add(packageSummary(workspaceId, pkg));
        }
        return out;
    }

    public PluginPackageSummary publishBundle(UUID workspaceId, UUID userId, byte[] archive) {
        Bundle bundle;
        try {
            bundle = PluginContract.parseBundle(archive);
        } catch (IllegalArgumentException e) {
            throw PluginException.invalid("plugin package is invalid: " + e.getMessage());
        }
        return publish(workspaceId, userId, bundle, false);
    }

    public PluginPackageSummary publishLocalBundle(UUID workspaceId, UUID userId, String dirName) {
        String localDir = prop("MULTICA_PLUGIN_DIR");
        if (localDir == null || localDir.isBlank()) {
            throw PluginException.invalid("local plugin sources require MULTICA_PLUGIN_DIR");
        }
        if (dirName == null
                || dirName.isEmpty()
                || dirName.indexOf('/') >= 0
                || dirName.indexOf('\\') >= 0
                || dirName.startsWith(".")) {
            throw PluginException.invalid(
                    "local plugin source must be a single directory name under MULTICA_PLUGIN_DIR");
        }
        Path root = Path.of(localDir.strip(), dirName).normalize();
        Bundle bundle;
        try {
            bundle = PluginContract.parseBundleFromDir(entry -> readLocalFile(root, entry));
        } catch (PluginException e) {
            throw PluginException.invalid("local plugin package is invalid: " + e.userMessage());
        } catch (IllegalArgumentException e) {
            throw PluginException.invalid("local plugin package is invalid: " + e.getMessage());
        }
        return publish(workspaceId, userId, bundle, true);
    }

    private byte[] readLocalFile(Path root, String entry) {
        Path candidate = root.resolve(entry).normalize();
        if (!candidate.equals(root) && !candidate.startsWith(root)) {
            throw PluginException.invalid("plugin resource \"" + entry + "\" escapes its directory");
        }
        try {
            return Files.readAllBytes(candidate);
        } catch (NoSuchFileException e) {
            return null;
        } catch (IOException e) {
            throw PluginException.invalid("read plugin resource: " + e.getMessage());
        }
    }

    private PluginPackageSummary publish(UUID workspaceId, UUID userId, Bundle bundle, boolean devLoop) {
        PluginContract.checkCapabilities(bundle.manifest(), hostCapabilities);
        PluginPackageRow pkg = transactions.execute(tx -> {
            lockPluginPackageKey(workspaceId, bundle.manifest().key());
            PluginPackageRow upserted = upsertPackageInTx(workspaceId, userId, bundle.manifest());
            List<PluginPackageVersionRow> existing = jdbc.sql(LIST_VERSIONS)
                    .param("package_id", upserted.id())
                    .query(PluginManagementService::readVersionRow)
                    .list();
            String resolvedVersion = resolvePublishVersion(bundle.manifest().version(), existing, devLoop);
            String manifestJson = new String(bundle.canonicalBytes(), StandardCharsets.UTF_8);

            PluginPackageVersionRow createdVersion;
            try {
                createdVersion = jdbc.sql(CREATE_VERSION)
                        .param("package_id", upserted.id())
                        .param("workspace_id", workspaceId)
                        .param("version", resolvedVersion)
                        .param("manifest", manifestJson, Types.OTHER)
                        .param("digest", PluginContract.bundleDigest(bundle))
                        .param("size_bytes", bundle.totalSize())
                        .param("published_by", userId, Types.OTHER)
                        .query(PluginManagementService::readVersionRow)
                        .single();
            } catch (DuplicateKeyException e) {
                throw PluginException.conflict("version " + resolvedVersion
                        + " of this plugin is already published; published versions are immutable, "
                        + "so publish a new version instead");
            }

            for (BundleFile file : bundle.files()) {
                jdbc.sql(CREATE_FILE)
                        .param("version_id", createdVersion.id())
                        .param("path", file.path())
                        .param("content", file.content())
                        .param("size_bytes", (long) file.content().length)
                        .param("sha256", PluginCrypto.sha256Hex(file.content()))
                        .update();
            }
            return upserted;
        });
        return packageSummary(workspaceId, pkg);
    }

    private PluginPackageRow upsertPackageInTx(UUID workspaceId, UUID userId, Manifest manifest) {
        PluginPackageRow existing = jdbc.sql(GET_PACKAGE_BY_KEY)
                .param("workspace_id", workspaceId)
                .param("plugin_key", manifest.key())
                .query(PluginManagementService::readPackageRow)
                .optional()
                .orElse(null);
        if (existing != null) {
            if (existing.name().equals(manifest.name())) {
                return existing;
            }
            return jdbc.sql(UPDATE_PACKAGE_NAME)
                    .param("id", existing.id())
                    .param("name", manifest.name())
                    .query(PluginManagementService::readPackageRow)
                    .single();
        }
        try {
            return jdbc.sql(CREATE_PACKAGE)
                    .param("workspace_id", workspaceId)
                    .param("plugin_key", manifest.key())
                    .param("name", manifest.name())
                    .param("created_by", userId, Types.OTHER)
                    .query(PluginManagementService::readPackageRow)
                    .single();
        } catch (DuplicateKeyException e) {
            throw PluginException.conflict("this plugin was just published by someone else; try again");
        }
    }

    private static String resolvePublishVersion(
            String baseVersion, List<PluginPackageVersionRow> existing, boolean devLoop) {
        if (!devLoop) {
            return baseVersion;
        }
        Set<String> taken = new LinkedHashSet<>();
        int highest = 0;
        String devPrefix = baseVersion + "+dev.";
        for (PluginPackageVersionRow row : existing) {
            taken.add(row.version());
            if (row.version().startsWith(devPrefix)) {
                try {
                    int n = Integer.parseInt(row.version().substring(devPrefix.length()));
                    if (n > highest) {
                        highest = n;
                    }
                } catch (NumberFormatException ignored) {
                    // Ignore non-numeric custom build tags.
                }
            }
        }
        if (!taken.contains(baseVersion)) {
            return baseVersion;
        }
        String candidate = devPrefix + (highest + 1);
        if (candidate.getBytes(StandardCharsets.UTF_8).length > PluginContract.MAX_VERSION_LENGTH) {
            throw PluginException.invalid("version \"" + baseVersion
                    + "\" leaves no room for a development suffix; shorten it below "
                    + PluginContract.MAX_VERSION_LENGTH + " bytes");
        }
        return candidate;
    }

    private PluginPackageSummary packageSummary(UUID workspaceId, PluginPackageRow pkg) {
        List<PluginPackageVersionRow> versions = jdbc.sql(LIST_VERSIONS)
                .param("package_id", pkg.id())
                .query(PluginManagementService::readVersionRow)
                .list();
        PluginInstallationRow activeInstall = jdbc.sql(GET_WORKSPACE_INSTALLATION_BY_KEY)
                .param("workspace_id", workspaceId)
                .param("plugin_key", pkg.pluginKey())
                .query(PluginManagementService::readInstallationRow)
                .optional()
                .orElse(null);
        UUID activeVersionId = activeInstall == null ? null : activeInstall.packageVersionId();

        List<PluginPackageVersionSummary> versionDtos = new ArrayList<>(versions.size());
        for (PluginPackageVersionRow v : versions) {
            versionDtos.add(new PluginPackageVersionSummary(
                    v.id().toString(),
                    v.version(),
                    v.digest(),
                    v.sizeBytes(),
                    formatRfc3339Utc(v.createdAt()),
                    v.id().equals(activeVersionId)));
        }
        return new PluginPackageSummary(
                pkg.id().toString(),
                pkg.pluginKey(),
                pkg.name(),
                versionDtos,
                formatRfc3339Utc(pkg.createdAt()));
    }

    public void deletePackage(UUID workspaceId, String packageIdStr) {
        UUID parsed = ReadContext.parseId(packageIdStr == null ? "" : packageIdStr.strip());
        if (parsed == null) {
            throw PluginException.notFound("plugin package not found");
        }
        PluginPackageRow pkg = jdbc.sql(GET_PACKAGE)
                .param("workspace_id", workspaceId)
                .param("id", parsed)
                .query(PluginManagementService::readPackageRow)
                .optional()
                .orElse(null);
        if (pkg == null) {
            throw PluginException.notFound("plugin package not found");
        }

        transactions.executeWithoutResult(tx -> {
            lockPluginPackageKey(workspaceId, pkg.pluginKey());
            long installedCount = jdbc.sql(COUNT_INSTALLATIONS_OF_PACKAGE)
                    .param("package_id", pkg.id())
                    .query(Long.class)
                    .single();
            if (installedCount > 0) {
                throw PluginException.conflict(
                        "this plugin is still installed; uninstall it before deleting the published package");
            }
            jdbc.sql(DELETE_FILES_BY_PACKAGE).param("package_id", pkg.id()).update();
            jdbc.sql(DELETE_VERSIONS_BY_PACKAGE).param("package_id", pkg.id()).update();
            jdbc.sql(DELETE_PACKAGE).param("id", pkg.id()).update();
        });
    }

    // =========================================================================
    // Two-Step Preview, Install, Upgrade & Uninstall
    // =========================================================================

    public PluginPreviewResponse previewPlugin(UUID workspaceId, String versionIdStr) {
        PluginPackageVersionRow version = versionForWorkspace(workspaceId, versionIdStr);
        Manifest manifest = PluginContract.parseStoredManifest(version.manifestJson());
        PluginContract.checkCapabilities(manifest, hostCapabilities);

        PluginInstallationRow existing = jdbc.sql(GET_WORKSPACE_INSTALLATION_BY_KEY)
                .param("workspace_id", workspaceId)
                .param("plugin_key", manifest.key())
                .query(PluginManagementService::readInstallationRow)
                .optional()
                .orElse(null);

        boolean installed = existing != null;
        String installedVersion = installed ? existing.version() : null;
        List<String> addedScopes = null;
        if (installed) {
            Set<String> have = new LinkedHashSet<>(decodeScopesList(existing.grantedScopesJson()));
            List<String> diff = new ArrayList<>();
            for (String wanted : manifest.scopes()) {
                if (!have.contains(wanted)) {
                    diff.add(wanted);
                }
            }
            if (!diff.isEmpty()) {
                addedScopes = diff;
            }
        }
        return new PluginPreviewResponse(
                manifest,
                manifest.scopes(),
                manifest.configSchemaDtos(),
                version.id().toString(),
                version.version(),
                version.digest(),
                installed,
                installedVersion,
                addedScopes);
    }

    public PluginInstallationResponse installPlugin(
            UUID workspaceId, UUID userId, String versionIdStr, List<String> grantedScopes) {
        PluginPackageVersionRow version = versionForWorkspace(workspaceId, versionIdStr);
        Manifest manifest = PluginContract.parseStoredManifest(version.manifestJson());
        PluginContract.checkCapabilities(manifest, hostCapabilities);
        requireExactScopes(manifest.scopes(), grantedScopes);

        String scopesJson = toJsonString(manifest.scopes());
        PluginInstallationRow existing = jdbc.sql(GET_WORKSPACE_INSTALLATION_BY_KEY)
                .param("workspace_id", workspaceId)
                .param("plugin_key", manifest.key())
                .query(PluginManagementService::readInstallationRow)
                .optional()
                .orElse(null);

        PluginInstallationRow committed;
        if (existing == null) {
            committed = transactions.execute(tx -> {
                lockPluginPackageKey(workspaceId, manifest.key());
                requireVersionStillPublished(workspaceId, version.id());
                PluginInstallationRow created;
                try {
                    created = jdbc.sql(CREATE_INSTALLATION)
                            .param("workspace_id", workspaceId)
                            .param("plugin_key", manifest.key())
                            .param("package_version_id", version.id())
                            .param("version", version.version())
                            .param("manifest", version.manifestJson(), Types.OTHER)
                            .param("granted_scopes", scopesJson, Types.OTHER)
                            .param("installed_by", userId, Types.OTHER)
                            .query(PluginManagementService::readInstallationRow)
                            .single();
                } catch (DuplicateKeyException e) {
                    throw PluginException.conflict("this plugin is already installed in this workspace");
                }
                installSkillResourcesInTx(created, manifest, userId);
                reconcileHookSchedulesInTx(created, manifest);
                return created;
            });
        } else {
            String prunedConfig = pruneConfigJson(existing.configJson(), manifest);
            List<String> orphanedSecrets = findOrphanedSecretKeys(existing.id(), manifest);
            committed = transactions.execute(tx -> {
                lockPluginPackageKey(workspaceId, manifest.key());
                requireVersionStillPublished(workspaceId, version.id());
                for (String secretKey : orphanedSecrets) {
                    jdbc.sql(DELETE_SECRET)
                            .param("installation_id", existing.id())
                            .param("key", secretKey)
                            .update();
                }
                PluginInstallationRow updated = jdbc.sql(UPDATE_INSTALLATION_MANIFEST)
                        .param("id", existing.id())
                        .param("package_version_id", version.id())
                        .param("version", version.version())
                        .param("manifest", version.manifestJson(), Types.OTHER)
                        .param("granted_scopes", scopesJson, Types.OTHER)
                        .param("config", prunedConfig, Types.OTHER)
                        .query(PluginManagementService::readInstallationRow)
                        .single();
                installSkillResourcesInTx(updated, manifest, userId);
                reconcileHookSchedulesInTx(updated, manifest);
                return updated;
            });
        }
        return toInstallationPayload(committed);
    }

    private void requireVersionStillPublished(UUID workspaceId, UUID versionId) {
        PluginPackageVersionRow found = jdbc.sql(GET_VERSION)
                .param("workspace_id", workspaceId)
                .param("id", versionId)
                .query(PluginManagementService::readVersionRow)
                .optional()
                .orElse(null);
        if (found == null) {
            throw PluginException.conflict(
                    "this version was deleted while the install was being confirmed; publish or pick another version");
        }
    }

    private static void requireExactScopes(List<String> manifestScopes, List<String> grantedScopes) {
        List<String> granted = grantedScopes == null ? List.of() : grantedScopes;
        if (manifestScopes.size() != granted.size()) {
            throw PluginException.conflict("granted_scopes must match the manifest scopes exactly");
        }
        Set<String> wanted = new LinkedHashSet<>(manifestScopes);
        Set<String> seen = new LinkedHashSet<>();
        for (String scope : granted) {
            if (!wanted.contains(scope)) {
                throw PluginException.conflict(
                        "granted_scopes contains \"" + scope + "\", which the manifest does not request");
            }
            if (!seen.add(scope)) {
                throw PluginException.conflict("granted_scopes must match the manifest scopes exactly");
            }
        }
    }

    private String pruneConfigJson(String rawConfigJson, Manifest manifest) {
        Map<String, Object> current = decodeConfigMap(rawConfigJson);
        current.keySet().removeIf(k -> {
            ConfigField f = manifest.findConfigField(k);
            return f == null || PluginContract.CONFIG_SECRET.equals(f.type());
        });
        return toJsonString(current);
    }

    private List<String> findOrphanedSecretKeys(UUID installationId, Manifest manifest) {
        List<String> stored = configuredSecretKeys(installationId);
        List<String> orphaned = new ArrayList<>();
        for (String key : stored) {
            ConfigField field = manifest.findConfigField(key);
            if (field == null || !PluginContract.CONFIG_SECRET.equals(field.type())) {
                orphaned.add(key);
            }
        }
        return orphaned;
    }

    private void installSkillResourcesInTx(PluginInstallationRow installation, Manifest manifest, UUID userId) {
        List<Resource> skills = new ArrayList<>();
        if (manifest.contributes().resources() != null) {
            for (Resource r : manifest.contributes().resources()) {
                if (PluginContract.RESOURCE_SKILL.equals(r.type())) {
                    skills.add(r);
                }
            }
        }
        List<String> keepNames = skills.stream().map(Resource::key).toList();
        jdbc.sql(DELETE_SKILLS_NOT_IN)
                .param("plugin_installation_id", installation.id())
                .param("keep_names", new SqlArrayValue("text", (Object[]) keepNames.toArray(String[]::new)))
                .update();
        if (skills.isEmpty()) {
            return;
        }
        for (Resource skill : skills) {
            PluginPackageFileRow file = jdbc.sql(GET_FILE)
                    .param("version_id", installation.packageVersionId())
                    .param("path", skill.entry())
                    .query(PluginManagementService::readFileRow)
                    .optional()
                    .orElse(null);
            if (file == null) {
                throw PluginException.invalid(
                        "the published version does not contain \"" + skill.entry() + "\"");
            }
            String content = new String(file.content(), StandardCharsets.UTF_8);
            String description = parseSkillFrontmatterDescription(content);
            if (description.isBlank()) {
                description = "Provided by the " + manifest.name() + " Plugin.";
            }
            UUID upsertedId;
            try {
                upsertedId = jdbc.sql(UPSERT_PLUGIN_SKILL)
                        .param("workspace_id", installation.workspaceId())
                        .param("name", skill.key())
                        .param("description", description)
                        .param("content", content)
                        .param("created_by", userId, Types.OTHER)
                        .param("plugin_installation_id", installation.id())
                        .query((rs, i) -> rs.getObject("id", UUID.class))
                        .optional()
                        .orElse(null);
            } catch (DuplicateKeyException e) {
                throw PluginException.conflict(
                        "a skill named \"" + skill.key() + "\" already exists in this workspace");
            }
            if (upsertedId == null) {
                throw PluginException.conflict(
                        "a skill named \"" + skill.key() + "\" already exists in this workspace");
            }
        }
    }

    private static String parseSkillFrontmatterDescription(String content) {
        if (content == null || !content.startsWith("---")) {
            return "";
        }
        Matcher m = SKILL_FRONTMATTER.matcher(content);
        if (!m.find()) {
            return "";
        }
        try {
            var opts = new LoaderOptions();
            opts.setCodePointLimit(PluginContract.MAX_SKILL_BYTES);
            opts.setMaxAliasesForCollections(30);
            var yaml = new Yaml(new SafeConstructor(opts));
            Object loaded = yaml.load(m.group(1));
            if (loaded instanceof Map<?, ?> fm && fm.get("description") != null) {
                return fm.get("description").toString().strip();
            }
        } catch (RuntimeException ignored) {
            // Fall back to default description.
        }
        return "";
    }

    private void reconcileHookSchedulesInTx(PluginInstallationRow installation, Manifest manifest) {
        List<PluginHookScheduleRow> existingRows = jdbc.sql(LIST_HOOK_SCHEDULES)
                .param("installation_id", installation.id())
                .query(PluginManagementService::readScheduleRow)
                .list();
        Map<String, PluginHookScheduleRow> existing = new LinkedHashMap<>();
        for (PluginHookScheduleRow r : existingRows) {
            existing.put(r.hookKey(), r);
        }

        Instant now = Instant.now();
        List<Hook> hooks = manifest.contributes().hooks() == null
                ? List.of()
                : manifest.contributes().hooks();
        for (Hook hook : hooks) {
            if (hook.schedule() == null
                    || hook.triggers() == null
                    || !hook.triggers().contains(PluginContract.TRIGGER_SCHEDULE)) {
                continue;
            }
            Timestamp nextRunTs = null;
            if (installation.enabled()) {
                Instant nextUtc;
                try {
                    nextUtc = PluginCronSchedule.nextOccurrenceAfterUtc(
                            hook.schedule().cron(), hook.schedule().timezone(), now);
                } catch (IllegalArgumentException e) {
                    throw PluginException.invalid("schedule for hook \"" + hook.key() + "\" is invalid");
                }
                nextRunTs = nextUtc == null ? null : Timestamp.from(nextUtc);
            }

            PluginHookScheduleRow prev = existing.remove(hook.key());
            if (prev == null) {
                jdbc.sql(CREATE_HOOK_SCHEDULE)
                        .param("installation_id", installation.id())
                        .param("workspace_id", installation.workspaceId())
                        .param("hook_key", hook.key())
                        .param("cron_expression", hook.schedule().cron())
                        .param("timezone", hook.schedule().timezone())
                        .param("next_run_at", nextRunTs, Types.TIMESTAMP)
                        .param("enabled", installation.enabled())
                        .query(PluginManagementService::readScheduleRow)
                        .single();
                continue;
            }
            if (prev.cronExpression().equals(hook.schedule().cron())
                    && prev.timezone().equals(hook.schedule().timezone())) {
                continue;
            }
            jdbc.sql(UPDATE_HOOK_SCHEDULE_DEF)
                    .param("id", prev.id())
                    .param("cron_expression", hook.schedule().cron())
                    .param("timezone", hook.schedule().timezone())
                    .param("next_run_at", nextRunTs, Types.TIMESTAMP)
                    .param("enabled", installation.enabled())
                    .query(PluginManagementService::readScheduleRow)
                    .single();
        }

        for (PluginHookScheduleRow orphan : existing.values()) {
            jdbc.sql(DELETE_HOOK_SCHEDULE).param("id", orphan.id()).update();
        }
    }

    public void uninstallPlugin(PluginInstallationRow installation) {
        transactions.executeWithoutResult(tx -> {
            jdbc.sql(DELETE_HOOK_SCHEDULES_BY_INSTALLATION)
                    .param("installation_id", installation.id())
                    .update();
            jdbc.sql(DELETE_STORAGE_BY_INSTALLATION)
                    .param("installation_id", installation.id())
                    .update();
            jdbc.sql(DELETE_SECRETS_BY_INSTALLATION)
                    .param("installation_id", installation.id())
                    .update();
            jdbc.sql(DELETE_INVOCATIONS_BY_INSTALLATION)
                    .param("installation_id", installation.id())
                    .update();
            jdbc.sql(DELETE_SKILLS_BY_INSTALLATION)
                    .param("installation_id", installation.id())
                    .update();
            jdbc.sql(DELETE_INSTALLATION)
                    .param("id", installation.id())
                    .update();
        });
    }

    // =========================================================================
    // Configuration, Enable/Disable, Tokens, Invocations & MCP Tools
    // =========================================================================

    public PluginInstallationResponse setConfig(
            PluginInstallationRow installation, Map<String, Object> rawValues) {
        Manifest manifest = PluginContract.parseStoredManifest(installation.manifestJson());
        Map<String, Object> values = rawValues == null ? Map.of() : rawValues;

        Map<String, Object> plain = new LinkedHashMap<>();
        Map<String, String> secrets = new LinkedHashMap<>();

        for (var entry : values.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();
            ConfigField field = manifest.findConfigField(key);
            if (field == null) {
                throw PluginException.invalid("unknown config field \"" + key + "\"");
            }
            if (PluginContract.CONFIG_SECRET.equals(field.type())) {
                if (!(value instanceof String text)) {
                    throw PluginException.invalid("config field \"" + key + "\" must be a string");
                }
                if (text.getBytes(StandardCharsets.UTF_8).length > MAX_PLUGIN_SECRET_BYTES) {
                    throw PluginException.invalid(
                            "config field \"" + key + "\" exceeds " + MAX_PLUGIN_SECRET_BYTES + " bytes");
                }
                secrets.put(key, text);
                continue;
            }
            plain.put(key, normalizeConfigValue(field, value));
        }

        Map<String, Object> merged = decodeConfigMap(installation.configJson());
        merged.putAll(plain);
        String encodedConfig = toJsonString(merged);

        SecretBox secretBox = PluginCrypto.loadPluginSecretBox(env);
        if (!secrets.isEmpty() && secretBox == null) {
            throw PluginException.unavailable(
                    "plugin secrets are disabled: MULTICA_PLUGIN_SECRET_KEY is not configured");
        }

        PluginInstallationRow updated = transactions.execute(tx -> {
            for (var secretEntry : secrets.entrySet()) {
                String k = secretEntry.getKey();
                String text = secretEntry.getValue();
                if (text.isEmpty()) {
                    jdbc.sql(DELETE_SECRET)
                            .param("installation_id", installation.id())
                            .param("key", k)
                            .update();
                } else {
                    byte[] ciphertext = secretBox.seal(text.getBytes(StandardCharsets.UTF_8));
                    jdbc.sql(UPSERT_SECRET)
                            .param("installation_id", installation.id())
                            .param("key", k)
                            .param("ciphertext", ciphertext)
                            .update();
                }
            }
            return jdbc.sql(UPDATE_INSTALLATION_CONFIG)
                    .param("id", installation.id())
                    .param("config", encodedConfig, Types.OTHER)
                    .query(PluginManagementService::readInstallationRow)
                    .single();
        });
        return toInstallationPayload(updated);
    }

    private static Object normalizeConfigValue(ConfigField field, Object value) {
        String label = "config field \"" + field.key() + "\"";
        return switch (field.type()) {
            case PluginContract.CONFIG_STRING -> {
                if (!(value instanceof String text)) {
                    throw PluginException.invalid(label + " must be a string");
                }
                if (text.getBytes(StandardCharsets.UTF_8).length > 4096) {
                    throw PluginException.invalid(label + " exceeds 4096 bytes");
                }
                yield text;
            }
            case PluginContract.CONFIG_NUMBER -> {
                if (!(value instanceof Number num) || value instanceof Boolean) {
                    throw PluginException.invalid(label + " must be a number");
                }
                yield num;
            }
            case PluginContract.CONFIG_BOOL -> {
                if (!(value instanceof Boolean flag)) {
                    throw PluginException.invalid(label + " must be a boolean");
                }
                yield flag;
            }
            case PluginContract.CONFIG_ENUM -> {
                if (!(value instanceof String text)) {
                    throw PluginException.invalid(label + " must be a string");
                }
                if (field.options() == null || !field.options().contains(text)) {
                    throw PluginException.invalid(label + " must be one of the declared options");
                }
                yield text;
            }
            default -> throw PluginException.invalid(label + " has an unsupported type");
        };
    }

    public PluginInstallationResponse setEnabled(PluginInstallationRow installation, boolean enabled) {
        if (installation.enabled() == enabled) {
            return toInstallationPayload(installation);
        }
        PluginInstallationRow updated = transactions.execute(tx -> {
            PluginInstallationRow row = jdbc.sql(SET_INSTALLATION_ENABLED)
                    .param("id", installation.id())
                    .param("enabled", enabled)
                    .query(PluginManagementService::readInstallationRow)
                    .single();
            if (!enabled) {
                jdbc.sql(DISABLE_HOOK_SCHEDULES)
                        .param("installation_id", installation.id())
                        .update();
            } else {
                List<PluginHookScheduleRow> schedules = jdbc.sql(LIST_HOOK_SCHEDULES)
                        .param("installation_id", installation.id())
                        .query(PluginManagementService::readScheduleRow)
                        .list();
                Instant now = Instant.now();
                for (PluginHookScheduleRow s : schedules) {
                    Instant nextUtc = PluginCronSchedule.nextOccurrenceAfterUtc(
                            s.cronExpression(), s.timezone(), now);
                    Timestamp nextTs = nextUtc == null ? null : Timestamp.from(nextUtc);
                    jdbc.sql(REACTIVATE_HOOK_SCHEDULE)
                            .param("id", s.id())
                            .param("next_run_at", nextTs, Types.TIMESTAMP)
                            .query(PluginManagementService::readScheduleRow)
                            .single();
                }
            }
            return row;
        });
        return toInstallationPayload(updated);
    }

    public PluginTokenResponse rotateInstallCredentials(UUID installationId) {
        byte[] deploymentKey = PluginCrypto.loadDeploymentKey(env);
        String signingSecret = null;
        if (deploymentKey != null) {
            signingSecret = PluginCrypto.hookSigningSecret(deploymentKey, installationId);
        }
        String token = PluginCrypto.mintPrefixedToken("mpi_", 32);
        String hash = PluginCrypto.sha256Hex(token);
        jdbc.sql(SET_INSTALLATION_TOKEN)
                .param("id", installationId)
                .param("token_hash", hash)
                .update();
        return new PluginTokenResponse(token, signingSecret);
    }

    public void revokeInstallToken(UUID installationId) {
        jdbc.sql(SET_INSTALLATION_TOKEN)
                .param("id", installationId)
                .param("token_hash", null, Types.VARCHAR)
                .update();
    }

    public List<PluginInvocationResponse> listInvocations(UUID installationId) {
        return jdbc.sql(LIST_INVOCATIONS)
                .param("installation_id", installationId)
                .param("limit", 100)
                .query((rs, i) -> {
                    Timestamp planned = rs.getTimestamp("planned_at");
                    Timestamp created = rs.getTimestamp("created_at");
                    return new PluginInvocationResponse(
                            rs.getObject("id", UUID.class).toString(),
                            rs.getString("hook_key"),
                            rs.getString("trigger"),
                            rs.getString("status"),
                            rs.getString("event_type"),
                            rs.getInt("attempt"),
                            rs.getInt("latency_ms"),
                            rs.getString("error"),
                            rs.getString("delivery_id"),
                            planned == null ? null : formatRfc3339Utc(planned),
                            formatRfc3339Utc(created));
                })
                .list();
    }

    public List<PluginMcpToolResponse> listMcpHookTools(PluginInstallationRow installation, String hookKey) {
        List<RemoteMcpTool> discovered = discoverMcpHookTools(installation, hookKey);
        Map<String, RemoteMcpTool> approved = approvedMcpToolsByName(installation, hookKey);
        List<PluginMcpToolResponse> items = new ArrayList<>(discovered.size());
        for (RemoteMcpTool tool : discovered) {
            RemoteMcpTool pinned = approved.get(tool.name());
            boolean isApproved = pinned != null;
            boolean drifted = isApproved && !pinned.schemaDigest().equals(tool.schemaDigest());
            items.add(new PluginMcpToolResponse(
                    tool.name(),
                    tool.description() == null ? "" : tool.description(),
                    tool.schemaDigest(),
                    isApproved,
                    drifted));
        }
        return items;
    }

    public PluginInstallationResponse approveMcpHookTools(
            PluginInstallationRow installation, String hookKey, List<String> requestedTools, UUID userId) {
        List<RemoteMcpTool> discovered = discoverMcpHookTools(installation, hookKey);
        Map<String, RemoteMcpTool> byName = new LinkedHashMap<>();
        for (RemoteMcpTool t : discovered) {
            byName.put(t.name(), t);
        }
        List<String> names = requestedTools == null ? List.of() : requestedTools;
        List<RemoteMcpTool> approved = new ArrayList<>(names.size());
        for (String name : names) {
            RemoteMcpTool found = byName.get(name);
            if (found == null) {
                throw PluginException.invalid("tool \"" + name + "\" is not offered by this MCP server");
            }
            approved.add(found);
        }

        Map<String, PluginMcpApproval> approvals = decodeMcpApprovals(installation.mcpApprovalsJson());
        if (approved.isEmpty()) {
            approvals.remove(hookKey);
        } else {
            approvals.put(
                    hookKey,
                    new PluginMcpApproval(
                            approved,
                            RFC3339_UTC.format(Instant.now()),
                            userId.toString()));
        }
        String encoded = toJsonString(approvals);
        PluginInstallationRow updated = jdbc.sql(SET_MCP_APPROVALS)
                .param("id", installation.id())
                .param("mcp_approvals", encoded, Types.OTHER)
                .query(PluginManagementService::readInstallationRow)
                .single();
        return toInstallationPayload(updated);
    }

    public List<RemoteMcpTool> discoverMcpHookTools(PluginInstallationRow installation, String hookKey) {
        Hook hook = findHook(installation, hookKey);
        if (!PluginContract.TRANSPORT_MCP.equals(hook.transport().type())) {
            throw PluginException.invalid("hook \"" + hookKey + "\" is not an mcp transport");
        }
        List<String> domains = PluginContract.netDomains(decodeScopesList(installation.grantedScopesJson()));
        if (domains.isEmpty()) {
            throw PluginException.forbidden(
                    "this Plugin was granted no net: scope, so it cannot reach an MCP server");
        }
        Map<String, String> authHeaders = mcpCredentialHeaders(installation, hook);
        return outbound.discoverMcpTools(hook.transport().url(), domains, authHeaders);
    }

    public Hook findHook(PluginInstallationRow installation, String hookKey) {
        Manifest manifest = PluginContract.parseStoredManifest(installation.manifestJson());
        if (manifest.contributes().hooks() != null) {
            for (Hook h : manifest.contributes().hooks()) {
                if (h.key().equals(hookKey)) {
                    return h;
                }
            }
        }
        throw PluginException.notFound("this Plugin has no hook named \"" + hookKey + "\"");
    }

    public Map<String, String> mcpHookCredential(PluginInstallationRow installation, String hookKey) {
        var headers = mcpCredentialHeaders(installation, findHook(installation, hookKey));
        return Map.of("credential_header", headers.isEmpty() ? "" : "Authorization",
                "credential", headers.getOrDefault("Authorization", ""));
    }

    private Map<String, String> mcpCredentialHeaders(PluginInstallationRow installation, Hook hook) {
        Manifest manifest = PluginContract.parseStoredManifest(installation.manifestJson());
        String credKey = hook.key() + "_credential";
        ConfigField field = manifest.findConfigField(credKey);
        if (field == null || !PluginContract.CONFIG_SECRET.equals(field.type())) {
            return Map.of();
        }
        String secret = decryptSecretOrNull(installation.id(), credKey);
        if (secret == null || secret.isEmpty()) {
            return Map.of();
        }
        return Map.of("Authorization", secret);
    }

    private String decryptSecretOrNull(UUID installationId, String key) {
        SecretBox box = PluginCrypto.loadPluginSecretBox(env);
        if (box == null) {
            return null;
        }
        byte[] ciphertext = jdbc.sql(GET_SECRET)
                .param("installation_id", installationId)
                .param("key", key)
                .query((rs, i) -> rs.getBytes("ciphertext"))
                .optional()
                .orElse(null);
        if (ciphertext == null) {
            return null;
        }
        try {
            return new String(box.open(ciphertext), StandardCharsets.UTF_8);
        } catch (GeneralSecurityException e) {
            return null;
        }
    }

    private Map<String, RemoteMcpTool> approvedMcpToolsByName(PluginInstallationRow installation, String hookKey) {
        Map<String, PluginMcpApproval> approvals = decodeMcpApprovals(installation.mcpApprovalsJson());
        PluginMcpApproval approval = approvals.get(hookKey);
        if (approval == null || approval.tools() == null) {
            return Map.of();
        }
        Map<String, RemoteMcpTool> byName = new LinkedHashMap<>();
        for (RemoteMcpTool t : approval.tools()) {
            byName.put(t.name(), t);
        }
        return byName;
    }

    private Map<String, PluginMcpApproval> decodeMcpApprovals(String raw) {
        if (raw == null || raw.isBlank()) {
            return new LinkedHashMap<>();
        }
        try {
            Map<String, PluginMcpApproval> map =
                    json.readValue(raw, new TypeReference<LinkedHashMap<String, PluginMcpApproval>>() {});
            return map == null ? new LinkedHashMap<>() : map;
        } catch (IOException e) {
            return new LinkedHashMap<>();
        }
    }

    // =========================================================================
    // Hosted Plugin Surfaces (Launch Token Sealing & Credential-Free HTML Serving)
    // =========================================================================

    public PluginSurfaceScript surfaceScript(PluginInstallationRow installation, String surfaceKey) {
        Manifest manifest = PluginContract.parseStoredManifest(installation.manifestJson());
        String entry = "";
        if (manifest.contributes().surfaces() != null) {
            for (Surface s : manifest.contributes().surfaces()) {
                if (s.key().equals(surfaceKey)) {
                    entry = s.entry();
                    break;
                }
            }
        }
        if (entry.isEmpty()) {
            throw PluginException.notFound("this Plugin does not contribute a surface named \"" + surfaceKey + "\"");
        }
        PluginPackageFileRow file = jdbc.sql(GET_FILE)
                .param("version_id", installation.packageVersionId())
                .param("path", entry)
                .query(PluginManagementService::readFileRow)
                .optional()
                .orElse(null);
        if (file == null) {
            throw PluginException.notFound("the installed version does not contain \"" + entry + "\"");
        }
        return new PluginSurfaceScript(
                new String(file.content(), StandardCharsets.UTF_8),
                installation.version(),
                file.sha256());
    }

    public ResponseEntity<?> launchSurface(
            UUID workspaceId, String installationIdStr, String surfaceKey) {
        String rawOrigin = prop("MULTICA_PLUGIN_SURFACE_ORIGIN");
        SecretBox surfaceBox = PluginCrypto.newSurfaceTokenBox(PluginCrypto.loadDeploymentKey(env));
        if (rawOrigin == null || rawOrigin.isBlank() || surfaceBox == null) {
            return ProblemResponses.appErrorCode(
                    403,
                    "plugin_surfaces_not_configured",
                    "Plugin surfaces are unavailable: MULTICA_PLUGIN_SURFACE_ORIGIN and MULTICA_PLUGIN_SECRET_KEY must be configured");
        }
        URI origin = parseSurfaceOrigin(rawOrigin);
        if (origin == null) {
            return ProblemResponses.appErrorCode(
                    500,
                    "plugin_surfaces_misconfigured",
                    "Plugin surfaces require a valid MULTICA_PLUGIN_SURFACE_ORIGIN");
        }
        if (!isSurfaceOriginDedicated(origin)) {
            return ProblemResponses.appErrorCode(
                    500,
                    "plugin_surfaces_misconfigured",
                    "Plugin surfaces require a dedicated content origin separate from the app and API origins");
        }

        PluginInstallationRow installation = installationForWorkspace(workspaceId, installationIdStr);
        if (!installation.enabled()) {
            return ProblemResponses.appError(403, "this Plugin is disabled");
        }
        PluginSurfaceScript script = surfaceScript(installation, surfaceKey);
        String challenge = PluginCrypto.randomBase64Url(32);
        long expiresAt = Instant.now().plus(SURFACE_LAUNCH_TTL).getEpochSecond();

        SurfaceLaunchClaims claims = new SurfaceLaunchClaims(
                workspaceId.toString(),
                installation.id().toString(),
                installation.packageVersionId().toString(),
                surfaceKey,
                script.digest(),
                challenge,
                expiresAt);

        byte[] payloadBytes = toJsonBytes(claims);
        byte[] sealed = surfaceBox.seal(payloadBytes);
        String sealedToken = Base64.getUrlEncoder().withoutPadding().encodeToString(sealed);

        String baseOrigin = origin.getScheme().toLowerCase(Locale.ROOT) + "://" + origin.getRawAuthority();
        PluginSurfaceLaunchResponse body = new PluginSurfaceLaunchResponse(
                baseOrigin + "/plugin-surfaces/" + sealedToken,
                challenge,
                script.version(),
                script.digest());
        return ResponseEntity.ok()
                .header("Cache-Control", "private, no-store")
                .body(body);
    }

    public ResponseEntity<?> serveSurface(
            String requestHost, String cookieHeader, String authHeader, String token) {
        String rawOrigin = prop("MULTICA_PLUGIN_SURFACE_ORIGIN");
        URI origin = parseSurfaceOrigin(rawOrigin);
        if (origin == null
                || !isSurfaceOriginDedicated(origin)
                || requestHost == null
                || !origin.getRawAuthority().equalsIgnoreCase(requestHost.strip())) {
            return plainNotFound();
        }
        if ((cookieHeader != null && !cookieHeader.isEmpty())
                || (authHeader != null && !authHeader.isEmpty())) {
            return ProblemResponses.appError(
                    400, "the Plugin content origin must not receive app credentials");
        }
        SecretBox surfaceBox = PluginCrypto.newSurfaceTokenBox(PluginCrypto.loadDeploymentKey(env));
        if (surfaceBox == null || token == null || token.isEmpty()) {
            return plainNotFound();
        }
        SurfaceLaunchClaims claims;
        try {
            byte[] sealed = Base64.getUrlDecoder().decode(token);
            byte[] opened = surfaceBox.open(sealed);
            claims = json.readValue(opened, SurfaceLaunchClaims.class);
        } catch (IllegalArgumentException | GeneralSecurityException | IOException e) {
            return plainNotFound();
        }
        if (claims == null
                || isNullOrEmpty(claims.workspaceId())
                || isNullOrEmpty(claims.installationId())
                || isNullOrEmpty(claims.versionId())
                || isNullOrEmpty(claims.surfaceKey())
                || isNullOrEmpty(claims.digest())
                || isNullOrEmpty(claims.challenge())
                || claims.expiresAt() <= Instant.now().getEpochSecond()) {
            return plainNotFound();
        }
        UUID workspaceId = ReadContext.parseId(claims.workspaceId());
        if (workspaceId == null) {
            return plainNotFound();
        }
        PluginInstallationRow installation;
        PluginSurfaceScript script;
        try {
            installation = installationForWorkspace(workspaceId, claims.installationId());
            if (!installation.enabled()
                    || !installation.packageVersionId().toString().equals(claims.versionId())) {
                return plainNotFound();
            }
            script = surfaceScript(installation, claims.surfaceKey());
        } catch (PluginException | DataAccessException e) {
            return plainNotFound();
        }
        if (!MessageDigest.isEqual(
                script.digest().getBytes(StandardCharsets.UTF_8),
                claims.digest().getBytes(StandardCharsets.UTF_8))) {
            return plainNotFound();
        }
        List<String> scopes = decodeScopesList(installation.grantedScopesJson());
        String html = buildSurfaceHtmlDocument(script.code(), claims.challenge());

        return ResponseEntity.ok()
                .contentType(new MediaType("text", "html", StandardCharsets.UTF_8))
                .header("Cache-Control", "private, no-store")
                .header("Referrer-Policy", "no-referrer")
                .header("X-Content-Type-Options", "nosniff")
                .header("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=(), usb=()")
                .header("Cross-Origin-Resource-Policy", "cross-origin")
                .header("Content-Security-Policy", buildSurfaceCsp(scopes))
                .body(html);
    }

    private static ResponseEntity<String> plainNotFound() {
        return ResponseEntity.status(404)
                .header("X-Content-Type-Options", "nosniff")
                .contentType(new MediaType("text", "plain", StandardCharsets.UTF_8))
                .body("404 page not found\n");
    }

    static String buildSurfaceCsp(List<String> scopes) {
        List<String> connect = new ArrayList<>();
        for (String domain : PluginContract.netDomains(scopes)) {
            try {
                PluginContract.validateScope(PluginContract.SCOPE_NET_PREFIX + domain);
                connect.add("https://" + domain);
            } catch (IllegalArgumentException ignored) {
                // Skip invalid stored net scopes.
            }
        }
        String connectSrc = connect.isEmpty() ? "'none'" : String.join(" ", connect);
        return String.join(
                "; ",
                "default-src 'none'",
                "script-src 'unsafe-inline'",
                "style-src 'unsafe-inline'",
                "img-src data: blob:",
                "font-src data:",
                "connect-src " + connectSrc,
                "frame-src 'none'",
                "object-src 'none'",
                "base-uri 'none'",
                "form-action 'none'");
    }

    static String buildSurfaceHtmlDocument(String code, String challenge) {
        String encodedCode = Base64.getEncoder().encodeToString(code.getBytes(StandardCharsets.UTF_8));
        String bootstrap = """
                (function () {
                  var challenge = %s;
                  var codeElement = document.getElementById("multica-surface-code");
                  var bootstrapElement = document.currentScript;
                  var failed = false;
                  function reportSurfaceError() {
                    if (failed) return;
                    failed = true;
                    parent.postMessage({ type: "multica:plugin-surface-error" }, "*");
                  }
                  window.addEventListener("error", reportSurfaceError);
                  window.addEventListener("unhandledrejection", reportSurfaceError);
                  try {
                    var channel = new MessageChannel();
                    Object.defineProperty(globalThis, %s, {
                      value: channel.port2,
                      configurable: true,
                      enumerable: false,
                      writable: false
                    });
                    window.addEventListener("pagehide", function () {
                      parent.postMessage({ type: "multica:plugin-surface-navigated" }, "*");
                    });
                    parent.postMessage({
                      type: %s,
                      version: %d,
                      challenge: challenge
                    }, "*", [channel.port1]);
                    challenge = "";

                    var binary = atob(codeElement.textContent || "");
                    var bytes = new Uint8Array(binary.length);
                    for (var index = 0; index < binary.length; index++) bytes[index] = binary.charCodeAt(index);
                    codeElement.remove();
                    bootstrapElement.remove();
                    var plugin = document.createElement("script");
                    plugin.textContent = new TextDecoder().decode(bytes);
                    document.body.appendChild(plugin);
                  } catch (error) {
                    reportSurfaceError();
                  }
                })();"""
                .formatted(
                        jsQuote(challenge),
                        jsQuote(SURFACE_PORT_GLOBAL),
                        jsQuote(SURFACE_CONNECT_MESSAGE),
                        SURFACE_PROTOCOL_VERSION);

        return """
                <!doctype html>
                <html>
                <head>
                <meta charset="utf-8">
                <meta name="viewport" content="width=device-width, initial-scale=1">
                <style>
                :root { color-scheme: light dark; }
                * { box-sizing: border-box; }
                html, body { margin: 0; padding: 0; }
                body {
                  background: var(--background, transparent);
                  color: var(--foreground, inherit);
                  font: 400 var(--text-body, 14px)/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
                }
                </style>
                </head>
                <body>
                <div id="root"></div>
                <script type="text/plain" id="multica-surface-code">"""
                + htmlEscape(encodedCode)
                + "</script>\n<script>"
                + bootstrap
                + "</script>\n</body>\n</html>";
    }

    private URI parseSurfaceOrigin(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.strip().replaceFirst("/+$", "");
        try {
            URI uri = URI.create(trimmed);
            if (!"http".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(uri.getScheme())) {
                return null;
            }
            if (uri.getHost() == null
                    || uri.getHost().isEmpty()
                    || uri.getRawUserInfo() != null
                    || (uri.getPath() != null && !uri.getPath().isEmpty() && !"/".equals(uri.getPath()))
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null) {
                return null;
            }
            return uri;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private boolean isSurfaceOriginDedicated(URI surfaceOrigin) {
        String frontend = propOrEmpty("FRONTEND_ORIGIN");
        String configuredCors = propOrEmpty("CORS_ALLOWED_ORIGINS");
        List<String> corsList = splitCsv(configuredCors.isBlank() ? frontend : configuredCors);
        if (corsList.isEmpty()) {
            corsList = List.of("http://localhost:3000", "http://localhost:5173", "http://localhost:5174");
        }
        String appUrl = propOrEmpty("MULTICA_APP_URL");
        String publicUrl = propOrEmpty("MULTICA_PUBLIC_URL");

        String targetAuthority = surfaceOrigin.getRawAuthority();
        return Stream.concat(
                        corsList.stream(),
                        Stream.of(publicUrl, appUrl.isBlank() ? frontend : appUrl))
                .map(this::parseSurfaceOrigin)
                .filter(java.util.Objects::nonNull)
                .noneMatch(candidate -> targetAuthority.equalsIgnoreCase(candidate.getRawAuthority()));
    }

    // =========================================================================
    // Shared Row Readers & Helpers
    // =========================================================================

    private void lockPluginPackageKey(UUID workspaceId, String pluginKey) {
        jdbc.sql(LOCK_PACKAGE_KEY)
                .param("lock_key", workspaceId + ":" + pluginKey)
                .query((rs, i) -> 1)
                .list();
    }

    public Map<String, Object> decodeConfigMap(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            return new LinkedHashMap<>();
        }
        try {
            Map<String, Object> parsed =
                    json.readValue(rawJson, new TypeReference<LinkedHashMap<String, Object>>() {});
            return parsed == null ? new LinkedHashMap<>() : parsed;
        } catch (IOException e) {
            return new LinkedHashMap<>();
        }
    }

    public List<String> decodeScopesList(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            return List.of();
        }
        try {
            List<String> parsed = json.readValue(rawJson, new TypeReference<List<String>>() {});
            return parsed == null ? List.of() : List.copyOf(parsed);
        } catch (IOException e) {
            return List.of();
        }
    }

    private String toJsonString(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw PluginException.invalid("encode JSON failed");
        }
    }

    private byte[] toJsonBytes(Object value) {
        try {
            return json.writeValueAsBytes(value);
        } catch (JsonProcessingException e) {
            throw PluginException.invalid("encode JSON failed");
        }
    }

    private String prop(String key) {
        String v = env != null ? env.getProperty(key) : null;
        return v != null ? v : System.getenv(key);
    }

    private String propOrEmpty(String key) {
        String v = prop(key);
        return v == null ? "" : v.strip();
    }

    private static List<String> splitCsv(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.stream(raw.split(","))
                .map(String::strip)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    private static boolean isNullOrEmpty(String s) {
        return s == null || s.isEmpty();
    }

    static String formatRfc3339Utc(Timestamp ts) {
        return ts == null ? null : RFC3339_UTC.format(ts.toInstant());
    }

    private static String jsQuote(String value) {
        StringBuilder sb = new StringBuilder(value.length() + 2);
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '"' -> sb.append("\\\"");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '<' -> sb.append("\\u003c");
                case '>' -> sb.append("\\u003e");
                default -> sb.append(c);
            }
        }
        sb.append('"');
        return sb.toString();
    }

    private static String htmlEscape(String s) {
        return s.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&#39;");
    }

    static PluginPackageRow readPackageRow(ResultSet rs, int idx) throws SQLException {
        return new PluginPackageRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getString("plugin_key"),
                rs.getString("name"),
                rs.getObject("created_by", UUID.class),
                rs.getTimestamp("created_at"),
                rs.getTimestamp("updated_at"));
    }

    static PluginPackageVersionRow readVersionRow(ResultSet rs, int idx) throws SQLException {
        return new PluginPackageVersionRow(
                rs.getObject("id", UUID.class),
                rs.getObject("package_id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getString("version"),
                rs.getString("manifest"),
                rs.getString("digest"),
                rs.getLong("size_bytes"),
                rs.getObject("published_by", UUID.class),
                rs.getTimestamp("created_at"));
    }

    static PluginPackageFileRow readFileRow(ResultSet rs, int idx) throws SQLException {
        return new PluginPackageFileRow(
                rs.getObject("id", UUID.class),
                rs.getObject("version_id", UUID.class),
                rs.getString("path"),
                rs.getBytes("content"),
                rs.getLong("size_bytes"),
                rs.getString("sha256"));
    }

    static PluginInstallationRow readInstallationRow(ResultSet rs, int idx) throws SQLException {
        return new PluginInstallationRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getString("plugin_key"),
                rs.getObject("package_version_id", UUID.class),
                rs.getString("version"),
                rs.getString("manifest"),
                rs.getString("granted_scopes"),
                rs.getString("config"),
                rs.getBoolean("enabled"),
                rs.getObject("installed_by", UUID.class),
                rs.getString("token_hash"),
                rs.getString("mcp_approvals"),
                rs.getTimestamp("created_at"),
                rs.getTimestamp("updated_at"));
    }

    static PluginHookScheduleRow readScheduleRow(ResultSet rs, int idx) throws SQLException {
        return new PluginHookScheduleRow(
                rs.getObject("id", UUID.class),
                rs.getObject("installation_id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getString("hook_key"),
                rs.getString("cron_expression"),
                rs.getString("timezone"),
                rs.getObject("generation", UUID.class),
                rs.getTimestamp("activated_at"),
                rs.getTimestamp("next_run_at"),
                rs.getBoolean("enabled"));
    }
}
