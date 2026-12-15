package ai.multica.server.plugins;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.type.LogicalType;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * Pure Java implementation of Go's {@code pkg/plugincontract}: manifest v1 parsing
 * & strict validation, host capabilities check, and {@code .zip} / directory bundle validation.
 */
public final class PluginContract {
    public static final int MANIFEST_VERSION_1 = 1;
    public static final String MANIFEST_FILENAME = "multica.plugin.json";
    public static final int MAX_MANIFEST_SIZE = 1 << 20; // 1 MiB
    public static final int MAX_VERSION_LENGTH = 64;

    public static final int MAX_BUNDLE_SIZE = 2 << 20; // 2 MiB
    public static final int MAX_BUNDLE_FILE_SIZE = 1 << 20; // 1 MiB
    public static final int MAX_BUNDLE_TOTAL_SIZE = 4 << 20; // 4 MiB
    public static final int MAX_BUNDLE_ENTRIES = 512;
    public static final int MAX_SKILL_BYTES = 256 * 1024; // 256 KiB

    public static final String SURFACE_ISSUE_PANEL = "issue_panel";
    public static final String SURFACE_SIDEBAR_PANEL = "sidebar_panel";
    public static final String SURFACE_MODAL = "modal";

    public static final String TRIGGER_UI = "ui";
    public static final String TRIGGER_MANUAL = "manual";
    public static final String TRIGGER_AGENT = "agent";
    public static final String TRIGGER_EVENT = "event";
    public static final String TRIGGER_SCHEDULE = "schedule";

    public static final String TRANSPORT_HTTP = "http";
    public static final String TRANSPORT_MCP = "mcp";

    public static final String RESOURCE_SKILL = "skill";

    public static final String CONFIG_STRING = "string";
    public static final String CONFIG_NUMBER = "number";
    public static final String CONFIG_BOOL = "bool";
    public static final String CONFIG_ENUM = "enum";
    public static final String CONFIG_SECRET = "secret";

    public static final String SCOPE_ISSUES_READ = "issues:read";
    public static final String SCOPE_ISSUES_WRITE = "issues:write";
    public static final String SCOPE_COMMENTS_READ = "comments:read";
    public static final String SCOPE_COMMENTS_WRITE = "comments:write";
    public static final String SCOPE_TASKS_READ = "tasks:read";
    public static final String SCOPE_TASKS_WRITE = "tasks:write";
    public static final String SCOPE_AGENTS_READ = "agents:read";
    public static final String SCOPE_MEMBERS_READ = "members:read";
    public static final String SCOPE_STORAGE_USER = "storage:user";
    public static final String SCOPE_STORAGE_WORKSPACE = "storage:workspace";
    public static final String SCOPE_NET_PREFIX = "net:";

    public static final Set<String> FIXED_SCOPES = Set.of(
            SCOPE_ISSUES_READ,
            SCOPE_ISSUES_WRITE,
            SCOPE_COMMENTS_READ,
            SCOPE_COMMENTS_WRITE,
            SCOPE_TASKS_READ,
            SCOPE_TASKS_WRITE,
            SCOPE_AGENTS_READ,
            SCOPE_MEMBERS_READ,
            SCOPE_STORAGE_USER,
            SCOPE_STORAGE_WORKSPACE);

    public static final Map<String, String> EVENT_READ_SCOPE = Map.of(
            "issue.created", SCOPE_ISSUES_READ,
            "issue.updated", SCOPE_ISSUES_READ,
            "issue.status_changed", SCOPE_ISSUES_READ,
            "comment.created", SCOPE_COMMENTS_READ,
            "task.started", SCOPE_TASKS_READ,
            "task.completed", SCOPE_TASKS_READ,
            "task.failed", SCOPE_TASKS_READ);

    private static final Pattern PLUGIN_KEY_SEGMENT =
            Pattern.compile("^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$");
    private static final Pattern CONTRIBUTION_KEY =
            Pattern.compile("^[a-z][a-z0-9]*(?:[_-][a-z0-9]+)*$");
    private static final Pattern SEMVER = Pattern.compile(
            "^(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)"
                    + "(?:-[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?"
                    + "(?:\\+[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?$");
    private static final Pattern NET_DOMAIN = Pattern.compile(
            "^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$");
    private static final Pattern RELATIVE_PATH = Pattern.compile(
            "^[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*$");

    private static final ObjectMapper STRICT_MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .withCoercionConfig(LogicalType.Textual, cfg -> cfg
                    .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail))
            .build();

    private static final Set<String> ALLOWED_MANIFEST_KEYS = Set.of(
            "manifest_version", "key", "name", "description", "version",
            "author", "icon", "scopes", "config", "contributes");
    private static final Set<String> ALLOWED_AUTHOR_KEYS = Set.of("name", "url");
    private static final Set<String> ALLOWED_CONFIG_FIELD_KEYS = Set.of(
            "type", "label", "description", "required", "options", "placeholder", "multiline");
    private static final Set<String> ALLOWED_CONTRIBUTES_KEYS = Set.of("surfaces", "hooks", "resources");
    private static final Set<String> ALLOWED_SURFACE_KEYS = Set.of("key", "type", "name", "entry", "platforms");
    private static final Set<String> ALLOWED_HOOK_KEYS = Set.of(
            "key", "name", "description", "input_schema", "triggers", "events", "schedule", "transport", "timeout_ms");
    private static final Set<String> ALLOWED_SCHEDULE_KEYS = Set.of("cron", "timezone");
    private static final Set<String> ALLOWED_TRANSPORT_KEYS = Set.of("type", "url");
    private static final Set<String> ALLOWED_RESOURCE_KEYS = Set.of("type", "key", "entry");

    private PluginContract() {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"name", "url"})
    public record Author(
            @JsonProperty("name") String name,
            @JsonProperty("url") String url) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"key", "type", "name", "entry", "platforms"})
    public record Surface(
            @JsonProperty("key") String key,
            @JsonProperty("type") String type,
            @JsonProperty("name") String name,
            @JsonProperty("entry") String entry,
            @JsonProperty("platforms") List<String> platforms) {}

    @JsonPropertyOrder({"cron", "timezone"})
    public record HookSchedule(
            @JsonProperty("cron") String cron,
            @JsonProperty("timezone") String timezone) {}

    @JsonPropertyOrder({"type", "url"})
    public record HookTransport(
            @JsonProperty("type") String type,
            @JsonProperty("url") String url) {}

    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonPropertyOrder({
        "key", "name", "description", "input_schema", "triggers", "events", "schedule", "transport", "timeout_ms"
    })
    public record Hook(
            @JsonProperty("key") String key,
            @JsonProperty("name") String name,
            @JsonProperty("description") String description,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("input_schema") JsonNode inputSchema,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("triggers") List<String> triggers,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("events") List<String> events,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("schedule") HookSchedule schedule,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("transport") HookTransport transport,
            @JsonProperty("timeout_ms") int timeoutMs) {}

    @JsonPropertyOrder({"type", "key", "entry"})
    public record Resource(
            @JsonProperty("type") String type,
            @JsonProperty("key") String key,
            @JsonProperty("entry") String entry) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"surfaces", "hooks", "resources"})
    public record Contributes(
            @JsonProperty("surfaces") List<Surface> surfaces,
            @JsonProperty("hooks") List<Hook> hooks,
            @JsonProperty("resources") List<Resource> resources) {}

    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonPropertyOrder({"type", "label", "description", "required", "options", "placeholder", "multiline"})
    public record ConfigFieldSpec(
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("type") String type,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("label") String label,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("description") String description,
            @JsonProperty("required") boolean required,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("options") List<String> options,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("placeholder") String placeholder,
            @JsonProperty("multiline") boolean multiline) {}

    public record ConfigField(
            String key,
            String type,
            String label,
            String description,
            boolean required,
            List<String> options,
            String placeholder,
            boolean multiline) {
        public ConfigFieldSpec toSpec() {
            return new ConfigFieldSpec(type, label, description, required, options, placeholder, multiline);
        }
    }

    /**
     * Host-rendered config field DTO returned in {@code config_schema} arrays.
     */
    @JsonPropertyOrder({"key", "type", "label", "description", "required", "options", "placeholder", "multiline"})
    public record PluginConfigFieldDto(
            @JsonProperty("key") String key,
            @JsonProperty("type") String type,
            @JsonProperty("label") String label,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("description") String description,
            @JsonProperty("required") boolean required,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("options") List<String> options,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("placeholder") String placeholder,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) @JsonProperty("multiline") boolean multiline) {}

    @JsonPropertyOrder({
        "manifest_version", "key", "name", "description", "version",
        "author", "icon", "scopes", "config", "contributes"
    })
    public record Manifest(
            @JsonProperty("manifest_version") int manifestVersion,
            @JsonProperty("key") String key,
            @JsonProperty("name") String name,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("description") String description,
            @JsonProperty("version") String version,
            @JsonProperty("author") Author author,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("icon") String icon,
            @JsonProperty("scopes") List<String> scopes,
            @JsonProperty("config") LinkedHashMap<String, ConfigFieldSpec> config,
            @JsonProperty("contributes") Contributes contributes) {

        public List<ConfigField> configFields() {
            if (config == null || config.isEmpty()) {
                return List.of();
            }
            List<ConfigField> out = new ArrayList<>(config.size());
            for (var entry : config.entrySet()) {
                ConfigFieldSpec spec = entry.getValue();
                out.add(new ConfigField(
                        entry.getKey(),
                        spec.type(),
                        spec.label(),
                        spec.description(),
                        spec.required(),
                        spec.options(),
                        spec.placeholder(),
                        spec.multiline()));
            }
            return out;
        }

        public ConfigField findConfigField(String fieldKey) {
            if (config == null) {
                return null;
            }
            ConfigFieldSpec spec = config.get(fieldKey);
            if (spec == null) {
                return null;
            }
            return new ConfigField(
                    fieldKey,
                    spec.type(),
                    spec.label(),
                    spec.description(),
                    spec.required(),
                    spec.options(),
                    spec.placeholder(),
                    spec.multiline());
        }

        public List<PluginConfigFieldDto> configSchemaDtos() {
            List<ConfigField> fields = configFields();
            List<PluginConfigFieldDto> dtos = new ArrayList<>(fields.size());
            for (ConfigField f : fields) {
                dtos.add(new PluginConfigFieldDto(
                        f.key(),
                        f.type(),
                        f.label(),
                        f.description(),
                        f.required(),
                        f.options(),
                        f.placeholder(),
                        f.multiline()));
            }
            return dtos;
        }
    }

    public record ParsedManifest(Manifest manifest, byte[] canonicalBytes) {}

    public record BundleFile(String path, byte[] content) {}

    public record Bundle(Manifest manifest, byte[] canonicalBytes, List<BundleFile> files) {
        public byte[] file(String entry) {
            for (BundleFile f : files) {
                if (f.path().equals(entry)) {
                    return f.content();
                }
            }
            return null;
        }

        public long totalSize() {
            long sum = 0;
            for (BundleFile f : files) {
                sum += f.content().length;
            }
            return sum;
        }
    }

    public record Capabilities(
            Set<String> surfaceTypes,
            Set<String> hookTriggers,
            Set<String> hookTransports,
            Set<String> resourceTypes) {}

    public static Capabilities hostCapabilities() {
        return new Capabilities(
                Set.of(SURFACE_ISSUE_PANEL, SURFACE_MODAL),
                Set.of(TRIGGER_UI, TRIGGER_MANUAL, TRIGGER_EVENT, TRIGGER_AGENT, TRIGGER_SCHEDULE),
                Set.of(TRANSPORT_HTTP, TRANSPORT_MCP),
                Set.of(RESOURCE_SKILL));
    }

    public static void checkCapabilities(Manifest manifest, Capabilities host) {
        Set<String> missing = new TreeSet<>();
        List<Surface> surfaces = manifest.contributes().surfaces();
        if (surfaces != null) {
            for (Surface s : surfaces) {
                if (!host.surfaceTypes().contains(s.type())) {
                    missing.add("surface " + s.type());
                }
            }
        }
        List<Hook> hooks = manifest.contributes().hooks();
        if (hooks != null) {
            for (Hook h : hooks) {
                if (h.triggers() != null) {
                    for (String t : h.triggers()) {
                        if (!host.hookTriggers().contains(t)) {
                            missing.add("hook trigger " + t);
                        }
                    }
                }
                if (h.transport() != null && !host.hookTransports().contains(h.transport().type())) {
                    missing.add("hook transport " + h.transport().type());
                }
            }
        }
        List<Resource> resources = manifest.contributes().resources();
        if (resources != null) {
            for (Resource r : resources) {
                if (!host.resourceTypes().contains(r.type())) {
                    missing.add("resource " + r.type());
                }
            }
        }
        if (!missing.isEmpty()) {
            throw PluginException.incompatible(
                    "This plugin declares capabilities that are not enabled yet: " + String.join(", ", missing));
        }
    }

    public static ParsedManifest parseManifest(byte[] raw) {
        if (raw == null || raw.length == 0) {
            throw new IllegalArgumentException("plugin manifest is empty");
        }
        if (raw.length > MAX_MANIFEST_SIZE) {
            throw new IllegalArgumentException("plugin manifest exceeds " + MAX_MANIFEST_SIZE + " bytes");
        }
        String text = SurfaceScriptValidator.decodeStrictUtf8(raw, "decode plugin manifest: invalid UTF-8");
        JsonNode root;
        try (JsonParser parser = STRICT_MAPPER.createParser(text)) {
            root = STRICT_MAPPER.readTree(parser);
            if (root == null) {
                throw new IllegalArgumentException("plugin manifest is empty");
            }
            JsonToken trailing = parser.nextToken();
            if (trailing != null) {
                throw new IllegalArgumentException("plugin manifest contains trailing JSON");
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("decode plugin manifest: " + e.getMessage(), e);
        }

        if (!root.isObject()) {
            throw new IllegalArgumentException("decode plugin manifest: root must be a JSON object");
        }
        Manifest manifest = decodeStrictManifestObject((ObjectNode) root);
        validateManifest(manifest);
        try {
            byte[] canonical = STRICT_MAPPER.writeValueAsBytes(manifest);
            return new ParsedManifest(manifest, canonical);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("canonicalize plugin manifest: " + e.getMessage(), e);
        }
    }

    public static Manifest parseStoredManifest(String rawJson) {
        try {
            JsonNode root = STRICT_MAPPER.readTree(rawJson);
            if (root == null || !root.isObject()) {
                throw new IllegalArgumentException("stored plugin manifest is not an object");
            }
            return decodeStrictManifestObject((ObjectNode) root);
        } catch (IOException | IllegalArgumentException e) {
            throw PluginException.invalid("stored plugin manifest is unreadable");
        }
    }

    private static Manifest decodeStrictManifestObject(ObjectNode obj) {
        requireAllowedKeys("manifest", obj, ALLOWED_MANIFEST_KEYS);
        int manifestVersion = intField(obj, "manifest_version", "manifest_version");
        String key = stringField(obj, "key", "key");
        String name = stringField(obj, "name", "name");
        String description = optionalStringField(obj, "description", "description");
        String version = stringField(obj, "version", "version");

        Author author = new Author("", "");
        if (obj.has("author") && !obj.get("author").isNull()) {
            JsonNode aNode = obj.get("author");
            if (!aNode.isObject()) {
                throw new IllegalArgumentException("decode plugin manifest: author must be an object");
            }
            ObjectNode aObj = (ObjectNode) aNode;
            requireAllowedKeys("author", aObj, ALLOWED_AUTHOR_KEYS);
            author = new Author(
                    stringField(aObj, "name", "author.name"),
                    optionalStringField(aObj, "url", "author.url"));
        }

        String icon = optionalStringField(obj, "icon", "icon");
        List<String> scopes = stringArrayField(obj, "scopes", "scopes");

        LinkedHashMap<String, ConfigFieldSpec> config = new LinkedHashMap<>();
        if (obj.has("config") && !obj.get("config").isNull()) {
            JsonNode cfgNode = obj.get("config");
            if (!cfgNode.isObject()) {
                throw new IllegalArgumentException("config must be a JSON object");
            }
            Iterator<Map.Entry<String, JsonNode>> fields = cfgNode.fields();
            while (fields.hasNext()) {
                var entry = fields.next();
                String fKey = entry.getKey();
                JsonNode fVal = entry.getValue();
                if (fVal == null || !fVal.isObject()) {
                    throw new IllegalArgumentException("config." + fKey + " must be a JSON object");
                }
                ObjectNode fObj = (ObjectNode) fVal;
                requireAllowedKeys("config." + fKey, fObj, ALLOWED_CONFIG_FIELD_KEYS);
                config.put(
                        fKey,
                        new ConfigFieldSpec(
                                stringField(fObj, "type", "config." + fKey + ".type"),
                                stringField(fObj, "label", "config." + fKey + ".label"),
                                optionalStringField(fObj, "description", "config." + fKey + ".description"),
                                boolField(fObj, "required", "config." + fKey + ".required"),
                                optionalStringArrayField(fObj, "options", "config." + fKey + ".options"),
                                optionalStringField(fObj, "placeholder", "config." + fKey + ".placeholder"),
                                boolField(fObj, "multiline", "config." + fKey + ".multiline")));
            }
        }

        List<Surface> surfaces = new ArrayList<>();
        List<Hook> hooks = new ArrayList<>();
        List<Resource> resources = new ArrayList<>();
        if (obj.has("contributes") && !obj.get("contributes").isNull()) {
            JsonNode cNode = obj.get("contributes");
            if (!cNode.isObject()) {
                throw new IllegalArgumentException("contributes must be a JSON object");
            }
            ObjectNode cObj = (ObjectNode) cNode;
            requireAllowedKeys("contributes", cObj, ALLOWED_CONTRIBUTES_KEYS);

            if (cObj.has("surfaces") && !cObj.get("surfaces").isNull()) {
                JsonNode sArr = cObj.get("surfaces");
                if (!sArr.isArray()) {
                    throw new IllegalArgumentException("contributes.surfaces must be an array");
                }
                for (int i = 0; i < sArr.size(); i++) {
                    JsonNode item = sArr.get(i);
                    if (!item.isObject()) {
                        throw new IllegalArgumentException("contributes.surfaces[" + i + "] must be an object");
                    }
                    ObjectNode sObj = (ObjectNode) item;
                    requireAllowedKeys("contributes.surfaces[" + i + "]", sObj, ALLOWED_SURFACE_KEYS);
                    surfaces.add(new Surface(
                            stringField(sObj, "key", "contributes.surfaces[" + i + "].key"),
                            stringField(sObj, "type", "contributes.surfaces[" + i + "].type"),
                            stringField(sObj, "name", "contributes.surfaces[" + i + "].name"),
                            stringField(sObj, "entry", "contributes.surfaces[" + i + "].entry"),
                            optionalStringArrayField(
                                    sObj, "platforms", "contributes.surfaces[" + i + "].platforms")));
                }
            }

            if (cObj.has("hooks") && !cObj.get("hooks").isNull()) {
                JsonNode hArr = cObj.get("hooks");
                if (!hArr.isArray()) {
                    throw new IllegalArgumentException("contributes.hooks must be an array");
                }
                for (int i = 0; i < hArr.size(); i++) {
                    JsonNode item = hArr.get(i);
                    if (!item.isObject()) {
                        throw new IllegalArgumentException("contributes.hooks[" + i + "] must be an object");
                    }
                    ObjectNode hObj = (ObjectNode) item;
                    String prefix = "contributes.hooks[" + i + "]";
                    requireAllowedKeys(prefix, hObj, ALLOWED_HOOK_KEYS);

                    JsonNode inputSchema = hObj.has("input_schema") && !hObj.get("input_schema").isNull()
                            ? hObj.get("input_schema")
                            : null;

                    HookSchedule schedule = null;
                    if (hObj.has("schedule") && !hObj.get("schedule").isNull()) {
                        JsonNode scNode = hObj.get("schedule");
                        if (!scNode.isObject()) {
                            throw new IllegalArgumentException(prefix + ".schedule must be an object");
                        }
                        ObjectNode scObj = (ObjectNode) scNode;
                        requireAllowedKeys(prefix + ".schedule", scObj, ALLOWED_SCHEDULE_KEYS);
                        schedule = new HookSchedule(
                                stringField(scObj, "cron", prefix + ".schedule.cron"),
                                stringField(scObj, "timezone", prefix + ".schedule.timezone"));
                    }

                    HookTransport transport = new HookTransport("", "");
                    if (hObj.has("transport") && !hObj.get("transport").isNull()) {
                        JsonNode trNode = hObj.get("transport");
                        if (!trNode.isObject()) {
                            throw new IllegalArgumentException(prefix + ".transport must be an object");
                        }
                        ObjectNode trObj = (ObjectNode) trNode;
                        requireAllowedKeys(prefix + ".transport", trObj, ALLOWED_TRANSPORT_KEYS);
                        transport = new HookTransport(
                                stringField(trObj, "type", prefix + ".transport.type"),
                                stringField(trObj, "url", prefix + ".transport.url"));
                    }

                    hooks.add(new Hook(
                            stringField(hObj, "key", prefix + ".key"),
                            stringField(hObj, "name", prefix + ".name"),
                            stringField(hObj, "description", prefix + ".description"),
                            inputSchema,
                            stringArrayField(hObj, "triggers", prefix + ".triggers"),
                            optionalStringArrayField(hObj, "events", prefix + ".events"),
                            schedule,
                            transport,
                            intField(hObj, "timeout_ms", prefix + ".timeout_ms")));
                }
            }

            if (cObj.has("resources") && !cObj.get("resources").isNull()) {
                JsonNode rArr = cObj.get("resources");
                if (!rArr.isArray()) {
                    throw new IllegalArgumentException("contributes.resources must be an array");
                }
                for (int i = 0; i < rArr.size(); i++) {
                    JsonNode item = rArr.get(i);
                    if (!item.isObject()) {
                        throw new IllegalArgumentException("contributes.resources[" + i + "] must be an object");
                    }
                    ObjectNode rObj = (ObjectNode) item;
                    String prefix = "contributes.resources[" + i + "]";
                    requireAllowedKeys(prefix, rObj, ALLOWED_RESOURCE_KEYS);
                    resources.add(new Resource(
                            stringField(rObj, "type", prefix + ".type"),
                            stringField(rObj, "key", prefix + ".key"),
                            stringField(rObj, "entry", prefix + ".entry")));
                }
            }
        }

        return new Manifest(
                manifestVersion,
                key,
                name,
                description,
                version,
                author,
                icon,
                scopes,
                config,
                new Contributes(
                        surfaces.isEmpty() ? null : List.copyOf(surfaces),
                        hooks.isEmpty() ? null : List.copyOf(hooks),
                        resources.isEmpty() ? null : List.copyOf(resources)));
    }

    private static void requireAllowedKeys(String context, ObjectNode obj, Set<String> allowed) {
        Iterator<String> names = obj.fieldNames();
        while (names.hasNext()) {
            String field = names.next();
            if (!allowed.contains(field)) {
                throw new IllegalArgumentException(
                        "decode plugin manifest: json: unknown field \"" + field + "\" in " + context);
            }
        }
    }

    private static int intField(ObjectNode obj, String key, String path) {
        if (!obj.has(key) || obj.get(key).isNull()) {
            return 0;
        }
        JsonNode n = obj.get(key);
        if (!n.isIntegralNumber() || !n.canConvertToInt()) {
            throw new IllegalArgumentException("decode plugin manifest: " + path + " must be an integer");
        }
        return n.intValue();
    }

    private static boolean boolField(ObjectNode obj, String key, String path) {
        if (!obj.has(key) || obj.get(key).isNull()) {
            return false;
        }
        JsonNode n = obj.get(key);
        if (!n.isBoolean()) {
            throw new IllegalArgumentException("decode plugin manifest: " + path + " must be a boolean");
        }
        return n.booleanValue();
    }

    private static String stringField(ObjectNode obj, String key, String path) {
        if (!obj.has(key) || obj.get(key).isNull()) {
            return "";
        }
        JsonNode n = obj.get(key);
        if (!n.isTextual()) {
            throw new IllegalArgumentException("decode plugin manifest: " + path + " must be a string");
        }
        return n.textValue();
    }

    private static String optionalStringField(ObjectNode obj, String key, String path) {
        String s = stringField(obj, key, path);
        return s.isEmpty() ? null : s;
    }

    private static List<String> stringArrayField(ObjectNode obj, String key, String path) {
        if (!obj.has(key) || obj.get(key).isNull()) {
            return List.of();
        }
        JsonNode arr = obj.get(key);
        if (!arr.isArray()) {
            throw new IllegalArgumentException("decode plugin manifest: " + path + " must be an array");
        }
        List<String> list = new ArrayList<>(arr.size());
        for (int i = 0; i < arr.size(); i++) {
            JsonNode el = arr.get(i);
            if (!el.isTextual()) {
                throw new IllegalArgumentException("decode plugin manifest: " + path + "[" + i + "] must be a string");
            }
            list.add(el.textValue());
        }
        return List.copyOf(list);
    }

    private static List<String> optionalStringArrayField(ObjectNode obj, String key, String path) {
        List<String> list = stringArrayField(obj, key, path);
        return list.isEmpty() ? null : list;
    }

    public static void validateManifest(Manifest m) {
        if (m.manifestVersion() != MANIFEST_VERSION_1) {
            throw new IllegalArgumentException("manifest_version must be " + MANIFEST_VERSION_1);
        }
        validatePluginKey(m.key());
        validateDisplayText("name", m.name(), 160);
        if (m.description() != null) {
            if (utf8Len(m.description()) > 2000) {
                throw new IllegalArgumentException("description exceeds 2000 bytes");
            }
            if (m.description().indexOf('\r') >= 0) {
                throw new IllegalArgumentException("description must not contain carriage returns");
            }
        }
        if (utf8Len(m.version()) > MAX_VERSION_LENGTH) {
            throw new IllegalArgumentException("version exceeds " + MAX_VERSION_LENGTH + " bytes");
        }
        if (!SEMVER.matcher(m.version()).matches()) {
            throw new IllegalArgumentException("version must be semantic versioning, got \"" + m.version() + "\"");
        }
        validateDisplayText("author.name", m.author().name(), 160);
        if (m.author().url() != null && !m.author().url().isEmpty()) {
            validateHttpsUrl("author.url", m.author().url());
        }
        if (m.icon() != null && !m.icon().isEmpty()) {
            validateRelativePath("icon", m.icon());
        }
        validateScopes(m.scopes());
        validateConfig(m.configFields());
        validateContributions(m);
    }

    public static void validateScope(String scope) {
        if (scope == null) {
            throw new IllegalArgumentException("unsupported scope \"\"");
        }
        if (FIXED_SCOPES.contains(scope)) {
            return;
        }
        if (scope.startsWith(SCOPE_NET_PREFIX)) {
            String domain = scope.substring(SCOPE_NET_PREFIX.length());
            if (utf8Len(domain) > 253 || !NET_DOMAIN.matcher(domain).matches()) {
                throw new IllegalArgumentException("net scope has an invalid domain \"" + domain + "\"");
            }
            return;
        }
        throw new IllegalArgumentException("unsupported scope \"" + scope + "\"");
    }

    public static List<String> netDomains(List<String> scopes) {
        if (scopes == null || scopes.isEmpty()) {
            return List.of();
        }
        List<String> domains = new ArrayList<>();
        for (String scope : scopes) {
            if (scope != null && scope.startsWith(SCOPE_NET_PREFIX)) {
                domains.add(scope.substring(SCOPE_NET_PREFIX.length()));
            }
        }
        return List.copyOf(domains);
    }

    private static void validateScopes(List<String> scopes) {
        if (scopes == null || scopes.isEmpty()) {
            throw new IllegalArgumentException("scopes must not be empty");
        }
        if (scopes.size() > 64) {
            throw new IllegalArgumentException("scopes must not exceed 64 entries");
        }
        Set<String> seen = new LinkedHashSet<>();
        for (int i = 0; i < scopes.size(); i++) {
            String scope = scopes.get(i);
            if (!seen.add(scope)) {
                throw new IllegalArgumentException("scopes contains duplicate value \"" + scope + "\"");
            }
            try {
                validateScope(scope);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("scopes[" + i + "]: " + e.getMessage(), e);
            }
        }
    }

    private static void validateConfig(List<ConfigField> fields) {
        if (fields.size() > 32) {
            throw new IllegalArgumentException("config must not exceed 32 fields");
        }
        for (ConfigField field : fields) {
            if (!CONTRIBUTION_KEY.matcher(field.key()).matches()) {
                throw new IllegalArgumentException("config contains invalid field name \"" + field.key() + "\"");
            }
            String label = "config." + field.key();
            switch (field.type()) {
                case CONFIG_STRING, CONFIG_NUMBER, CONFIG_BOOL, CONFIG_SECRET -> {
                    if (field.options() != null && !field.options().isEmpty()) {
                        throw new IllegalArgumentException(label + ".options is only valid for enum fields");
                    }
                    if (field.multiline() && !CONFIG_STRING.equals(field.type())) {
                        throw new IllegalArgumentException(label + ".multiline is only valid for string fields");
                    }
                }
                case CONFIG_ENUM -> {
                    if (field.options() == null || field.options().isEmpty()) {
                        throw new IllegalArgumentException(label + ".options must not be empty for enum fields");
                    }
                    if (field.options().size() > 64) {
                        throw new IllegalArgumentException(label + ".options must not exceed 64 entries");
                    }
                    Set<String> optSeen = new LinkedHashSet<>();
                    for (String opt : field.options()) {
                        validateDisplayText(label + ".options", opt, 160);
                        if (!optSeen.add(opt)) {
                            throw new IllegalArgumentException(
                                    label + ".options contains duplicate value \"" + opt + "\"");
                        }
                    }
                    if (field.multiline()) {
                        throw new IllegalArgumentException(label + ".multiline is only valid for string fields");
                    }
                }
                default -> throw new IllegalArgumentException(
                        label + ".type is unsupported: \"" + field.type() + "\"");
            }
            validateDisplayText(label + ".label", field.label(), 160);
            if (field.description() != null && utf8Len(field.description()) > 500) {
                throw new IllegalArgumentException(label + ".description exceeds 500 bytes");
            }
            if (field.placeholder() != null && utf8Len(field.placeholder()) > 160) {
                throw new IllegalArgumentException(label + ".placeholder exceeds 160 bytes");
            }
        }
    }

    private static void validateContributions(Manifest m) {
        List<Surface> surfaces = m.contributes().surfaces() == null ? List.of() : m.contributes().surfaces();
        List<Hook> hooks = m.contributes().hooks() == null ? List.of() : m.contributes().hooks();
        List<Resource> resources = m.contributes().resources() == null ? List.of() : m.contributes().resources();

        int total = surfaces.size() + hooks.size() + resources.size();
        if (total == 0) {
            throw new IllegalArgumentException("contributes must declare at least one surface, hook, or resource");
        }
        if (total > 64) {
            throw new IllegalArgumentException("contributes must not exceed 64 entries");
        }

        Set<String> surfaceKeys = new LinkedHashSet<>();
        for (int i = 0; i < surfaces.size(); i++) {
            Surface s = surfaces.get(i);
            String field = "contributes.surfaces[" + i + "]";
            if (!CONTRIBUTION_KEY.matcher(s.key()).matches()) {
                throw new IllegalArgumentException(field + ".key is invalid");
            }
            if (!surfaceKeys.add(s.key())) {
                throw new IllegalArgumentException("duplicate surface key \"" + s.key() + "\"");
            }
            switch (s.type()) {
                case SURFACE_ISSUE_PANEL, SURFACE_SIDEBAR_PANEL, SURFACE_MODAL -> {}
                default -> throw new IllegalArgumentException(
                        field + ".type is unsupported: \"" + s.type() + "\"");
            }
            validateDisplayText(field + ".name", s.name(), 160);
            validateRelativePath(field + ".entry", s.entry());
            if (!s.entry().endsWith(".js") && !s.entry().endsWith(".mjs")) {
                throw new IllegalArgumentException(
                        field + ".entry must be a .js or .mjs script; the host renders the surface document itself");
            }
            if (s.platforms() != null) {
                Set<String> seenPlatforms = new LinkedHashSet<>();
                for (String p : s.platforms()) {
                    if (!"web".equals(p) && !"desktop".equals(p)) {
                        throw new IllegalArgumentException(
                                field + ".platforms contains unsupported platform \"" + p + "\"");
                    }
                    if (!seenPlatforms.add(p)) {
                        throw new IllegalArgumentException(
                                field + ".platforms contains duplicate platform \"" + p + "\"");
                    }
                }
            }
        }

        List<String> allowedNetDomains = netDomains(m.scopes());
        Set<String> hookKeys = new LinkedHashSet<>();
        for (int i = 0; i < hooks.size(); i++) {
            Hook h = hooks.get(i);
            String field = "contributes.hooks[" + i + "]";
            if (!CONTRIBUTION_KEY.matcher(h.key()).matches()) {
                throw new IllegalArgumentException(field + ".key is invalid");
            }
            if (!hookKeys.add(h.key())) {
                throw new IllegalArgumentException("duplicate hook key \"" + h.key() + "\"");
            }
            validateDisplayText(field + ".name", h.name(), 160);
            if (h.description() == null || h.description().isBlank() || utf8Len(h.description()) > 2000) {
                throw new IllegalArgumentException(
                        field + ".description must be non-empty and at most 2000 bytes");
            }
            if (h.inputSchema() != null) {
                if (!h.inputSchema().isObject()) {
                    throw new IllegalArgumentException(field + ".input_schema must be a JSON object");
                }
                if (!"object".equals(h.inputSchema().path("type").asText(""))) {
                    throw new IllegalArgumentException(field + ".input_schema.type must be object");
                }
            }
            if (h.triggers() == null || h.triggers().isEmpty()) {
                throw new IllegalArgumentException(field + ".triggers must not be empty");
            }
            Set<String> triggerSeen = new LinkedHashSet<>();
            for (String trigger : h.triggers()) {
                switch (trigger) {
                    case TRIGGER_UI, TRIGGER_MANUAL, TRIGGER_AGENT, TRIGGER_EVENT, TRIGGER_SCHEDULE -> {}
                    default -> throw new IllegalArgumentException(
                            field + ".triggers contains unsupported trigger \"" + trigger + "\"");
                }
                if (!triggerSeen.add(trigger)) {
                    throw new IllegalArgumentException(
                            field + ".triggers contains duplicate trigger \"" + trigger + "\"");
                }
            }
            if (triggerSeen.contains(TRIGGER_EVENT)) {
                if (h.events() == null || h.events().isEmpty()) {
                    throw new IllegalArgumentException(
                            field + ".events must not be empty when the event trigger is declared");
                }
                Set<String> eventSeen = new LinkedHashSet<>();
                for (String ev : h.events()) {
                    String requiredScope = EVENT_READ_SCOPE.get(ev);
                    if (requiredScope == null) {
                        throw new IllegalArgumentException(
                                field + ".events contains unsupported event \"" + ev + "\"");
                    }
                    if (!eventSeen.add(ev)) {
                        throw new IllegalArgumentException(
                                field + ".events contains duplicate event \"" + ev + "\"");
                    }
                    if (!m.scopes().contains(requiredScope)) {
                        throw new IllegalArgumentException(
                                field + ".events subscribes to \"" + ev
                                        + "\", which delivers content requiring the " + requiredScope + " scope");
                    }
                }
            } else if (h.events() != null && !h.events().isEmpty()) {
                throw new IllegalArgumentException(field + ".events requires the event trigger");
            }

            if (triggerSeen.contains(TRIGGER_SCHEDULE)) {
                if (h.schedule() == null) {
                    throw new IllegalArgumentException(
                            field + ".schedule is required when the schedule trigger is declared");
                }
                if (h.transport() == null || !TRANSPORT_HTTP.equals(h.transport().type())) {
                    throw new IllegalArgumentException(
                            field + ".schedule only supports the http transport");
                }
                PluginCronSchedule.validateHookSchedule(
                        field + ".schedule", h.schedule().cron(), h.schedule().timezone());
            } else if (h.schedule() != null) {
                throw new IllegalArgumentException(field + ".schedule requires the schedule trigger");
            }

            validateHookTransport(field, h.transport(), allowedNetDomains);
            if (h.timeoutMs() != 0 && (h.timeoutMs() < 100 || h.timeoutMs() > 30000)) {
                throw new IllegalArgumentException(field + ".timeout_ms must be between 100 and 30000");
            }
        }

        Set<String> resourceKeys = new LinkedHashSet<>();
        for (int i = 0; i < resources.size(); i++) {
            Resource r = resources.get(i);
            String field = "contributes.resources[" + i + "]";
            if (!RESOURCE_SKILL.equals(r.type())) {
                throw new IllegalArgumentException(field + ".type is unsupported: \"" + r.type() + "\"");
            }
            if (!CONTRIBUTION_KEY.matcher(r.key()).matches()) {
                throw new IllegalArgumentException(field + ".key is invalid");
            }
            if (!resourceKeys.add(r.key())) {
                throw new IllegalArgumentException("duplicate resource key \"" + r.key() + "\"");
            }
            validateRelativePath(field + ".entry", r.entry());
            String want = "skills/" + r.key() + "/SKILL.md";
            if (!want.equals(r.entry())) {
                throw new IllegalArgumentException(field + ".entry must be \"" + want + "\"");
            }
        }
    }

    private static void validateHookTransport(String field, HookTransport transport, List<String> netDomains) {
        if (transport == null) {
            throw new IllegalArgumentException(field + ".transport is required");
        }
        switch (transport.type()) {
            case TRANSPORT_HTTP, TRANSPORT_MCP -> {}
            default -> throw new IllegalArgumentException(
                    field + ".transport.type is unsupported: \"" + transport.type() + "\"");
        }
        URI parsed = validateHttpsUrl(field + ".transport.url", transport.url());
        String host = parsed.getHost().toLowerCase(Locale.ROOT);
        if (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        if (!netDomains.contains(host)) {
            throw new IllegalArgumentException(
                    field + ".transport.url host \"" + host + "\" is not covered by a net: scope");
        }
    }

    private static void validatePluginKey(String key) {
        if (key == null || utf8Len(key) > 255) {
            throw new IllegalArgumentException("key exceeds 255 bytes");
        }
        String[] segments = key.split("\\.", -1);
        if (segments.length < 2) {
            throw new IllegalArgumentException("key must use a reverse-DNS namespace");
        }
        for (String seg : segments) {
            if (!PLUGIN_KEY_SEGMENT.matcher(seg).matches()) {
                throw new IllegalArgumentException("key contains invalid segment \"" + seg + "\"");
            }
        }
    }

    private static void validateDisplayText(String field, String value, int maxBytes) {
        if (value == null || value.isEmpty() || !value.equals(value.strip())) {
            throw new IllegalArgumentException(field + " must be non-empty without surrounding whitespace");
        }
        if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
            throw new IllegalArgumentException(field + " must be single-line");
        }
        if (utf8Len(value) > maxBytes) {
            throw new IllegalArgumentException(field + " exceeds " + maxBytes + " bytes");
        }
    }

    private static void validateRelativePath(String field, String value) {
        if (value == null || value.isEmpty() || utf8Len(value) > 1024) {
            throw new IllegalArgumentException(field + " must be a relative path of at most 1024 bytes");
        }
        // Check traversal segments before regex so "../../etc/passwd" names "path traversal" when appropriate.
        for (String seg : value.split("/", -1)) {
            if (".".equals(seg) || "..".equals(seg)) {
                throw new IllegalArgumentException(field + " must not contain path traversal");
            }
        }
        if (!RELATIVE_PATH.matcher(value).matches()) {
            throw new IllegalArgumentException(
                    field + " must be a relative path without protocol, leading slash, or traversal");
        }
    }

    private static URI validateHttpsUrl(String field, String value) {
        if (value == null || utf8Len(value) > 2048) {
            throw new IllegalArgumentException(field + " exceeds 2048 bytes");
        }
        URI parsed;
        try {
            parsed = URI.create(value.strip());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(field + " must be a plain HTTPS URL", e);
        }
        if (!"https".equals(parsed.getScheme())
                || parsed.getHost() == null
                || parsed.getHost().isEmpty()
                || parsed.getRawUserInfo() != null
                || parsed.getRawFragment() != null) {
            throw new IllegalArgumentException(field + " must be a plain HTTPS URL");
        }
        return parsed;
    }

    private static int utf8Len(String s) {
        return s == null ? 0 : s.getBytes(StandardCharsets.UTF_8).length;
    }

    // =========================================================================
    // Bundle Parsing (.zip archive and local directory) & Digest
    // =========================================================================

    @FunctionalInterface
    public interface DirEntryReader {
        /**
         * Reads {@code entry} relative to the plugin directory; returns {@code null} when missing.
         */
        byte[] read(String entry);
    }

    public static Bundle parseBundle(byte[] archive) {
        if (archive == null || archive.length == 0) {
            throw new IllegalArgumentException("plugin package is empty");
        }
        if (archive.length > MAX_BUNDLE_SIZE) {
            throw new IllegalArgumentException("plugin package exceeds " + MAX_BUNDLE_SIZE + " bytes");
        }
        List<CentralDirEntry> centralEntries = inspectZipCentralDirectory(archive);
        if (centralEntries.size() > MAX_BUNDLE_ENTRIES) {
            throw new IllegalArgumentException("plugin package contains more than " + MAX_BUNDLE_ENTRIES + " entries");
        }

        List<String> filePaths = new ArrayList<>();
        for (CentralDirEntry entry : centralEntries) {
            String name = entry.name();
            if (name.endsWith("/")) {
                continue;
            }
            if (entry.symlink()) {
                throw new IllegalArgumentException("plugin package must not contain symlinks (\"" + name + "\")");
            }
            if (name.indexOf('\\') >= 0) {
                throw new IllegalArgumentException(
                        "plugin package entry \"" + name + "\" must use forward slashes");
            }
            if (name.startsWith("/") || !name.equals(posixClean(name)) || name.startsWith("../")) {
                throw new IllegalArgumentException(
                        "plugin package entry \"" + name + "\" must be a plain relative path");
            }
            filePaths.add(name);
        }

        String prefix = manifestPrefix(filePaths);
        Map<String, byte[]> extracted = readSelectedZipEntries(archive, centralEntries, prefix);

        int[] runningTotal = {0};
        return buildBundle(entry -> {
            String target = prefix + entry;
            if (!extracted.containsKey(target)) {
                return null;
            }
            byte[] bytes = extracted.get(target);
            runningTotal[0] += bytes.length;
            if (runningTotal[0] > MAX_BUNDLE_TOTAL_SIZE) {
                throw new IllegalArgumentException(
                        "plugin package files exceed " + MAX_BUNDLE_TOTAL_SIZE + " bytes");
            }
            return bytes;
        }, prefix);
    }

    public static Bundle parseBundleFromDir(DirEntryReader reader) {
        int[] runningTotal = {0};
        return buildBundle(entry -> {
            byte[] content = reader.read(entry);
            if (content == null) {
                return null;
            }
            if (content.length > MAX_BUNDLE_FILE_SIZE) {
                throw new IllegalArgumentException(
                        "plugin file \"" + entry + "\" exceeds " + MAX_BUNDLE_FILE_SIZE + " bytes");
            }
            runningTotal[0] += content.length;
            if (runningTotal[0] > MAX_BUNDLE_TOTAL_SIZE) {
                throw new IllegalArgumentException(
                        "plugin package files exceed " + MAX_BUNDLE_TOTAL_SIZE + " bytes");
            }
            return content;
        }, "");
    }

    private static Bundle buildBundle(DirEntryReader open, String prefix) {
        byte[] rawManifest = open.read(MANIFEST_FILENAME);
        if (rawManifest == null) {
            String missing = prefix.isEmpty() ? MANIFEST_FILENAME : prefix + MANIFEST_FILENAME;
            throw new IllegalArgumentException("plugin package must contain " + missing);
        }
        ParsedManifest parsed = parseManifest(rawManifest);
        Manifest manifest = parsed.manifest();

        Map<String, BundleFile> collected = new LinkedHashMap<>();
        java.util.function.Function<String, byte[]> collect = entry -> {
            BundleFile existing = collected.get(entry);
            if (existing != null) {
                return existing.content();
            }
            byte[] content = open.read(entry);
            if (content == null) {
                throw new IllegalArgumentException(
                        "plugin package is missing \"" + entry + "\", which the manifest declares");
            }
            if (content.length > MAX_BUNDLE_FILE_SIZE) {
                throw new IllegalArgumentException(
                        "plugin file \"" + entry + "\" exceeds " + MAX_BUNDLE_FILE_SIZE + " bytes");
            }
            collected.put(entry, new BundleFile(entry, content));
            return content;
        };

        if (manifest.contributes().surfaces() != null) {
            for (Surface surface : manifest.contributes().surfaces()) {
                byte[] content = collect.apply(surface.entry());
                SurfaceScriptValidator.validate(surface.entry(), content);
            }
        }
        if (manifest.contributes().resources() != null) {
            for (Resource resource : manifest.contributes().resources()) {
                byte[] content = collect.apply(resource.entry());
                validateSkillFile(resource.entry(), content);
            }
        }
        if (manifest.icon() != null && !manifest.icon().isEmpty()) {
            byte[] content = collect.apply(manifest.icon());
            if (content.length == 0) {
                throw new IllegalArgumentException("plugin icon \"" + manifest.icon() + "\" is empty");
            }
        }

        List<BundleFile> sorted = new ArrayList<>(collected.values());
        sorted.sort(Comparator.comparing(BundleFile::path));
        return new Bundle(manifest, parsed.canonicalBytes(), List.copyOf(sorted));
    }

    private static void validateSkillFile(String entry, byte[] content) {
        String text = SurfaceScriptValidator.decodeStrictUtf8(
                content, "skill resource \"" + entry + "\" must be UTF-8 text");
        if (text.isBlank()) {
            throw new IllegalArgumentException("skill resource \"" + entry + "\" is empty");
        }
        if (content.length > MAX_SKILL_BYTES) {
            throw new IllegalArgumentException(
                    "skill resource \"" + entry + "\" exceeds " + MAX_SKILL_BYTES + " bytes");
        }
    }

    /**
     * Computes the deterministic bundle SHA-256 hex digest matching Go's {@code service.BundleDigest}.
     */
    public static String bundleDigest(Bundle bundle) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(bundle.canonicalBytes());
            for (BundleFile file : bundle.files()) {
                String header = "\n" + file.path() + "\n" + file.content().length + "\n";
                md.update(header.getBytes(StandardCharsets.UTF_8));
                md.update(file.content());
            }
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static String manifestPrefix(List<String> paths) {
        Set<String> candidates = new LinkedHashSet<>();
        for (String name : paths) {
            if (MANIFEST_FILENAME.equals(name)) {
                return "";
            }
            int slash = name.lastIndexOf('/');
            if (slash >= 0 && MANIFEST_FILENAME.equals(name.substring(slash + 1))) {
                candidates.add(name.substring(0, slash + 1));
            }
        }
        if (candidates.isEmpty()) {
            throw new IllegalArgumentException("plugin package must contain " + MANIFEST_FILENAME);
        }
        if (candidates.size() == 1) {
            String dir = candidates.iterator().next();
            String stripped = dir.endsWith("/") ? dir.substring(0, dir.length() - 1) : dir;
            if (stripped.indexOf('/') >= 0) {
                throw new IllegalArgumentException(
                        MANIFEST_FILENAME + " must be at the root of the package, or one directory below it");
            }
            return dir;
        }
        throw new IllegalArgumentException("plugin package contains more than one " + MANIFEST_FILENAME);
    }

    private static String posixClean(String input) {
        if (input == null || input.isEmpty()) {
            return ".";
        }
        boolean abs = input.startsWith("/");
        ArrayDeque<String> stack = new ArrayDeque<>();
        for (String seg : input.split("/")) {
            if (seg.isEmpty() || ".".equals(seg)) {
                continue;
            }
            if ("..".equals(seg)) {
                if (!stack.isEmpty() && !"..".equals(stack.peekLast())) {
                    stack.pollLast();
                } else if (!abs) {
                    stack.addLast("..");
                }
            } else {
                stack.addLast(seg);
            }
        }
        String joined = String.join("/", stack);
        if (abs) {
            return "/" + joined;
        }
        return joined.isEmpty() ? "." : joined;
    }

    private record CentralDirEntry(String name, long uncompressedSize, boolean symlink) {}

    private static List<CentralDirEntry> inspectZipCentralDirectory(byte[] archive) {
        if (archive.length < 22
                || archive[0] != 'P'
                || archive[1] != 'K') {
            throw new IllegalArgumentException("plugin package must be a zip archive: missing PK signature");
        }
        ByteBuffer buf = ByteBuffer.wrap(archive).order(ByteOrder.LITTLE_ENDIAN);
        int eocdOffset = -1;
        int minOffset = Math.max(0, archive.length - 65557);
        for (int pos = archive.length - 22; pos >= minOffset; pos--) {
            if (buf.getInt(pos) == 0x06054b50) {
                int commentLen = Short.toUnsignedInt(buf.getShort(pos + 20));
                if (pos + 22 + commentLen == archive.length) {
                    eocdOffset = pos;
                    break;
                }
            }
        }
        if (eocdOffset < 0) {
            throw new IllegalArgumentException("plugin package must be a zip archive: missing central directory");
        }
        int entryCount = Short.toUnsignedInt(buf.getShort(eocdOffset + 10));
        int cdOffset = buf.getInt(eocdOffset + 16);
        if (cdOffset < 0 || cdOffset > eocdOffset) {
            throw new IllegalArgumentException("plugin package must be a zip archive: invalid central directory");
        }

        List<CentralDirEntry> list = new ArrayList<>(Math.min(entryCount, MAX_BUNDLE_ENTRIES + 1));
        int cursor = cdOffset;
        for (int i = 0; i < entryCount; i++) {
            if (cursor + 46 > eocdOffset || buf.getInt(cursor) != 0x02014b50) {
                throw new IllegalArgumentException("plugin package must be a zip archive: corrupt central directory");
            }
            long uncompressed = Integer.toUnsignedLong(buf.getInt(cursor + 24));
            int nameLen = Short.toUnsignedInt(buf.getShort(cursor + 28));
            int extraLen = Short.toUnsignedInt(buf.getShort(cursor + 30));
            int commentLen = Short.toUnsignedInt(buf.getShort(cursor + 32));
            int extAttrs = buf.getInt(cursor + 38);
            if (cursor + 46 + nameLen + extraLen + commentLen > eocdOffset) {
                throw new IllegalArgumentException("plugin package must be a zip archive: truncated entry header");
            }
            String name = new String(archive, cursor + 46, nameLen, StandardCharsets.UTF_8);
            int unixMode = (extAttrs >>> 16) & 0xFFFF;
            boolean isSymlink = (unixMode & 0170000) == 0120000;
            list.add(new CentralDirEntry(name, uncompressed, isSymlink));
            cursor += 46 + nameLen + extraLen + commentLen;
        }
        return list;
    }

    private static Map<String, byte[]> readSelectedZipEntries(
            byte[] archive, List<CentralDirEntry> centralEntries, String prefix) {
        // First read the manifest alone so we only decompress files the manifest actually references!
        String manifestEntryName = prefix + MANIFEST_FILENAME;
        byte[] manifestBytes = readSingleZipEntry(archive, manifestEntryName);
        if (manifestBytes == null) {
            throw new IllegalArgumentException("plugin package must contain " + manifestEntryName);
        }
        ParsedManifest parsed = parseManifest(manifestBytes);
        Manifest m = parsed.manifest();
        Set<String> needed = new LinkedHashSet<>();
        needed.add(manifestEntryName);
        if (m.contributes().surfaces() != null) {
            for (Surface s : m.contributes().surfaces()) {
                needed.add(prefix + s.entry());
            }
        }
        if (m.contributes().resources() != null) {
            for (Resource r : m.contributes().resources()) {
                needed.add(prefix + r.entry());
            }
        }
        if (m.icon() != null && !m.icon().isEmpty()) {
            needed.add(prefix + m.icon());
        }

        for (CentralDirEntry cde : centralEntries) {
            if (needed.contains(cde.name()) && cde.uncompressedSize() > MAX_BUNDLE_FILE_SIZE) {
                throw new IllegalArgumentException(
                        "plugin file \"" + cde.name() + "\" exceeds " + MAX_BUNDLE_FILE_SIZE + " bytes");
            }
        }

        Map<String, byte[]> extracted = new LinkedHashMap<>();
        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(archive), StandardCharsets.UTF_8)) {
            ZipEntry ze;
            while ((ze = zis.getNextEntry()) != null) {
                String name = ze.getName();
                if (!needed.contains(name) || extracted.containsKey(name)) {
                    continue;
                }
                extracted.put(name, readBoundedEntry(zis, name, MAX_BUNDLE_FILE_SIZE));
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("plugin package must be a zip archive: " + e.getMessage(), e);
        }
        return extracted;
    }

    private static byte[] readSingleZipEntry(byte[] archive, String targetName) {
        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(archive), StandardCharsets.UTF_8)) {
            ZipEntry ze;
            while ((ze = zis.getNextEntry()) != null) {
                if (targetName.equals(ze.getName())) {
                    return readBoundedEntry(zis, targetName, MAX_BUNDLE_FILE_SIZE);
                }
            }
            return null;
        } catch (IOException e) {
            throw new IllegalArgumentException("plugin package must be a zip archive: " + e.getMessage(), e);
        }
    }

    private static byte[] readBoundedEntry(ZipInputStream zis, String name, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int total = 0;
        int n;
        while ((n = zis.read(buf)) >= 0) {
            total += n;
            if (total > maxBytes) {
                throw new IllegalArgumentException("plugin file \"" + name + "\" exceeds " + maxBytes + " bytes");
            }
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }
}
