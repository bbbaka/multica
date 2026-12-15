package ai.multica.server.config;

import org.springframework.core.env.Environment;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.error.YAMLException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/** Anonymous public configuration and server-side checks with explicit request targeting. */
public final class PublicFeatureFlags {
    private static final Map<String, Boolean> DEFAULTS = Map.of(
            "billing_workspace_subscriptions", false,
            "composio_mcp_apps", false,
            "dashboard_history_365d", true,
            "plugins_v1", false);

    private PublicFeatureFlags() {}

    // The issue description flag is server-only. Do not include it in the public config response.
    public static boolean issueDescriptionLive(Environment env) throws IOException {
        return feature(env, "issue_description_live");
    }

    public static boolean composioMcpApps(Environment env) throws IOException {
        return feature(env, "composio_mcp_apps");
    }

    public static boolean billingWorkspaceSubscriptions(Environment env) throws IOException {
        return feature(env, "billing_workspace_subscriptions");
    }

    public static boolean pluginsV1(Environment env) throws IOException {
        return feature(env, "plugins_v1");
    }

    // Only the sync handlers use this server-side switch. Anonymous clients never see it in /api/config.
    public static boolean localSearchIndex(Environment env, UUID user, UUID workspace) throws IOException {
        String key = "local_search_index";
        String override = env.getProperty("FF_LOCAL_SEARCH_INDEX");
        if (override != null) {
            return enabled(key, override, user.toString());
        }
        return readRules(env.getProperty("MULTICA_FEATURE_FLAGS_FILE", "").strip(),
                Map.of("user_id", user.toString(), "workspace_id", workspace.toString())).getOrDefault(key, true);
    }

    private static boolean feature(Environment env, String key) throws IOException {
        String override = env.getProperty("FF_" + key.toUpperCase(Locale.ROOT));
        if (override != null) {
            return enabled(key, override);
        }
        return readRules(env.getProperty("MULTICA_FEATURE_FLAGS_FILE", "").strip())
                .getOrDefault(key, false);
    }

    static Map<String, Boolean> load(Map<String, String> env, boolean validDeployment) throws IOException {
        var rules = readRules(env.getOrDefault("MULTICA_FEATURE_FLAGS_FILE", "").strip());
        var flags = new TreeMap<String, Boolean>();
        DEFAULTS.forEach((key, fallback) -> {
            String override = env.get("FF_" + key.toUpperCase(Locale.ROOT));
            flags.put(key, override == null ? rules.getOrDefault(key, fallback) : enabled(key, override));
        });
        // Retired switches remain enabled for installed clients, even with stale overrides.
        flags.put("agents_agent_builder", true);
        flags.put("agents_skill_toggles", true);
        flags.put("settings_resource_labels", true);
        flags.put("project_workflows_v1", true);
        flags.put("docs_v1", true);
        boolean selfHosted = env.getOrDefault("MULTICA_CLOUD_URL", "").isBlank();
        flags.put("workspace_guests", selfHosted || (validDeployment && flags.get("billing_workspace_subscriptions")));
        return Collections.unmodifiableMap(flags);
    }

    private static boolean enabled(String key, String raw) {
        return enabled(key, raw, "");
    }

    private static boolean enabled(String key, String raw, String identifier) {
        String value = raw.strip();
        if (value.endsWith("%")) {
            try {
                int percent = Integer.parseInt(value.substring(0, value.length() - 1).strip());
                return percent <= 100 && bucket(key, identifier) < percent;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "", "false", "off", "0", "no" -> false;
            default -> true; // Includes non-empty experiment variant names.
        };
    }

    private static Map<String, Boolean> readRules(String path) throws IOException {
        return readRules(path, Map.of());
    }

    private static String identifier(Map<String, String> context, Object by) {
        return context.getOrDefault(by == null || by.toString().isEmpty() ? "user_id" : by.toString(), "");
    }

    private static boolean matches(Map<?, ?> rule, String kind, Map<String, String> context) {
        String id = identifier(context, rule.get(kind + "_by"));
        return !id.isEmpty() && rule.get(kind) instanceof List<?> ids && ids.contains(id);
    }

    private static Map<String, Boolean> readRules(String path, Map<String, String> context) throws IOException {
        if (path.isEmpty()) {
            return Map.of();
        }
        var options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        var yaml = new Yaml(new SafeConstructor(options));
        try (var input = Files.newInputStream(Path.of(path))) {
            Object data = yaml.load(input);
            var rules = new HashMap<String, Boolean>();
            for (var entry : mapping(data).entrySet()) {
                String key = entry.getKey().toString();
                Map<?, ?> rule = mapping(entry.getValue());
                Object fallback = rule.get("default");
                if (fallback != null && !(fallback instanceof Boolean)) {
                    throw new IllegalArgumentException("Expected a boolean feature flag default");
                }
                if (matches(rule, "deny", context)) {
                    rules.put(key, false);
                    continue;
                }
                if (matches(rule, "allow", context)) {
                    rules.put(key, true);
                    continue;
                }
                if (rule.get("percent") == null) {
                    rules.put(key, Boolean.TRUE.equals(fallback));
                    continue;
                }
                var rollout = mapping(rule.get("percent"));
                Object percent = rollout.get("percent");
                if (percent != null && !(percent instanceof Integer) && !(percent instanceof Long)) {
                    throw new IllegalArgumentException("Expected an integer feature flag percentage");
                }
                String id = identifier(context, rollout.get("by"));
                rules.put(key, percent != null && bucket(key, id) < ((Number) percent).longValue());
            }
            return rules;
        } catch (YAMLException e) {
            throw new IllegalArgumentException("Invalid MULTICA_FEATURE_FLAGS_FILE", e);
        }
    }

    private static Map<?, ?> mapping(Object value) {
        if (value == null) {
            return Map.of();
        }
        if (value instanceof Map<?, ?> map) {
            return map;
        }
        throw new IllegalArgumentException("Expected a mapping in MULTICA_FEATURE_FLAGS_FILE");
    }

    // Go hashes key + NUL + identifier using FNV-1a. The anonymous identifier is empty.
    private static int bucket(String key, String identifier) {
        int hash = 0x811c9dc5;
        for (byte b : (key + '\0' + identifier).getBytes(StandardCharsets.UTF_8)) {
            hash = (hash ^ Byte.toUnsignedInt(b)) * 0x01000193;
        }
        return Integer.remainderUnsigned(hash, 100);
    }
}
