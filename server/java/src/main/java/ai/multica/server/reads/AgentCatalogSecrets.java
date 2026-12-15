package ai.multica.server.reads;

import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.crypto.DataKeyException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class AgentCatalogSecrets {
    private static final Logger LOG = LoggerFactory.getLogger(AgentCatalogSecrets.class);
    private static final Set<String> NAMES = Set.of("key", "apikey", "token", "secret", "password", "passwd",
            "pwd", "credential", "credentials", "auth", "authorization", "bearer", "cookie", "pat");
    private static final Pattern ENV_NAME = Pattern.compile("[A-Z][A-Z0-9_]*");
    private static final Pattern VALUE = Pattern.compile(
            "sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}"
            + "|glpat-[A-Za-z0-9_-]{16,}|xox[abposr]-[A-Za-z0-9-]{10,}|xapp-[A-Za-z0-9-]{10,}"
            + "|(?:AKIA|ASIA)[A-Z0-9]{16}$|AIza[0-9A-Za-z_-]{35}$|ya29\\.[0-9A-Za-z_-]{20,}"
            + "|eyJ[A-Za-z0-9_-]{10,}\\.[A-Za-z0-9_-]{10,}\\.[A-Za-z0-9_-]{10,}|mul_[A-Za-z0-9]{20,}");

    private AgentCatalogSecrets() {}

    static void populate(ObjectMapper json, AgentSecretCodec codec, ResultSet rs, ObjectNode out,
                         boolean redact, boolean apps, boolean owner) throws SQLException {
        UUID workspaceId = rs.getObject("workspace_id", UUID.class);
        String agentId = rs.getString("id");

        var runtime = read(json, rs.getString("runtime_config"));
        if (runtime == null || runtime.isNull()) {
            runtime = json.createObjectNode();
        }
        if (runtime.path("gateway") instanceof ObjectNode gateway && gateway.path("token").isTextual()
                && !gateway.path("token").asText().isEmpty()) {
            gateway.put("token", "***");
        }
        out.set("runtime_config", runtime);

        String rawEnv = open(codec, AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, workspaceId, agentId,
                rs.getString("custom_env"), rs.getBytes("custom_env_sealed"));
        var env = read(json, rawEnv);
        int count = 0;
        if (env != null && env.isObject()) {
            count = env.size();
            for (var value : env) {
                if (!value.isTextual() && !value.isNull()) {
                    count = 0;
                    break;
                }
            }
        }
        out.put("custom_env_key_count", count).put("has_custom_env", count > 0);

        String rawArgs = open(codec, AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS, workspaceId, agentId,
                rs.getString("custom_args"), rs.getBytes("custom_args_sealed"));
        var args = read(json, rawArgs);
        var list = out.putArray("custom_args");
        if (args != null && args.isArray()) {
            for (var value : args) {
                list.add(value.isTextual() ? value.textValue() : "");
            }
        }
        if (redact && mask(list)) {
            out.put("custom_args_redacted", true);
        }

        String rawMcp = open(codec, AgentSecretCodec.FIELD_AGENT_MCP_CONFIG, workspaceId, agentId,
                rs.getString("mcp_config"), rs.getBytes("mcp_config_sealed"));
        var mcp = read(json, rawMcp);
        out.set("mcp_config", redact ? null : mcp);
        out.put("mcp_config_redacted", redact && mcp != null);
        if (apps) {
            var toolkits = rs.getArray("composio_toolkit_allowlist");
            if (toolkits != null) {
                try {
                    var slugs = (String[]) toolkits.getArray();
                    if (!owner) {
                        out.put("composio_toolkit_allowlist_redacted", true);
                    } else if (slugs.length > 0) {
                        var allow = out.putArray("composio_toolkit_allowlist");
                        for (String slug : slugs) {
                            allow.add(slug);
                        }
                    }
                } finally {
                    toolkits.free();
                }
            }
        }
    }

    private static String open(AgentSecretCodec codec, String field, UUID workspaceId, String rowId,
                               String plainJson, byte[] sealed) {
        try {
            return (codec == null ? AgentSecretCodec.unconfigured() : codec)
                    .readString(field, workspaceId, plainJson, sealed);
        } catch (DataKeyException e) {
            LOG.error("agent secret: cannot open sealed value field={} row_id={} error={}", field, rowId, e.getMessage());
            return null;
        }
    }

    private static JsonNode read(ObjectMapper json, String raw) {
        try {
            return raw == null ? null : json.readTree(raw);
        } catch (JsonProcessingException ignored) {
            return null;
        }
    }

    static boolean mask(ArrayNode args) {
        boolean changed = false;
        boolean next = false;
        for (int i = 0; i < args.size(); i++) {
            String arg = args.get(i).textValue();
            boolean named = next;
            next = false;
            int equals = arg.indexOf('=');
            if (named && !arg.startsWith("-") && sensitive(arg, true)) {
                args.set(i, args.textNode("****"));
            } else if (equals > 0) {
                if (!sensitive(arg.substring(equals + 1), secretName(arg.substring(0, equals)))) {
                    continue;
                }
                args.set(i, args.textNode(arg.substring(0, equals + 1) + "****"));
            } else if (arg.startsWith("-")) {
                next = secretName(arg);
                continue;
            } else if (sensitive(arg, false)) {
                args.set(i, args.textNode("****"));
            } else {
                continue;
            }
            changed = true;
        }
        return changed;
    }

    private static boolean secretName(String name) {
        for (String word : name.toLowerCase(Locale.ROOT).split("[-_.]")) {
            if (NAMES.contains(word) || word.endsWith("apikey") || word.endsWith("token")
                    || word.endsWith("secret") || word.endsWith("password")) {
                return true;
            }
        }
        return false;
    }

    private static boolean sensitive(String raw, boolean named) {
        String value = raw.strip();
        int start = 0;
        int end = value.length();
        while (start < end && "\"'".indexOf(value.charAt(start)) >= 0) {
            start++;
        }
        while (start < end && "\"'".indexOf(value.charAt(end - 1)) >= 0) {
            end--;
        }
        value = value.substring(start, end);
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.startsWith("bearer ") || lower.startsWith("basic ") || lower.contains("authorization:")
                || VALUE.matcher(value).lookingAt()) {
            return true;
        }
        return named && value.getBytes(StandardCharsets.UTF_8).length >= 8 && !ENV_NAME.matcher(value).matches()
                && !value.startsWith("/") && !value.startsWith("./") && !value.startsWith("../")
                && !value.startsWith("~/") && !value.startsWith("$");
    }
}
