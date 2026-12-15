package ai.multica.server.plugins;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

/**
 * Shared HTTP error envelopes (App API JSON vs RFC 9457 {@code application/problem+json})
 * and {@code plugins_v1} feature flag evaluation.
 */
public final class ProblemResponses {
    public static final MediaType PROBLEM_JSON = MediaType.parseMediaType("application/problem+json");
    public static final String HUMAN_ACTOR_ONLY_MESSAGE =
            "only a person signed in to Multica can do this, not an agent run or machine token; "
                    + "ask the user to do it themselves in Multica";

    private static final ObjectMapper JSON = new ObjectMapper();

    private ProblemResponses() {}

    public record FieldError(String field, String code, String message) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public record Problem(
            String type,
            String title,
            int status,
            String code,
            String detail,
            String requestId,
            List<FieldError> errors,
            String error) {}

    public static String requestId(HttpServletRequest request) {
        if (request != null) {
            String header = request.getHeader("X-Request-Id");
            if (header != null && !header.isBlank()) {
                return header.strip();
            }
        }
        return UUID.randomUUID().toString();
    }

    public static String codeForStatus(int status) {
        return switch (status) {
            case 400 -> "invalid_request";
            case 401 -> "unauthorized";
            case 402 -> "payment_required";
            case 403 -> "forbidden";
            case 404 -> "not_found";
            case 409 -> "conflict";
            case 422 -> "incompatible";
            case 429 -> "rate_limited";
            case 507 -> "quota_exceeded";
            case 503 -> "service_unavailable";
            case 502 -> "upstream_unavailable";
            default -> "internal_error";
        };
    }

    public static String statusTitle(int status) {
        return switch (status) {
            case 400 -> "Bad Request";
            case 401 -> "Unauthorized";
            case 402 -> "Payment Required";
            case 403 -> "Forbidden";
            case 404 -> "Not Found";
            case 405 -> "Method Not Allowed";
            case 409 -> "Conflict";
            case 413 -> "Request Entity Too Large";
            case 422 -> "Unprocessable Entity";
            case 429 -> "Too Many Requests";
            case 500 -> "Internal Server Error";
            case 502 -> "Bad Gateway";
            case 503 -> "Service Unavailable";
            case 507 -> "Insufficient Storage";
            default -> {
                HttpStatus resolved = HttpStatus.resolve(status);
                yield resolved != null ? resolved.getReasonPhrase() : "Request failed";
            }
        };
    }

    public static ResponseEntity<Problem> problem(
            HttpServletRequest request, int status, String code, String detail) {
        return problem(request, status, code, detail, null, null);
    }

    public static ResponseEntity<Problem> problem(
            HttpServletRequest request,
            int status,
            String code,
            String detail,
            List<FieldError> errors,
            HttpHeaders extraHeaders) {
        String effectiveCode = (code == null || code.isEmpty()) ? codeForStatus(status) : code;
        String reqId = requestId(request);
        Problem body = new Problem(
                "urn:multica:problem:" + effectiveCode,
                statusTitle(status),
                status,
                effectiveCode,
                detail,
                reqId,
                errors == null || errors.isEmpty() ? null : errors,
                detail);
        var builder = ResponseEntity.status(status)
                .contentType(PROBLEM_JSON)
                .header("X-Request-Id", reqId);
        if (extraHeaders != null) {
            builder.headers(extraHeaders);
        }
        return builder.body(body);
    }

    public static ResponseEntity<Problem> fromPluginActionException(
            HttpServletRequest request, Throwable error, String fallbackMessage) {
        if (error instanceof PluginException pe) {
            return problem(request, pe.httpStatus(), pe.problemCode(), pe.userMessage());
        }
        return problem(request, 500, "internal_error", fallbackMessage);
    }

    public static ResponseEntity<Map<String, Object>> appError(int status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }

    public static ResponseEntity<Map<String, Object>> appErrorCode(int status, String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("error", message);
        return ResponseEntity.status(status).body(body);
    }

    public static ResponseEntity<Map<String, Object>> fromPluginAppException(
            Throwable error, String fallbackMessage) {
        if (error instanceof PluginException pe) {
            return appError(pe.httpStatus(), pe.userMessage());
        }
        return appError(500, fallbackMessage);
    }

    public static ResponseEntity<Map<String, Object>> appFeatureDisabled() {
        return appErrorCode(403, "plugin_api_disabled", "Plugin management is not enabled");
    }

    public static ResponseEntity<Problem> problemFeatureDisabled(HttpServletRequest request) {
        return problem(request, 403, "plugin_api_disabled", "Plugin management is not enabled");
    }

    /**
     * Evaluates the {@code plugins_v1} feature flag (default {@code false}), checking
     * {@code FF_PLUGINS_V1} first and then {@code MULTICA_FEATURE_FLAGS_FILE}.
     */
    public static boolean pluginsV1Enabled(Environment env, UUID userId, UUID workspaceId) {
        String override = propertyOrEnv(env, "FF_PLUGINS_V1");
        if (override != null) {
            return evalOverride("plugins_v1", override, userId == null ? "" : userId.toString());
        }
        String filePath = propertyOrEnv(env, "MULTICA_FEATURE_FLAGS_FILE");
        if (filePath == null || filePath.isBlank()) {
            return false;
        }
        Path path = Path.of(filePath.strip());
        if (!Files.exists(path)) {
            return false;
        }
        try {
            byte[] bytes = Files.readAllBytes(path);
            String text = new String(bytes, StandardCharsets.UTF_8).strip();
            if (text.isEmpty()) {
                return false;
            }
            if (text.startsWith("{")) {
                JsonNode root = JSON.readTree(bytes);
                JsonNode flags = root.has("flags") && root.get("flags").isObject() ? root.get("flags") : root;
                JsonNode entry = flags.get("plugins_v1");
                if (entry == null || entry.isNull()) {
                    return false;
                }
                if (entry.isBoolean()) {
                    return entry.asBoolean();
                }
                if (entry.isObject()) {
                    if (entry.has("enabled")) {
                        if (!entry.path("enabled").asBoolean(false)) {
                            return false;
                        }
                        boolean hasUsers = entry.has("user_ids") && entry.get("user_ids").isArray() && !entry.get("user_ids").isEmpty();
                        boolean hasWs = entry.has("workspace_ids") && entry.get("workspace_ids").isArray() && !entry.get("workspace_ids").isEmpty();
                        if (!hasUsers && !hasWs) {
                            return true;
                        }
                        if (userId != null && hasUsers && arrayContains(entry.get("user_ids"), userId.toString())) {
                            return true;
                        }
                        return workspaceId != null && hasWs && arrayContains(entry.get("workspace_ids"), workspaceId.toString());
                    }
                    if (entry.has("default") && entry.get("default").isBoolean()) {
                        return entry.get("default").asBoolean();
                    }
                }
            }
            var options = new LoaderOptions();
            options.setAllowDuplicateKeys(false);
            var yaml = new Yaml(new SafeConstructor(options));
            Object loaded = yaml.load(text);
            if (loaded instanceof Map<?, ?> map) {
                Object ruleObj = map.get("plugins_v1");
                if (ruleObj instanceof Boolean b) {
                    return b;
                }
                if (ruleObj instanceof Map<?, ?> rule) {
                    Map<String, String> ctx = new LinkedHashMap<>();
                    if (userId != null) {
                        ctx.put("user_id", userId.toString());
                    }
                    if (workspaceId != null) {
                        ctx.put("workspace_id", workspaceId.toString());
                    }
                    if (matchesRuleList(rule, "deny", ctx)) {
                        return false;
                    }
                    if (matchesRuleList(rule, "allow", ctx)) {
                        return true;
                    }
                    if (rule.get("percent") instanceof Map<?, ?> rollout && rollout.get("percent") instanceof Number pct) {
                        Object by = rollout.get("by");
                        String id = ctx.getOrDefault(by == null || by.toString().isEmpty() ? "user_id" : by.toString(), "");
                        return bucket("plugins_v1", id) < pct.longValue();
                    }
                    return Boolean.TRUE.equals(rule.get("default"));
                }
            }
        } catch (IOException | RuntimeException ignored) {
            return false;
        }
        return false;
    }

    private static boolean matchesRuleList(Map<?, ?> rule, String kind, Map<String, String> context) {
        Object by = rule.get(kind + "_by");
        String id = context.getOrDefault(by == null || by.toString().isEmpty() ? "user_id" : by.toString(), "");
        return !id.isEmpty() && rule.get(kind) instanceof List<?> ids && ids.contains(id);
    }

    private static boolean arrayContains(JsonNode array, String target) {
        for (JsonNode item : array) {
            if (item != null && item.isTextual() && target.equals(item.asText().strip())) {
                return true;
            }
        }
        return false;
    }

    private static String propertyOrEnv(Environment env, String key) {
        if (env != null) {
            String val = env.getProperty(key);
            if (val != null) {
                return val;
            }
        }
        return System.getenv(key);
    }

    private static boolean evalOverride(String key, String raw, String identifier) {
        String value = raw.strip();
        if (value.endsWith("%")) {
            try {
                int percent = Integer.parseInt(value.substring(0, value.length() - 1).strip());
                return percent > 0 && (percent >= 100 || bucket(key, identifier) < percent);
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "", "false", "off", "0", "no", "f" -> false;
            default -> true;
        };
    }

    private static int bucket(String key, String identifier) {
        int hash = 0x811c9dc5;
        for (byte b : (key + '\0' + identifier).getBytes(StandardCharsets.UTF_8)) {
            hash = (hash ^ Byte.toUnsignedInt(b)) * 0x01000193;
        }
        return Integer.remainderUnsigned(hash, 100);
    }
}
