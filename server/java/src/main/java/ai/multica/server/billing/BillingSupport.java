package ai.multica.server.billing;

import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.TaskActor;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.type.LogicalType;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

/**
 * Shared validation, bounded JSON parsing, feature-flag evaluation, and wire models for
 * {@code /api/cloud-billing/*} and {@code /api/cloud-subscriptions/*}.
 */
final class BillingSupport {
    static final int MAX_CLOUD_REQUEST_BODY_BYTES = 1 << 20; // 1 MiB
    static final int MAX_SUBSCRIPTION_IDEMPOTENCY_KEY_BYTES = 255;
    static final int MAX_SEAT_PURCHASE_IDEMPOTENCY_KEY_BYTES = 200;
    static final int MAX_PLAN_CHANGE_IDEMPOTENCY_KEY_BYTES = 200;
    static final int MAX_AUTOPILOT_ADDON_IDEMPOTENCY_KEY_BYTES = 200;
    static final int MAX_CHECKOUT_ADDITIONAL_SEATS = 100;
    static final int MAX_AUTOPILOT_ADDON_PACKS = 10;

    static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
    static final String BILLING_WORKSPACE_SUBSCRIPTIONS_FLAG = "billing_workspace_subscriptions";
    static final String HUMAN_ACTOR_ONLY_MESSAGE =
            "only a person signed in to Multica can do this, not an agent run or machine token; ask the user to do it themselves in Multica";

    private static final Instant GO_ZERO_INSTANT =
            OffsetDateTime.of(1, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC).toInstant();

    private static final JsonMapper STRICT_INPUT = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(
                    DeserializationFeature.ACCEPT_FLOAT_AS_INT,
                    DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .withCoercionConfig(LogicalType.Textual, config -> config
                    .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail))
            .build();

    private BillingSupport() {}

    static final class BillingApiException extends RuntimeException {
        private final int status;
        private final String code;

        BillingApiException(int status, String message) {
            this(status, null, message);
        }

        BillingApiException(int status, String code, String message) {
            super(message);
            this.status = status;
            this.code = code;
        }

        int status() {
            return status;
        }

        ResponseEntity<Map<String, String>> toResponse() {
            Map<String, String> body = new LinkedHashMap<>(2);
            if (code != null && !code.isEmpty()) {
                body.put("code", code);
            }
            body.put("error", getMessage());
            return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(body);
        }
    }

    record CheckoutRequest(
            String plan,
            String interval,
            String idempotencyKey,
            int additionalSeats) {}

    record SeatPurchasePreviewRequest(int additionalSeats) {}

    record SeatPurchaseRequest(
            int additionalSeats,
            int expectedCurrentSeats,
            long expectedPurchaseVersion,
            long acceptedProrationAmount,
            String currency,
            String idempotencyKey) {}

    record PlanChangePreviewRequest(String plan) {}

    record PlanChangeRequest(
            String plan,
            long expectedSubscriptionVersion,
            String quotedAt,
            long acceptedProrationAmount,
            String currency,
            String idempotencyKey) {}

    record AutopilotAddonCheckoutRequest(
            int packs,
            long expectedUnitAmount,
            String currency,
            String idempotencyKey) {}

    static boolean isMachineActor(HttpServletRequest request) {
        return TaskActor.from(request) != null || request.getAttribute(Authentication.MCP_AUTH) != null;
    }

    static void requireHumanActor(HttpServletRequest request) {
        if (isMachineActor(request)) {
            throw new BillingApiException(403, HUMAN_ACTOR_ONLY_MESSAGE);
        }
    }

    static boolean isPaidPlan(String plan) {
        return "pro".equals(plan) || "business".equals(plan);
    }

    static boolean isAsciiCurrency(String value) {
        if (value == null || value.length() != 3) {
            return false;
        }
        for (int i = 0; i < 3; i++) {
            char c = value.charAt(i);
            boolean upper = c >= 'A' && c <= 'Z';
            boolean lower = c >= 'a' && c <= 'z';
            if (!upper && !lower) {
                return false;
            }
        }
        return true;
    }

    static boolean isValidStripeSessionId(String s) {
        if (s == null || s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean ok = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '_';
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    static OffsetDateTime parseRequiredQuotedAt(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            OffsetDateTime parsed = OffsetDateTime.parse(raw.strip(), DateTimeFormatter.ISO_OFFSET_DATE_TIME);
            return parsed.toInstant().equals(GO_ZERO_INSTANT) ? null : parsed;
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    static String requireIdempotencyKey(HttpServletRequest request, String bodyKey, int maxBytes, String maxBytesError) {
        String key = bodyKey == null ? "" : bodyKey.strip();
        if (key.isEmpty() && request != null) {
            String header = request.getHeader(IDEMPOTENCY_KEY_HEADER);
            key = header == null ? "" : header.strip();
        }
        if (key.isEmpty()) {
            throw new BillingApiException(400, "Idempotency-Key or idempotency_key is required");
        }
        int utf8Len = key.getBytes(StandardCharsets.UTF_8).length;
        if (utf8Len > MAX_SUBSCRIPTION_IDEMPOTENCY_KEY_BYTES) {
            throw new BillingApiException(400, "idempotency key must be at most 255 bytes");
        }
        if (utf8Len > maxBytes) {
            throw new BillingApiException(400, maxBytesError);
        }
        return key;
    }

    static byte[] readCloudJsonBody(HttpServletRequest request) {
        byte[] raw;
        try {
            InputStream in = request.getInputStream();
            raw = in.readNBytes(MAX_CLOUD_REQUEST_BODY_BYTES + 1);
        } catch (IOException e) {
            throw new BillingApiException(400, "invalid request body");
        }
        if (raw.length > MAX_CLOUD_REQUEST_BODY_BYTES) {
            throw new BillingApiException(413, "request body is too large");
        }
        if (isBlankAscii(raw)) {
            throw new BillingApiException(400, "request body is required");
        }
        try (JsonParser parser = STRICT_INPUT.createParser(raw)) {
            if (parser.nextToken() == null) {
                throw new BillingApiException(400, "invalid request body");
            }
            parser.skipChildren();
            if (parser.nextToken() != null) {
                throw new BillingApiException(400, "invalid request body");
            }
        } catch (IOException e) {
            throw new BillingApiException(400, "invalid request body");
        }
        return raw;
    }

    static <T> T decodeCloudJsonBody(HttpServletRequest request, Class<T> type) {
        byte[] data = readCloudJsonBody(request);
        try {
            T parsed = STRICT_INPUT.readValue(data, type);
            if (parsed == null) {
                throw new BillingApiException(400, "invalid request body");
            }
            return parsed;
        } catch (IOException e) {
            throw new BillingApiException(400, "invalid request body");
        }
    }

    static boolean billingWorkspaceSubscriptionsEnabled(
            Environment env, ObjectMapper json, UUID userId, UUID workspaceId) {
        if (env == null) {
            return false;
        }
        String key = BILLING_WORKSPACE_SUBSCRIPTIONS_FLAG;
        String override = env.getProperty("FF_" + key.toUpperCase(Locale.ROOT));
        if (override != null) {
            return evaluateRawOverride(key, override, userId == null ? "" : userId.toString());
        }
        String filePath = env.getProperty("MULTICA_FEATURE_FLAGS_FILE", "").strip();
        if (filePath.isEmpty()) {
            return false;
        }
        Path path = Path.of(filePath);
        if (!Files.exists(path)) {
            return false;
        }
        try {
            byte[] content = Files.readAllBytes(path);
            String text = new String(content, StandardCharsets.UTF_8).strip();
            if (text.startsWith("{")) {
                JsonNode root = json.readTree(content);
                if (root != null && root.isObject()) {
                    JsonNode flags = root.has("flags") && root.get("flags").isObject() ? root.get("flags") : root;
                    JsonNode entry = flags.get(key);
                    if (entry != null && !entry.isNull()) {
                        if (entry.isBoolean()) {
                            return entry.asBoolean();
                        }
                        if (entry.isObject() && !entry.has("default") && !entry.has("allow") && !entry.has("deny")) {
                            return evaluateJsonObjectFlag(entry, userId, workspaceId);
                        }
                    }
                }
            }
            return evaluateYamlRules(text, key, userId, workspaceId);
        } catch (Exception ignored) {
            return false;
        }
    }

    private static boolean evaluateJsonObjectFlag(JsonNode entry, UUID userId, UUID workspaceId) {
        if (!entry.path("enabled").asBoolean(false)) {
            return false;
        }
        boolean hasUsers = entry.has("user_ids") && entry.get("user_ids").isArray() && !entry.get("user_ids").isEmpty();
        boolean hasWs = entry.has("workspace_ids") && entry.get("workspace_ids").isArray() && !entry.get("workspace_ids").isEmpty();
        if (!hasUsers && !hasWs) {
            return true;
        }
        if (userId != null && hasUsers && jsonArrayContains(entry.get("user_ids"), userId.toString())) {
            return true;
        }
        return workspaceId != null && hasWs && jsonArrayContains(entry.get("workspace_ids"), workspaceId.toString());
    }

    private static boolean jsonArrayContains(JsonNode arr, String expected) {
        for (JsonNode item : arr) {
            if (item != null && item.isTextual() && expected.equals(item.asText().strip())) {
                return true;
            }
        }
        return false;
    }

    private static boolean evaluateYamlRules(String yamlText, String key, UUID userId, UUID workspaceId) {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        Yaml yaml = new Yaml(new SafeConstructor(options));
        Object loaded = yaml.load(yamlText);
        if (!(loaded instanceof Map<?, ?> map)) {
            return false;
        }
        Object ruleObj = map.get(key);
        if (ruleObj instanceof Boolean b) {
            return b;
        }
        if (!(ruleObj instanceof Map<?, ?> rule)) {
            return false;
        }
        Map<String, String> ctx = Map.of(
                "user_id", userId == null ? "" : userId.toString(),
                "workspace_id", workspaceId == null ? "" : workspaceId.toString());
        if (matchesRuleList(rule, "deny", ctx)) {
            return false;
        }
        if (matchesRuleList(rule, "allow", ctx)) {
            return true;
        }
        Object percentObj = rule.get("percent");
        if (percentObj == null) {
            return Boolean.TRUE.equals(rule.get("default"));
        }
        if (percentObj instanceof Map<?, ?> rollout && rollout.get("percent") instanceof Number n) {
            Object by = rollout.get("by");
            String id = ctx.getOrDefault(by == null || by.toString().isEmpty() ? "user_id" : by.toString(), "");
            return fnvBucket(key, id) < n.longValue();
        }
        return false;
    }

    private static boolean matchesRuleList(Map<?, ?> rule, String kind, Map<String, String> ctx) {
        Object by = rule.get(kind + "_by");
        String id = ctx.getOrDefault(by == null || by.toString().isEmpty() ? "user_id" : by.toString(), "");
        return !id.isEmpty() && rule.get(kind) instanceof List<?> list && list.contains(id);
    }

    private static boolean evaluateRawOverride(String key, String raw, String identifier) {
        String value = raw.strip();
        if (value.endsWith("%")) {
            try {
                int pct = Integer.parseInt(value.substring(0, value.length() - 1).strip());
                return pct <= 100 && fnvBucket(key, identifier) < pct;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return switch (value.toLowerCase(Locale.ROOT)) {
            case "", "false", "off", "0", "no", "f" -> false;
            default -> true;
        };
    }

    private static int fnvBucket(String key, String identifier) {
        int hash = 0x811c9dc5;
        for (byte b : (key + '\0' + identifier).getBytes(StandardCharsets.UTF_8)) {
            hash = (hash ^ Byte.toUnsignedInt(b)) * 0x01000193;
        }
        return Integer.remainderUnsigned(hash, 100);
    }

    private static boolean isBlankAscii(byte[] bytes) {
        for (byte b : bytes) {
            if (b != ' ' && b != '\t' && b != '\n' && b != '\r') {
                return false;
            }
        }
        return true;
    }
}
