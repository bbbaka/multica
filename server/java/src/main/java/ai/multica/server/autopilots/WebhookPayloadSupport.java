package ai.multica.server.autopilots;

import ai.multica.server.autopilots.AutopilotModels.WebhookEnvelope;
import ai.multica.server.autopilots.AutopilotModels.WebhookEventFilter;
import ai.multica.server.autopilots.AutopilotModels.WebhookPayloadCondition;
import ai.multica.server.autopilots.AutopilotModels.WebhookPayloadConditionFailure;
import ai.multica.server.autopilots.AutopilotModels.WebhookRequestMeta;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Webhook token generation, HMAC-SHA256 verification, payload normalization, header selection,
 * and event/payload filter evaluation matching {@code handler/autopilot_webhook.go}.
 */
public final class WebhookPayloadSupport {
    public static final int MAX_WEBHOOK_BODY_BYTES = 256 * 1024;
    public static final String WEBHOOK_TOKEN_PREFIX = "awt_";

    public static final String SIG_NOT_REQUIRED = "not_required";
    public static final String SIG_VALID = "valid";
    public static final String SIG_INVALID = "invalid";
    public static final String SIG_MISSING = "missing";

    public static final String DELIVERY_QUEUED = "queued";
    public static final String DELIVERY_DISPATCHED = "dispatched";
    public static final String DELIVERY_REJECTED = "rejected";
    public static final String DELIVERY_IGNORED = "ignored";
    public static final String DELIVERY_FAILED = "failed";

    private static final int MAX_PAYLOAD_CONDITIONS = 20;
    private static final int MAX_CONDITION_PATH_RUNES = 256;
    private static final int MAX_CONDITION_VALUES = 100;

    private static final SecureRandom RNG = new SecureRandom();

    private WebhookPayloadSupport() {}

    public static String generateWebhookToken() {
        byte[] bytes = new byte[32];
        RNG.nextBytes(bytes);
        return WEBHOOK_TOKEN_PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    public static byte[] stripBom(byte[] body) {
        if (body != null
                && body.length >= 3
                && (body[0] & 0xFF) == 0xEF
                && (body[1] & 0xFF) == 0xBB
                && (body[2] & 0xFF) == 0xBF) {
            byte[] stripped = new byte[body.length - 3];
            System.arraycopy(body, 3, stripped, 0, stripped.length);
            return stripped;
        }
        return body;
    }

    public static WebhookEnvelope normalizeWebhookPayload(
            byte[] rawBody,
            Function<String, String> headerLookup,
            ObjectMapper json) {
        byte[] body = stripBom(rawBody);
        if (body == null || body.length == 0) {
            throw new IllegalArgumentException("empty body");
        }

        JsonNode root;
        try {
            root = json.readTree(body);
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid json: " + e.getMessage());
        }
        if (root == null || (!root.isObject() && !root.isArray())) {
            throw new IllegalArgumentException("body must be a JSON object or array");
        }

        String receivedAt = AutopilotModels.formatTimestamp(Instant.now());
        String contentType = getHeader(headerLookup, "Content-Type");
        int semi = contentType.indexOf(';');
        if (semi >= 0) {
            contentType = contentType.substring(0, semi).strip();
        }
        WebhookRequestMeta reqMeta = new WebhookRequestMeta(receivedAt, contentType.isEmpty() ? null : contentType);

        String bodyText = new String(body, StandardCharsets.UTF_8);
        if (root.isObject()) {
            JsonNode eventNode = root.get("event");
            if (eventNode != null && eventNode.isTextual() && !eventNode.asText().isEmpty()) {
                String eventStr = eventNode.asText();
                if (root.has("eventPayload")) {
                    try {
                        String innerJson = json.writeValueAsString(root.get("eventPayload"));
                        return new WebhookEnvelope(eventStr, innerJson, reqMeta);
                    } catch (JsonProcessingException ignored) {
                        // Fall through to whole body.
                    }
                }
                return new WebhookEnvelope(eventStr, bodyText, reqMeta);
            }
        }

        String inferredEvent = inferEvent(headerLookup, root);
        return new WebhookEnvelope(inferredEvent, bodyText, reqMeta);
    }

    private static String inferEvent(Function<String, String> headerLookup, JsonNode root) {
        String gh = getHeader(headerLookup, "X-GitHub-Event");
        if (!gh.isEmpty()) {
            if (root.isObject()) {
                String action = textField(root, "action");
                if (!action.isEmpty()) {
                    return "github." + gh + "." + action;
                }
            }
            return "github." + gh;
        }
        String gl = getHeader(headerLookup, "X-Gitlab-Event");
        if (!gl.isEmpty()) {
            return "gitlab." + gl;
        }
        String xe = getHeader(headerLookup, "X-Event-Type");
        if (!xe.isEmpty()) {
            return xe;
        }
        if (root.isObject()) {
            for (String key : List.of("event", "type", "action")) {
                String val = textField(root, key);
                if (!val.isEmpty()) {
                    return val;
                }
            }
        }
        return "webhook.received";
    }

    public record DedupeHeader(String key, String source) {}

    public static DedupeHeader extractDedupeKey(String provider, Function<String, String> headerLookup) {
        String ghDelivery = getHeader(headerLookup, "X-GitHub-Delivery").strip();
        if (!ghDelivery.isEmpty() && "github".equals(provider)) {
            return new DedupeHeader(ghDelivery, "x-github-delivery");
        }
        String idem = getHeader(headerLookup, "Idempotency-Key").strip();
        if (!idem.isEmpty()) {
            return new DedupeHeader(idem, "idempotency-key");
        }
        if (!ghDelivery.isEmpty()) {
            return new DedupeHeader(ghDelivery, "x-github-delivery");
        }
        return new DedupeHeader("", "");
    }

    public static String verifyWebhookSignature(
            String signingSecret,
            Function<String, String> headerLookup,
            byte[] rawBody) {
        if (signingSecret == null || signingSecret.isEmpty()) {
            return SIG_NOT_REQUIRED;
        }
        String sig = getHeader(headerLookup, "X-Hub-Signature-256");
        if (sig.isEmpty()) {
            return SIG_MISSING;
        }
        return verifyHubSignature(signingSecret, sig, rawBody) ? SIG_VALID : SIG_INVALID;
    }

    public static boolean verifyHubSignature(String secret, String header, byte[] body) {
        String prefix = "sha256=";
        if (header == null || !header.startsWith(prefix)) {
            return false;
        }
        byte[] want;
        try {
            want = HexFormat.of().parseHex(header.substring(prefix.length()));
        } catch (IllegalArgumentException e) {
            return false;
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] actual = mac.doFinal(body == null ? new byte[0] : body);
            return MessageDigest.isEqual(actual, want);
        } catch (GeneralSecurityException e) {
            return false;
        }
    }

    public static String selectedHeadersJson(Function<String, String> headerLookup, ObjectMapper json) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (String name : List.of(
                "User-Agent",
                "X-GitHub-Event",
                "X-GitHub-Delivery",
                "X-Gitlab-Event",
                "X-Event-Type",
                "Idempotency-Key")) {
            String val = getHeader(headerLookup, name);
            if (!val.isEmpty()) {
                out.put(name.toLowerCase(Locale.ROOT), val);
            }
        }
        if (!getHeader(headerLookup, "X-Hub-Signature-256").isEmpty()) {
            out.put("x-hub-signature-256-present", true);
        }
        try {
            return json.writeValueAsString(out);
        } catch (JsonProcessingException e) {
            return "{}";
        }
    }

    public static Function<String, String> headersFromSelectedJson(String selectedHeadersJson, ObjectMapper json) {
        Map<String, String> lowerMap = new LinkedHashMap<>();
        if (selectedHeadersJson != null && !selectedHeadersJson.isBlank()) {
            try {
                JsonNode node = json.readTree(selectedHeadersJson);
                if (node != null && node.isObject()) {
                    node.fields().forEachRemaining(entry -> {
                        if (entry.getValue() != null && entry.getValue().isTextual()) {
                            lowerMap.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue().asText());
                        }
                    });
                }
            } catch (Exception ignored) {
                // Return empty map if stored JSON is malformed.
            }
        }
        return name -> {
            if (name == null) {
                return "";
            }
            return lowerMap.getOrDefault(name.toLowerCase(Locale.ROOT), "");
        };
    }

    public static void validateWebhookEventFilters(List<WebhookEventFilter> filters) {
        if (filters == null || filters.isEmpty()) {
            return;
        }
        for (int i = 0; i < filters.size(); i++) {
            WebhookEventFilter f = filters.get(i);
            if (f == null || f.event() == null || f.event().isBlank()) {
                throw new IllegalArgumentException("event_filters[" + i + "].event must not be empty");
            }
            if (f.actions() != null) {
                for (int j = 0; j < f.actions().size(); j++) {
                    String a = f.actions().get(j);
                    if (a == null || a.isBlank()) {
                        throw new IllegalArgumentException(
                                "event_filters[" + i + "].actions[" + j + "] must not be empty");
                    }
                }
            }
            if (f.conditions() != null) {
                if (f.conditions().size() > MAX_PAYLOAD_CONDITIONS) {
                    throw new IllegalArgumentException(
                            "event_filters[" + i + "].conditions must not exceed " + MAX_PAYLOAD_CONDITIONS + " entries");
                }
                for (int j = 0; j < f.conditions().size(); j++) {
                    try {
                        validateCondition(f.conditions().get(j));
                    } catch (IllegalArgumentException e) {
                        throw new IllegalArgumentException(
                                "event_filters[" + i + "].conditions[" + j + "]: " + e.getMessage());
                    }
                }
            }
        }
    }

    private static void validateCondition(WebhookPayloadCondition c) {
        if (c == null || c.path() == null || c.path().isBlank()) {
            throw new IllegalArgumentException("path must not be empty");
        }
        int codePoints = c.path().codePointCount(0, c.path().length());
        if (codePoints > MAX_CONDITION_PATH_RUNES) {
            throw new IllegalArgumentException(
                    "path must not exceed " + MAX_CONDITION_PATH_RUNES + " characters");
        }
        for (String seg : c.path().split("\\.", -1)) {
            if (seg.isEmpty()) {
                throw new IllegalArgumentException("path must not contain empty segments");
            }
        }
        String op = c.op() == null ? "" : c.op();
        switch (op) {
            case "equals", "not_equals" -> {
                if (!isScalarValue(c.value())) {
                    throw new IllegalArgumentException("value must be a string, number or boolean");
                }
            }
            case "contains" -> {
                if (!(c.value() instanceof String s) || s.isEmpty()) {
                    throw new IllegalArgumentException("value must be a non-empty string");
                }
            }
            case "in" -> {
                if (c.values() == null || c.values().isEmpty()) {
                    throw new IllegalArgumentException("values must not be empty");
                }
                if (c.values().size() > MAX_CONDITION_VALUES) {
                    throw new IllegalArgumentException(
                            "values must not exceed " + MAX_CONDITION_VALUES + " entries");
                }
                for (Object v : c.values()) {
                    if (!isScalarValue(v)) {
                        throw new IllegalArgumentException("values must be strings, numbers or booleans");
                    }
                }
            }
            case "exists" -> {
                if (c.value() != null || (c.values() != null && !c.values().isEmpty())) {
                    throw new IllegalArgumentException("exists takes no value");
                }
            }
            default -> throw new IllegalArgumentException(
                    "op must be one of equals, not_equals, contains, in, exists");
        }
    }

    private static boolean isScalarValue(Object v) {
        return v instanceof String || v instanceof Number || v instanceof Boolean;
    }

    public record FilterDecision(
            boolean allowed,
            String reasonCode,
            WebhookPayloadConditionFailure failure) {

        public String storedError(ObjectMapper json) {
            if (failure == null) {
                return reasonCode;
            }
            try {
                return json.writeValueAsString(failure);
            } catch (JsonProcessingException e) {
                return reasonCode;
            }
        }
    }

    public static FilterDecision evaluateWebhookTriggerScope(
            String eventFiltersJson,
            WebhookEnvelope envelope,
            ObjectMapper json) {
        if (eventFiltersJson == null || eventFiltersJson.isBlank()) {
            return new FilterDecision(true, null, null);
        }
        List<WebhookEventFilter> filters;
        try {
            filters = json.readerForListOf(WebhookEventFilter.class).readValue(eventFiltersJson);
        } catch (Exception e) {
            return new FilterDecision(false, "event_filtered", null);
        }
        if (filters == null || filters.isEmpty()) {
            return new FilterDecision(true, null, null);
        }

        SplitEvent split = splitWebhookEvent(envelope.event());
        JsonNode payloadNode = null;
        boolean payloadDecoded = false;
        if (envelope.eventPayload() != null && !envelope.eventPayload().isBlank()) {
            try {
                payloadNode = json.readTree(envelope.eventPayload());
                payloadDecoded = true;
            } catch (Exception ignored) {
                payloadDecoded = true;
            }
        }
        List<String> actionCandidates = extractActionCandidates(split.action(), payloadNode);

        FilterDecision decision = new FilterDecision(false, "event_filtered", null);
        for (int filterIdx = 0; filterIdx < filters.size(); filterIdx++) {
            WebhookEventFilter f = filters.get(filterIdx);
            if (f == null || !split.name().equals(f.event())) {
                continue;
            }
            if (!actionAllowed(f.actions(), actionCandidates)) {
                continue;
            }
            List<WebhookPayloadCondition> conditions = f.conditions();
            if (conditions == null || conditions.isEmpty()) {
                return new FilterDecision(true, null, null);
            }
            if (conditions.size() > MAX_PAYLOAD_CONDITIONS) {
                decision = new FilterDecision(false, "payload_filtered", decision.failure());
                continue;
            }
            if (!payloadDecoded && envelope.eventPayload() != null) {
                try {
                    payloadNode = json.readTree(envelope.eventPayload());
                } catch (Exception ignored) {
                    payloadNode = null;
                }
                payloadDecoded = true;
            }

            WebhookPayloadConditionFailure firstFailure = null;
            for (int condIdx = 0; condIdx < conditions.size(); condIdx++) {
                WebhookPayloadCondition c = conditions.get(condIdx);
                boolean valid = true;
                try {
                    validateCondition(c);
                } catch (IllegalArgumentException e) {
                    valid = false;
                }
                if (!valid || !conditionHolds(c, payloadNode)) {
                    firstFailure = buildFailure(c, payloadNode, filterIdx, condIdx, json);
                    break;
                }
            }
            if (firstFailure == null) {
                return new FilterDecision(true, null, null);
            }
            if (decision.failure() == null) {
                decision = new FilterDecision(false, "payload_filtered", firstFailure);
            }
        }
        return decision;
    }

    private record SplitEvent(String provider, String name, String action) {}

    private static SplitEvent splitWebhookEvent(String event) {
        if (event == null || event.isEmpty()) {
            return new SplitEvent("", "", "");
        }
        String[] parts = event.split("\\.", -1);
        if (Set.of("github", "gitlab", "bitbucket", "gitea").contains(parts[0])) {
            if (parts.length >= 3) {
                String action = String.join(".", List.of(parts).subList(2, parts.length));
                return new SplitEvent(parts[0], parts[1], action);
            }
            if (parts.length == 2) {
                return new SplitEvent(parts[0], parts[1], "");
            }
            return new SplitEvent(parts[0], "", "");
        }
        if (parts.length >= 2) {
            String action = String.join(".", List.of(parts).subList(1, parts.length));
            return new SplitEvent("", parts[0], action);
        }
        return new SplitEvent("", event, "");
    }

    private static List<String> extractActionCandidates(String eventAction, JsonNode payload) {
        Set<String> seen = new LinkedHashSet<>();
        addCandidate(seen, eventAction);
        if (payload != null && payload.isObject()) {
            for (String key : List.of("action", "state", "conclusion", "status")) {
                addCandidate(seen, textField(payload, key));
            }
            JsonNode attrs = payload.get("object_attributes");
            if (attrs != null && attrs.isObject()) {
                addCandidate(seen, textField(attrs, "action"));
                addCandidate(seen, textField(attrs, "state"));
                if ("pipeline".equals(textField(payload, "object_kind"))) {
                    addCandidate(seen, textField(attrs, "status"));
                }
            }
            if ("build".equals(textField(payload, "object_kind"))) {
                addCandidate(seen, textField(payload, "build_status"));
            }
        }
        return new ArrayList<>(seen);
    }

    private static void addCandidate(Set<String> seen, String val) {
        if (val != null) {
            String trimmed = val.strip();
            if (!trimmed.isEmpty()) {
                seen.add(trimmed);
            }
        }
    }

    private static boolean actionAllowed(List<String> allowed, List<String> candidates) {
        if (allowed == null || allowed.isEmpty()) {
            return true;
        }
        for (String candidate : candidates) {
            if (allowed.contains(candidate)) {
                return true;
            }
        }
        return false;
    }

    private record PathResolution(List<JsonNode> values, boolean found) {}

    private static PathResolution resolvePath(JsonNode node, String[] segs, int index) {
        if (node == null) {
            return new PathResolution(List.of(), false);
        }
        if (index >= segs.length) {
            return new PathResolution(List.of(node), true);
        }
        String seg = segs[index];
        if (node.isObject()) {
            if (!node.has(seg)) {
                return new PathResolution(List.of(), false);
            }
            return resolvePath(node.get(seg), segs, index + 1);
        }
        if (node.isArray()) {
            if ("*".equals(seg)) {
                List<JsonNode> out = new ArrayList<>();
                boolean found = node.isEmpty();
                for (JsonNode el : node) {
                    PathResolution sub = resolvePath(el, segs, index + 1);
                    out.addAll(sub.values());
                    found = found || sub.found();
                }
                return new PathResolution(out, found);
            }
            int idx;
            try {
                idx = Integer.parseInt(seg);
            } catch (NumberFormatException e) {
                return new PathResolution(List.of(), false);
            }
            if (idx < 0 || idx >= node.size()) {
                return new PathResolution(List.of(), false);
            }
            return resolvePath(node.get(idx), segs, index + 1);
        }
        return new PathResolution(List.of(), false);
    }

    private static boolean conditionHolds(WebhookPayloadCondition c, JsonNode payload) {
        if (payload == null) {
            return false;
        }
        PathResolution res = resolvePath(payload, c.path().split("\\.", -1), 0);
        if (!res.found()) {
            return false;
        }
        if ("not_equals".equals(c.op())) {
            for (JsonNode got : res.values()) {
                if (valuesEqual(got, c.value(), c.ignoreCase())) {
                    return false;
                }
            }
            return true;
        }
        for (JsonNode got : res.values()) {
            if (valueMatches(c, got)) {
                return true;
            }
        }
        return false;
    }

    private static boolean valueMatches(WebhookPayloadCondition c, JsonNode got) {
        return switch (c.op()) {
            case "exists" -> got != null && !got.isNull();
            case "equals" -> valuesEqual(got, c.value(), c.ignoreCase());
            case "contains" -> {
                if (got == null || !got.isTextual() || !(c.value() instanceof String want)) {
                    yield false;
                }
                String actual = got.asText();
                yield c.ignoreCase()
                        ? actual.toLowerCase(Locale.ROOT).contains(want.toLowerCase(Locale.ROOT))
                        : actual.contains(want);
            }
            case "in" -> {
                if (c.values() == null) {
                    yield false;
                }
                for (Object v : c.values()) {
                    if (valuesEqual(got, v, c.ignoreCase())) {
                        yield true;
                    }
                }
                yield false;
            }
            default -> false;
        };
    }

    private static boolean valuesEqual(JsonNode got, Object want, boolean ignoreCase) {
        if (got == null || got.isNull() || want == null) {
            return false;
        }
        if (want instanceof String w) {
            if (!got.isTextual()) {
                return false;
            }
            return ignoreCase ? got.asText().equalsIgnoreCase(w) : got.asText().equals(w);
        }
        if (want instanceof Number w) {
            if (!got.isNumber()) {
                return false;
            }
            return Double.compare(got.asDouble(), w.doubleValue()) == 0;
        }
        if (want instanceof Boolean w) {
            if (!got.isBoolean()) {
                return false;
            }
            return got.asBoolean() == w;
        }
        return false;
    }

    private static WebhookPayloadConditionFailure buildFailure(
            WebhookPayloadCondition c,
            JsonNode payload,
            int filterIdx,
            int condIdx,
            ObjectMapper json) {
        PathResolution res = (payload == null || c == null || c.path() == null)
                ? new PathResolution(List.of(), false)
                : resolvePath(payload, c.path().split("\\.", -1), 0);
        boolean truncated = false;
        List<JsonNode> values = res.values();
        if (values.size() > 10) {
            truncated = true;
            values = values.subList(0, 10);
        }
        List<String> previews = new ArrayList<>(values.size());
        for (JsonNode val : values) {
            String encoded;
            try {
                encoded = json.writeValueAsString(val);
            } catch (JsonProcessingException e) {
                encoded = "null";
            }
            int cpCount = encoded.codePointCount(0, encoded.length());
            if (cpCount > 256) {
                int cut = encoded.offsetByCodePoints(0, 255);
                encoded = encoded.substring(0, cut) + "\u2026";
                truncated = true;
            }
            previews.add(encoded);
        }
        return new WebhookPayloadConditionFailure(filterIdx, condIdx, c, previews, !res.found(), truncated);
    }

    private static String textField(JsonNode node, String field) {
        JsonNode child = node.get(field);
        return (child != null && child.isTextual()) ? child.asText() : "";
    }

    private static String getHeader(Function<String, String> headerLookup, String name) {
        if (headerLookup == null) {
            return "";
        }
        String v = headerLookup.apply(name);
        return v == null ? "" : v;
    }
}
