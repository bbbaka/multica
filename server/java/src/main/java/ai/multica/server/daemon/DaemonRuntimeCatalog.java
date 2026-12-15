package ai.multica.server.daemon;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Runtime descriptor registry, token generators, timestamp formatters, failure classification,
 * and Postgres sanitization utilities for the Daemon and Runtimes APIs.
 */
public final class DaemonRuntimeCatalog {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    private static final DateTimeFormatter RFC3339_SECONDS =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter RFC3339_NANO =
            DateTimeFormatter.ISO_INSTANT;

    private static final Pattern HOME_DIR =
            Pattern.compile("(?i)^(?:[a-z]:)?/(?:Users|home)/[^/]+(?:/(.*))?$");

    public static final Set<String> PROTOCOL_FAMILIES = Set.of(
            "claude",
            "codebuddy",
            "codex",
            "copilot",
            "opencode",
            "codearts",
            "openclaw",
            "hermes",
            "pi",
            "cursor",
            "kimi",
            "reasonix",
            "dsh",
            "kiro",
            "antigravity",
            "qoder",
            "qoderclicn",
            "traecli",
            "deveco",
            "grok",
            "qwen",
            "qwenpaw",
            "mcode",
            "muse",
            "dim",
            "zeroclaw",
            "devin",
            "zcode",
            "droid",
            "amp",
            "museapp");

    public static final Set<String> REGISTERABLE_PROVIDERS = Set.of(
            "claude",
            "codebuddy",
            "codex",
            "copilot",
            "opencode",
            "codearts",
            "openclaw",
            "hermes",
            "pi",
            "omp",
            "cursor",
            "kimi",
            "reasonix",
            "dsh",
            "kiro",
            "antigravity",
            "qoder",
            "qoderclicn",
            "qoder_cloud",
            "traecli",
            "deveco",
            "grok",
            "qwen",
            "qwenpaw",
            "mcode",
            "muse",
            "dim",
            "zeroclaw",
            "devin",
            "zcode",
            "droid",
            "amp",
            "museapp");

    private static final Map<String, String> BUILTIN_RUNTIME_FAMILIES = Map.of(
            "omp", "pi");

    private static final Map<String, String> LAUNCH_HEADERS = Map.ofEntries(
            Map.entry("antigravity", "agy -p (non-interactive)"),
            Map.entry("claude", "claude (stream-json)"),
            Map.entry("codebuddy", "codebuddy (stream-json)"),
            Map.entry("codex", "codex app-server"),
            Map.entry("copilot", "copilot (json)"),
            Map.entry("cursor", "cursor-agent (stream-json)"),
            Map.entry("codearts", "codearts run (json)"),
            Map.entry("deveco", "deveco run (json)"),
            Map.entry("hermes", "hermes acp"),
            Map.entry("kimi", "kimi acp"),
            Map.entry("reasonix", "reasonix acp"),
            Map.entry("dsh", "dsh --profile multica (stdio)"),
            Map.entry("kiro", "kiro-cli acp"),
            Map.entry("openclaw", "openclaw agent (json)"),
            Map.entry("opencode", "opencode run (json)"),
            Map.entry("pi", "pi (json mode)"),
            Map.entry("omp", "omp (json mode)"),
            Map.entry("qoder", "qodercli --acp"),
            Map.entry("qoderclicn", "qoderclicn --acp"),
            Map.entry("traecli", "traecli acp serve"),
            Map.entry("grok", "grok agent stdio"),
            Map.entry("qwen", "qwen -p (stream-json)"),
            Map.entry("qwenpaw", "qwenpaw acp"),
            Map.entry("droid", "droid exec (stream-json)"),
            Map.entry("amp", "amp --execute (stream-json)"),
            Map.entry("dim", "dim acp"),
            Map.entry("devin", "devin acp"),
            Map.entry("mcode", "mcode acp"),
            Map.entry("muse", "muse serve (msp)"),
            Map.entry("zeroclaw", "zeroclaw acp"),
            Map.entry("museapp", "museapp (remote receptionist)"),
            Map.entry("zcode", "zcode app-server"));

    public static final Set<String> SUPPLEMENT_PROVIDERS = Set.of(
            "codex", "claude", "grok", "cursor", "kiro", "pi", "antigravity", "hermes", "mcode");

    private static final Set<String> NON_RETRYABLE_REASONS = Set.of(
            "api_invalid_request",
            "agent_error.context_overflow",
            "codex_resume_oversized",
            "iteration_limit",
            "cleanup_blocked",
            "cleanup_unconfirmed",
            "runtime_access_revoked",
            "queued_expired",
            "runtime_reconnect_timeout");

    private static final Set<String> KNOWN_DAEMON_REASONS = Set.of(
            "agent_error",
            "agent_error.unknown",
            "agent_error.context_overflow",
            "agent_fallback_message",
            "api_invalid_request",
            "api_rate_limit",
            "api_overloaded",
            "provider_network",
            "codex_semantic_inactivity",
            "codex_resume_oversized",
            "opencode_clock_skew",
            "iteration_limit",
            "timeout",
            "runtime_offline",
            "runtime_recovery",
            "environment_prepare",
            "local_directory_missing",
            "cleanup_unconfirmed",
            "cleanup_blocked");

    private DaemonRuntimeCatalog() {}

    public static String launchHeader(String provider) {
        if (provider == null || provider.isEmpty()) {
            return "";
        }
        return LAUNCH_HEADERS.getOrDefault(provider, "");
    }

    public static String profileRuntimeType(String runtimeType, String protocolFamily) {
        if (runtimeType != null && !runtimeType.isBlank()) {
            return runtimeType.strip();
        }
        return protocolFamily == null ? "" : protocolFamily.strip();
    }

    public static String runtimeProtocolFamily(String runtimeType) {
        if (runtimeType == null || runtimeType.isBlank()) {
            return null;
        }
        String key = runtimeType.strip();
        String mapped = BUILTIN_RUNTIME_FAMILIES.get(key);
        if (mapped != null) {
            return mapped;
        }
        return PROTOCOL_FAMILIES.contains(key) ? key : null;
    }

    public static boolean isSupportedRegisterProvider(String provider) {
        return provider != null && REGISTERABLE_PROVIDERS.contains(provider.strip());
    }

    public static String generateTaskToken() {
        byte[] bytes = new byte[20];
        RANDOM.nextBytes(bytes);
        return "mat_" + HEX.formatHex(bytes);
    }

    public static String generateDaemonToken() {
        byte[] bytes = new byte[20];
        RANDOM.nextBytes(bytes);
        return "mdt_" + HEX.formatHex(bytes);
    }

    public static String sha256Hex(String value) {
        return HEX.formatHex(sha256Bytes(value == null ? new byte[0] : value.getBytes(StandardCharsets.UTF_8)));
    }

    public static byte[] sha256Bytes(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input == null ? new byte[0] : input);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public static UUID deterministicMessageId(UUID taskId, String idempotencyKey) {
        // UUIDv5 matches uuid.NewSHA1(taskID, key) so a retry across backends shares the same row.
        byte[] digest;
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            sha1.update(ByteBuffer.allocate(16).putLong(taskId.getMostSignificantBits())
                    .putLong(taskId.getLeastSignificantBits()).array());
            digest = sha1.digest(idempotencyKey.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 unavailable", e);
        }
        digest[6] = (byte) ((digest[6] & 0x0f) | 0x50);
        digest[8] = (byte) ((digest[8] & 0x3f) | 0x80);
        ByteBuffer buf = ByteBuffer.wrap(digest, 0, 16);
        return new UUID(buf.getLong(), buf.getLong());
    }

    public static String formatRfc3339(Instant instant) {
        return instant == null ? null : RFC3339_SECONDS.format(instant);
    }

    public static String formatRfc3339(Timestamp ts) {
        return ts == null ? null : RFC3339_SECONDS.format(ts.toInstant());
    }

    public static String formatRfc3339Nano(Instant instant) {
        return instant == null ? null : RFC3339_NANO.format(instant);
    }

    public static String formatRfc3339Nano(Timestamp ts) {
        return ts == null ? null : RFC3339_NANO.format(ts.toInstant());
    }

    public static Instant parseRfc3339(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return OffsetDateTime.parse(raw.strip()).toInstant();
    }

    public static String sanitizePgText(String raw) {
        if (raw == null || raw.indexOf('\0') < 0) {
            return raw;
        }
        return raw.replace("\0", "");
    }

    public static String sanitizeWaitReason(String raw) {
        if (raw == null) {
            return "";
        }
        String cleaned = sanitizePgText(raw).strip();
        if (cleaned.isEmpty()) {
            return "";
        }
        String legacyPrefix = "local_directory ";
        if (cleaned.startsWith(legacyPrefix)) {
            String rest = cleaned.substring(legacyPrefix.length());
            if (startsWithAbsolutePath(rest)) {
                return "";
            }
        } else if (startsWithAbsolutePath(cleaned)) {
            return "";
        }
        return cleaned;
    }

    private static boolean startsWithAbsolutePath(String s) {
        if (s == null || s.isEmpty()) {
            return false;
        }
        if (s.startsWith("/") || s.startsWith("\\\\")) {
            return true;
        }
        return s.length() >= 3
                && Character.isLetter(s.charAt(0))
                && s.charAt(1) == ':'
                && (s.charAt(2) == '/' || s.charAt(2) == '\\');
    }

    public static String classifyFailureReason(String explicitReason, String errorMessage) {
        if (explicitReason != null && !explicitReason.isBlank()) {
            String normalized = explicitReason.strip().toLowerCase(Locale.ROOT);
            if (KNOWN_DAEMON_REASONS.contains(normalized)) {
                return normalized;
            }
            if (normalized.startsWith("agent_error")) {
                return "agent_error";
            }
        }
        String err = errorMessage == null ? "" : errorMessage.toLowerCase(Locale.ROOT);
        if (err.contains("rate limit") || err.contains("429") || err.contains("too many requests")) {
            return "api_rate_limit";
        }
        if (err.contains("overloaded") || err.contains("529")) {
            return "api_overloaded";
        }
        if (err.contains("context_length_exceeded") || err.contains("prompt is too long") || err.contains("token too long")) {
            return "agent_error.context_overflow";
        }
        if (err.contains("invalid_request_error") || err.contains("400 bad request")) {
            return "api_invalid_request";
        }
        if (err.contains("connection reset") || err.contains("connection refused") || err.contains("eof") || err.contains("network")) {
            return "provider_network";
        }
        if (err.contains("timed out") || err.contains("timeout") || err.contains("deadline exceeded")) {
            return "timeout";
        }
        return "agent_error";
    }

    public static boolean isAutoRetryable(String failureReason, int attempt, int maxAttempts) {
        if (attempt >= maxAttempts || maxAttempts <= 1) {
            return false;
        }
        if (failureReason == null || failureReason.isBlank()) {
            return true;
        }
        return !NON_RETRYABLE_REASONS.contains(failureReason);
    }

    public static String issueStatusCategory(String status, String catalogCategory) {
        if (status == null) {
            return "unstarted";
        }
        return switch (status) {
            case "backlog", "todo" -> "unstarted";
            case "in_progress", "in_review", "blocked" -> "started";
            case "done" -> "completed";
            case "cancelled" -> "cancelled";
            default -> {
                if ("done".equals(catalogCategory)) {
                    yield "completed";
                }
                if ("closed".equals(catalogCategory)) {
                    yield "cancelled";
                }
                yield catalogCategory != null && !catalogCategory.isBlank() ? catalogCategory : "started";
            }
        };
    }

    public static String relativeWorkDir(String raw, String workspaceId, String taskId) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        String path = raw.replace('\\', '/');
        if (workspaceId != null && taskId != null) {
            String[] parts = path.split("/", -1);
            for (int i = 0; i < parts.length - 1; i++) {
                if (matchesSegment(parts[i], workspaceId, true) && matchesSegment(parts[i + 1], taskId, false)) {
                    return String.join("/", List.of(parts).subList(i, parts.length));
                }
            }
        }
        var home = HOME_DIR.matcher(path);
        if (home.matches()) {
            return home.group(1) == null ? "" : home.group(1);
        }
        int end = path.length();
        while (end > 0 && path.charAt(end - 1) == '/') {
            end--;
        }
        if (end == 0) {
            return "";
        }
        return path.substring(path.lastIndexOf('/', end - 1) + 1, end);
    }

    private static boolean matchesSegment(String segment, String id, boolean workspace) {
        String compact = id.replace("-", "");
        if (compact.length() < 12) {
            return false;
        }
        String legacy = compact.substring(0, 8);
        String current = compact.substring(compact.length() - 12);
        String value = segment.toLowerCase(Locale.ROOT);
        return (workspace ? value.equals(id.toLowerCase(Locale.ROOT)) : value.equals(current) || value.equals(legacy))
                || value.endsWith("-" + current)
                || value.endsWith("-" + legacy);
    }
}
