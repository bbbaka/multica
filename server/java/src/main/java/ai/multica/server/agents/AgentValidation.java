package ai.multica.server.agents;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import ai.multica.server.reads.ReadContext;
import java.net.URI;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Pure validation, normalization, and permission diff helpers for agent mutations,
 * ported from Go's {@code handler/agent*.go}, {@code pkg/agent/launch.go},
 * {@code pkg/agent/thinking.go}, and {@code pkg/agent/models.go}.
 */
final class AgentValidation {
    static final int DEFAULT_MAX_CONCURRENT_TASKS = 6;
    static final int MIN_MAX_CONCURRENT_TASKS = 1;
    static final int MAX_MAX_CONCURRENT_TASKS = 50;
    static final int MAX_DESCRIPTION_RUNES = 255;
    static final int MAX_CONVERSATION_STARTERS = 3;
    static final int MAX_STARTER_LABEL_RUNES = 80;
    static final int MAX_STARTER_PROMPT_RUNES = 4000;

    static final String PERMISSION_PRIVATE = "private";
    static final String PERMISSION_PUBLIC_TO = "public_to";
    static final String TARGET_WORKSPACE = "workspace";
    static final String TARGET_MEMBER = "member";
    static final String TARGET_TEAM = "team";

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final List<String> EMOJI_AVATARS = List.of(
            "🤖", "🧠", "⚡", "🔮", "🛠", "🚀", "🎯", "🦾",
            "🧩", "🔬", "🦉", "🐙", "🦊", "🐝", "🧭", "🛸",
            "⚙️", "💡", "🌐", "📡", "🔭", "🧪", "🎲", "🪄");

    private static final Pattern TOOLKIT_SLUG = Pattern.compile("^[a-z0-9][a-z0-9_-]{0,63}$");
    private static final Pattern QODER_AGENT_ID = Pattern.compile("^agent_[a-zA-Z0-9_-]{1,128}$");
    private static final Pattern COMMIT_REF = Pattern.compile("^[a-fA-F0-9]{40}([a-fA-F0-9]{24})?$");
    private static final Pattern CLAUDE_CONTEXT_WINDOW_TAG = Pattern.compile("\\[[1-9][0-9]*[km]]$");
    private static final Pattern OPENAI_REASONING_SERIES = Pattern.compile("^o[1-9](?:$|[-._].*)");

    private static final Map<String, Set<String>> PROVIDER_THINKING_ENUMS = Map.of(
            "claude", Set.of("low", "medium", "high", "xhigh", "max"),
            "codebuddy", Set.of("minimal", "low", "medium", "high", "xhigh", "max"),
            "pi", Set.of("off", "minimal", "low", "medium", "high", "xhigh", "max"),
            "muse", Set.of("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"),
            "omp", Set.of("off", "minimal", "low", "medium", "high", "xhigh", "max"));

    private static final Set<String> DYNAMIC_THINKING_PROVIDERS = Set.of(
            "codex", "dsh", "grok", "opencode", "kimi", "kiro", "zcode");

    private static final Set<String> ACP_CATALOG_THINKING_PROVIDERS = Set.of(
            "reasonix", "hermes", "dim", "mcode");

    private static final Set<String> AMBIGUOUS_ACP_PROVIDERS = Set.of("hermes");

    private static final Set<String> OMP_SESSION_ARGS = Set.of(
            "--session", "--session-dir", "--no-session", "--continue", "-c",
            "--resume", "-r", "--fork", "--session-id");

    private static final Map<String, Set<String>> LAUNCH_PREFIX_BLOCKED_ARGS = buildBlockedArgs();

    private AgentValidation() {}

    static final class ValidationException extends RuntimeException {
        private final int status;

        ValidationException(String message) {
            this(400, message);
        }

        ValidationException(int status, String message) {
            super(message);
            this.status = status;
        }

        int status() {
            return status;
        }
    }

    record StarterInput(String label, String prompt) {}

    record Starter(String label, String prompt) {}

    record TargetDto(String targetType, String targetId) {}

    record TargetSpec(String targetType, UUID targetId) {
        String key() {
            return targetType + ":" + (targetId == null ? "" : targetId.toString());
        }
    }

    record ResolvedPermission(String mode, List<TargetSpec> targets) {
        String legacyVisibility() {
            return deriveLegacyVisibility(mode, targets);
        }
    }

    static String randomEmojiAvatar() {
        return EMOJI_AVATARS.get(RANDOM.nextInt(EMOJI_AVATARS.size()));
    }

    static int defaultAndValidateMaxConcurrentTasks(ObjectNode rawBody, Integer value) {
        if (rawBody == null || !rawBody.has("max_concurrent_tasks") || rawBody.get("max_concurrent_tasks").isNull()) {
            return DEFAULT_MAX_CONCURRENT_TASKS;
        }
        if (value == null) {
            throw new ValidationException("max_concurrent_tasks must be between 1 and 50");
        }
        return validateMaxConcurrentTasks(value);
    }

    static int validateMaxConcurrentTasks(int value) {
        if (value < MIN_MAX_CONCURRENT_TASKS || value > MAX_MAX_CONCURRENT_TASKS) {
            throw new ValidationException("max_concurrent_tasks must be between 1 and 50");
        }
        return value;
    }

    static String validateDescription(String raw) {
        String value = raw == null ? "" : raw;
        if (value.codePointCount(0, value.length()) > MAX_DESCRIPTION_RUNES) {
            throw new ValidationException("description must be 255 characters or fewer");
        }
        return value;
    }

    static List<Starter> validateConversationStarters(List<StarterInput> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        if (raw.size() > MAX_CONVERSATION_STARTERS) {
            throw new ValidationException(
                    "conversation_starters supports at most " + MAX_CONVERSATION_STARTERS + " items");
        }
        List<Starter> normalized = new ArrayList<>(raw.size());
        for (StarterInput item : raw) {
            String label = item == null || item.label() == null ? "" : item.label().strip();
            String prompt = item == null || item.prompt() == null ? "" : item.prompt().strip();
            if (label.isEmpty()) {
                throw new ValidationException("conversation_starters label is required");
            }
            if (label.codePointCount(0, label.length()) > MAX_STARTER_LABEL_RUNES) {
                throw new ValidationException(
                        "conversation_starters label must be " + MAX_STARTER_LABEL_RUNES + " characters or fewer");
            }
            if (prompt.isEmpty()) {
                throw new ValidationException("conversation_starters prompt is required");
            }
            if (prompt.codePointCount(0, prompt.length()) > MAX_STARTER_PROMPT_RUNES) {
                throw new ValidationException(
                        "conversation_starters prompt must be " + MAX_STARTER_PROMPT_RUNES + " characters or fewer");
            }
            normalized.add(new Starter(label, prompt));
        }
        return List.copyOf(normalized);
    }

    static void validateCustomArgs(String agentType, List<String> args) {
        if (args == null || args.isEmpty()) {
            return;
        }
        String protocolFamily = "omp".equals(agentType) ? "pi" : agentType;
        Set<String> blocked = LAUNCH_PREFIX_BLOCKED_ARGS.getOrDefault(protocolFamily, Set.of());
        for (String arg : args) {
            if (arg == null) {
                continue;
            }
            String flag = unshellQuoteArg(arg);
            int eq = flag.indexOf('=');
            if (eq > 0) {
                flag = flag.substring(0, eq);
            }
            boolean isBlocked = blocked.contains(flag)
                    || ("omp".equals(agentType) && OMP_SESSION_ARGS.contains(flag));
            if (isBlocked) {
                throw new ValidationException(
                        "custom_args: \"" + flag + "\" is managed by Multica for runtime \"" + agentType
                                + "\" and cannot be overridden; remove it from custom_args");
            }
        }
    }

    private static String unshellQuoteArg(String arg) {
        if (arg.startsWith("-")) {
            int eq = arg.indexOf('=');
            if (eq > 0) {
                String value = arg.substring(eq + 1);
                String unquoted = stripSurroundingQuotes(value);
                return unquoted != null ? arg.substring(0, eq + 1) + unquoted : arg;
            }
        }
        String unquoted = stripSurroundingQuotes(arg);
        return unquoted != null ? unquoted : arg;
    }

    private static String stripSurroundingQuotes(String s) {
        if (s.length() >= 2) {
            char first = s.charAt(0);
            char last = s.charAt(s.length() - 1);
            if ((first == '\'' && last == '\'') || (first == '"' && last == '"')) {
                return s.substring(1, s.length() - 1);
            }
        }
        return null;
    }

    static boolean usesDynamicThinkingCatalog(String provider) {
        return DYNAMIC_THINKING_PROVIDERS.contains(provider) || ACP_CATALOG_THINKING_PROVIDERS.contains(provider);
    }

    static boolean usesAcpCatalogThinking(String provider) {
        return ACP_CATALOG_THINKING_PROVIDERS.contains(provider);
    }

    static boolean isAmbiguousAcpProvider(String provider) {
        return AMBIGUOUS_ACP_PROVIDERS.contains(provider);
    }

    static boolean thinkingControlSupported(String provider) {
        return usesDynamicThinkingCatalog(provider) || PROVIDER_THINKING_ENUMS.containsKey(provider);
    }

    static boolean isKnownThinkingValue(String provider, String value) {
        if (value == null || value.isEmpty()) {
            return true;
        }
        if (usesDynamicThinkingCatalog(provider)) {
            return isValidDynamicThinkingValue(value);
        }
        Set<String> allowed = PROVIDER_THINKING_ENUMS.get(provider);
        return allowed != null && allowed.contains(value);
    }

    static boolean thinkingLevelRejectedWithoutModel(String provider) {
        return "omp".equals(provider);
    }

    static boolean isKnownServiceTier(String provider, String value) {
        if (value == null || value.isEmpty()) {
            return true;
        }
        return "codex".equals(provider) && isValidDynamicThinkingValue(value);
    }

    private static boolean isValidDynamicThinkingValue(String value) {
        if (value.isEmpty() || value.length() > 64) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean valid = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '-' || c == '_' || c == '.';
            if (!valid) {
                return false;
            }
            if (i == 0 && (c == '-' || c == '_' || c == '.')) {
                return false;
            }
        }
        return true;
    }

    static boolean modelKnownIncompatibleWithProvider(String provider, String model) {
        if (model == null) {
            return false;
        }
        String trimmed = model.strip();
        if (trimmed.isEmpty()) {
            return false;
        }
        String lookupId = "claude".equals(provider)
                ? CLAUDE_CONTEXT_WINDOW_TAG.matcher(trimmed).replaceFirst("")
                : trimmed;
        switch (provider == null ? "" : provider) {
            case "claude" -> {
                if (lookupId.startsWith("claude-") && lookupId.indexOf('[') < 0 && lookupId.indexOf(']') < 0) {
                    return false;
                }
            }
            case "codex" -> {
                if (lookupId.startsWith("gpt-") || isOpenAiReasoningSeriesId(lookupId)) {
                    return false;
                }
            }
            default -> {
                return false;
            }
        }
        return trimmed.contains("/")
                || trimmed.startsWith("claude-")
                || trimmed.startsWith("gpt-")
                || trimmed.startsWith("gemini-")
                || trimmed.startsWith("auto-gemini-")
                || isOpenAiReasoningSeriesId(trimmed);
    }

    private static boolean isOpenAiReasoningSeriesId(String id) {
        return OPENAI_REASONING_SERIES.matcher(id).matches();
    }

    static String thinkingCapabilityRejection(String provider) {
        return "runtime \"" + provider
                + "\" does not support a per-agent reasoning effort; leave thinking_level empty to use the runtime default";
    }

    static String thinkingLevelRejection(String provider, String value) {
        if (!thinkingControlSupported(provider)) {
            return thinkingCapabilityRejection(provider);
        }
        return "thinking_level \"" + value + "\" is not a recognised value for runtime \"" + provider + "\"";
    }

    static String thinkingCapabilityUnknownRejection(String provider) {
        return "cannot confirm whether runtime \"" + provider
                + "\" supports a per-agent reasoning effort: it has not reported a model catalog yet. "
                + "Open the model picker for this runtime to trigger discovery and retry, "
                + "or leave thinking_level empty to use the runtime default";
    }

    static String existingThinkingCapabilityRejection(String provider, String value) {
        return "runtime \"" + provider
                + "\" does not support a per-agent reasoning effort; pass thinking_level=\"\" to clear the existing \""
                + value + "\"";
    }

    static String existingThinkingLevelRejection(String provider, String value) {
        if (!thinkingControlSupported(provider)) {
            return existingThinkingCapabilityRejection(provider, value);
        }
        return "existing thinking_level \"" + value + "\" is not valid for runtime \"" + provider
                + "\"; pass thinking_level=\"\" to clear or set a value valid for the new runtime";
    }

    static String existingThinkingCapabilityUnknownRejection(String provider, String value) {
        return "cannot confirm whether runtime \"" + provider
                + "\" supports a per-agent reasoning effort: it has not reported a model catalog yet. "
                + "Pass thinking_level=\"\" to clear the existing \"" + value
                + "\", or retry once the runtime has reported its models";
    }

    static void validateQoderAgentConfig(JsonNode runtimeConfig) {
        if (runtimeConfig == null || !runtimeConfig.isObject()) {
            throw new ValidationException(
                    "select an agent from Qoder Cloud Agents in the agent runtime configuration");
        }
        String agentId = runtimeConfig.path("qoder_agent_id").asText("");
        if (!QODER_AGENT_ID.matcher(agentId).matches()) {
            throw new ValidationException(
                    "select an agent from Qoder Cloud Agents in the agent runtime configuration");
        }
        JsonNode repo = runtimeConfig.get("repository");
        if (repo != null && !repo.isNull()) {
            if (!repo.isObject()) {
                throw new ValidationException(
                        "select an agent from Qoder Cloud Agents in the agent runtime configuration");
            }
            String url = repo.path("url").asText("");
            if (!url.isEmpty()) {
                validateQoderRepository(url, repo.path("ref").asText(""));
            }
        }
    }

    private static void validateQoderRepository(String rawUrl, String ref) {
        URI uri;
        try {
            uri = URI.create(rawUrl);
        } catch (IllegalArgumentException e) {
            throw new ValidationException(
                    "default repository: repositories must use an HTTPS github.com URL without credentials");
        }
        if (!"https".equalsIgnoreCase(uri.getScheme())
                || !"github.com".equalsIgnoreCase(uri.getHost())
                || uri.getRawUserInfo() != null
                || uri.getRawQuery() != null
                || uri.getRawFragment() != null) {
            throw new ValidationException(
                    "default repository: repositories must use an HTTPS github.com URL without credentials");
        }
        if (ref != null && !ref.isEmpty()) {
            if (ref.startsWith("refs/tags/") || COMMIT_REF.matcher(ref).matches()) {
                throw new ValidationException("default repository: Qoder Cloud Agents supports branch refs only");
            }
        }
    }

    static void validateQoderOverrides(
            int skills,
            int customEnv,
            int customArgs,
            String mcpConfigJson,
            String model,
            String thinkingLevel,
            String serviceTier) {
        String mcp = mcpConfigJson == null ? "" : mcpConfigJson.strip();
        boolean hasMcp = !mcp.isEmpty() && !"null".equals(mcp) && !"{}".equals(mcp);
        if (skills > 0
                || customEnv > 0
                || customArgs > 0
                || hasMcp
                || (model != null && !model.isEmpty())
                || (thinkingLevel != null && !thinkingLevel.isEmpty())
                || (serviceTier != null && !serviceTier.isEmpty())) {
            throw new ValidationException(
                    "Qoder agents take skills, tools, credentials and model from the Qoder Agent; remove them from this agent");
        }
    }

    static String preserveMaskedGatewayToken(ObjectMapper json, JsonNode incoming, String existingRawJson) {
        if (incoming == null || incoming.isNull()) {
            return "{}";
        }
        if (!incoming.isObject()) {
            throw new ValidationException("runtime_config must be a JSON object");
        }
        ObjectNode copy = incoming.deepCopy();
        JsonNode gwNode = copy.get("gateway");
        if (gwNode instanceof ObjectNode gateway
                && gateway.path("token").isTextual()
                && "***".equals(gateway.path("token").textValue())) {
            String existingToken = "";
            if (existingRawJson != null && !existingRawJson.isBlank()) {
                try {
                    JsonNode prev = json.readTree(existingRawJson);
                    existingToken = prev.path("gateway").path("token").asText("");
                } catch (JsonProcessingException ignored) {
                    existingToken = "";
                }
            }
            if (!existingToken.isEmpty()) {
                gateway.put("token", existingToken);
            } else {
                gateway.remove("token");
            }
        }
        try {
            return json.writeValueAsString(copy);
        } catch (JsonProcessingException e) {
            throw new ValidationException("invalid runtime_config");
        }
    }

    static List<String> normalizeComposioToolkitAllowlist(List<String> slugs) {
        if (slugs == null || slugs.isEmpty()) {
            return List.of();
        }
        Set<String> seen = new LinkedHashSet<>();
        for (String raw : slugs) {
            String slug = raw == null ? "" : raw.strip().toLowerCase(Locale.ROOT);
            if (!TOOLKIT_SLUG.matcher(slug).matches()) {
                throw new ValidationException("invalid toolkit slug \"" + (raw == null ? "" : raw) + "\"");
            }
            seen.add(slug);
        }
        List<String> out = new ArrayList<>(seen);
        Collections.sort(out);
        return List.copyOf(out);
    }

    static boolean validToolDetailsVisibility(String v) {
        return "everyone".equals(v) || "restricted".equals(v);
    }

    static String deriveLegacyVisibility(String permissionMode, List<TargetSpec> targets) {
        if (PERMISSION_PUBLIC_TO.equals(permissionMode) && targets != null) {
            for (TargetSpec t : targets) {
                if (TARGET_WORKSPACE.equals(t.targetType())) {
                    return "workspace";
                }
            }
        }
        return "private";
    }

    static Optional<ResolvedPermission> parsePermissionInput(
            UUID workspaceId,
            String permissionMode,
            List<TargetDto> targets,
            boolean hasPermissionMode,
            boolean hasTargets,
            String legacyVisibility) {
        if (!hasPermissionMode && legacyVisibility == null) {
            return Optional.empty();
        }
        if (!hasPermissionMode) {
            return switch (legacyVisibility) {
                case "workspace" -> Optional.of(new ResolvedPermission(
                        PERMISSION_PUBLIC_TO,
                        List.of(new TargetSpec(TARGET_WORKSPACE, workspaceId))));
                case "private", "" -> Optional.of(new ResolvedPermission(PERMISSION_PRIVATE, List.of()));
                default -> throw new ValidationException("visibility must be 'private' or 'workspace'");
            };
        }
        String mode = (permissionMode == null || permissionMode.isEmpty()) ? PERMISSION_PRIVATE : permissionMode;
        if (!PERMISSION_PRIVATE.equals(mode) && !PERMISSION_PUBLIC_TO.equals(mode)) {
            throw new ValidationException("permission_mode must be 'private' or 'public_to'");
        }
        if (PERMISSION_PRIVATE.equals(mode)) {
            return Optional.of(new ResolvedPermission(PERMISSION_PRIVATE, List.of()));
        }
        List<TargetSpec> resolved = new ArrayList<>();
        if (hasTargets && targets != null) {
            Set<String> seen = new LinkedHashSet<>();
            for (TargetDto dto : targets) {
                String type = dto == null || dto.targetType() == null ? "" : dto.targetType();
                switch (type) {
                    case TARGET_WORKSPACE -> {
                        if (seen.add("workspace")) {
                            resolved.add(new TargetSpec(TARGET_WORKSPACE, workspaceId));
                        }
                    }
                    case TARGET_MEMBER -> {
                        String rawId = dto.targetId();
                        if (rawId == null || rawId.isEmpty()) {
                            throw new ValidationException("member invocation target requires target_id");
                        }
                        UUID uid = ReadContext.parseId(rawId);
                        if (uid == null) {
                            throw new ValidationException("member invocation target_id is not a valid uuid");
                        }
                        if (seen.add("member:" + uid)) {
                            resolved.add(new TargetSpec(TARGET_MEMBER, uid));
                        }
                    }
                    case TARGET_TEAM -> {
                        String rawId = dto.targetId();
                        if (rawId == null || rawId.isEmpty()) {
                            throw new ValidationException("team invocation target requires target_id");
                        }
                        UUID tid = ReadContext.parseId(rawId);
                        if (tid == null) {
                            throw new ValidationException("team invocation target_id is not a valid uuid");
                        }
                        if (seen.add("team:" + tid)) {
                            resolved.add(new TargetSpec(TARGET_TEAM, tid));
                        }
                    }
                    default -> throw new ValidationException(
                            "invocation target_type must be 'workspace', 'member', or 'team'");
                }
            }
        }
        if (resolved.isEmpty()) {
            resolved.add(new TargetSpec(TARGET_WORKSPACE, workspaceId));
        }
        return Optional.of(new ResolvedPermission(PERMISSION_PUBLIC_TO, List.copyOf(resolved)));
    }

    static boolean agentInvocationMembersAdds(
            String beforeMode,
            List<TargetSpec> beforeTargets,
            ResolvedPermission after) {
        if (after == null || !PERMISSION_PUBLIC_TO.equals(after.mode())) {
            return false;
        }
        for (TargetSpec t : after.targets()) {
            if (TARGET_WORKSPACE.equals(t.targetType())) {
                return false;
            }
        }
        if (after.targets().isEmpty()) {
            return false;
        }
        if (!PERMISSION_PUBLIC_TO.equals(beforeMode)) {
            return true;
        }
        Set<String> have = new LinkedHashSet<>();
        if (beforeTargets != null) {
            for (TargetSpec t : beforeTargets) {
                if (TARGET_WORKSPACE.equals(t.targetType())) {
                    return true;
                }
                have.add(t.key());
            }
        }
        for (TargetSpec t : after.targets()) {
            if (!have.contains(t.key())) {
                return true;
            }
        }
        return false;
    }

    static boolean hasTopLevelKeyIgnoreCase(ObjectNode rawBody, String target) {
        if (rawBody == null) {
            return false;
        }
        var names = rawBody.fieldNames();
        while (names.hasNext()) {
            if (target.equalsIgnoreCase(names.next())) {
                return true;
            }
        }
        return false;
    }

    static boolean samePermission(String currentMode, List<TargetSpec> currentTargets, ResolvedPermission candidate) {
        if (!Objects.equals(currentMode, candidate.mode())) {
            return false;
        }
        Set<String> want = new LinkedHashSet<>();
        for (TargetSpec t : candidate.targets()) {
            want.add(t.key());
        }
        Set<String> have = new LinkedHashSet<>();
        if (currentTargets != null) {
            for (TargetSpec t : currentTargets) {
                have.add(t.key());
            }
        }
        return want.equals(have);
    }

    private static Map<String, Set<String>> buildBlockedArgs() {
        Set<String> qoder = Set.of("--acp", "acp", "--yolo");
        return Map.ofEntries(
                Map.entry("amp", Set.of("-x", "--execute", "-ox", "--orb-execute", "--executor", "--runner-dir",
                        "--stream-json", "--stream-json-thinking", "--stream-json-input", "-m", "--mode",
                        "--mcp-config", "--no-tui", "--")),
                Map.entry("antigravity", Set.of("-p", "--print", "--prompt", "-i", "--prompt-interactive",
                        "-c", "--continue", "--conversation", "--model", "--output-format", "--print-timeout",
                        "--dangerously-skip-permissions", "--log-file", "--settings")),
                Map.entry("claude", Set.of("-p", "--output-format", "--input-format", "--include-partial-messages",
                        "--permission-mode", "--mcp-config", "--effort")),
                Map.entry("codearts", Set.of("--format", "--auto", "--sandbox", "--dir", "--variant",
                        "--dangerously-skip-permissions")),
                Map.entry("codebuddy", Set.of("-p", "--output-format", "--input-format", "--permission-mode",
                        "--mcp-config", "--effort")),
                Map.entry("codex", Set.of("--listen")),
                Map.entry("copilot", Set.of("-p", "--prompt", "--output-format", "--allow-all", "--allow-all-tools",
                        "--allow-all-paths", "--allow-all-urls", "--yolo", "--no-ask-user", "--resume", "--acp",
                        "--usage-output-file")),
                Map.entry("cursor", Set.of("-p", "--output-format", "--yolo")),
                Map.entry("deveco", Set.of("--format", "--dir", "--variant", "--dangerously-skip-permissions")),
                Map.entry("devin", Set.of("acp", "--yolo", "--permission-mode", "--auto-approve", "--approval-mode",
                        "-p", "--print", "--mode", "--output-format", "--model")),
                Map.entry("dim", Set.of("acp", "--auth-setup", "--remote", "--help", "-h")),
                Map.entry("droid", Set.of("exec", "--", "-o", "--output-format", "--input-format", "-f", "--file",
                        "--auto", "--skip-permissions-unsafe", "--cwd", "-m", "--model", "-s", "--session-id",
                        "--fork", "--append-system-prompt", "--append-system-prompt-file", "-w", "--worktree",
                        "--worktree-dir", "--mission", "--worker-model", "--worker-reasoning-effort",
                        "--validator-model", "--validator-reasoning-effort", "--list-tools", "-v", "--version",
                        "-h", "--help")),
                Map.entry("grok", Set.of("agent", "stdio", "headless", "serve", "leader", "--always-approve",
                        "--yolo", "--no-auto-update", "--no-alt-screen", "-p", "--print", "--single",
                        "--output-format", "--permission-mode", "-m", "--model", "--reasoning-effort", "--effort",
                        "-r", "--resume", "-c", "--continue", "-s", "--session-id", "--system-prompt-override",
                        "--cwd", "-w", "--worktree", "--ref", "--fork-session")),
                Map.entry("hermes", Set.of("acp")),
                Map.entry("kimi", Set.of("acp")),
                Map.entry("kiro", Set.of("acp", "-a", "--trust-all-tools", "--trust-tools")),
                Map.entry("mcode", Set.of("acp", "login", "--region", "-h", "--help")),
                Map.entry("muse", Set.of("serve", "exec", "resume", "login", "logout", "auth", "--yolo", "--print",
                        "-h", "--help")),
                Map.entry("openclaw", Set.of("--local", "--json", "--session-id", "--message", "--model",
                        "--system-prompt")),
                Map.entry("opencode", Set.of("--format", "--dir", "--variant", "--dangerously-skip-permissions")),
                Map.entry("pi", Set.of("-p", "--print", "--mode", "--session", "--thinking")),
                Map.entry("qoder", qoder),
                Map.entry("qoderclicn", qoder),
                Map.entry("qwen", Set.of("-p", "--prompt", "-i", "--prompt-interactive", "-o", "--output-format",
                        "-m", "--model", "-r", "--resume", "-c", "--continue", "--chat-recording", "--mcp-config",
                        "--safe-mode", "--yolo", "-y", "--approval-mode", "--core-tools")),
                Map.entry("qwenpaw", Set.of("acp", "--workspace")),
                Map.entry("reasonix", Set.of("acp", "--model", "--profile", "--planner", "--sandbox-network",
                        "--sandbox-bash", "--workspace-only")),
                Map.entry("traecli", Set.of("acp", "serve", "-y", "--yolo", "-p", "--print", "--output-format",
                        "--permission-mode")),
                Map.entry("zcode", Set.of("app-server", "agent-server", "--prepare-storage", "--surface",
                        "--prompt", "-p", "tui", "version", "--version", "-v", "--help", "-h")),
                Map.entry("zeroclaw", Set.of("acp", "--help", "-h", "login", "auth", "--login", "--auth",
                        "--agent", "--agent-alias")));
    }
}
