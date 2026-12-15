package ai.multica.server.workspaces;

import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Validates and normalizes workspace repository references, sparse-checkout paths, and workspace
 * settings JSONB (including {@code agent_git_identity_mode} and legacy PR auto-complete switches).
 */
public final class WorkspaceRepoValidator {
    static final String PR_AUTO_COMPLETE_LEGACY_KEY = "github_auto_complete_on_pr_merge_enabled";
    static final String PR_AUTO_REVIEW_KEY = "github_auto_in_review_on_pr_open_enabled";
    static final String PR_AUTO_DONE_KEY = "github_auto_done_on_pr_merge_enabled";
    static final String AGENT_GIT_IDENTITY_MODE_KEY = "agent_git_identity_mode";

    private static final Pattern SCP_GIT_URL =
            Pattern.compile("^[A-Za-z0-9._-]+@[A-Za-z0-9.-]+:[A-Za-z0-9._/~-]+$");

    private WorkspaceRepoValidator() {}

    static void validateAndReconcileSettings(ObjectNode stored, JsonNode incomingNode) {
        if (incomingNode == null || incomingNode.isNull()) {
            return;
        }
        if (!incomingNode.isObject()) {
            return;
        }
        ObjectNode incoming = (ObjectNode) incomingNode;
        validateAgentGitIdentityMode(incoming);
        reconcilePrMergeSettings(stored, incoming);
    }

    static void validateAgentGitIdentityMode(ObjectNode incoming) {
        if (!incoming.has(AGENT_GIT_IDENTITY_MODE_KEY)) {
            return;
        }
        JsonNode modeNode = incoming.get(AGENT_GIT_IDENTITY_MODE_KEY);
        if (modeNode == null || modeNode.isNull()) {
            incoming.remove(AGENT_GIT_IDENTITY_MODE_KEY);
            return;
        }
        if (!modeNode.isTextual()) {
            throw HttpFailure.error(400, "agent_git_identity_mode must be \"host\" or \"bot\"");
        }
        String mode = modeNode.asText().strip();
        if (mode.isEmpty()) {
            incoming.remove(AGENT_GIT_IDENTITY_MODE_KEY);
            return;
        }
        if (!"host".equals(mode) && !"bot".equals(mode)) {
            throw HttpFailure.error(400, "agent_git_identity_mode must be \"host\" or \"bot\"");
        }
        incoming.put(AGENT_GIT_IDENTITY_MODE_KEY, mode);
    }

    static void reconcilePrMergeSettings(ObjectNode stored, ObjectNode incoming) {
        boolean hasNewReview = incoming.has(PR_AUTO_REVIEW_KEY) && incoming.get(PR_AUTO_REVIEW_KEY).isBoolean();
        boolean hasNewDone = incoming.has(PR_AUTO_DONE_KEY) && incoming.get(PR_AUTO_DONE_KEY).isBoolean();
        boolean hasLegacy =
                incoming.has(PR_AUTO_COMPLETE_LEGACY_KEY) && incoming.get(PR_AUTO_COMPLETE_LEGACY_KEY).isBoolean();

        if (hasNewReview || hasNewDone) {
            boolean doneVal = hasNewDone
                    ? incoming.get(PR_AUTO_DONE_KEY).asBoolean()
                    : (stored != null
                            && stored.has(PR_AUTO_DONE_KEY)
                            && stored.get(PR_AUTO_DONE_KEY).isBoolean()
                            && stored.get(PR_AUTO_DONE_KEY).asBoolean());
            incoming.put(PR_AUTO_COMPLETE_LEGACY_KEY, doneVal);
            return;
        }

        if (hasLegacy) {
            boolean legacyVal = incoming.get(PR_AUTO_COMPLETE_LEGACY_KEY).asBoolean();
            Boolean storedLegacy = (stored != null
                            && stored.has(PR_AUTO_COMPLETE_LEGACY_KEY)
                            && stored.get(PR_AUTO_COMPLETE_LEGACY_KEY).isBoolean())
                    ? stored.get(PR_AUTO_COMPLETE_LEGACY_KEY).asBoolean()
                    : null;
            if (storedLegacy == null || storedLegacy != legacyVal) {
                incoming.put(PR_AUTO_REVIEW_KEY, legacyVal);
                incoming.put(PR_AUTO_DONE_KEY, legacyVal);
            }
        }
    }

    static ArrayNode validateAndNormalizeRepos(JsonNode reposNode, ObjectMapper mapper) {
        if (reposNode == null || !reposNode.isArray()) {
            throw HttpFailure.error(400, "repos must be an array of repository objects");
        }
        ArrayNode out = mapper.createArrayNode();
        Set<String> seenUrls = new LinkedHashSet<>();
        int i = 0;
        for (JsonNode item : reposNode) {
            if (item == null || !item.isObject()) {
                throw HttpFailure.error(400, "repos must be an array of repository objects");
            }
            JsonNode urlNode = item.get("url");
            if (urlNode != null && !urlNode.isNull() && !urlNode.isTextual()) {
                throw HttpFailure.error(400, "repos must be an array of repository objects");
            }
            String url = urlNode == null || urlNode.isNull() ? "" : urlNode.asText().strip();
            if (url.isEmpty()) {
                throw HttpFailure.error(400, "repos[" + i + "]: url is required");
            }
            if (!isValidGitRepoUrl(url)) {
                throw HttpFailure.error(400, "repos[" + i + "]: url must be a valid http(s) or ssh git URL");
            }

            JsonNode descNode = item.get("description");
            if (descNode != null && !descNode.isNull() && !descNode.isTextual()) {
                throw HttpFailure.error(400, "repos must be an array of repository objects");
            }
            String description = descNode == null || descNode.isNull() ? "" : descNode.asText().strip();

            List<String> rawSparsePaths = new ArrayList<>();
            JsonNode sparseNode = item.get("sparse_paths");
            if (sparseNode != null && !sparseNode.isNull()) {
                if (!sparseNode.isArray()) {
                    throw HttpFailure.error(400, "repos must be an array of repository objects");
                }
                for (JsonNode sp : sparseNode) {
                    if (sp == null || !sp.isTextual()) {
                        throw HttpFailure.error(400, "repos must be an array of repository objects");
                    }
                    rawSparsePaths.add(sp.asText());
                }
            }
            List<String> sparsePaths;
            try {
                sparsePaths = normalizeSparsePaths(rawSparsePaths);
            } catch (IllegalArgumentException e) {
                throw HttpFailure.error(400, "repos[" + i + "]: " + e.getMessage());
            }

            if (seenUrls.add(url)) {
                ObjectNode normalized = mapper.createObjectNode();
                normalized.put("url", url);
                if (!description.isEmpty()) {
                    normalized.put("description", description);
                }
                if (!sparsePaths.isEmpty()) {
                    ArrayNode spArr = normalized.putArray("sparse_paths");
                    for (String sp : sparsePaths) {
                        spArr.add(sp);
                    }
                }
                out.add(normalized);
            }
            i++;
        }
        return out;
    }

    static boolean isValidGitRepoUrl(String url) {
        if (url == null || url.isEmpty()) {
            return false;
        }
        for (int i = 0; i < url.length(); i++) {
            char c = url.charAt(i);
            if (Character.isWhitespace(c) || c < 0x20 || c == 0x7f) {
                return false;
            }
        }
        if (url.startsWith("-")) {
            return false;
        }
        if (SCP_GIT_URL.matcher(url).matches()) {
            int colon = url.indexOf(':');
            String hostPart = url.substring(url.indexOf('@') + 1, colon);
            String pathPart = url.substring(colon + 1);
            return !hostPart.startsWith("-")
                    && !pathPart.isEmpty()
                    && !pathPart.equals("/")
                    && !pathPart.startsWith("-");
        }
        try {
            URI uri = new URI(url);
            String scheme = uri.getScheme();
            if (scheme == null) {
                return false;
            }
            String lowerScheme = scheme.toLowerCase(Locale.ROOT);
            if (!"https".equals(lowerScheme) && !"http".equals(lowerScheme) && !"ssh".equals(lowerScheme)) {
                return false;
            }
            String host = uri.getHost();
            if (host == null || host.isEmpty() || host.startsWith("-")) {
                return false;
            }
            String path = uri.getRawPath();
            if (path == null || path.isEmpty() || "/".equals(path)) {
                return false;
            }
            return uri.getRawQuery() == null && uri.getRawFragment() == null;
        } catch (Exception e) {
            return false;
        }
    }

    public static List<String> normalizeSparsePaths(List<String> paths) {
        if (paths == null || paths.isEmpty()) {
            return List.of();
        }
        Set<String> seen = new LinkedHashSet<>();
        for (String raw : paths) {
            seen.add(normalizeSparsePath(raw));
        }
        return List.copyOf(seen);
    }

    static String normalizeSparsePath(String raw) {
        if (raw == null) {
            throw new IllegalArgumentException("invalid sparse checkout path: path must not be empty");
        }
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == 0 || c == '\r' || c == '\n') {
                throw new IllegalArgumentException("invalid sparse checkout path: contains control characters");
            }
        }
        String s = raw.strip();
        if (s.isEmpty()) {
            throw new IllegalArgumentException("invalid sparse checkout path: path must not be empty");
        }
        if (s.length() >= 2 && s.charAt(1) == ':') {
            throw new IllegalArgumentException("invalid sparse checkout path: must be a relative path");
        }
        if (s.startsWith("/") || s.startsWith("\\")) {
            throw new IllegalArgumentException("invalid sparse checkout path: must be a relative path");
        }
        String slash = s.replace('\\', '/');
        while (slash.endsWith("/")) {
            slash = slash.substring(0, slash.length() - 1);
        }
        if (slash.isEmpty()) {
            throw new IllegalArgumentException("invalid sparse checkout path: must be a relative directory path");
        }
        String[] segments = slash.split("/", -1);
        for (String seg : segments) {
            if (seg.isEmpty() || ".".equals(seg) || "..".equals(seg)) {
                throw new IllegalArgumentException("invalid sparse checkout path: contains disallowed path segment");
            }
            if (".git".equals(seg)) {
                throw new IllegalArgumentException("invalid sparse checkout path: must not reference .git");
            }
        }
        return String.join("/", segments);
    }
}
