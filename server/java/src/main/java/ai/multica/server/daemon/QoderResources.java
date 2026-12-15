package ai.multica.server.daemon;

import ai.multica.server.channels.GitHubAndVcsService;
import ai.multica.server.daemon.QoderJournal.Run;
import ai.multica.server.daemon.QoderSession.Rejected;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Only the transient request copies contain repository credentials. */
final class QoderResources {
    private static final String PREFIX = "https://github.com/";
    private static final Pattern COMMIT = Pattern.compile("[a-fA-F0-9]{40}([a-fA-F0-9]{24})?");
    private static final Duration REFRESH = Duration.ofMinutes(45);
    private final QoderSession session;
    private final GitHubAndVcsService github;

    QoderResources(QoderSession session, GitHubAndVcsService github) {
        this.session = session;
        this.github = github;
    }

    static String key(String raw) {
        if (raw == null || !raw.startsWith(PREFIX)) return null;
        try {
            URI uri = URI.create(raw);
            if (!"github.com".equals(uri.getRawAuthority()) || uri.getRawQuery() != null
                    || uri.getRawFragment() != null || uri.getRawPath().contains("%")) return null;
            String path = uri.getPath().substring(1);
            if (path.endsWith("/")) path = path.substring(0, path.length() - 1);
            if (path.endsWith(".git")) path = path.substring(0, path.length() - 4);
            String[] parts = path.split("/", -1);
            if (parts.length != 2) return null;
            for (String part : parts) {
                if (part.isBlank() || ".".equals(part) || "..".equals(part)) return null;
            }
            return PREFIX + path.toLowerCase(Locale.ROOT);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    static ObjectNode repository(String url, String ref) {
        if (key(url) == null) throw new Rejected("repositories must use an HTTPS github.com URL without credentials");
        if (ref.startsWith("refs/tags/") || COMMIT.matcher(ref).matches()) {
            throw new Rejected("Qoder Cloud Agents supports branch refs only");
        }
        var row = JsonNodeFactory.instance.objectNode().put("type", "github_repository").put("url", url);
        String branch = ref.startsWith("refs/heads/") ? ref.substring("refs/heads/".length()) : ref;
        if (!branch.isEmpty()) row.putObject("checkout").put("type", "branch").put("name", branch);
        return row;
    }

    record Authorized(List<ObjectNode> repositories, String fingerprint, boolean rotating) {
        @Override public String toString() { return "Authorized[repositories=" + repositories.size() + "]"; }
    }

    Authorized authorize(List<ObjectNode> resources) {
        List<ObjectNode> copies = new ArrayList<>();
        StringBuilder fingerprint = new StringBuilder("multica-qoder-resources-v1\n");
        boolean rotating = false;
        for (ObjectNode resource : resources) {
            String key = key(resource.path("url").asText());
            if (key == null) throw new Rejected("invalid repository resource");
            String token = session.settings.github_tokens().getOrDefault(key, "");
            String identity = token;
            if (token.isEmpty()) {
                String[] parts = key.substring(PREFIX.length()).split("/");
                try {
                    var grant = github.grantRepository(session.workspace, parts[0], parts[1], session.remote.deadlineNanos());
                    if (grant == null) throw new Rejected("no GitHub credential configured for project repository");
                    token = grant.token();
                    identity = "github_app:" + grant.installation();
                    rotating = true;
                } catch (GitHubAndVcsService.GrantFailure error) {
                    throw new Rejected(error.getMessage());
                }
            }
            copies.add(resource.deepCopy().put("authorization_token", token));
            fingerprint.append(key).append('\0').append(resource.path("checkout").path("name").asText(""))
                    .append('\0').append(identity).append('\n');
        }
        return new Authorized(copies, DaemonRuntimeCatalog.sha256Hex(fingerprint.toString()), rotating);
    }

    private String resourceId(String path, String key) {
        String page = "";
        for (int i = 0; i < 100; i++) {
            var result = session.remote.get(path + (page.isEmpty() ? "" : "?page="
                    + URLEncoder.encode(page, StandardCharsets.UTF_8)));
            for (var item : result.path("data")) {
                if ("github_repository".equals(item.path("type").asText())
                        && key.equals(key(item.path("url").asText()))) {
                    return item.path("id").asText("");
                }
            }
            page = result.path("next_page").asText("");
            if (page.isEmpty()) return "";
        }
        throw new QoderApi.Failure(0, "resource_list_unsettled");
    }

    boolean rotate(Run run, Authorized authorized) {
        String path = run.sessionPath() + "/resources";
        try {
            for (var repo : authorized.repositories()) {
                String id = resourceId(path, key(repo.path("url").asText()));
                if (id.isEmpty()) return false;
                session.remote.post(path + "/" + QoderApi.segment(id),
                        Map.of("authorization_token", repo.path("authorization_token").asText()));
            }
            return true;
        } catch (QoderApi.Failure failure) {
            if (failure.rejected()) return false;
            throw failure;
        }
    }

    void refresh(Run run) {
        Instant now = Instant.now();
        if (run.credentialIssuedAt == null || now.isBefore(run.credentialIssuedAt.plus(REFRESH))) return;
        try {
            var authorized = authorize(run.resources);
            run.credentialIssuedAt = authorized.rotating() && rotate(run, authorized) ? now : null;
        } catch (Rejected | QoderApi.Failure failure) {
            run.credentialIssuedAt = now.minus(REFRESH).plusSeconds(60);
        }
        session.persist();
    }
}
