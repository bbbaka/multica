package ai.multica.server.channels;

import ai.multica.server.ProviderResponses;
import ai.multica.server.channels.GitHubSnapshotRefresh.Address;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.core.env.Environment;
import org.springframework.web.util.UriUtils;

/** Fetches a consistent REST snapshot without following links or redirects with the installation token. */
final class GitHubSnapshotClient {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER).build();
    private final Map<Long, Token> tokens = new ConcurrentHashMap<>();
    private final Map<Long, ReentrantLock> locks = new ConcurrentHashMap<>();
    private final String app;
    private final String pem;
    private final String api;

    GitHubSnapshotClient(Environment env) {
        app = env.getProperty("GITHUB_APP_ID", "").strip();
        pem = env.getProperty("GITHUB_APP_PRIVATE_KEY", "").strip();
        api = env.getProperty("MULTICA_GITHUB_API_BASE_URL", "https://api.github.com").replaceAll("/+$", "");
    }

    private record Token(String value, Instant expiresAt, boolean actions) {
        @Override public String toString() { return "GitHub installation token"; }
    }

    record Check(String name, String status, String conclusion, String link, boolean legacy) {}

    record Snapshot(String head, String mergeable, String mergeState, List<Check> checks) {
        String rollup() {
            if (checks.isEmpty()) return null;
            boolean pending = false;
            for (Check check : checks) {
                if (!"completed".equals(check.status())) pending = true;
                else if (outcome(check.conclusion()).equals("FAILURE")) return "FAILURE";
            }
            return pending ? "PENDING" : "SUCCESS";
        }

        boolean decided() {
            return !"UNKNOWN".equals(mergeable) && checks.stream().allMatch(c -> "completed".equals(c.status()));
        }
    }

    static final class RateLimit extends IOException {
        final Duration pause;
        RateLimit(Duration pause) { this.pause = pause; }
    }

    Snapshot fetch(Address address) throws GeneralSecurityException, IOException, InterruptedException {
        Token token = token(address.installationId());
        String repo = "/repos/" + path(address.owner()) + "/" + path(address.repo());
        String pull = repo + "/pulls/" + address.number();
        String head = request(pull, token.value(), false).at("/head/sha").asText("");
        require(!head.isBlank());
        String commit = repo + "/commits/" + path(head);
        var runs = pages(token, commit + "/check-runs?filter=latest", "check_runs");
        var statuses = pages(token, commit + "/status", "statuses");
        var seen = new HashSet<Long>();
        for (JsonNode run : runs) {
            long id = run.path("id").asLong();
            require(id > 0 && seen.add(id) && !run.path("name").asText("").isBlank()
                    && head.equals(run.path("head_sha").asText("")));
        }
        var skipped = superseded(token, repo, head, runs);
        var checks = new ArrayList<Check>();
        for (JsonNode run : runs) {
            if (skipped.contains(run.at("/check_suite/id").asLong())) continue;
            String status = run.path("status").asText("").toLowerCase(Locale.ROOT);
            String conclusion = run.path("conclusion").asText("").toLowerCase(Locale.ROOT);
            if (!status.equals("completed") || outcome(conclusion).equals("PENDING")) {
                status = status.equals("in_progress") ? status : "queued";
                conclusion = null;
            }
            checks.add(new Check(run.path("name").asText(), status, conclusion, run.path("details_url").asText(null), false));
        }
        var contexts = new HashSet<String>();
        for (JsonNode entry : statuses) {
            String name = entry.path("context").asText("");
            require(!name.isEmpty() && contexts.add(name));
            String state = entry.path("state").asText("").toLowerCase(Locale.ROOT);
            String status = switch (state) {
                case "success", "failure", "error" -> "completed";
                case "pending" -> "in_progress";
                default -> "queued";
            };
            checks.add(new Check(name, status, status.equals("completed") ? state : null,
                    entry.path("target_url").asText(null), true));
        }
        JsonNode latest = request(pull, token.value(), false);
        require(head.equals(latest.at("/head/sha").asText("")));
        JsonNode mergeable = latest.path("mergeable");
        String verdict = !mergeable.isBoolean() ? "UNKNOWN" : mergeable.asBoolean() ? "MERGEABLE" : "CONFLICTING";
        String state = latest.path("mergeable_state").asText("").toUpperCase(Locale.ROOT);
        return new Snapshot(head, verdict, !mergeable.isBoolean() || state.isEmpty() ? "UNKNOWN" : state, checks);
    }

    private static String path(String value) throws IOException {
        require(!value.isBlank() && !value.equals(".") && !value.equals(".."));
        return UriUtils.encodePathSegment(value, StandardCharsets.UTF_8);
    }

    private static String outcome(String conclusion) {
        return switch (conclusion) {
            case "failure", "cancelled", "timed_out", "action_required", "startup_failure", "stale", "error" -> "FAILURE";
            case "success", "neutral", "skipped" -> "SUCCESS";
            default -> "PENDING";
        };
    }

    // Only a newer run of the same workflow and event can supersede a cancelled suite.
    private Set<Long> superseded(Token token, String repo, String head, List<JsonNode> runs)
            throws IOException, InterruptedException {
        if (!token.actions()) return Set.of();
        Set<Long> shown = new HashSet<>(), running = new HashSet<>();
        boolean failed = false;
        for (JsonNode run : runs) {
            long suite = run.at("/check_suite/id").asLong();
            if (suite <= 0 || !"github-actions".equals(run.at("/app/slug").asText())) continue;
            shown.add(suite);
            if (!"completed".equalsIgnoreCase(run.path("status").asText())) running.add(suite);
            else if (outcome(run.path("conclusion").asText("").toLowerCase(Locale.ROOT)).equals("FAILURE")) failed = true;
        }
        if (!failed || shown.size() < 2) return Set.of();
        var workflows = pages(token, repo + "/actions/runs?exclude_pull_requests=true&head_sha="
                + UriUtils.encode(head, StandardCharsets.UTF_8), "workflow_runs");
        record Trigger(long workflow, String event) {
            Trigger(JsonNode run) { this(run.path("workflow_id").asLong(), run.path("event").asText("")); }
        }
        var newest = new HashMap<Trigger, JsonNode>();
        var ids = new HashSet<Long>();
        for (JsonNode run : workflows) {
            long id = run.path("id").asLong();
            require(id > 0 && ids.add(id) && run.path("workflow_id").asLong() > 0 && run.path("check_suite_id").asLong() > 0
                    && head.equals(run.path("head_sha").asText()));
            newest.merge(new Trigger(run), run, (old, current) -> old.path("id").asLong() > id ? old : current);
        }
        var skipped = new HashSet<Long>();
        for (JsonNode run : workflows) {
            JsonNode latest = newest.get(new Trigger(run));
            long suite = latest.path("check_suite_id").asLong();
            if (latest != run && "cancelled".equalsIgnoreCase(run.path("conclusion").asText()) && shown.contains(suite)
                    && (running.contains(suite) || "completed".equalsIgnoreCase(latest.path("status").asText()))) {
                skipped.add(run.path("check_suite_id").asLong());
            }
        }
        return skipped;
    }

    private List<JsonNode> pages(Token token, String path, String collection) throws IOException, InterruptedException {
        List<JsonNode> rows = new ArrayList<>();
        int total = -1;
        for (int page = 1; page <= 100; page++) {
            JsonNode data = request(path + (path.contains("?") ? "&" : "?") + "per_page=100&page=" + page, token.value(), false);
            JsonNode count = data.path("total_count"), entries = data.path(collection);
            require(count.isIntegralNumber() && count.canConvertToInt() && count.asInt() >= 0
                    && entries.isArray() && entries.size() <= 100);
            if (total == -1) total = count.asInt();
            require(total == count.asInt() && rows.size() + entries.size() <= total);
            entries.forEach(rows::add);
            if (rows.size() == total) return rows;
            require(!entries.isEmpty());
        }
        throw new IOException("GitHub snapshot exceeds page limit");
    }

    private Token token(long installation) throws GeneralSecurityException, IOException, InterruptedException {
        var lock = locks.computeIfAbsent(installation, id -> new ReentrantLock());
        lock.lockInterruptibly();
        try {
            var cached = tokens.get(installation);
            Instant now = Instant.now();
            if (cached != null && cached.expiresAt().isAfter(now.plusSeconds(300))) return cached;
            String jwt = ChannelCryptoSupport.signGitHubAppJwt(app, pem, now);
            JsonNode result = request("/app/installations/" + installation + "/access_tokens", jwt, true);
            String value = result.path("token").asText("");
            require(!value.isEmpty());
            Instant expires;
            try {
                expires = Instant.parse(result.path("expires_at").asText(""));
            } catch (DateTimeParseException ignored) {
                expires = now.plusSeconds(3600);
            }
            boolean actions = Set.of("read", "write", "admin").contains(result.at("/permissions/actions").asText(""));
            Token token = new Token(value, expires, actions);
            tokens.put(installation, token);
            return token;
        } finally {
            lock.unlock();
        }
    }

    private JsonNode request(String path, String bearer, boolean mint) throws IOException, InterruptedException {
        var builder = HttpRequest.newBuilder(URI.create(api + path)).timeout(Duration.ofSeconds(20))
                .header("Accept", "application/vnd.github+json").header("Authorization", "Bearer " + bearer);
        if (mint) builder.POST(HttpRequest.BodyPublishers.noBody());
        else builder.header("X-GitHub-Api-Version", "2022-11-28").GET();
        var response = http.send(builder.build(), ProviderResponses.bounded(mint ? 1 << 20 : 8 << 20, Duration.ofSeconds(20)));
        int status = response.statusCode();
        byte[] body = response.body();
        var headers = response.headers();
        String retry = headers.firstValue("Retry-After").orElse("");
        if (status == 429 || (status == 403 && (!retry.isEmpty()
                || "0".equals(headers.firstValue("X-RateLimit-Remaining").orElse(""))
                || rateMessage(body)))) {
            long delay = 60;
            try {
                if (!retry.isEmpty()) {
                    long seconds = Long.parseLong(retry.strip());
                    if (seconds >= 0) delay = seconds;
                } else {
                    long reset = headers.firstValueAsLong("X-RateLimit-Reset").orElse(0);
                    long remaining = reset - Instant.now().getEpochSecond();
                    if (remaining > 0) delay = remaining;
                }
            } catch (NumberFormatException ignored) {
                // Fall back to one minute.
            }
            throw new RateLimit(Duration.ofSeconds(Math.clamp(delay, 1, 300)));
        }
        require(status == 200 || mint && status == 201);
        JsonNode parsed = ChannelCryptoSupport.JSON.readTree(body);
        require(parsed != null && parsed.isObject());
        return parsed;
    }

    private static boolean rateMessage(byte[] body) {
        try {
            String message = ChannelCryptoSupport.JSON.readTree(body).path("message").asText("").toLowerCase(Locale.ROOT);
            return message.contains("secondary rate limit") || message.contains("abuse detection");
        } catch (IOException ignored) {
            return false;
        }
    }

    private static void require(boolean valid) throws IOException {
        if (!valid) throw new IOException("Invalid GitHub API response");
    }
}
