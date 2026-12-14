package ai.multica.server.reads;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.util.UriUtils;

@Service
class ClawHubSearch {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final JsonMapper JSON = JsonMapper.builder().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();
    private static final int STATS_LIMIT = 10;
    private final URI api;
    private final HttpClient client;

    ClawHubSearch() {
        this(URI.create("https://clawhub.ai/api/v1/"));
    }

    ClawHubSearch(URI api) {
        this.api = api;
        client = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
    }

    record Candidate(String name, String url, String source, String repo, Long installCount, Long gitHubStars,
                     String description) {}
    private record Results(List<Result> results) {}
    private record Result(String slug, String displayName, String summary, String ownerHandle) {}
    private record Detail(Entry skill) {}
    private record Entry(Stats stats) {}
    private record Stats(long installsAllTime, long installsCurrent) {}

    ResponseEntity<?> search(String query) {
        query = Objects.toString(query, "").strip();
        if (query.isEmpty()) return ResponseEntity.badRequest().body(Map.of("error", "query is required"));
        try {
            var response = get("search?q=" + URLEncoder.encode(query, UTF_8));
            if (response.statusCode() != 200) {
                return unavailable("ClawHub search returned status " + response.statusCode());
            }
            var results = JSON.readValue(response.body(), Results.class);
            var items = new ArrayList<Candidate>();
            if (results != null && results.results() != null) {
                int position = 0;
                for (var row : results.results()) {
                    boolean stats = position++ < STATS_LIMIT;
                    if (row == null || row.slug() == null || row.slug().isEmpty()) continue;
                    String slug = UriUtils.encodePathSegment(row.slug(), UTF_8);
                    String owner = Objects.toString(row.ownerHandle(), "");
                    String path = owner.isEmpty() ? slug : UriUtils.encodePathSegment(owner, UTF_8) + "/" + slug;
                    String name = Objects.toString(row.displayName(), "");
                    items.add(new Candidate(name.isEmpty() ? row.slug() : name, "https://clawhub.ai/" + path,
                            "clawhub.ai", null, stats ? count(slug) : null, null, Objects.toString(row.summary(), "")));
                }
            }
            return ResponseEntity.ok(items);
        } catch (JsonProcessingException e) {
            return unavailable("failed to parse ClawHub search response");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return unavailable("failed to reach ClawHub: request interrupted");
        } catch (IOException e) {
            return unavailable("failed to reach ClawHub: " + e.getClass().getSimpleName());
        }
    }

    private Long count(String slug) throws InterruptedException {
        if (".".equals(slug) || "..".equals(slug)) return null;
        try {
            var response = get("skills/" + slug);
            if (response.statusCode() != 200) return null;
            var detail = JSON.readValue(response.body(), Detail.class);
            if (detail == null || detail.skill() == null || detail.skill().stats() == null) return 0L;
            var stats = detail.skill().stats();
            return stats.installsAllTime() > 0 ? stats.installsAllTime() : stats.installsCurrent();
        } catch (IOException e) {
            return null;
        }
    }

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(api.resolve(path)).timeout(TIMEOUT).GET().build();
        return client.send(request, HttpResponse.BodyHandlers.ofString(UTF_8));
    }

    private static ResponseEntity<?> unavailable(String message) {
        return ResponseEntity.status(502).body(Map.of("code", "upstream_unavailable", "error", message));
    }
}
