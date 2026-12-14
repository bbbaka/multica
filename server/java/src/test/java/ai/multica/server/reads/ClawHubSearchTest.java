package ai.multica.server.reads;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ClawHubSearchTest {
    private HttpServer server;
    private ClawHubSearch search;
    private final AtomicInteger stats = new AtomicInteger();

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        search = new ClawHubSearch(URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/"));
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().toString();
            int code = 200;
            String body = "{}";
            if (path.equals("/search?q=one+%26+two")) {
                body = "{\"results\":[{\"slug\":\"first\",\"ownerHandle\":\"a/b\",\"displayName\":\"Example\"},"
                        + "{\"slug\":\"second\",\"summary\":\"Other\"},{\"slug\":\"missing\"},"
                        + "{\"slug\":\"fallback\"},".repeat(7) + "{\"slug\":\"last\"}]}";
            } else if (path.startsWith("/skills/")) {
                stats.incrementAndGet();
                switch (path) {
                    case "/skills/first" -> body = "{\"skill\":{\"stats\":{\"installsAllTime\":8,\"installsCurrent\":2}}}";
                    case "/skills/second" -> body = "{\"skill\":{\"stats\":{\"installsCurrent\":2}}}";
                    case "/skills/missing" -> code = 404;
                }
            } else if (path.equals("/search?q=malformed")) {
                body = "{";
            } else {
                code = 503;
            }
            byte[] bytes = body.getBytes(UTF_8);
            exchange.sendResponseHeaders(code, bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void queryEncodingOrderingAndBoundedOptionalInstallCounts() {
        var result = search.search(" one & two ");
        assertThat(result.getStatusCode().value()).isEqualTo(200);
        var rows = (List<?>) result.getBody();
        assertThat(rows).hasSize(11);
        assertThat(rows.getFirst()).isEqualTo(new ClawHubSearch.Candidate(
                "Example", "https://clawhub.ai/a%2Fb/first", "clawhub.ai", null, 8L, null, ""));
        assertThat(rows.get(1)).isEqualTo(new ClawHubSearch.Candidate(
                "second", "https://clawhub.ai/second", "clawhub.ai", null, 2L, null, "Other"));
        assertThat(((ClawHubSearch.Candidate) rows.get(2)).installCount()).isNull();
        assertThat(((ClawHubSearch.Candidate) rows.getLast()).installCount()).isNull();
        assertThat(stats.get()).isEqualTo(10);
    }

    @Test
    void searchErrorsAreNotReportedAsEmptyResults() {
        assertThat(search.search(" ").getStatusCode().value()).isEqualTo(400);
        assertThat(search.search("malformed").getBody()).isEqualTo(Map.of("code", "upstream_unavailable",
                "error", "failed to parse ClawHub search response"));
        var failed = search.search("down");
        assertThat(failed.getStatusCode().value()).isEqualTo(502);
        assertThat(failed.getBody()).isEqualTo(Map.of("code", "upstream_unavailable",
                "error", "ClawHub search returned status 503"));
    }
}
