package ai.multica.server.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.DatabaseReads;
import ai.multica.server.ws.RealtimeMetrics;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"METRICS_ADDR=127.0.0.1:0", "REDIS_URL=", "DATABASE_REPLICA_URL=", "JWT_SECRET=local-metrics", "MULTICA_CLOUD_URL="})
class MetricsListenerTest {
    @LocalServerPort int port;
    @Autowired @Qualifier("metricsListener") IsolatedServer metrics;
    @Autowired RealtimeMetrics realtime;
    @Autowired DatabaseReads reads;

    private HttpResponse<String> get(HttpClient client, int target, String path, String accept) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + target + path))
                .header("Accept", accept).header("X-Client-Platform", "web").GET().build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void scrapeHasOnlyBoundedLabelsAndIsUnavailableOnPublicSocket() throws Exception {
        int scrape = metrics.address().getPort();
        try (var client = HttpClient.newHttpClient()) {
            assertThat(get(client, port, "/metrics", "*/*").statusCode()).isEqualTo(404);
            assertThat(get(client, scrape, "/api/config", "*/*").statusCode()).isEqualTo(404);
            assertThat(get(client, port, "/api/config", "*/*").statusCode()).isEqualTo(200);
            get(client, port, "/api/issues/custom-private-value", "*/*");
            get(client, port, "/healthz", "*/*");
            reads.read(DatabaseReads.Business.ISSUE_LIST, ignored -> 1);
            realtime.recordConnect();
            realtime.recordDaemonConnect();
            try {
                var result = get(client, scrape, "/metrics", "text/plain");
                assertThat(result.statusCode()).isEqualTo(200);
                assertThat(result.body()).contains("multica_build_info", "multica_http_requests_total", "route=\"/api/config\"",
                        "multica_http_request_duration_seconds_bucket", "multica_http_requests_by_client_total",
                        "multica_realtime_active_connections 1", "multica_daemonws_active_connections 1",
                        "multica_channel_media_reconciler_objects_deleted_total 0",
                        "multica_channel_media_reconciler_tombstone_referenced_total 0",
                        "multica_db_pool_max_conns{role=\"primary\"}", "multica_db_read_routes_total",
                        "business=\"issue_list\"", "reason=\"replica_disabled\"", "jvm_memory").doesNotContain("custom-private-value", "/healthz");
                var open = get(client, scrape, "/metrics", "application/openmetrics-text");
                assertThat(open.headers().firstValue("Content-Type").orElse("")).startsWith("application/openmetrics-text");
                assertThat(open.body().stripTrailing()).endsWith("# EOF");
            } finally {
                realtime.recordDisconnect();
                realtime.recordDaemonDisconnect();
            }
        }
    }

    @Test
    void optionalListenersRespectConfiguredAddresses() {
        assertThat(IsolatedServer.parseAddress("")).isNull();
        assertThat(IsolatedServer.parseAddress("127.0.0.1:9000").getAddress().isLoopbackAddress()).isTrue();
        assertThat(IsolatedServer.parseAddress("[::1]:9000").getAddress().isLoopbackAddress()).isTrue();
        assertThat(IsolatedServer.parseAddress(":8999").getAddress().isAnyLocalAddress()).isTrue();
        for (var address : new String[]{"-1", "host:abc", "localhost:65536", "::1:80"}) {
            assertThatThrownBy(() -> IsolatedServer.parseAddress(address)).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
