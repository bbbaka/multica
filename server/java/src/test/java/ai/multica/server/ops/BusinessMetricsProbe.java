package ai.multica.server.ops;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/** Count a single bounded label set from the same endpoint scraped by Prometheus. */
public final class BusinessMetricsProbe {
    private BusinessMetricsProbe() {}

    public static long counter(IsolatedServer metrics, String name, String... labels) throws Exception {
        int port = metrics.address().getPort();
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics"))
                .header("Accept", "text/plain").GET().build();
        String text;
        try (var client = HttpClient.newHttpClient()) {
            var response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            text = response.body();
        }
        long count = 0;
        for (String line : text.lines().filter(row -> row.startsWith("multica_" + name + "_total{")).toList()) {
            boolean matches = true;
            for (String label : labels) {
                if (!line.contains(label)) matches = false;
            }
            if (matches) count += (long) Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
        }
        return count;
    }
}
