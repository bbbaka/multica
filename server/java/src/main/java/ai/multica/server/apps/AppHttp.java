package ai.multica.server.apps;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

@Component
class AppHttp {
    static final class Upstream extends RuntimeException {
        final int status;
        Upstream(int status) {
            super("app provider request failed");
            this.status = status;
        }
    }

    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER).build();
    private final AppStore db;

    AppHttp(AppStore db) {
        this.db = db;
    }

    static String escape(String input) {
        return URLEncoder.encode(input, UTF_8).replace("+", "%20");
    }

    static String form(Map<String, ?> fields) {
        return fields.entrySet().stream().map(e -> URLEncoder.encode(e.getKey(), UTF_8)
                + "=" + URLEncoder.encode(e.getValue().toString(), UTF_8)).collect(Collectors.joining("&"));
    }

    HttpResponse<byte[]> send(String method, String url, Map<String, String> headers, byte[] body) {
        try {
            var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(60))
                    .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body));
            headers.forEach(request::setHeader);
            return client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new Upstream(0);
        } catch (IOException | IllegalArgumentException ex) {
            throw new Upstream(0);
        }
    }

    JsonNode json(String method, String url, Map<String, String> headers, Object body) {
        var response = send(method, url, headers, body == null ? null :
                (body instanceof String raw ? raw : db.encode(body)).getBytes(UTF_8));
        if (response.statusCode() / 100 != 2) throw new Upstream(response.statusCode());
        try {
            return response.body().length == 0 ? MissingNode.getInstance() : db.json.readTree(response.body());
        } catch (IOException ex) {
            throw new Upstream(0);
        }
    }
}
