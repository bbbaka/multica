package ai.multica.server.channels;

import ai.multica.server.ProviderResponses;
import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import ai.multica.server.channels.media.ChannelMediaService;
import java.util.Map;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** Never propagate provider URLs, request bodies or response payloads through transport errors. */
@Component
final class ProviderHttp {
    static final Duration REQUEST = Duration.ofSeconds(15);
    private final HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(Duration.ofSeconds(10)).build();
    final Environment env;

    private final ChannelMediaService media;

    ProviderHttp(Environment env, ChannelMediaService media) {
        this.media = media;
        this.env = env;
    }

    String base(String platform, String fallback) {
        return ChannelCryptoSupport.propOrDefault(env, "MULTICA_" + platform + "_BASE_URL", fallback).replaceAll("/+$", "");
    }

    String open(Installation row, String key) throws DeliveryException {
        var box = row.box(env);
        if (box == null) throw new DeliveryException(Kind.REJECTED);
        try {
            return box.openBase64ToString(row.config().path(key).asText(""));
        } catch (ChannelCryptoSupport.ChannelApiException badKey) {
            throw new DeliveryException(Kind.REJECTED);
        }
    }

    JsonNode post(String url, Map<String, String> headers, Object body, Duration timeout)
            throws InterruptedException, DeliveryException {
        try {
            return send(url, headers, ChannelCryptoSupport.JSON.writeValueAsBytes(body), "application/json", timeout);
        } catch (IOException invalid) {
            throw new DeliveryException(Kind.REJECTED);
        }
    }

    JsonNode send(String url, Map<String, String> headers, byte[] body, String contentType, Duration timeout)
            throws InterruptedException, DeliveryException {
        return send(url, headers, body, contentType, timeout, false);
    }

    JsonNode send(String url, Map<String, String> headers, byte[] body, String contentType, Duration timeout, boolean readPermissionError)
            throws InterruptedException, DeliveryException {
        try {
            var builder = HttpRequest.newBuilder(URI.create(url)).timeout(timeout).header("Accept", "application/json");
            headers.forEach(builder::header);
            if (body == null) builder.GET();
            else builder.header("Content-Type", contentType).POST(HttpRequest.BodyPublishers.ofByteArray(body));
            var response = client.send(builder.build(), ProviderResponses.bounded(8 << 20, timeout));
            int code = response.statusCode();
            if (code == 429) {
                long seconds = 30;
                try {
                    seconds = response.headers().firstValueAsLong("Retry-After").orElse(30);
                    JsonNode data = ChannelCryptoSupport.JSON.readTree(response.body());
                    if (data != null) seconds = data.at("/parameters/retry_after").asLong(seconds);
                } catch (IOException | IllegalArgumentException invalid) {
                    // Keep a bounded delay even if no rate-limit metadata was returned.
                }
                throw new DeliveryException(Kind.RETRY, Duration.ofSeconds(Math.clamp(seconds, 1, 3600)));
            }
            if (code / 100 != 2 && !(code == 403 && readPermissionError)) {
                throw new DeliveryException(code >= 500 ? Kind.UNKNOWN : Kind.REJECTED);
            }
            var reply = ChannelCryptoSupport.JSON.readTree(response.body());
            if (reply == null || !reply.isObject()) throw new DeliveryException(Kind.UNKNOWN);
            if (code == 403) {
                return ChannelCryptoSupport.JSON.createObjectNode()
                        .put("code", reply.path("code").asText("")).put("message", reply.path("message").asText(""));
            }
            return reply;
        } catch (IOException transport) {
            throw new DeliveryException(Kind.UNKNOWN);
        } catch (IllegalArgumentException configuration) {
            throw new DeliveryException(Kind.REJECTED);
        }
    }

    byte[] download(String url, Map<String, String> headers, int maxBytes) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(url)).timeout(REQUEST);
        headers.forEach(request::header);
        var result = client.send(request.GET().build(), ProviderResponses.bounded(maxBytes, REQUEST));
        if (result.statusCode() / 100 != 2) throw new IOException("Media unavailable");
        return result.body();
    }

    byte[] attachment(ChannelProvider.Installation row, UUID id, int limit) throws DeliveryException {
        try {
            byte[] bytes = media.read(row.workspace(), id, limit);
            if (bytes.length == 0) throw new DeliveryException(Kind.REJECTED);
            return bytes;
        } catch (IOException missing) {
            throw new DeliveryException(Kind.REJECTED);
        }
    }

    static String name(String filename) {
        if (filename == null) return "attachment";
        String base = filename.replace('\\', '/');
        base = base.substring(base.lastIndexOf('/') + 1).replaceAll("[\\p{Cntrl}\"]", "_").strip();
        return base.isBlank() || base.equals(".") || base.equals("..") ? "attachment" : base;
    }

    static String mime(String type) {
        String value = type == null ? "" : type.split(";", 2)[0].strip().toLowerCase(java.util.Locale.ROOT);
        return value.matches("[a-z0-9.-]+/[a-z0-9.+_-]+") ? value : "application/octet-stream";
    }

    JsonNode multipart(String url, Map<String, String> headers, Map<String, String> fields, String field,
            String filename, String type, byte[] bytes) throws DeliveryException, InterruptedException {
        String boundary = UUID.randomUUID().toString();
        var parts = new java.io.ByteArrayOutputStream();
        for (var item : fields.entrySet()) {
            parts.writeBytes(("--" + boundary + "\r\nContent-Disposition: form-data; name=\"" + item.getKey()
                    + "\"\r\n\r\n" + item.getValue() + "\r\n").getBytes(StandardCharsets.UTF_8));
        }
        parts.writeBytes(("--" + boundary + "\r\nContent-Disposition: form-data; name=\"" + field + "\"; filename=\""
                + name(filename) + "\"\r\nContent-Type: " + mime(type) + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
        parts.writeBytes(bytes);
        parts.writeBytes(("\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));
        return send(url, headers, parts.toByteArray(), "multipart/form-data; boundary=" + boundary, Duration.ofSeconds(60));
    }

    String uploadWeixin(String url, byte[] ciphertext) throws DeliveryException, InterruptedException {
        try {
            var timeout = Duration.ofSeconds(60);
            var request = HttpRequest.newBuilder(URI.create(url)).timeout(timeout).version(HttpClient.Version.HTTP_1_1)
                    .header("Content-Type", "application/octet-stream")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(ciphertext)).build();
            var response = client.send(request, ProviderResponses.bounded(64 << 10, timeout));
            String param = response.headers().firstValue("x-encrypted-param").orElse("");
            if (response.statusCode() != 200 || param.isBlank()) throw new DeliveryException(Kind.REJECTED);
            return param;
        } catch (IOException transport) {
            throw new DeliveryException(Kind.RETRY, Duration.ofSeconds(5));
        }
    }
}
