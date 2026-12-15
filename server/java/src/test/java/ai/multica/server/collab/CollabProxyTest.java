package ai.multica.server.collab;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.ops.IsolatedServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"COLLAB_SECRET=collab-test", "COLLAB_CALLBACK_ADDR=127.0.0.1:0",
                "COLLAB_MAX_SOCKETS_PER_CLIENT=1", "REDIS_URL=", "JWT_SECRET=collab-proxy-test"})
@DirtiesContext
class CollabProxyTest {
    private static ServerSocket socket;
    @LocalServerPort int port;
    @Autowired @Qualifier("collabListener") IsolatedServer callbacks;

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry registry) throws Exception {
        socket = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        registry.add("COLLAB_INTERNAL_URL", () -> "http://127.0.0.1:" + socket.getLocalPort() + "/unused");
    }

    @AfterAll static void close() throws IOException {
        if (socket != null) socket.close();
    }

    @Test
    void publicListenerNeverServesInternalStateEvenWithSecret() throws Exception {
        try (var http = HttpClient.newHttpClient()) {
            String path = "/internal/collab/docs/invalid";
            var publicRequest = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                    .header("X-Collab-Secret", "collab-test").GET().build();
            assertThat(http.send(publicRequest, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(403);
            var ordinary = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/collab")).GET().build();
            assertThat(http.send(ordinary, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(400);
            var endpoint = URI.create("http://127.0.0.1:" + callbacks.address().getPort() + path);
            var invalid = HttpRequest.newBuilder(endpoint).header("X-Collab-Secret", "wrong").GET().build();
            assertThat(http.send(invalid, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(401);
            var authorized = HttpRequest.newBuilder(endpoint).header("X-Collab-Secret", "collab-test").GET().build();
            assertThat(http.send(authorized, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(400);
        }
    }

    @Test
    void relaysBinaryDataWithoutBrowserCredentialsAndCapsOpenSocketsPerClient() throws Exception {
        var text = new CompletableFuture<String>();
        var peer = new CompletableFuture<Map<String, String>>();
        Thread.ofVirtual().start(() -> {
            try {
                peer.complete(echo());
            } catch (Throwable e) {
                peer.completeExceptionally(e);
            }
        });
        try (var http = HttpClient.newHttpClient()) {
            var target = URI.create("ws://127.0.0.1:" + port + "/collab?room=doc%3Aexample");
            var browser = http.newWebSocketBuilder().header("Cookie", "session=test")
                    .header("Authorization", "Bearer fixture").subprotocols("fixture")
                    .buildAsync(target, new WebSocket.Listener() {
                        @Override public CompletionStage<?> onBinary(WebSocket ws, ByteBuffer data, boolean last) {
                            text.complete(US_ASCII.decode(data).toString());
                            ws.request(1);
                            return null;
                        }
                    }).get(30, TimeUnit.SECONDS);
            try {
                assertThat(browser.getSubprotocol()).isEqualTo("fixture");
                var second = http.newWebSocketBuilder().buildAsync(target, new WebSocket.Listener() {});
                try {
                    second.get(30, TimeUnit.SECONDS).abort();
                    throw new AssertionError("second connection should have been rate limited");
                } catch (ExecutionException e) {
                    assertThat(e.getCause()).isInstanceOf(WebSocketHandshakeException.class);
                    assertThat(((WebSocketHandshakeException) e.getCause()).getResponse().statusCode()).isEqualTo(429);
                }
                browser.sendBinary(US_ASCII.encode("payload"), true).join();
                assertThat(text.get(30, TimeUnit.SECONDS)).isEqualTo("payload");
                var headers = peer.get(30, TimeUnit.SECONDS);
                assertThat(headers).doesNotContainKeys("Cookie", "Authorization", "X-Collab-Secret");
                assertThat(headers.get("request")).isEqualTo("GET /?room=doc%3Aexample HTTP/1.1");
            } finally {
                browser.abort();
            }
        }
    }

    private static Map<String, String> echo() throws Exception {
        try (var peer = socket.accept()) {
            peer.setSoTimeout(30_000);
            var input = peer.getInputStream();
            var output = peer.getOutputStream();
            var buffer = new ByteArrayOutputStream();
            while (buffer.size() < 8192) {
                int b = input.read();
                if (b < 0) throw new IOException("handshake ended early");
                buffer.write(b);
                if (b == '\n' && buffer.toString(US_ASCII).endsWith("\r\n\r\n")) break;
            }
            var headers = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
            String[] lines = buffer.toString(US_ASCII).split("\r\n");
            headers.put("request", lines[0]);
            for (int i = 1; i < lines.length; i++) {
                var parts = lines[i].split(":", 2);
                headers.put(parts[0], parts[1].strip());
            }
            String material = headers.get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
            String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1").digest(material.getBytes(US_ASCII)));
            output.write(("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                    + "Sec-WebSocket-Protocol: fixture\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(US_ASCII));
            output.flush();
            int type = input.read();
            int length = input.read();
            if (type != 0x82 || length != 0x87) throw new IOException("unexpected binary frame");
            byte[] mask = input.readNBytes(4);
            byte[] data = input.readNBytes(7);
            for (int i = 0; i < data.length; i++) data[i] ^= mask[i % 4];
            output.write(new byte[]{(byte) 0x82, 7});
            output.write(data);
            output.write(new byte[]{(byte) 0x88, 2, 3, (byte) 232});
            output.flush();
            return headers;
        }
    }
}
