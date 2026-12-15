package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A bounded receive queue keeps the WebSocket listener free to correlate acknowledgements during inbound replies. */
final class ChannelSocket implements WebSocket.Listener, AutoCloseable {
    private static final int LIMIT = 4 << 20;
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER).build();
    private static final byte[] CLOSED = new byte[0];
    private final ArrayBlockingQueue<byte[]> input = new ArrayBlockingQueue<>(32);
    private final Map<String, CompletableFuture<JsonNode>> pending = new ConcurrentHashMap<>();
    private final ByteArrayOutputStream binary = new ByteArrayOutputStream();
    private final StringBuilder text = new StringBuilder();
    private final WebSocket socket;
    private volatile boolean closed;

    ChannelSocket(String endpoint) throws IOException, InterruptedException {
        URI uri = URI.create(endpoint);
        if (uri.getUserInfo() != null || uri.getHost() == null || !("wss".equals(uri.getScheme())
                || "ws".equals(uri.getScheme()) && Set.of("127.0.0.1", "localhost", "[::1]").contains(uri.getHost()))) {
            throw new IOException("Invalid channel WebSocket endpoint");
        }
        var result = HTTP.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10)).buildAsync(uri, this);
        try {
            socket = result.get(15, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException failed) {
            result.cancel(true);
            throw new IOException("Channel WebSocket handshake failed");
        } catch (InterruptedException cancelled) {
            result.cancel(true);
            throw cancelled;
        }
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        if (text.length() + data.length() > LIMIT) {
            fail(webSocket);
            return null;
        }
        text.append(data);
        if (last) {
            byte[] bytes = text.toString().getBytes(StandardCharsets.UTF_8);
            text.setLength(0);
            boolean ack = false;
            if (!pending.isEmpty()) {
                try {
                    JsonNode reply = ChannelCryptoSupport.JSON.readTree(bytes);
                    var waiting = pending.get(reply.at("/headers/req_id").asText(""));
                    if (waiting != null && reply.has("errcode")) ack = waiting.complete(reply);
                } catch (IOException ignored) {
                    // The transport's decoder rejects malformed frames on the worker thread.
                }
            }
            if (!ack && !input.offer(bytes)) fail(webSocket);
        }
        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        if (binary.size() + data.remaining() > LIMIT) {
            fail(webSocket);
            return null;
        }
        byte[] block = new byte[data.remaining()];
        data.get(block);
        binary.writeBytes(block);
        if (last) {
            if (!input.offer(binary.toByteArray())) fail(webSocket);
            binary.reset();
        }
        webSocket.request(1);
        return null;
    }

    @Override public void onError(WebSocket ws, Throwable failure) { fail(ws); }

    @Override
    public CompletionStage<?> onClose(WebSocket ws, int status, String reason) {
        fail(ws);
        return null;
    }

    private void fail(WebSocket ws) {
        if (closed) return;
        closed = true;
        ws.abort();
        pending.values().forEach(future -> future.completeExceptionally(new IOException("Disconnected")));
        input.offer(CLOSED);
    }

    byte[] read(Duration timeout) throws IOException, InterruptedException {
        byte[] bytes = input.poll(Math.max(1, timeout.toMillis()), TimeUnit.MILLISECONDS);
        if (bytes == CLOSED || closed && bytes == null) throw new IOException("Disconnected");
        return bytes;
    }

    synchronized void write(Object frame) throws DeliveryException, InterruptedException {
        if (closed) throw new DeliveryException(Kind.NOT_OWNER);
        try {
            var future = frame instanceof byte[] bytes ? socket.sendBinary(ByteBuffer.wrap(bytes), true)
                    : socket.sendText(ChannelCryptoSupport.JSON.writeValueAsString(frame), true);
            future.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException | IOException | IllegalStateException failure) {
            close();
            throw new DeliveryException(Kind.UNKNOWN);
        }
    }

    String wecom(String command, Object body) throws DeliveryException, InterruptedException {
        return wecom(UUID.randomUUID().toString(), command, body);
    }

    String wecom(String id, String command, Object body) throws DeliveryException, InterruptedException {
        var response = new CompletableFuture<JsonNode>();
        if (pending.putIfAbsent(id, response) != null) throw new DeliveryException(Kind.RETRY);
        try {
            write(Map.of("cmd", command, "headers", Map.of("req_id", id), "body", body));
            JsonNode ack = response.get(10, TimeUnit.SECONDS);
            if (ack.path("errcode").asInt(-1) != 0) throw new DeliveryException(Kind.REJECTED);
            return switch (command) {
                case "aibot_upload_media_init" -> ack.at("/body/upload_id").asText("");
                case "aibot_upload_media_finish" -> ack.at("/body/media_id").asText("");
                default -> ack.at("/body/msgid").asText(id);
            };
        } catch (ExecutionException | TimeoutException failure) {
            throw new DeliveryException(Kind.UNKNOWN);
        } finally {
            pending.remove(id, response);
        }
    }

    @Override public void close() { fail(socket); }
}
