package ai.multica.server.channels;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Small loopback-only WebSocket peer for exercising the production JDK client without vendor services. */
final class LoopbackSocket implements AutoCloseable {
    interface Script { void run(LoopbackSocket socket) throws Exception; }
    private final ServerSocket server;
    private final CompletableFuture<Void> finished = new CompletableFuture<>();
    private DataInputStream in;
    private DataOutputStream out;
    private String request;

    LoopbackSocket(Script script) throws IOException {
        server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
        Thread.startVirtualThread(() -> {
            try (var socket = server.accept()) {
                socket.setSoTimeout(15000);
                in = new DataInputStream(socket.getInputStream());
                out = new DataOutputStream(socket.getOutputStream());
                request = line();
                String key = "";
                for (String header = line(); !header.isEmpty(); header = line()) {
                    if (header.startsWith("Sec-WebSocket-Key:")) key = header.substring(header.indexOf(':') + 1).strip();
                }
                assertThat(key).isNotEmpty();
                byte[] accept = MessageDigest.getInstance("SHA-1").digest(
                        (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII));
                out.writeBytes("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + Base64.getEncoder().encodeToString(accept) + "\r\n\r\n");
                out.flush();
                script.run(this);
                finished.complete(null);
            } catch (Throwable failure) {
                finished.completeExceptionally(failure);
            }
        });
    }

    String endpoint() { return "ws://127.0.0.1:" + server.getLocalPort() + "/gateway"; }

    String request() { return request; }

    private String line() throws IOException {
        var text = new StringBuilder();
        for (int next = in.readUnsignedByte(); next != '\n'; next = in.readUnsignedByte()) {
            if (next != '\r') text.append((char) next);
            if (text.length() > 8192) throw new IOException("Header too large");
        }
        return text.toString();
    }

    void write(Object data) throws IOException {
        boolean binary = data instanceof byte[];
        byte[] raw = binary ? (byte[]) data : ChannelCryptoSupport.JSON.writeValueAsBytes(data);
        out.writeByte(binary ? 130 : 129);
        if (raw.length < 126) out.writeByte(raw.length);
        else {
            out.writeByte(126);
            out.writeShort(raw.length);
        }
        out.write(raw);
        out.flush();
    }

    byte[] read() throws IOException {
        int marker = in.readUnsignedByte();
        assertThat(marker).isIn(129, 130);
        int length = in.readUnsignedByte();
        assertThat(length & 128).isEqualTo(128);
        length &= 127;
        if (length == 126) length = in.readUnsignedShort();
        assertThat(length).isLessThan(65536);
        byte[] mask = in.readNBytes(4);
        byte[] data = in.readNBytes(length);
        for (int i = 0; i < data.length; i++) data[i] ^= mask[i % 4];
        return data;
    }

    JsonNode json() throws IOException { return ChannelCryptoSupport.JSON.readTree(read()); }

    void run(ChannelProvider provider, ChannelProvider.Installation row) throws Exception {
        try {
            provider.connect(row, () -> true);
        } catch (IOException closed) {
            if (!"Disconnected".equals(closed.getMessage())) throw closed;
        }
        finished.get(20, TimeUnit.SECONDS);
    }

    @Override public void close() throws IOException { server.close(); }
}
