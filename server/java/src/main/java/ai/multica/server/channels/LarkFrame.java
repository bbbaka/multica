package ai.multica.server.channels;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/** The single protobuf message used by Lark's pbbp2 connection. Header entries are nested key/value messages. */
record LarkFrame(int service, int method, Map<String, String> headers, byte[] payload) {
    static LarkFrame control(int service, String type) {
        return new LarkFrame(service, 0, Map.of("type", type), null);
    }

    LarkFrame ack(boolean success) {
        String data = "{\"code\":" + (success ? 200 : 500) + ",\"headers\":null,\"data\":null}";
        return new LarkFrame(service, method, headers, data.getBytes(StandardCharsets.UTF_8));
    }

    private static void put(ByteArrayOutputStream out, long value) {
        while ((value & ~127L) != 0) {
            out.write((int) (value & 127) | 128);
            value >>>= 7;
        }
        out.write((int) value);
    }

    private static void bytes(ByteArrayOutputStream out, int field, byte[] value) {
        put(out, field << 3 | 2);
        put(out, value.length);
        out.writeBytes(value);
    }

    byte[] encode() {
        var data = new ByteArrayOutputStream();
        data.writeBytes(new byte[]{8, 0, 16, 0, 24});
        put(data, service);
        put(data, 32);
        put(data, method);
        headers.forEach((key, value) -> {
            var pair = new ByteArrayOutputStream();
            bytes(pair, 1, key.getBytes(StandardCharsets.UTF_8));
            bytes(pair, 2, value.getBytes(StandardCharsets.UTF_8));
            bytes(data, 5, pair.toByteArray());
        });
        bytes(data, 6, new byte[0]);
        bytes(data, 7, new byte[0]);
        if (payload != null) bytes(data, 8, payload);
        bytes(data, 9, new byte[0]);
        return data.toByteArray();
    }

    private static long number(ByteBuffer data) throws IOException {
        long value = 0;
        for (int shift = 0; shift < 64 && data.hasRemaining(); shift += 7) {
            int unit = data.get() & 255;
            if (shift == 63 && unit > 1) break;
            value |= (long) (unit & 127) << shift;
            if (unit < 128) return value;
        }
        throw new IOException("Invalid Lark frame");
    }

    private static byte[] read(ByteBuffer data) throws IOException {
        long size = number(data);
        if (size < 0 || size > data.remaining()) throw new IOException("Truncated Lark frame");
        var bytes = new byte[(int) size];
        data.get(bytes);
        return bytes;
    }

    static LarkFrame decode(byte[] bytes) throws IOException {
        var data = ByteBuffer.wrap(bytes);
        int service = 0, method = -1;
        var headers = new LinkedHashMap<String, String>();
        byte[] payload = null;
        while (data.hasRemaining()) {
            int tag = (int) number(data);
            switch (tag) {
                case 24 -> service = (int) number(data);
                case 32 -> method = (int) number(data);
                case 42 -> {
                    var pair = ByteBuffer.wrap(read(data));
                    String key = "", value = "";
                    while (pair.hasRemaining()) {
                        int field = (int) number(pair);
                        if (field == 10) key = new String(read(pair), StandardCharsets.UTF_8);
                        else if (field == 18) value = new String(read(pair), StandardCharsets.UTF_8);
                        else skip(field, pair);
                    }
                    if (headers.size() >= 256) throw new IOException("Too many headers");
                    headers.putIfAbsent(key, value);
                }
                case 66 -> payload = read(data);
                default -> skip(tag, data);
            }
        }
        if (method < 0) throw new IOException("Missing Lark frame method");
        return new LarkFrame(service, method, headers, payload);
    }

    private static void skip(int tag, ByteBuffer data) throws IOException {
        switch (tag & 7) {
            case 0 -> number(data);
            case 2 -> read(data);
            case 1, 5 -> {
                int count = (tag & 7) == 1 ? 8 : 4;
                if (count > data.remaining()) throw new IOException("Truncated Lark field");
                data.position(data.position() + count);
            }
            default -> throw new IOException("Unexpected Lark field");
        }
    }

    static final class Chunks {
        private record Set(byte[][] parts, Instant expiresAt) {}
        private final Map<String, Set> sets = new HashMap<>();

        byte[] accept(LarkFrame frame) throws IOException {
            Instant now = Instant.now();
            sets.values().removeIf(set -> set.expiresAt().isBefore(now));
            int count = Integer.parseInt(frame.headers().getOrDefault("sum", "1"));
            if (count <= 1) return frame.payload();
            int index = Integer.parseInt(frame.headers().getOrDefault("seq", "-1"));
            String id = frame.headers().getOrDefault("message_id", "");
            if (id.isBlank() || count > 256 || index < 0 || index >= count || sets.size() >= 64 && !sets.containsKey(id)) {
                throw new IOException("Invalid Lark chunks");
            }
            var set = sets.computeIfAbsent(id, ignored -> new Set(new byte[count][], now.plusSeconds(5)));
            if (set.parts().length != count) throw new IOException("Lark chunk count changed");
            set.parts()[index] = frame.payload();
            long total = 0;
            for (var entry : sets.values()) {
                for (byte[] part : entry.parts()) if (part != null) total += part.length;
            }
            if (total > 8 << 20) throw new IOException("Lark chunks exceed limit");
            for (byte[] part : set.parts()) if (part == null) return null;
            var assembled = new ByteArrayOutputStream();
            for (byte[] part : set.parts()) assembled.writeBytes(part);
            sets.remove(id);
            return assembled.toByteArray();
        }
    }
}
