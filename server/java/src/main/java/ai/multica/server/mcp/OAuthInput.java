package ai.multica.server.mcp;

import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.RequestJson;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URLDecoder;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.springframework.http.ResponseEntity;

final class OAuthInput {
    private static final int MAX_BYTES = 64 * 1024;
    private static final SecureRandom RANDOM = new SecureRandom();

    private OAuthInput() {}

    static final class Invalid extends RuntimeException {
        final String code;
        final int status;

        Invalid(int status, String code, String description) {
            super(description);
            this.status = status;
            this.code = code;
        }

        Invalid(String code, String description) {
            this(400, code, description);
        }

        ResponseEntity<?> response() {
            return noStore(status).body(Map.of("error", code, "error_description", getMessage()));
        }
    }

    static ResponseEntity.BodyBuilder noStore(int status) {
        return ResponseEntity.status(status).header("Cache-Control", "no-store").header("Pragma", "no-cache");
    }

    static String clean(String value) {
        return Objects.toString(value, "").strip();
    }

    static String generate(String prefix, int bytes) {
        byte[] random = new byte[bytes];
        RANDOM.nextBytes(random);
        return prefix + HexFormat.of().formatHex(random);
    }

    private static byte[] digest(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static String hash(String raw) {
        return HexFormat.of().formatHex(digest(raw.getBytes(UTF_8)));
    }

    static boolean validChallenge(String challenge) {
        return challenge.matches("[a-zA-Z0-9_-]{43,128}");
    }

    static boolean verify(String verifier, String challenge) {
        byte[] input = verifier.getBytes(UTF_8);
        if (input.length < 43 || input.length > 128 || !validChallenge(challenge)) return false;
        return MessageDigest.isEqual(Base64.getUrlEncoder().withoutPadding().encode(digest(input)), challenge.getBytes(UTF_8));
    }

    private static byte[] read(HttpServletRequest request, String code) {
        try {
            var body = request.getInputStream().readNBytes(MAX_BYTES + 1);
            if (body.length > MAX_BYTES) throw new Invalid(code, "request body too large");
            return body;
        } catch (IOException e) {
            throw new Invalid(code, "failed to read request body");
        }
    }

    static <T> T json(HttpServletRequest request, Class<T> type, String code) {
        try {
            T result = RequestJson.reader(type).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readValue(read(request, code));
            if (result != null) return result;
        } catch (IOException e) {
            // Do not echo client credentials or authorization data.
        }
        throw new Invalid(code, "invalid JSON payload");
    }

    record Credentials(String id, String secret) {}

    record Parameters(Map<String, String> values, Credentials credentials) {
        String get(String name) {
            return values.getOrDefault(name, "");
        }
    }

    static Parameters parameters(HttpServletRequest request) {
        byte[] bytes = read(request, "invalid_request");
        var fields = new HashMap<String, String>();
        if (clean(request.getContentType()).toLowerCase(Locale.ROOT).startsWith("application/json")) {
            try {
                JsonNode input = RequestJson.reader(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .readValue(bytes);
                if (!input.isObject() && !input.isNull()) throw new Invalid("invalid_request", "invalid JSON request body");
                input.fields().forEachRemaining(entry -> {
                    if (entry.getValue().isTextual()) fields.put(entry.getKey(), entry.getValue().textValue().strip());
                });
            } catch (IOException e) {
                throw new Invalid("invalid_request", "invalid JSON request body");
            }
        } else {
            try {
                String form = new String(bytes, UTF_8);
                if (form.contains(";")) throw new IllegalArgumentException();
                for (String pair : form.split("&")) {
                    String[] parts = pair.split("=", 2);
                    fields.putIfAbsent(URLDecoder.decode(parts[0], UTF_8),
                            parts.length == 1 ? "" : URLDecoder.decode(parts[1], UTF_8).strip());
                }
            } catch (IllegalArgumentException e) {
                throw new Invalid("invalid_request", "invalid form-encoded request body");
            }
        }
        String auth = clean(request.getHeader("Authorization"));
        if (auth.regionMatches(true, 0, "Basic ", 0, 6)) {
            try {
                var pair = new String(Base64.getDecoder().decode(auth.substring(6)), UTF_8).split(":", 2);
                if (pair.length == 2 && !pair[0].isEmpty()) return new Parameters(fields, new Credentials(pair[0], pair[1]));
            } catch (IllegalArgumentException ignored) {
                // Only a valid Basic header takes precedence over the body.
            }
        }
        return new Parameters(fields, new Credentials(fields.getOrDefault("client_id", ""), fields.getOrDefault("client_secret", "")));
    }
}
