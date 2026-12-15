package ai.multica.server.channels;

import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.TaskActor;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * Cryptographic, JSON body, secretbox, HMAC state, and RS256 GitHub App JWT utilities for
 * channel bindings, platform installations, VCS connections, and public webhooks.
 */
final class ChannelCryptoSupport {
    static final int GCM_NONCE_BYTES = 12;
    static final int GCM_TAG_BITS = 128;
    static final int AES_256_KEY_BYTES = 32;

    static final int MAX_DEFAULT_JSON_BYTES = 1 << 20; // 1 MiB
    static final int MAX_WECOM_BODY_BYTES = 16 << 10; // 16 KiB
    static final int MAX_WEIXIN_POLL_BODY_BYTES = 1 << 10; // 1 KiB
    static final int MAX_STRIPE_WEBHOOK_BYTES = 1 << 20; // 1 MiB
    static final int MAX_VCS_WEBHOOK_BYTES = 10 << 20; // 10 MiB

    static final long GITHUB_STATE_TTL_SECONDS = 15 * 60;

    static final String HUMAN_ACTOR_ONLY_MESSAGE =
            "only a person signed in to Multica can do this, not an agent run or machine token; ask the user to do it themselves in Multica";

    private static final SecureRandom RNG = new SecureRandom();
    private static final DateTimeFormatter RFC3339_UTC =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

    static final JsonMapper JSON = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private ChannelCryptoSupport() {}

    static final class ChannelApiException extends RuntimeException {
        private final int status;
        private final String code;
        private final boolean noStore;

        ChannelApiException(int status, String message) {
            this(status, null, message, false);
        }

        ChannelApiException(int status, String code, String message) {
            this(status, code, message, false);
        }

        ChannelApiException(int status, String code, String message, boolean noStore) {
            super(message);
            this.status = status;
            this.code = code;
            this.noStore = noStore;
        }

        int status() {
            return status;
        }

        String code() {
            return code;
        }

        ResponseEntity<Map<String, String>> toResponse() {
            Map<String, String> body = new LinkedHashMap<>(2);
            if (code != null && !code.isEmpty()) {
                body.put("code", code);
            }
            body.put("error", getMessage());
            ResponseEntity.BodyBuilder builder =
                    ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON);
            if (noStore) {
                builder.header(HttpHeaders.CACHE_CONTROL, "no-store");
            }
            return builder.body(body);
        }
    }

    /**
     * Compatible with Go {@code internal/crypto/secretbox.Box}: AES-256-GCM with a random 12-byte
     * nonce prepended to {@code ciphertext || 16-byte tag}, supporting key rotation via
     * {@code <ENV_KEY>_PREVIOUS}.
     */
    static final class SecretBox {
        private final byte[] primaryKey;
        private final List<byte[]> decryptionKeys;

        private SecretBox(byte[] primaryKey, List<byte[]> decryptionKeys) {
            this.primaryKey = primaryKey;
            this.decryptionKeys = decryptionKeys;
        }

        static SecretBox fromEnv(Environment env, String envVar) {
            String raw = prop(env, envVar);
            if (raw.isEmpty()) {
                return null;
            }
            byte[] primary = decodeKey(raw);
            if (primary == null) {
                return null;
            }
            List<byte[]> keys = new ArrayList<>(4);
            keys.add(primary);
            String prev = prop(env, envVar + "_PREVIOUS");
            if (!prev.isEmpty()) {
                for (String item : prev.split(",")) {
                    String trimmed = item.strip();
                    if (!trimmed.isEmpty()) {
                        byte[] k = decodeKey(trimmed);
                        if (k != null) {
                            keys.add(k);
                        }
                    }
                }
            }
            return new SecretBox(primary, List.copyOf(keys));
        }

        static byte[] decodeKey(String raw) {
            String trimmed = raw == null ? "" : raw.strip();
            if (trimmed.isEmpty()) {
                return null;
            }
            if (trimmed.length() == 64 && isHex(trimmed)) {
                byte[] bytes = HexFormat.of().parseHex(trimmed);
                return bytes.length == AES_256_KEY_BYTES ? bytes : null;
            }
            try {
                byte[] decoded = Base64.getDecoder().decode(trimmed);
                if (decoded.length == AES_256_KEY_BYTES) {
                    return decoded;
                }
            } catch (IllegalArgumentException ignored) {
                // Fall through to URL-safe / raw UTF-8 check.
            }
            try {
                byte[] decoded = Base64.getUrlDecoder().decode(trimmed);
                if (decoded.length == AES_256_KEY_BYTES) {
                    return decoded;
                }
            } catch (IllegalArgumentException ignored) {
                // Fall through.
            }
            byte[] utf8 = trimmed.getBytes(StandardCharsets.UTF_8);
            return utf8.length == AES_256_KEY_BYTES ? utf8 : null;
        }

        byte[] seal(byte[] plaintext) {
            byte[] nonce = new byte[GCM_NONCE_BYTES];
            RNG.nextBytes(nonce);
            try {
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(
                        Cipher.ENCRYPT_MODE,
                        new SecretKeySpec(primaryKey, "AES"),
                        new GCMParameterSpec(GCM_TAG_BITS, nonce));
                byte[] encrypted = cipher.doFinal(plaintext);
                byte[] combined = new byte[nonce.length + encrypted.length];
                System.arraycopy(nonce, 0, combined, 0, nonce.length);
                System.arraycopy(encrypted, 0, combined, nonce.length, encrypted.length);
                return combined;
            } catch (GeneralSecurityException e) {
                throw new IllegalStateException("secretbox seal failed", e);
            }
        }

        String sealToBase64(String plaintext) {
            return Base64.getEncoder().encodeToString(seal(plaintext.getBytes(StandardCharsets.UTF_8)));
        }

        byte[] open(byte[] sealed) {
            if (sealed == null || sealed.length < GCM_NONCE_BYTES + 16) {
                throw new ChannelApiException(500, "invalid encrypted payload");
            }
            byte[] nonce = new byte[GCM_NONCE_BYTES];
            System.arraycopy(sealed, 0, nonce, 0, GCM_NONCE_BYTES);
            int cipherLen = sealed.length - GCM_NONCE_BYTES;
            for (byte[] key : decryptionKeys) {
                try {
                    Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                    cipher.init(
                            Cipher.DECRYPT_MODE,
                            new SecretKeySpec(key, "AES"),
                            new GCMParameterSpec(GCM_TAG_BITS, nonce));
                    return cipher.doFinal(sealed, GCM_NONCE_BYTES, cipherLen);
                } catch (GeneralSecurityException ignored) {
                    // Try next rotation key.
                }
            }
            throw new ChannelApiException(500, "failed to decrypt secret");
        }

        String openBase64ToString(String base64Sealed) {
            if (base64Sealed == null || base64Sealed.isBlank()) {
                throw new ChannelApiException(500, "missing encrypted secret");
            }
            byte[] raw;
            try {
                raw = Base64.getDecoder().decode(base64Sealed.strip());
            } catch (IllegalArgumentException e) {
                throw new ChannelApiException(500, "malformed base64 secret");
            }
            return new String(open(raw), StandardCharsets.UTF_8);
        }
    }

    static String prop(Environment env, String key) {
        if (env == null) {
            return "";
        }
        String v = env.getProperty(key);
        if (v != null && !v.isBlank()) {
            return v.strip();
        }
        String sys = System.getenv(key);
        return sys == null ? "" : sys.strip();
    }

    static String propOrDefault(Environment env, String key, String defaultValue) {
        String v = prop(env, key);
        return v.isEmpty() ? defaultValue : v;
    }

    static boolean isMachineActor(HttpServletRequest request) {
        return TaskActor.from(request) != null || request.getAttribute(Authentication.MCP_AUTH) != null;
    }

    static void requireHumanActor(HttpServletRequest request) {
        if (isMachineActor(request)) {
            throw new ChannelApiException(403, HUMAN_ACTOR_ONLY_MESSAGE);
        }
    }

    static void requireAdminOrOwner(String role) {
        if (!"owner".equals(role) && !"admin".equals(role)) {
            throw new ChannelApiException(403, "insufficient permissions");
        }
    }

    static UUID parseUuidOrBadRequest(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            throw new ChannelApiException(400, "invalid " + fieldName);
        }
        String s = raw.strip();
        if (s.length() != 36) {
            throw new ChannelApiException(400, "invalid " + fieldName);
        }
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            throw new ChannelApiException(400, "invalid " + fieldName);
        }
    }

    static byte[] readBoundedBytes(HttpServletRequest request, int maxBytes) {
        return readBoundedBytes(request, maxBytes, false);
    }

    static byte[] readBoundedBytes(HttpServletRequest request, int maxBytes, boolean noStore) {
        byte[] raw;
        try {
            InputStream in = request.getInputStream();
            raw = in.readNBytes(maxBytes + 1);
        } catch (IOException e) {
            throw new ChannelApiException(400, null, "invalid request body", noStore);
        }
        if (raw.length > maxBytes) {
            throw new ChannelApiException(413, null, "request body is too large", noStore);
        }
        return raw;
    }

    static JsonNode readJsonObject(HttpServletRequest request, int maxBytes, boolean allowEmpty, boolean noStore) {
        byte[] raw = readBoundedBytes(request, maxBytes, noStore);
        if (isBlankAscii(raw)) {
            if (allowEmpty) {
                return JSON.createObjectNode();
            }
            throw new ChannelApiException(400, null, "invalid request body", noStore);
        }
        try (JsonParser parser = JSON.createParser(raw)) {
            JsonNode node = JSON.readTree(parser);
            if (node == null || !node.isObject() || parser.nextToken() != null) {
                throw new ChannelApiException(400, null, "invalid request body", noStore);
            }
            return node;
        } catch (IOException e) {
            throw new ChannelApiException(400, null, "invalid request body", noStore);
        }
    }

    static boolean isBlankAscii(byte[] data) {
        if (data == null || data.length == 0) {
            return true;
        }
        for (byte b : data) {
            if (b != ' ' && b != '\t' && b != '\r' && b != '\n') {
                return false;
            }
        }
        return true;
    }

    static String sha256Hex(String value) {
        return sha256Hex(value.getBytes(StandardCharsets.UTF_8));
    }

    static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(bytes));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    static String hmacSha256Hex(String secret, byte[] payload) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(payload));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 failed", e);
        }
    }

    static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        return MessageDigest.isEqual(
                a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    static boolean verifyHmacSha256Hex(String secret, byte[] body, String hexSig) {
        if (secret == null || secret.isEmpty() || hexSig == null || hexSig.isEmpty()) {
            return false;
        }
        String normalized = hexSig.strip().toLowerCase(Locale.ROOT);
        if (normalized.length() != 64 || !isHex(normalized)) {
            return false;
        }
        String expected = hmacSha256Hex(secret, body);
        return constantTimeEquals(expected, normalized);
    }

    static String randomHex(int numBytes) {
        byte[] buf = new byte[numBytes];
        RNG.nextBytes(buf);
        return HexFormat.of().formatHex(buf);
    }

    static boolean isHex(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    static String formatTimestamp(Timestamp ts) {
        return ts == null ? null : RFC3339_UTC.format(ts.toInstant());
    }

    static String formatInstant(Instant instant) {
        return instant == null ? null : RFC3339_UTC.format(instant);
    }

    static Timestamp parseOptionalIsoTimestamp(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String s = raw.strip();
        try {
            return Timestamp.from(OffsetDateTime.parse(s).toInstant());
        } catch (DateTimeParseException ignored) {
            try {
                return Timestamp.from(Instant.parse(s));
            } catch (DateTimeParseException e) {
                return null;
            }
        }
    }

    static Timestamp parseRequiredIsoTimestamp(String raw) {
        Timestamp parsed = parseOptionalIsoTimestamp(raw);
        return parsed != null ? parsed : Timestamp.from(Instant.now());
    }

    // ── GitHub HMAC state signing & verification ────────────────────────────

    record SignedGitHubState(String state, String connectionId) {}

    record VerifiedGitHubState(String targetId, String connectionId, boolean desktop, boolean userScope) {}

    static SignedGitHubState signGitHubWorkspaceState(UUID workspaceId, boolean desktop, String webhookSecret) {
        long ts = Instant.now().getEpochSecond();
        String nonce = randomHex(8);
        String connId = (desktop ? "desktop-" : "") + ts + "-" + nonce;
        String payload = workspaceId + "." + connId;
        String sig = hmacSha256Hex(webhookSecret, payload.getBytes(StandardCharsets.UTF_8));
        return new SignedGitHubState(payload + "." + sig, connId);
    }

    static SignedGitHubState signGitHubUserState(UUID userId, boolean desktop, String webhookSecret) {
        long ts = Instant.now().getEpochSecond();
        String nonce = randomHex(8);
        String connId = (desktop ? "desktop-" : "") + ts + "-" + nonce;
        String payload = "user:" + userId + "." + connId;
        String sig = hmacSha256Hex(webhookSecret, payload.getBytes(StandardCharsets.UTF_8));
        return new SignedGitHubState(payload + "." + sig, connId);
    }

    static VerifiedGitHubState verifyGitHubState(String state, String webhookSecret) {
        if (state == null || state.isBlank() || webhookSecret == null || webhookSecret.isEmpty()) {
            return null;
        }
        String[] parts = state.split("\\.");
        if (parts.length != 3) {
            return null;
        }
        String subject = parts[0];
        String connId = parts[1];
        String sig = parts[2];
        String payload = subject + "." + connId;
        if (!verifyHmacSha256Hex(webhookSecret, payload.getBytes(StandardCharsets.UTF_8), sig)) {
            return null;
        }
        boolean desktop = connId.startsWith("desktop-");
        String tsAndNonce = desktop ? connId.substring("desktop-".length()) : connId;
        int dash = tsAndNonce.indexOf('-');
        if (dash <= 0) {
            return null;
        }
        long issuedAt;
        try {
            issuedAt = Long.parseLong(tsAndNonce.substring(0, dash));
        } catch (NumberFormatException e) {
            return null;
        }
        long now = Instant.now().getEpochSecond();
        if (now - issuedAt > GITHUB_STATE_TTL_SECONDS || issuedAt > now + 60) {
            return null;
        }
        boolean userScope = subject.startsWith("user:");
        String targetId = userScope ? subject.substring("user:".length()) : subject;
        try {
            UUID.fromString(targetId);
        } catch (IllegalArgumentException e) {
            return null;
        }
        return new VerifiedGitHubState(targetId, connId, desktop, userScope);
    }

    // ── GitHub App RS256 JWT signing (PKCS#8 & PKCS#1 RSA PEM) ──────────────

    static String signGitHubAppJwt(String appId, String pemKey, Instant now) throws GeneralSecurityException {
        if (appId == null || appId.isBlank() || pemKey == null || pemKey.isBlank()) {
            return "";
        }
        PrivateKey privateKey = parseRsaPrivateKeyPem(pemKey);
        long iat = now.minusSeconds(60).getEpochSecond();
        long exp = now.plusSeconds(9 * 60).getEpochSecond();
        String headerJson = "{\"alg\":\"RS256\",\"typ\":\"JWT\"}";
        String claimsJson;
        try {
            claimsJson = JSON.writeValueAsString(Map.of("iat", iat, "exp", exp, "iss", appId.strip()));
        } catch (IOException e) {
            throw new GeneralSecurityException("failed to serialize JWT claims", e);
        }
        Base64.Encoder b64Url = Base64.getUrlEncoder().withoutPadding();
        String signingInput = b64Url.encodeToString(headerJson.getBytes(StandardCharsets.UTF_8))
                + "."
                + b64Url.encodeToString(claimsJson.getBytes(StandardCharsets.UTF_8));
        Signature rsa = Signature.getInstance("SHA256withRSA");
        rsa.initSign(privateKey);
        rsa.update(signingInput.getBytes(StandardCharsets.US_ASCII));
        String signature = b64Url.encodeToString(rsa.sign());
        return signingInput + "." + signature;
    }

    static PrivateKey parseRsaPrivateKeyPem(String pem) throws GeneralSecurityException {
        String normalized = pem.replace("\\n", "\n").strip();
        boolean pkcs1 = normalized.contains("-----BEGIN RSA PRIVATE KEY-----");
        boolean pkcs8 = normalized.contains("-----BEGIN PRIVATE KEY-----");
        if (!pkcs1 && !pkcs8) {
            throw new GeneralSecurityException("unsupported RSA private key PEM header");
        }
        String base64Body = normalized
                .replace("-----BEGIN RSA PRIVATE KEY-----", "")
                .replace("-----END RSA PRIVATE KEY-----", "")
                .replace("-----BEGIN PRIVATE KEY-----", "")
                .replace("-----END PRIVATE KEY-----", "")
                .replaceAll("\\s+", "");
        byte[] der;
        try {
            der = Base64.getDecoder().decode(base64Body);
        } catch (IllegalArgumentException e) {
            throw new GeneralSecurityException("invalid base64 in RSA PEM", e);
        }
        byte[] pkcs8Bytes = pkcs1 ? wrapPkcs1InPkcs8(der) : der;
        return KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(pkcs8Bytes));
    }

    private static byte[] wrapPkcs1InPkcs8(byte[] pkcs1Der) {
        // AlgorithmIdentifier for rsaEncryption (1.2.840.113549.1.1.1) + NULL
        byte[] versionAndAlg = new byte[] {
            0x02, 0x01, 0x00,
            0x30, 0x0d,
            0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7, 0x0d, 0x01, 0x01, 0x01,
            0x05, 0x00
        };
        byte[] octetString = encodeDerTag((byte) 0x04, pkcs1Der);
        byte[] inner = new byte[versionAndAlg.length + octetString.length];
        System.arraycopy(versionAndAlg, 0, inner, 0, versionAndAlg.length);
        System.arraycopy(octetString, 0, inner, versionAndAlg.length, octetString.length);
        return encodeDerTag((byte) 0x30, inner);
    }

    private static byte[] encodeDerTag(byte tag, byte[] content) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(content.length + 8);
        out.write(tag);
        int len = content.length;
        if (len < 0x80) {
            out.write(len);
        } else if (len <= 0xff) {
            out.write(0x81);
            out.write(len);
        } else if (len <= 0xffff) {
            out.write(0x82);
            out.write((len >> 8) & 0xff);
            out.write(len & 0xff);
        } else {
            out.write(0x83);
            out.write((len >> 16) & 0xff);
            out.write((len >> 8) & 0xff);
            out.write(len & 0xff);
        }
        out.writeBytes(content);
        return out.toByteArray();
    }
}
