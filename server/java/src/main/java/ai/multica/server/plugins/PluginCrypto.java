package ai.multica.server.plugins;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.core.env.Environment;

/**
 * Cryptographic primitives matching Go's {@code internal/util/secretbox},
 * {@code NewPluginSurfaceTokenBox}, {@code SignHookPayload}, and token hashing.
 */
public final class PluginCrypto {
    public static final int KEY_SIZE = 32;
    private static final int GCM_NONCE_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final int GCM_TAG_BYTES = 16;
    private static final Duration HOOK_TIMESTAMP_TOLERANCE = Duration.ofMinutes(5);
    private static final SecureRandom RANDOM = new SecureRandom();

    private PluginCrypto() {}

    /**
     * AES-256-GCM authenticated symmetric box ({@code 12B nonce || ciphertext || 16B tag}).
     */
    public static final class SecretBox {
        private final byte[] currentKey;
        private final List<byte[]> previousKeys;

        public SecretBox(byte[] key, List<byte[]> previous) {
            if (key == null || key.length != KEY_SIZE) {
                throw new IllegalArgumentException("secretbox: key must be 32 bytes");
            }
            this.currentKey = Arrays.copyOf(key, key.length);
            List<byte[]> prevList = new ArrayList<>();
            if (previous != null) {
                for (byte[] p : previous) {
                    if (p != null) {
                        if (p.length != KEY_SIZE) {
                            throw new IllegalArgumentException("secretbox: previous key must be 32 bytes");
                        }
                        prevList.add(Arrays.copyOf(p, p.length));
                    }
                }
            }
            this.previousKeys = List.copyOf(prevList);
        }

        public SecretBox(byte[] key) {
            this(key, List.of());
        }

        public byte[] seal(byte[] plaintext) {
            return sealWithAad(plaintext, null);
        }

        public byte[] sealWithAad(byte[] plaintext, byte[] aad) {
            byte[] nonce = new byte[GCM_NONCE_BYTES];
            RANDOM.nextBytes(nonce);
            try {
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(
                        Cipher.ENCRYPT_MODE,
                        new SecretKeySpec(currentKey, "AES"),
                        new GCMParameterSpec(GCM_TAG_BITS, nonce));
                if (aad != null && aad.length > 0) {
                    cipher.updateAAD(aad);
                }
                byte[] encrypted = cipher.doFinal(plaintext == null ? new byte[0] : plaintext);
                byte[] out = new byte[GCM_NONCE_BYTES + encrypted.length];
                System.arraycopy(nonce, 0, out, 0, GCM_NONCE_BYTES);
                System.arraycopy(encrypted, 0, out, GCM_NONCE_BYTES, encrypted.length);
                return out;
            } catch (GeneralSecurityException e) {
                throw new IllegalStateException("secretbox seal failed", e);
            }
        }

        public byte[] open(byte[] sealed) throws GeneralSecurityException {
            return openWithAad(sealed, null);
        }

        public byte[] openWithAad(byte[] sealed, byte[] aad) throws GeneralSecurityException {
            if (sealed == null || sealed.length < GCM_NONCE_BYTES + GCM_TAG_BYTES) {
                throw new GeneralSecurityException("secretbox: ciphertext too short");
            }
            byte[] nonce = Arrays.copyOfRange(sealed, 0, GCM_NONCE_BYTES);
            byte[] ciphertextAndTag = Arrays.copyOfRange(sealed, GCM_NONCE_BYTES, sealed.length);
            try {
                return decryptOne(currentKey, nonce, ciphertextAndTag, aad);
            } catch (GeneralSecurityException primaryError) {
                for (byte[] prev : previousKeys) {
                    try {
                        return decryptOne(prev, nonce, ciphertextAndTag, aad);
                    } catch (GeneralSecurityException ignored) {
                        // Try next rotated key.
                    }
                }
                throw primaryError;
            }
        }

        private static byte[] decryptOne(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad)
                throws GeneralSecurityException {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(
                    Cipher.DECRYPT_MODE,
                    new SecretKeySpec(key, "AES"),
                    new GCMParameterSpec(GCM_TAG_BITS, nonce));
            if (aad != null && aad.length > 0) {
                cipher.updateAAD(aad);
            }
            return cipher.doFinal(ciphertextAndTag);
        }
    }

    public static byte[] loadDeploymentKey(Environment env) {
        String raw = env != null ? env.getProperty("MULTICA_PLUGIN_SECRET_KEY") : null;
        if (raw == null) {
            raw = System.getenv("MULTICA_PLUGIN_SECRET_KEY");
        }
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            byte[] decoded = Base64.getDecoder().decode(raw.strip());
            return decoded.length == KEY_SIZE ? decoded : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    public static SecretBox loadPluginSecretBox(Environment env) {
        byte[] current = loadDeploymentKey(env);
        if (current == null) {
            return null;
        }
        String prevRaw = env != null ? env.getProperty("MULTICA_PLUGIN_SECRET_KEY_PREVIOUS") : null;
        if (prevRaw == null) {
            prevRaw = System.getenv("MULTICA_PLUGIN_SECRET_KEY_PREVIOUS");
        }
        List<byte[]> previous = new ArrayList<>();
        if (prevRaw != null && !prevRaw.isBlank()) {
            try {
                byte[] prevDecoded = Base64.getDecoder().decode(prevRaw.strip());
                if (prevDecoded.length == KEY_SIZE) {
                    previous.add(prevDecoded);
                }
            } catch (IllegalArgumentException ignored) {
                // Ignore invalid optional previous key.
            }
        }
        return new SecretBox(current, previous);
    }

    public static SecretBox newSurfaceTokenBox(byte[] deploymentKey) {
        if (deploymentKey == null || deploymentKey.length != KEY_SIZE) {
            return null;
        }
        byte[] derived = hmacSha256(
                deploymentKey, "multica/plugin-surface-launch/v1".getBytes(StandardCharsets.UTF_8));
        return new SecretBox(derived);
    }

    public static byte[] deriveHookSigningKey(byte[] deploymentKey, UUID installationId) {
        if (deploymentKey == null || deploymentKey.length == 0) {
            throw PluginException.unavailable("hooks are disabled: MULTICA_PLUGIN_SECRET_KEY is not configured");
        }
        if (deploymentKey.length != KEY_SIZE) {
            throw PluginException.unavailable("hooks are disabled: MULTICA_PLUGIN_SECRET_KEY must decode to 32 bytes");
        }
        String material = "multica-plugin-hook-signature:v1:" + installationId.toString();
        return hmacSha256(deploymentKey, material.getBytes(StandardCharsets.UTF_8));
    }

    public static String hookSigningSecret(byte[] deploymentKey, UUID installationId) {
        byte[] key = deriveHookSigningKey(deploymentKey, installationId);
        return "whsec_" + HexFormat.of().formatHex(key);
    }

    public static String signHookPayload(byte[] deploymentKey, UUID installationId, String timestamp, byte[] body) {
        byte[] key = deriveHookSigningKey(deploymentKey, installationId);
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            mac.update(body);
            return HexFormat.of().formatHex(mac.doFinal());
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    public static void verifyHookSignature(
            String secretHex, String timestamp, byte[] body, String presented, Instant now) {
        String cleanSecret = secretHex.startsWith("whsec_") ? secretHex.substring(6) : secretHex;
        byte[] key;
        try {
            key = HexFormat.of().parseHex(cleanSecret);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("signing secret is not valid hex", e);
        }
        long seconds;
        try {
            seconds = Long.parseLong(timestamp);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("timestamp is not an integer", e);
        }
        Duration drift = Duration.between(Instant.ofEpochSecond(seconds), now).abs();
        if (drift.compareTo(HOOK_TIMESTAMP_TOLERANCE) > 0) {
            throw new IllegalArgumentException("timestamp is outside the accepted window");
        }
        byte[] expectedBytes;
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            mac.update(body);
            expectedBytes = HexFormat.of().formatHex(mac.doFinal()).getBytes(StandardCharsets.UTF_8);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
        String candidate = presented.startsWith("v1=") ? presented.substring(3) : presented;
        if (!MessageDigest.isEqual(expectedBytes, candidate.getBytes(StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("signature does not match");
        }
    }

    public static byte[] hmacSha256(byte[] key, byte[] message) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(message);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    public static String sha256Hex(byte[] input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(input));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public static String sha256Hex(String input) {
        return sha256Hex(input.getBytes(StandardCharsets.UTF_8));
    }

    public static String randomBase64Url(int numBytes) {
        byte[] raw = new byte[numBytes];
        RANDOM.nextBytes(raw);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
    }

    public static String mintPrefixedToken(String prefix, int numBytes) {
        return prefix + randomBase64Url(numBytes);
    }
}
