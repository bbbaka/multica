package ai.multica.server.daemon;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * AES-256-GCM symmetric secret box compatible with Go {@code internal/util/secretbox}.
 * Format: {@code 12-byte nonce || ciphertext || 16-byte GCM tag}.
 *
 * <p>Manages both {@code MULTICA_VCS_SECRET_KEY} (used by Qoder Cloud Agents {@code cloud_agent_connection})
 * and {@code MULTICA_PLUGIN_SECRET_KEY} (used by Plugin hooks &amp; MCP credentials).
 */
@Component
public final class VcsSecretBox {
    private static final int KEY_SIZE = 32;
    private static final int NONCE_SIZE = 12;
    private static final int TAG_BITS = 128;
    private static final int MIN_SEALED_SIZE = NONCE_SIZE + (TAG_BITS / 8);
    private static final SecureRandom RANDOM = new SecureRandom();

    private final List<byte[]> vcsKeys;
    private final List<byte[]> pluginKeys;

    @Autowired
    public VcsSecretBox(Environment env) {
        this.vcsKeys = loadKeyChain(
                env == null ? "" : env.getProperty("MULTICA_VCS_SECRET_KEY", ""),
                env == null ? "" : env.getProperty("MULTICA_VCS_SECRET_KEY_PREVIOUS", ""));
        this.pluginKeys = loadKeyChain(
                env == null ? "" : env.getProperty("MULTICA_PLUGIN_SECRET_KEY", ""),
                env == null ? "" : env.getProperty("MULTICA_PLUGIN_SECRET_KEY_PREVIOUS", ""));
    }

    public static VcsSecretBox ofKeys(byte[] vcsKey, byte[] pluginKey) {
        List<byte[]> vcs = vcsKey != null && vcsKey.length == KEY_SIZE ? List.of(Arrays.copyOf(vcsKey, KEY_SIZE)) : List.of();
        List<byte[]> plugin = pluginKey != null && pluginKey.length == KEY_SIZE ? List.of(Arrays.copyOf(pluginKey, KEY_SIZE)) : List.of();
        return new VcsSecretBox(vcs, plugin);
    }

    private VcsSecretBox(List<byte[]> vcsKeys, List<byte[]> pluginKeys) {
        this.vcsKeys = vcsKeys;
        this.pluginKeys = pluginKeys;
    }

    public boolean isVcsConfigured() {
        return !vcsKeys.isEmpty();
    }

    public boolean isPluginConfigured() {
        return !pluginKeys.isEmpty();
    }

    public byte[] pluginDeploymentKey() {
        return pluginKeys.isEmpty() ? null : Arrays.copyOf(pluginKeys.getFirst(), KEY_SIZE);
    }

    public String sealVcsBase64(String plaintext) {
        if (vcsKeys.isEmpty()) {
            throw new IllegalStateException("MULTICA_VCS_SECRET_KEY is not configured");
        }
        byte[] sealed = sealBytes(vcsKeys.getFirst(), plaintext.getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(sealed);
    }

    public String openVcsBase64(String encoded) {
        if (encoded == null || encoded.isEmpty()) {
            return "";
        }
        if (vcsKeys.isEmpty()) {
            throw new IllegalStateException("MULTICA_VCS_SECRET_KEY is not configured");
        }
        byte[] ciphertext = Base64.getDecoder().decode(encoded);
        return new String(openBytes(vcsKeys, ciphertext), StandardCharsets.UTF_8);
    }

    public String openPluginSecret(byte[] ciphertext) {
        if (ciphertext == null || ciphertext.length == 0) {
            return "";
        }
        if (pluginKeys.isEmpty()) {
            throw new IllegalStateException("MULTICA_PLUGIN_SECRET_KEY is not configured");
        }
        return new String(openBytes(pluginKeys, ciphertext), StandardCharsets.UTF_8);
    }

    public byte[] derivePluginHookSigningKey(java.util.UUID installationId) {
        if (pluginKeys.isEmpty()) {
            throw new IllegalStateException("MULTICA_PLUGIN_SECRET_KEY is not configured");
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(pluginKeys.getFirst(), "HmacSHA256"));
            mac.update("multica-plugin-hook-signature:v1:".getBytes(StandardCharsets.UTF_8));
            mac.update(installationId.toString().getBytes(StandardCharsets.UTF_8));
            return mac.doFinal();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to derive plugin hook signing key", e);
        }
    }

    private static byte[] sealBytes(byte[] key, byte[] plaintext) {
        try {
            byte[] nonce = new byte[NONCE_SIZE];
            RANDOM.nextBytes(nonce);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, nonce));
            byte[] encrypted = cipher.doFinal(plaintext);
            byte[] out = new byte[NONCE_SIZE + encrypted.length];
            System.arraycopy(nonce, 0, out, 0, NONCE_SIZE);
            System.arraycopy(encrypted, 0, out, NONCE_SIZE, encrypted.length);
            return out;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("secretbox seal failed", e);
        }
    }

    private static byte[] openBytes(List<byte[]> keys, byte[] sealed) {
        if (sealed.length < MIN_SEALED_SIZE) {
            throw new IllegalArgumentException("secretbox: ciphertext too short");
        }
        byte[] nonce = Arrays.copyOfRange(sealed, 0, NONCE_SIZE);
        byte[] body = Arrays.copyOfRange(sealed, NONCE_SIZE, sealed.length);
        GeneralSecurityException firstError = null;
        for (byte[] key : keys) {
            try {
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, nonce));
                return cipher.doFinal(body);
            } catch (GeneralSecurityException e) {
                if (firstError == null) {
                    firstError = e;
                }
            }
        }
        throw new IllegalArgumentException("secretbox: decryption failed", firstError);
    }

    private static List<byte[]> loadKeyChain(String currentRaw, String previousRaw) {
        byte[] current = decodeKey(currentRaw);
        if (current == null) {
            return List.of();
        }
        List<byte[]> keys = new ArrayList<>(2);
        keys.add(current);
        if (previousRaw != null && !previousRaw.isBlank()) {
            for (String part : previousRaw.split(",")) {
                byte[] prev = decodeKey(part);
                if (prev != null) {
                    keys.add(prev);
                }
            }
        }
        return List.copyOf(keys);
    }

    private static byte[] decodeKey(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.strip();
        try {
            byte[] decoded = Base64.getDecoder().decode(trimmed);
            if (decoded.length == KEY_SIZE) {
                return decoded;
            }
        } catch (IllegalArgumentException ignored) {
            // Try URL-safe base64 or hex if configured in test harnesses.
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(trimmed);
            if (decoded.length == KEY_SIZE) {
                return decoded;
            }
        } catch (IllegalArgumentException ignored) {
        }
        if (trimmed.length() == KEY_SIZE * 2) {
            try {
                byte[] decoded = java.util.HexFormat.of().parseHex(trimmed);
                if (decoded.length == KEY_SIZE) {
                    return decoded;
                }
            } catch (IllegalArgumentException ignored) {
            }
        }
        return null;
    }
}
