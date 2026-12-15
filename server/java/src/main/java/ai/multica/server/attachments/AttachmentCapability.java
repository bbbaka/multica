package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Signs and verifies 60-second attachment download capability links for proxy-mode downloads,
 * binding version, attachment ID, Unix expiry, and inline vs forced-attachment intent.
 */
final class AttachmentCapability {
    private static final HexFormat HEX = HexFormat.of();
    private final SecretKeySpec key;

    AttachmentCapability(String secret) {
        try {
            String raw = secret == null ? "" : secret;
            byte[] material = ("attachment-download-capability:" + raw).getBytes(UTF_8);
            key = raw.isBlank()
                    ? null
                    : new SecretKeySpec(MessageDigest.getInstance("SHA-256").digest(material), "HmacSHA256");
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    boolean enabled() {
        return key != null;
    }

    String sign(String id, boolean force, Instant now) {
        if (!enabled()) {
            return "/api/attachments/" + id + "/download";
        }
        long expiry = now.getEpochSecond() + 60;
        return "/api/attachments/"
                + id
                + "/signed-download?exp="
                + expiry
                + "&sig="
                + HEX.formatHex(signature(id, expiry, force))
                + (force ? "&dl=1" : "");
    }

    boolean verify(String id, String rawExpiry, String rawSignature, boolean force, Instant now) {
        if (!enabled()
                || id == null
                || id.isEmpty()
                || rawExpiry == null
                || rawSignature == null
                || rawSignature.length() != 64) {
            return false;
        }
        try {
            if (!rawExpiry.matches("[+-]?[0-9]+")) {
                return false;
            }
            long expiry = Long.parseLong(rawExpiry);
            return expiry >= now.getEpochSecond()
                    && MessageDigest.isEqual(signature(id, expiry, force), HEX.parseHex(rawSignature));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private byte[] signature(String id, long expiry, boolean force) {
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(key);
            String input = "v1|" + id + "|" + expiry + (force ? "|attachment" : "");
            return mac.doFinal(input.getBytes(UTF_8));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
