package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.GoDuration;
import jakarta.servlet.http.HttpServletRequest;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.URLDecoder;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Attachment download mode resolution ({@code auto}, {@code cloudfront}, {@code presign}, {@code proxy}),
 * URL durability checks, private/loopback host classification, TTL parsing, and RFC 3986 path unescaping.
 */
final class AttachmentDownloadMode {
    static final Duration DEFAULT_TTL = Duration.ofMinutes(30);
    static final int AVATAR_PROXY_MAX_AGE = 300;
    static final int AVATAR_REDIRECT_MAX_AGE_CAP = 60;

    private static final Pattern STABLE_CAPABILITY =
            Pattern.compile("(?U)(?:^|,)\\s*stable_attachment_urls\\s*(?:,|$)");
    private static final Set<String> SIGNATURE_QUERY_KEYS =
            Set.of("Signature", "X-Amz-Signature", "Key-Pair-Id", "Expires", "X-Amz-Expires");

    enum Mode {
        AUTO,
        CLOUDFRONT,
        PRESIGN,
        PROXY
    }

    private AttachmentDownloadMode() {}

    static Mode parseConfiguredMode(String raw) {
        if (raw == null) {
            return Mode.AUTO;
        }
        return switch (raw.strip().toLowerCase(Locale.ROOT)) {
            case "cloudfront" -> Mode.CLOUDFRONT;
            case "presign" -> Mode.PRESIGN;
            case "proxy" -> Mode.PROXY;
            default -> Mode.AUTO;
        };
    }

    static Mode resolve(Mode configured, boolean cfEnabled, boolean supportsPresign, String rawUrl) {
        return switch (configured == null ? Mode.AUTO : configured) {
            case CLOUDFRONT -> Mode.CLOUDFRONT;
            case PRESIGN -> Mode.PRESIGN;
            case PROXY -> Mode.PROXY;
            case AUTO -> {
                if (cfEnabled) {
                    yield Mode.CLOUDFRONT;
                }
                if (shouldProxyUrl(rawUrl)) {
                    yield Mode.PROXY;
                }
                yield supportsPresign ? Mode.PRESIGN : Mode.PROXY;
            }
        };
    }

    static Duration parseTtl(String raw) {
        if (raw != null && !raw.isBlank()) {
            try {
                String trimmed = raw.strip();
                long nanos = GoDuration.nanos(trimmed.startsWith("+") ? trimmed.substring(1) : trimmed);
                if (nanos > 0) {
                    return Duration.ofNanos(nanos);
                }
            } catch (ArithmeticException | NumberFormatException ignored) {
                // Invalid or nonpositive TTLs use the server default.
            }
        }
        return DEFAULT_TTL;
    }

    static boolean isStableUrlMode(HttpServletRequest request) {
        if (request == null) {
            return false;
        }
        var headers = request.getHeaders("X-Client-Capabilities");
        while (headers != null && headers.hasMoreElements()) {
            String value = headers.nextElement();
            if (value != null && STABLE_CAPABILITY.matcher(value).find()) {
                return true;
            }
        }
        return false;
    }

    static boolean isDurablePublicUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isEmpty()) {
            return false;
        }
        try {
            URI uri = URI.create(rawUrl);
            String scheme = uri.getScheme();
            if (scheme == null
                    || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))
                    || uri.getHost() == null
                    || uri.getHost().isEmpty()) {
                return false;
            }
            String rawQuery = uri.getRawQuery();
            if (rawQuery != null && !rawQuery.isEmpty()) {
                for (String pair : rawQuery.split("&")) {
                    int eq = pair.indexOf('=');
                    if (eq > 0 && eq + 1 < pair.length()) {
                        String key = decodeFormComponent(pair.substring(0, eq));
                        String val = decodeFormComponent(pair.substring(eq + 1));
                        if (key != null && val != null && !val.isEmpty() && SIGNATURE_QUERY_KEYS.contains(key)) {
                            return false;
                        }
                    }
                }
            }
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static String decodeFormComponent(String part) {
        try {
            return URLDecoder.decode(part, UTF_8);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    static boolean shouldProxyUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isEmpty()) {
            return true;
        }
        URI uri;
        try {
            uri = URI.create(rawUrl);
        } catch (IllegalArgumentException e) {
            return true;
        }
        String rawHost = uri.getHost();
        if (rawHost == null || rawHost.isEmpty()) {
            return true;
        }
        String host = rawHost.strip().toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        while (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        if (host.isEmpty() || "localhost".equals(host) || host.endsWith(".localhost")) {
            return true;
        }
        if (!host.contains(".")) {
            return true;
        }
        if (host.endsWith(".local")
                || host.endsWith(".localdomain")
                || host.endsWith(".internal")
                || host.endsWith(".lan")
                || host.endsWith(".home")
                || host.endsWith(".docker")) {
            return true;
        }
        int[] ipv4 = parseIpv4Literal(host);
        if (ipv4 != null) {
            return isNonPublicIpv4(ipv4);
        }
        if (host.contains(":")) {
            return isNonPublicIpv6WithDot(host);
        }
        return false;
    }

    private static int[] parseIpv4Literal(String host) {
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        int[] octets = new int[4];
        for (int i = 0; i < 4; i++) {
            String part = parts[i];
            if (part.isEmpty() || part.length() > 3 || (part.length() > 1 && part.charAt(0) == '0')) {
                return null;
            }
            for (int j = 0; j < part.length(); j++) {
                char c = part.charAt(j);
                if (c < '0' || c > '9') {
                    return null;
                }
            }
            int value = Integer.parseInt(part);
            if (value > 255) {
                return null;
            }
            octets[i] = value;
        }
        return octets;
    }

    private static boolean isNonPublicIpv4(int[] b) {
        int b0 = b[0];
        int b1 = b[1];
        int b2 = b[2];
        int b3 = b[3];
        if (b0 == 127) {
            return true; // 127.0.0.0/8 loopback
        }
        if (b0 == 10
                || (b0 == 172 && (b1 & 0xF0) == 16)
                || (b0 == 192 && b1 == 168)) {
            return true; // RFC 1918 private
        }
        if (b0 == 169 && b1 == 254) {
            return true; // 169.254.0.0/16 link-local unicast
        }
        if (b0 == 224 && b1 == 0 && b2 == 0) {
            return true; // 224.0.0.0/24 link-local multicast
        }
        return b0 == 0 && b1 == 0 && b2 == 0 && b3 == 0; // 0.0.0.0 unspecified
    }

    private static boolean isNonPublicIpv6WithDot(String host) {
        String clean = host;
        int zone = clean.indexOf('%');
        if (zone >= 0) {
            clean = clean.substring(0, zone);
        }
        int lastColon = clean.lastIndexOf(':');
        if (lastColon < 0) {
            return false;
        }
        String prefix = clean.substring(0, lastColon);
        int[] embeddedV4 = parseIpv4Literal(clean.substring(lastColon + 1));
        if (embeddedV4 == null) {
            return false;
        }
        if ("::ffff".equalsIgnoreCase(prefix) || "0:0:0:0:0:ffff".equalsIgnoreCase(prefix)) {
            return isNonPublicIpv4(embeddedV4);
        }
        if ("::".equals(prefix) || "0:0:0:0:0:0".equalsIgnoreCase(prefix)) {
            return isNonPublicIpv4(embeddedV4);
        }
        if (prefix.startsWith("fc") || prefix.startsWith("fd")) {
            return true; // fc00::/7 unique local
        }
        if (prefix.startsWith("fe8") || prefix.startsWith("fe9") || prefix.startsWith("fea") || prefix.startsWith("feb")) {
            return true; // fe80::/10 link-local unicast
        }
        return prefix.startsWith("ff01:") || prefix.startsWith("ff02:");
    }

    static int avatarRedirectMaxAge(Duration ttl) {
        long seconds = ttl == null ? 0L : ttl.toSeconds();
        long half = seconds / 2L;
        if (half <= 0L) {
            return 0;
        }
        return (int) Math.min(AVATAR_REDIRECT_MAX_AGE_CAP, half);
    }

    static String avatarCacheControl(int maxAgeSeconds) {
        if (maxAgeSeconds <= 0) {
            return "no-store";
        }
        return "private, max-age=" + maxAgeSeconds;
    }

    /**
     * Unescapes RFC 3986 percent-encoded path segments matching Go's {@code url.PathUnescape}
     * (literal {@code '+'} is preserved, and malformed {@code '%'} sequences return {@code null}).
     */
    static String pathUnescape(String raw) {
        if (raw == null) {
            return null;
        }
        if (raw.indexOf('%') < 0) {
            return raw;
        }
        var out = new ByteArrayOutputStream(raw.length());
        byte[] bytes = raw.getBytes(UTF_8);
        for (int i = 0; i < bytes.length; i++) {
            byte b = bytes[i];
            if (b == '%') {
                if (i + 2 >= bytes.length) {
                    return null;
                }
                int hi = hexDigit(bytes[i + 1]);
                int lo = hexDigit(bytes[i + 2]);
                if (hi < 0 || lo < 0) {
                    return null;
                }
                out.write((hi << 4) | lo);
                i += 2;
            } else {
                out.write(b);
            }
        }
        return out.toString(UTF_8);
    }

    private static int hexDigit(byte b) {
        if (b >= '0' && b <= '9') {
            return b - '0';
        }
        if (b >= 'a' && b <= 'f') {
            return b - 'a' + 10;
        }
        if (b >= 'A' && b <= 'F') {
            return b - 'A' + 10;
        }
        return -1;
    }
}
