package ai.multica.server.storage;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Locale;

/**
 * RFC 6266 / RFC 5987 Content-Disposition formatting matching Go's {@code storage.ContentDisposition}
 * and {@code storage.AttachmentContentDisposition}.
 */
public final class ContentDispositions {
    private static final HexFormat UPPER_HEX = HexFormat.of().withUpperCase();
    private static final String RFC5987_PUNCT = "!#$&+-.^_`|~";

    private ContentDispositions() {}

    /**
     * Builds a Content-Disposition header value using {@code inline} for safe browser-renderable media
     * ({@code image/*} except {@code image/svg+xml}, {@code video/*}, {@code audio/*}, {@code application/pdf})
     * and {@code attachment} for everything else.
     */
    public static String contentDisposition(String contentType, String filename) {
        String disposition = isInlineContentType(contentType) ? "inline" : "attachment";
        return formatDisposition(disposition, filename);
    }

    /**
     * Builds a Content-Disposition header value that always forces {@code attachment}.
     */
    public static String attachmentContentDisposition(String filename) {
        return formatDisposition("attachment", filename);
    }

    /**
     * Reports whether a media type is safe to render inline.
     * {@code image/svg+xml} is explicitly excluded to prevent stored XSS.
     */
    public static boolean isInlineContentType(String contentType) {
        if (contentType == null) {
            return false;
        }
        String mediaType = contentType.strip().toLowerCase(Locale.ROOT);
        int semicolon = mediaType.indexOf(';');
        if (semicolon >= 0) {
            mediaType = mediaType.substring(0, semicolon).strip();
        }
        if ("image/svg+xml".equals(mediaType)) {
            return false;
        }
        return mediaType.startsWith("image/")
                || mediaType.startsWith("video/")
                || mediaType.startsWith("audio/")
                || "application/pdf".equals(mediaType);
    }

    static String sanitizeFilename(String name) {
        if (name == null || name.isEmpty()) {
            return "";
        }
        var sb = new StringBuilder(name.length());
        name.codePoints().forEach(cp -> {
            if (cp < 0x20 || cp == 0x7f || cp == '"' || cp == ';' || cp == '\\') {
                sb.append('_');
            } else {
                sb.appendCodePoint(cp);
            }
        });
        return sb.toString();
    }

    static String asciiOnlyFilename(String name) {
        if (name == null || name.isEmpty()) {
            return "";
        }
        var sb = new StringBuilder(name.length());
        name.codePoints().forEach(cp -> {
            if (cp > 0x7f) {
                sb.append('_');
            } else {
                sb.append((char) cp);
            }
        });
        return sb.toString();
    }

    static boolean needsRfc5987Encoding(String name) {
        return name != null && name.codePoints().anyMatch(cp -> cp > 0x7f);
    }

    static String rfc5987Encode(String name) {
        if (name == null || name.isEmpty()) {
            return "";
        }
        byte[] utf8 = name.getBytes(StandardCharsets.UTF_8);
        var sb = new StringBuilder(utf8.length * 3);
        for (byte b : utf8) {
            int unsigned = b & 0xff;
            if (unsigned <= 0x7f && isAttrChar(unsigned)) {
                sb.append((char) unsigned);
            } else {
                sb.append('%').append(UPPER_HEX.toHexDigits(b));
            }
        }
        return sb.toString();
    }

    private static String formatDisposition(String disposition, String rawFilename) {
        String filename = rawFilename == null ? "" : rawFilename;
        if (!needsRfc5987Encoding(filename)) {
            return disposition + "; filename=\"" + sanitizeFilename(filename) + "\"";
        }
        String asciiFallback = sanitizeFilename(asciiOnlyFilename(filename));
        return disposition + "; filename=\"" + asciiFallback + "\"; filename*=UTF-8''" + rfc5987Encode(filename);
    }

    private static boolean isAttrChar(int c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || RFC5987_PUNCT.indexOf(c) >= 0;
    }
}
