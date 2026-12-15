package ai.multica.server.storage;

import static java.nio.charset.StandardCharsets.US_ASCII;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Exact port of Go's {@code net/http.DetectContentType} (WHATWG 512-byte MIME sniffing)
 * combined with Multica's extension-based content-type overrides.
 */
public final class MimeSniffer {
    public static final int SNIFF_LEN = 512;

    private static final Map<String, String> EXTENSION_OVERRIDES = Map.of(
            ".svg", "image/svg+xml",
            ".css", "text/css",
            ".js", "application/javascript",
            ".mjs", "application/javascript",
            ".json", "application/json",
            ".wasm", "application/wasm");

    private static final byte[] MP4_FTYP = "ftyp".getBytes(US_ASCII);
    private static final byte[] MP4_BRAND = "mp4".getBytes(US_ASCII);

    private static final List<Signature> SIGNATURES = List.of(
            new HtmlSig("<!DOCTYPE HTML"),
            new HtmlSig("<HTML"),
            new HtmlSig("<HEAD"),
            new HtmlSig("<SCRIPT"),
            new HtmlSig("<IFRAME"),
            new HtmlSig("<H1"),
            new HtmlSig("<DIV"),
            new HtmlSig("<FONT"),
            new HtmlSig("<TABLE"),
            new HtmlSig("<A"),
            new HtmlSig("<STYLE"),
            new HtmlSig("<TITLE"),
            new HtmlSig("<B"),
            new HtmlSig("<BODY"),
            new HtmlSig("<BR"),
            new HtmlSig("<P"),
            new HtmlSig("<!--"),
            new MaskedSig(bytes(0xFF, 0xFF, 0xFF, 0xFF, 0xFF), ascii("<?xml"), true, "text/xml; charset=utf-8"),
            new ExactSig(ascii("%PDF-"), "application/pdf"),
            new ExactSig(ascii("%!PS-Adobe-"), "application/postscript"),

            // UTF BOMs.
            new MaskedSig(bytes(0xFF, 0xFF, 0x00, 0x00), bytes(0xFE, 0xFF, 0x00, 0x00), false, "text/plain; charset=utf-16be"),
            new MaskedSig(bytes(0xFF, 0xFF, 0x00, 0x00), bytes(0xFF, 0xFE, 0x00, 0x00), false, "text/plain; charset=utf-16le"),
            new MaskedSig(bytes(0xFF, 0xFF, 0xFF, 0x00), bytes(0xEF, 0xBB, 0xBF, 0x00), false, "text/plain; charset=utf-8"),

            // Image types.
            new ExactSig(bytes(0x00, 0x00, 0x01, 0x00), "image/x-icon"),
            new ExactSig(bytes(0x00, 0x00, 0x02, 0x00), "image/x-icon"),
            new ExactSig(ascii("BM"), "image/bmp"),
            new ExactSig(ascii("GIF87a"), "image/gif"),
            new ExactSig(ascii("GIF89a"), "image/gif"),
            new MaskedSig(
                    bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF),
                    bytes('R', 'I', 'F', 'F', 0x00, 0x00, 0x00, 0x00, 'W', 'E', 'B', 'P', 'V', 'P'),
                    false,
                    "image/webp"),
            new ExactSig(bytes(0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A), "image/png"),
            new ExactSig(bytes(0xFF, 0xD8, 0xFF), "image/jpeg"),

            // Audio and Video types.
            new MaskedSig(
                    bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF),
                    bytes('F', 'O', 'R', 'M', 0x00, 0x00, 0x00, 0x00, 'A', 'I', 'F', 'F'),
                    false,
                    "audio/aiff"),
            new MaskedSig(bytes(0xFF, 0xFF, 0xFF), ascii("ID3"), false, "audio/mpeg"),
            new MaskedSig(bytes(0xFF, 0xFF, 0xFF, 0xFF, 0xFF), bytes('O', 'g', 'g', 'S', 0x00), false, "application/ogg"),
            new MaskedSig(
                    bytes(0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF),
                    bytes('M', 'T', 'h', 'd', 0x00, 0x00, 0x00, 0x06),
                    false,
                    "audio/midi"),
            new MaskedSig(
                    bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF),
                    bytes('R', 'I', 'F', 'F', 0x00, 0x00, 0x00, 0x00, 'A', 'V', 'I', ' '),
                    false,
                    "video/avi"),
            new MaskedSig(
                    bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF),
                    bytes('R', 'I', 'F', 'F', 0x00, 0x00, 0x00, 0x00, 'W', 'A', 'V', 'E'),
                    false,
                    "audio/wave"),
            new Mp4Sig(),
            new ExactSig(bytes(0x1A, 0x45, 0xDF, 0xA3), "video/webm"),

            // Font types.
            new MaskedSig(eotMask(), eotPattern(), false, "application/vnd.ms-fontobject"),
            new ExactSig(bytes(0x00, 0x01, 0x00, 0x00), "font/ttf"),
            new ExactSig(ascii("OTTO"), "font/otf"),
            new ExactSig(ascii("ttcf"), "font/collection"),
            new ExactSig(ascii("wOFF"), "font/woff"),
            new ExactSig(ascii("wOF2"), "font/woff2"),

            // Archive types & WebAssembly.
            new ExactSig(bytes(0x1F, 0x8B, 0x08), "application/x-gzip"),
            new ExactSig(bytes('P', 'K', 0x03, 0x04), "application/zip"),
            new ExactSig(bytes('R', 'a', 'r', '!', 0x1A, 0x07, 0x00), "application/x-rar-compressed"),
            new ExactSig(bytes('R', 'a', 'r', '!', 0x1A, 0x07, 0x01, 0x00), "application/x-rar-compressed"),
            new ExactSig(bytes(0x00, 0x61, 0x73, 0x6D), "application/wasm"),

            // Plain-text fallback must remain last before application/octet-stream.
            new TextSig());

    private MimeSniffer() {}

    /**
     * Detects the MIME type from at most the first 512 bytes of {@code data}, matching Go's {@code http.DetectContentType}.
     */
    public static String detectContentType(byte[] data) {
        return detectContentType(data, data == null ? 0 : data.length);
    }

    /**
     * Detects the MIME type from at most {@code min(length, 512)} leading bytes of {@code data}.
     */
    public static String detectContentType(byte[] data, int length) {
        byte[] buf = data == null ? new byte[0] : data;
        int limit = Math.min(Math.max(0, Math.min(length, buf.length)), SNIFF_LEN);

        int firstNonWs = 0;
        while (firstNonWs < limit && isWhitespace(buf[firstNonWs])) {
            firstNonWs++;
        }

        for (Signature sig : SIGNATURES) {
            String ct = sig.match(buf, limit, firstNonWs);
            if (ct != null) {
                return ct;
            }
        }
        return "application/octet-stream";
    }

    /**
     * Detects the MIME type from {@code data} and applies Multica's extension-based overrides for {@code filename}.
     */
    public static String detectContentType(byte[] data, String filename) {
        String detected = detectContentType(data);
        String override = extensionOverride(filename);
        return override != null ? override : detected;
    }

    /**
     * Alias for {@link #detectContentType(byte[], String)}.
     */
    public static String sniff(byte[] data, String filename) {
        return detectContentType(data, filename);
    }

    /**
     * Returns the extension-based MIME override for {@code filename}, or {@code null} when none applies.
     */
    public static String extensionOverride(String filename) {
        String ext = posixExt(filename).toLowerCase(Locale.ROOT);
        return ext.isEmpty() ? null : EXTENSION_OVERRIDES.get(ext);
    }

    /**
     * Matches Go's {@code path.Ext}: scans back from the end to the last {@code '.'} before any {@code '/'}.
     */
    static String posixExt(String filename) {
        if (filename == null || filename.isEmpty()) {
            return "";
        }
        for (int i = filename.length() - 1; i >= 0 && filename.charAt(i) != '/'; i--) {
            if (filename.charAt(i) == '.') {
                return filename.substring(i);
            }
        }
        return "";
    }

    private static boolean isWhitespace(byte b) {
        return b == '\t' || b == '\n' || b == 0x0C || b == '\r' || b == ' ';
    }

    private static boolean isTagTerminator(byte b) {
        return b == ' ' || b == '>';
    }

    private interface Signature {
        String match(byte[] data, int limit, int firstNonWs);
    }

    private record ExactSig(byte[] sig, String contentType) implements Signature {
        @Override
        public String match(byte[] data, int limit, int firstNonWs) {
            if (limit < sig.length) {
                return null;
            }
            for (int i = 0; i < sig.length; i++) {
                if (data[i] != sig[i]) {
                    return null;
                }
            }
            return contentType;
        }
    }

    private record MaskedSig(byte[] mask, byte[] pat, boolean skipWs, String contentType) implements Signature {
        @Override
        public String match(byte[] data, int limit, int firstNonWs) {
            int offset = skipWs ? firstNonWs : 0;
            if (pat.length != mask.length || limit - offset < pat.length) {
                return null;
            }
            for (int i = 0; i < pat.length; i++) {
                if ((data[offset + i] & mask[i]) != pat[i]) {
                    return null;
                }
            }
            return contentType;
        }
    }

    private static final class HtmlSig implements Signature {
        private final byte[] pattern;

        HtmlSig(String tag) {
            this.pattern = ascii(tag);
        }

        @Override
        public String match(byte[] data, int limit, int firstNonWs) {
            if (limit - firstNonWs < pattern.length + 1) {
                return null;
            }
            for (int i = 0; i < pattern.length; i++) {
                int b = pattern[i] & 0xFF;
                int db = data[firstNonWs + i] & 0xFF;
                if ('A' <= b && b <= 'Z') {
                    db &= 0xDF;
                }
                if (b != db) {
                    return null;
                }
            }
            if (!isTagTerminator(data[firstNonWs + pattern.length])) {
                return null;
            }
            return "text/html; charset=utf-8";
        }
    }

    private static final class Mp4Sig implements Signature {
        @Override
        public String match(byte[] data, int limit, int firstNonWs) {
            if (limit < 12) {
                return null;
            }
            long boxSize = Integer.toUnsignedLong(
                    ((data[0] & 0xFF) << 24)
                            | ((data[1] & 0xFF) << 16)
                            | ((data[2] & 0xFF) << 8)
                            | (data[3] & 0xFF));
            if (limit < boxSize || boxSize % 4 != 0) {
                return null;
            }
            for (int i = 0; i < MP4_FTYP.length; i++) {
                if (data[4 + i] != MP4_FTYP[i]) {
                    return null;
                }
            }
            for (int st = 8; st < (int) boxSize; st += 4) {
                if (st == 12) {
                    continue;
                }
                if (data[st] == MP4_BRAND[0] && data[st + 1] == MP4_BRAND[1] && data[st + 2] == MP4_BRAND[2]) {
                    return "video/mp4";
                }
            }
            return null;
        }
    }

    private static final class TextSig implements Signature {
        @Override
        public String match(byte[] data, int limit, int firstNonWs) {
            for (int i = firstNonWs; i < limit; i++) {
                int b = data[i] & 0xFF;
                if (b <= 0x08 || b == 0x0B || (0x0E <= b && b <= 0x1A) || (0x1C <= b && b <= 0x1F)) {
                    return null;
                }
            }
            return "text/plain; charset=utf-8";
        }
    }

    private static byte[] ascii(String s) {
        return s.getBytes(US_ASCII);
    }

    private static byte[] bytes(int... values) {
        byte[] out = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = (byte) values[i];
        }
        return out;
    }

    private static byte[] eotMask() {
        byte[] mask = new byte[36];
        mask[34] = (byte) 0xFF;
        mask[35] = (byte) 0xFF;
        return mask;
    }

    private static byte[] eotPattern() {
        byte[] pat = new byte[36];
        pat[34] = 'L';
        pat[35] = 'P';
        return pat;
    }
}
