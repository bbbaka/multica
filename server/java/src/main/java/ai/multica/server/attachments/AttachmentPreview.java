package ai.multica.server.attachments;

import ai.multica.server.RequestJson;
import ai.multica.server.storage.ContentDispositions;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ClassPathResource;

/**
 * Text-preview whitelist ({@code attachment_text_preview.json}), byte-size limits,
 * Content-Disposition formatting, and attachment preview Content-Security-Policy builder.
 */
record AttachmentPreview(
        List<String> contentTypePrefixes,
        List<String> contentTypes,
        List<String> extensions,
        List<String> basenames) {
    private static final Pattern SIZE = Pattern.compile("([0-9]+)\\s*(b|ki?b|mi?b)?", Pattern.CASE_INSENSITIVE);
    private static final int DEFAULT = 2 << 20;
    private static final int MAX = 16 << 20;

    AttachmentPreview {
        validate(contentTypePrefixes, entry -> entry.endsWith("/"));
        validate(contentTypes, entry -> entry.contains("/") && !entry.contains(";"));
        validate(extensions, entry -> !entry.startsWith(".") && !entry.contains("/") && !entry.contains("\\"));
        validate(basenames, entry -> !entry.contains("/"));
    }

    static AttachmentPreview load() {
        try (var input = new ClassPathResource("attachment_text_preview.json").getInputStream()) {
            return RequestJson.reader(AttachmentPreview.class).readValue(input);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void validate(List<String> entries, Predicate<String> valid) {
        if (entries == null
                || entries.isEmpty()
                || entries.size() != new HashSet<>(entries).size()
                || entries.stream().anyMatch(s -> s == null
                        || s.isEmpty()
                        || !s.equals(s.strip().toLowerCase(Locale.ROOT))
                        || !valid.test(s))) {
            throw new IllegalArgumentException("invalid attachment_text_preview.json");
        }
    }

    boolean allows(String type, String filename) {
        var mime = mime(type == null ? "" : type);
        if (contentTypes.contains(mime) || contentTypePrefixes.stream().anyMatch(mime::startsWith)) {
            return true;
        }
        String rawName = filename == null ? "" : filename;
        String name = rawName.toLowerCase(Locale.ROOT).replace('\\', '/').replaceFirst("/+$", "");
        var base = name.substring(name.lastIndexOf('/') + 1);
        int dot = base.lastIndexOf('.');
        return basenames.contains(base) || (dot >= 0 && extensions.contains(base.substring(dot + 1)));
    }

    static int limit(String value) {
        if (value == null) {
            return DEFAULT;
        }
        var match = SIZE.matcher(value.strip());
        if (!match.matches()) {
            return DEFAULT;
        }
        try {
            long count = Long.parseLong(match.group(1));
            int factor = switch (match.group(2) == null ? "" : match.group(2).toLowerCase(Locale.ROOT)) {
                case "kb", "kib" -> 1 << 10;
                case "mb", "mib" -> 1 << 20;
                default -> 1;
            };
            return count == 0 ? DEFAULT : (int) Math.min(count, MAX / factor) * factor;
        } catch (NumberFormatException e) {
            return DEFAULT;
        }
    }

    static String csp(Environment env) {
        var raw = env.getProperty("CORS_ALLOWED_ORIGINS", "").strip();
        if (raw.isEmpty()) {
            raw = env.getProperty("FRONTEND_ORIGIN", "").strip();
        }
        if (raw.replace(",", "").isBlank()) {
            raw = "http://localhost:3000,http://localhost:5173,http://localhost:5174";
        }
        var sources = new LinkedHashSet<String>();
        sources.add("'self'");
        for (var source : raw.split(",")) {
            String candidate = source.strip();
            if (candidate.isEmpty() || "*".equals(candidate)) {
                continue;
            }
            try {
                URI uri = URI.create(candidate);
                if (uri.getHost() != null
                        && ("http".equalsIgnoreCase(uri.getScheme())
                                || "https".equalsIgnoreCase(uri.getScheme()))) {
                    sources.add(uri.getScheme().toLowerCase(Locale.ROOT)
                            + "://"
                            + uri.getHost().toLowerCase(Locale.ROOT)
                            + (uri.getPort() < 0 ? "" : ":" + uri.getPort()));
                }
            } catch (IllegalArgumentException ignored) {
                // Invalid origins must not add frame permissions.
            }
        }
        return "default-src 'none'; img-src 'self' data:; media-src 'self'; frame-ancestors "
                + String.join(" ", sources)
                + "; object-src 'none'; base-uri 'none'; form-action 'none'";
    }

    private static String mime(String type) {
        int end = type.indexOf(';');
        return (end < 0 ? type : type.substring(0, end)).strip().toLowerCase(Locale.ROOT);
    }

    static String disposition(String type, String filename, boolean force) {
        return force
                ? ContentDispositions.attachmentContentDisposition(filename)
                : ContentDispositions.contentDisposition(type, filename);
    }
}
