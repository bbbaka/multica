package ai.multica.server.agents;

import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportCapExceededException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

/**
 * Parses {@code SKILL.md} YAML frontmatter, validates bundle file paths and budgets,
 * filters binary/OS noise files, and extracts {@code .skill}/{@code .zip} archives
 * with zip-slip and path-collision protection.
 */
final class SkillBundleParser {
    static final int MAX_FILE_BYTES = 1 << 20; // 1 MiB
    static final int MAX_BUNDLE_BYTES = 8 << 20; // 8 MiB
    static final int MAX_FILE_COUNT = 512;
    static final int MAX_ARCHIVE_UPLOAD_BYTES = 16 << 20; // 16 MiB
    static final String CONTENT_FILENAME = "SKILL.md";

    private static final Pattern FRONTMATTER = Pattern.compile("(?s)\\A---\\r?\\n(.*?\\r?\\n)---");
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final Set<String> BINARY_EXTENSIONS = Set.of(
            ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".tiff", ".ico", ".heic",
            ".ttf", ".otf", ".woff", ".woff2", ".eot",
            ".zip", ".gz", ".tar", ".bz2", ".7z", ".rar",
            ".pdf", ".docx", ".xlsx", ".pptx", ".doc", ".xls", ".ppt",
            ".mp3", ".mp4", ".wav", ".avi", ".mov", ".webm", ".m4a", ".flac",
            ".exe", ".dll", ".so", ".dylib", ".class", ".jar", ".wasm",
            ".db", ".sqlite", ".sqlite3", ".pyc");

    private SkillBundleParser() {}

    record Frontmatter(String name, String description) {}

    record SupportingFile(String path, String content) {}

    record ImportedSkill(
            String name,
            String description,
            String content,
            List<SupportingFile> files,
            Map<String, Object> origin) {}

    static final class ArchiveParseException extends RuntimeException {
        ArchiveParseException(String message) {
            super(message);
        }
    }

    static final class BundleBuilder {
        private String name;
        private String description;
        private String content = "";
        private Map<String, Object> origin;
        private final List<SupportingFile> files = new ArrayList<>();
        private int bundleSize = 0;

        BundleBuilder(String name, String description, Map<String, Object> origin) {
            this.name = sanitizeText(name);
            this.description = sanitizeText(description);
            this.origin = origin;
        }

        BundleBuilder content(String content) {
            String cleaned = sanitizeText(content);
            int bytes = cleaned.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > MAX_FILE_BYTES) {
                throw new ImportCapExceededException(
                        "skill file \"SKILL.md\" is " + bytes + " bytes, exceeding the " + MAX_FILE_BYTES
                                + " byte per-file limit");
            }
            this.content = cleaned;
            return this;
        }

        String content() {
            return content;
        }

        void addFile(String path, String rawContent) {
            if (path == null || isLikelyBinaryFilePath(path) || isReservedContentPath(path)) {
                return;
            }
            if (!isSafeFilePath(path)) {
                return;
            }
            String cleaned = sanitizeText(rawContent);
            int fileBytes = cleaned.getBytes(StandardCharsets.UTF_8).length;
            if (fileBytes > MAX_FILE_BYTES) {
                throw new ImportCapExceededException("file exceeds " + MAX_FILE_BYTES + " byte limit");
            }
            if (files.size() >= MAX_FILE_COUNT) {
                throw new ImportCapExceededException("import bundle exceeds " + MAX_FILE_COUNT + " file limit");
            }
            if (bundleSize + fileBytes > MAX_BUNDLE_BYTES) {
                throw new ImportCapExceededException("import bundle exceeds " + MAX_BUNDLE_BYTES + " byte limit");
            }
            files.add(new SupportingFile(path, cleaned));
            bundleSize += fileBytes;
        }

        ImportedSkill build() {
            List<SupportingFile> sorted = new ArrayList<>(files);
            sorted.sort(Comparator.comparing(SupportingFile::path));
            return new ImportedSkill(name, description, content, List.copyOf(sorted), origin);
        }
    }

    static String sanitizeText(String value) {
        return value == null ? "" : value.replace("\0", "");
    }

    static Frontmatter parseFrontmatter(String content) {
        if (content == null || !content.startsWith("---")) {
            return new Frontmatter("", "");
        }
        Matcher matcher = FRONTMATTER.matcher(content);
        if (!matcher.find()) {
            return new Frontmatter("", "");
        }
        try {
            LoaderOptions opts = new LoaderOptions();
            opts.setCodePointLimit(MAX_FILE_BYTES);
            opts.setMaxAliasesForCollections(50);
            Yaml yaml = new Yaml(new SafeConstructor(opts));
            Object loaded = yaml.load(matcher.group(1));
            if (!(loaded instanceof Map<?, ?> fm)) {
                return new Frontmatter("", "");
            }
            String name = coerceFrontmatterValue(fm.get("name")).strip();
            String description = coerceFrontmatterValue(fm.get("description")).strip();
            return new Frontmatter(name, description);
        } catch (RuntimeException e) {
            return new Frontmatter("", "");
        }
    }

    private static String coerceFrontmatterValue(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof String s) {
            return s;
        }
        if (value instanceof Boolean || value instanceof Integer || value instanceof Long) {
            return value.toString();
        }
        if (value instanceof Number n) {
            double d = n.doubleValue();
            if (d == Math.rint(d) && !Double.isInfinite(d)) {
                return Long.toString((long) d);
            }
            return Double.toString(d);
        }
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            return "";
        }
    }

    static boolean isSafeFilePath(String path) {
        if (path == null
                || path.isEmpty()
                || path.indexOf('\0') >= 0
                || path.indexOf('\\') >= 0
                || hasWindowsDrivePrefix(path)) {
            return false;
        }
        for (String part : path.split("/", -1)) {
            if (part.isEmpty() || ".".equals(part) || "..".equals(part)) {
                return false;
            }
        }
        return true;
    }

    static boolean isReservedContentPath(String path) {
        if (path == null) {
            return false;
        }
        String cleaned = posixClean(path.replace('\\', '/'));
        return CONTENT_FILENAME.equalsIgnoreCase(cleaned);
    }

    static boolean isLikelyBinaryFilePath(String path) {
        if (path == null) {
            return false;
        }
        int slash = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
        String base = slash >= 0 ? path.substring(slash + 1) : path;
        int dot = base.lastIndexOf('.');
        if (dot < 0) {
            return false;
        }
        return BINARY_EXTENSIONS.contains(base.substring(dot).toLowerCase(Locale.ROOT));
    }

    static boolean isIgnoredArchiveEntry(String relPath) {
        for (String seg : relPath.split("/")) {
            if (seg.isEmpty() || "__MACOSX".equals(seg) || seg.startsWith(".")) {
                return true;
            }
        }
        String base = baseName(relPath).toLowerCase(Locale.ROOT);
        return "license".equals(base) || "license.md".equals(base) || "license.txt".equals(base);
    }

    static ImportedSkill parseArchive(byte[] data, String filename) {
        if (data == null || data.length == 0) {
            throw new ArchiveParseException("uploaded file is not a valid .skill/.zip archive");
        }
        if (data.length > MAX_ARCHIVE_UPLOAD_BYTES) {
            throw new ImportCapExceededException(
                    "archive exceeds " + MAX_ARCHIVE_UPLOAD_BYTES + " byte limit");
        }
        // Standard ZIP archives begin with PK\003\004 (non-empty) or PK\005\006 (empty central directory).
        if (data.length < 4
                || data[0] != 'P'
                || data[1] != 'K'
                || !((data[2] == 3 && data[3] == 4) || (data[2] == 5 && data[3] == 6))) {
            throw new ArchiveParseException("uploaded file is not a valid .skill/.zip archive");
        }

        record RawZipItem(String rawName, String cleanName, byte[] content, boolean oversize) {}
        List<RawZipItem> entries = new ArrayList<>();

        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(data), StandardCharsets.UTF_8)) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                String rawName = entry.getName();
                if (entry.isDirectory() || rawName.endsWith("/") || rawName.endsWith("\\")) {
                    continue;
                }
                String clean = cleanArchiveEntryName(rawName);
                ByteArrayOutputStream buf = new ByteArrayOutputStream();
                byte[] chunk = new byte[4096];
                boolean oversize = false;
                int n;
                while ((n = zis.read(chunk)) >= 0) {
                    if (!oversize) {
                        if (buf.size() + n > MAX_FILE_BYTES) {
                            oversize = true;
                            buf.reset();
                        } else {
                            buf.write(chunk, 0, n);
                        }
                    }
                }
                entries.add(new RawZipItem(rawName, clean, oversize ? null : buf.toByteArray(), oversize));
            }
        } catch (IOException | IllegalArgumentException e) {
            throw new ArchiveParseException("uploaded file is not a valid .skill/.zip archive");
        }

        RawZipItem skillMdItem = null;
        String rootPrefix = "";
        Map<String, String> skillMdEntries = new LinkedHashMap<>();

        for (RawZipItem item : entries) {
            if (!CONTENT_FILENAME.equalsIgnoreCase(baseName(item.cleanName()))) {
                continue;
            }
            if (!isSafeFilePath(item.cleanName())) {
                continue;
            }
            String previous = skillMdEntries.putIfAbsent(item.cleanName(), item.rawName());
            if (previous != null) {
                throw new ArchiveParseException("archive entries \"" + previous + "\" and \"" + item.rawName()
                        + "\" resolve to the same path \"" + item.cleanName() + "\"");
            }
            String prefix = archiveEntryPrefix(item.cleanName());
            if (skillMdItem == null || prefix.length() < rootPrefix.length()) {
                skillMdItem = item;
                rootPrefix = prefix;
            }
        }

        if (skillMdItem == null) {
            throw new ArchiveParseException("archive does not contain a SKILL.md");
        }
        if (skillMdItem.oversize()) {
            throw new ArchiveParseException(
                    "read SKILL.md: file \"" + skillMdItem.rawName() + "\" exceeds " + MAX_FILE_BYTES + " bytes");
        }

        String primaryContent = new String(skillMdItem.content(), StandardCharsets.UTF_8);
        Frontmatter fm = parseFrontmatter(primaryContent);
        String name = fm.name().isEmpty() ? skillNameFromArchive(rootPrefix, filename) : fm.name();
        if (name.isEmpty()) {
            throw new ArchiveParseException(
                    "could not determine the skill name: SKILL.md has no name field and the archive is unnamed");
        }

        BundleBuilder builder = new BundleBuilder(name, fm.description(), null).content(primaryContent);
        Map<String, String> seenFiles = new LinkedHashMap<>();

        for (RawZipItem item : entries) {
            String clean = item.cleanName();
            if (!rootPrefix.isEmpty() && !clean.startsWith(rootPrefix)) {
                continue;
            }
            String rel = clean.substring(rootPrefix.length());
            if (rel.isEmpty()) {
                continue;
            }
            if (CONTENT_FILENAME.equalsIgnoreCase(baseName(rel))) {
                continue;
            }
            if (isIgnoredArchiveEntry(rel) || !isSafeFilePath(rel)) {
                continue;
            }
            String previous = seenFiles.putIfAbsent(rel, item.rawName());
            if (previous != null) {
                throw new ArchiveParseException("archive entries \"" + previous + "\" and \"" + item.rawName()
                        + "\" resolve to the same path \"" + rel + "\"");
            }
            if (item.oversize()) {
                // Match Go's parseSkillArchive: skip oversize individual supporting assets.
                continue;
            }
            builder.addFile(rel, new String(item.content(), StandardCharsets.UTF_8));
        }

        return builder.build();
    }

    static String cleanArchiveEntryName(String raw) {
        return posixClean(raw.replace('\\', '/'));
    }

    private static String posixClean(String input) {
        if (input == null || input.isEmpty()) {
            return ".";
        }
        boolean absolute = input.startsWith("/");
        ArrayDeque<String> stack = new ArrayDeque<>();
        for (String part : input.split("/")) {
            if (part.isEmpty() || ".".equals(part)) {
                continue;
            }
            if ("..".equals(part)) {
                if (!stack.isEmpty() && !"..".equals(stack.peekLast())) {
                    stack.pollLast();
                } else if (!absolute) {
                    stack.addLast("..");
                }
            } else {
                stack.addLast(part);
            }
        }
        String joined = String.join("/", stack);
        if (absolute) {
            return "/" + joined;
        }
        return joined.isEmpty() ? "." : joined;
    }

    private static String archiveEntryPrefix(String cleanName) {
        int slash = cleanName.lastIndexOf('/');
        return slash <= 0 ? "" : cleanName.substring(0, slash + 1);
    }

    private static String baseName(String path) {
        int slash = path.lastIndexOf('/');
        return slash < 0 ? path : path.substring(slash + 1);
    }

    private static String skillNameFromArchive(String rootPrefix, String filename) {
        if (rootPrefix != null && !rootPrefix.isEmpty()) {
            String trimmed = rootPrefix.endsWith("/")
                    ? rootPrefix.substring(0, rootPrefix.length() - 1)
                    : rootPrefix;
            String base = baseName(trimmed);
            if (!base.isEmpty() && !".".equals(base) && !"..".equals(base)) {
                return base;
            }
        }
        if (filename == null || filename.isBlank()) {
            return "";
        }
        String base = baseName(filename.replace('\\', '/'));
        int dot = base.lastIndexOf('.');
        if (dot > 0) {
            base = base.substring(0, dot);
        }
        return base.strip();
    }

    private static boolean hasWindowsDrivePrefix(String path) {
        if (path.length() < 2 || path.charAt(1) != ':') {
            return false;
        }
        char c = path.charAt(0);
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }
}
