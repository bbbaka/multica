package ai.multica.server.workspaces;

import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/**
 * Community theme store registry client, validator, and byte-bounded in-memory asset cache backing
 * {@code GET /api/theme-store/themes}, {@code .../package}, and {@code .../screenshots/{mode}}.
 */
@Service
class ThemeStoreService implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ThemeStoreService.class);

    static final String DEFAULT_INDEX_URL =
            "https://raw.githubusercontent.com/multica-ai/multica-themes/index/index.json";
    static final long MAX_PACKAGE_BYTES = 1L << 20; // 1 MiB
    static final long MAX_INDEX_BYTES = 2L << 20; // 2 MiB
    static final long MAX_SCREENSHOT_BYTES = 2L << 20; // 2 MiB
    static final int MAX_THEMES = 500;
    static final Duration DEFAULT_INDEX_TTL = Duration.ofMinutes(10);
    static final Duration RETRY_AFTER_FAILURE = Duration.ofMinutes(1);
    static final long DEFAULT_CACHE_BYTES = 48L << 20; // 48 MiB
    static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(20);
    static final List<String> MODES = List.of("light", "dark");

    private static final Pattern THEME_ID_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9-]{0,39}$");
    private static final Pattern REPO_NAME_PATTERN =
            Pattern.compile("^[A-Za-z0-9-]{1,39}/[A-Za-z0-9._-]{1,100}$");
    private static final Pattern VERSION_TEXT_PATTERN = Pattern.compile("^[0-9A-Za-z.+-]{1,20}$");
    private static final Pattern SHA256_HEX_PATTERN = Pattern.compile("^[0-9a-f]{64}$");
    private static final Pattern RELATIVE_SCREENSHOT_PATTERN =
            Pattern.compile("^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*\\.(png|jpg|jpeg|webp)$");

    private static final SqlcQueries DOWNLOAD_SQL = SqlcQueries.load("theme_store_download.sql");
    private static final String LIST_DOWNLOADS = DOWNLOAD_SQL.statement("ListThemeStoreDownloads");
    private static final String ADD_DOWNLOAD = DOWNLOAD_SQL.statement("AddThemeStoreDownload", "theme_id");

    record ThemePackageSpec(String url, String sha256, long size) {}

    record RegistryTheme(
            String id,
            String name,
            String author,
            String repo,
            String description,
            List<String> modes,
            String version,
            String tag,
            ThemePackageSpec pkg,
            Map<String, String> screenshots,
            String updatedAt) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    record ThemeStoreItemView(
            String id,
            String name,
            String author,
            String repo,
            String description,
            @JsonInclude(JsonInclude.Include.ALWAYS) List<String> modes,
            String version,
            @JsonInclude(JsonInclude.Include.ALWAYS) long size,
            @JsonInclude(JsonInclude.Include.ALWAYS) List<String> screenshots,
            @JsonInclude(JsonInclude.Include.ALWAYS) Map<String, String> screenshotRevisions,
            String updatedAt,
            @JsonInclude(JsonInclude.Include.ALWAYS) long downloads) {}

    private static final class UpstreamException extends RuntimeException {
        UpstreamException(String message) {
            super(message, null, false, false);
        }
    }

    private static final class NotFoundException extends RuntimeException {
        NotFoundException() {
            super("theme not found", null, false, false);
        }
    }

    private static final class Flight<T> {
        final CompletableFuture<T> future = new CompletableFuture<>();
    }

    static final class ByteBoundedLru {
        private final long maxBytes;
        private long currentBytes;
        private final LinkedHashMap<String, byte[]> entries = new LinkedHashMap<>(64, 0.75f, true);

        ByteBoundedLru(long maxBytes) {
            this.maxBytes = maxBytes;
        }

        synchronized byte[] get(String key) {
            return entries.get(key);
        }

        synchronized void put(String key, byte[] data) {
            if (data == null || data.length > maxBytes) {
                return;
            }
            byte[] existing = entries.remove(key);
            if (existing != null) {
                currentBytes -= existing.length;
            }
            entries.put(key, data);
            currentBytes += data.length;
            Iterator<Map.Entry<String, byte[]>> it = entries.entrySet().iterator();
            while (currentBytes > maxBytes && it.hasNext()) {
                Map.Entry<String, byte[]> eldest = it.next();
                currentBytes -= eldest.getValue().length;
                it.remove();
            }
        }

        synchronized long currentBytes() {
            return currentBytes;
        }
    }

    private final URI indexUri;
    private final HttpClient httpClient;
    private final boolean ownsHttpClient;
    private final Duration indexTtl;
    private final Clock clock;
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final ByteBoundedLru assetCache;
    private final ConcurrentHashMap<String, Flight<?>> inflight = new ConcurrentHashMap<>();

    private final Object indexLock = new Object();
    private List<RegistryTheme> cachedThemes;
    private Instant fetchedAt = Instant.EPOCH;
    private Instant failedAt = Instant.EPOCH;

    @Autowired
    ThemeStoreService(Environment env, ObjectProvider<JdbcClient> jdbc, ObjectMapper json) {
        this(
                env.getProperty("MULTICA_THEME_REGISTRY_URL", "").strip(),
                null,
                DEFAULT_INDEX_TTL,
                DEFAULT_CACHE_BYTES,
                Clock.systemUTC(),
                jdbc.getIfAvailable(),
                json);
    }

    ThemeStoreService(
            String configuredIndexUrl,
            HttpClient customClient,
            Duration indexTtl,
            long cacheBytes,
            Clock clock,
            JdbcClient jdbc,
            ObjectMapper json) {
        this.json = json != null ? json : new ObjectMapper();
        this.jdbc = jdbc;
        this.indexTtl = (indexTtl == null || indexTtl.isZero() || indexTtl.isNegative()) ? DEFAULT_INDEX_TTL : indexTtl;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        this.assetCache = new ByteBoundedLru(cacheBytes <= 0L ? DEFAULT_CACHE_BYTES : cacheBytes);

        URI parsed = parseIndexUriOrNull(configuredIndexUrl);
        this.indexUri = parsed;
        if (parsed == null) {
            this.httpClient = null;
            this.ownsHttpClient = false;
        } else if (customClient != null) {
            this.httpClient = customClient;
            this.ownsHttpClient = false;
        } else {
            this.httpClient = HttpClient.newBuilder()
                    .connectTimeout(REQUEST_TIMEOUT)
                    .followRedirects(HttpClient.Redirect.NORMAL)
                    .build();
            this.ownsHttpClient = true;
        }
    }

    @Override
    @PreDestroy
    public void close() {
        if (ownsHttpClient && httpClient != null) {
            httpClient.close();
        }
    }

    boolean enabled() {
        return indexUri != null && httpClient != null;
    }

    // =========================================================================
    // Route 25: GET /api/theme-store/themes
    // =========================================================================

    Map<String, Object> listThemes() {
        requireEnabled();
        List<RegistryTheme> themes;
        try {
            themes = loadThemes();
        } catch (UpstreamException e) {
            throw HttpFailure.error(502, "the theme registry could not be reached");
        }
        Map<String, Long> downloads = loadDownloadCountsBestEffort();
        List<ThemeStoreItemView> out = new ArrayList<>(themes.size());
        for (RegistryTheme t : themes) {
            List<String> shots = new ArrayList<>(2);
            Map<String, String> revisions = new LinkedHashMap<>();
            for (String mode : MODES) {
                String file = t.screenshots().get(mode);
                if (file != null) {
                    shots.add(mode);
                    byte[] digest = sha256(file.getBytes(StandardCharsets.UTF_8));
                    revisions.put(mode, HexFormat.of().formatHex(digest, 0, 6));
                }
            }
            out.add(new ThemeStoreItemView(
                    t.id(),
                    t.name(),
                    t.author(),
                    t.repo(),
                    t.description().isEmpty() ? null : t.description(),
                    t.modes(),
                    t.version(),
                    t.pkg().size(),
                    shots,
                    revisions,
                    t.updatedAt().isEmpty() ? null : t.updatedAt(),
                    downloads.getOrDefault(t.id(), 0L)));
        }
        return Map.of("themes", out);
    }

    // =========================================================================
    // Route 26: GET /api/theme-store/themes/{themeId}/package
    // =========================================================================

    ResponseEntity<byte[]> getThemePackage(String themeId) {
        requireEnabled();
        RegistryTheme theme;
        byte[] zipData;
        try {
            theme = findTheme(themeId);
            String cacheKey = "package\0" + theme.id() + "\0" + theme.pkg().sha256();
            zipData = loadCachedAsset(cacheKey, () -> {
                URI pkgUri = URI.create(theme.pkg().url());
                byte[] bytes = fetchBytes(pkgUri, MAX_PACKAGE_BYTES);
                String actualHash = HexFormat.of().formatHex(sha256(bytes));
                if (bytes.length != theme.pkg().size() || !actualHash.equals(theme.pkg().sha256())) {
                    throw new UpstreamException("package size or SHA-256 mismatch");
                }
                return bytes;
            });
        } catch (NotFoundException e) {
            throw HttpFailure.error(404, "theme not found");
        } catch (UpstreamException e) {
            throw HttpFailure.error(502, "the theme registry could not be reached");
        }

        recordDownloadBestEffort(theme.id());

        HttpHeaders headers = new HttpHeaders();
        headers.set(HttpHeaders.CONTENT_TYPE, "application/zip");
        headers.setContentLength(zipData.length);
        headers.set("X-Theme-Version", theme.version());
        headers.set(HttpHeaders.CACHE_CONTROL, "private, no-cache");
        headers.set("X-Content-Type-Options", "nosniff");
        return ResponseEntity.ok().headers(headers).body(zipData);
    }

    // =========================================================================
    // Route 27: GET /api/theme-store/themes/{themeId}/screenshots/{mode}
    // =========================================================================

    ResponseEntity<byte[]> getThemeScreenshot(String themeId, String mode) {
        requireEnabled();
        byte[] imageData;
        String contentType;
        try {
            RegistryTheme theme = findTheme(themeId);
            String file = theme.screenshots().get(mode);
            if (file == null) {
                throw new NotFoundException();
            }
            URI resolvedUri = indexUri.resolve(file);
            String cacheKey = "screenshot\0" + theme.id() + "\0" + theme.version() + "\0" + resolvedUri;
            imageData = loadCachedAsset(cacheKey, () -> fetchBytes(resolvedUri, MAX_SCREENSHOT_BYTES));
            contentType = imageContentType(file);
        } catch (NotFoundException e) {
            throw HttpFailure.error(404, "theme not found");
        } catch (UpstreamException e) {
            throw HttpFailure.error(502, "the theme registry could not be reached");
        }

        HttpHeaders headers = new HttpHeaders();
        headers.set(HttpHeaders.CONTENT_TYPE, contentType);
        headers.setContentLength(imageData.length);
        headers.set(HttpHeaders.CACHE_CONTROL, "private, max-age=600");
        headers.set("X-Content-Type-Options", "nosniff");
        return ResponseEntity.ok().headers(headers).body(imageData);
    }

    // =========================================================================
    // Registry Index & Asset Caching + Validation
    // =========================================================================

    private void requireEnabled() {
        if (!enabled()) {
            throw HttpFailure.error(404, "the theme store is turned off on this server");
        }
    }

    private RegistryTheme findTheme(String themeId) {
        if (themeId == null || themeId.isEmpty()) {
            throw new NotFoundException();
        }
        for (RegistryTheme t : loadThemes()) {
            if (themeId.equals(t.id())) {
                return t;
            }
        }
        throw new NotFoundException();
    }

    private List<RegistryTheme> loadThemes() {
        List<RegistryTheme> snapshot;
        Instant snapFetched;
        Instant snapFailed;
        synchronized (indexLock) {
            snapshot = cachedThemes;
            snapFetched = fetchedAt;
            snapFailed = failedAt;
        }
        Instant now = clock.instant();
        if (snapshot != null && Duration.between(snapFetched, now).compareTo(indexTtl) < 0) {
            return snapshot;
        }
        if (snapshot != null && Duration.between(snapFailed, now).compareTo(RETRY_AFTER_FAILURE) < 0) {
            return snapshot;
        }
        try {
            return singleflight("index", () -> {
                List<RegistryTheme> fresh;
                try {
                    fresh = fetchAndParseIndex();
                } catch (RuntimeException err) {
                    synchronized (indexLock) {
                        failedAt = clock.instant();
                    }
                    throw err;
                }
                synchronized (indexLock) {
                    cachedThemes = fresh;
                    fetchedAt = clock.instant();
                }
                return fresh;
            });
        } catch (UpstreamException e) {
            if (snapshot != null) {
                return snapshot;
            }
            throw e;
        }
    }

    private List<RegistryTheme> fetchAndParseIndex() {
        byte[] body = fetchBytes(indexUri, MAX_INDEX_BYTES);
        JsonNode root;
        try {
            root = json.readTree(body);
        } catch (IOException e) {
            throw new UpstreamException("invalid index.json");
        }
        if (root == null || !root.isObject()) {
            throw new UpstreamException("invalid index.json");
        }
        JsonNode themesNode = root.get("themes");
        if (themesNode == null || themesNode.isNull()) {
            return List.of();
        }
        if (!themesNode.isArray()) {
            throw new UpstreamException("invalid themes array");
        }
        List<RegistryTheme> valid = new ArrayList<>();
        Set<String> seenIds = new LinkedHashSet<>();
        for (JsonNode entry : themesNode) {
            if (valid.size() == MAX_THEMES) {
                break;
            }
            RegistryTheme parsed = validateThemeNode(entry);
            if (parsed != null && seenIds.add(parsed.id())) {
                valid.add(parsed);
            }
        }
        return List.copyOf(valid);
    }

    static RegistryTheme validateThemeNode(JsonNode node) {
        if (node == null || !node.isObject()) {
            return null;
        }
        String id = textOrEmpty(node, "id");
        String name = textOrEmpty(node, "name").strip();
        String author = textOrEmpty(node, "author").strip();
        String repo = textOrEmpty(node, "repo");
        String description = textOrEmpty(node, "description").strip();
        String version = textOrEmpty(node, "version");
        String tag = textOrEmpty(node, "tag");
        String updatedAt = textOrEmpty(node, "updated_at");

        if (!THEME_ID_PATTERN.matcher(id).matches()
                || !REPO_NAME_PATTERN.matcher(repo).matches()
                || name.isEmpty()
                || name.length() > 60 // Java String.length() is UTF-16 code units!
                || author.isEmpty()
                || author.length() > 60
                || description.length() > 300
                || !VERSION_TEXT_PATTERN.matcher(version).matches()
                || !VERSION_TEXT_PATTERN.matcher(tag).matches()) {
            return null;
        }

        JsonNode pkgNode = node.get("package");
        if (pkgNode == null || !pkgNode.isObject()) {
            return null;
        }
        String pkgUrl = textOrEmpty(pkgNode, "url");
        String pkgSha = textOrEmpty(pkgNode, "sha256");
        JsonNode sizeNode = pkgNode.get("size");
        long pkgSize = (sizeNode != null && sizeNode.isIntegralNumber()) ? sizeNode.asLong(-1L) : -1L;

        if (!SHA256_HEX_PATTERN.matcher(pkgSha).matches() || pkgSize <= 0L || pkgSize > MAX_PACKAGE_BYTES) {
            return null;
        }
        try {
            URI u = new URI(pkgUrl);
            if (!"https".equals(u.getScheme()) || u.getHost() == null || u.getHost().isEmpty()) {
                return null;
            }
        } catch (Exception e) {
            return null;
        }

        JsonNode modesNode = node.get("modes");
        if (modesNode == null || !modesNode.isArray()) {
            return null;
        }
        Set<String> rawModes = new LinkedHashSet<>();
        for (JsonNode m : modesNode) {
            if (m != null && m.isTextual()) {
                rawModes.add(m.asText());
            }
        }
        List<String> cleanModes = new ArrayList<>(2);
        for (String allowedMode : MODES) {
            if (rawModes.contains(allowedMode)) {
                cleanModes.add(allowedMode);
            }
        }
        if (cleanModes.isEmpty()) {
            return null;
        }

        Map<String, String> cleanShots = new LinkedHashMap<>();
        JsonNode shotsNode = node.get("screenshots");
        if (shotsNode != null && shotsNode.isObject()) {
            for (String mode : MODES) {
                String file = textOrEmpty(shotsNode, mode);
                if (isValidRelativeScreenshotFile(file)) {
                    cleanShots.put(mode, file);
                }
            }
        }

        return new RegistryTheme(
                id,
                name,
                author,
                repo,
                description,
                List.copyOf(cleanModes),
                version,
                tag,
                new ThemePackageSpec(pkgUrl, pkgSha, pkgSize),
                Map.copyOf(cleanShots),
                updatedAt);
    }

    private static boolean isValidRelativeScreenshotFile(String file) {
        if (file == null || file.isEmpty() || !RELATIVE_SCREENSHOT_PATTERN.matcher(file).matches()) {
            return false;
        }
        if (file.startsWith("..")) {
            return false;
        }
        for (String seg : file.split("/", -1)) {
            if (seg.isEmpty() || ".".equals(seg) || "..".equals(seg)) {
                return false;
            }
        }
        return true;
    }

    private byte[] loadCachedAsset(String key, Callable<byte[]> loader) {
        byte[] cached = assetCache.get(key);
        if (cached != null) {
            return cached;
        }
        return singleflight(key, () -> {
            byte[] doubleCheck = assetCache.get(key);
            if (doubleCheck != null) {
                return doubleCheck;
            }
            byte[] loaded = loader.call();
            assetCache.put(key, loaded);
            return loaded;
        });
    }

    @SuppressWarnings("unchecked")
    private <T> T singleflight(String key, Callable<T> fn) {
        AtomicBoolean leader = new AtomicBoolean(false);
        Flight<T> flight = (Flight<T>) inflight.computeIfAbsent(key, k -> {
            leader.set(true);
            return new Flight<T>();
        });
        if (leader.get()) {
            try {
                T value = fn.call();
                flight.future.complete(value);
            } catch (Throwable t) {
                flight.future.completeExceptionally(t);
            } finally {
                inflight.remove(key, flight);
            }
        }
        try {
            return flight.future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new UpstreamException("interrupted");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new UpstreamException(cause == null ? "upstream error" : cause.getMessage());
        }
    }

    private byte[] fetchBytes(URI uri, long maxBytes) {
        HttpRequest req = HttpRequest.newBuilder(uri)
                .GET()
                .timeout(REQUEST_TIMEOUT)
                .header("User-Agent", "multica-theme-store")
                .build();
        HttpResponse<InputStream> resp;
        try {
            resp = httpClient.send(req, HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new UpstreamException("interrupted");
        } catch (IOException e) {
            throw new UpstreamException(e.getMessage());
        }
        try (InputStream in = resp.body()) {
            if (resp.statusCode() != 200) {
                throw new UpstreamException("status " + resp.statusCode());
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[8192];
            long total = 0L;
            int n;
            while ((n = in.read(buf)) != -1) {
                total += n;
                if (total > maxBytes) {
                    throw new UpstreamException("body exceeds limit");
                }
                out.write(buf, 0, n);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new UpstreamException(e.getMessage());
        }
    }

    private Map<String, Long> loadDownloadCountsBestEffort() {
        if (jdbc == null) {
            return Map.of();
        }
        try {
            Map<String, Long> counts = new HashMap<>();
            jdbc.sql(LIST_DOWNLOADS)
                    .query((rs, row) -> {
                        counts.put(rs.getString("theme_id"), rs.getLong("downloads"));
                        return true;
                    })
                    .list();
            return counts;
        } catch (Exception e) {
            LOG.warn("Theme store failed to read download counts");
            return Map.of();
        }
    }

    private void recordDownloadBestEffort(String themeId) {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.sql(ADD_DOWNLOAD).param("theme_id", themeId).update();
        } catch (Exception e) {
            LOG.warn("Theme store failed to increment download count for {}", themeId);
        }
    }

    private static URI parseIndexUriOrNull(String configured) {
        String raw = (configured == null || configured.isEmpty()) ? DEFAULT_INDEX_URL : configured;
        try {
            URI u = new URI(raw);
            String scheme = u.getScheme();
            if (scheme == null) {
                return null;
            }
            String lower = scheme.toLowerCase(Locale.ROOT);
            if ((!"https".equals(lower) && !"http".equals(lower)) || u.getHost() == null || u.getHost().isEmpty()) {
                return null;
            }
            return u;
        } catch (Exception e) {
            return null;
        }
    }

    private static String imageContentType(String file) {
        String lower = file.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".png")) {
            return "image/png";
        }
        if (lower.endsWith(".webp")) {
            return "image/webp";
        }
        return "image/jpeg";
    }

    private static String textOrEmpty(JsonNode obj, String field) {
        JsonNode child = obj.get(field);
        return (child != null && child.isTextual()) ? child.asText() : "";
    }

    private static byte[] sha256(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
