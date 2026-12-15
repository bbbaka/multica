package ai.multica.server.workspaces;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;

class WorkspaceValidatorsAndStoreUnitTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void reservedSlugsAndIssuePrefixDerivationFollowGoRules() {
        assertThat(ReservedSlugs.all()).isNotEmpty();
        assertThat(ReservedSlugs.isReserved("api")).isTrue();
        assertThat(ReservedSlugs.isReserved("login")).isTrue();
        assertThat(ReservedSlugs.isReserved("acme-team")).isFalse();

        assertThat(ReservedSlugs.isValidSlugFormat("a")).isTrue();
        assertThat(ReservedSlugs.isValidSlugFormat("front-end-2")).isTrue();
        assertThat(ReservedSlugs.isValidSlugFormat("-leading")).isFalse();
        assertThat(ReservedSlugs.isValidSlugFormat("trailing-")).isFalse();
        assertThat(ReservedSlugs.isValidSlugFormat("double--dash")).isFalse();
        assertThat(ReservedSlugs.isValidSlugFormat("Upper")).isFalse();

        assertThat(ReservedSlugs.defaultIssuePrefixFromSlug("acme")).isEqualTo("ACME");
        assertThat(ReservedSlugs.defaultIssuePrefixFromSlug("front-end")).isEqualTo("FRON");
        assertThat(ReservedSlugs.defaultIssuePrefixFromSlug("a-b")).isEqualTo("AB");

        assertThat(ReservedSlugs.normalizeIssuePrefixOrThrow("  mul1 ")).isEqualTo("MUL1");
        assertThat(ReservedSlugs.normalizeIssuePrefixOrThrow("   ")).isEmpty();
        assertThatThrownBy(() -> ReservedSlugs.normalizeIssuePrefixOrThrow("TOO_LONG_PREFIX"))
                .isInstanceOf(HttpFailure.class)
                .satisfies(err -> assertThat(((HttpFailure) err).response().getStatusCode().value()).isEqualTo(400));
    }

    @Test
    void workspaceRepoValidatorNormalizesUrlsSparsePathsAndReconcilesPrSettings() throws Exception {
        assertThat(WorkspaceRepoValidator.isValidGitRepoUrl("https://github.com/multica-ai/multica.git")).isTrue();
        assertThat(WorkspaceRepoValidator.isValidGitRepoUrl("git@github.com:multica-ai/multica.git")).isTrue();
        assertThat(WorkspaceRepoValidator.isValidGitRepoUrl("ssh://git@github.com/multica-ai/multica.git")).isTrue();
        assertThat(WorkspaceRepoValidator.isValidGitRepoUrl("-oProxyCommand=evil")).isFalse();
        assertThat(WorkspaceRepoValidator.isValidGitRepoUrl("file:///etc/passwd")).isFalse();
        assertThat(WorkspaceRepoValidator.isValidGitRepoUrl("https://github.com/org/repo?token=1")).isFalse();

        ArrayNode repos = (ArrayNode) json.readTree("""
                [
                  {"url": " https://github.com/org/repo ", "description": " Main ", "sparse_paths": [" packages\\\\core/ ", "packages/core", "apps/web"]},
                  {"url": "https://github.com/org/repo", "description": "Duplicate ignored"}
                ]
                """);
        ArrayNode normalized = WorkspaceRepoValidator.validateAndNormalizeRepos(repos, json);
        assertThat(normalized).hasSize(1);
        assertThat(normalized.get(0).get("url").asText()).isEqualTo("https://github.com/org/repo");
        assertThat(normalized.get(0).get("description").asText()).isEqualTo("Main");
        assertThat(normalized.get(0).get("sparse_paths")).hasSize(2);
        assertThat(normalized.get(0).get("sparse_paths").get(0).asText()).isEqualTo("packages/core");
        assertThat(normalized.get(0).get("sparse_paths").get(1).asText()).isEqualTo("apps/web");

        for (String badPath : List.of("/abs", "a/../b", ".git", "a/.git/hooks", "C:\\temp", "a//b", "line\nbreak")) {
            ArrayNode bad = (ArrayNode) json.readTree(
                    "[{\"url\":\"https://github.com/org/repo\",\"sparse_paths\":[" + json.writeValueAsString(badPath) + "]}]");
            assertThatThrownBy(() -> WorkspaceRepoValidator.validateAndNormalizeRepos(bad, json))
                    .isInstanceOf(HttpFailure.class);
        }

        // PR settings reconciliation: legacy switch updates both new switches when flipped.
        ObjectNode stored = (ObjectNode) json.readTree("{\"github_auto_complete_on_pr_merge_enabled\":false}");
        ObjectNode incomingLegacy = (ObjectNode) json.readTree("{\"github_auto_complete_on_pr_merge_enabled\":true}");
        WorkspaceRepoValidator.validateAndReconcileSettings(stored, incomingLegacy);
        assertThat(incomingLegacy.get("github_auto_in_review_on_pr_open_enabled").asBoolean()).isTrue();
        assertThat(incomingLegacy.get("github_auto_done_on_pr_merge_enabled").asBoolean()).isTrue();

        // New switches sync legacy key to done switch.
        ObjectNode incomingNew = (ObjectNode) json.readTree("{\"github_auto_in_review_on_pr_open_enabled\":true,\"github_auto_done_on_pr_merge_enabled\":false}");
        WorkspaceRepoValidator.validateAndReconcileSettings(stored, incomingNew);
        assertThat(incomingNew.get("github_auto_complete_on_pr_merge_enabled").asBoolean()).isFalse();

        ObjectNode badMode = (ObjectNode) json.readTree("{\"agent_git_identity_mode\":\"invalid\"}");
        assertThatThrownBy(() -> WorkspaceRepoValidator.validateAndReconcileSettings(null, badMode))
                .isInstanceOf(HttpFailure.class);
    }

    @Test
    void invitationRateLimiterEnforcesThreeIndependentSlidingWindows() {
        AtomicLong nowMs = new AtomicLong(1_000_000L);
        var gates = new java.util.ArrayList<String>();
        InvitationRateLimiter limiter = new InvitationRateLimiter(null, false, 2, 3, 2, nowMs::get, gates::add);

        UUID actor1 = UUID.randomUUID();
        UUID actor2 = UUID.randomUUID();
        UUID ws = UUID.randomUUID();

        assertThat(limiter.checkAdmission(actor1, ws, "a@example.test").allowed()).isTrue();
        limiter.consumeAll(actor1, ws, "a@example.test");
        limiter.consumeAll(actor1, ws, "b@example.test");

        // Actor 1 hit limit 2/10m.
        InvitationRateLimiter.Decision blockedActor = limiter.checkAdmission(actor1, ws, "c@example.test");
        assertThat(blockedActor.allowed()).isFalse();
        assertThat(blockedActor.retryAfterSeconds()).isEqualTo(600);

        // Actor 2 can still invite once, then workspace hits 3/24h.
        assertThat(limiter.checkAdmission(actor2, ws, "a@example.test").allowed()).isTrue();
        limiter.consumeAll(actor2, ws, "a@example.test");

        InvitationRateLimiter.Decision blockedWs = limiter.checkAdmission(actor2, ws, "d@example.test");
        assertThat(blockedWs.allowed()).isFalse();
        assertThat(gates).containsExactly("actor", "workspace");
        gates.clear();
        assertThat(limiter.checkAdmission(actor1, ws, "a@example.test").allowed()).isFalse();
        assertThat(gates).containsExactly("actor", "workspace", "recipient");

        // Advance past 10m -> actor1 unblocked on a different workspace, but recipient a@example.test has 2 in 24h!
        nowMs.addAndGet(Duration.ofMinutes(11).toMillis());
        UUID ws2 = UUID.randomUUID();
        assertThat(limiter.checkAdmission(actor1, ws2, "a@example.test").allowed()).isFalse();
        assertThat(limiter.checkAdmission(actor1, ws2, "fresh@example.test").allowed()).isTrue();
    }

    @Test
    void themeStoreValidatesEntriesVerifiesSha256CachesAssetsAndServesStaleOnFailure() throws Exception {
        byte[] zipBytes = "PK\u0003\u0004fake-theme-zip-payload".getBytes(StandardCharsets.UTF_8);
        String zipSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(zipBytes));
        byte[] badZipBytes = "corrupted-bytes".getBytes(StandardCharsets.UTF_8);
        byte[] pngBytes = new byte[]{(byte) 0x89, 'P', 'N', 'G', 1, 2, 3};

        // Start local HTTP server for index & screenshots, plus HTTPS server (or use HTTPS for all).
        // Using JDK HttpServer for index/screenshots and testing validThemeNode + HTTPS package download!
        AtomicInteger indexHits = new AtomicInteger();
        AtomicInteger failIndex = new AtomicInteger(0);

        HttpServer http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = http.getAddress().getPort();

        // Also test disabled store ("off" -> 404).
        try (ThemeStoreService disabled = new ThemeStoreService("not-a-valid-url", null, null, 0, null, null, json)) {
            assertThat(disabled.enabled()).isFalse();
            assertThatThrownBy(disabled::listThemes)
                    .isInstanceOf(HttpFailure.class)
                    .satisfies(e -> assertThat(((HttpFailure) e).response().getStatusCode().value()).isEqualTo(404));
        }

        // Validate strict entry rules directly, including http:// package rejection and path-traversal screenshot stripping.
        String rawEntryHttpPkg = """
                {
                  "id": "bad-http",
                  "name": "Bad HTTP",
                  "author": "Author",
                  "repo": "org/repo",
                  "modes": ["dark"],
                  "version": "1.0.0",
                  "tag": "v1.0.0",
                  "package": {"url": "http://example.com/theme.zip", "sha256": "%s", "size": %d}
                }
                """.formatted(zipSha, zipBytes.length);
        assertThat(ThemeStoreService.validateThemeNode(json.readTree(rawEntryHttpPkg))).isNull();

        // Build self-signed TLS context if keytool/cert builder available, or test HTTPS server via keytool keystore.
        SSLContext serverSsl = createLoopbackSslContext();
        HttpsServer https = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        https.setHttpsConfigurator(new HttpsConfigurator(serverSsl));
        int httpsPort = https.getAddress().getPort();

        https.createContext("/pkg/catppuccin.zip", exchange -> {
            exchange.sendResponseHeaders(200, zipBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(zipBytes);
            }
        });
        https.createContext("/pkg/tampered.zip", exchange -> {
            exchange.sendResponseHeaders(200, badZipBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(badZipBytes);
            }
        });
        https.start();

        String indexPayload = """
                {
                  "themes": [
                    {
                      "id": "catppuccin",
                      "name": " Catppuccin ",
                      "author": " Catppuccin Org ",
                      "repo": "catppuccin/multica",
                      "description": "Soothing pastel theme",
                      "modes": ["dark", "light", "unknown"],
                      "version": "1.2.0",
                      "tag": "v1.2.0",
                      "package": {
                        "url": "https://127.0.0.1:%d/pkg/catppuccin.zip",
                        "sha256": "%s",
                        "size": %d
                      },
                      "screenshots": {
                        "light": "shots/cat-light.png",
                        "dark": "../escape.png"
                      }
                    },
                    {
                      "id": "tampered",
                      "name": "Tampered",
                      "author": "Evil",
                      "repo": "evil/repo",
                      "modes": ["dark"],
                      "version": "0.1.0",
                      "tag": "v0.1.0",
                      "package": {
                        "url": "https://127.0.0.1:%d/pkg/tampered.zip",
                        "sha256": "%s",
                        "size": %d
                      }
                    },
                    {
                      "id": "INVALID_UPPER",
                      "name": "Skipped",
                      "author": "Author",
                      "repo": "org/repo",
                      "modes": ["light"],
                      "version": "1.0.0",
                      "tag": "v1.0.0",
                      "package": {
                        "url": "https://127.0.0.1:%d/pkg/catppuccin.zip",
                        "sha256": "%s",
                        "size": %d
                      }
                    }
                  ]
                }
                """.formatted(
                httpsPort, zipSha, zipBytes.length,
                httpsPort, zipSha, zipBytes.length,
                httpsPort, zipSha, zipBytes.length);

        http.createContext("/registry/index.json", exchange -> {
            indexHits.incrementAndGet();
            if (failIndex.get() == 1) {
                exchange.sendResponseHeaders(500, -1);
                exchange.close();
                return;
            }
            byte[] bytes = indexPayload.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });
        http.createContext("/registry/shots/cat-light.png", exchange -> {
            exchange.sendResponseHeaders(200, pngBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(pngBytes);
            }
        });
        http.start();

        SSLParameters sslParams = new SSLParameters();
        sslParams.setEndpointIdentificationAlgorithm("");
        HttpClient trustingClient = HttpClient.newBuilder()
                .sslContext(createTrustAllSslContext())
                .sslParameters(sslParams)
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        MutableClock clock = new MutableClock(Instant.parse("2026-06-01T00:00:00Z"));
        try (ThemeStoreService store = new ThemeStoreService(
                "http://127.0.0.1:" + port + "/registry/index.json",
                trustingClient,
                Duration.ofMinutes(10),
                1024 * 1024,
                clock,
                null,
                json)) {
            Map<String, Object> listed = store.listThemes();
            @SuppressWarnings("unchecked")
            List<ThemeStoreService.ThemeStoreItemView> themes =
                    (List<ThemeStoreService.ThemeStoreItemView>) listed.get("themes");
            assertThat(themes).hasSize(2);
            ThemeStoreService.ThemeStoreItemView cat = themes.getFirst();
            assertThat(cat.id()).isEqualTo("catppuccin");
            assertThat(cat.name()).isEqualTo("Catppuccin");
            assertThat(cat.modes()).containsExactly("light", "dark");
            // ../escape.png was stripped, only light survived!
            assertThat(cat.screenshots()).containsExactly("light");
            assertThat(cat.screenshotRevisions()).containsOnlyKeys("light");
            assertThat(cat.screenshotRevisions().get("light")).hasSize(12);

            // Download verified zip package.
            ResponseEntity<byte[]> pkgResp = store.getThemePackage("catppuccin");
            assertThat(pkgResp.getStatusCode().value()).isEqualTo(200);
            assertThat(pkgResp.getHeaders().getFirst("X-Theme-Version")).isEqualTo("1.2.0");
            assertThat(pkgResp.getBody()).isEqualTo(zipBytes);

            // Tampered zip package fails SHA-256 verification with 502.
            assertThatThrownBy(() -> store.getThemePackage("tampered"))
                    .isInstanceOf(HttpFailure.class)
                    .satisfies(e -> assertThat(((HttpFailure) e).response().getStatusCode().value()).isEqualTo(502));

            // Screenshot for light succeeds; dark (stripped) returns 404.
            ResponseEntity<byte[]> shotResp = store.getThemeScreenshot("catppuccin", "light");
            assertThat(shotResp.getStatusCode().value()).isEqualTo(200);
            assertThat(shotResp.getHeaders().getFirst("Content-Type")).isEqualTo("image/png");
            assertThat(shotResp.getBody()).isEqualTo(pngBytes);

            assertThatThrownBy(() -> store.getThemeScreenshot("catppuccin", "dark"))
                    .isInstanceOf(HttpFailure.class)
                    .satisfies(e -> assertThat(((HttpFailure) e).response().getStatusCode().value()).isEqualTo(404));

            // Advance clock past TTL while upstream fails -> stale cache still served!
            failIndex.set(1);
            clock.advance(Duration.ofMinutes(15));
            assertThat(store.listThemes().get("themes")).asList().hasSize(2);
        } finally {
            http.stop(0);
            https.stop(0);
            trustingClient.close();
        }
    }

    private static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant initial) {
            this.current = initial;
        }

        void advance(Duration d) {
            this.current = this.current.plus(d);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }

    private static SSLContext createTrustAllSslContext() throws Exception {
        TrustManager[] trustAll = new TrustManager[]{
                new X509TrustManager() {
                    @Override public void checkClientTrusted(X509Certificate[] chain, String authType) {}
                    @Override public void checkServerTrusted(X509Certificate[] chain, String authType) {}
                    @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
                }
        };
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, trustAll, new SecureRandom());
        return ctx;
    }

    private static SSLContext createLoopbackSslContext() throws Exception {
        // Generate an ephemeral PKCS12 keystore in memory using JDK keytool or sun.security.x509 / KeyStore.
        // To avoid internal sun.security packages on JDK 21 module boundaries, run keytool into a scratch file
        // inside target/test-keystore, load it into memory, and delete the file immediately.
        java.nio.file.Path dir = java.nio.file.Path.of("target", "test-tls");
        java.nio.file.Files.createDirectories(dir);
        java.nio.file.Path ksFile = dir.resolve("loopback-" + UUID.randomUUID() + ".p12");
        char[] password = "changeit".toCharArray();
        try {
            String keytool = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
            Process p = new ProcessBuilder(
                    keytool,
                    "-genkeypair",
                    "-alias", "loopback",
                    "-keyalg", "RSA",
                    "-keysize", "2048",
                    "-storetype", "PKCS12",
                    "-keystore", ksFile.toString(),
                    "-storepass", new String(password),
                    "-dname", "CN=127.0.0.1",
                    "-ext", "SAN=ip:127.0.0.1",
                    "-validity", "1")
                    .redirectErrorStream(true)
                    .start();
            int exit = p.waitFor();
            assertThat(exit).isZero();

            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (var in = java.nio.file.Files.newInputStream(ksFile)) {
                ks.load(in, password);
            }
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, password);
            SSLContext ssl = SSLContext.getInstance("TLS");
            ssl.init(kmf.getKeyManagers(), null, new SecureRandom());
            return ssl;
        } finally {
            java.nio.file.Files.deleteIfExists(ksFile);
        }
    }
}
