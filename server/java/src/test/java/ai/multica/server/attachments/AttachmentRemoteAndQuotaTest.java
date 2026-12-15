package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.storage.ObjectStorage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.channels.SeekableByteChannel;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(
        properties = {
            "spring.main.allow-bean-definition-overriding=true",
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=",
            "JWT_SECRET=attachment-remote-quota-secret",
            "ACCESS_ALLOWED_EMAILS=",
            "COLLAB_INTERNAL_URL=",
            "MULTICA_PUBLIC_URL=https://api.example.test/",
            "S3_BUCKET=multica-test-bucket",
            "CLOUDFRONT_DOMAIN=cdn.example.test",
            "COOKIE_DOMAIN=.example.test"
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class AttachmentRemoteAndQuotaTest {
    private static final AtomicReference<String> POLICY_JSON = new AtomicReference<>("");
    private static final InMemoryRemoteStorage REMOTE_STORAGE = new InMemoryRemoteStorage();
    private static HttpServer cloudServer;
    private static String cloudBaseUrl;
    private static String cfPrivateKeyBase64;

    static {
        try {
            KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
            kpg.initialize(2048);
            KeyPair kp = kpg.generateKeyPair();
            String pem = "-----BEGIN PRIVATE KEY-----\n"
                    + Base64.getMimeEncoder(64, "\n".getBytes(UTF_8))
                            .encodeToString(kp.getPrivate().getEncoded())
                    + "\n-----END PRIVATE KEY-----\n";
            cfPrivateKeyBase64 = Base64.getEncoder().encodeToString(pem.getBytes(UTF_8));

            cloudServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            cloudServer.createContext("/api/v1/internal/entitlement-policies/", exchange -> {
                byte[] body = POLICY_JSON.get().getBytes(UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            cloudServer.start();
            cloudBaseUrl = "http://127.0.0.1:" + cloudServer.getAddress().getPort();
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @AfterAll
    static void stopCloudServer() {
        if (cloudServer != null) {
            cloudServer.stop(0);
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("MULTICA_CLOUD_URL", () -> cloudBaseUrl);
        registry.add("MULTICA_CLOUD_SERVICE_TOKEN", () -> "test-cloud-token");
        registry.add("CLOUDFRONT_KEY_PAIR_ID", () -> "KTESTCFKEY123");
        registry.add("CLOUDFRONT_PRIVATE_KEY", () -> cfPrivateKeyBase64);
    }

    @TestConfiguration
    static class RemoteStorageConfig {
        @Bean
        @Primary
        ObjectStorage objectStorage() {
            return REMOTE_STORAGE;
        }
    }

    static final class InMemoryRemoteStorage implements ObjectStorage {
        final Map<String, byte[]> objects = new ConcurrentHashMap<>();

        @Override
        public boolean isLocal() {
            return false;
        }

        @Override
        public String cdnDomain() {
            return "cdn.example.test";
        }

        @Override
        public String objectUrl(String key) {
            return "https://cdn.example.test/" + key;
        }

        @Override
        public String keyFromUrl(String rawUrl) {
            String prefix = "https://cdn.example.test/";
            if (rawUrl != null && rawUrl.startsWith(prefix)) {
                return rawUrl.substring(prefix.length());
            }
            return rawUrl == null ? "" : rawUrl;
        }

        @Override
        public String upload(String key, byte[] data, String contentType, String filename) {
            objects.put(key, data.clone());
            return objectUrl(key);
        }

        @Override
        public SeekableByteChannel openSeekable(String key) {
            return null;
        }

        @Override
        public InputStream openStream(String key) throws IOException {
            byte[] data = objects.get(key);
            if (data == null) {
                throw new IOException("missing remote key: " + key);
            }
            return new ByteArrayInputStream(data);
        }

        @Override
        public void deleteObject(String key) {
            objects.remove(key);
        }

        @Override
        public void deleteObjects(List<String> keys) {
            keys.forEach(objects::remove);
        }

        @Override
        public List<String> listKeys(String prefix) {
            return objects.keySet().stream().filter(k -> k.startsWith(prefix)).toList();
        }

        @Override
        public void deletePrefix(String prefix) {
            listKeys(prefix).forEach(objects::remove);
        }

        @Override
        public boolean supportsPresign() {
            return true;
        }

        @Override
        public String presignGet(String key, Duration ttl, String responseContentDisposition) {
            return "https://s3.us-west-2.amazonaws.com/multica-test-bucket/"
                    + key
                    + "?X-Amz-Expires="
                    + ttl.toSeconds()
                    + (responseContentDisposition.isEmpty() ? "" : "&disp=attachment");
        }
    }

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    @Autowired
    SessionTokens sessions;

    @Autowired
    AvatarUrls avatarUrls;

    private UUID workspace;
    private UUID member;
    private UUID guest;
    private String memberToken;
    private String guestToken;

    @BeforeEach
    void setup() {
        REMOTE_STORAGE.objects.clear();
        workspace = UUID.randomUUID();
        member = UUID.randomUUID();
        guest = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'CloudWS', ?)", workspace, "cloud-" + workspace);
        jdbc.update(
                "INSERT INTO \"user\" (id, name, email) VALUES (?, 'Member', ?), (?, 'Guest', ?)",
                member,
                member + "@example.test",
                guest,
                guest + "@example.test");
        jdbc.update(
                "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member'), (?, ?, 'guest')",
                workspace,
                member,
                workspace,
                guest);
        memberToken = sessions.issue(member, member + "@example.test", "Member");
        guestToken = sessions.issue(guest, guest + "@example.test", "Guest");
    }

    private static String policyWithStorageGate(String action, long limitBytes, long revision) {
        String validUntil = Instant.now().plusSeconds(300).toString();
        return """
                {
                  "schema_version": 1,
                  "policy_revision": %d,
                  "subscription_version": 1,
                  "valid_until": "%s",
                  "valid_for_seconds": 120,
                  "gates": {
                    "autopilot_runs": {
                      "action": "off",
                      "limit": null,
                      "period_start": null,
                      "period_end": null,
                      "reset_at": null
                    },
                    "storage_bytes": {
                      "action": "%s",
                      "limit": %d
                    }
                  }
                }
                """
                .formatted(revision, validUntil, action, limitBytes);
    }

    @Test
    void cloudFrontModeSignsMetadataRedirectsDownloadsAndAvatarsAndStreamsOriginalDirectly() throws Exception {
        POLICY_JSON.set(policyWithStorageGate("observe", 1_000_000L, 1L));

        // Upload under CloudFront signing: stable_attachment_urls keeps download_url stable on upload
        byte[] content = "remote-payload".getBytes(UTF_8);
        var uploadStable = mvc.perform(multipart("/api/upload-file")
                        .file(new MockMultipartFile("file", "report.pdf", "application/pdf", content))
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace)
                        .header("X-Client-Capabilities", "stable_attachment_urls"))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode uploaded = json.readTree(uploadStable.getContentAsByteArray());
        String id = uploaded.required("id").asText();
        assertThat(uploaded.required("download_url").asText()).isEqualTo("/api/attachments/" + id + "/download");
        assertThat(uploaded.required("url").asText()).startsWith("https://cdn.example.test/workspaces/" + workspace + "/");

        // Route 2 & Route 6 ignore stable_attachment_urls and mint CloudFront signed URLs
        var metaRes = mvc.perform(get("/api/attachments/" + id)
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace)
                        .header("X-Client-Capabilities", "stable_attachment_urls"))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode meta = json.readTree(metaRes.getContentAsByteArray());
        assertThat(meta.required("download_url").asText())
                .startsWith("https://cdn.example.test/workspaces/")
                .contains("Policy=", "Signature=", "Key-Pair-Id=KTESTCFKEY123")
                .doesNotContain("response-content-disposition=");
        assertThat(meta.required("attachment_download_url").asText())
                .startsWith("https://cdn.example.test/workspaces/")
                .contains("response-content-disposition=", "Key-Pair-Id=KTESTCFKEY123");

        // Route 4 /download redirects (302) to CloudFront URL with forced attachment disposition
        var dlRedirect = mvc.perform(get("/api/attachments/" + id + "/download")
                        .header("Authorization", "Bearer " + memberToken))
                .andExpect(status().isFound())
                .andReturn()
                .getResponse();
        assertThat(dlRedirect.getHeader("Location"))
                .startsWith("https://cdn.example.test/workspaces/")
                .contains("response-content-disposition=");

        // Route 8 /original always proxy-streams through API (never redirects!) when thumbnail-eligible
        jdbc.update(
                "UPDATE attachment SET content_type = 'image/png', url = ?, width = 3000, height = 2000 WHERE id = ?::uuid",
                "https://cdn.example.test/workspaces/" + workspace + "/" + id + ".png",
                id);
        REMOTE_STORAGE.upload("workspaces/" + workspace + "/" + id + ".png", content, "image/png", "large.png");
        var origRes = mvc.perform(get("/api/attachments/" + id + "/original")
                        .header("Authorization", "Bearer " + memberToken)
                        .header("Range", "bytes=0-5"))
                .andExpect(status().isPartialContent())
                .andReturn()
                .getResponse();
        assertThat(origRes.getContentAsString()).isEqualTo("remote");

        // Route 10 /api/avatars/{sig}/{*key} redirects (302) to inline CloudFront URL (no content-disposition)
        String avatarKey = "users/" + member + "/avatar.png";
        REMOTE_STORAGE.upload(avatarKey, content, "image/png", "avatar.png");
        String avatarPath = avatarUrls
                .resolve("https://cdn.example.test/" + avatarKey)
                .replace("https://api.example.test", "");
        var avatarRedirect = mvc.perform(get(avatarPath))
                .andExpect(status().isFound())
                .andReturn()
                .getResponse();
        assertThat(avatarRedirect.getHeader("Cache-Control")).isEqualTo("private, max-age=60");
        assertThat(avatarRedirect.getHeader("Location"))
                .startsWith("https://cdn.example.test/" + avatarKey + "?Policy=")
                .doesNotContain("response-content-disposition");
    }

    @Test
    void storageQuotaObservesAndEnforcesLimitWhileHidingFiguresFromGuests() throws Exception {
        // 1. Observe mode: upload exceeding 5-byte limit succeeds and records observed_count = 1
        UUID observeWs = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Observe', ?)", observeWs, "obs-" + observeWs);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", observeWs, member);
        POLICY_JSON.set(policyWithStorageGate("observe", 5L, 2L));

        mvc.perform(multipart("/api/upload-file")
                        .file(new MockMultipartFile("file", "ten.txt", "text/plain", "0123456789".getBytes(UTF_8)))
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", observeWs))
                .andExpect(status().isOk());

        assertThat(jdbc.queryForObject(
                        "SELECT observed_count FROM entitlement_limit_overage WHERE workspace_id = ? AND gate = 'storage_bytes'",
                        Integer.class,
                        observeWs))
                .isEqualTo(1);

        // 2. Enforce mode: workspace already holds 10 bytes, limit is 15 bytes -> 10-byte upload rejected with 403
        POLICY_JSON.set(policyWithStorageGate("enforce", 15L, 3L));
        jdbc.update(
                """
                INSERT INTO attachment (workspace_id, uploader_type, uploader_id, filename, url, content_type, size_bytes)
                VALUES (?, 'member', ?, 'existing.bin', 'https://cdn.example.test/existing.bin', 'application/octet-stream', 10)
                """,
                workspace,
                member);

        var memberDenied = mvc.perform(multipart("/api/upload-file")
                        .file(new MockMultipartFile("file", "over.bin", "application/octet-stream", "0123456789".getBytes(UTF_8)))
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden())
                .andReturn()
                .getResponse();
        JsonNode memberErr = json.readTree(memberDenied.getContentAsByteArray());
        assertThat(memberErr.required("code").asText()).isEqualTo("storage_limit_reached");
        assertThat(memberErr.required("used_bytes").asLong()).isEqualTo(10L);
        assertThat(memberErr.required("limit_bytes").asLong()).isEqualTo(15L);
        assertThat(REMOTE_STORAGE.listKeys("workspaces/" + workspace + "/")).isEmpty();

        // Guest gets code + error WITHOUT used_bytes or limit_bytes
        var guestDenied = mvc.perform(multipart("/api/upload-file")
                        .file(new MockMultipartFile("file", "over.bin", "application/octet-stream", "0123456789".getBytes(UTF_8)))
                        .header("Authorization", "Bearer " + guestToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden())
                .andReturn()
                .getResponse();
        JsonNode guestErr = json.readTree(guestDenied.getContentAsByteArray());
        assertThat(guestErr.required("code").asText()).isEqualTo("storage_limit_reached");
        assertThat(guestErr.has("used_bytes")).isFalse();
        assertThat(guestErr.has("limit_bytes")).isFalse();

        assertThat(jdbc.queryForObject(
                        "SELECT enforced_count FROM entitlement_limit_overage WHERE workspace_id = ? AND gate = 'storage_bytes'",
                        Integer.class,
                        workspace))
                .isEqualTo(2);
    }
}
