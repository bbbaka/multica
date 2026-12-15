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
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.SeekableByteChannel;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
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
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(
        properties = {
            "spring.main.allow-bean-definition-overriding=true",
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=",
            "JWT_SECRET=attachment-presign-test-secret",
            "ACCESS_ALLOWED_EMAILS=",
            "CLOUDFRONT_KEY_PAIR_ID=",
            "CLOUDFRONT_DOMAIN=",
            "S3_BUCKET=multica-presign-bucket",
            "ATTACHMENT_DOWNLOAD_MODE=auto",
            "ATTACHMENT_DOWNLOAD_URL_TTL=20s",
            "COLLAB_INTERNAL_URL=",
            "MULTICA_PUBLIC_URL=https://api.example.test/"
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class AttachmentPresignTest {
    private static final ConfigurableS3Storage S3_STORAGE = new ConfigurableS3Storage();

    @TestConfiguration
    static class PresignStorageConfig {
        @Bean
        @Primary
        ObjectStorage objectStorage() {
            return S3_STORAGE;
        }
    }

    static final class ConfigurableS3Storage implements ObjectStorage {
        final Map<String, byte[]> objects = new ConcurrentHashMap<>();
        final AtomicBoolean failPresign = new AtomicBoolean(false);
        volatile String basePrefix = "https://multica-presign-bucket.s3.us-west-2.amazonaws.com/";
        volatile String cdn = "";

        @Override
        public boolean isLocal() {
            return false;
        }

        @Override
        public String cdnDomain() {
            return cdn;
        }

        @Override
        public String objectUrl(String key) {
            return basePrefix + key;
        }

        @Override
        public String keyFromUrl(String rawUrl) {
            if (rawUrl == null) {
                return "";
            }
            if (rawUrl.startsWith(basePrefix)) {
                return rawUrl.substring(basePrefix.length());
            }
            int idx = rawUrl.indexOf("/workspaces/");
            if (idx >= 0) {
                return rawUrl.substring(idx + 1);
            }
            int uIdx = rawUrl.indexOf("/users/");
            if (uIdx >= 0) {
                return rawUrl.substring(uIdx + 1);
            }
            return rawUrl;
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
            byte[] bytes = objects.get(key);
            if (bytes == null) {
                throw new IOException("missing S3 object: " + key);
            }
            return new ByteArrayInputStream(bytes);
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
        public String presignGet(String key, Duration ttl, String responseContentDisposition) throws IOException {
            if (failPresign.get()) {
                throw new IOException("presigner failure");
            }
            return "https://presigned.s3.example.com/"
                    + key
                    + "?X-Amz-Expires="
                    + ttl.toSeconds()
                    + (responseContentDisposition.isEmpty() ? "&mode=inline" : "&mode=attachment");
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
    private UUID user;
    private String token;

    @BeforeEach
    void setup() {
        S3_STORAGE.objects.clear();
        S3_STORAGE.failPresign.set(false);
        S3_STORAGE.basePrefix = "https://multica-presign-bucket.s3.us-west-2.amazonaws.com/";
        S3_STORAGE.cdn = "";

        workspace = UUID.randomUUID();
        user = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'PresignWS', ?)", workspace, "ps-" + workspace);
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'User', ?)", user, user + "@example.test");
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", workspace, user);
        token = sessions.issue(user, user + "@example.test", "User");
    }

    @Test
    void autoPresignMintsInlineAndAttachmentUrlsRedirectsDownloadsAndAvatarsAndFallsBackToProxyForPrivateHosts()
            throws Exception {
        // 1. Public CDN domain without CloudFront signing emits durable raw URL as markdown_url
        S3_STORAGE.cdn = "public-cdn.example.com";
        S3_STORAGE.basePrefix = "https://public-cdn.example.com/";
        var cdnUpload = mvc.perform(multipart("/api/upload-file")
                        .file(new MockMultipartFile("file", "readme.txt", "text/plain", "hello s3".getBytes(UTF_8)))
                        .header("Authorization", "Bearer " + token)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode cdnAtt = json.readTree(cdnUpload.getContentAsByteArray());
        assertThat(cdnAtt.required("markdown_url").asText()).isEqualTo(cdnAtt.required("url").asText());

        // 2. Private bucket S3 URL resolves AUTO -> PRESIGN
        S3_STORAGE.cdn = "";
        S3_STORAGE.basePrefix = "https://multica-presign-bucket.s3.us-west-2.amazonaws.com/";
        var s3Upload = mvc.perform(multipart("/api/upload-file")
                        .file(new MockMultipartFile("file", "archive.zip", "application/zip", "0123456789".getBytes(UTF_8)))
                        .header("Authorization", "Bearer " + token)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode att = json.readTree(s3Upload.getContentAsByteArray());
        String id = att.required("id").asText();
        assertThat(att.required("markdown_url").asText())
                .isEqualTo("https://api.example.test/api/attachments/" + id + "/download");

        // Route 6 /download-metadata presigns both inline and attachment URLs with 20s TTL
        var metaRes = mvc.perform(get("/api/attachments/" + id + "/download-metadata")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode meta = json.readTree(metaRes.getContentAsByteArray());
        assertThat(meta.required("download_url").asText()).contains("X-Amz-Expires=20&mode=inline");
        assertThat(meta.required("attachment_download_url").asText()).contains("X-Amz-Expires=20&mode=attachment");

        // Route 4 /download redirects (302) to attachment-disposition presigned URL
        var dlRes = mvc.perform(get("/api/attachments/" + id + "/download")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isFound())
                .andReturn()
                .getResponse();
        assertThat(dlRes.getHeader("Location")).contains("mode=attachment");

        // Route 10 /api/avatars/{sig}/{*key} redirects (302) to inline presigned URL with Cache-Control max-age = TTL/2 = 10
        String avatarKey = "users/" + user + "/photo.png";
        S3_STORAGE.upload(avatarKey, new byte[] {1, 2, 3}, "image/png", "photo.png");
        String resolvedAvatar = avatarUrls
                .resolve("https://multica-presign-bucket.s3.us-west-2.amazonaws.com/" + avatarKey)
                .replace("https://api.example.test", "");
        var avatarRes = mvc.perform(get(resolvedAvatar))
                .andExpect(status().isFound())
                .andReturn()
                .getResponse();
        assertThat(avatarRes.getHeader("Location")).contains("mode=inline");
        assertThat(avatarRes.getHeader("Cache-Control")).isEqualTo("private, max-age=10");

        // Presign error returns 502 on /download and /api/avatars
        S3_STORAGE.failPresign.set(true);
        mvc.perform(get("/api/attachments/" + id + "/download").header("Authorization", "Bearer " + token))
                .andExpect(status().isBadGateway());
        mvc.perform(get(resolvedAvatar)).andExpect(status().isBadGateway());
        S3_STORAGE.failPresign.set(false);

        // 3. Internal/private object host (http://rustfs:9000/...) automatically switches AUTO -> PROXY
        String key = "workspaces/" + workspace + "/" + id + ".zip";
        jdbc.update(
                "UPDATE attachment SET url = ? WHERE id = ?::uuid",
                "http://rustfs:9000/multica-presign-bucket/" + key,
                id);
        var proxyMeta = mvc.perform(get("/api/attachments/" + id + "/download-metadata")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        assertThat(json.readTree(proxyMeta.getContentAsByteArray())
                        .required("download_url")
                        .asText())
                .startsWith("/api/attachments/" + id + "/signed-download?exp=");

        var proxyRange = mvc.perform(get("/api/attachments/" + id + "/download")
                        .header("Authorization", "Bearer " + token)
                        .header("Range", "bytes=3-6"))
                .andExpect(status().isPartialContent())
                .andReturn()
                .getResponse();
        assertThat(proxyRange.getContentAsString()).isEqualTo("3456");
    }
}
