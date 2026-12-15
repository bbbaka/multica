package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.auth.CloudFrontCookies;
import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.mock.web.MockMultipartHttpServletRequest;

class AttachmentSupportTest {
    private static final String ID = "decafbad-0000-0000-0000-000000000001";
    private static final String INLINE = "e33fbc0409a10e97425a80adde14f876efa4fc2d0024e3abfd9fa1ce16b3064b";
    private static final String FORCED = "b445ddeb925ca996aeab8d72fdc789661ee73fb2ddcc31a8456614e14e91bfe5";

    @Test
    void capabilityBindsVersionIdExpiryAndDownloadIntent() {
        var key = new AttachmentCapability("test-secret");
        var now = Instant.ofEpochSecond(1760000000L);
        var prefix = "/api/attachments/" + ID + "/signed-download?exp=1760000060&sig=";
        assertThat(key.sign(ID, false, now)).isEqualTo(prefix + INLINE);
        assertThat(key.sign(ID, true, now)).isEqualTo(prefix + FORCED + "&dl=1");
        assertThat(key.verify(ID, "1760000060", INLINE.toUpperCase(), false, now.plusSeconds(60))).isTrue();
        assertThat(key.verify(ID, "1760000060", FORCED, true, now)).isTrue();
        assertThat(key.verify(ID, "1760000060", INLINE, true, now)).isFalse();
        assertThat(key.verify(ID, "1760000060", FORCED, false, now)).isFalse();
        assertThat(key.verify(ID, "1760000060", INLINE, false, now.plusSeconds(61))).isFalse();
        assertThat(key.verify(ID, "1760000061", INLINE, false, now)).isFalse();
        assertThat(key.verify(ID + "1", "1760000060", INLINE, false, now)).isFalse();
        assertThat(key.verify(ID, "1760000060", "ff".repeat(31) + "zz", false, now)).isFalse();
        assertThat(key.verify(ID, "999999999999999999999", INLINE, false, now)).isFalse();
        assertThat(new AttachmentCapability("").verify(ID, "1760000060", INLINE, false, now)).isFalse();
    }

    @Test
    void textPolicyUsesTheSharedResourceAndBoundedBinaryUnits() {
        var policy = AttachmentPreview.load();
        assertThat(policy.allows("TEXT/HTML; charset=us-ascii", "index.bin")).isTrue();
        assertThat(policy.allows(" Application/JSON ; charset=utf-8", "x.bin")).isTrue();
        assertThat(policy.allows("application/octet-stream", "dir/data.YML")).isTrue();
        assertThat(policy.allows("application/octet-stream", "dir\\Dockerfile")).isTrue();
        assertThat(policy.allows("application/octet-stream", "file.txt.zip")).isFalse();
        assertThat(AttachmentPreview.limit(" 10 B ")).isEqualTo(10);
        assertThat(AttachmentPreview.limit(" 2 KiB ")).isEqualTo(2048);
        assertThat(AttachmentPreview.limit("5MB")).isEqualTo(5 << 20);
        assertThat(AttachmentPreview.limit("0")).isEqualTo(2 << 20);
        assertThat(AttachmentPreview.limit("512 GB")).isEqualTo(2 << 20);
        assertThat(AttachmentPreview.limit(Long.MAX_VALUE + " MiB")).isEqualTo(16 << 20);
    }

    @Test
    void dispositionSanitizesNamesAndNeverInlinesSvgOrHtml() {
        assertThat(AttachmentPreview.disposition("IMAGE/SVG+XML ; charset=utf-8", "a\"b;\\c\r\n.svg", false))
                .isEqualTo("attachment; filename=\"a_b__c__.svg\"");
        assertThat(AttachmentPreview.disposition("text/html", "page.html", false))
                .isEqualTo("attachment; filename=\"page.html\"");
        assertThat(AttachmentPreview.disposition("Application/PDF", "A \uD83D\uDCC4.pdf", false))
                .isEqualTo("inline; filename=\"A _.pdf\"; filename*=UTF-8''A%20%F0%9F%93%84.pdf");
        assertThat(AttachmentPreview.disposition("image/jpeg", "a.jpeg", true))
                .isEqualTo("attachment; filename=\"a.jpeg\"");
        var env = new MockEnvironment().withProperty(
                "CORS_ALLOWED_ORIGINS",
                "https://EXAMPLE.org:9443/sub, *,file:///a,https://example.org:9443,chrome-extension://x");
        assertThat(AttachmentPreview.csp(env)).contains("frame-ancestors 'self' https://example.org:9443;");
    }

    @Test
    void downloadModeResolutionCoversAutoCloudFrontPresignAndPrivateHosts() {
        assertThat(AttachmentDownloadMode.parseConfiguredMode("cloudfront"))
                .isEqualTo(AttachmentDownloadMode.Mode.CLOUDFRONT);
        assertThat(AttachmentDownloadMode.parseConfiguredMode(" PRESIGN "))
                .isEqualTo(AttachmentDownloadMode.Mode.PRESIGN);
        assertThat(AttachmentDownloadMode.parseConfiguredMode("proxy"))
                .isEqualTo(AttachmentDownloadMode.Mode.PROXY);
        assertThat(AttachmentDownloadMode.parseConfiguredMode("unknown"))
                .isEqualTo(AttachmentDownloadMode.Mode.AUTO);

        assertThat(AttachmentDownloadMode.resolve(
                        AttachmentDownloadMode.Mode.AUTO, true, true, "https://s3.us-west-2.amazonaws.com/b/k"))
                .isEqualTo(AttachmentDownloadMode.Mode.CLOUDFRONT);
        assertThat(AttachmentDownloadMode.resolve(
                        AttachmentDownloadMode.Mode.AUTO, false, true, "https://s3.us-west-2.amazonaws.com/b/k"))
                .isEqualTo(AttachmentDownloadMode.Mode.PRESIGN);
        assertThat(AttachmentDownloadMode.resolve(
                        AttachmentDownloadMode.Mode.AUTO, false, false, "https://cdn.example.com/uploads/a.png"))
                .isEqualTo(AttachmentDownloadMode.Mode.PROXY);

        for (String privateUrl : java.util.List.of(
                "/uploads/workspaces/1/a.png",
                "http://localhost:9000/bucket/a.png",
                "http://sub.localhost/bucket/a.png",
                "http://rustfs:9000/bucket/a.png",
                "http://minio.local:9000/bucket/a.png",
                "http://s3.internal/bucket/a.png",
                "http://nas.home/bucket/a.png",
                "http://store.docker/bucket/a.png",
                "http://127.0.0.1:9000/bucket/a.png",
                "http://10.1.2.3:9000/bucket/a.png",
                "http://172.16.0.1/bucket/a.png",
                "http://172.31.255.254/bucket/a.png",
                "http://192.168.1.50/bucket/a.png",
                "http://169.254.169.254/bucket/a.png",
                "http://0.0.0.0:9000/bucket/a.png",
                "http://[::1]:9000/bucket/a.png")) {
            assertThat(AttachmentDownloadMode.shouldProxyUrl(privateUrl))
                    .as("shouldProxyUrl(%s)", privateUrl)
                    .isTrue();
        }
        for (String publicUrl : java.util.List.of(
                "https://bucket.s3.us-west-2.amazonaws.com/workspaces/1/a.png",
                "https://cdn.multica.ai/workspaces/1/a.png",
                "https://172.32.0.1/bucket/a.png",
                "https://8.8.8.8/bucket/a.png")) {
            assertThat(AttachmentDownloadMode.shouldProxyUrl(publicUrl))
                    .as("shouldProxyUrl(%s)", publicUrl)
                    .isFalse();
        }

        assertThat(AttachmentDownloadMode.isDurablePublicUrl("https://cdn.example.com/workspaces/1/a.png")).isTrue();
        assertThat(AttachmentDownloadMode.isDurablePublicUrl(
                        "https://cdn.example.com/workspaces/1/a.png?X-Amz-Signature=abc"))
                .isFalse();
        assertThat(AttachmentDownloadMode.isDurablePublicUrl(
                        "https://cdn.example.com/workspaces/1/a.png?Key-Pair-Id=K1"))
                .isFalse();
        assertThat(AttachmentDownloadMode.isDurablePublicUrl("/uploads/workspaces/1/a.png")).isFalse();

        assertThat(AttachmentDownloadMode.parseTtl("10m")).isEqualTo(Duration.ofMinutes(10));
        assertThat(AttachmentDownloadMode.parseTtl("-5s")).isEqualTo(Duration.ofMinutes(30));
        assertThat(AttachmentDownloadMode.avatarRedirectMaxAge(Duration.ofMinutes(30))).isEqualTo(60);
        assertThat(AttachmentDownloadMode.avatarRedirectMaxAge(Duration.ofSeconds(20))).isEqualTo(10);
        assertThat(AttachmentDownloadMode.avatarRedirectMaxAge(Duration.ofSeconds(1))).isEqualTo(0);
        assertThat(AttachmentDownloadMode.avatarCacheControl(0)).isEqualTo("no-store");
        assertThat(AttachmentDownloadMode.avatarCacheControl(60)).isEqualTo("private, max-age=60");

        assertThat(AttachmentDownloadMode.pathUnescape("users/1/a+b%20c.png")).isEqualTo("users/1/a+b c.png");
        assertThat(AttachmentDownloadMode.pathUnescape("users/1/bad%ZZ.png")).isNull();
        assertThat(AttachmentDownloadMode.pathUnescape("users/1/truncated%2")).isNull();
    }

    @Test
    void nonSeekableProxyStreamingSupportsSingleRangeIgnoresMultiRangeAndReports416And502() throws Exception {
        byte[] payload = "0123456789".getBytes(UTF_8);
        AttachmentDownload.JsonErrorWriter errWriter = (res, status, msg) -> {
            res.setStatus(status);
            res.setContentType("application/json");
            res.getOutputStream().write(("{\"error\":\"" + msg + "\"}\n").getBytes(UTF_8));
        };

        // Single range 206
        var req1 = new MockHttpServletRequest("GET", "/api/attachments/1/download");
        req1.addHeader("Range", "bytes=2-5");
        var res1 = new MockHttpServletResponse();
        AttachmentDownload.writeNonSeekable(
                req1, res1, new ByteArrayInputStream(payload), 10, "video/mp4", "clip.mp4", false, errWriter);
        assertThat(res1.getStatus()).isEqualTo(206);
        assertThat(res1.getHeader("Content-Range")).isEqualTo("bytes 2-5/10");
        assertThat(res1.getHeader("Accept-Ranges")).isEqualTo("bytes");
        assertThat(res1.getContentAsString()).isEqualTo("2345");

        // Multi-range on non-seekable falls back to full 200 OK
        var reqMulti = new MockHttpServletRequest("GET", "/api/attachments/1/download");
        reqMulti.addHeader("Range", "bytes=0-1,8-9");
        var resMulti = new MockHttpServletResponse();
        AttachmentDownload.writeNonSeekable(
                reqMulti, resMulti, new ByteArrayInputStream(payload), 10, "video/mp4", "clip.mp4", false, errWriter);
        assertThat(resMulti.getStatus()).isEqualTo(200);
        assertThat(resMulti.getContentAsString()).isEqualTo("0123456789");

        // Empty 0-byte object with well-formed range returns 200 empty
        var reqZero = new MockHttpServletRequest("GET", "/api/attachments/1/download");
        reqZero.addHeader("Range", "bytes=0-0");
        var resZero = new MockHttpServletResponse();
        AttachmentDownload.writeNonSeekable(
                reqZero, resZero, new ByteArrayInputStream(new byte[0]), 0, "text/plain", "empty.txt", false, errWriter);
        assertThat(resZero.getStatus()).isEqualTo(200);
        assertThat(resZero.getContentAsByteArray()).isEmpty();

        // Out-of-bounds range -> 416 JSON with Content-Range: bytes */10
        var req416 = new MockHttpServletRequest("GET", "/api/attachments/1/download");
        req416.addHeader("Range", "bytes=15-20");
        var res416 = new MockHttpServletResponse();
        AttachmentDownload.writeNonSeekable(
                req416, res416, new ByteArrayInputStream(payload), 10, "video/mp4", "clip.mp4", false, errWriter);
        assertThat(res416.getStatus()).isEqualTo(416);
        assertThat(res416.getHeader("Content-Range")).isEqualTo("bytes */10");
        assertThat(res416.getContentAsString()).contains("requested range not satisfiable");

        // Stream skip failure before writing 206 header -> 502 JSON
        var req502 = new MockHttpServletRequest("GET", "/api/attachments/1/download");
        req502.addHeader("Range", "bytes=5-8");
        var res502 = new MockHttpServletResponse();
        InputStream failingStream = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("upstream s3 reset");
            }
        };
        AttachmentDownload.writeNonSeekable(
                req502, res502, failingStream, 10, "video/mp4", "clip.mp4", false, errWriter);
        assertThat(res502.getStatus()).isEqualTo(502);
        assertThat(res502.getContentAsString()).contains("failed to read attachment range");
    }

    @Test
    void uploadPreChecksAndSizeCapsRejectBeforeWritingObjects() throws Exception {
        var emptyBeans = new StaticListableBeanFactory();
        var env = new MockEnvironment().withProperty("JWT_SECRET", "unit-secret");
        var noOpTxManager = new org.springframework.transaction.support.AbstractPlatformTransactionManager() {
            @Override
            protected Object doGetTransaction() {
                return new Object();
            }

            @Override
            protected void doBegin(Object transaction, org.springframework.transaction.TransactionDefinition definition) {}

            @Override
            protected void doCommit(org.springframework.transaction.support.DefaultTransactionStatus status) {}

            @Override
            protected void doRollback(org.springframework.transaction.support.DefaultTransactionStatus status) {}
        };

        var serviceWithoutStorage = new AttachmentService(
                null,
                noOpTxManager,
                emptyBeans.getBeanProvider(ai.multica.server.storage.ObjectStorage.class),
                emptyBeans.getBeanProvider(ai.multica.server.storage.ThumbnailService.class),
                emptyBeans.getBeanProvider(org.springframework.web.multipart.MultipartResolver.class),
                new CloudFrontCookies(env),
                null,
                null,
                null,
                null,
                event -> {},
                new ObjectMapper(),
                env);

        var reqNoStorage = new MockHttpServletRequest("POST", "/api/upload-file");
        var resNoStorage = serviceWithoutStorage.uploadFile(reqNoStorage);
        assertThat(resNoStorage.getStatusCode().value()).isEqualTo(403);
        assertThat(resNoStorage.getBody())
                .isEqualTo(Map.of("code", "file_upload_not_configured", "error", "file upload not configured"));

        // With a stub ObjectStorage, verify oversized file (> 100 MiB) and oversized request (> 101 MiB) return 413
        var tempRoot = java.nio.file.Path.of("../bin/java/attachments-test-" + UUID.randomUUID());
        var beansWithStorage = new StaticListableBeanFactory();
        var localStorage = new ai.multica.server.storage.LocalObjectStorage(tempRoot, "");
        beansWithStorage.addBean("objectStorage", localStorage);
        try {
            var service = new AttachmentService(
                    null,
                    noOpTxManager,
                    beansWithStorage.getBeanProvider(ai.multica.server.storage.ObjectStorage.class),
                    emptyBeans.getBeanProvider(ai.multica.server.storage.ThumbnailService.class),
                    emptyBeans.getBeanProvider(org.springframework.web.multipart.MultipartResolver.class),
                    new CloudFrontCookies(env),
                    null,
                    null,
                    null,
                    null,
                    event -> {},
                    new ObjectMapper(),
                    env);

            var oversizedFile = new MockMultipartFile("file", "huge.bin", "application/octet-stream", new byte[0]) {
                @Override
                public long getSize() {
                    return AttachmentService.MAX_UPLOAD_FILE_BYTES + 1;
                }
            };
            var req413 = new MockMultipartHttpServletRequest();
            req413.setAttribute(SessionTokens.USER_ID, UUID.randomUUID());
            req413.addFile(oversizedFile);
            var res413 = service.uploadFile(req413);
            assertThat(res413.getStatusCode().value()).isEqualTo(413);
            assertThat(res413.getBody()).isEqualTo(Map.of("error", "file exceeds the 100 MiB upload limit"));

            var reqBody413 = new MockMultipartHttpServletRequest() {
                @Override
                public long getContentLengthLong() {
                    return AttachmentService.MAX_UPLOAD_REQUEST_BYTES + 1;
                }
            };
            reqBody413.setAttribute(SessionTokens.USER_ID, UUID.randomUUID());
            var resBody413 = service.uploadFile(reqBody413);
            assertThat(resBody413.getStatusCode().value()).isEqualTo(413);
            assertThat(resBody413.getBody()).isEqualTo(Map.of("error", "file exceeds the 100 MiB upload limit"));

            var reqMissingFile = new MockMultipartHttpServletRequest();
            reqMissingFile.setAttribute(SessionTokens.USER_ID, UUID.randomUUID());
            var resMissing = service.uploadFile(reqMissingFile);
            assertThat(resMissing.getStatusCode().value()).isEqualTo(400);
            assertThat(resMissing.getBody()).isEqualTo(Map.of("error", "missing file field: http: no such file"));

            var reqNotMultipart = new MockHttpServletRequest("POST", "/api/upload-file");
            reqNotMultipart.setAttribute(SessionTokens.USER_ID, UUID.randomUUID());
            reqNotMultipart.setContentType("application/json");
            var resNotMultipart = service.uploadFile(reqNotMultipart);
            assertThat(resNotMultipart.getStatusCode().value()).isEqualTo(400);
            assertThat(resNotMultipart.getBody()).isEqualTo(Map.of("error", "invalid multipart form"));

            // Malformed percent-escape in raw avatar URI returns flat plain 404
            var badAvatarReq = new MockHttpServletRequest("GET", "/api/avatars/sig/users/bad%ZZ.png");
            var badAvatarRes = new MockHttpServletResponse();
            service.serveAvatar(badAvatarReq, badAvatarRes, "sig", "/users/bad%ZZ.png");
            assertThat(badAvatarRes.getStatus()).isEqualTo(404);
            assertThat(badAvatarRes.getContentType()).startsWith("text/plain");
            assertThat(badAvatarRes.getContentAsString()).isEqualTo("404 page not found\n");
        } finally {
            try {
                java.nio.file.Files.deleteIfExists(localStorage.rootDir());
            } catch (IOException ignored) {
            }
        }
    }
}
