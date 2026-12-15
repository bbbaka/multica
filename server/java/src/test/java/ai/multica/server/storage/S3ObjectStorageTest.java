package ai.multica.server.storage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.env.MockEnvironment;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

class S3ObjectStorageTest {
    private static final Pattern XML_KEY_PATTERN = Pattern.compile("<Key>([^<]+)</Key>");

    private HttpServer server;
    private String serverUrl;
    private MockS3Handler mockS3;

    @BeforeEach
    void setUp() throws IOException {
        mockS3 = new MockS3Handler();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", mockS3::handle);
        server.start();
        serverUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void uploadGetDeleteListAndPresignAgainstMockS3ServerAvoidTrailingChecksums() throws Exception {
        var env = new MockEnvironment()
                .withProperty("S3_BUCKET", "test-bucket")
                .withProperty("S3_REGION", "us-east-1")
                .withProperty("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
                .withProperty("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
                .withProperty("AWS_ENDPOINT_URL", serverUrl);

        try (S3ObjectStorage store = S3ObjectStorage.fromEnvironment(env)) {
            assertThat(store.isLocal()).isFalse();
            assertThat(store.supportsPresign()).isTrue();
            assertThat(store.usePathStyle()).isTrue();
            assertThat(store.usesAwsEndpoint()).isFalse();
            assertThat(store.storageClass()).isEqualTo(StorageClass.STANDARD);
            assertThat(store.openSeekable("any")).isNull();

            byte[] body = "hello s3 payload".getBytes(UTF_8);
            String key = "workspaces/ws-1/微信.png";
            String uploadedUrl = store.upload(key, body, "image/png", "微信.png");

            assertThat(uploadedUrl).isEqualTo(serverUrl + "/test-bucket/" + key);
            assertThat(store.keyFromUrl(uploadedUrl)).isEqualTo(key);

            RecordedRequest putReq = mockS3.lastPut;
            assertThat(putReq).isNotNull();
            assertThat(putReq.body).isEqualTo(body);
            assertThat(putReq.headers.getFirst("Cache-Control")).isEqualTo("max-age=432000,public");
            assertThat(putReq.headers.getFirst("Content-Type")).isEqualTo("image/png");
            assertThat(putReq.headers.getFirst("Content-Disposition"))
                    .isEqualTo("inline; filename=\"__.png\"; filename*=UTF-8''%E5%BE%AE%E4%BF%A1.png");
            assertThat(putReq.headers.getFirst("x-amz-storage-class")).isEqualTo("STANDARD");

            // Custom third-party endpoints must not receive aws-chunked framing or CRC32 trailers.
            assertThat(putReq.headers.getFirst("x-amz-trailer")).isNull();
            assertThat(putReq.headers.getFirst("x-amz-checksum-crc32")).isNull();
            String contentEncoding = putReq.headers.getFirst("Content-Encoding");
            assertThat(contentEncoding == null ? "" : contentEncoding).doesNotContain("aws-chunked");
            assertThat(putReq.headers.getFirst("x-amz-content-sha256"))
                    .isNotEqualTo("STREAMING-UNSIGNED-PAYLOAD-TRAILER");
            assertThat(putReq.headers.getFirst("Authorization")).contains("AWS4-HMAC-SHA256");

            // Read object back through openStream.
            try (InputStream stream = store.openStream(key)) {
                assertThat(stream.readAllBytes()).isEqualTo(body);
            }

            // Missing key maps to NoSuchFileException (subclass of IOException).
            assertThatThrownBy(() -> store.openStream("workspaces/ws-1/missing.png"))
                    .isInstanceOf(NoSuchFileException.class);

            // Presign GET with and without response-content-disposition.
            String inlinePresigned = store.presignGet("workspaces/ws-1/report.pdf", Duration.ofMinutes(5), "");
            URI inlineUri = URI.create(inlinePresigned);
            assertThat(inlinePresigned).startsWith(serverUrl + "/test-bucket/workspaces/ws-1/report.pdf?");
            Map<String, String> inlineQuery = parseQuery(inlineUri.getRawQuery());
            assertThat(inlineQuery).containsEntry("X-Amz-Expires", "300");
            assertThat(inlineQuery).containsKey("X-Amz-Signature");
            assertThat(inlineQuery).doesNotContainKey("response-content-disposition");

            String forcedDisposition = ContentDispositions.attachmentContentDisposition("report.pdf");
            String attachmentPresigned = store.presignGet(
                    "workspaces/ws-1/report.pdf", Duration.ZERO, forcedDisposition);
            Map<String, String> dlQuery = parseQuery(URI.create(attachmentPresigned).getRawQuery());
            assertThat(dlQuery).containsEntry("X-Amz-Expires", "1800"); // <= 0 defaults to 30m
            assertThat(dlQuery).containsEntry("response-content-disposition", forcedDisposition);

            // Custom endpoint deleteObjects uses sequential single-key DELETE (not multi-object POST ?delete).
            store.upload("workspaces/ws-1/b.txt", "b".getBytes(UTF_8), "text/plain", "b.txt");
            assertThat(store.listKeys("workspaces/ws-1/"))
                    .containsExactly("workspaces/ws-1/b.txt", key);

            store.deleteObjects(List.of(key, "workspaces/ws-1/b.txt"));
            assertThat(mockS3.singleDeletes.get()).isEqualTo(2);
            assertThat(mockS3.batchDeletes.get()).isZero();
            assertThat(store.listKeys("workspaces/ws-1/")).isEmpty();
        }
    }

    @Test
    void awsEndpointUsesIntelligentTieringAndMultiObjectBatchDeleteWithPaginationAndErrorReporting() throws Exception {
        mockS3.maxKeysPerPage = 2;
        StaticCredentialsProvider creds = StaticCredentialsProvider.create(
                AwsBasicCredentials.create("AKID", "SECRET"));
        S3Client client = S3Client.builder()
                .region(Region.US_EAST_1)
                .credentialsProvider(creds)
                .endpointOverride(URI.create(serverUrl))
                .httpClientBuilder(S3ObjectStorage.loopbackDirectHttpClientBuilder())
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(true)
                        .chunkedEncodingEnabled(false)
                        .build())
                .build();
        S3Presigner presigner = S3Presigner.builder()
                .region(Region.US_EAST_1)
                .credentialsProvider(creds)
                .build();

        // Empty configured endpointUrl simulates real AWS S3 while routing client HTTP traffic to mockS3.
        try (S3ObjectStorage store =
                new S3ObjectStorage(client, presigner, "test-bucket", "us-east-1", "", "", false, 2)) {
            assertThat(store.usesAwsEndpoint()).isTrue();
            assertThat(store.storageClass()).isEqualTo(StorageClass.INTELLIGENT_TIERING);

            String target = "33333333-3333-3333-3333-333333333333";
            List<String> keys = List.of(
                    "workspaces/" + target + "/a.png",
                    "workspaces/" + target + "/a.png.thumb",
                    "workspaces/" + target + "/b.pdf",
                    "workspaces/" + target + "/c.txt",
                    "workspaces/" + target + "/d.txt",
                    "workspaces/44444444-4444-4444-4444-444444444444/keep.png");
            for (String k : keys) {
                store.upload(k, "x".getBytes(UTF_8), "application/octet-stream", "x");
            }
            assertThat(mockS3.lastPut.headers.getFirst("x-amz-storage-class"))
                    .isEqualTo("INTELLIGENT_TIERING");
            // Real AWS client keeps default SDK CRC32 checksum calculation (WHEN_SUPPORTED).
            assertThat(mockS3.lastPut.headers.getFirst("x-amz-checksum-crc32")).isNotBlank();

            // Paginated listing across 3 pages (page size 2).
            assertThat(store.listKeys(ObjectStorage.workspacePrefix(target))).hasSize(5);

            // Simulate partial batch-delete failure, verify error surfaces, then retry cleanly.
            String failKey = "workspaces/" + target + "/c.txt";
            mockS3.failDeleteKey = failKey;
            assertThatThrownBy(() -> store.deletePrefix(ObjectStorage.workspacePrefix(target)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("AccessDenied")
                    .hasMessageContaining(failKey);

            mockS3.failDeleteKey = null;
            store.deletePrefix(ObjectStorage.workspacePrefix(target));
            assertThat(mockS3.batchDeletes.get()).isGreaterThan(0);
            assertThat(mockS3.singleDeletes.get()).isZero();
            assertThat(store.listKeys("workspaces/"))
                    .containsExactly("workspaces/44444444-4444-4444-4444-444444444444/keep.png");

            for (String badPrefix : List.of("", "/", "workspaces/abc")) {
                assertThatThrownBy(() -> store.deletePrefix(badPrefix))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void objectUrlKeyFromUrlAndEndpointClassificationMatchGoParity() {
        String key = "uploads/abc/file.png";
        StaticCredentialsProvider creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("AK", "SK"));
        try (S3Client c = S3Client.builder().region(Region.US_EAST_1).credentialsProvider(creds).build();
                S3Presigner p = S3Presigner.builder().region(Region.US_EAST_1).credentialsProvider(creds).build()) {

            // 1. Default AWS virtual-hosted style.
            var standardAws = new S3ObjectStorage(c, p, "test-bucket", "us-east-1", "", "", false);
            assertThat(standardAws.objectUrl(key))
                    .isEqualTo("https://test-bucket.s3.us-east-1.amazonaws.com/uploads/abc/file.png");
            assertThat(standardAws.keyFromUrl("https://test-bucket.s3.us-east-1.amazonaws.com/uploads/abc/file.png"))
                    .isEqualTo(key);
            // Legacy bucket-only URL still round-trips.
            assertThat(standardAws.keyFromUrl("https://test-bucket/uploads/abc/file.png")).isEqualTo(key);

            // 2. Dotted AWS bucket falls back to path-style to avoid wildcard TLS mismatch.
            var dottedAws = new S3ObjectStorage(c, p, "bucket.with.dots", "us-east-1", "", "", false);
            assertThat(dottedAws.objectUrl(key))
                    .isEqualTo("https://s3.us-east-1.amazonaws.com/bucket.with.dots/uploads/abc/file.png");
            assertThat(dottedAws.keyFromUrl("https://s3.us-east-1.amazonaws.com/bucket.with.dots/uploads/abc/file.png"))
                    .isEqualTo(key);

            // 3. CloudFront domain wins even when custom endpoint is configured.
            var cdnStore = new S3ObjectStorage(c, p, "test-bucket", "us-east-1", "cdn.example.com", "http://minio:9000", true);
            assertThat(cdnStore.cdnDomain()).isEqualTo("cdn.example.com");
            assertThat(cdnStore.objectUrl(key)).isEqualTo("https://cdn.example.com/uploads/abc/file.png");
            assertThat(cdnStore.keyFromUrl("https://cdn.example.com/uploads/abc/file.png")).isEqualTo(key);

            // 4. Custom endpoint path-style & virtual-hosted style.
            var customPath = new S3ObjectStorage(c, p, "test-bucket", "us-east-1", "", "http://localhost:9000/", true);
            assertThat(customPath.objectUrl(key)).isEqualTo("http://localhost:9000/test-bucket/uploads/abc/file.png");
            assertThat(customPath.keyFromUrl("http://localhost:9000/test-bucket/uploads/abc/file.png")).isEqualTo(key);

            var customVirtual = new S3ObjectStorage(c, p, "test-bucket", "us-east-1", "", "https://objects.example.com", false);
            assertThat(customVirtual.objectUrl(key))
                    .isEqualTo("https://test-bucket.objects.example.com/uploads/abc/file.png");
            assertThat(customVirtual.keyFromUrl("https://test-bucket.objects.example.com/uploads/abc/file.png"))
                    .isEqualTo(key);
        }

        // Endpoint domain classification checks.
        assertThat(S3ObjectStorage.usesAwsEndpoint("")).isTrue();
        assertThat(S3ObjectStorage.usesAwsEndpoint("https://s3.us-east-1.amazonaws.com")).isTrue();
        assertThat(S3ObjectStorage.usesAwsEndpoint("https://BUCKET.S3.AMAZONAWS.COM.")).isTrue();
        assertThat(S3ObjectStorage.usesAwsEndpoint("https://s3.cn-north-1.amazonaws.com.cn")).isTrue();
        assertThat(S3ObjectStorage.usesAwsEndpoint("s3.us-east-1.amazonaws.com")).isTrue();
        assertThat(S3ObjectStorage.usesAwsEndpoint("https://oss-cn-shanghai.aliyuncs.com")).isFalse();
        assertThat(S3ObjectStorage.usesAwsEndpoint("https://notamazonaws.com")).isFalse();
        assertThat(S3ObjectStorage.usesAwsEndpoint("https://s3.amazonaws.com.evil.example")).isFalse();
        assertThat(S3ObjectStorage.usesAwsEndpoint("https://minio.internal:9000?x=amazonaws.com")).isFalse();

        assertThat(S3ObjectStorage.isGcsEndpoint("https://storage.googleapis.com")).isTrue();
        assertThat(S3ObjectStorage.isGcsEndpoint("https://bucket.storage.googleapis.com:443")).isTrue();
        assertThat(S3ObjectStorage.isGcsEndpoint("https://storage.googleapis.com.evil.example")).isFalse();

        assertThat(S3ObjectStorage.parseUsePathStyle(null, "")).isFalse();
        assertThat(S3ObjectStorage.parseUsePathStyle("", "https://minio.local")).isTrue();
        assertThat(S3ObjectStorage.parseUsePathStyle("false", "https://minio.local")).isFalse();
        assertThat(S3ObjectStorage.parseUsePathStyle("yes", "")).isTrue();
        assertThat(S3ObjectStorage.parseUsePathStyle("invalid", "https://minio.local")).isTrue();
    }

    @Test
    void storageConfigurationSelectsS3WhenBucketConfiguredOtherwiseLocal() throws Exception {
        Path tempLocalDir = Path.of("../bin/java/storage-tests-" + UUID.randomUUID())
                .toAbsolutePath()
                .normalize();
        try {
            try (var localCtx = new AnnotationConfigApplicationContext()) {
                localCtx.setEnvironment(new MockEnvironment()
                        .withProperty("LOCAL_UPLOAD_DIR", tempLocalDir.toString())
                        .withProperty("S3_BUCKET", "   "));
                localCtx.register(StorageConfiguration.class);
                localCtx.refresh();
                ObjectStorage bean = localCtx.getBean(ObjectStorage.class);
                assertThat(bean).isInstanceOf(LocalObjectStorage.class);
                assertThat(bean.isLocal()).isTrue();
            }

            try (var s3Ctx = new AnnotationConfigApplicationContext()) {
                s3Ctx.setEnvironment(new MockEnvironment()
                        .withProperty("S3_BUCKET", "configured-bucket")
                        .withProperty("AWS_ACCESS_KEY_ID", "AKID")
                        .withProperty("AWS_SECRET_ACCESS_KEY", "SECRET")
                        .withProperty("AWS_ENDPOINT_URL", serverUrl));
                s3Ctx.register(StorageConfiguration.class);
                s3Ctx.refresh();
                ObjectStorage bean = s3Ctx.getBean(ObjectStorage.class);
                assertThat(bean).isInstanceOf(S3ObjectStorage.class);
                assertThat(bean.isLocal()).isFalse();
            }
        } finally {
            Files.deleteIfExists(tempLocalDir);
        }
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return params;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq >= 0) {
                params.put(
                        URLDecoder.decode(pair.substring(0, eq), UTF_8),
                        URLDecoder.decode(pair.substring(eq + 1), UTF_8));
            }
        }
        return params;
    }

    private record RecordedRequest(String method, String path, Headers headers, byte[] body) {}

    private static final class MockS3Handler {
        final ConcurrentHashMap<String, byte[]> objects = new ConcurrentHashMap<>();
        final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        final AtomicInteger singleDeletes = new AtomicInteger();
        final AtomicInteger batchDeletes = new AtomicInteger();
        volatile RecordedRequest lastPut;
        volatile String failDeleteKey;
        volatile int maxKeysPerPage = 1000;

        void handle(HttpExchange exchange) throws IOException {
            try {
                byte[] reqBody = exchange.getRequestBody().readAllBytes();
                Headers reqHeaders = new Headers();
                reqHeaders.putAll(exchange.getRequestHeaders());
                String method = exchange.getRequestMethod();
                URI uri = exchange.getRequestURI();
                String rawPath = uri.getRawPath();
                String decodedPath = URLDecoder.decode(rawPath, UTF_8);
                RecordedRequest rec = new RecordedRequest(method, decodedPath, reqHeaders, reqBody);
                requests.add(rec);

                Map<String, String> query = parseQuery(uri.getRawQuery());
                String key = stripBucketPrefix(decodedPath, "test-bucket");

                if ("PUT".equals(method)) {
                    lastPut = rec;
                    objects.put(key, reqBody);
                    exchange.getResponseHeaders().add("ETag", "\"mock-etag\"");
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                if ("GET".equals(method) && "2".equals(query.get("list-type"))) {
                    handleListV2(exchange, query);
                    return;
                }
                if ("GET".equals(method)) {
                    byte[] data = objects.get(key);
                    if (data == null) {
                        byte[] errXml = ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                                        + "<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>")
                                .getBytes(UTF_8);
                        exchange.getResponseHeaders().set("Content-Type", "application/xml");
                        exchange.sendResponseHeaders(404, errXml.length);
                        try (OutputStream os = exchange.getResponseBody()) {
                            os.write(errXml);
                        }
                        return;
                    }
                    exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
                    exchange.sendResponseHeaders(200, data.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(data);
                    }
                    return;
                }
                if ("DELETE".equals(method)) {
                    singleDeletes.incrementAndGet();
                    if (key.equals(failDeleteKey)) {
                        exchange.sendResponseHeaders(403, -1);
                        return;
                    }
                    objects.remove(key);
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                if ("POST".equals(method) && uri.getRawQuery() != null && uri.getRawQuery().contains("delete")) {
                    batchDeletes.incrementAndGet();
                    String xml = new String(reqBody, UTF_8);
                    Matcher matcher = XML_KEY_PATTERN.matcher(xml);
                    StringBuilder errors = new StringBuilder();
                    while (matcher.find()) {
                        String k = matcher.group(1);
                        if (k.equals(failDeleteKey)) {
                            errors.append("<Error><Key>")
                                    .append(k)
                                    .append("</Key><Code>AccessDenied</Code><Message>denied</Message></Error>");
                        } else {
                            objects.remove(k);
                        }
                    }
                    byte[] resp = ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                                    + "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                                    + errors
                                    + "</DeleteResult>")
                            .getBytes(UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(200, resp.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(resp);
                    }
                    return;
                }
                exchange.sendResponseHeaders(501, -1);
            } finally {
                exchange.close();
            }
        }

        private void handleListV2(HttpExchange exchange, Map<String, String> query) throws IOException {
            String prefix = query.getOrDefault("prefix", "");
            int maxKeys = Math.min(
                    maxKeysPerPage,
                    Integer.parseInt(query.getOrDefault("max-keys", String.valueOf(maxKeysPerPage))));
            TreeMap<String, byte[]> sorted = new TreeMap<>(objects);
            List<String> matching = new ArrayList<>();
            for (String k : sorted.keySet()) {
                if (k.startsWith(prefix)) {
                    matching.add(k);
                }
            }
            int start = 0;
            String token = query.get("continuation-token");
            if (token != null && !token.isEmpty()) {
                while (start < matching.size() && matching.get(start).compareTo(token) < 0) {
                    start++;
                }
            }
            int end = Math.min(start + maxKeys, matching.size());
            StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                    + "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                    + "<Name>test-bucket</Name>");
            for (int i = start; i < end; i++) {
                String k = matching.get(i);
                xml.append("<Contents><Key>")
                        .append(k)
                        .append("</Key><Size>")
                        .append(sorted.get(k).length)
                        .append("</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>");
            }
            if (end < matching.size()) {
                xml.append("<IsTruncated>true</IsTruncated><NextContinuationToken>")
                        .append(matching.get(end))
                        .append("</NextContinuationToken>");
            } else {
                xml.append("<IsTruncated>false</IsTruncated>");
            }
            xml.append("</ListBucketResult>");
            byte[] resp = xml.toString().getBytes(UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        }

        private static String stripBucketPrefix(String path, String bucket) {
            String prefix = "/" + bucket + "/";
            if (path.startsWith(prefix)) {
                return path.substring(prefix.length());
            }
            return path.startsWith("/") ? path.substring(1) : path;
        }
    }
}
