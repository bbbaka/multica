package ai.multica.server.storage;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;

/**
 * AWS S3 and S3-compatible {@link ObjectStorage} backed by AWS SDK v2 {@link S3Client} and {@link S3Presigner}.
 */
public final class S3ObjectStorage implements ObjectStorage, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(S3ObjectStorage.class);
    private static final List<String> AWS_ENDPOINT_DOMAINS = List.of("amazonaws.com", "amazonaws.com.cn");
    private static final String DEFAULT_REGION = "us-west-2";
    private static final String UPLOAD_CACHE_CONTROL = "max-age=432000,public";
    private static final Duration DEFAULT_PRESIGN_TTL = Duration.ofMinutes(30);
    static final int DELETE_BATCH_SIZE = 1000;

    private final S3Client client;
    private final S3Presigner presigner;
    private final String bucket;
    private final String region;
    private final String cdnDomain;
    private final String endpointUrl;
    private final boolean usePathStyle;
    private final int listPageSize;

    public S3ObjectStorage(
            S3Client client,
            S3Presigner presigner,
            String bucket,
            String region,
            String cdnDomain,
            String endpointUrl,
            boolean usePathStyle) {
        this(client, presigner, bucket, region, cdnDomain, endpointUrl, usePathStyle, DELETE_BATCH_SIZE);
    }

    S3ObjectStorage(
            S3Client client,
            S3Presigner presigner,
            String bucket,
            String region,
            String cdnDomain,
            String endpointUrl,
            boolean usePathStyle,
            int listPageSize) {
        this.client = Objects.requireNonNull(client, "client");
        this.presigner = Objects.requireNonNull(presigner, "presigner");
        this.bucket = Objects.requireNonNull(bucket, "bucket").strip();
        if (this.bucket.isEmpty()) {
            throw new IllegalArgumentException("S3_BUCKET must not be empty");
        }
        if (looksLikeS3Hostname(this.bucket)) {
            LOG.warn("S3_BUCKET looks like a hostname rather than a bucket name: {}", this.bucket);
        }
        String reg = region == null ? "" : region.strip();
        this.region = reg.isEmpty() ? DEFAULT_REGION : reg;
        this.cdnDomain = cdnDomain == null ? "" : cdnDomain.strip();
        this.endpointUrl = endpointUrl == null ? "" : endpointUrl.strip();
        this.usePathStyle = usePathStyle;
        this.listPageSize = listPageSize > 0 ? listPageSize : DELETE_BATCH_SIZE;
    }

    public static S3ObjectStorage fromEnvironment(Environment env) {
        String bucket = env.getProperty("S3_BUCKET", "").strip();
        if (bucket.isEmpty()) {
            throw new IllegalArgumentException("S3_BUCKET is not set");
        }
        String rawRegion = env.getProperty("S3_REGION", "").strip();
        String region = rawRegion.isEmpty() ? DEFAULT_REGION : rawRegion;
        String endpointUrl = env.getProperty("AWS_ENDPOINT_URL", "").strip();
        boolean usePathStyle = parseUsePathStyle(env.getProperty("S3_USE_PATH_STYLE"), endpointUrl);
        String cdnDomain = env.getProperty("CLOUDFRONT_DOMAIN", "").strip();
        String accessKey = env.getProperty("AWS_ACCESS_KEY_ID", "");
        String secretKey = env.getProperty("AWS_SECRET_ACCESS_KEY", "");

        AwsCredentialsProvider credentialsProvider = (!accessKey.isEmpty() && !secretKey.isEmpty())
                ? StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey))
                : DefaultCredentialsProvider.builder().build();

        boolean awsEndpoint = usesAwsEndpoint(endpointUrl);
        S3Configuration serviceConfig = S3Configuration.builder()
                .pathStyleAccessEnabled(usePathStyle)
                .chunkedEncodingEnabled(awsEndpoint)
                .build();

        S3ClientBuilder clientBuilder = S3Client.builder()
                .region(Region.of(region))
                .credentialsProvider(credentialsProvider)
                .serviceConfiguration(serviceConfig);
        if (!awsEndpoint) {
            clientBuilder.requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED);
        }

        S3Presigner.Builder presignerBuilder = S3Presigner.builder()
                .region(Region.of(region))
                .credentialsProvider(credentialsProvider)
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(usePathStyle)
                        .build());

        if (!endpointUrl.isEmpty()) {
            URI override = URI.create(endpointUrl);
            clientBuilder.endpointOverride(override);
            presignerBuilder.endpointOverride(override);
            if (isLoopbackEndpoint(endpointUrl)) {
                SdkHttpClient.Builder<?> directHttp = loopbackDirectHttpClientBuilder();
                if (directHttp != null) {
                    clientBuilder.httpClientBuilder(directHttp);
                }
            }
        }

        LOG.info(
                "S3 storage initialized (bucket={}, region={}, cdnDomain={}, endpointUrl={}, usePathStyle={})",
                bucket,
                region,
                cdnDomain,
                endpointUrl,
                usePathStyle);
        return new S3ObjectStorage(
                clientBuilder.build(),
                presignerBuilder.build(),
                bucket,
                region,
                cdnDomain,
                endpointUrl,
                usePathStyle);
    }

    public String bucket() {
        return bucket;
    }

    public String region() {
        return region;
    }

    public String endpointUrl() {
        return endpointUrl;
    }

    public boolean usePathStyle() {
        return usePathStyle;
    }

    public boolean usesAwsEndpoint() {
        return usesAwsEndpoint(endpointUrl);
    }

    public StorageClass storageClass() {
        return endpointUrl.isEmpty() ? StorageClass.INTELLIGENT_TIERING : StorageClass.STANDARD;
    }

    @Override
    public boolean isLocal() {
        return false;
    }

    @Override
    public String cdnDomain() {
        return cdnDomain;
    }

    @Override
    public String objectUrl(String key) {
        if (!cdnDomain.isEmpty()) {
            return "https://" + cdnDomain + "/" + key;
        }
        if (!endpointUrl.isEmpty()) {
            return customEndpointObjectPrefix(endpointUrl, bucket, usePathStyle) + key;
        }
        if (usePathStyle || bucket.contains(".")) {
            return "https://s3." + region + ".amazonaws.com/" + bucket + "/" + key;
        }
        return "https://" + bucket + ".s3." + region + ".amazonaws.com/" + key;
    }

    @Override
    public String keyFromUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isEmpty()) {
            return "";
        }
        if (!endpointUrl.isEmpty()) {
            String pathPrefix = customEndpointObjectPrefix(endpointUrl, bucket, true);
            if (rawUrl.startsWith(pathPrefix)) {
                return rawUrl.substring(pathPrefix.length());
            }
            String virtualPrefix = customEndpointObjectPrefix(endpointUrl, bucket, false);
            if (rawUrl.startsWith(virtualPrefix)) {
                return rawUrl.substring(virtualPrefix.length());
            }
        }

        List<String> prefixes = new ArrayList<>(4);
        if (!cdnDomain.isEmpty()) {
            prefixes.add("https://" + cdnDomain + "/");
        }
        if (!region.isEmpty()) {
            prefixes.add("https://" + bucket + ".s3." + region + ".amazonaws.com/");
            prefixes.add("https://s3." + region + ".amazonaws.com/" + bucket + "/");
        }
        prefixes.add("https://" + bucket + "/");

        for (String prefix : prefixes) {
            if (rawUrl.startsWith(prefix)) {
                return rawUrl.substring(prefix.length());
            }
        }
        int slash = rawUrl.lastIndexOf('/');
        return slash >= 0 ? rawUrl.substring(slash + 1) : rawUrl;
    }

    @Override
    public String upload(String key, byte[] data, String contentType, String filename) throws IOException {
        if (key == null || key.isEmpty()) {
            throw new IOException("s3 PutObject: empty key");
        }
        Objects.requireNonNull(data, "data");
        String effectiveContentType = (contentType == null || contentType.isEmpty())
                ? "application/octet-stream"
                : contentType;
        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .contentType(effectiveContentType)
                .contentDisposition(ContentDispositions.contentDisposition(effectiveContentType, filename))
                .cacheControl(UPLOAD_CACHE_CONTROL)
                .storageClass(storageClass())
                .build();
        try {
            client.putObject(request, RequestBody.fromBytes(data));
            return objectUrl(key);
        } catch (SdkException e) {
            throw new IOException("s3 PutObject failed for key " + key, e);
        }
    }

    @Override
    public SeekableByteChannel openSeekable(String key) {
        return null;
    }

    @Override
    public InputStream openStream(String key) throws IOException {
        if (key == null || key.isEmpty()) {
            throw new IOException("s3 GetObject: empty key");
        }
        try {
            return client.getObject(GetObjectRequest.builder().bucket(bucket).key(key).build());
        } catch (NoSuchKeyException e) {
            NoSuchFileException missing = new NoSuchFileException(key);
            missing.initCause(e);
            throw missing;
        } catch (S3Exception e) {
            if (e.statusCode() == 404) {
                NoSuchFileException missing = new NoSuchFileException(key);
                missing.initCause(e);
                throw missing;
            }
            throw new IOException("s3 GetObject failed for key " + key, e);
        } catch (SdkException e) {
            throw new IOException("s3 GetObject failed for key " + key, e);
        }
    }

    @Override
    public void deleteObject(String key) throws IOException {
        if (key == null || key.isEmpty()) {
            return;
        }
        try {
            client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(key).build());
        } catch (SdkException e) {
            throw new IOException("s3 DeleteObject failed for key " + key, e);
        }
    }

    @Override
    public void deleteObjects(List<String> keys) throws IOException {
        if (keys == null || keys.isEmpty()) {
            return;
        }
        if (!usesAwsEndpoint()) {
            for (String key : keys) {
                deleteObject(key);
            }
            return;
        }
        List<String> nonEmpty = keys.stream().filter(k -> k != null && !k.isEmpty()).toList();
        for (int start = 0; start < nonEmpty.size(); start += DELETE_BATCH_SIZE) {
            List<String> batch = nonEmpty.subList(start, Math.min(start + DELETE_BATCH_SIZE, nonEmpty.size()));
            List<ObjectIdentifier> ids = batch.stream()
                    .map(k -> ObjectIdentifier.builder().key(k).build())
                    .toList();
            DeleteObjectsRequest request = DeleteObjectsRequest.builder()
                    .bucket(bucket)
                    .delete(Delete.builder().objects(ids).quiet(true).build())
                    .build();
            DeleteObjectsResponse response;
            try {
                response = client.deleteObjects(request);
            } catch (SdkException e) {
                throw new IOException("s3 DeleteObjects failed", e);
            }
            if (response.hasErrors() && !response.errors().isEmpty()) {
                S3Error first = response.errors().getFirst();
                throw new IOException(String.format(
                        Locale.ROOT,
                        "s3 DeleteObjects: %d of %d keys failed, first \"%s\": %s %s",
                        response.errors().size(),
                        batch.size(),
                        first.key(),
                        first.code(),
                        first.message()));
            }
        }
    }

    @Override
    public List<String> listKeys(String prefix) throws IOException {
        List<String> keys = new ArrayList<>();
        forEachKeyPage(prefix == null ? "" : prefix, keys::addAll);
        return keys;
    }

    @Override
    public void deletePrefix(String prefix) throws IOException {
        if (prefix == null || "/".equals(prefix) || !prefix.endsWith("/")) {
            throw new IllegalArgumentException("delete prefix: refusing prefix \"" + prefix + "\"");
        }
        forEachKeyPage(prefix, this::deleteObjects);
    }

    @Override
    public boolean supportsPresign() {
        return true;
    }

    @Override
    public String presignGet(String key, Duration ttl, String responseContentDisposition) throws IOException {
        if (key == null || key.isEmpty()) {
            throw new IOException("s3 PresignGet: empty key");
        }
        Duration effectiveTtl = (ttl == null || ttl.isZero() || ttl.isNegative()) ? DEFAULT_PRESIGN_TTL : ttl;
        GetObjectRequest.Builder getBuilder = GetObjectRequest.builder().bucket(bucket).key(key);
        if (responseContentDisposition != null && !responseContentDisposition.isEmpty()) {
            getBuilder.responseContentDisposition(responseContentDisposition);
        }
        GetObjectPresignRequest presignRequest = GetObjectPresignRequest.builder()
                .signatureDuration(effectiveTtl)
                .getObjectRequest(getBuilder.build())
                .build();
        try {
            return presigner.presignGetObject(presignRequest).url().toExternalForm();
        } catch (SdkException e) {
            throw new IOException("s3 PresignGetObject failed for key " + key, e);
        }
    }

    @Override
    public void close() {
        try {
            presigner.close();
        } finally {
            client.close();
        }
    }

    @FunctionalInterface
    private interface KeyPageConsumer {
        void accept(List<String> pageKeys) throws IOException;
    }

    private void forEachKeyPage(String prefix, KeyPageConsumer consumer) throws IOException {
        String continuationToken = null;
        while (true) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(bucket)
                    .prefix(prefix)
                    .maxKeys(listPageSize)
                    .continuationToken(continuationToken)
                    .build();
            ListObjectsV2Response response;
            try {
                response = client.listObjectsV2(request);
            } catch (SdkException e) {
                throw new IOException("s3 ListObjectsV2 failed for prefix " + prefix, e);
            }
            if (response.hasContents() && !response.contents().isEmpty()) {
                List<String> page = new ArrayList<>(response.contents().size());
                for (S3Object obj : response.contents()) {
                    if (obj.key() != null) {
                        page.add(obj.key());
                    }
                }
                if (!page.isEmpty()) {
                    consumer.accept(page);
                }
            }
            if (!Boolean.TRUE.equals(response.isTruncated())
                    || response.nextContinuationToken() == null
                    || response.nextContinuationToken().isEmpty()) {
                break;
            }
            continuationToken = response.nextContinuationToken();
        }
    }

    static boolean looksLikeS3Hostname(String bucket) {
        return bucket != null && bucket.contains("amazonaws.com");
    }

    static boolean parseUsePathStyle(String rawValue, String endpointUrl) {
        boolean defaultValue = endpointUrl != null && !endpointUrl.isEmpty();
        if (rawValue == null || rawValue.isBlank()) {
            return defaultValue;
        }
        return switch (rawValue.strip().toLowerCase(Locale.ROOT)) {
            case "1", "t", "true", "y", "yes", "on" -> true;
            case "0", "f", "false", "n", "no", "off" -> false;
            default -> {
                LOG.warn("Invalid S3_USE_PATH_STYLE value '{}', falling back to {}", rawValue, defaultValue);
                yield defaultValue;
            }
        };
    }

    static boolean usesAwsEndpoint(String endpointUrl) {
        if (endpointUrl == null || endpointUrl.isEmpty()) {
            return true;
        }
        String host = endpointHostname(endpointUrl);
        if (host.isEmpty()) {
            return false;
        }
        for (String domain : AWS_ENDPOINT_DOMAINS) {
            if (host.equals(domain) || host.endsWith("." + domain)) {
                return true;
            }
        }
        return false;
    }

    static boolean isGcsEndpoint(String endpointUrl) {
        if (endpointUrl == null || endpointUrl.isEmpty()) {
            return false;
        }
        String host = endpointHostname(endpointUrl);
        return "storage.googleapis.com".equals(host) || host.endsWith(".storage.googleapis.com");
    }

    static boolean isLoopbackEndpoint(String endpointUrl) {
        String host = endpointHostname(endpointUrl);
        return "localhost".equals(host)
                || host.endsWith(".localhost")
                || "127.0.0.1".equals(host)
                || "::1".equals(host);
    }

    static SdkHttpClient.Builder<?> loopbackDirectHttpClientBuilder() {
        try {
            Class<?> proxyCfgClass = Class.forName("software.amazon.awssdk.http.apache.ProxyConfiguration");
            Class<?> proxyBuilderIface = Class.forName("software.amazon.awssdk.http.apache.ProxyConfiguration$Builder");
            Object proxyBuilder = proxyCfgClass.getMethod("builder").invoke(null);
            proxyBuilderIface.getMethod("useSystemPropertyValues", Boolean.class).invoke(proxyBuilder, Boolean.FALSE);
            proxyBuilderIface
                    .getMethod("useEnvironmentVariableValues", Boolean.class)
                    .invoke(proxyBuilder, Boolean.FALSE);
            Object proxyCfg = proxyBuilderIface.getMethod("build").invoke(proxyBuilder);

            Class<?> apacheClass = Class.forName("software.amazon.awssdk.http.apache.ApacheHttpClient");
            Class<?> apacheBuilderIface = Class.forName("software.amazon.awssdk.http.apache.ApacheHttpClient$Builder");
            Object httpBuilder = apacheClass.getMethod("builder").invoke(null);
            apacheBuilderIface.getMethod("proxyConfiguration", proxyCfgClass).invoke(httpBuilder, proxyCfg);
            return (SdkHttpClient.Builder<?>) httpBuilder;
        } catch (ReflectiveOperationException e) {
            return null;
        }
    }

    static String endpointHostname(String endpointUrl) {
        if (endpointUrl == null || endpointUrl.isBlank()) {
            return "";
        }
        String candidate = endpointUrl.strip();
        String authority = extractAuthority(candidate);
        if (authority.isEmpty() && !candidate.contains("://")) {
            authority = extractAuthority("https://" + candidate);
        }
        if (authority.isEmpty()) {
            return "";
        }
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            authority = authority.substring(at + 1);
        }
        String host;
        if (authority.startsWith("[")) {
            int close = authority.indexOf(']');
            if (close < 0) {
                return "";
            }
            host = authority.substring(1, close);
        } else {
            int colon = authority.indexOf(':');
            host = colon >= 0 ? authority.substring(0, colon) : authority;
        }
        while (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        return host.toLowerCase(Locale.ROOT);
    }

    private static String extractAuthority(String raw) {
        try {
            URI uri = URI.create(raw);
            return uri.getRawAuthority() == null ? "" : uri.getRawAuthority();
        } catch (IllegalArgumentException e) {
            return "";
        }
    }

    static String customEndpointObjectPrefix(String endpointUrl, String bucket, boolean usePathStyle) {
        String trimmed = stripTrailingSlashes(endpointUrl);
        if (usePathStyle) {
            return trimmed + "/" + bucket + "/";
        }
        try {
            URI uri = URI.create(trimmed);
            String scheme = uri.getScheme();
            String authority = uri.getRawAuthority();
            if (scheme == null || scheme.isEmpty() || authority == null || authority.isEmpty()) {
                return trimmed + "/";
            }
            int at = authority.lastIndexOf('@');
            String hostPort = at >= 0
                    ? authority.substring(0, at + 1) + bucket + "." + authority.substring(at + 1)
                    : bucket + "." + authority;
            String rawPath = uri.getRawPath() == null ? "" : stripTrailingSlashes(uri.getRawPath());
            return scheme.toLowerCase(Locale.ROOT) + "://" + hostPort + rawPath + "/";
        } catch (IllegalArgumentException e) {
            return trimmed + "/";
        }
    }

    private static String stripTrailingSlashes(String s) {
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == '/') {
            end--;
        }
        return s.substring(0, end);
    }
}
