package ai.multica.server.cloud;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Shared internal HTTP and URL utilities for Multica Cloud clients.
 */
final class CloudUrls {
    static final HttpClient DEFAULT_HTTP_CLIENT = HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

    // Hop-by-hop or restricted JDK HttpClient headers that callers cannot set manually.
    private static final Set<String> RESTRICTED_HEADERS = Set.of(
            "connection", "content-length", "expect", "host", "upgrade");

    // Authoritative identity/auth headers stamped by Cloud clients and never forwarded from callers.
    private static final Set<String> AUTHORITATIVE_HEADERS = Set.of(
            "authorization", "x-user-id", "x-request-id");

    private CloudUrls() {}

    record ParsedBaseUrl(boolean configured, boolean misconfigured, String normalizedRaw, URI uri) {}

    /**
     * Parses MULTICA_CLOUD_URL. Blank disables Cloud. Non-blank requires an absolute
     * http/https URL with a valid host and no userinfo, query, or fragment.
     */
    static ParsedBaseUrl parseBaseUrl(String rawUrl) {
        String stripped = rawUrl == null ? "" : rawUrl.strip();
        if (stripped.isEmpty()) {
            return new ParsedBaseUrl(false, false, "", null);
        }
        String normalized = trimTrailingSlashes(stripped);
        if (normalized.isEmpty()) {
            return new ParsedBaseUrl(true, true, stripped, null);
        }
        try {
            URI uri = new URI(normalized);
            String scheme = uri.getScheme();
            boolean validScheme = "http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme);
            String host = uri.getHost();
            int port = uri.getPort();
            boolean validPort = port == -1 || (port >= 1 && port <= 65535);
            if (!validScheme || host == null || host.isBlank() || !validPort
                    || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null) {
                return new ParsedBaseUrl(true, true, normalized, null);
            }
            return new ParsedBaseUrl(true, false, normalized, uri);
        } catch (URISyntaxException e) {
            return new ParsedBaseUrl(true, true, normalized, null);
        }
    }

    static String trimTrailingSlashes(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        int end = value.length();
        while (end > 0 && value.charAt(end - 1) == '/') {
            end--;
        }
        return value.substring(0, end);
    }

    static boolean isAuthoritativeHeader(String name) {
        return name != null && AUTHORITATIVE_HEADERS.contains(name.toLowerCase(Locale.ROOT));
    }

    static boolean isRestrictedHeader(String name) {
        return name != null && RESTRICTED_HEADERS.contains(name.toLowerCase(Locale.ROOT));
    }

    static boolean isNilUuid(UUID id) {
        return id == null || (id.getMostSignificantBits() == 0L && id.getLeastSignificantBits() == 0L);
    }

    static URI buildTargetUri(URI baseUri, String path, String rawQuery, Map<String, List<String>> query) {
        if (path == null || !path.startsWith("/")) {
            throw new CloudClientException(
                    CloudClientException.Kind.INVALID_REQUEST,
                    "cloud request path must start with /: " + path);
        }
        String basePath = trimTrailingSlashes(baseUri.getRawPath());
        String combinedPath = basePath + path;
        String encodedQuery = (rawQuery != null && !rawQuery.isEmpty()) ? rawQuery : encodeQuery(query);

        StringBuilder raw = new StringBuilder();
        raw.append(baseUri.getScheme()).append("://").append(baseUri.getRawAuthority()).append(combinedPath);
        if (!encodedQuery.isEmpty()) {
            raw.append('?').append(encodedQuery);
        }
        try {
            return new URI(raw.toString());
        } catch (URISyntaxException e) {
            throw new CloudClientException(
                    CloudClientException.Kind.INVALID_REQUEST,
                    "invalid cloud request URI",
                    e);
        }
    }

    static String encodeQuery(Map<String, List<String>> query) {
        if (query == null || query.isEmpty()) {
            return "";
        }
        // Sort keys deterministically like Go's url.Values.Encode().
        TreeMap<String, List<String>> sorted = new TreeMap<>(query);
        StringBuilder out = new StringBuilder();
        for (Map.Entry<String, List<String>> entry : sorted.entrySet()) {
            String key = entry.getKey();
            if (key == null) {
                continue;
            }
            String encodedKey = URLEncoder.encode(key, StandardCharsets.UTF_8);
            List<String> values = entry.getValue();
            if (values == null || values.isEmpty()) {
                continue;
            }
            for (String value : values) {
                if (out.length() > 0) {
                    out.append('&');
                }
                out.append(encodedKey).append('=');
                if (value != null) {
                    out.append(URLEncoder.encode(value, StandardCharsets.UTF_8));
                }
            }
        }
        return out.toString();
    }

    static void setServiceAuth(HttpRequest.Builder builder, String serviceToken) {
        if (serviceToken != null && !serviceToken.isEmpty()) {
            builder.setHeader("Authorization", "Bearer " + serviceToken);
        }
    }

    record RawHttpResult(int statusCode, Map<String, List<String>> headers, byte[] body, boolean bodyTooLarge) {}

    /**
     * Sends an HTTP request and reads up to {@code maxBodyBytes} bytes under an overall
     * wall-clock {@code timeout} covering connection setup, response headers, and body streaming.
     *
     * @param readNon2xxBody if false and statusCode != 200, closes body immediately and returns empty bytes
     */
    static RawHttpResult sendBounded(
            HttpClient httpClient,
            HttpRequest request,
            Duration timeout,
            int maxBodyBytes,
            boolean onlyRead200Body) {
        long timeoutNanos = Math.max(1L, timeout.toNanos());
        long deadlineNanos = System.nanoTime() + timeoutNanos;
        CompletableFuture<HttpResponse<InputStream>> future =
                httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());

        HttpResponse<InputStream> response;
        try {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                future.cancel(true);
                throw new CloudClientException(CloudClientException.Kind.TIMEOUT, "cloud request timed out");
            }
            response = future.get(remainingNanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new CloudClientException(CloudClientException.Kind.TIMEOUT, "cloud request timed out", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            throw new CloudClientException(CloudClientException.Kind.NETWORK, "cloud request interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (isTimeoutThrowable(cause)) {
                throw new CloudClientException(CloudClientException.Kind.TIMEOUT, "cloud request timed out", cause);
            }
            throw new CloudClientException(CloudClientException.Kind.NETWORK, "cloud request failed", cause);
        }

        InputStream in = response.body();
        if (onlyRead200Body && response.statusCode() != 200) {
            try {
                in.close();
            } catch (IOException ignored) {
            }
            return new RawHttpResult(response.statusCode(), response.headers().map(), new byte[0], false);
        }

        long bodyRemainingNanos = deadlineNanos - System.nanoTime();
        if (bodyRemainingNanos <= 0L) {
            try {
                in.close();
            } catch (IOException ignored) {
            }
            throw new CloudClientException(CloudClientException.Kind.TIMEOUT, "cloud response read timed out");
        }

        AtomicBoolean done = new AtomicBoolean(false);
        AtomicBoolean timedOut = new AtomicBoolean(false);
        CompletableFuture<Void> timer = new CompletableFuture<>();
        timer.orTimeout(bodyRemainingNanos, TimeUnit.NANOSECONDS).exceptionally(ex -> {
            if (done.compareAndSet(false, true)) {
                timedOut.set(true);
                try {
                    in.close();
                } catch (IOException ignored) {
                }
            }
            return null;
        });

        try (in) {
            int limitPlusOne = maxBodyBytes + 1;
            byte[] buffer = new byte[Math.min(8192, limitPlusOne)];
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(4096, limitPlusOne));
            int total = 0;
            int read;
            while (total < limitPlusOne
                    && (read = in.read(buffer, 0, Math.min(buffer.length, limitPlusOne - total))) != -1) {
                if (timedOut.get()) {
                    throw new CloudClientException(CloudClientException.Kind.TIMEOUT, "cloud response read timed out");
                }
                out.write(buffer, 0, read);
                total += read;
            }
            if (!done.compareAndSet(false, true) && timedOut.get()) {
                throw new CloudClientException(CloudClientException.Kind.TIMEOUT, "cloud response read timed out");
            }
            timer.complete(null);
            if (total > maxBodyBytes) {
                return new RawHttpResult(response.statusCode(), response.headers().map(), new byte[0], true);
            }
            return new RawHttpResult(response.statusCode(), response.headers().map(), out.toByteArray(), false);
        } catch (IOException e) {
            done.set(true);
            timer.complete(null);
            if (timedOut.get() || isTimeoutThrowable(e)) {
                throw new CloudClientException(CloudClientException.Kind.TIMEOUT, "cloud response read timed out", e);
            }
            throw new CloudClientException(CloudClientException.Kind.NETWORK, "cloud response read failed", e);
        }
    }

    private static boolean isTimeoutThrowable(Throwable t) {
        Throwable cursor = t;
        while (cursor != null) {
            if (cursor instanceof HttpTimeoutException
                    || cursor instanceof SocketTimeoutException
                    || cursor instanceof TimeoutException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }
}
