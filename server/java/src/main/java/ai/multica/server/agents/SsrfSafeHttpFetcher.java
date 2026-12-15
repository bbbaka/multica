package ai.multica.server.agents;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Outbound HTTPS fetcher for skill imports and refreshes with strict SSRF public-IP validation,
 * manual per-hop redirect validation (never following redirects to non-HTTPS or private IPs),
 * streaming byte caps, and overall import deadline enforcement.
 */
@Component
class SsrfSafeHttpFetcher {
    static final int MAX_REDIRECTS = 5;
    static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(15);
    static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30);
    static final Duration DEFAULT_IMPORT_TIMEOUT = Duration.ofSeconds(45);

    @FunctionalInterface
    interface DnsResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    @FunctionalInterface
    interface Transport {
        FetchedResponse send(URI uri, Map<String, String> headers, Duration timeout, int maxBytes)
                throws IOException, InterruptedException;
    }

    record FetchedResponse(int statusCode, Map<String, String> headers, byte[] body) {
        String header(String name) {
            if (headers == null || name == null) {
                return null;
            }
            for (var entry : headers.entrySet()) {
                if (name.equalsIgnoreCase(entry.getKey())) {
                    return entry.getValue();
                }
            }
            return null;
        }
    }

    static final class SsrfBlockedException extends RuntimeException {
        SsrfBlockedException(String message) {
            super(message);
        }
    }

    static final class ImportCapExceededException extends RuntimeException {
        ImportCapExceededException(String message) {
            super(message);
        }
    }

    static final class ImportTimeoutException extends RuntimeException {
        ImportTimeoutException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    static final class ImportSourceUnavailableException extends RuntimeException {
        ImportSourceUnavailableException(String message) {
            super(message);
        }
    }

    static final class ImportInputException extends RuntimeException {
        ImportInputException(String message) {
            super(message);
        }
    }

    private final DnsResolver dnsResolver;
    private final Transport transport;

    @Autowired
    SsrfSafeHttpFetcher() {
        HttpClient client = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(DEFAULT_CONNECT_TIMEOUT)
                .build();
        this.dnsResolver = InetAddress::getAllByName;
        this.transport = (uri, headers, timeout, maxBytes) -> sendWithHttpClient(client, uri, headers, timeout, maxBytes);
    }

    SsrfSafeHttpFetcher(DnsResolver dnsResolver, Transport transport) {
        this.dnsResolver = dnsResolver == null ? InetAddress::getAllByName : dnsResolver;
        this.transport = transport;
    }

    DnsResolver dnsResolver() {
        return dnsResolver;
    }

    FetchedResponse get(URI initialUri, Map<String, String> headers, int maxBytes, Instant deadline)
            throws IOException {
        URI currentUri = initialUri;
        Map<String, String> currentHeaders = headers == null ? Map.of() : new LinkedHashMap<>(headers);

        for (int hop = 0; hop <= MAX_REDIRECTS; hop++) {
            validatePublicHttpsUri(currentUri, dnsResolver);

            Duration remaining = remainingTimeout(deadline);
            FetchedResponse resp;
            try {
                resp = transport.send(currentUri, currentHeaders, remaining, maxBytes);
            } catch (HttpTimeoutException e) {
                throw new ImportTimeoutException(
                        "skill import timed out fetching source files; the skill may be too large or the source too slow",
                        e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while fetching skill source", e);
            }

            if (isRedirect(resp.statusCode())) {
                if (hop == MAX_REDIRECTS) {
                    throw new IOException("too many redirects fetching skill source");
                }
                String location = resp.header("location");
                if (location == null || location.isBlank()) {
                    throw new IOException("redirect response missing Location header");
                }
                URI nextUri;
                try {
                    nextUri = currentUri.resolve(location.strip());
                } catch (IllegalArgumentException e) {
                    throw new SsrfBlockedException("invalid redirect URL");
                }
                // Validate redirect target scheme and resolved IPs before following.
                validatePublicHttpsUri(nextUri, dnsResolver);
                if (!sameAuthority(currentUri, nextUri) && !currentHeaders.isEmpty()) {
                    Map<String, String> stripped = new LinkedHashMap<>(currentHeaders);
                    stripped.entrySet().removeIf(e -> "authorization".equalsIgnoreCase(e.getKey()));
                    currentHeaders = stripped;
                }
                currentUri = nextUri;
                continue;
            }
            return resp;
        }
        throw new IOException("too many redirects fetching skill source");
    }

    static void validatePublicHttpsUri(URI uri, DnsResolver resolver) {
        if (uri == null) {
            throw new SsrfBlockedException("empty URL");
        }
        String scheme = uri.getScheme();
        if (!"https".equalsIgnoreCase(scheme)) {
            throw new SsrfBlockedException("only HTTPS URLs are allowed");
        }
        if (uri.getRawUserInfo() != null) {
            throw new SsrfBlockedException("URL credentials are not allowed");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new SsrfBlockedException("URL host is required");
        }
        String normalizedHost = stripIpv6Brackets(host).toLowerCase(Locale.ROOT);
        if (normalizedHost.endsWith(".")) {
            normalizedHost = normalizedHost.substring(0, normalizedHost.length() - 1);
        }
        if (normalizedHost.isEmpty()
                || "localhost".equals(normalizedHost)
                || normalizedHost.endsWith(".localhost")
                || normalizedHost.endsWith(".local")
                || normalizedHost.endsWith(".internal")) {
            throw new SsrfBlockedException("private or local host is not allowed: " + host);
        }

        InetAddress[] addresses;
        try {
            addresses = resolver.resolve(normalizedHost);
        } catch (UnknownHostException e) {
            throw new SsrfBlockedException("unable to resolve host: " + host);
        }
        if (addresses == null || addresses.length == 0) {
            throw new SsrfBlockedException("unable to resolve host: " + host);
        }
        for (InetAddress address : addresses) {
            if (!isPublicIpAddress(address)) {
                throw new SsrfBlockedException("non-public IP address is not allowed for host: " + host);
            }
        }
    }

    static boolean isPublicIpAddress(InetAddress address) {
        if (address == null) {
            return false;
        }
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return false;
        }
        if (address instanceof Inet4Address ipv4) {
            return isPublicIpv4Bytes(ipv4.getAddress());
        }
        if (address instanceof Inet6Address ipv6) {
            byte[] b = ipv6.getAddress();
            if (b.length != 16) {
                return false;
            }
            // Unique Local Address fc00::/7
            if ((b[0] & 0xFE) == 0xFC) {
                return false;
            }
            // Link-local fe80::/10
            if ((b[0] & 0xFF) == 0xFE && (b[1] & 0xC0) == 0x80) {
                return false;
            }
            // Documentation 2001:db8::/32
            if ((b[0] & 0xFF) == 0x20 && (b[1] & 0xFF) == 0x01
                    && (b[2] & 0xFF) == 0x0D && (b[3] & 0xFF) == 0xB8) {
                return false;
            }
            // IPv4-mapped (::ffff:a.b.c.d) or IPv4-compatible (::a.b.c.d)
            boolean zeroPrefix10 = true;
            for (int i = 0; i < 10; i++) {
                if (b[i] != 0) {
                    zeroPrefix10 = false;
                    break;
                }
            }
            if (zeroPrefix10) {
                boolean mapped = (b[10] == (byte) 0xFF && b[11] == (byte) 0xFF);
                boolean compat = (b[10] == 0 && b[11] == 0);
                if (mapped || compat) {
                    byte[] v4 = new byte[]{b[12], b[13], b[14], b[15]};
                    return isPublicIpv4Bytes(v4);
                }
            }
            // NAT64 well-known prefix 64:ff9b::/96 embedding an IPv4 target
            if ((b[0] & 0xFF) == 0x00 && (b[1] & 0xFF) == 0x64
                    && (b[2] & 0xFF) == 0xFF && (b[3] & 0xFF) == 0x9B
                    && b[4] == 0 && b[5] == 0 && b[6] == 0 && b[7] == 0
                    && b[8] == 0 && b[9] == 0 && b[10] == 0 && b[11] == 0) {
                byte[] v4 = new byte[]{b[12], b[13], b[14], b[15]};
                return isPublicIpv4Bytes(v4);
            }
            return true;
        }
        return false;
    }

    private static boolean isPublicIpv4Bytes(byte[] b) {
        if (b == null || b.length != 4) {
            return false;
        }
        int b0 = b[0] & 0xFF;
        int b1 = b[1] & 0xFF;
        int b2 = b[2] & 0xFF;
        // 0.0.0.0/8 ("this" network / unspecified)
        if (b0 == 0) {
            return false;
        }
        // 10.0.0.0/8 RFC1918
        if (b0 == 10) {
            return false;
        }
        // 100.64.0.0/10 Carrier-Grade NAT (RFC6598)
        if (b0 == 100 && (b1 & 0xC0) == 64) {
            return false;
        }
        // 127.0.0.0/8 Loopback
        if (b0 == 127) {
            return false;
        }
        // 169.254.0.0/16 Link-local / Cloud IMDS
        if (b0 == 169 && b1 == 254) {
            return false;
        }
        // 172.16.0.0/12 RFC1918
        if (b0 == 172 && (b1 & 0xF0) == 16) {
            return false;
        }
        // 192.0.0.0/24 IETF protocol assignments & 192.0.2.0/24 TEST-NET-1
        if (b0 == 192 && b1 == 0 && (b2 == 0 || b2 == 2)) {
            return false;
        }
        // 192.168.0.0/16 RFC1918
        if (b0 == 192 && b1 == 168) {
            return false;
        }
        // 198.18.0.0/15 Benchmark testing & 198.51.100.0/24 TEST-NET-2
        if (b0 == 198 && ((b1 & 0xFE) == 18 || (b1 == 51 && b2 == 100))) {
            return false;
        }
        // 203.0.113.0/24 TEST-NET-3
        if (b0 == 203 && b1 == 0 && b2 == 113) {
            return false;
        }
        // 224.0.0.0/4 Multicast & 240.0.0.0/4 Reserved / Broadcast
        if (b0 >= 224) {
            return false;
        }
        return true;
    }

    private static String stripIpv6Brackets(String host) {
        if (host.length() >= 2 && host.charAt(0) == '[' && host.charAt(host.length() - 1) == ']') {
            return host.substring(1, host.length() - 1);
        }
        return host;
    }

    private static boolean isRedirect(int status) {
        return status == 301 || status == 302 || status == 303 || status == 307 || status == 308;
    }

    private static boolean sameAuthority(URI a, URI b) {
        int portA = a.getPort() < 0 ? 443 : a.getPort();
        int portB = b.getPort() < 0 ? 443 : b.getPort();
        return portA == portB
                && a.getHost() != null
                && a.getHost().equalsIgnoreCase(b.getHost())
                && "https".equalsIgnoreCase(b.getScheme());
    }

    private static Duration remainingTimeout(Instant deadline) {
        if (deadline == null) {
            return DEFAULT_REQUEST_TIMEOUT;
        }
        Duration left = Duration.between(Instant.now(), deadline);
        if (left.isZero() || left.isNegative()) {
            throw new ImportTimeoutException(
                    "skill import timed out fetching source files; the skill may be too large or the source too slow",
                    null);
        }
        return left.compareTo(DEFAULT_REQUEST_TIMEOUT) < 0 ? left : DEFAULT_REQUEST_TIMEOUT;
    }

    private static FetchedResponse sendWithHttpClient(
            HttpClient client,
            URI uri,
            Map<String, String> headers,
            Duration timeout,
            int maxBytes) throws IOException, InterruptedException {
        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .GET();
        if (headers != null) {
            for (var entry : headers.entrySet()) {
                reqBuilder.header(entry.getKey(), entry.getValue());
            }
        }
        HttpResponse<InputStream> resp = client.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofInputStream());
        byte[] body;
        try (InputStream in = resp.body()) {
            body = readBounded(in, maxBytes);
        }
        Map<String, String> flatHeaders = new LinkedHashMap<>();
        resp.headers().map().forEach((k, v) -> {
            if (v != null && !v.isEmpty()) {
                flatHeaders.put(k, v.getFirst());
            }
        });
        return new FetchedResponse(resp.statusCode(), flatHeaders, body);
    }

    static byte[] readBounded(InputStream in, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, 16 * 1024));
        byte[] buf = new byte[8192];
        int total = 0;
        int n;
        while ((n = in.read(buf)) >= 0) {
            total += n;
            if (total > maxBytes) {
                throw new ImportCapExceededException("file exceeds " + maxBytes + " byte limit");
            }
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }
}
