package ai.multica.server.channels;

import ai.multica.server.channels.ChannelProvider.Download;
import io.netty.util.NetUtil;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.util.Timeout;
import org.springframework.http.ContentDisposition;

/** A signed provider URL can point at a different origin. Resolve, validate, and pin each hop. */
final class SignedMediaDownload {
    private record Network(byte[] bytes, int prefix) {
        static Network parse(String value) {
            String[] parts = value.strip().split("/", -1);
            if (parts.length != 2) return null;
            byte[] bytes = NetUtil.createByteArrayFromIpAddressString(parts[0]);
            try {
                int bits = Integer.parseInt(parts[1]);
                return bytes != null && bits >= 0 && bits <= bytes.length * 8 ? new Network(bytes, bits) : null;
            } catch (NumberFormatException ignored) {
                return null;
            }
        }

        boolean contains(byte[] address) {
            if (bytes.length != address.length) return false;
            for (int i = 0; i * 8 < prefix; i++) {
                int mask = 0xff & (0xff << Math.max(0, 8 * i + 8 - prefix));
                if (((bytes[i] ^ address[i]) & mask) != 0) return false;
            }
            return true;
        }
    }

    private static List<Network> networks(String value) {
        return Arrays.stream(value.split("[,\\s]+")).map(Network::parse).filter(Objects::nonNull).toList();
    }

    private static final List<Network> NEVER = networks("""
            0.0.0.0/32 127.0.0.0/8 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 169.254.0.0/16 224.0.0.0/4
            ::/96 ::ffff:0:0/96 fc00::/7 fe80::/10 fec0::/10 ff00::/8 64:ff9b::/96 64:ff9b:1::/48 2002::/16
            """);
    private static final List<Network> RESERVED = networks("""
            0.0.0.0/8 100.64.0.0/10 192.0.0.0/24 192.0.2.0/24 192.88.99.0/24 198.18.0.0/15
            198.51.100.0/24 203.0.113.0/24 240.0.0.0/4 100::/64 100:0:0:1::/64 2001::/23
            2001:db8::/32 3fff::/20 5f00::/16
            """);
    private final Predicate<InetAddress> addressPolicy;
    private final boolean httpsOnly;

    SignedMediaDownload(boolean httpsOnly, String allowedRanges) {
        this(httpsOnly, policy(networks(allowedRanges)));
    }

    SignedMediaDownload(boolean httpsOnly, Predicate<InetAddress> addressPolicy) {
        this.httpsOnly = httpsOnly;
        this.addressPolicy = addressPolicy;
    }

    private static Predicate<InetAddress> policy(List<Network> exceptions) {
        return address -> {
            byte[] bytes = address.getAddress();
            if (NEVER.stream().anyMatch(n -> n.contains(bytes))) return false;
            return RESERVED.stream().noneMatch(n -> n.contains(bytes)) || exceptions.stream().anyMatch(n -> n.contains(bytes));
        };
    }

    boolean allowed(InetAddress address) {
        return addressPolicy.test(address);
    }

    URI target(String raw) throws IOException {
        try {
            URI uri = URI.create(raw);
            if (uri.getHost() == null || uri.getUserInfo() != null || uri.getFragment() != null
                    || uri.getHost().contains("%") || uri.getPort() == 0 || uri.getPort() > 65535
                    || !Set.of("https", "http").contains(uri.getScheme().toLowerCase(Locale.ROOT))) {
                throw new IOException("Invalid channel media URL");
            }
            if (httpsOnly && "http".equalsIgnoreCase(uri.getScheme())) {
                return URI.create("https" + raw.substring(raw.indexOf(':')));
            }
            return uri;
        } catch (RuntimeException ignored) {
            throw new IOException("Invalid channel media URL");
        }
    }

    private DnsResolver pin(String host) throws IOException {
        InetAddress[] addresses = Arrays.stream(InetAddress.getAllByName(host)).filter(this::allowed).toArray(InetAddress[]::new);
        if (addresses.length == 0) throw new IOException("Channel media destination unavailable");
        return new DnsResolver() {
            @Override public InetAddress[] resolve(String name) throws UnknownHostException {
                if (!host.equalsIgnoreCase(name)) throw new UnknownHostException();
                return addresses.clone();
            }
            @Override public String resolveCanonicalHostname(String name) { return host; }
        };
    }

    private record Hop(URI next, Download file) {}

    Download fetch(String raw, int max) throws IOException {
        try {
            URI url = target(raw);
            for (int i = 0; i <= 3; i++) {
                Hop hop = request(url, max);
                if (hop.file() != null) return hop.file();
                url = target(hop.next().toString());
            }
            throw new IOException();
        } catch (IOException | RuntimeException error) {
            // Never propagate a signed query string through exception messages.
            throw new IOException("Channel media download failed");
        }
    }

    private Hop request(URI url, int max) throws IOException {
        var pool = PoolingHttpClientConnectionManagerBuilder.create()
                .setDnsResolver(pin(url.getHost()))
                .setDefaultConnectionConfig(ConnectionConfig.custom().setConnectTimeout(Timeout.ofSeconds(8))
                        .setSocketTimeout(Timeout.ofSeconds(15)).build()).build();
        try (var client = HttpClients.custom().setConnectionManager(pool).disableAutomaticRetries()
                .disableContentCompression().disableCookieManagement().disableRedirectHandling().build()) {
            HttpGet get = new HttpGet(url);
            return client.execute(get, response -> {
                int status = response.getCode();
                if (Set.of(301, 302, 303, 307, 308).contains(status)) {
                    get.cancel();
                    var location = response.getFirstHeader("Location");
                    if (location == null) throw new IOException();
                    URI next = url.resolve(location.getValue());
                    if ("https".equalsIgnoreCase(url.getScheme()) && !"https".equalsIgnoreCase(next.getScheme())) {
                        throw new IOException();
                    }
                    return new Hop(next, null);
                }
                var entity = response.getEntity();
                if (status != 200 || entity == null || entity.getContentLength() > max) {
                    get.cancel();
                    throw new IOException();
                }
                byte[] bytes = entity.getContent().readNBytes(max + 1);
                if (bytes.length == 0 || bytes.length > max) {
                    get.cancel();
                    throw new IOException();
                }
                var disposition = response.getFirstHeader("Content-Disposition");
                String filename = "";
                if (disposition != null) {
                    try {
                        String name = ContentDisposition.parse(disposition.getValue()).getFilename();
                        if (name != null) filename = ProviderHttp.name(name);
                    } catch (IllegalArgumentException ignored) {
                        // A malformed file name does not invalidate the payload.
                    }
                }
                return new Hop(null, new Download(filename, ProviderHttp.mime(entity.getContentType()), bytes));
            });
        }
    }
}
