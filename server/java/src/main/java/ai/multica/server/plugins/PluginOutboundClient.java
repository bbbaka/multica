package ai.multica.server.plugins;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * Outbound HTTP/MCP transport for plugin hooks and Remote MCP tool discovery.
 * Enforces consented {@code net:<domain>} scopes, SSRF public-IP resolution,
 * redirect refusal, response size caps, and optional {@code MULTICA_PLUGIN_DEV_ORIGINS}
 * / {@code MULTICA_PLUGIN_DEV_CA} overrides.
 */
@Component
public class PluginOutboundClient {
    private static final Logger LOG = LoggerFactory.getLogger(PluginOutboundClient.class);

    public static final int HOOK_MAX_RESPONSE_BYTES = 1 << 20; // 1 MiB
    public static final int MCP_MAX_RESPONSE_BYTES = 4 << 20; // 4 MiB
    public static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    public static final Duration MCP_CALL_TIMEOUT = Duration.ofSeconds(30);
    public static final List<String> SUPPORTED_MCP_PROTOCOLS = List.of("2025-03-26", "2024-11-05");

    private static final ObjectMapper CANONICAL_JSON = JsonMapper.builder()
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
            .build();

    @FunctionalInterface
    public interface DnsResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    @FunctionalInterface
    public interface HttpTransport {
        HttpExchangeResult post(
                URI uri,
                Map<String, String> headers,
                byte[] body,
                Duration timeout,
                int maxResponseBytes,
                boolean useDevTls) throws IOException, InterruptedException;
    }

    public record HttpExchangeResult(int statusCode, Map<String, String> headers, byte[] body) {
        public String header(String name) {
            if (headers == null || name == null) {
                return null;
            }
            for (var e : headers.entrySet()) {
                if (name.equalsIgnoreCase(e.getKey())) {
                    return e.getValue();
                }
            }
            return null;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"name", "description", "input_schema", "schema_digest", "risk"})
    public record RemoteMcpTool(
            @JsonProperty("name") String name,
            @JsonProperty("description") String description,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("input_schema") JsonNode inputSchema,
            @JsonProperty("schema_digest") String schemaDigest,
            @JsonProperty("risk") String risk) {}

    public static final class HookTimeoutException extends RuntimeException {
        public HookTimeoutException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final Environment env;
    private volatile DnsResolver dnsResolver;
    private volatile HttpTransport transport;
    private final HttpClient standardClient;
    private volatile String cachedDevCaPath;
    private volatile HttpClient cachedDevClient;

    @Autowired
    public PluginOutboundClient(Environment env) {
        this.env = env;
        this.standardClient = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(CONNECT_TIMEOUT)
                .build();
        this.dnsResolver = InetAddress::getAllByName;
        this.transport = this::sendJdkPost;
    }

    /**
     * Test hook for deterministic unit/integration testing without live internet egress.
     */
    public void setTransportForTesting(DnsResolver resolver, HttpTransport customTransport) {
        this.dnsResolver = resolver == null ? InetAddress::getAllByName : resolver;
        this.transport = customTransport == null ? this::sendJdkPost : customTransport;
    }

    public void resetTransport() {
        this.dnsResolver = InetAddress::getAllByName;
        this.transport = this::sendJdkPost;
    }

    public URI validateEndpoint(String rawUrl, List<String> allowedNetDomains, boolean allowQueryOnHook) {
        if (allowedNetDomains == null || allowedNetDomains.isEmpty()) {
            throw PluginException.forbidden("this Plugin was granted no net: scope, so it cannot call out");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl == null ? "" : rawUrl.strip());
        } catch (IllegalArgumentException e) {
            throw PluginException.invalid("hook endpoint is not a valid URL");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw PluginException.forbidden("hook endpoint is not allowed");
        }
        String host = stripIpv6Brackets(uri.getHost()).toLowerCase(Locale.ROOT);
        if (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        if (!hostInNetScopes(host, allowedNetDomains)) {
            throw PluginException.forbidden("hook endpoint host is not covered by a net: scope");
        }

        if (isDevOrigin(uri)) {
            return uri;
        }

        if (!"https".equalsIgnoreCase(uri.getScheme())
                || uri.getRawUserInfo() != null
                || uri.getRawFragment() != null
                || (!allowQueryOnHook && uri.getRawQuery() != null && !uri.getRawQuery().isEmpty())) {
            throw PluginException.forbidden("hook endpoint is not allowed");
        }
        if ("localhost".equals(host)
                || host.endsWith(".localhost")
                || host.endsWith(".local")
                || host.endsWith(".internal")) {
            throw PluginException.forbidden("hook endpoint is not allowed");
        }

        InetAddress[] addresses;
        try {
            addresses = dnsResolver.resolve(host);
        } catch (UnknownHostException e) {
            throw PluginException.forbidden("hook endpoint is not allowed");
        }
        if (addresses == null || addresses.length == 0) {
            throw PluginException.forbidden("hook endpoint is not allowed");
        }
        for (InetAddress addr : addresses) {
            if (!isPublicIpAddress(addr)) {
                throw PluginException.forbidden("hook endpoint is not allowed");
            }
        }
        return uri;
    }

    public byte[] postHookJson(
            String rawUrl,
            List<String> allowedNetDomains,
            Map<String, String> headers,
            byte[] payload,
            Duration timeout) {
        URI endpoint = validateEndpoint(rawUrl, allowedNetDomains, true);
        boolean devOrigin = isDevOrigin(endpoint);
        HttpExchangeResult resp;
        try {
            resp = transport.post(endpoint, headers, payload, timeout, HOOK_MAX_RESPONSE_BYTES, devOrigin);
        } catch (HttpTimeoutException e) {
            throw new HookTimeoutException("hook endpoint timed out", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PluginException.unavailable("hook endpoint did not answer", e);
        } catch (IOException e) {
            throw PluginException.unavailable("hook endpoint did not answer", e);
        }

        if (resp.statusCode() >= 300 && resp.statusCode() < 400) {
            throw PluginException.unavailable("hook endpoints must not redirect");
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw PluginException.unavailable("hook endpoint returned " + resp.statusCode());
        }
        byte[] body = resp.body();
        if (body == null || new String(body, StandardCharsets.UTF_8).isBlank()) {
            return null;
        }
        try {
            CANONICAL_JSON.readTree(body);
        } catch (IOException e) {
            throw PluginException.invalid("hook endpoint returned a non-JSON body");
        }
        return body;
    }

    /**
     * Discovers remote MCP tools via Streamable HTTP (JSON or SSE), returning tools
     * sorted by name with canonical SHA-256 input schema digests.
     */
    public List<RemoteMcpTool> discoverMcpTools(
            String rawEndpoint, List<String> allowedNetDomains, Map<String, String> authHeaders) {
        if (allowedNetDomains == null || allowedNetDomains.isEmpty()) {
            throw PluginException.forbidden(
                    "this Plugin was granted no net: scope, so it cannot reach an MCP server");
        }
        URI endpoint;
        try {
            endpoint = validateEndpoint(rawEndpoint, allowedNetDomains, false);
        } catch (PluginException e) {
            throw PluginException.unavailable("could not reach the Plugin's MCP server", e);
        }
        boolean devOrigin = isDevOrigin(endpoint);

        try {
            // 1. initialize
            Map<String, Object> initPayload = Map.of(
                    "jsonrpc", "2.0",
                    "id", 1,
                    "method", "initialize",
                    "params", Map.of(
                            "protocolVersion", SUPPORTED_MCP_PROTOCOLS.getFirst(),
                            "capabilities", Map.of(),
                            "clientInfo", Map.of("name", "multica-plugin-review", "version", "1")));
            RpcCallOutcome initOut = mcpRpcCall(endpoint, authHeaders, "", initPayload, 1, devOrigin);
            String negotiated = initOut.result().path("protocolVersion").asText("");
            if (!SUPPORTED_MCP_PROTOCOLS.contains(negotiated)) {
                throw PluginException.unavailable(
                        "could not reach the Plugin's MCP server: unsupported protocol version " + negotiated);
            }
            String sessionId = initOut.sessionId() == null ? "" : initOut.sessionId();

            // 2. notifications/initialized
            mcpRpcNotify(
                    endpoint,
                    authHeaders,
                    sessionId,
                    Map.of("jsonrpc", "2.0", "method", "notifications/initialized", "params", Map.of()),
                    devOrigin);

            // 3. tools/list
            RpcCallOutcome toolsOut = mcpRpcCall(
                    endpoint,
                    authHeaders,
                    sessionId,
                    Map.of("jsonrpc", "2.0", "id", 2, "method", "tools/list", "params", Map.of()),
                    2,
                    devOrigin);
            JsonNode toolsArr = toolsOut.result().get("tools");
            if (toolsArr == null || !toolsArr.isArray()) {
                throw PluginException.unavailable("could not reach the Plugin's MCP server");
            }
            List<RemoteMcpTool> tools = new ArrayList<>(toolsArr.size());
            Set<String> seen = new LinkedHashSet<>();
            for (JsonNode item : toolsArr) {
                String name = item.path("name").asText("").strip();
                if (name.isEmpty() || !seen.add(name)) {
                    throw PluginException.unavailable("could not reach the Plugin's MCP server");
                }
                String desc = item.has("description") && item.get("description").isTextual()
                        ? item.get("description").asText()
                        : null;
                JsonNode rawSchema = item.get("inputSchema");
                JsonNode canonicalNode = canonicalSchemaNode(rawSchema);
                byte[] canonicalBytes = CANONICAL_JSON.writeValueAsBytes(canonicalNode);
                String digest = "sha256:" + PluginCrypto.sha256Hex(canonicalBytes);
                tools.add(new RemoteMcpTool(name, desc, canonicalNode, digest, null));
            }
            tools.sort(Comparator.comparing(RemoteMcpTool::name));
            return List.copyOf(tools);
        } catch (PluginException e) {
            throw e;
        } catch (Exception e) {
            throw PluginException.unavailable("could not reach the Plugin's MCP server", e);
        }
    }

    private record RpcCallOutcome(JsonNode result, String sessionId) {}

    private RpcCallOutcome mcpRpcCall(
            URI endpoint,
            Map<String, String> authHeaders,
            String sessionId,
            Map<String, Object> payload,
            int requestId,
            boolean devOrigin) throws IOException, InterruptedException {
        Map<String, String> headers = new LinkedHashMap<>();
        if (authHeaders != null) {
            headers.putAll(authHeaders);
        }
        headers.put("Content-Type", "application/json");
        headers.put("Accept", "application/json, text/event-stream");
        if (sessionId != null && !sessionId.isEmpty()) {
            headers.put("Mcp-Session-Id", sessionId);
        }
        byte[] bodyBytes = CANONICAL_JSON.writeValueAsBytes(payload);
        HttpExchangeResult resp = transport.post(
                endpoint, headers, bodyBytes, MCP_CALL_TIMEOUT, MCP_MAX_RESPONSE_BYTES, devOrigin);
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IOException("remote MCP returned HTTP " + resp.statusCode());
        }
        String ct = resp.header("Content-Type");
        JsonNode msg;
        if (ct != null && ct.strip().toLowerCase(Locale.ROOT).startsWith("text/event-stream")) {
            msg = parseSseJsonRpcResponse(resp.body(), requestId);
        } else {
            msg = CANONICAL_JSON.readTree(resp.body());
        }
        if (msg == null || !msg.isObject()) {
            throw new IOException("invalid JSON-RPC response");
        }
        if (msg.has("error") && !msg.get("error").isNull()) {
            throw new IOException("remote MCP error: " + msg.get("error"));
        }
        return new RpcCallOutcome(msg.path("result"), resp.header("Mcp-Session-Id"));
    }

    private void mcpRpcNotify(
            URI endpoint,
            Map<String, String> authHeaders,
            String sessionId,
            Map<String, Object> payload,
            boolean devOrigin) throws IOException, InterruptedException {
        Map<String, String> headers = new LinkedHashMap<>();
        if (authHeaders != null) {
            headers.putAll(authHeaders);
        }
        headers.put("Content-Type", "application/json");
        headers.put("Accept", "application/json, text/event-stream");
        if (sessionId != null && !sessionId.isEmpty()) {
            headers.put("Mcp-Session-Id", sessionId);
        }
        byte[] bodyBytes = CANONICAL_JSON.writeValueAsBytes(payload);
        HttpExchangeResult resp = transport.post(
                endpoint, headers, bodyBytes, MCP_CALL_TIMEOUT, MCP_MAX_RESPONSE_BYTES, devOrigin);
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IOException("remote MCP returned HTTP " + resp.statusCode());
        }
    }

    private static JsonNode parseSseJsonRpcResponse(byte[] raw, int expectedId) throws IOException {
        BufferedReader reader = new BufferedReader(
                new InputStreamReader(new ByteArrayInputStream(raw), StandardCharsets.UTF_8));
        String eventType = "";
        List<String> dataLines = new ArrayList<>();
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.isEmpty()) {
                JsonNode match = tryMatchSseEvent(eventType, dataLines, expectedId);
                eventType = "";
                dataLines.clear();
                if (match != null) {
                    return match;
                }
                continue;
            }
            if (line.startsWith(":")) {
                continue;
            }
            int colon = line.indexOf(':');
            String field = colon >= 0 ? line.substring(0, colon) : line;
            String value = colon >= 0 ? line.substring(colon + 1) : "";
            if (value.startsWith(" ")) {
                value = value.substring(1);
            }
            if ("event".equals(field)) {
                eventType = value;
            } else if ("data".equals(field)) {
                dataLines.add(value);
            }
        }
        JsonNode tail = tryMatchSseEvent(eventType, dataLines, expectedId);
        if (tail != null) {
            return tail;
        }
        throw new IOException("remote MCP SSE response contained no matching JSON-RPC response");
    }

    private static JsonNode tryMatchSseEvent(String eventType, List<String> dataLines, int expectedId)
            throws IOException {
        if (dataLines.isEmpty() || (!eventType.isEmpty() && !"message".equals(eventType))) {
            return null;
        }
        String joined = String.join("\n", dataLines).strip();
        if (joined.isEmpty()) {
            return null;
        }
        JsonNode parsed = CANONICAL_JSON.readTree(joined);
        if (parsed.isArray()) {
            for (JsonNode item : parsed) {
                if (matchesRpcId(item, expectedId)) {
                    return item;
                }
            }
            return null;
        }
        return matchesRpcId(parsed, expectedId) ? parsed : null;
    }

    private static boolean matchesRpcId(JsonNode msg, int expectedId) {
        if (msg == null || !msg.isObject()) {
            return false;
        }
        if (msg.has("method") && !msg.path("method").asText("").isEmpty()) {
            return false;
        }
        if (!msg.has("result") && !msg.has("error")) {
            return false;
        }
        JsonNode id = msg.get("id");
        if (id == null || id.isNull()) {
            return msg.has("error");
        }
        return id.isIntegralNumber() && id.intValue() == expectedId;
    }

    private static JsonNode canonicalSchemaNode(JsonNode raw) throws IOException {
        if (raw == null || raw.isNull()) {
            return CANONICAL_JSON.readTree("{\"type\":\"object\"}");
        }
        Object normalized = CANONICAL_JSON.treeToValue(raw, Object.class);
        byte[] bytes = CANONICAL_JSON.writeValueAsBytes(normalized);
        return CANONICAL_JSON.readTree(bytes);
    }

    private boolean isDevOrigin(URI endpoint) {
        List<String> devOrigins = parseDevOrigins();
        if (devOrigins.isEmpty() || endpoint == null || endpoint.getHost() == null || endpoint.getScheme() == null) {
            return false;
        }
        String authority = endpoint.getRawAuthority();
        String origin = endpoint.getScheme().toLowerCase(Locale.ROOT) + "://" + authority;
        for (String allowed : devOrigins) {
            if (origin.equalsIgnoreCase(allowed)) {
                return true;
            }
        }
        return false;
    }

    public List<String> parseDevOrigins() {
        String raw = prop("MULTICA_PLUGIN_DEV_ORIGINS");
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (String part : raw.split(",")) {
            String candidate = part.strip().replaceFirst("/+$", "");
            if (candidate.isEmpty()) {
                continue;
            }
            try {
                URI parsed = URI.create(candidate);
                if (parsed.getHost() == null
                        || parsed.getHost().isEmpty()
                        || (parsed.getPath() != null && !parsed.getPath().isEmpty())
                        || parsed.getRawQuery() != null
                        || parsed.getRawFragment() != null
                        || (!"http".equalsIgnoreCase(parsed.getScheme())
                                && !"https".equalsIgnoreCase(parsed.getScheme()))) {
                    continue;
                }
                out.add(parsed.getScheme().toLowerCase(Locale.ROOT) + "://" + parsed.getRawAuthority());
            } catch (IllegalArgumentException ignored) {
                // Skip invalid entries.
            }
        }
        return out;
    }

    private String prop(String key) {
        String v = env != null ? env.getProperty(key) : null;
        return v != null ? v : System.getenv(key);
    }

    private HttpExchangeResult sendJdkPost(
            URI uri,
            Map<String, String> headers,
            byte[] body,
            Duration timeout,
            int maxResponseBytes,
            boolean useDevTls) throws IOException, InterruptedException {
        HttpClient client = useDevTls ? resolveDevHttpClient() : standardClient;
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body == null ? new byte[0] : body));
        if (headers != null) {
            for (var e : headers.entrySet()) {
                builder.header(e.getKey(), e.getValue());
            }
        }
        HttpResponse<InputStream> response = client.send(
                builder.build(), HttpResponse.BodyHandlers.ofInputStream());
        byte[] respBody;
        try (InputStream in = response.body()) {
            respBody = readBounded(in, maxResponseBytes);
        }
        Map<String, String> flatHeaders = new LinkedHashMap<>();
        response.headers().map().forEach((k, v) -> {
            if (v != null && !v.isEmpty()) {
                flatHeaders.put(k, v.getFirst());
            }
        });
        return new HttpExchangeResult(response.statusCode(), flatHeaders, respBody);
    }

    private synchronized HttpClient resolveDevHttpClient() {
        String caPath = prop("MULTICA_PLUGIN_DEV_CA");
        if (caPath == null || caPath.isBlank()) {
            return standardClient;
        }
        String cleanPath = caPath.strip();
        if (cleanPath.equals(cachedDevCaPath) && cachedDevClient != null) {
            return cachedDevClient;
        }
        try (InputStream in = Files.newInputStream(Path.of(cleanPath))) {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certs = cf.generateCertificates(in);
            if (certs.isEmpty()) {
                return standardClient;
            }
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int idx = 0;
            for (Certificate cert : certs) {
                ks.setCertificateEntry("dev-ca-" + (idx++), cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext ssl = SSLContext.getInstance("TLS");
            ssl.init(null, tmf.getTrustManagers(), null);
            cachedDevCaPath = cleanPath;
            cachedDevClient = HttpClient.newBuilder()
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .connectTimeout(CONNECT_TIMEOUT)
                    .sslContext(ssl)
                    .build();
            return cachedDevClient;
        } catch (IOException | GeneralSecurityException e) {
            LOG.warn("plugins: MULTICA_PLUGIN_DEV_CA could not be loaded from {}: {}", cleanPath, e.getMessage());
            return standardClient;
        }
    }

    private static byte[] readBounded(InputStream in, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, 16 * 1024));
        byte[] buf = new byte[8192];
        int total = 0;
        int n;
        while ((n = in.read(buf)) >= 0) {
            total += n;
            if (total > maxBytes) {
                throw new IOException("response exceeds " + maxBytes + " byte limit");
            }
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    private static boolean hostInNetScopes(String host, List<String> domains) {
        for (String d : domains) {
            if (host.equalsIgnoreCase(d)) {
                return true;
            }
        }
        return false;
    }

    private static String stripIpv6Brackets(String host) {
        if (host.length() >= 2 && host.charAt(0) == '[' && host.charAt(host.length() - 1) == ']') {
            return host.substring(1, host.length() - 1);
        }
        return host;
    }

    static boolean isPublicIpAddress(InetAddress address) {
        if (address == null
                || address.isAnyLocalAddress()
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
            if ((b[0] & 0xFE) == 0xFC) {
                return false;
            }
            if ((b[0] & 0xFF) == 0xFE && (b[1] & 0xC0) == 0x80) {
                return false;
            }
            if ((b[0] & 0xFF) == 0x20 && (b[1] & 0xFF) == 0x01
                    && (b[2] & 0xFF) == 0x0D && (b[3] & 0xFF) == 0xB8) {
                return false;
            }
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
                    return isPublicIpv4Bytes(new byte[]{b[12], b[13], b[14], b[15]});
                }
            }
            if ((b[0] & 0xFF) == 0x00 && (b[1] & 0xFF) == 0x64
                    && (b[2] & 0xFF) == 0xFF && (b[3] & 0xFF) == 0x9B
                    && b[4] == 0 && b[5] == 0 && b[6] == 0 && b[7] == 0
                    && b[8] == 0 && b[9] == 0 && b[10] == 0 && b[11] == 0) {
                return isPublicIpv4Bytes(new byte[]{b[12], b[13], b[14], b[15]});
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
        if (b0 == 0 || b0 == 10 || b0 == 127 || b0 >= 224) {
            return false;
        }
        if (b0 == 100 && (b1 & 0xC0) == 64) {
            return false;
        }
        if (b0 == 169 && b1 == 254) {
            return false;
        }
        if (b0 == 172 && (b1 & 0xF0) == 16) {
            return false;
        }
        if (b0 == 192 && b1 == 0 && (b2 == 0 || b2 == 2)) {
            return false;
        }
        if (b0 == 192 && b1 == 168) {
            return false;
        }
        if (b0 == 198 && ((b1 & 0xFE) == 18 || (b1 == 51 && b2 == 100))) {
            return false;
        }
        return !(b0 == 203 && b1 == 0 && b2 == 113);
    }
}
