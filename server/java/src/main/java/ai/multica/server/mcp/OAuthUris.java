package ai.multica.server.mcp;

import static ai.multica.server.mcp.OAuthInput.clean;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.mcp.OAuthInput.Invalid;
import io.netty.util.NetUtil;
import jakarta.servlet.http.HttpServletRequest;
import java.net.InetAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

final class OAuthUris {
    private static final Set<String> DENIED = Set.of("javascript", "data", "file", "vbscript", "blob", "about",
            "ftp", "mailto", "tel");
    private static final Pattern WORKSPACE_PATH = Pattern.compile("(?:/api)?/w/([^/]+)/mcp");

    private OAuthUris() {}

    static List<String> redirects(List<String> raw) {
        if (raw == null || raw.isEmpty()) throw redirect("redirect_uris must contain at least one URI");
        if (raw.size() > 10) throw redirect("redirect_uris cannot exceed 10 entries");
        var unique = new LinkedHashSet<String>();
        for (String item : raw) {
            String value = clean(item);
            if (value.isEmpty()) throw redirect("redirect_uris contains an empty URI");
            URI uri;
            try {
                uri = URI.create(value);
            } catch (IllegalArgumentException e) {
                throw redirect("invalid redirect_uri \"" + value + "\"");
            }
            if (uri.getFragment() != null && !uri.getFragment().isEmpty()) {
                throw redirect("redirect_uri must not contain a fragment");
            }
            String scheme = clean(uri.getScheme()).toLowerCase(Locale.ROOT);
            String host = clean(uri.getHost()).toLowerCase(Locale.ROOT);
            switch (scheme) {
                case "https" -> {
                    if (host.isEmpty()) throw redirect("https redirect_uri must have a host");
                    if (privateAddress(host)) throw redirect("https redirect_uri cannot target private or link-local IP addresses");
                }
                case "http" -> {
                    if (!Set.of("localhost", "127.0.0.1", "[::1]").contains(host)) {
                        throw redirect("http redirect_uri is only allowed for loopback hosts (localhost, 127.0.0.1, [::1])");
                    }
                }
                default -> {
                    if (scheme.length() < 2 || scheme.length() > 64 || DENIED.contains(scheme)) {
                        throw redirect("unsupported redirect_uri scheme \"" + scheme + "\"");
                    }
                    if (uri.getRawUserInfo() != null) throw redirect("redirect_uri must not contain userinfo");
                    if (!uri.isOpaque() && host.isEmpty() && clean(uri.getPath()).isEmpty()) {
                        throw redirect("custom scheme redirect_uri must include a host or path");
                    }
                }
            }
            unique.add(value);
        }
        return List.copyOf(unique);
    }

    private static Invalid redirect(String message) {
        return new Invalid("invalid_redirect_uri", message);
    }

    private static boolean privateAddress(String host) {
        byte[] bytes = NetUtil.createByteArrayFromIpAddressString(host);
        if (bytes == null) return false;
        try {
            // Only inspect numeric literals. Registration never resolves a client-supplied hostname.
            InetAddress address = InetAddress.getByAddress(bytes);
            return !address.isLoopbackAddress() && (address.isSiteLocalAddress() || address.isLinkLocalAddress()
                    || address.isMCLinkLocal() || address.isAnyLocalAddress()
                    || (bytes.length == 16 && (bytes[0] & 0xfe) == 0xfc));
        } catch (UnknownHostException e) {
            return true;
        }
    }

    static boolean httpUrl(String raw) {
        try {
            URI uri = URI.create(raw);
            return uri.getHost() != null && ("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static String clientName(String name, String redirect) {
        String text = clean(name);
        if (text.isEmpty()) {
            var uri = URI.create(redirect);
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            text = Set.of("http", "https").contains(scheme) ? uri.getRawAuthority()
                    : Character.toUpperCase(scheme.charAt(0)) + scheme.substring(1);
        }
        return text.codePointCount(0, text.length()) <= 100 ? text : text.substring(0, text.offsetByCodePoints(0, 100));
    }

    static String display(String raw) {
        var uri = URI.create(raw);
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT) + ":";
        if (uri.isOpaque()) return scheme + uri.getRawSchemeSpecificPart().split("[?]", 2)[0];
        String host = uri.getRawAuthority();
        if (host != null) host = host.substring(host.lastIndexOf('@') + 1);
        return scheme + (host == null ? "" : "//" + host) + uri.getPath();
    }

    static String workspaceSlug(String raw, McpOrigins origins, HttpServletRequest request) {
        if (raw.isEmpty()) return "";
        if (!httpUrl(raw)) throw new Invalid("invalid_target", "invalid resource URL");
        URI uri = URI.create(raw);
        String origin = uri.getScheme() + "://" + uri.getRawAuthority();
        if (!origin.equalsIgnoreCase(origins.issuer(request)) && !origin.equalsIgnoreCase(origins.appUrl)
                && !origin.equalsIgnoreCase(McpOrigins.requestOrigin(request))) {
            throw new Invalid("invalid_target", "resource origin does not match this Multica server");
        }
        String path = uri.getPath().replaceFirst("/+$", "");
        if (path.equals("/mcp") || path.equals("/api/mcp")) return "";
        var matcher = WORKSPACE_PATH.matcher(path);
        if (matcher.matches()) return matcher.group(1);
        throw new Invalid("invalid_target", "resource must point to /mcp or /w/{slug}/mcp");
    }

    static String normalize(String raw) {
        if (raw.isBlank()) return "";
        if (!httpUrl(raw)) return McpOrigins.trimUrl(raw);
        var uri = URI.create(raw);
        return (uri.getScheme() + "://" + uri.getRawAuthority()).toLowerCase(Locale.ROOT)
                + uri.getRawPath().replaceFirst("/+$", "") + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
    }

    static String callback(String redirect, String code, String state, String issuer) {
        String base = redirect.split("[?#]", 2)[0];
        var query = new TreeMap<String, List<String>>();
        if (redirect.contains("?")) {
            for (String pair : redirect.substring(redirect.indexOf('?') + 1).split("&")) {
                if (pair.isEmpty()) continue;
                String[] parts = pair.split("=", 2);
                query.computeIfAbsent(URLDecoder.decode(parts[0], UTF_8), ignored -> new ArrayList<>())
                        .add(parts.length == 2 ? URLDecoder.decode(parts[1], UTF_8) : "");
            }
        }
        query.put("code", List.of(code));
        if (state != null && !state.isEmpty()) query.put("state", List.of(state));
        if (!issuer.isEmpty()) query.put("iss", List.of(issuer));
        return base + "?" + query.entrySet().stream().flatMap(entry -> entry.getValue().stream()
                .map(value -> encode(entry.getKey()) + "=" + encode(value))).collect(Collectors.joining("&"));
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, UTF_8).replace("*", "%2A").replace("%7E", "~");
    }
}
