package ai.multica.server.ws;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.reads.ReadContext;
import io.netty.util.NetUtil;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Origin validation, JWT / PAT credential verification, account policy checks, and non-guest
 * workspace membership lookups for client WebSocket connections ({@code GET /ws}).
 */
@Component
public class WsAuthSupport {
    public static final String AUTH_COOKIE_NAME = "multica_auth";

    private static final byte[] MAPPED_V4 = NetUtil.createByteArrayFromIpAddressString("::ffff:0:0");
    private static final Set<String> DISABLED_IDS = Set.of(
            "0c3fa5a91d87016f72e24d74c6c0eab322dd571c1ba05bcb62468eccbefa2aad",
            "e5b2898535165f97d17024c97ef3b6a7da6e7ebacd3e8509d09cdab312eb54d8");
    private static final Set<String> DISABLED_EMAILS = Set.of(
            "454de3fd7d20e05c4ea1956810f0b6bd0b050a237115217e8d98691bba4694af",
            "05db2abffd10e103d96e9a753ca972ca17dac6a97b1f5d46ddf5e6fd8e3f4965");

    private final SessionTokens sessions;
    private final JdbcClient jdbc;
    private final List<String> allowedOrigins;
    private final List<Cidr> trustedProxies;
    private final Set<String> allowedEmails = new HashSet<>();
    private final Set<String> allowedDomains = new HashSet<>();

    public WsAuthSupport(SessionTokens sessions, JdbcClient jdbc, Environment env) {
        this.sessions = sessions;
        this.jdbc = jdbc;

        String corsRaw = env.getProperty("CORS_ALLOWED_ORIGINS", "").strip();
        if (corsRaw.isEmpty()) {
            corsRaw = env.getProperty("FRONTEND_ORIGIN", "").strip();
        }
        if (corsRaw.isEmpty()) {
            this.allowedOrigins = List.of(
                    "http://localhost:3000", "http://localhost:5173", "http://localhost:5174");
        } else {
            this.allowedOrigins = Arrays.stream(corsRaw.split(","))
                    .map(String::strip)
                    .filter(s -> !s.isEmpty())
                    .toList();
        }

        List<Cidr> proxies = new ArrayList<>();
        String proxyRaw = env.getProperty("MULTICA_TRUSTED_PROXIES", "").strip();
        if (!proxyRaw.isEmpty()) {
            for (String part : proxyRaw.split(",")) {
                String trimmed = part.strip();
                if (!trimmed.isEmpty()) {
                    Cidr parsed = Cidr.tryParse(trimmed);
                    if (parsed != null) {
                        proxies.add(parsed);
                    }
                }
            }
        }
        this.trustedProxies = List.copyOf(proxies);

        String accessAllowed = env.getProperty("ACCESS_ALLOWED_EMAILS", "");
        for (String item : accessAllowed.split(",")) {
            String entry = item.strip().toLowerCase(Locale.ROOT);
            if (entry.isEmpty()) {
                continue;
            }
            int at = entry.indexOf('@');
            if (at <= 0 || at == entry.length() - 1) {
                continue;
            }
            String local = entry.substring(0, at);
            String domain = entry.substring(at + 1);
            if ("*".equals(local)) {
                allowedDomains.add(domain);
            } else {
                allowedEmails.add(entry);
            }
        }
    }

    public record PreUpgradeCredential(String token, String selectedSubprotocol, boolean present) {}

    public record AuthResult(UUID userId, int httpStatus, String errorJson) {
        public boolean ok() {
            return userId != null && errorJson == null;
        }
    }

    public record WorkspaceResolution(UUID workspaceId, int httpStatus, String errorMessage) {}

    public WorkspaceResolution resolveWorkspace(HttpServletRequest request) {
        String workspaceIdRaw = request.getParameter("workspace_id");
        if (workspaceIdRaw == null || workspaceIdRaw.isBlank()) {
            String slug = request.getParameter("workspace_slug");
            if (slug != null && !slug.isBlank()) {
                try {
                    UUID resolved = jdbc.sql("SELECT id FROM workspace WHERE slug = ?")
                            .param(slug.strip())
                            .query(UUID.class)
                            .optional()
                            .orElse(null);
                    if (resolved == null) {
                        return new WorkspaceResolution(null, 404, "workspace not found");
                    }
                    return new WorkspaceResolution(resolved, 200, null);
                } catch (DataAccessException e) {
                    return new WorkspaceResolution(null, 503, "workspace lookup failed");
                }
            }
            return new WorkspaceResolution(null, 400, "workspace_id or workspace_slug required");
        }
        UUID parsed = ReadContext.parseId(workspaceIdRaw.strip());
        if (parsed == null) {
            return new WorkspaceResolution(null, 400, "invalid workspace_id");
        }
        return new WorkspaceResolution(parsed, 200, null);
    }

    public boolean checkOrigin(HttpServletRequest request) {
        String origin = request.getHeader(HttpHeaders.ORIGIN);
        if (origin == null || origin.isBlank()) {
            return true;
        }
        String originAuthority = extractAuthority(origin);
        if (originAuthority != null) {
            String hostHeader = request.getHeader(HttpHeaders.HOST);
            if (hostHeader != null && originAuthority.equalsIgnoreCase(hostHeader.strip())) {
                return true;
            }
            String forwardedHost = firstForwardedHost(request.getHeader("X-Forwarded-Host"));
            if (!forwardedHost.isEmpty()
                    && isTrustedProxy(request.getRemoteAddr())
                    && originAuthority.equalsIgnoreCase(forwardedHost)) {
                return true;
            }
        }
        String lowerOrigin = origin.toLowerCase(Locale.ROOT);
        for (String pattern : allowedOrigins) {
            String lowerPattern = pattern.toLowerCase(Locale.ROOT);
            int star = lowerPattern.indexOf('*');
            if (star < 0) {
                if (origin.equals(pattern) || lowerOrigin.equals(lowerPattern)) {
                    return true;
                }
            } else if (lowerOrigin.length() >= lowerPattern.length() - 1
                    && lowerOrigin.startsWith(lowerPattern.substring(0, star))
                    && lowerOrigin.endsWith(lowerPattern.substring(star + 1))) {
                return true;
            }
        }
        return false;
    }

    public PreUpgradeCredential extractPreUpgradeCredential(HttpServletRequest request) {
        String authHeader = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (authHeader != null && authHeader.regionMatches(true, 0, "Bearer ", 0, 7)) {
            String token = authHeader.substring(7).strip();
            if (!token.isEmpty()) {
                return new PreUpgradeCredential(token, null, true);
            }
        }

        Cookie[] cookies = request.getCookies();
        if (cookies != null) {
            for (Cookie cookie : cookies) {
                if (AUTH_COOKIE_NAME.equals(cookie.getName())
                        && cookie.getValue() != null
                        && !cookie.getValue().isEmpty()) {
                    return new PreUpgradeCredential(cookie.getValue(), null, true);
                }
            }
        }

        var protoHeaders = request.getHeaders("Sec-WebSocket-Protocol");
        if (protoHeaders != null) {
            List<String> tokens = new ArrayList<>();
            while (protoHeaders.hasMoreElements()) {
                for (String part : protoHeaders.nextElement().split(",")) {
                    String p = part.strip();
                    if (!p.isEmpty()) {
                        tokens.add(p);
                    }
                }
            }
            for (int i = 0; i < tokens.size(); i++) {
                String p = tokens.get(i);
                if (("bearer".equalsIgnoreCase(p) || "multica-auth".equalsIgnoreCase(p))
                        && i + 1 < tokens.size()) {
                    return new PreUpgradeCredential(tokens.get(i + 1), p, true);
                }
                if (p.startsWith("multica.token.")) {
                    return new PreUpgradeCredential(p.substring("multica.token.".length()), p, true);
                }
                if (p.startsWith("bearer.")) {
                    return new PreUpgradeCredential(p.substring("bearer.".length()), p, true);
                }
            }
        }
        return new PreUpgradeCredential("", null, false);
    }

    public AuthResult authenticateToken(String rawToken, UUID workspaceId) {
        if (rawToken == null || rawToken.isBlank() || rawToken.startsWith("mat_")) {
            return new AuthResult(null, 401, "{\"error\":\"invalid token\"}");
        }
        if (rawToken.startsWith("mul_")) {
            return authenticatePersonalToken(rawToken, workspaceId);
        }
        if (!sessions.enabled()) {
            return new AuthResult(null, 503, "{\"error\":\"session authentication unavailable\"}");
        }
        var claimsOpt = sessions.parse(rawToken);
        if (claimsOpt.isEmpty()) {
            return new AuthResult(null, 401, "{\"error\":\"invalid token\"}");
        }
        UUID userId = ReadContext.parseId(claimsOpt.get().userId());
        if (userId == null) {
            return new AuthResult(null, 401, "{\"error\":\"invalid claims\"}");
        }
        return verifyAccountState(userId, claimsOpt.get().email());
    }

    private AuthResult authenticatePersonalToken(String rawToken, UUID workspaceId) {
        record PatRow(UUID userId, UUID workspaceId, boolean allowsRest) {}
        PatRow pat;
        try {
            pat = jdbc.sql("""
                    SELECT user_id, workspace_id,
                           (coalesce(cardinality(scopes), 0) = 0
                            OR 'full' = ANY(scopes)
                            OR 'api' = ANY(scopes)
                            OR '*' = ANY(scopes)) AS allows_rest
                    FROM personal_access_token
                    WHERE token_hash = ?
                      AND NOT revoked
                      AND (expires_at IS NULL OR expires_at > now())
                    """)
                    .param(sha256Hex(rawToken))
                    .query(PatRow.class)
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            return new AuthResult(null, 503, "{\"error\":\"failed to verify account access\"}");
        }
        if (pat == null || !pat.allowsRest()) {
            return new AuthResult(null, 401, "{\"error\":\"invalid token\"}");
        }
        if (pat.workspaceId() != null && !pat.workspaceId().equals(workspaceId)) {
            return new AuthResult(null, 401, "{\"error\":\"invalid token\"}");
        }
        return verifyAccountState(pat.userId(), null);
    }

    private AuthResult verifyAccountState(UUID userId, String claimEmail) {
        record AccountRow(String email, boolean deleted) {}
        AccountRow account;
        try {
            account = jdbc.sql("SELECT email, deleted_at IS NOT NULL AS deleted FROM \"user\" WHERE id = ?")
                    .param(userId)
                    .query(AccountRow.class)
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            return new AuthResult(null, 503, "{\"error\":\"failed to verify account access\"}");
        }
        if (account != null && account.deleted()) {
            return new AuthResult(null, 401, "{\"error\":\"account deleted\",\"code\":\"account_deleted\"}");
        }
        String email = (claimEmail == null || claimEmail.isEmpty())
                ? (account == null ? "" : account.email())
                : claimEmail;
        if (isTemporarilyDisabled(userId.toString(), email)) {
            return new AuthResult(null, 403, "{\"error\":\"account disabled\"}");
        }
        if (!emailAllowed(email)) {
            return new AuthResult(
                    null,
                    403,
                    "{\"error\":\"this account is not allowed to access this instance\",\"code\":\"access_not_allowed\"}");
        }
        if (account == null) {
            return new AuthResult(null, 401, "{\"error\":\"invalid token\"}");
        }
        return new AuthResult(userId, 200, null);
    }

    /**
     * Checks active non-guest workspace membership (MUL-9420: guests cannot connect to {@code /ws}).
     */
    public boolean isNonGuestMember(UUID userId, UUID workspaceId) {
        if (userId == null || workspaceId == null) {
            return false;
        }
        String role = jdbc.sql("""
                SELECT role FROM member
                WHERE workspace_id = ? AND user_id = ?
                  AND role IN ('owner', 'admin', 'member')
                """)
                .params(workspaceId, userId)
                .query(String.class)
                .optional()
                .orElse(null);
        return role != null;
    }

    public boolean isDirectLoopback(HttpServletRequest request) {
        for (String header : List.of(
                "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto", "X-Real-Ip", "Forwarded")) {
            String val = request.getHeader(header);
            if (val != null && !val.isBlank()) {
                return false;
            }
        }
        String remote = extractHost(request.getRemoteAddr());
        if (remote == null || remote.isEmpty()) {
            return false;
        }
        byte[] ip = parseIpLiteral(remote);
        if (ip == null) {
            return false;
        }
        if (ip.length == 4) {
            return ip[0] == 127;
        }
        for (int i = 0; i < 15; i++) {
            if (ip[i] != 0) {
                return false;
            }
        }
        return ip[15] == 1;
    }

    private boolean isTrustedProxy(String remoteAddr) {
        if (trustedProxies.isEmpty() || remoteAddr == null) {
            return false;
        }
        byte[] ip = parseIpLiteral(extractHost(remoteAddr));
        return ip != null && trustedProxies.stream().anyMatch(c -> c.contains(ip));
    }

    private boolean emailAllowed(String email) {
        if (allowedEmails.isEmpty() && allowedDomains.isEmpty()) {
            return true;
        }
        String normalized = email == null ? "" : email.strip().toLowerCase(Locale.ROOT);
        int at = normalized.lastIndexOf('@');
        return allowedEmails.contains(normalized)
                || (at > 0 && allowedDomains.contains(normalized.substring(at + 1)));
    }

    private static boolean isTemporarilyDisabled(String userId, String email) {
        String normId = userId == null ? "" : userId.strip().toLowerCase(Locale.ROOT);
        String normEmail = email == null ? "" : email.strip().toLowerCase(Locale.ROOT);
        return (!normId.isEmpty() && DISABLED_IDS.contains(sha256Hex(normId)))
                || (!normEmail.isEmpty() && DISABLED_EMAILS.contains(sha256Hex(normEmail)));
    }

    public static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String extractAuthority(String origin) {
        try {
            URI uri = URI.create(origin.strip());
            if (uri.getHost() == null) {
                return null;
            }
            return uri.getPort() == -1 ? uri.getHost() : uri.getHost() + ":" + uri.getPort();
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static String firstForwardedHost(String header) {
        if (header == null || header.isBlank()) {
            return "";
        }
        int comma = header.indexOf(',');
        return (comma >= 0 ? header.substring(0, comma) : header).strip();
    }

    private static String extractHost(String remoteAddr) {
        if (remoteAddr == null || remoteAddr.isEmpty()) {
            return "";
        }
        if (remoteAddr.startsWith("[")) {
            int close = remoteAddr.indexOf(']');
            return close > 0 ? remoteAddr.substring(1, close) : remoteAddr;
        }
        int firstColon = remoteAddr.indexOf(':');
        int lastColon = remoteAddr.lastIndexOf(':');
        if (firstColon > 0 && firstColon == lastColon) {
            return remoteAddr.substring(0, firstColon);
        }
        return remoteAddr;
    }

    private static byte[] parseIpLiteral(String literal) {
        if (literal == null || literal.isEmpty() || literal.startsWith("[") || literal.contains("%")) {
            return null;
        }
        byte[] bytes = NetUtil.createByteArrayFromIpAddressString(literal);
        if (bytes != null && bytes.length == 16 && Arrays.equals(bytes, 0, 12, MAPPED_V4, 0, 12)) {
            return Arrays.copyOfRange(bytes, 12, 16);
        }
        return bytes;
    }

    private record Cidr(byte[] network, int bits) {
        static Cidr tryParse(String cidr) {
            int slash = cidr.indexOf('/');
            if (slash < 0) {
                return null;
            }
            byte[] network = parseIpLiteral(cidr.substring(0, slash));
            if (network == null) {
                return null;
            }
            try {
                int bits = Integer.parseInt(cidr.substring(slash + 1));
                if (network.length == 4 && cidr.substring(0, slash).contains(":")) {
                    bits -= 96;
                }
                if (bits < 0 || bits > network.length * 8) {
                    return null;
                }
                return new Cidr(network, bits);
            } catch (NumberFormatException e) {
                return null;
            }
        }

        boolean contains(byte[] ip) {
            if (ip.length != network.length) {
                return false;
            }
            int fullBytes = bits / 8;
            if (!Arrays.equals(ip, 0, fullBytes, network, 0, fullBytes)) {
                return false;
            }
            int rem = bits % 8;
            return rem == 0 || ((ip[fullBytes] ^ network[fullBytes]) & 0xff) >>> (8 - rem) == 0;
        }
    }
}
