package ai.multica.server.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.web.servlet.error.BasicErrorController;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration(proxyBeanMethods = false)
public class Authentication implements WebMvcConfigurer, HandlerInterceptor {
    public static final String PAT = "multica.pat";
    public static final String WORKSPACE = "multica.patWorkspaceId";
    public static final String DAEMON_AUTH_PATH = "multica.daemon.authPath";
    public static final String DAEMON_WORKSPACE_ID = "multica.daemon.workspaceId";
    public static final String DAEMON_ID = "multica.daemon.id";
    public static final String DAEMON_OWNER_ID = "multica.daemon.ownerId";
    public static final String DAEMON_TOKEN_HASH = "multica.daemon.tokenHash";
    public static final String PLUGIN_BEARER_TOKEN = "multica.plugin.bearerToken";
    public static final String APPS_RUN_TOKEN = "multica.apps.runToken";
    public static final String MCP_AUTH = "multica.mcp.auth";
    private final TaskAccess tasks;
    private final SessionTokens sessions;
    private final JdbcClient jdbc;
    private final AccountPolicy policy;
    private final ObjectMapper json;

    Authentication(SessionTokens sessions, JdbcClient jdbc, AccountPolicy policy, ObjectMapper json, TaskAccess tasks) {
        this.tasks = tasks;
        this.sessions = sessions;
        this.jdbc = jdbc;
        this.policy = policy;
        this.json = json;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(this);
    }

    private record Account(String email, boolean deleted) {}
    public record PersonalToken(UUID id, UUID userId, UUID workspaceId, boolean rest) {}
    public record McpPrincipal(String authType, UUID tokenId, UUID grantId, String name, String tokenPrefix,
                               UUID userId, UUID workspaceId, java.util.List<String> scopes) {}

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws IOException {
        if (!(handler instanceof HandlerMethod method)
                || method.getBeanType().isAnnotationPresent(NoSessionRequired.class)
                || method.hasMethodAnnotation(NoSessionRequired.class)
                || BasicErrorController.class.isAssignableFrom(method.getBeanType())) {
            return true;
        }
        String uri = request.getRequestURI();
        if (uri.equals("/api/daemon") || uri.startsWith("/api/daemon/")) {
            return authenticateDaemon(request, response);
        }
        if (uri.equals("/v1") || uri.startsWith("/v1/")) {
            return authenticatePluginV1(request, response);
        }
        if (isMcpGatewayPath(uri)) {
            return authenticateMcpGateway(request, response);
        }
        if (uri.equals("/api/apps/mcp") || uri.startsWith("/api/apps/mcp/") || uri.equals("/api/apps/lark/proxy")) {
            return authenticateAppsRunToken(request, response);
        }
        if (!sessions.enabled()) {
            return error(response, 503, "session authentication unavailable");
        }
        var credential = sessions.extract(request);
        if (credential.token().isEmpty()) {
            return plain(response, 401, "missing authorization");
        }
        if (credential.fromCookie() && !sessions.validateCsrf(request)) {
            return plain(response, 403, "CSRF validation failed");
        }
        if (credential.token().startsWith("mat_")) {
            return taskToken(request, response, credential.token(), method);
        }
        if (credential.token().startsWith("mul_")) {
            return personalToken(request, response, credential.token());
        }
        var claims = sessions.parse(credential.token());
        if (claims.isEmpty()) {
            return plain(response, 401, "invalid token");
        }
        UUID id = parseId(claims.get().userId());
        if (id == null) {
            return plain(response, 401, "invalid claims");
        }
        if (!checkAccount(response, id, claims.get().email())) {
            return false;
        }
        // No authorization decision reads caller-supplied X-User-ID, X-Actor-Source or task headers.
        request.setAttribute(SessionTokens.USER_ID, id);
        if (!credential.fromCookie() || sessions.renewCookieIfNeeded(request, response, claims.get()) == null) {
            sessions.refreshCloudFrontIfMissing(request, response);
        }
        return true;
    }

    static UUID parseId(String value) {
        if (value == null || value.length() != 36) {
            return null;
        }
        try {
            UUID result = UUID.fromString(value);
            return result.toString().equalsIgnoreCase(value) ? result : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private boolean taskToken(HttpServletRequest request, HttpServletResponse response, String raw, HandlerMethod method)
            throws IOException {
        TaskActor actor;
        try {
            actor = tasks.lookup(raw);
        } catch (DataAccessException e) {
            return plain(response, 503, "task token lookup unavailable");
        }
        if (actor == null) {
            return plain(response, 401, "invalid token");
        }
        if (!checkAccount(response, actor.userId(), null)) {
            return false;
        }
        try {
            tasks.validateTarget(request, actor);
        } catch (TaskAccess.Denied e) {
            return error(response, e.status(), e.getMessage());
        }
        TaskPermission permission = method.getMethodAnnotation(TaskPermission.class);
        if (permission == null || (permission.value() == TaskPermission.Mode.PREFER_TRIGGER_WRITE
                && !"POST".equals(request.getMethod()) && !"PATCH".equals(request.getMethod()))
                || (!"GET".equals(request.getMethod())
                && (permission.value() == TaskPermission.Mode.READ || permission.value() == TaskPermission.Mode.PREFER_TRIGGER))) {
            return error(response, 403, "only a person signed in to Multica can do this, not an agent run or machine token; "
                    + "ask the user to do it themselves in Multica");
        }
        UUID userId = actor.userId();
        try {
            switch (permission.value()) {
                case DENY_INBOX_DELETE -> {
                    tasks.roles(actor);
                    return error(response, 403, "deleting notifications is only available to human actors");
                }
                case SELF, INBOX -> {
                    if (!tasks.requireSelf(actor)) {
                        if (permission.value() == TaskPermission.Mode.INBOX) {
                            tasks.roles(actor);
                            return error(response, 403, TaskAccess.INBOX_DENIED);
                        }
                        return error(response, 403, TaskAccess.SELF_DENIED);
                    }
                    request.setAttribute(TaskActor.RECORD_FOR, userId);
                }
                case TRIGGER, ACCOUNT_TRIGGER, PREFER_TRIGGER, PREFER_TRIGGER_WRITE -> {
                    UUID trigger = tasks.trigger(actor);
                    if (trigger != null) {
                        userId = trigger;
                        request.setAttribute(TaskActor.RECORD_FOR, trigger);
                    } else if (permission.value() != TaskPermission.Mode.PREFER_TRIGGER
                            && permission.value() != TaskPermission.Mode.PREFER_TRIGGER_WRITE) {
                        // The workspace middleware precedes the handler's trigger guard in Go.
                        if (permission.value() == TaskPermission.Mode.TRIGGER) {
                            tasks.roles(actor);
                        }
                        return error(response, 403, TaskAccess.TRIGGER_DENIED);
                    }
                }
                case READ, WORKSPACE -> { /* Workspace grants are capped by every run participant. */ }
            }
        } catch (TaskAccess.Denied e) {
            return error(response, e.status(), e.getMessage());
        }
        request.setAttribute(SessionTokens.USER_ID, userId);
        request.setAttribute(TaskActor.ATTRIBUTE, actor);
        sessions.refreshCloudFrontIfMissing(request, response);
        return true;
    }

    private boolean personalToken(HttpServletRequest request, HttpServletResponse response, String raw) throws IOException {
        PersonalToken token;
        try {
            token = jdbc.sql("""
                    SELECT id, user_id, workspace_id,
                        (coalesce(cardinality(scopes), 0) = 0 OR 'full' = ANY(scopes)) AS rest
                    FROM personal_access_token WHERE token_hash = ? AND NOT revoked
                      AND (expires_at IS NULL OR expires_at > now())
                    """).param(AccountPolicy.hash(raw)).query(PersonalToken.class).optional().orElse(null);
        } catch (DataAccessException e) {
            return plain(response, 503, "pat lookup unavailable");
        }
        if (token == null) {
            return plain(response, 401, "invalid token");
        }
        if (!checkAccount(response, token.userId(), null)) {
            return false;
        }
        if (!token.rest()) {
            return error(response, 403, "token scope does not allow REST API access");
        }
        request.setAttribute(SessionTokens.USER_ID, token.userId());
        request.setAttribute(PAT, token);
        request.setAttribute(WORKSPACE, token.workspaceId());
        try {
            jdbc.sql("""
                    UPDATE personal_access_token SET last_used_at = now()
                    WHERE id = ? AND (last_used_at IS NULL OR last_used_at < now() - interval '10 minutes')
                    """).param(token.id()).update();
        } catch (DataAccessException ignored) {
            // Usage telemetry is best effort. Authorization always consults the live token row.
        }
        sessions.refreshCloudFrontIfMissing(request, response);
        return true;
    }

    private boolean checkAccount(HttpServletResponse response, UUID id, String claimEmail) throws IOException {
        Account account;
        try {
            account = jdbc.sql("SELECT email, deleted_at IS NOT NULL AS deleted FROM \"user\" WHERE id = ?")
                    .param(id).query(Account.class).optional().orElse(null);
        } catch (DataAccessException e) {
            return error(response, 503, "failed to verify account access");
        }
        if (account != null && account.deleted()) {
            return coded(response, 401, "account deleted", "account_deleted");
        }
        String email = claimEmail == null || claimEmail.isEmpty() ? (account == null ? "" : account.email()) : claimEmail;
        if (AccountPolicy.disabled(id.toString(), email)) {
            return error(response, 403, "account disabled");
        }
        if (!policy.allows(email)) {
            return coded(response, 403, "this account is not allowed to access this instance", "access_not_allowed");
        }
        if (account == null) {
            return error(response, 401, "user not found");
        }
        return true;
    }

    private static boolean isMcpGatewayPath(String uri) {
        if ("/mcp".equals(uri) || "/mcp/".equals(uri) || "/api/mcp".equals(uri) || "/api/mcp/".equals(uri)) {
            return true;
        }
        return uri.matches("^(/api)?/w/[^/]+/mcp/?$");
    }

    private boolean authenticatePluginV1(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String header = request.getHeader("Authorization");
        if (header != null && header.startsWith("Bearer ")) {
            String raw = header.substring(7).strip();
            if (raw.startsWith("mpi_") || raw.startsWith("mpc_")) {
                request.setAttribute(PLUGIN_BEARER_TOKEN, raw);
                return true;
            }
        }
        String reqId = request.getHeader("X-Request-Id");
        if (reqId == null || reqId.isBlank()) {
            reqId = UUID.randomUUID().toString();
        }
        response.setHeader("X-Request-Id", reqId);
        response.setContentType("application/problem+json");
        response.setStatus(401);
        response.getOutputStream().write(json.writeValueAsBytes(Map.of(
                "type", "urn:multica:problem:plugin_bearer_required",
                "title", "Unauthorized",
                "status", 401,
                "code", "plugin_bearer_required",
                "detail", "plugin bearer token required",
                "request_id", reqId,
                "error", "plugin bearer token required")));
        response.getOutputStream().write('\n');
        return false;
    }

    private boolean authenticateAppsRunToken(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String header = request.getHeader("Authorization");
        if (header == null || !header.startsWith("Bearer ")) {
            return plain(response, 401, "missing authorization");
        }
        String raw = header.substring(7).strip();
        if (!raw.startsWith("mca_")) {
            return plain(response, 401, "invalid token");
        }
        request.setAttribute(APPS_RUN_TOKEN, raw);
        return true;
    }

    private boolean authenticateDaemon(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String header = request.getHeader("Authorization");
        if (header == null || header.isBlank()) {
            return error(response, 401, "missing authorization header");
        }
        if (!header.startsWith("Bearer ")) {
            return error(response, 401, "invalid authorization format");
        }
        String raw = header.substring(7).strip();
        if (raw.isEmpty()) {
            return error(response, 401, "invalid authorization format");
        }
        if (raw.startsWith("mdt_")) {
            record DaemonTokenRow(UUID workspaceId, String daemonId, UUID ownerId, java.sql.Timestamp createdAt) {}
            String hash = AccountPolicy.hash(raw);
            DaemonTokenRow dt;
            try {
                dt = jdbc.sql("""
                        SELECT workspace_id, daemon_id, owner_id, created_at
                        FROM daemon_token WHERE token_hash = ? AND expires_at > now()
                        """).param(hash).query(DaemonTokenRow.class).optional().orElse(null);
            } catch (DataAccessException e) {
                return error(response, 503, "daemon token lookup unavailable");
            }
            if (dt == null) {
                return error(response, 401, "invalid or expired daemon token");
            }
            UUID ownerId = dt.ownerId();
            if (ownerId == null && (dt.daemonId() == null || !dt.daemonId().startsWith("qoder-managed-"))) {
                try {
                    var owners = jdbc.sql("""
                            SELECT DISTINCT tt.user_id FROM task_token tt
                            JOIN agent_task_queue q ON q.id = tt.task_id
                            JOIN agent_runtime rt ON rt.id = q.runtime_id
                            WHERE tt.workspace_id = ? AND tt.created_at = ? AND tt.expires_at > now()
                              AND rt.workspace_id = ? AND rt.daemon_id = ?
                            LIMIT 2
                            """).params(dt.workspaceId(), dt.createdAt(), dt.workspaceId(), dt.daemonId()).query(UUID.class).list();
                    if (owners.size() == 1) {
                        ownerId = owners.getFirst();
                    }
                } catch (DataAccessException ignored) {
                }
            }
            if (ownerId != null && !checkAccount(response, ownerId, null)) {
                return false;
            }
            request.setAttribute(DAEMON_AUTH_PATH, "daemon_token");
            request.setAttribute(DAEMON_WORKSPACE_ID, dt.workspaceId());
            request.setAttribute(DAEMON_ID, dt.daemonId());
            request.setAttribute(DAEMON_OWNER_ID, ownerId);
            request.setAttribute(DAEMON_TOKEN_HASH, hash);
            return true;
        }
        if (raw.startsWith("mul_")) {
            PersonalToken token;
            try {
                token = jdbc.sql("""
                        SELECT id, user_id, workspace_id,
                            (coalesce(cardinality(scopes), 0) = 0 OR 'full' = ANY(scopes)) AS rest
                        FROM personal_access_token WHERE token_hash = ? AND NOT revoked
                          AND (expires_at IS NULL OR expires_at > now())
                        """).param(AccountPolicy.hash(raw)).query(PersonalToken.class).optional().orElse(null);
            } catch (DataAccessException e) {
                return error(response, 503, "pat lookup unavailable");
            }
            if (token == null) {
                return error(response, 401, "invalid or expired personal access token");
            }
            if (!checkAccount(response, token.userId(), null)) {
                return false;
            }
            if (!token.rest()) {
                return error(response, 403, "token scope does not allow daemon access");
            }
            request.setAttribute(SessionTokens.USER_ID, token.userId());
            request.setAttribute(PAT, token);
            request.setAttribute(WORKSPACE, token.workspaceId());
            request.setAttribute(DAEMON_AUTH_PATH, "pat");
            return true;
        }
        if (raw.startsWith("mat_")) {
            return error(response, 401, "invalid token");
        }
        if (!sessions.enabled()) {
            return error(response, 503, "session authentication unavailable");
        }
        var claims = sessions.parse(raw);
        if (claims.isEmpty()) {
            return error(response, 401, "invalid token");
        }
        UUID id = parseId(claims.get().userId());
        if (id == null) {
            return error(response, 401, "invalid token claims");
        }
        if (!checkAccount(response, id, claims.get().email())) {
            return false;
        }
        request.setAttribute(SessionTokens.USER_ID, id);
        request.setAttribute(DAEMON_AUTH_PATH, "jwt");
        return true;
    }

    private boolean authenticateMcpGateway(HttpServletRequest request, HttpServletResponse response) throws IOException {
        response.setHeader("Access-Control-Allow-Origin", "*");
        response.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        response.setHeader("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept, MCP-Protocol-Version");
        response.setHeader("Access-Control-Expose-Headers", "WWW-Authenticate");
        String reqPath = request.getRequestURI().replaceFirst("/+$", "");
        if (reqPath.isEmpty()) {
            reqPath = "/mcp";
        }
        String proto = request.getHeader("X-Forwarded-Proto");
        proto = proto != null && (proto.startsWith("https") || proto.startsWith("http"))
                ? proto.split(",")[0].strip() : (request.isSecure() ? "https" : "http");
        String host = request.getHeader("X-Forwarded-Host");
        host = host != null && !host.isBlank() ? host.split(",")[0].strip()
                : (request.getHeader("Host") != null ? request.getHeader("Host") : request.getServerName() + ":" + request.getServerPort());
        String pub = System.getenv("MULTICA_PUBLIC_URL");
        String origin = pub != null && !pub.isBlank() ? pub.strip().replaceFirst("/+$", "") : proto + "://" + host;
        String metaUrl = origin + "/.well-known/oauth-protected-resource" + reqPath;

        String header = request.getHeader("Authorization");
        if (header == null || !header.startsWith("Bearer ") || header.substring(7).isBlank()) {
            response.setHeader("WWW-Authenticate", "Bearer realm=\"multica-mcp\", resource_metadata=\"" + metaUrl + "\"");
            return error(response, 401, "missing bearer token");
        }
        String raw = header.substring(7).strip();
        if (!raw.startsWith("moa_") && !raw.startsWith("mul_")) {
            response.setHeader("WWW-Authenticate", "Bearer realm=\"multica-mcp\", resource_metadata=\"" + metaUrl + "\", error=\"invalid_token\"");
            return error(response, 401, "MCP requires an OAuth access token (moa_) or personal access token (mul_)");
        }
        String hash = AccountPolicy.hash(raw);
        if (raw.startsWith("moa_")) {
            record OAuthRow(UUID tokenId, UUID grantId, UUID userId, UUID workspaceId, String clientName, String tokenPrefix, java.sql.Array scopes) {}
            OAuthRow row;
            try {
                row = jdbc.sql("""
                        SELECT t.id AS token_id, g.id AS grant_id, g.user_id, g.workspace_id,
                               COALESCE(c.client_name, '') AS client_name, COALESCE(t.access_token_prefix, 'moa_') AS token_prefix, g.scopes
                        FROM mcp_oauth_token t
                        JOIN mcp_oauth_grant g ON g.id = t.grant_id
                        LEFT JOIN mcp_oauth_client c ON c.client_id = g.client_id
                        WHERE t.access_token_hash = ? AND t.revoked_at IS NULL AND g.revoked_at IS NULL
                          AND t.access_expires_at > now()
                        """).param(hash).query((rs, i) -> new OAuthRow(
                        rs.getObject("token_id", UUID.class), rs.getObject("grant_id", UUID.class),
                        rs.getObject("user_id", UUID.class), rs.getObject("workspace_id", UUID.class),
                        rs.getString("client_name"), rs.getString("token_prefix"), rs.getArray("scopes")))
                        .optional().orElse(null);
            } catch (DataAccessException e) {
                return error(response, 503, "oauth token lookup unavailable");
            }
            if (row == null) {
                response.setHeader("WWW-Authenticate", "Bearer realm=\"multica-mcp\", resource_metadata=\"" + metaUrl + "\", error=\"invalid_token\"");
                return error(response, 401, "invalid or expired token");
            }
            java.util.List<String> scopes = extractScopes(row.scopes());
            if (!checkAccount(response, row.userId(), null)) {
                return false;
            }
            if (!allowsMcpRead(scopes)) {
                return error(response, 403, "token scope does not allow MCP access");
            }
            request.setAttribute(SessionTokens.USER_ID, row.userId());
            request.setAttribute(WORKSPACE, row.workspaceId());
            request.setAttribute(MCP_AUTH, new McpPrincipal("oauth", row.tokenId(), row.grantId(), row.clientName(),
                    row.tokenPrefix(), row.userId(), row.workspaceId(), scopes));
            return true;
        }
        record PatMcpRow(UUID id, UUID userId, UUID workspaceId, String name, String prefix, java.sql.Array scopes) {}
        PatMcpRow pat;
        try {
            pat = jdbc.sql("""
                    SELECT id, user_id, workspace_id, name, token_prefix AS prefix, scopes
                    FROM personal_access_token WHERE token_hash = ? AND NOT revoked
                      AND (expires_at IS NULL OR expires_at > now())
                    """).param(hash).query((rs, i) -> new PatMcpRow(
                    rs.getObject("id", UUID.class), rs.getObject("user_id", UUID.class),
                    rs.getObject("workspace_id", UUID.class), rs.getString("name"),
                    rs.getString("prefix"), rs.getArray("scopes"))).optional().orElse(null);
        } catch (DataAccessException e) {
            return error(response, 503, "pat lookup unavailable");
        }
        if (pat == null) {
            response.setHeader("WWW-Authenticate", "Bearer realm=\"multica-mcp\", resource_metadata=\"" + metaUrl + "\", error=\"invalid_token\"");
            return error(response, 401, "invalid token");
        }
        java.util.List<String> scopes = extractScopes(pat.scopes());
        if (!checkAccount(response, pat.userId(), null)) {
            return false;
        }
        if (!allowsMcpRead(scopes)) {
            return error(response, 403, "token scope does not allow MCP access");
        }
        request.setAttribute(SessionTokens.USER_ID, pat.userId());
        request.setAttribute(WORKSPACE, pat.workspaceId());
        request.setAttribute(MCP_AUTH, new McpPrincipal("pat", pat.id(), null, pat.name(), pat.prefix(),
                pat.userId(), pat.workspaceId(), scopes));
        return true;
    }

    private static java.util.List<String> extractScopes(java.sql.Array sqlArray) {
        if (sqlArray == null) {
            return java.util.List.of();
        }
        try {
            Object raw = sqlArray.getArray();
            sqlArray.free();
            if (raw instanceof String[] arr) {
                return java.util.List.of(arr);
            }
        } catch (java.sql.SQLException ignored) {
        }
        return java.util.List.of();
    }

    private static boolean allowsMcpRead(java.util.List<String> scopes) {
        return scopes.isEmpty() || scopes.contains("full") || scopes.contains("mcp:read") || scopes.contains("mcp:write");
    }

    private boolean plain(HttpServletResponse response, int status, String message) throws IOException {
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.setContentType("text/plain; charset=utf-8");
        response.setStatus(status);
        response.getOutputStream().write(json.writeValueAsBytes(Map.of("error", message)));
        response.getOutputStream().write('\n');
        return false;
    }

    private boolean error(HttpServletResponse response, int status, String message) throws IOException {
        return coded(response, status, message, null);
    }

    private boolean coded(HttpServletResponse response, int status, String message, String code) throws IOException {
        response.setContentType("application/json");
        response.setStatus(status);
        response.getOutputStream().write(json.writeValueAsBytes(code == null ? Map.of("error", message)
                : Map.of("error", message, "code", code)));
        return false;
    }
}
