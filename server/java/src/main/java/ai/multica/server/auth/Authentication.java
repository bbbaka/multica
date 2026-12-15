package ai.multica.server.auth;

import ai.multica.server.mcp.McpOrigins;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.sql.SQLException;
import java.util.List;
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
    public static final String HUMAN_ACTOR_ONLY_MESSAGE =
            "only a person signed in to Multica can do this, not an agent run or machine token; ask the user to do it themselves in Multica";

    public static boolean isMachineActor(HttpServletRequest request) {
        return TaskActor.from(request) != null || request.getAttribute(MCP_AUTH) != null;
    }

    private static final SqlcQueries OAUTH = SqlcQueries.load("mcp_oauth.sql");
    private static final SqlcQueries PERSONAL = SqlcQueries.load("personal_access_token.sql");
    private final McpOrigins origins;
    private final TaskAccess tasks;
    private final SessionTokens sessions;
    private final JdbcClient jdbc;
    private final AccountPolicy policy;
    private final ObjectMapper json;

    Authentication(SessionTokens sessions, JdbcClient jdbc, AccountPolicy policy, ObjectMapper json,
                   TaskAccess tasks, McpOrigins origins) {
        this.origins = origins;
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
                               UUID userId, UUID workspaceId, List<String> scopes) {}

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
        if (isMcpGatewayPath(uri)) {
            return authenticateMcpGateway(request, response);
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
            return error(response, 403, HUMAN_ACTOR_ONLY_MESSAGE);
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

    public boolean authenticateMcpGateway(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String path = request.getRequestURI().replaceFirst("/+$", "");
        String metadata = origins.issuer(request) + "/.well-known/oauth-protected-resource"
                + (path.isEmpty() ? "/mcp" : path);
        String challenge = "Bearer realm=\"multica-mcp\", resource_metadata=\"" + metadata + "\"";
        String header = request.getHeader("Authorization");
        String raw = header != null && header.startsWith("Bearer ") ? header.substring(7).strip() : "";
        if (raw.isEmpty()) {
            response.setHeader("WWW-Authenticate", challenge);
            return error(response, 401, "missing bearer token");
        }
        String invalid = challenge + ", error=\"invalid_token\"";
        boolean oauth = raw.startsWith("moa_");
        if (!oauth && !raw.startsWith("mul_")) {
            response.setHeader("WWW-Authenticate", invalid);
            return error(response, 401, "MCP requires an OAuth access token (moa_) or personal access token (mul_)");
        }

        String query = oauth ? OAUTH.statement("GetActiveMCPOAuthAccessTokenByHash", "hash")
                : PERSONAL.statement("GetPersonalAccessTokenByHash", "hash");
        McpPrincipal principal;
        try {
            principal = jdbc.sql(query).param("hash", AccountPolicy.hash(raw)).query((rs, i) -> new McpPrincipal(
                    oauth ? "oauth" : "pat", oauth ? null : rs.getObject("id", UUID.class),
                    oauth ? rs.getObject("grant_id", UUID.class) : null, rs.getString(oauth ? "client_name" : "name"),
                    rs.getString("token_prefix"), rs.getObject("user_id", UUID.class),
                    rs.getObject("workspace_id", UUID.class), extractScopes(rs.getArray("scopes"))))
                    .optional().orElse(null);
        } catch (DataAccessException e) {
            response.setHeader("WWW-Authenticate", invalid);
            return oauth ? error(response, 401, "invalid or expired token")
                    : plain(response, 503, "pat lookup unavailable");
        }
        if (principal == null) {
            response.setHeader("WWW-Authenticate", invalid);
            return oauth ? error(response, 401, "invalid or expired token") : plain(response, 401, "invalid token");
        }
        if (!checkAccount(response, principal.userId(), null)) {
            if (!oauth) response.setHeader("WWW-Authenticate", invalid);
            return false;
        }
        try {
            String touch = oauth ? OAUTH.statement("TouchMCPOAuthGrantLastUsed", "id")
                    : PERSONAL.statement("UpdatePersonalAccessTokenLastUsed", "id");
            jdbc.sql(touch).param("id", oauth ? principal.grantId() : principal.tokenId()).update();
        } catch (DataAccessException ignored) {
            // Usage telemetry is best effort. The live grant and token determine authorization.
        }
        if (!allowsMcpRead(principal.scopes())) {
            return error(response, 403, "token scope does not allow MCP access");
        }
        request.setAttribute(SessionTokens.USER_ID, principal.userId());
        request.setAttribute(WORKSPACE, principal.workspaceId());
        request.setAttribute(MCP_AUTH, principal);
        return true;
    }

    private static List<String> extractScopes(java.sql.Array scopes) throws SQLException {
        if (scopes == null) return List.of();
        try {
            if (scopes.getArray() instanceof String[] values) {
                return List.of(values);
            }
            throw new SQLException("Invalid MCP scope array");
        } finally {
            scopes.free();
        }
    }

    private static boolean allowsMcpRead(List<String> scopes) {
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
