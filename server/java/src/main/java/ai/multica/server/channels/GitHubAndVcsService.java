package ai.multica.server.channels;

import ai.multica.server.ProviderResponses;
import ai.multica.server.account.Accounts;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.channels.ChannelCryptoSupport.ChannelApiException;
import ai.multica.server.channels.ChannelCryptoSupport.SecretBox;
import ai.multica.server.channels.ChannelCryptoSupport.SignedGitHubState;
import ai.multica.server.channels.ChannelCryptoSupport.VerifiedGitHubState;
import ai.multica.server.cloud.CloudClient;
import ai.multica.server.cloud.CloudClientException;
import ai.multica.server.cloud.CloudRequest;
import ai.multica.server.cloud.CloudResponse;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/**
 * Implements the 11 GitHub and self-hosted VCS management routes and the 3 public webhook routes
 * ({@code /api/webhooks/github}, {@code /api/webhooks/vcs/{connectionId}}, and
 * {@code /api/webhooks/stripe}).
 */
@Service
public class GitHubAndVcsService {
    private static final Logger LOG = LoggerFactory.getLogger(GitHubAndVcsService.class);

    private static final SqlcQueries VCS_SQL = SqlcQueries.load("vcs.sql");
    private static final SqlcQueries PR_AUTO_SQL = SqlcQueries.load("pr_automation.sql");

    private static final String DELETE_VCS_CONNECTION_SQL =
            VCS_SQL.statement("DeleteVCSConnection", "id", "workspace_id");
    private static final String MOVE_ISSUE_FROM_PRS_SQL =
            PR_AUTO_SQL.statement("MoveIssueFromPullRequests", "id", "workspace_id");

    private static final Pattern IDENTIFIER_RE =
            Pattern.compile("(?i)\\b([A-Z][A-Z0-9]{0,9})-([1-9][0-9]{0,8})\\b");
    private static final Pattern CLOSING_IDENTIFIER_RE = Pattern.compile(
            "(?i)\\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\\s*:?\\s+([A-Z][A-Z0-9]{0,9})-([1-9][0-9]{0,8})\\b");

    private static final Set<String> SUPPORTED_VCS_PROVIDERS = Set.of("forgejo", "gitea", "gitlab");

    private final JdbcClient jdbc;
    private final Accounts accounts;
    private final SessionTokens sessionTokens;
    private final CloudClient cloudClient;
    private final GitHubSnapshotRefresh snapshots;
    private final Environment env;
    private final ApplicationEventPublisher events;
    private final HttpClient httpClient;
    private volatile long botUserId;

    private final Map<String, Deque<Long>> stripeAbsIpBuckets = new ConcurrentHashMap<>();
    private final Map<String, Deque<Long>> stripeBadCredIpBuckets = new ConcurrentHashMap<>();

    public GitHubAndVcsService(
            JdbcClient jdbc,
            Accounts accounts,
            SessionTokens sessionTokens,
            CloudClient cloudClient,
            GitHubSnapshotRefresh snapshots,
            Environment env,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.accounts = accounts;
        this.sessionTokens = sessionTokens;
        this.cloudClient = cloudClient;
        this.snapshots = snapshots;
        this.env = env;
        this.events = events;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    // ── GitHub Configuration Helpers ─────────────────────────────────────────

    public record BotIdentity(String login, String email) {}

    public BotIdentity botIdentity() {
        String slug = ChannelCryptoSupport.prop(env, "GITHUB_APP_SLUG").strip();
        if (slug.isEmpty()) return new BotIdentity("multica[bot]", "github@multica.ai");
        String login = slug + "[bot]";
        long id = botUserId;
        if (id == 0) {
            try {
                id = Long.parseLong(ChannelCryptoSupport.prop(env, "GITHUB_APP_BOT_USER_ID").strip());
            } catch (NumberFormatException ignored) {
            }
            if (id <= 0) {
                String path = "/users/" + org.springframework.web.util.UriUtils.encodePathSegment(login, StandardCharsets.UTF_8);
                var user = getGitHubApiJson(path, null, Duration.ofSeconds(5));
                if (user != null) id = user.path("id").asLong();
            }
            if (id > 0) botUserId = id;
        }
        return new BotIdentity(login, id > 0 ? id + "+" + login + "@users.noreply.github.com" : "github@multica.ai");
    }

    private String githubApiBase() {
        return stripTrailingSlash(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_GITHUB_API_BASE_URL", "https://api.github.com"));
    }

    private String githubOAuthBase() {
        return stripTrailingSlash(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_GITHUB_OAUTH_BASE_URL", "https://github.com"));
    }

    private String frontendOrigin() {
        return stripTrailingSlash(
                ChannelCryptoSupport.propOrDefault(env, "FRONTEND_ORIGIN", "http://localhost:3000"));
    }

    private boolean isGitHubUserOAuthConfigured() {
        return !ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_ID").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_SECRET").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_WEBHOOK_SECRET").isEmpty();
    }

    private boolean isGitHubAppConfigured() {
        return !ChannelCryptoSupport.prop(env, "GITHUB_APP_SLUG").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_WEBHOOK_SECRET").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_ID").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_SECRET").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_APP_ID").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_APP_PRIVATE_KEY").isEmpty();
    }

    private boolean isGitHubRepoBrowseConfigured() {
        return !ChannelCryptoSupport.prop(env, "GITHUB_APP_ID").isEmpty()
                && !ChannelCryptoSupport.prop(env, "GITHUB_APP_PRIVATE_KEY").isEmpty();
    }

    // ── 2.3.1 Personal GitHub Identity Routes (2 routes) ─────────────────────

    public Map<String, Object> myGitHubConnect(HttpServletRequest request, UUID userId) {
        ChannelCryptoSupport.requireHumanActor(request);
        if (!isGitHubUserOAuthConfigured()) {
            return Map.of("url", "", "configured", false);
        }
        boolean desktop = "1".equals(request.getParameter("desktop"));
        String secret = ChannelCryptoSupport.prop(env, "GITHUB_WEBHOOK_SECRET");
        SignedGitHubState signed = ChannelCryptoSupport.signGitHubUserState(userId, desktop, secret);
        String clientId = ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_ID");
        String authUrl = githubOAuthBase()
                + "/login/oauth/authorize?client_id="
                + URLEncoder.encode(clientId, StandardCharsets.UTF_8)
                + "&state="
                + URLEncoder.encode(signed.state(), StandardCharsets.UTF_8);
        Map<String, Object> resp = new LinkedHashMap<>(3);
        resp.put("url", authUrl);
        resp.put("configured", true);
        resp.put("connection_id", signed.connectionId());
        return resp;
    }

    public Accounts.User disconnectMyGitHub(HttpServletRequest request, UUID userId) {
        ChannelCryptoSupport.requireHumanActor(request);
        return jdbc.sql("""
                UPDATE "user"
                SET github_user_id = NULL, github_login = NULL, updated_at = now()
                WHERE id = ?
                RETURNING *
                """)
                .param(userId)
                .query(accounts::map)
                .single();
    }

    // ── 2.3.2 Workspace GitHub App Routes + Public /api/github/setup ─────────

    private record GitHubInstallationRow(
            UUID id,
            UUID workspaceId,
            long installationId,
            String accountLogin,
            String accountType,
            String accountAvatarUrl,
            UUID connectedById,
            Timestamp createdAt,
            String connectedByName) {}

    private GitHubInstallationRow mapGitHubInstallation(ResultSet rs, int rowNum) throws SQLException {
        return new GitHubInstallationRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getLong("installation_id"),
                rs.getString("account_login"),
                rs.getString("account_type"),
                rs.getString("account_avatar_url"),
                rs.getObject("connected_by_id", UUID.class),
                rs.getTimestamp("created_at"),
                hasColumn(rs, "connected_by") ? rs.getString("connected_by") : "");
    }

    private static boolean hasColumn(ResultSet rs, String col) {
        try {
            rs.findColumn(col);
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    private Map<String, Object> toGitHubInstallationResponse(
            GitHubInstallationRow row, boolean includeInstallationId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", row.id().toString());
        m.put("workspace_id", row.workspaceId().toString());
        if (includeInstallationId) {
            m.put("installation_id", row.installationId());
        }
        m.put("account_login", row.accountLogin());
        m.put("account_type", row.accountType());
        m.put("account_avatar_url", row.accountAvatarUrl());
        m.put("created_at", ChannelCryptoSupport.formatTimestamp(row.createdAt()));
        if (row.connectedByName() != null && !row.connectedByName().isEmpty()) {
            m.put("connected_by", row.connectedByName());
        }
        return m;
    }

    public Map<String, Object> listGitHubInstallations(ReadContext ctx) {
        boolean canManage = "owner".equals(ctx.role()) || "admin".equals(ctx.role());
        List<GitHubInstallationRow> rows = jdbc.sql("""
                SELECT gi.*, COALESCE(u.name, '')::text AS connected_by
                FROM github_installation gi
                LEFT JOIN member m ON m.user_id = gi.connected_by_id AND m.workspace_id = gi.workspace_id
                LEFT JOIN "user" u ON u.id = m.user_id
                WHERE gi.workspace_id = ?
                ORDER BY gi.created_at ASC
                """)
                .param(ctx.workspaceId())
                .query(this::mapGitHubInstallation)
                .list();

        List<Map<String, Object>> list = new ArrayList<>(rows.size());
        for (GitHubInstallationRow row : rows) {
            list.add(toGitHubInstallationResponse(row, canManage));
        }
        Map<String, Object> out = new LinkedHashMap<>(4);
        out.put("installations", list);
        out.put("configured", isGitHubAppConfigured());
        out.put("repository_browse_configured", isGitHubRepoBrowseConfigured());
        out.put("can_manage", canManage);
        return out;
    }

    public Map<String, Object> workspaceGitHubConnect(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        if (!isGitHubAppConfigured()) {
            return Map.of("url", "", "configured", false);
        }
        boolean desktop = "1".equals(request.getParameter("desktop"));
        String secret = ChannelCryptoSupport.prop(env, "GITHUB_WEBHOOK_SECRET");
        String slug = ChannelCryptoSupport.prop(env, "GITHUB_APP_SLUG");
        SignedGitHubState signed = ChannelCryptoSupport.signGitHubWorkspaceState(ctx.workspaceId(), desktop, secret);
        String installUrl = githubOAuthBase()
                + "/apps/"
                + URLEncoder.encode(slug, StandardCharsets.UTF_8)
                + "/installations/new?state="
                + URLEncoder.encode(signed.state(), StandardCharsets.UTF_8);
        Map<String, Object> out = new LinkedHashMap<>(3);
        out.put("url", installUrl);
        out.put("configured", true);
        out.put("connection_id", signed.connectionId());
        return out;
    }

    public ResponseEntity<?> githubSetupCallback(HttpServletRequest request) {
        String state = request.getParameter("state");
        String frontend = frontendOrigin();
        String defaultSettingsUrl = frontend + "/settings?tab=code";

        if (state == null || state.isBlank()) {
            return redirectFound(defaultSettingsUrl + "&github_error=missing_params");
        }
        String secret = ChannelCryptoSupport.prop(env, "GITHUB_WEBHOOK_SECRET");
        VerifiedGitHubState verified = ChannelCryptoSupport.verifyGitHubState(state.strip(), secret);
        if (verified == null) {
            return redirectFound(defaultSettingsUrl + "&github_error=invalid_state");
        }

        if (verified.userScope()) {
            return handleGitHubUserSetupCallback(
                    frontend,
                    UUID.fromString(verified.targetId()),
                    request.getParameter("code"),
                    verified.desktop());
        }

        return handleGitHubWorkspaceSetupCallback(
                request,
                frontend,
                UUID.fromString(verified.targetId()),
                verified.connectionId(),
                verified.desktop(),
                request.getParameter("installation_id"),
                request.getParameter("code"));
    }

    private ResponseEntity<?> handleGitHubUserSetupCallback(
            String frontend, UUID userId, String code, boolean desktop) {
        String profileUrl = frontend + "/settings?tab=profile&section=git-identity";
        if (code == null || code.isBlank()) {
            return failGitHubUserIdentity(profileUrl, "missing_authorization", desktop);
        }
        String clientId = ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_ID");
        String clientSecret = ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_SECRET");
        if (clientId.isEmpty() || clientSecret.isEmpty()) {
            return failGitHubUserIdentity(profileUrl, "verification_failed", desktop);
        }

        String userToken = exchangeGitHubOAuthCode(clientId, clientSecret, code.strip());
        if (userToken == null) {
            return failGitHubUserIdentity(profileUrl, "verification_failed", desktop);
        }
        try {
            JsonNode ghUser = getGitHubApiJson("/user", userToken);
            long ghId = ghUser == null ? 0L : ghUser.path("id").asLong(0L);
            String ghLogin = ghUser == null ? "" : ghUser.path("login").asText("").strip();
            if (ghId <= 0 || ghLogin.isEmpty()) {
                return failGitHubUserIdentity(profileUrl, "verification_failed", desktop);
            }
            int updated = jdbc.sql("""
                    UPDATE "user"
                    SET github_user_id = ?, github_login = ?, updated_at = now()
                    WHERE id = ? AND deleted_at IS NULL
                    """)
                    .params(ghId, ghLogin, userId)
                    .update();
            if (updated == 0) {
                return failGitHubUserIdentity(profileUrl, "verification_failed", desktop);
            }
            if (desktop) {
                return htmlPage(
                        200,
                        "GitHub linked",
                        "Your GitHub identity is linked. Return to Multica. You can close this tab.");
            }
            return redirectFound(profileUrl + "&github_linked=1");
        } finally {
            revokeGitHubUserOAuthToken(clientId, clientSecret, userToken);
        }
    }

    private ResponseEntity<?> failGitHubUserIdentity(String profileUrl, String errorCode, boolean desktop) {
        if (desktop) {
            return htmlPage(
                    400,
                    "GitHub link failed",
                    "Could not link your GitHub account. Return to Multica and try again. You can close this tab.");
        }
        return redirectFound(profileUrl + "&github_error=" + URLEncoder.encode(errorCode, StandardCharsets.UTF_8));
    }

    private ResponseEntity<?> handleGitHubWorkspaceSetupCallback(
            HttpServletRequest request,
            String frontend,
            UUID workspaceId,
            String connectionId,
            boolean desktop,
            String installationIdStr,
            String code) {
        String defaultSettingsUrl = frontend + "/settings?tab=code";
        if (installationIdStr == null || installationIdStr.isBlank()) {
            return redirectFound(defaultSettingsUrl + "&github_error=missing_params");
        }
        long installationId;
        try {
            installationId = Long.parseLong(installationIdStr.strip());
        } catch (NumberFormatException e) {
            return redirectFound(defaultSettingsUrl + "&github_error=bad_installation_id");
        }
        if (installationId <= 0) {
            return redirectFound(defaultSettingsUrl + "&github_error=bad_installation_id");
        }

        List<String> slugs = jdbc.sql("SELECT slug FROM workspace WHERE id = ?")
                .param(workspaceId)
                .query((rs, row) -> rs.getString("slug"))
                .list();
        if (slugs.isEmpty()) {
            return redirectFound(defaultSettingsUrl + "&github_error=bad_workspace");
        }
        String wsSettingsUrl = frontend + "/" + URLEncoder.encode(slugs.get(0), StandardCharsets.UTF_8) + "/settings?tab=code";

        List<GitHubInstallationRow> existingRows = jdbc.sql("""
                SELECT * FROM github_installation WHERE workspace_id = ? AND installation_id = ?
                """)
                .params(workspaceId, installationId)
                .query(this::mapGitHubInstallation)
                .list();

        GitHubInstallationRow inst;
        if (!existingRows.isEmpty()) {
            inst = existingRows.get(0);
        } else {
            String ownershipError = verifyGitHubInstallationOwnership(code, installationId);
            if (ownershipError != null) {
                return redirectFound(wsSettingsUrl + "&github_error=" + ownershipError);
            }
            AccountMetadata meta = fetchGitHubInstallationAccount(installationId);
            UUID connectedBy = resolveOptionalSessionUser(request);

            inst = jdbc.sql("""
                    INSERT INTO github_installation (
                        workspace_id, installation_id, account_login, account_type, account_avatar_url, connected_by_id
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT (workspace_id, installation_id) DO UPDATE SET
                        account_login = EXCLUDED.account_login,
                        account_type = EXCLUDED.account_type,
                        account_avatar_url = EXCLUDED.account_avatar_url,
                        connected_by_id = EXCLUDED.connected_by_id,
                        updated_at = now()
                    RETURNING *
                    """)
                    .params(
                            workspaceId,
                            installationId,
                            meta.login(),
                            meta.accountType(),
                            meta.avatarUrl(),
                            connectedBy)
                    .query(this::mapGitHubInstallation)
                    .single();

            inst = consumePendingGitHubInstallation(inst);
        }

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "github_installation:created",
                        workspaceId,
                        "system",
                        null,
                        Map.of(
                                "installation", toGitHubInstallationResponse(inst, false),
                                "connection_id", connectionId),
                        null));

        if (desktop) {
            return htmlPage(
                    200,
                    "GitHub connected",
                    "Return to Multica to confirm your repositories. You can close this tab.");
        }
        return redirectFound(wsSettingsUrl
                + "&github_connected=1&github_installation="
                + URLEncoder.encode(inst.id().toString(), StandardCharsets.UTF_8));
    }

    private GitHubInstallationRow consumePendingGitHubInstallation(GitHubInstallationRow inst) {
        List<Map<String, String>> pending = jdbc.sql("""
                SELECT account_login, account_type, account_avatar_url
                FROM github_pending_installation
                WHERE installation_id = ?
                """)
                .param(inst.installationId())
                .query((rs, row) -> {
                    Map<String, String> m = new LinkedHashMap<>();
                    m.put("login", rs.getString("account_login"));
                    m.put("type", rs.getString("account_type"));
                    m.put("avatar", rs.getString("account_avatar_url"));
                    return m;
                })
                .list();
        if (pending.isEmpty()) {
            return inst;
        }
        Map<String, String> p = pending.get(0);
        String acctType = (p.get("type") == null || p.get("type").isBlank()) ? "User" : p.get("type");
        GitHubInstallationRow refreshed = jdbc.sql("""
                INSERT INTO github_installation (
                    workspace_id, installation_id, account_login, account_type, account_avatar_url, connected_by_id
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (workspace_id, installation_id) DO UPDATE SET
                    account_login = EXCLUDED.account_login,
                    account_type = EXCLUDED.account_type,
                    account_avatar_url = EXCLUDED.account_avatar_url,
                    connected_by_id = EXCLUDED.connected_by_id,
                    updated_at = now()
                RETURNING *
                """)
                .params(
                        inst.workspaceId(),
                        inst.installationId(),
                        p.get("login"),
                        acctType,
                        p.get("avatar"),
                        inst.connectedById())
                .query(this::mapGitHubInstallation)
                .single();
        jdbc.sql("DELETE FROM github_pending_installation WHERE installation_id = ?")
                .param(inst.installationId())
                .update();
        return refreshed;
    }

    private String verifyGitHubInstallationOwnership(String code, long installationId) {
        if (code == null || code.isBlank()) {
            return "missing_authorization";
        }
        String clientId = ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_ID");
        String clientSecret = ChannelCryptoSupport.prop(env, "GITHUB_APP_CLIENT_SECRET");
        if (clientId.isEmpty() || clientSecret.isEmpty()) {
            return "verification_failed";
        }
        String userToken = exchangeGitHubOAuthCode(clientId, clientSecret, code.strip());
        if (userToken == null) {
            return "verification_failed";
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        try {
            for (int page = 1; page <= 20; page++) {
                var response = ownershipJson("/user/installations?per_page=100&page=" + page, userToken, deadline);
                var installations = response.path("installations");
                if (!installations.isArray()) return "verification_failed";
                for (JsonNode item : installations) {
                    if (item.path("id").asLong() != installationId) continue;
                    JsonNode account = item.path("account");
                    switch (account.path("type").asText("")) {
                        case "User" -> {
                            long user = ownershipJson("/user", userToken, deadline).path("id").asLong();
                            if (user > 0 && user == account.path("id").asLong()) return null;
                        }
                        case "Organization" -> {
                            var managed = repositoryIds("/user/installations/" + installationId + "/repositories",
                                    userToken, true, deadline);
                            if (managed.isEmpty()) return "installation_not_authorized";
                            var token = installationReadToken(installationId, remaining(deadline));
                            try {
                                var covered = repositoryIds("/installation/repositories", token.value(), false, deadline);
                                if (managed.equals(covered)) return null;
                            } finally {
                                revokeReadToken(token.value());
                            }
                        }
                    }
                    return "installation_not_authorized";
                }
                if (installations.size() < 100) break;
            }
            return "installation_not_authorized";
        } catch (IOException | GeneralSecurityException e) {
            return "verification_failed";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "verification_failed";
        } finally {
            revokeGitHubUserOAuthToken(clientId, clientSecret, userToken);
        }
    }

    private static Duration remaining(long deadline) throws IOException {
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) throw new IOException("Installation verification deadline exceeded");
        return Duration.ofNanos(nanos);
    }

    private JsonNode ownershipJson(String path, String token, long deadline) throws IOException {
        JsonNode data = getGitHubApiJson(path, token, remaining(deadline));
        if (data == null) throw new IOException("Installation verification failed");
        return data;
    }

    // A collaborator can see an installation. Binding it requires admin rights over its complete repository set.
    private Set<Long> repositoryIds(String path, String token, boolean requireAdmin, long deadline) throws IOException {
        Set<Long> ids = new LinkedHashSet<>();
        long total = -1;
        for (int page = 1; page <= 20; page++) {
            var response = ownershipJson(path + "?per_page=100&page=" + page, token, deadline);
            var count = response.path("total_count");
            var repositories = response.path("repositories");
            if (!count.isIntegralNumber() || count.asLong() <= 0 || (total >= 0 && total != count.asLong())
                    || !repositories.isArray() || repositories.isEmpty()) return Set.of();
            total = count.asLong();
            for (JsonNode repo : repositories) {
                long id = repo.path("id").asLong();
                if (id <= 0 || !ids.add(id) || (requireAdmin && !repo.at("/permissions/admin").booleanValue())) return Set.of();
            }
            if (ids.size() == total) return ids;
            if (ids.size() > total) return Set.of();
        }
        return Set.of();
    }

    private record ReadToken(String value, String selection) {}

    private ReadToken installationReadToken(long id, Duration timeout)
            throws IOException, GeneralSecurityException, InterruptedException {
        String appJwt = ChannelCryptoSupport.signGitHubAppJwt(ChannelCryptoSupport.prop(env, "GITHUB_APP_ID"),
                ChannelCryptoSupport.prop(env, "GITHUB_APP_PRIVATE_KEY"), Instant.now());
        if (appJwt.isEmpty()) throw new IOException("GitHub App not configured");
        var response = requestInstallationToken(id, appJwt, Map.of("permissions", Map.of("metadata", "read")), timeout);
        if (response.statusCode() != 201) throw new IOException("GitHub installation token unavailable");
        JsonNode data = ChannelCryptoSupport.JSON.readTree(response.body());
        String token = data.path("token").asText("").strip();
        if (token.isEmpty()) throw new IOException("GitHub installation token missing");
        return new ReadToken(token, data.path("repository_selection").asText("").strip());
    }

    private HttpResponse<byte[]> requestInstallationToken(long id, String appJwt, Map<String, ?> body, Duration timeout)
            throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(githubApiBase() + "/app/installations/" + id + "/access_tokens"))
                .timeout(timeout)
                .header("Accept", "application/vnd.github+json")
                .header("Authorization", "Bearer " + appJwt)
                .header("X-GitHub-Api-Version", "2022-11-28")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(ChannelCryptoSupport.JSON.writeValueAsBytes(body)))
                .build();
        return httpClient.send(request, ProviderResponses.bounded(4 << 20, timeout));
    }

    public record RepositoryGrant(long installation, String token) {
        @Override public String toString() { return "RepositoryGrant[installation=" + installation + "]"; }
    }

    public static final class GrantFailure extends RuntimeException {
        private GrantFailure(String message) { super(message); }
    }

    /** Restrict each managed run to the one repository covered by its workspace installation. */
    public RepositoryGrant grantRepository(UUID workspace, String owner, String repo, long deadlineNanos) {
        try {
            String jwt = ChannelCryptoSupport.signGitHubAppJwt(ChannelCryptoSupport.prop(env, "GITHUB_APP_ID"),
                    ChannelCryptoSupport.prop(env, "GITHUB_APP_PRIVATE_KEY"), Instant.now());
            if (jwt.isEmpty()) return null;
            var installations = jdbc.sql("""
                    SELECT installation_id FROM github_installation
                    WHERE workspace_id=? AND lower(account_login)=lower(?) ORDER BY created_at
                    """).params(workspace, owner).query(Long.class).list();
            for (long id : installations) {
                var permissions = new LinkedHashMap<>(Map.of(
                        "contents", "write", "pull_requests", "write", "metadata", "read", "issues", "write"));
                while (true) {
                    long nanos = Math.min(Duration.ofSeconds(15).toNanos(), deadlineNanos - System.nanoTime());
                    if (nanos <= 0) throw new IOException("Deadline reached");
                    var response = requestInstallationToken(id, jwt,
                            Map.of("repositories", List.of(repo), "permissions", permissions), Duration.ofNanos(nanos));
                    int status = response.statusCode();
                    if (status >= 400 && status < 500 && status != 408 && status != 429) {
                        String message = "";
                        if (response.body().length <= 16384) {
                            try {
                                message = ChannelCryptoSupport.JSON.readTree(response.body()).path("message").asText("");
                            } catch (IOException ignored) {
                            }
                        }
                        if (!message.toLowerCase(Locale.ROOT).contains("permissions requested are not granted")) break;
                        // Some installations predate the optional Issues permission.
                        if (permissions.remove("issues") != null) continue;
                        throw new GrantFailure("workspace GitHub App has not granted repository write permissions"
                                + "; approve Contents and Pull requests write access on GitHub, or add a manual repository token");
                    }
                    if (status != 201) throw new GrantFailure("create repository installation token: github status " + status);
                    var data = ChannelCryptoSupport.JSON.readTree(response.body());
                    String value = data.path("token").asText("").strip();
                    if (value.isEmpty()) throw new GrantFailure("github returned an empty repository installation token");
                    var repositories = data.path("repositories");
                    if (repositories.size() != 1 || !repo.equalsIgnoreCase(repositories.path(0).path("name").asText(""))
                            || !owner.equalsIgnoreCase(repositories.path(0).path("owner").path("login").asText(""))) {
                        throw new GrantFailure("repository installation token scope mismatch");
                    }
                    return new RepositoryGrant(id, value);
                }
            }
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new GrantFailure("GitHub installation token request interrupted");
        } catch (IOException | GeneralSecurityException e) {
            throw new GrantFailure("cannot create a GitHub repository installation token");
        }
    }

    private void revokeReadToken(String token) {
        try {
            var request = HttpRequest.newBuilder(URI.create(githubApiBase() + "/installation/token"))
                    .timeout(Duration.ofSeconds(5)).header("Accept", "application/vnd.github+json")
                    .header("Authorization", "Bearer " + token).DELETE().build();
            httpClient.send(request, HttpResponse.BodyHandlers.discarding());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException ignored) {
            // Revocation is best effort.
        }
    }

    private record AccountMetadata(String login, String accountType, String avatarUrl) {}

    private AccountMetadata fetchGitHubInstallationAccount(long installationId) {
        String appId = ChannelCryptoSupport.prop(env, "GITHUB_APP_ID");
        String pemKey = ChannelCryptoSupport.prop(env, "GITHUB_APP_PRIVATE_KEY");
        if (appId.isEmpty() || pemKey.isEmpty()) {
            return new AccountMetadata("unknown", "User", null);
        }
        try {
            String appJwt = ChannelCryptoSupport.signGitHubAppJwt(appId, pemKey, Instant.now());
            JsonNode json = getGitHubApiJson("/app/installations/" + installationId, appJwt);
            if (json == null) {
                return new AccountMetadata("unknown", "User", null);
            }
            JsonNode account = json.path("account");
            String login = account.path("login").asText("unknown").strip();
            String type = account.path("type").asText("User").strip();
            String avatar = account.path("avatar_url").asText("").strip();
            return new AccountMetadata(
                    login.isEmpty() ? "unknown" : login,
                    type.isEmpty() ? "User" : type,
                    avatar.isEmpty() ? null : avatar);
        } catch (Exception e) {
            LOG.warn("github: fetchInstallationAccount failed", e);
            return new AccountMetadata("unknown", "User", null);
        }
    }

    private UUID resolveOptionalSessionUser(HttpServletRequest request) {
        Object attr = request.getAttribute("multica.userId");
        if (attr instanceof UUID u) {
            return u;
        }
        try {
            String rawJwt = sessionTokens.extract(request).token();
            if (rawJwt != null && !rawJwt.isEmpty()) {
                return sessionTokens.parse(rawJwt).map(c -> UUID.fromString(c.userId())).orElse(null);
            }
        } catch (Exception ignored) {
            // Optional session on public setup callback.
        }
        return null;
    }

    private String exchangeGitHubOAuthCode(String clientId, String clientSecret, String code) {
        try {
            String payload = "client_id=" + URLEncoder.encode(clientId, StandardCharsets.UTF_8)
                    + "&client_secret=" + URLEncoder.encode(clientSecret, StandardCharsets.UTF_8)
                    + "&code=" + URLEncoder.encode(code, StandardCharsets.UTF_8);
            HttpRequest req = HttpRequest.newBuilder(URI.create(githubOAuthBase() + "/login/oauth/access_token"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(payload))
                    .build();
            var resp = httpClient.send(req, ProviderResponses.bounded(4 << 20, Duration.ofSeconds(10)));
            if (resp.statusCode() != 200) {
                return null;
            }
            JsonNode json = ChannelCryptoSupport.JSON.readTree(resp.body());
            String token = json.path("access_token").asText("").strip();
            return token.isEmpty() || !json.path("error").asText("").isEmpty() ? null : token;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return null;
        }
    }

    private JsonNode getGitHubApiJson(String pathAndQuery, String bearerToken) {
        return getGitHubApiJson(pathAndQuery, bearerToken, Duration.ofSeconds(10));
    }

    private JsonNode getGitHubApiJson(String pathAndQuery, String bearerToken, Duration timeout) {
        try {
            var builder = HttpRequest.newBuilder(URI.create(githubApiBase() + pathAndQuery))
                    .timeout(timeout)
                    .header("X-GitHub-Api-Version", "2022-11-28")
                    .header("Accept", "application/vnd.github+json")
                    .header("User-Agent", "multica");
            if (bearerToken != null) builder.header("Authorization", "Bearer " + bearerToken);
            HttpRequest req = builder.GET().build();
            HttpResponse<byte[]> resp = httpClient.send(req, ProviderResponses.bounded(4 << 20, timeout));
            if (resp.statusCode() != 200) {
                return null;
            }
            return ChannelCryptoSupport.JSON.readTree(resp.body());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return null;
        }
    }

    private void revokeGitHubUserOAuthToken(String clientId, String clientSecret, String accessToken) {
        try {
            String basic = Base64.getEncoder()
                    .encodeToString((clientId + ":" + clientSecret).getBytes(StandardCharsets.UTF_8));
            byte[] payload = ChannelCryptoSupport.JSON.writeValueAsBytes(Map.of("access_token", accessToken));
            HttpRequest req = HttpRequest.newBuilder(
                            URI.create(githubApiBase() + "/applications/" + clientId + "/token"))
                    .timeout(Duration.ofSeconds(5))
                    .header("Authorization", "Basic " + basic)
                    .header("Accept", "application/vnd.github+json")
                    .header("Content-Type", "application/json")
                    .method("DELETE", HttpRequest.BodyPublishers.ofByteArray(payload))
                    .build();
            httpClient.send(req, HttpResponse.BodyHandlers.discarding());
        } catch (Exception ignored) {
            // Best-effort cleanup.
        }
    }

    public Map<String, Object> listGitHubInstallationRepositories(
            HttpServletRequest request, ReadContext ctx, String installationRowIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());

        UUID rowUuid = ChannelCryptoSupport.parseUuidOrBadRequest(installationRowIdRaw, "installation id");
        List<GitHubInstallationRow> rows = jdbc.sql("SELECT * FROM github_installation WHERE id = ?")
                .param(rowUuid)
                .query(this::mapGitHubInstallation)
                .list();
        if (rows.isEmpty() || !ctx.workspaceId().equals(rows.get(0).workspaceId())) {
            throw new ChannelApiException(404, "github installation not found");
        }
        if (!isGitHubRepoBrowseConfigured()) {
            throw new ChannelApiException(
                    403,
                    "github_repository_browsing_not_configured",
                    "github repository browsing is not configured");
        }

        int page = parsePageParam(request.getParameter("page"), 1, 1, 100_000, "page");
        int perPage = parsePageParam(request.getParameter("per_page"), 100, 1, 100, "per_page");

        ReadToken token = null;
        try {
            token = installationReadToken(rows.get(0).installationId(), Duration.ofSeconds(10));
            JsonNode reposJson = getGitHubApiJson(
                    "/installation/repositories?page=" + page + "&per_page=" + perPage, token.value());
            if (reposJson == null) {
                throw new ChannelApiException(502, "failed to list github repositories");
            }

            int totalCount = reposJson.path("total_count").asInt(0);
            String selection = reposJson.path("repository_selection").asText(token.selection()).strip();
            List<Map<String, Object>> repos = new ArrayList<>();
            for (JsonNode r : reposJson.path("repositories")) {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("id", r.path("id").asLong());
                item.put("full_name", r.path("full_name").asText(""));
                item.put("html_url", r.path("html_url").asText(""));
                item.put("clone_url", r.path("clone_url").asText(""));
                item.put("description", r.path("description").isNull() ? "" : r.path("description").asText(""));
                item.put("private", r.path("private").asBoolean(false));
                item.put("archived", r.path("archived").asBoolean(false));
                item.put("default_branch", r.path("default_branch").asText("main"));
                repos.add(item);
            }

            Integer nextPage = ((long) page * perPage < totalCount && !repos.isEmpty()) ? page + 1 : null;
            Map<String, Object> out = new LinkedHashMap<>();
            if (!selection.isEmpty()) {
                out.put("repository_selection", selection);
            }
            out.put("repositories", repos);
            out.put("total_count", totalCount);
            out.put("next_page", nextPage);
            return out;
        } catch (ChannelApiException e) {
            throw e;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new ChannelApiException(502, "failed to list github repositories");
        } finally {
            if (token != null) revokeReadToken(token.value());
        }
    }

    public void deleteGitHubInstallation(HttpServletRequest request, ReadContext ctx, String installationRowIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        UUID rowUuid = ChannelCryptoSupport.parseUuidOrBadRequest(installationRowIdRaw, "installation id");
        jdbc.sql("DELETE FROM github_installation WHERE id = ? AND workspace_id = ?")
                .params(rowUuid, ctx.workspaceId())
                .update();
        WorkspaceEvent.publish(
                events, ctx, "github_installation:deleted", Map.of("id", rowUuid.toString()), null);
    }

    // ── 2.3.3 Self-Hosted VCS Connections (4 routes) ─────────────────────────

    private boolean isVcsAvailable() {
        return "true".equalsIgnoreCase(ChannelCryptoSupport.prop(env, "MULTICA_VCS_INTEGRATION_ENABLED"));
    }

    private record VcsConnectionRow(
            UUID id,
            UUID workspaceId,
            String provider,
            String instanceUrl,
            String accountLogin,
            String accessTokenEncrypted,
            String webhookSecretEncrypted,
            Timestamp createdAt) {}

    private VcsConnectionRow mapVcsConnection(ResultSet rs, int rowNum) throws SQLException {
        return new VcsConnectionRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getString("provider"),
                rs.getString("instance_url"),
                rs.getString("account_login"),
                rs.getString("access_token_encrypted"),
                rs.getString("webhook_secret_encrypted"),
                rs.getTimestamp("created_at"));
    }

    private Map<String, Object> toVcsConnectionResponse(VcsConnectionRow row, String oneTimeWebhookSecret) {
        String idStr = row.id().toString();
        String webhookPath = "/api/webhooks/vcs/" + idStr;
        String publicUrl = stripTrailingSlash(ChannelCryptoSupport.prop(env, "PUBLIC_URL"));
        String webhookUrl = publicUrl.isEmpty() ? "" : publicUrl + webhookPath;

        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", idStr);
        m.put("workspace_id", row.workspaceId().toString());
        m.put("provider", row.provider());
        m.put("instance_url", row.instanceUrl());
        m.put("account_login", row.accountLogin());
        m.put("webhook_url", webhookUrl);
        m.put("webhook_path", webhookPath);
        m.put("created_at", ChannelCryptoSupport.formatTimestamp(row.createdAt()));
        if (oneTimeWebhookSecret != null) {
            m.put("webhook_secret", oneTimeWebhookSecret);
        }
        return m;
    }

    public Map<String, Object> listVcsConnections(ReadContext ctx) {
        if (!isVcsAvailable()) {
            return Map.of(
                    "connections", List.of(),
                    "available", false,
                    "configured", false,
                    "can_manage", false);
        }
        boolean canManage = "owner".equals(ctx.role()) || "admin".equals(ctx.role());
        boolean configured = SecretBox.fromEnv(env, "MULTICA_VCS_SECRET_KEY") != null;
        List<VcsConnectionRow> rows = jdbc.sql("""
                SELECT * FROM vcs_connection WHERE workspace_id = ? ORDER BY created_at ASC
                """)
                .param(ctx.workspaceId())
                .query(this::mapVcsConnection)
                .list();
        List<Map<String, Object>> list = new ArrayList<>(rows.size());
        for (VcsConnectionRow row : rows) {
            list.add(toVcsConnectionResponse(row, null));
        }
        return Map.of(
                "connections", list,
                "available", true,
                "configured", configured,
                "can_manage", canManage);
    }

    public Map<String, Object> createVcsConnection(HttpServletRequest request, ReadContext ctx) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        if (!isVcsAvailable()) {
            throw new ChannelApiException(404, "not found");
        }
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_VCS_SECRET_KEY");
        if (box == null) {
            throw new ChannelApiException(403, "vcs_not_configured", "self-hosted VCS integration is not configured");
        }

        JsonNode body = ChannelCryptoSupport.readJsonObject(
                request, ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES, false, false);
        String provider = body.path("provider").asText("").strip().toLowerCase(Locale.ROOT);
        String rawUrl = body.path("instance_url").asText("").strip();
        String accessToken = body.path("access_token").asText("").strip();

        if (!SUPPORTED_VCS_PROVIDERS.contains(provider)) {
            throw new ChannelApiException(400, "provider must be forgejo, gitea, or gitlab");
        }
        if (accessToken.isEmpty()) {
            throw new ChannelApiException(400, "access_token is required");
        }
        String instanceUrl = normalizeVcsInstanceUrl(rawUrl);
        String accountLogin = verifyVcsAccessToken(provider, instanceUrl, accessToken);

        String webhookSecret = ChannelCryptoSupport.randomHex(32);
        String sealedToken = box.sealToBase64(accessToken);
        String sealedWebhookSecret = box.sealToBase64(webhookSecret);

        VcsConnectionRow saved = jdbc.sql("""
                INSERT INTO vcs_connection (
                    workspace_id, provider, instance_url, account_login,
                    access_token_encrypted, webhook_secret_encrypted, connected_by_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (workspace_id, instance_url) DO UPDATE SET
                    provider                 = EXCLUDED.provider,
                    account_login            = EXCLUDED.account_login,
                    access_token_encrypted   = EXCLUDED.access_token_encrypted,
                    webhook_secret_encrypted = EXCLUDED.webhook_secret_encrypted,
                    connected_by_id          = EXCLUDED.connected_by_id,
                    updated_at               = now()
                RETURNING *
                """)
                .params(
                        ctx.workspaceId(),
                        provider,
                        instanceUrl,
                        accountLogin,
                        sealedToken,
                        sealedWebhookSecret,
                        ctx.userId())
                .query(this::mapVcsConnection)
                .single();

        WorkspaceEvent.publish(
                events, ctx, "vcs_connection:created", Map.of("id", saved.id().toString()), null);
        return toVcsConnectionResponse(saved, webhookSecret);
    }

    private String normalizeVcsInstanceUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new ChannelApiException(400, "instance_url is required");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.strip());
        } catch (IllegalArgumentException e) {
            throw new ChannelApiException(400, "invalid instance_url");
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!"https".equals(scheme) && !"http".equals(scheme)) {
            throw new ChannelApiException(400, "instance_url must use http or https");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw new ChannelApiException(400, "instance_url host is required");
        }
        if (uri.getUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new ChannelApiException(400, "instance_url must not contain credentials, query, or fragment");
        }
        String path = uri.getPath() == null ? "" : stripTrailingSlash(uri.getPath());
        String portPart = uri.getPort() > 0 ? ":" + uri.getPort() : "";
        return scheme + "://" + uri.getHost().toLowerCase(Locale.ROOT) + portPart + path;
    }

    private String verifyVcsAccessToken(String provider, String instanceUrl, String accessToken) {
        boolean gitlab = "gitlab".equals(provider);
        String userEndpoint = instanceUrl + (gitlab ? "/api/v4/user" : "/api/v1/user");
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(userEndpoint))
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json")
                .GET();
        if (gitlab) {
            builder.header("PRIVATE-TOKEN", accessToken);
        } else {
            builder.header("Authorization", "token " + accessToken);
        }
        try {
            HttpResponse<byte[]> resp = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            if (resp.statusCode() == 401 || resp.statusCode() == 403) {
                throw new ChannelApiException(400, "provider rejected access_token");
            }
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                throw new ChannelApiException(502, "provider user lookup failed with HTTP " + resp.statusCode());
            }
            JsonNode json = ChannelCryptoSupport.JSON.readTree(resp.body());
            String login = json.path(gitlab ? "username" : "login")
                    .asText(json.path("username").asText(""))
                    .strip();
            if (login.isEmpty()) {
                throw new ChannelApiException(502, "provider returned empty user login");
            }
            return login;
        } catch (ChannelApiException e) {
            throw e;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new ChannelApiException(502, "failed to connect to VCS provider");
        }
    }

    public Map<String, Object> rotateVcsWebhook(HttpServletRequest request, ReadContext ctx, String connectionIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        if (!isVcsAvailable()) {
            throw new ChannelApiException(404, "not found");
        }
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_VCS_SECRET_KEY");
        if (box == null) {
            throw new ChannelApiException(403, "vcs_not_configured", "self-hosted VCS integration is not configured");
        }
        UUID connId = ChannelCryptoSupport.parseUuidOrBadRequest(connectionIdRaw, "connection id");
        String newSecret = ChannelCryptoSupport.randomHex(32);
        String sealed = box.sealToBase64(newSecret);

        List<VcsConnectionRow> updated = jdbc.sql("""
                UPDATE vcs_connection
                SET webhook_secret_encrypted = ?, updated_at = now()
                WHERE id = ? AND workspace_id = ?
                RETURNING *
                """)
                .params(sealed, connId, ctx.workspaceId())
                .query(this::mapVcsConnection)
                .list();
        if (updated.isEmpty()) {
            throw new ChannelApiException(404, "vcs connection not found");
        }
        WorkspaceEvent.publish(
                events, ctx, "vcs_connection:created", Map.of("id", connId.toString()), null);
        return toVcsConnectionResponse(updated.get(0), newSecret);
    }

    public void deleteVcsConnection(HttpServletRequest request, ReadContext ctx, String connectionIdRaw) {
        ChannelCryptoSupport.requireHumanActor(request);
        ChannelCryptoSupport.requireAdminOrOwner(ctx.role());
        if (!isVcsAvailable()) {
            throw new ChannelApiException(404, "not found");
        }
        UUID connId = ChannelCryptoSupport.parseUuidOrBadRequest(connectionIdRaw, "connection id");
        jdbc.sql(DELETE_VCS_CONNECTION_SQL)
                .param("id", connId)
                .param("workspace_id", ctx.workspaceId())
                .update();
        WorkspaceEvent.publish(
                events, ctx, "vcs_connection:deleted", Map.of("id", connId.toString()), null);
    }

    // ── 2.4.1 Public GitHub Webhook (POST /api/webhooks/github) ──────────────

    public ResponseEntity<?> handleGitHubWebhook(HttpServletRequest request) {
        String secret = ChannelCryptoSupport.prop(env, "GITHUB_WEBHOOK_SECRET");
        if (secret.isEmpty()) {
            return ResponseEntity.status(404)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "github webhook not configured"));
        }
        byte[] body = ChannelCryptoSupport.readBoundedBytes(request, ChannelCryptoSupport.MAX_VCS_WEBHOOK_BYTES);
        String sigHeader = request.getHeader("X-Hub-Signature-256");
        if (sigHeader == null || !sigHeader.startsWith("sha256=")) {
            return ResponseEntity.status(401)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "invalid signature"));
        }
        String hexSig = sigHeader.substring("sha256=".length()).strip();
        if (!ChannelCryptoSupport.verifyHmacSha256Hex(secret, body, hexSig)) {
            return ResponseEntity.status(401)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "invalid signature"));
        }

        String ghEvent = request.getHeader("X-GitHub-Event");
        ghEvent = ghEvent == null ? "" : ghEvent.strip();
        if ("ping".equals(ghEvent)) {
            return ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("ok", "pong"));
        }

        try {
            if ("installation".equals(ghEvent)) {
                processGitHubInstallationWebhook(body);
            } else if ("pull_request".equals(ghEvent)) {
                processGitHubPullRequestWebhook(body);
            } else if (snapshots.enabled() && Set.of("check_suite", "check_run", "status", "workflow_run").contains(ghEvent)) {
                snapshots.onCiEvent(ChannelCryptoSupport.JSON.readTree(body));
            }
        } catch (Exception e) {
            LOG.warn("github webhook processing failed for event={}", ghEvent, e);
        }
        return ResponseEntity.accepted().build();
    }

    private void processGitHubInstallationWebhook(byte[] body) throws IOException {
        JsonNode root = ChannelCryptoSupport.JSON.readTree(body);
        String action = root.path("action").asText("").strip();
        JsonNode instNode = root.path("installation");
        long instId = instNode.path("id").asLong(0L);
        if (instId <= 0) {
            return;
        }
        if ("deleted".equals(action) || "suspend".equals(action)) {
            List<Map<String, UUID>> deleted = jdbc.sql("""
                    DELETE FROM github_installation WHERE installation_id = ? RETURNING id, workspace_id
                    """)
                    .param(instId)
                    .query((rs, row) -> Map.of(
                            "id", rs.getObject("id", UUID.class),
                            "workspace_id", rs.getObject("workspace_id", UUID.class)))
                    .list();
            jdbc.sql("DELETE FROM github_pending_installation WHERE installation_id = ?")
                    .param(instId)
                    .update();
            for (Map<String, UUID> d : deleted) {
                WorkspaceEvent.publish(
                        events,
                        new WorkspaceEvent(
                                "github_installation:deleted",
                                d.get("workspace_id"),
                                "system",
                                null,
                                Map.of("id", d.get("id").toString()),
                                null));
            }
        } else if ("created".equals(action) || "new_permissions_accepted".equals(action) || "unsuspend".equals(action)) {
            JsonNode acct = instNode.path("account");
            String login = acct.path("login").asText("unknown").strip();
            String type = acct.path("type").asText("User").strip();
            String avatar = acct.path("avatar_url").asText("").strip();
            String avatarOrNull = avatar.isEmpty() ? null : avatar;

            List<GitHubInstallationRow> updated = jdbc.sql("""
                    UPDATE github_installation
                    SET account_login = ?, account_type = ?, account_avatar_url = ?, updated_at = now()
                    WHERE installation_id = ?
                    RETURNING *
                    """)
                    .params(login, type.isEmpty() ? "User" : type, avatarOrNull, instId)
                    .query(this::mapGitHubInstallation)
                    .list();
            if (updated.isEmpty()) {
                jdbc.sql("""
                        INSERT INTO github_pending_installation (
                            installation_id, account_login, account_type, account_avatar_url
                        ) VALUES (?, ?, ?, ?)
                        ON CONFLICT (installation_id) DO UPDATE SET
                            account_login = EXCLUDED.account_login,
                            account_type = EXCLUDED.account_type,
                            account_avatar_url = EXCLUDED.account_avatar_url,
                            updated_at = now()
                        """)
                        .params(instId, login, type.isEmpty() ? "User" : type, avatarOrNull)
                        .update();
            } else {
                for (GitHubInstallationRow row : updated) {
                    WorkspaceEvent.publish(
                            events,
                            new WorkspaceEvent(
                                    "github_installation:created",
                                    row.workspaceId(),
                                    "system",
                                    null,
                                    Map.of("installation", toGitHubInstallationResponse(row, false)),
                                    null));
                }
            }
        }
    }

    private void processGitHubPullRequestWebhook(byte[] body) throws IOException {
        JsonNode root = ChannelCryptoSupport.JSON.readTree(body);
        long instId = root.path("installation").path("id").asLong(0L);
        if (instId <= 0) {
            return;
        }
        List<GitHubInstallationRow> insts = jdbc.sql("""
                SELECT * FROM github_installation WHERE installation_id = ? ORDER BY created_at ASC, id ASC
                """)
                .param(instId)
                .query(this::mapGitHubInstallation)
                .list();
        if (insts.isEmpty()) {
            return;
        }

        String action = root.path("action").asText("");
        JsonNode prNode = root.path("pull_request");
        JsonNode repoNode = root.path("repository");
        String repoOwner = repoNode.path("owner").path("login").asText("").strip();
        String repoName = repoNode.path("name").asText("").strip();
        int prNumber = prNode.path("number").asInt(0);
        if (repoOwner.isEmpty() || repoName.isEmpty() || prNumber <= 0) {
            return;
        }

        String title = prNode.path("title").asText("");
        String prBody = prNode.path("body").asText("");
        String rawState = prNode.path("state").asText("open");
        boolean draft = prNode.path("draft").asBoolean(false);
        boolean merged = prNode.path("merged").asBoolean(false);
        String state = merged ? "merged" : ("closed".equals(rawState) ? "closed" : (draft ? "draft" : "open"));
        String htmlUrl = prNode.path("html_url").asText("");
        String branch = emptyToNull(prNode.path("head").path("ref").asText(""));
        String headSha = prNode.path("head").path("sha").asText("");
        String authorLogin = emptyToNull(prNode.path("user").path("login").asText(""));
        String authorAvatar = emptyToNull(prNode.path("user").path("avatar_url").asText(""));
        Timestamp mergedAt = ChannelCryptoSupport.parseOptionalIsoTimestamp(prNode.path("merged_at").asText(null));
        Timestamp closedAt = ChannelCryptoSupport.parseOptionalIsoTimestamp(prNode.path("closed_at").asText(null));
        Timestamp prCreatedAt = ChannelCryptoSupport.parseRequiredIsoTimestamp(prNode.path("created_at").asText(null));
        Timestamp prUpdatedAt = ChannelCryptoSupport.parseRequiredIsoTimestamp(prNode.path("updated_at").asText(null));
        int additions = prNode.path("additions").asInt(0);
        int deletions = prNode.path("deletions").asInt(0);
        int changedFiles = prNode.path("changed_files").asInt(0);

        boolean baseRefChanged = !root.path("changes").path("base").path("ref").path("from").asText("").isEmpty();
        boolean clearMergeable = "opened".equals(action)
                || "synchronize".equals(action)
                || "reopened".equals(action)
                || ("edited".equals(action) && baseRefChanged);
        String mergeableState = clearMergeable ? null : emptyToNull(prNode.path("mergeable_state").asText(""));

        List<String> claimedIdents = extractClaimedIdentifiers(title, prBody, branch == null ? "" : branch);

        for (GitHubInstallationRow inst : insts) {
            UUID wsId = inst.workspaceId();
            String prevState = jdbc.sql("""
                    SELECT state FROM github_pull_request
                    WHERE workspace_id = ? AND repo_owner = ? AND repo_name = ? AND pr_number = ?
                    """)
                    .params(wsId, repoOwner, repoName, prNumber)
                    .query((rs, r) -> rs.getString("state"))
                    .list()
                    .stream()
                    .findFirst()
                    .orElse("");

            record UpdatedPr(UUID id, String mergeableState, boolean snapshotAvailable) {}
            List<UpdatedPr> upserted = jdbc.sql("""
                    INSERT INTO github_pull_request (
                        workspace_id, installation_id, repo_owner, repo_name, pr_number,
                        title, state, html_url, branch, author_login, author_avatar_url,
                        merged_at, closed_at, pr_created_at, pr_updated_at,
                        head_sha, mergeable_state, additions, deletions, changed_files
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (workspace_id, repo_owner, repo_name, pr_number) DO UPDATE SET
                        installation_id = EXCLUDED.installation_id,
                        title = EXCLUDED.title,
                        state = EXCLUDED.state,
                        html_url = EXCLUDED.html_url,
                        branch = EXCLUDED.branch,
                        author_login = EXCLUDED.author_login,
                        author_avatar_url = EXCLUDED.author_avatar_url,
                        merged_at = EXCLUDED.merged_at,
                        closed_at = EXCLUDED.closed_at,
                        pr_updated_at = EXCLUDED.pr_updated_at,
                        head_sha = EXCLUDED.head_sha,
                        mergeable_state = CASE
                            WHEN ?::boolean THEN NULL
                            WHEN EXCLUDED.mergeable_state IS NOT NULL THEN EXCLUDED.mergeable_state
                            ELSE github_pull_request.mergeable_state
                        END,
                        additions = EXCLUDED.additions,
                        deletions = EXCLUDED.deletions,
                        changed_files = EXCLUDED.changed_files,
                        updated_at = now()
                    WHERE EXCLUDED.pr_updated_at >= github_pull_request.pr_updated_at
                    RETURNING id, mergeable_state, snapshot_fetched_at, head_sha, snapshot_head_sha
                    """)
                    .params(
                            wsId,
                            instId,
                            repoOwner,
                            repoName,
                            prNumber,
                            title,
                            state,
                            htmlUrl,
                            branch,
                            authorLogin,
                            authorAvatar,
                            mergedAt,
                            closedAt,
                            prCreatedAt,
                            prUpdatedAt,
                            headSha,
                            mergeableState,
                            additions,
                            deletions,
                            changedFiles,
                            clearMergeable)
                    .query((rs, r) -> new UpdatedPr(rs.getObject("id", UUID.class), rs.getString("mergeable_state"),
                            snapshots.configured() && rs.getTimestamp("snapshot_fetched_at") != null
                                    && rs.getString("head_sha") != null && !rs.getString("head_sha").isEmpty()
                                    && rs.getString("head_sha").equals(rs.getString("snapshot_head_sha"))))
                    .list();
            if (upserted.isEmpty()) {
                continue;
            }
            var stored = upserted.getFirst();
            UUID prId = stored.id();

            List<String> linkedIssueIds = reconcileAndAutoCompletePr(
                    wsId, prId, state, prevState, claimedIdents, true);

            Map<String, Object> prResp = buildPullRequestBroadcastPayload(
                    prId,
                    "github",
                    wsId,
                    repoOwner,
                    repoName,
                    prNumber,
                    title,
                    state,
                    htmlUrl,
                    branch,
                    authorLogin,
                    authorAvatar,
                    mergedAt,
                    closedAt,
                    prCreatedAt,
                    prUpdatedAt,
                    stored.mergeableState(),
                    additions,
                    deletions,
                    changedFiles);
            prResp.put("snapshot_available", stored.snapshotAvailable());
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "pull_request:updated",
                            wsId,
                            "system",
                            null,
                            Map.of("pull_request", prResp, "linked_issue_ids", linkedIssueIds),
                            null));
        }
        snapshots.onPullRequest(instId, repoOwner, repoName, prNumber, merged && "closed".equals(action));
    }

    // ── 2.4.2 Public Self-Hosted VCS Webhook (POST /api/webhooks/vcs/{connectionId}) ──

    public ResponseEntity<?> handleVcsWebhook(HttpServletRequest request, String connectionIdRaw) {
        if (!isVcsAvailable()) {
            return ResponseEntity.status(404)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "unknown connection"));
        }
        SecretBox box = SecretBox.fromEnv(env, "MULTICA_VCS_SECRET_KEY");
        if (box == null) {
            return ResponseEntity.status(404)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "unknown connection"));
        }
        UUID connId = ChannelCryptoSupport.parseUuidOrBadRequest(connectionIdRaw, "connection id");
        byte[] body = ChannelCryptoSupport.readBoundedBytes(request, ChannelCryptoSupport.MAX_VCS_WEBHOOK_BYTES);

        List<VcsConnectionRow> conns = jdbc.sql("SELECT * FROM vcs_connection WHERE id = ?")
                .param(connId)
                .query(this::mapVcsConnection)
                .list();
        if (conns.isEmpty()) {
            return ResponseEntity.status(404)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "unknown connection"));
        }
        VcsConnectionRow conn = conns.get(0);
        String webhookSecret = box.openBase64ToString(conn.webhookSecretEncrypted());

        if (!verifyVcsWebhookSignature(conn.provider(), webhookSecret, request, body)) {
            return ResponseEntity.status(401)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "invalid signature"));
        }

        if ("gitlab".equals(conn.provider()) && "System Hook".equals(request.getHeader("X-Gitlab-Event"))) {
            ResponseEntity<?> gateResp = verifyGitLabSystemHookAccess(conn, box, body);
            if (gateResp != null) {
                return gateResp;
            }
        }

        try {
            processVcsWebhookEvent(conn, request, body);
        } catch (Exception e) {
            LOG.warn("vcs webhook processing failed for provider={}", conn.provider(), e);
        }
        return ResponseEntity.accepted().build();
    }

    private boolean verifyVcsWebhookSignature(
            String provider, String secret, HttpServletRequest request, byte[] body) {
        if ("gitlab".equals(provider)) {
            String token = request.getHeader("X-Gitlab-Token");
            return token != null && ChannelCryptoSupport.constantTimeEquals(secret, token);
        }
        String sig = request.getHeader("X-Gitea-Signature");
        if (sig == null || sig.isBlank()) {
            sig = request.getHeader("X-Forgejo-Signature");
        }
        if (sig == null || sig.isBlank()) {
            return false;
        }
        String normalized = sig.startsWith("sha256=") ? sig.substring("sha256=".length()) : sig;
        return ChannelCryptoSupport.verifyHmacSha256Hex(secret, body, normalized);
    }

    private ResponseEntity<?> verifyGitLabSystemHookAccess(
            VcsConnectionRow conn, SecretBox box, byte[] body) {
        JsonNode root;
        try {
            root = ChannelCryptoSupport.JSON.readTree(body);
        } catch (IOException e) {
            return ResponseEntity.accepted().build();
        }
        String pathWithNamespace = root.path("project").path("path_with_namespace").asText("").strip();
        int slash = pathWithNamespace.lastIndexOf('/');
        if (slash <= 0 || slash == pathWithNamespace.length() - 1) {
            return ResponseEntity.accepted().build();
        }
        String owner = pathWithNamespace.substring(0, slash);
        String repo = pathWithNamespace.substring(slash + 1);

        List<String> wsReposJson = jdbc.sql("SELECT COALESCE(repos::text, '[]') AS repos FROM workspace WHERE id = ?")
                .param(conn.workspaceId())
                .query((rs, r) -> rs.getString("repos"))
                .list();
        if (wsReposJson.isEmpty()) {
            return ResponseEntity.status(503)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "workspace lookup failed"));
        }
        if (!gitLabSystemHookRepoAllowed(wsReposJson.get(0), conn.instanceUrl(), owner, repo)) {
            return ResponseEntity.accepted().build();
        }
        String token = box.openBase64ToString(conn.accessTokenEncrypted());
        String encodedProject = URLEncoder.encode(owner + "/" + repo, StandardCharsets.UTF_8);
        HttpRequest req = HttpRequest.newBuilder(
                        URI.create(conn.instanceUrl() + "/api/v4/projects/" + encodedProject))
                .timeout(Duration.ofSeconds(5))
                .header("PRIVATE-TOKEN", token)
                .header("Accept", "application/json")
                .GET()
                .build();
        try {
            HttpResponse<byte[]> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
            if (resp.statusCode() == 404 || resp.statusCode() == 401 || resp.statusCode() == 403) {
                return ResponseEntity.accepted().build();
            }
            if (resp.statusCode() >= 500) {
                return ResponseEntity.status(503)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(Map.of("error", "repository access lookup failed"));
            }
            return null;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return ResponseEntity.status(503)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "repository access lookup failed"));
        }
    }

    private static boolean gitLabSystemHookRepoAllowed(
            String reposJson, String instanceUrl, String owner, String name) {
        try {
            JsonNode arr = ChannelCryptoSupport.JSON.readTree(reposJson);
            if (!arr.isArray()) {
                return false;
            }
            URI instance = URI.create(instanceUrl);
            String instPath = instance.getPath() == null ? "" : stripTrailingSlash(instance.getPath());
            if (instPath.startsWith("/")) {
                instPath = instPath.substring(1);
            }
            String want = (instPath.isEmpty() ? "" : instPath + "/") + owner + "/" + name;
            for (JsonNode r : arr) {
                String url = r.path("url").asText("").strip();
                if (url.isEmpty() || !url.contains("://")) {
                    continue;
                }
                URI repoUri = URI.create(url);
                if (!instance.getScheme().equalsIgnoreCase(repoUri.getScheme())
                        || !instance.getHost().equalsIgnoreCase(repoUri.getHost())
                        || instance.getPort() != repoUri.getPort()) {
                    continue;
                }
                String rPath = repoUri.getPath() == null ? "" : repoUri.getPath();
                while (rPath.startsWith("/")) {
                    rPath = rPath.substring(1);
                }
                if (rPath.endsWith(".git")) {
                    rPath = rPath.substring(0, rPath.length() - 4);
                }
                if (want.equals(rPath)) {
                    return true;
                }
            }
        } catch (Exception ignored) {
            return false;
        }
        return false;
    }

    private void processVcsWebhookEvent(
            VcsConnectionRow conn, HttpServletRequest request, byte[] body) throws IOException {
        JsonNode root = ChannelCryptoSupport.JSON.readTree(body);
        if ("gitlab".equals(conn.provider())) {
            String glEvent = request.getHeader("X-Gitlab-Event");
            String objKind = root.path("object_kind").asText(root.path("event_type").asText(""));
            if ("Merge Request Hook".equals(glEvent) || "merge_request".equals(objKind)) {
                mirrorGitLabMergeRequest(conn, root);
            } else if ("Pipeline Hook".equals(glEvent) || "pipeline".equals(objKind) || "build".equals(objKind)) {
                mirrorGitLabPipelineStatus(conn, root);
            }
        } else {
            String gtEvent = request.getHeader("X-Gitea-Event");
            if (gtEvent == null || gtEvent.isBlank()) {
                gtEvent = request.getHeader("X-Forgejo-Event");
            }
            gtEvent = gtEvent == null ? "" : gtEvent.strip();
            if ("pull_request".equals(gtEvent) || root.has("pull_request")) {
                mirrorForgejoPullRequest(conn, root);
            } else if ("status".equals(gtEvent)) {
                mirrorForgejoCommitStatus(conn, root);
            }
        }
    }

    private void mirrorForgejoPullRequest(VcsConnectionRow conn, JsonNode root) {
        JsonNode pr = root.path("pull_request");
        JsonNode repo = root.path("repository");
        String fullName = repo.path("full_name").asText("");
        int slash = fullName.lastIndexOf('/');
        String owner = slash > 0
                ? fullName.substring(0, slash)
                : repo.path("owner").path("login").asText(repo.path("owner").path("username").asText(""));
        String name = slash > 0 ? fullName.substring(slash + 1) : repo.path("name").asText("");
        int number = pr.path("number").asInt(root.path("number").asInt(0));
        if (owner.isEmpty() || name.isEmpty() || number <= 0) {
            return;
        }
        boolean merged = pr.path("merged").asBoolean(false);
        boolean draft = pr.path("draft").asBoolean(false);
        String rawState = pr.path("state").asText("open");
        String state = merged ? "merged" : ("closed".equals(rawState) ? "closed" : (draft ? "draft" : "open"));

        upsertAndLinkVcsPullRequest(
                conn,
                owner,
                name,
                number,
                pr.path("title").asText(""),
                pr.path("body").asText(""),
                state,
                pr.path("html_url").asText(""),
                emptyToNull(pr.path("head").path("ref").asText("")),
                pr.path("head").path("sha").asText(""),
                emptyToNull(pr.path("user").path("login").asText(pr.path("user").path("username").asText(""))),
                emptyToNull(pr.path("user").path("avatar_url").asText("")),
                ChannelCryptoSupport.parseOptionalIsoTimestamp(pr.path("merged_at").asText(null)),
                ChannelCryptoSupport.parseOptionalIsoTimestamp(pr.path("closed_at").asText(null)),
                ChannelCryptoSupport.parseRequiredIsoTimestamp(pr.path("created_at").asText(null)),
                ChannelCryptoSupport.parseRequiredIsoTimestamp(pr.path("updated_at").asText(null)),
                pr.path("additions").asInt(0),
                pr.path("deletions").asInt(0),
                pr.path("changed_files").asInt(0));
    }

    private void mirrorGitLabMergeRequest(VcsConnectionRow conn, JsonNode root) {
        JsonNode attrs = root.path("object_attributes");
        JsonNode proj = root.path("project");
        String pathWithNs = proj.path("path_with_namespace").asText("");
        int slash = pathWithNs.lastIndexOf('/');
        if (slash <= 0) {
            return;
        }
        String owner = pathWithNs.substring(0, slash);
        String name = pathWithNs.substring(slash + 1);
        int number = attrs.path("iid").asInt(0);
        if (number <= 0) {
            return;
        }
        String rawState = attrs.path("state").asText("opened");
        boolean draft = attrs.path("draft").asBoolean(attrs.path("work_in_progress").asBoolean(false));
        String state = switch (rawState) {
            case "merged" -> "merged";
            case "closed" -> "closed";
            default -> draft ? "draft" : "open";
        };
        JsonNode user = root.path("user");
        upsertAndLinkVcsPullRequest(
                conn,
                owner,
                name,
                number,
                attrs.path("title").asText(""),
                attrs.path("description").asText(""),
                state,
                attrs.path("url").asText(""),
                emptyToNull(attrs.path("source_branch").asText("")),
                attrs.path("last_commit").path("id").asText(""),
                emptyToNull(user.path("username").asText("")),
                emptyToNull(user.path("avatar_url").asText("")),
                ChannelCryptoSupport.parseOptionalIsoTimestamp(attrs.path("merged_at").asText(null)),
                ChannelCryptoSupport.parseOptionalIsoTimestamp(attrs.path("closed_at").asText(null)),
                ChannelCryptoSupport.parseRequiredIsoTimestamp(attrs.path("created_at").asText(null)),
                ChannelCryptoSupport.parseRequiredIsoTimestamp(attrs.path("updated_at").asText(null)),
                0,
                0,
                0);
    }

    private void upsertAndLinkVcsPullRequest(
            VcsConnectionRow conn,
            String repoOwner,
            String repoName,
            int prNumber,
            String title,
            String body,
            String state,
            String htmlUrl,
            String branch,
            String headSha,
            String authorLogin,
            String authorAvatar,
            Timestamp mergedAt,
            Timestamp closedAt,
            Timestamp prCreatedAt,
            Timestamp prUpdatedAt,
            int additions,
            int deletions,
            int changedFiles) {
        String prevState = jdbc.sql("""
                SELECT state FROM vcs_pull_request
                WHERE connection_id = ? AND repo_owner = ? AND repo_name = ? AND pr_number = ?
                """)
                .params(conn.id(), repoOwner, repoName, prNumber)
                .query((rs, r) -> rs.getString("state"))
                .list()
                .stream()
                .findFirst()
                .orElse("");

        record UpsertedVcsPr(UUID id, Timestamp storedUpdatedAt) {}

        UpsertedVcsPr upserted = jdbc.sql("""
                INSERT INTO vcs_pull_request (
                    workspace_id, connection_id, provider, repo_owner, repo_name, pr_number,
                    title, state, html_url, branch, author_login, author_avatar_url,
                    merged_at, closed_at, pr_created_at, pr_updated_at,
                    additions, deletions, changed_files, head_sha
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (connection_id, repo_owner, repo_name, pr_number) DO UPDATE SET
                    workspace_id      = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.workspace_id      ELSE vcs_pull_request.workspace_id      END,
                    provider          = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.provider          ELSE vcs_pull_request.provider          END,
                    title             = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.title             ELSE vcs_pull_request.title             END,
                    state             = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.state             ELSE vcs_pull_request.state             END,
                    html_url          = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.html_url          ELSE vcs_pull_request.html_url          END,
                    branch            = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.branch            ELSE vcs_pull_request.branch            END,
                    author_login      = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.author_login      ELSE vcs_pull_request.author_login      END,
                    author_avatar_url = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.author_avatar_url ELSE vcs_pull_request.author_avatar_url END,
                    merged_at         = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.merged_at         ELSE vcs_pull_request.merged_at         END,
                    closed_at         = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.closed_at         ELSE vcs_pull_request.closed_at         END,
                    pr_updated_at     = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.pr_updated_at     ELSE vcs_pull_request.pr_updated_at     END,
                    additions         = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.additions         ELSE vcs_pull_request.additions         END,
                    deletions         = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.deletions         ELSE vcs_pull_request.deletions         END,
                    changed_files     = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.changed_files     ELSE vcs_pull_request.changed_files     END,
                    head_sha          = CASE WHEN EXCLUDED.pr_updated_at >= vcs_pull_request.pr_updated_at THEN EXCLUDED.head_sha          ELSE vcs_pull_request.head_sha          END,
                    updated_at        = now()
                RETURNING id, pr_updated_at
                """)
                .params(
                        conn.workspaceId(),
                        conn.id(),
                        conn.provider(),
                        repoOwner,
                        repoName,
                        prNumber,
                        title,
                        state,
                        htmlUrl,
                        branch,
                        authorLogin,
                        authorAvatar,
                        mergedAt,
                        closedAt,
                        prCreatedAt,
                        prUpdatedAt,
                        additions,
                        deletions,
                        changedFiles,
                        headSha)
                .query((rs, r) -> new UpsertedVcsPr(
                        rs.getObject("id", UUID.class), rs.getTimestamp("pr_updated_at")))
                .single();

        if (upserted.storedUpdatedAt() != null && upserted.storedUpdatedAt().after(prUpdatedAt)) {
            return;
        }

        List<String> claimed = extractClaimedIdentifiers(title, body, branch == null ? "" : branch);
        List<String> linkedIds = reconcileAndAutoCompletePr(
                conn.workspaceId(), upserted.id(), state, prevState, claimed, false);

        Map<String, Object> prResp = buildPullRequestBroadcastPayload(
                upserted.id(),
                conn.provider(),
                conn.workspaceId(),
                repoOwner,
                repoName,
                prNumber,
                title,
                state,
                htmlUrl,
                branch,
                authorLogin,
                authorAvatar,
                mergedAt,
                closedAt,
                prCreatedAt,
                prUpdatedAt,
                null,
                additions,
                deletions,
                changedFiles);

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "pull_request:updated",
                        conn.workspaceId(),
                        "system",
                        null,
                        Map.of("pull_request", prResp, "linked_issue_ids", linkedIds),
                        null));
    }

    private void mirrorForgejoCommitStatus(VcsConnectionRow conn, JsonNode root) {
        String sha = root.path("sha").asText("").strip();
        String rawState = root.path("state").asText("").strip().toLowerCase(Locale.ROOT);
        String context = root.path("context").asText("default").strip();
        if (sha.isEmpty() || rawState.isEmpty()) {
            return;
        }
        String normState = switch (rawState) {
            case "success" -> "passed";
            case "failure", "error" -> "failed";
            default -> "pending";
        };
        upsertAndBroadcastVcsCiStatus(
                conn,
                sha,
                context.isEmpty() ? "default" : context,
                normState,
                emptyToNull(root.path("target_url").asText("")),
                emptyToNull(root.path("description").asText("")),
                ChannelCryptoSupport.parseRequiredIsoTimestamp(root.path("updated_at").asText(null)));
    }

    private void mirrorGitLabPipelineStatus(VcsConnectionRow conn, JsonNode root) {
        JsonNode attrs = root.path("object_attributes");
        String sha = attrs.path("sha").asText(root.path("sha").asText("")).strip();
        String rawStatus = attrs.path("status").asText(root.path("build_status").asText("")).strip().toLowerCase(Locale.ROOT);
        if (sha.isEmpty() || rawStatus.isEmpty()) {
            return;
        }
        String normState = switch (rawStatus) {
            case "success" -> "passed";
            case "failed", "canceled", "cancelled" -> "failed";
            default -> "pending";
        };
        upsertAndBroadcastVcsCiStatus(
                conn,
                sha,
                "gitlab-ci",
                normState,
                emptyToNull(attrs.path("url").asText("")),
                null,
                ChannelCryptoSupport.parseRequiredIsoTimestamp(attrs.path("finished_at").asText(attrs.path("created_at").asText(null))));
    }

    private void upsertAndBroadcastVcsCiStatus(
            VcsConnectionRow conn,
            String sha,
            String context,
            String state,
            String targetUrl,
            String description,
            Timestamp updatedAt) {
        jdbc.sql("""
                INSERT INTO vcs_commit_status (
                    connection_id, sha, context, state, target_url, description, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (connection_id, sha, context) DO UPDATE SET
                    state       = EXCLUDED.state,
                    target_url  = EXCLUDED.target_url,
                    description = EXCLUDED.description,
                    updated_at  = EXCLUDED.updated_at
                WHERE EXCLUDED.updated_at >= vcs_commit_status.updated_at
                """)
                .params(conn.id(), sha, context, state, targetUrl, description, updatedAt)
                .update();

        List<UUID> issueIds = jdbc.sql("""
                SELECT DISTINCT ipr.issue_id
                FROM vcs_pull_request pr
                JOIN issue_vcs_pull_request ipr ON ipr.pull_request_id = pr.id
                WHERE pr.connection_id = ? AND pr.head_sha = ? AND pr.head_sha <> ''
                """)
                .params(conn.id(), sha)
                .query((rs, r) -> rs.getObject("issue_id", UUID.class))
                .list();
        for (UUID issueId : issueIds) {
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "pull_request:updated",
                            conn.workspaceId(),
                            "system",
                            null,
                            Map.of("issue_id", issueId.toString()),
                            null));
        }
    }

    // ── Shared PR Auto-Link & Auto-Complete Engine ───────────────────────────

    private List<String> reconcileAndAutoCompletePr(
            UUID workspaceId,
            UUID prId,
            String prState,
            String prevState,
            List<String> claimedIdentifiers,
            boolean githubTable) {
        List<Map<String, String>> wsRows = jdbc.sql("""
                SELECT issue_prefix, COALESCE(settings::text, '{}') AS settings
                FROM workspace WHERE id = ?
                """)
                .param(workspaceId)
                .query((rs, r) -> Map.of(
                        "prefix", rs.getString("issue_prefix"),
                        "settings", rs.getString("settings")))
                .list();
        if (wsRows.isEmpty()) {
            return List.of();
        }
        String prefix = wsRows.get(0).get("prefix");
        String settingsRaw = wsRows.get(0).get("settings");
        boolean autoLinkEnabled = true;
        if (githubTable && settingsRaw != null && !settingsRaw.isBlank()) {
            try {
                JsonNode s = ChannelCryptoSupport.JSON.readTree(settingsRaw);
                if (s.has("github_enabled") && !s.path("github_enabled").asBoolean(true)) {
                    return List.of();
                }
                if (s.has("github_auto_link_prs_enabled")
                        && !s.path("github_auto_link_prs_enabled").asBoolean(true)) {
                    autoLinkEnabled = false;
                }
            } catch (IOException ignored) {
                // Keep permissive default.
            }
        }

        String linkTable = githubTable ? "issue_pull_request" : "issue_vcs_pull_request";
        Set<UUID> touchedIssues = new LinkedHashSet<>();
        Set<UUID> claimedIssues = new LinkedHashSet<>();
        List<String> linkedIds = new ArrayList<>();

        if (autoLinkEnabled) {
            for (String ident : claimedIdentifiers) {
                int dash = ident.indexOf('-');
                if (dash <= 0) {
                    continue;
                }
                String pfx = ident.substring(0, dash);
                if (!pfx.equalsIgnoreCase(prefix)) {
                    continue;
                }
                int number;
                try {
                    number = Integer.parseInt(ident.substring(dash + 1));
                } catch (NumberFormatException e) {
                    continue;
                }
                List<UUID> issueMatches = jdbc.sql("""
                        SELECT id FROM issue WHERE workspace_id = ? AND number = ?
                        """)
                        .params(workspaceId, number)
                        .query((rs, r) -> rs.getObject("id", UUID.class))
                        .list();
                if (issueMatches.isEmpty()) {
                    continue;
                }
                UUID issueId = issueMatches.get(0);
                boolean excluded = jdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM issue_pull_request_exclusion
                            WHERE issue_id = ? AND pull_request_id = ?
                        )::boolean
                        """)
                        .params(issueId, prId)
                        .query((rs, r) -> rs.getBoolean(1))
                        .single();
                if (excluded) {
                    continue;
                }
                claimedIssues.add(issueId);
                int inserted = jdbc.sql("INSERT INTO "
                                + linkTable
                                + " (issue_id, pull_request_id, linked_by_type, linked_by_id) VALUES (?, ?, 'system', NULL) ON CONFLICT (issue_id, pull_request_id) DO NOTHING")
                        .params(issueId, prId)
                        .update();
                linkedIds.add(issueId.toString());
                if (inserted > 0) {
                    touchedIssues.add(issueId);
                }
            }

            boolean terminal = "merged".equals(prState) || "closed".equals(prState);
            if (!terminal) {
                List<UUID> currentAuto = jdbc.sql("SELECT issue_id FROM "
                                + linkTable
                                + " WHERE pull_request_id = ? AND COALESCE(linked_by_type, 'system') <> 'member'")
                        .param(prId)
                        .query((rs, r) -> rs.getObject("issue_id", UUID.class))
                        .list();
                for (UUID oldIssue : currentAuto) {
                    if (!claimedIssues.contains(oldIssue)) {
                        int removed = jdbc.sql("DELETE FROM "
                                        + linkTable
                                        + " WHERE issue_id = ? AND pull_request_id = ?")
                                .params(oldIssue, prId)
                                .update();
                        if (removed > 0) {
                            touchedIssues.add(oldIssue);
                        }
                    }
                }
            }
        }

        if ("merged".equals(prState) && !"merged".equals(prevState)) {
            List<UUID> allLinked = jdbc.sql("SELECT issue_id FROM " + linkTable + " WHERE pull_request_id = ?")
                    .param(prId)
                    .query((rs, r) -> rs.getObject("issue_id", UUID.class))
                    .list();
            touchedIssues.addAll(allLinked);
        }

        for (UUID issueId : touchedIssues) {
            maybeAutoCompleteIssue(workspaceId, issueId);
        }
        return linkedIds;
    }

    private void maybeAutoCompleteIssue(UUID workspaceId, UUID issueId) {
        boolean disabled = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM issue_pr_automation
                    WHERE issue_id = ? AND auto_complete_disabled
                )::boolean
                """)
                .param(issueId)
                .query((rs, r) -> rs.getBoolean(1))
                .single();
        if (disabled) {
            return;
        }
        List<String> currentStatuses = jdbc.sql("""
                SELECT status FROM issue WHERE id = ? AND workspace_id = ?
                """)
                .params(issueId, workspaceId)
                .query((rs, r) -> rs.getString("status"))
                .list();
        if (currentStatuses.isEmpty()) {
            return;
        }
        String currentStatus = currentStatuses.get(0);
        if ("done".equals(currentStatus) || "cancelled".equals(currentStatus)) {
            return;
        }

        String targetStatus = jdbc.sql("""
                SELECT key FROM issue_status
                WHERE workspace_id = ? AND category = 'completed'
                ORDER BY position ASC
                LIMIT 1
                """)
                .param(workspaceId)
                .query((rs, r) -> rs.getString("key"))
                .list()
                .stream()
                .findFirst()
                .orElse("done");

        List<UUID> moved = jdbc.sql(MOVE_ISSUE_FROM_PRS_SQL)
                .param("id", issueId)
                .param("workspace_id", workspaceId)
                .param("expected_status", currentStatus)
                .param("target_status", targetStatus)
                .query((rs, r) -> rs.getObject("id", UUID.class))
                .list();
        if (!moved.isEmpty()) {
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "issue:updated",
                            workspaceId,
                            "system",
                            null,
                            Map.of("id", issueId.toString(), "status", targetStatus),
                            null));
        }
    }

    private static List<String> extractClaimedIdentifiers(String title, String body, String branch) {
        Set<String> seen = new LinkedHashSet<>();
        addRegexMatches(IDENTIFIER_RE, title, seen);
        addRegexMatches(IDENTIFIER_RE, branch, seen);
        addRegexMatches(CLOSING_IDENTIFIER_RE, title, seen);
        addRegexMatches(CLOSING_IDENTIFIER_RE, body, seen);
        return List.copyOf(seen);
    }

    private static void addRegexMatches(Pattern pattern, String input, Set<String> out) {
        if (input == null || input.isEmpty()) {
            return;
        }
        Matcher m = pattern.matcher(input);
        while (m.find()) {
            out.add(m.group(1).toUpperCase(Locale.ROOT) + "-" + m.group(2));
        }
    }

    static Map<String, Object> buildPullRequestBroadcastPayload(
            UUID id,
            String provider,
            UUID workspaceId,
            String repoOwner,
            String repoName,
            int number,
            String title,
            String state,
            String htmlUrl,
            String branch,
            String authorLogin,
            String authorAvatarUrl,
            Timestamp mergedAt,
            Timestamp closedAt,
            Timestamp prCreatedAt,
            Timestamp prUpdatedAt,
            String mergeableState,
            int additions,
            int deletions,
            int changedFiles) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id.toString());
        m.put("provider", provider);
        m.put("workspace_id", workspaceId.toString());
        m.put("repo_owner", repoOwner);
        m.put("repo_name", repoName);
        m.put("number", number);
        m.put("title", title);
        m.put("state", state);
        m.put("html_url", htmlUrl);
        m.put("branch", branch);
        m.put("author_login", authorLogin);
        m.put("author_avatar_url", authorAvatarUrl);
        m.put("merged_at", ChannelCryptoSupport.formatTimestamp(mergedAt));
        m.put("closed_at", ChannelCryptoSupport.formatTimestamp(closedAt));
        m.put("pr_created_at", ChannelCryptoSupport.formatTimestamp(prCreatedAt));
        m.put("pr_updated_at", ChannelCryptoSupport.formatTimestamp(prUpdatedAt));
        m.put("mergeable_state", mergeableState);
        m.put("mergeable", null);
        m.put("merge_state_status", null);
        m.put("checks_rollup", null);
        m.put("checks_conclusion", null);
        m.put("checks_total", 0);
        m.put("checks_passed", 0);
        m.put("checks_failed", 0);
        m.put("checks_running", 0);
        m.put("checks_pending", 0);
        m.put("failed_check_names", List.of());
        m.put("snapshot_stale", false);
        m.put("snapshot_fetched_at", null);
        m.put("additions", additions);
        m.put("deletions", deletions);
        m.put("changed_files", changedFiles);
        return m;
    }

    // ── 2.4.3 Public Stripe Webhook (POST /api/webhooks/stripe) ──────────────

    public ResponseEntity<?> handleStripeWebhook(HttpServletRequest request) {
        if (!cloudClient.enabled()) {
            return CloudClient.notConfiguredResponse();
        }

        String clientIp = request.getRemoteAddr() == null ? "" : request.getRemoteAddr().strip();
        long nowMs = System.currentTimeMillis();
        int absLimit = Integer.parseInt(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_STRIPE_WEBHOOK_ABS_IP_LIMIT", "600"));
        int badCredLimit = Integer.parseInt(
                ChannelCryptoSupport.propOrDefault(env, "MULTICA_STRIPE_WEBHOOK_BAD_CRED_LIMIT", "30"));

        if (!clientIp.isEmpty()) {
            if (!slidingWindowAllow(stripeAbsIpBuckets, clientIp, nowMs, 60_000L, absLimit, true)) {
                return rateLimitResponse();
            }
            if (!slidingWindowAllow(stripeBadCredIpBuckets, clientIp, nowMs, 60_000L, badCredLimit, false)) {
                return rateLimitResponse();
            }
        }

        List<String> sigValues = request.getHeaders("Stripe-Signature") == null
                ? List.of()
                : Collections.list(request.getHeaders("Stripe-Signature"));
        boolean hasSig = sigValues.stream().anyMatch(s -> s != null && !s.isEmpty());
        if (!hasSig) {
            if (!clientIp.isEmpty()) {
                slidingWindowAllow(stripeBadCredIpBuckets, clientIp, nowMs, 60_000L, badCredLimit, true);
            }
            return ResponseEntity.status(401)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("error", "missing Stripe-Signature header"));
        }

        byte[] rawBody = ChannelCryptoSupport.readBoundedBytes(
                request, ChannelCryptoSupport.MAX_STRIPE_WEBHOOK_BYTES);

        CloudRequest.Builder reqBuilder = CloudRequest.builder("POST", "/api/v1/webhooks/stripe")
                .body(rawBody)
                .requestId(CloudClient.resolveRequestId(request))
                .op("billing")
                .headers("Stripe-Signature", sigValues);
        List<String> ctValues = request.getHeaders("Content-Type") == null
                ? List.of()
                : Collections.list(request.getHeaders("Content-Type"));
        if (!ctValues.isEmpty()) {
            reqBuilder.headers("Content-Type", ctValues);
        }

        try {
            CloudResponse resp = cloudClient.request(reqBuilder.build());
            if (resp.statusCode() == 401 && !clientIp.isEmpty()) {
                slidingWindowAllow(stripeBadCredIpBuckets, clientIp, nowMs, 60_000L, badCredLimit, true);
            }
            return cloudClient.relayResponse(resp);
        } catch (CloudClientException e) {
            return cloudClient.mapProxyError(e);
        }
    }

    private static boolean slidingWindowAllow(
            Map<String, Deque<Long>> buckets,
            String key,
            long nowMs,
            long windowMs,
            int limit,
            boolean consume) {
        if (limit <= 0) {
            return false;
        }
        Deque<Long> q = buckets.computeIfAbsent(key, k -> new ArrayDeque<>());
        synchronized (q) {
            long cutoff = nowMs - windowMs;
            while (!q.isEmpty() && q.peekFirst() <= cutoff) {
                q.pollFirst();
            }
            if (q.size() >= limit) {
                return false;
            }
            if (consume) {
                q.addLast(nowMs);
            }
            return true;
        }
    }

    private static ResponseEntity<Map<String, String>> rateLimitResponse() {
        return ResponseEntity.status(429)
                .header(HttpHeaders.RETRY_AFTER, "60")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("error", "rate limit exceeded"));
    }

    // ── Utility helpers ──────────────────────────────────────────────────────

    private static ResponseEntity<Void> redirectFound(String location) {
        return ResponseEntity.status(HttpStatus.FOUND).header(HttpHeaders.LOCATION, location).build();
    }

    private static ResponseEntity<String> htmlPage(int status, String title, String message) {
        String html = "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><title>"
                + title
                + "</title><body><h1>"
                + title
                + "</h1><p>"
                + message
                + "</p></body></html>";
        return ResponseEntity.status(status)
                .header(HttpHeaders.CONTENT_TYPE, "text/html; charset=utf-8")
                .body(html);
    }

    private static int parsePageParam(String raw, int defaultVal, int min, int max, String name) {
        if (raw == null || raw.isBlank()) {
            return defaultVal;
        }
        try {
            int val = Integer.parseInt(raw.strip());
            if (val < min || val > max) {
                throw new ChannelApiException(400, "invalid " + name);
            }
            return val;
        } catch (NumberFormatException e) {
            throw new ChannelApiException(400, "invalid " + name);
        }
    }

    private static String emptyToNull(String s) {
        return (s == null || s.isBlank()) ? null : s.strip();
    }

    private static String stripTrailingSlash(String s) {
        String out = s == null ? "" : s.strip();
        while (out.endsWith("/")) {
            out = out.substring(0, out.length() - 1);
        }
        return out;
    }
}
