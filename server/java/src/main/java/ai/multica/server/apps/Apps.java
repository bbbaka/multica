package ai.multica.server.apps;

import static ai.multica.server.apps.AppPolicy.normalize;
import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.Query.REMOTE;
import static ai.multica.server.apps.AppStore.values;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.RequestJson;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.channels.ChannelCryptoSupport.SecretBox;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.FeatureName;
import ai.multica.server.config.PublicFeatureFlags;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;

@Service
class Apps {
    record Connected(UUID workspace, UUID actor, String slug, boolean team) {}
    record Decided(Row request) {}
    final AppStore db;
    final EntitlementClient entitlements;
    final SecretBox box;
    final String apiKey;
    final String callbackBase;
    final String frontend;
    final byte[] secret;
    private final WorkspaceAccess access;
    private final Environment env;

    Apps(AppStore db, EntitlementClient entitlements, WorkspaceAccess access, Environment env) {
        this.db = db;
        this.entitlements = entitlements;
        this.access = access;
        this.env = env;
        box = SecretBox.fromEnv(env, "MULTICA_APPS_SECRET_KEY");
        apiKey = prop("COMPOSIO_API_KEY");
        frontend = firstUrl("MULTICA_APP_URL", "FRONTEND_ORIGIN");
        callbackBase = firstUrl("COMPOSIO_CALLBACK_BASE_URL", "MULTICA_PUBLIC_URL", "MULTICA_APP_URL", "FRONTEND_ORIGIN");
        String key = prop("COMPOSIO_STATE_SECRET");
        String jwt = prop("JWT_SECRET");
        secret = !key.isEmpty() || jwt.isEmpty() ? key.getBytes(UTF_8) : sha256("composio-state:" + jwt);
    }

    String prop(String name) {
        return env.getProperty(name, "").strip();
    }

    private String firstUrl(String... names) {
        for (String name : names) {
            String url = prop(name).replaceFirst("/+$", "");
            if (!url.isEmpty()) return url;
        }
        return "";
    }

    static byte[] sha256(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8));
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException(ex);
        }
    }

    static byte[] mac(byte[] secret, String input) {
        try {
            var hmac = Mac.getInstance("HmacSHA256");
            hmac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return hmac.doFinal(input.getBytes(UTF_8));
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException(ex);
        }
    }

    static String base64(byte[] value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value);
    }

    boolean enabled() {
        try {
            return !apiKey.isEmpty() && secret.length != 0 && !callbackBase.isEmpty() && PublicFeatureFlags.composioMcpApps(env);
        } catch (IOException ex) {
            return false;
        }
    }

    static final class Failure extends RuntimeException {
        final ResponseEntity<?> response;

        Failure(ResponseEntity<?> response) {
            this.response = response;
        }

        Failure(int status, String message) {
            this(ResponseEntity.status(status).body(Map.of("error", message)));
        }
    }

    void check(boolean composio) {
        if (!enabled()) {
            throw new Failure(ResponseEntity.status(403).body(composio
                    ? Map.of("code", "composio_not_configured", "error", "composio integration not configured")
                    : Map.of("code", "apps_not_configured", "error", "connected apps are not configured")));
        }
    }

    static UUID user(HttpServletRequest request) {
        return (UUID) request.getAttribute(SessionTokens.USER_ID);
    }

    ResponseEntity<?> member(HttpServletRequest request, String dbError, Function<ReadContext, Object> action) {
        return access.handle(request, user(request), "apps", param(request, "issue_id"), ctx -> {
            check(false);
            try {
                Object body = action.apply(ctx);
                return body == null ? ResponseEntity.noContent().build() : ResponseEntity.ok(body);
            } catch (DataAccessException | TransactionException e) {
                return ResponseEntity.internalServerError().body(Map.of("error", dbError));
            }
        });
    }

    static String param(HttpServletRequest request, String key) {
        String v = request.getParameter(key);
        return v == null ? "" : v;
    }

    static <T> T body(HttpServletRequest req, Class<T> type) {
        try {
            T body = RequestJson.read(req, type);
            if (body != null) return body;
            return RequestJson.reader(type).readValue("{}");
        } catch (IOException e) {
            throw new Failure(400, "invalid request body");
        }
    }

    static UUID uuid(String raw, String name) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) throw new Failure(400, "invalid " + name);
        return id;
    }

    static boolean admin(ReadContext ctx) {
        return "owner".equals(ctx.role()) || "admin".equals(ctx.role());
    }

    static void requireAdmin(ReadContext ctx) {
        if (!admin(ctx)) throw new Failure(403, "insufficient permissions");
    }

    static String requiredSlug(String raw) {
        String slug = normalize(raw);
        if (slug.isEmpty()) throw new Failure(400, "toolkit_slug is required");
        return slug;
    }

    record Catalog(String mode, List<String> allowed) {
        boolean allows(String slug) {
            return switch (mode) {
                case "curated" -> AppPolicy.recommendedScope(slug) != null;
                case "custom" -> allowed.stream().map(AppPolicy::normalize).anyMatch(slug::equals);
                default -> true;
            };
        }
    }

    Catalog catalog(UUID workspace) {
        var row = db.find(APPS, "GetWorkspaceAppSetting", workspace);
        if (row != null && "custom".equals(row.str("catalog_mode"))) {
            return new Catalog("custom", row.list("allowed_toolkits").stream().map(String::valueOf).toList());
        }
        return new Catalog(row != null && "curated".equals(row.str("catalog_mode")) ? "curated" : "all", List.of());
    }

    String allowedSlug(UUID workspace, String raw) {
        String slug = requiredSlug(raw);
        if (!catalog(workspace).allows(slug)) throw new Failure(403, "this workspace does not allow this app");
        return slug;
    }

    static String slug(Row row) {
        return normalize(row.str(row.containsKey("app_slug") ? "app_slug" : "toolkit_slug"));
    }

    List<Row> team(UUID workspace) {
        var rows = new ArrayList<>(db.rows(APPS, "ListWorkspaceComposioConnections", workspace));
        if (box != null) {
            rows.addAll(db.rows(REMOTE, "ListRemoteAppConnectionsForOwner", "team", workspace, values("workspace_id", workspace)));
        }
        return rows;
    }

    Runnable admission(UUID workspace, String operation) {
        var check = entitlements.checkPaidFeature(workspace, FeatureName.TEAM_APP_ACCOUNTS, operation);
        if (check.rejected()) throw new Failure(check.rejectionResponse());
        return () -> entitlements.recordFeatureAttempt(workspace, FeatureName.TEAM_APP_ACCOUNTS, operation, check.decision());
    }

    Runnable connectionGate(UUID workspace, String slug) {
        if (team(workspace).stream().anyMatch(r -> slug.equals(slug(r)))) return () -> {};
        return admission(workspace, "connect_team_account");
    }
}
