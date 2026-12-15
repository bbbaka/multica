package ai.multica.server.apps;

import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.Query.COMPOSIO;
import static ai.multica.server.apps.AppStore.Query.LARK;
import static ai.multica.server.apps.AppStore.Query.REMOTE;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.*;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.tasks.RuntimeOverlaySealer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

/** Persist a credential-free gateway descriptor. Bind it to the actual task ID only at dispatch. */
@Service
public class AppOverlay implements RuntimeOverlaySealer {
    private static final String SERVER = "multica_apps";
    private final Apps apps;
    private final AppStore db;
    private final AgentSecretCodec secrets;
    private final AccountPolicy accounts;
    private final String url;
    private final byte[] signingKey;

    AppOverlay(Apps apps, AgentSecretCodec secrets, AccountPolicy accounts) {
        this.apps = apps;
        this.db = apps.db;
        this.secrets = secrets;
        this.accounts = accounts;
        this.url = apps.callbackBase + "/api/apps/mcp";
        this.signingKey = apps.secret.length == 0 ? null : mac(apps.secret, "multica-connected-apps-gateway-v1");
    }

    static String displayName(String slug) {
        return switch (slug) {
            case "feishu" -> "Feishu / Lark";
            case "github" -> "GitHub";
            case "gmail" -> "Gmail";
            case "linkedin" -> "LinkedIn";
            default -> Arrays.stream(slug.split("[-_]+")).filter(s -> !s.isEmpty())
                    .map(s -> Character.toUpperCase(s.charAt(0)) + s.substring(1)).collect(Collectors.joining(" "));
        };
    }

    boolean remote(String slug) { return apps.box != null && "mobbin".equals(slug); }
    boolean lark(String slug) { return apps.box != null && "feishu".equals(slug); }

    Row account(UUID workspace, UUID user, String slug, String scope) {
        UUID owner = "team".equals(scope) ? workspace : user;
        if (owner == null) return null;
        if (remote(slug)) return db.find(REMOTE, "GetActiveRemoteAppConnection", slug, scope, owner, values("workspace_id", workspace));
        if (lark(slug)) return "personal".equals(scope) ? db.find(LARK, "GetActiveLarkAppConnection", slug, scope, owner, workspace) : null;
        var rows = "team".equals(scope) ? db.rows(APPS, "ListWorkspaceComposioConnections", workspace)
                : db.rows(COMPOSIO, "ListActiveUserComposioConnections", user, values("workspace_id", workspace));
        return rows.stream().filter(r -> slug.equals(slug(r)) && "active".equals(r.str("status"))).findFirst().orElse(null);
    }

    static String level(Row app) {
        return "confirm_writes".equals(app.str("level")) ? "write" : app.str("level");
    }

    Map<String, Row> bindings(UUID workspace, UUID agent) {
        Catalog catalog = apps.catalog(workspace);
        var map = new TreeMap<String, Row>();
        for (Row row : db.rows(APPS, "ListAgentApps", agent)) {
            if (workspace.equals(row.id("workspace_id")) && catalog.allows(slug(row))) map.put(slug(row), row);
        }
        return map;
    }

    @Override
    public SealedOverlay buildAndSeal(UUID workspace, UUID user, UUID agent, UUID owner, List<String> allowlist) {
        if (!apps.enabled()) return SealedOverlay.EMPTY;
        var servers = values(SERVER, values("type", "http", "url", url));
        var meta = new ArrayList<Map<String, Object>>();
        bindings(workspace, agent).forEach((slug, app) -> {
            String scope = app.str("account_scope");
            Row account = account(workspace, user, slug, scope);
            var entry = values("provider", "multica", "server_name", SERVER, "toolkit_slug", slug,
                    "toolkit_name", displayName(slug), "account_scope", scope, "level", level(app),
                    "account_status", account == null ? "not_connected" : "connected");
            if (remote(slug)) {
                entry.put("provider", "multica_remote");
                entry.put("server_name", slug);
                servers.put(slug, values("type", "http", "url", url + "/" + slug));
            } else if (lark(slug)) {
                entry.put("provider", "multica_cli");
                entry.put("server_name", "lark-cli");
                entry.put("cli_proxy_url", apps.callbackBase + "/api/apps/lark/proxy");
                if (account != null) entry.putAll(values("cli_app_id", account.str("app_id"), "cli_brand", account.str("brand")));
            }
            meta.add(entry);
        });
        if (user == null && meta.isEmpty()) return SealedOverlay.EMPTY;
        return new SealedOverlay(secrets.sealJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY,
                workspace, db.encode(values("mcpServers", servers))), meta.isEmpty() ? null : db.encode(meta));
    }

    String sign(UUID task, Instant expiry) {
        String payload = base64(db.encode(values("t", task, "e", expiry.getEpochSecond())).getBytes(UTF_8));
        return "mca_" + payload + "." + base64(mac(signingKey, payload));
    }

    UUID verify(String authorization, Instant now) {
        if (signingKey == null || authorization == null || !authorization.startsWith("Bearer mca_")) return null;
        String token = authorization.substring("Bearer mca_".length()).strip();
        int dot = token.indexOf('.');
        if (dot < 1) return null;
        String payload = token.substring(0, dot);
        if (!MessageDigest.isEqual(token.substring(dot + 1).getBytes(UTF_8), base64(mac(signingKey, payload)).getBytes(UTF_8))) return null;
        try {
            JsonNode claims = db.parse(new String(Base64.getUrlDecoder().decode(payload), UTF_8));
            if (claims == null || !claims.path("e").isIntegralNumber() || now.getEpochSecond() > claims.path("e").asLong()) return null;
            return ReadContext.parseId(claims.path("t").asText());
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    public JsonNode authorize(UUID task, JsonNode overlay, boolean live) {
        if (overlay == null || !overlay.path("mcpServers").has(SERVER)) return overlay;
        if (!live || !apps.enabled()) return null;
        String bearer = "Bearer " + sign(task, Instant.now().plusSeconds(26 * 3600));
        ObjectNode result = db.json.createObjectNode();
        ObjectNode servers = result.putObject("mcpServers");
        servers.putObject(SERVER).put("type", "http").put("url", url).putObject("headers").put("Authorization", bearer);
        if (apps.box != null && (url + "/mobbin").equals(overlay.path("mcpServers").path("mobbin").path("url").asText())) {
            servers.putObject("mobbin").put("type", "http").put("url", url + "/mobbin").putObject("headers").put("Authorization", bearer);
        }
        return result;
    }

    public void authorizeCli(ObjectNode out, UUID task, JsonNode metadata, boolean live) {
        if (!live || !apps.enabled() || apps.box == null) return;
        for (JsonNode app : metadata) {
            if ("multica_cli".equals(app.path("provider").asText()) && "connected".equals(app.path("account_status").asText())
                    && (apps.callbackBase + "/api/apps/lark/proxy").equals(app.path("cli_proxy_url").asText())) {
                out.put("apps_gateway_token", sign(task, Instant.now().plusSeconds(26 * 3600)));
                return;
            }
        }
    }

    record Run(UUID task, UUID workspace, UUID user, UUID agent, UUID issue, UUID chat, Map<String, Row> apps) {}

    boolean canUse(UUID workspace, UUID agent, UUID user) {
        if (user != null) {
            var email = db.jdbc.sql("""
                    SELECT u.email FROM "user" u JOIN member m ON m.user_id = u.id
                    WHERE u.id = ? AND u.deleted_at IS NULL AND m.workspace_id = ? AND m.role IN ('owner','admin','member')
                    """).params(user, workspace).query(String.class).optional();
            if (email.isEmpty() || AccountPolicy.disabled(user.toString(), email.get()) || !accounts.allows(email.get())) return false;
        }
        return db.jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM agent a WHERE a.id = ? AND a.workspace_id = ? AND a.archived_at IS NULL
                  AND (a.owner_id = ? OR (a.permission_mode = 'public_to' AND EXISTS (
                    SELECT 1 FROM agent_invocation_target t WHERE t.agent_id = a.id AND
                    (t.target_type = 'workspace' OR (t.target_type = 'member' AND t.target_id = ?))))))
                """).params(agent, workspace, user, user).query(Boolean.class).single();
    }

    Run run(String authorization) {
        UUID task = verify(authorization, Instant.now());
        if (task == null) return null;
        try {
            Row row = db.jdbc.sql("""
                    SELECT a.workspace_id, q.originator_user_id, q.agent_id, q.issue_id, q.chat_session_id
                    FROM agent_task_queue q JOIN agent a ON a.id = q.agent_id
                    WHERE q.id = ? AND q.status IN ('dispatched','running')
                    """).param(task).query(db::row).optional().orElse(null);
            if (row == null) return null;
            UUID ws = row.id("workspace_id"), user = row.id("originator_user_id"), agent = row.id("agent_id");
            if (!canUse(ws, agent, user)) return null;
            return new Run(task, ws, user, agent, row.id("issue_id"), row.id("chat_session_id"), bindings(ws, agent));
        } catch (DataAccessException e) {
            return null;
        }
    }
}
