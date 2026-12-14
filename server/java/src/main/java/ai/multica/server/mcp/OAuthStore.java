package ai.multica.server.mcp;

import static ai.multica.server.mcp.OAuthInput.generate;
import static ai.multica.server.mcp.OAuthInput.hash;

import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Repository
class OAuthStore {
    private static final SqlcQueries SQL = SqlcQueries.load("mcp_oauth.sql");
    private static final String CREATE_CLIENT = SQL.statement("CreateMCPOAuthClient",
            "id", "hash", "name", "redirects", "method", "uri");
    private static final String CLIENT = SQL.statement("GetMCPOAuthClient", "id");
    private static final String ROLE = SqlcQueries.load("member.sql").statement("GetMemberByUserAndWorkspace", "user", "ws");
    private static final String CREATE_CODE = SQL.statement("CreateMCPOAuthAuthCode",
            "hash", "client", "user", "ws", "scopes", "redirect", "challenge", "resource", "expires");
    private static final String CONSUME = SQL.statement("ConsumeMCPOAuthAuthCode", "hash");
    private static final String GRANT = SQL.statement("CreateMCPOAuthGrant", "user", "ws", "client", "name", "scopes", "resource");
    private static final String GRANTS = SQL.statement("ListActiveMCPOAuthGrantsByUser", "user");
    private static final String REVOKE = SQL.statement("RevokeMCPOAuthGrantByUser", "id", "user");
    private static final String FAMILY = SQL.statement("RevokeMCPOAuthGrantByID", "id");
    private static final String FAMILY_TOKENS = SQL.statement("RevokeMCPOAuthTokensByGrant", "id");
    private static final String TOKEN = SQL.statement("GetMCPOAuthTokenByHash", "hash");
    private static final String INSERT = SQL.statement("CreateMCPOAuthToken",
            "grant", "user", "ws", "hash", "prefix", "type", "expires");
    private static final String ROTATE = SQL.statement("MarkMCPOAuthRefreshTokenRotated", "id");
    private static final String REVOKE_ONE = SQL.statement("RevokeMCPOAuthTokenByHash", "hash");
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final TransactionTemplate transaction;

    OAuthStore(JdbcClient jdbc, ObjectMapper json, PlatformTransactionManager manager) {
        this.jdbc = jdbc;
        this.json = json;
        transaction = new TransactionTemplate(manager);
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    record Client(String id, String name, String uri, String method, String secretHash, List<String> redirects) {}
    record Principal(UUID user, UUID workspace, List<String> scopes) {}
    record Code(Principal principal, String client, String redirect, String challenge, String resource) {}
    record Token(UUID id, UUID grant, String client, String type, String resource, Principal principal,
                 boolean invalidated, Instant expires) {}
    record Grant(UUID id, String clientId, String clientName, UUID workspaceId, String workspaceName,
                 String workspaceSlug, List<String> scopes, String lastUsedAt, String createdAt) {}
    record Pair(String accessToken, String refreshToken, String tokenType, int expiresIn, String scope) {}

    long register(Client client) {
        try {
            return jdbc.sql(CREATE_CLIENT).param("id", client.id()).param("hash", client.secretHash())
                    .param("name", client.name()).param("redirects", json.writeValueAsString(client.redirects()), Types.OTHER)
                    .param("method", client.method()).param("uri", client.uri())
                    .query((rs, row) -> rs.getTimestamp("created_at").toInstant().getEpochSecond()).single();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode OAuth redirects", e);
        }
    }

    Client client(String id) {
        return jdbc.sql(CLIENT).param("id", id).query((rs, row) -> {
            try {
                return new Client(id, rs.getString("client_name"), rs.getString("client_uri"),
                        rs.getString("token_endpoint_auth_method"), rs.getString("client_secret_hash"),
                        List.of(json.readValue(rs.getString("redirect_uris"), String[].class)));
            } catch (JsonProcessingException e) {
                throw new SQLException("Invalid registered OAuth redirects", e);
            }
        }).optional().orElse(null);
    }

    String role(UUID user, UUID workspace) {
        return jdbc.sql(ROLE).param("user", user).param("ws", workspace)
                .query((rs, row) -> rs.getString("role")).optional().orElse("");
    }

    String slug(UUID workspace) {
        return jdbc.sql("SELECT slug FROM workspace WHERE id = ?").param(workspace).query(String.class).optional().orElse(null);
    }

    String createCode(Code code) {
        var raw = generate("mocd_", 32);
        var owner = code.principal();
        jdbc.sql(CREATE_CODE).param("hash", hash(raw)).param("client", code.client()).param("user", owner.user())
                .param("ws", owner.workspace()).param("scopes", new SqlArrayValue("text", owner.scopes().toArray()))
                .param("redirect", code.redirect()).param("challenge", code.challenge()).param("resource", code.resource())
                .param("expires", Timestamp.from(Instant.now().plusSeconds(60))).query((rs, row) -> true).single();
        return raw;
    }

    // Consume before verifying PKCE. A failed exchange must not make the code reusable.
    Code consume(String code) {
        return jdbc.sql(CONSUME).param("hash", hash(code)).query((rs, row) ->
                new Code(principal(rs), rs.getString("client_id"), rs.getString("redirect_uri"),
                        rs.getString("code_challenge"), rs.getString("resource"))).optional().orElse(null);
    }

    private static Principal principal(ResultSet rs) throws SQLException {
        return new Principal(rs.getObject("user_id", UUID.class), rs.getObject("workspace_id", UUID.class),
                List.of((String[]) rs.getArray("scopes").getArray()));
    }

    Token token(String raw) {
        return jdbc.sql(TOKEN).param("hash", hash(raw)).query((rs, row) -> new Token(
                rs.getObject("id", UUID.class), rs.getObject("grant_id", UUID.class), rs.getString("client_id"),
                rs.getString("token_type"), rs.getString("resource"), principal(rs),
                rs.getTimestamp("rotated_at") != null || rs.getTimestamp("revoked_at") != null
                        || rs.getTimestamp("grant_revoked_at") != null,
                rs.getTimestamp("expires_at").toInstant())).optional().orElse(null);
    }

    Pair issue(Client client, Principal owner, String resource) {
        var pair = transaction.execute(tx -> {
            UUID grant = jdbc.sql(GRANT).param("user", owner.user()).param("ws", owner.workspace())
                    .param("client", client.id()).param("name", client.name())
                    .param("scopes", new SqlArrayValue("text", owner.scopes().toArray())).param("resource", resource)
                    .query((rs, row) -> rs.getObject("id", UUID.class)).single();
            return tokens(grant, owner);
        });
        try {
            jdbc.sql(SQL.statement("TouchMCPOAuthClientLastUsed", "id")).param("id", client.id()).update();
            jdbc.sql(SQL.statement("DeleteExpiredMCPOAuthAuthCodes")).update();
        } catch (DataAccessException ignored) {
            // Maintenance does not determine the outcome of an already committed grant.
        }
        return pair;
    }

    Pair rotate(Token current) {
        return transaction.execute(tx -> {
            boolean changed = jdbc.sql(ROTATE).param("id", current.id()).query(UUID.class).optional().isPresent();
            return changed ? tokens(current.grant(), current.principal()) : null;
        });
    }

    private Pair tokens(UUID grant, Principal owner) {
        Instant now = Instant.now();
        String access = generate("moa_", 32);
        String refresh = generate("mor_", 32);
        insert(grant, owner, access, "access", now.plusSeconds(3600));
        insert(grant, owner, refresh, "refresh", now.plus(30, ChronoUnit.DAYS));
        return new Pair(access, refresh, "Bearer", 3600, String.join(" ", owner.scopes()));
    }

    private void insert(UUID grant, Principal owner, String raw, String type, Instant expires) {
        jdbc.sql(INSERT).param("grant", grant).param("user", owner.user()).param("ws", owner.workspace())
                .param("hash", hash(raw)).param("prefix", raw.substring(0, 12)).param("type", type)
                .param("expires", Timestamp.from(expires)).query((rs, row) -> true).single();
    }

    void revokeAccess(String raw) {
        jdbc.sql(REVOKE_ONE).param("hash", hash(raw)).query((rs, row) -> true).optional();
    }

    void revokeFamily(UUID grant) {
        jdbc.sql(FAMILY).param("id", grant).update();
        jdbc.sql(FAMILY_TOKENS).param("id", grant).update();
    }

    boolean revokeOwned(UUID grant, UUID user) {
        var id = jdbc.sql(REVOKE).param("id", grant).param("user", user).query(UUID.class).optional();
        if (id.isEmpty()) return false;
        jdbc.sql(FAMILY_TOKENS).param("id", grant).update();
        return true;
    }

    private static String utc(Timestamp value) {
        return value == null ? null : value.toInstant().truncatedTo(ChronoUnit.SECONDS).toString();
    }

    List<Grant> grants(UUID user) {
        return jdbc.sql(GRANTS).param("user", user).query((rs, index) -> new Grant(
                rs.getObject("id", UUID.class), rs.getString("client_id"), rs.getString("client_name"),
                rs.getObject("workspace_id", UUID.class), rs.getString("workspace_name"), rs.getString("workspace_slug"),
                principal(rs).scopes(), utc(rs.getTimestamp("last_used_at")), utc(rs.getTimestamp("created_at")))).list();
    }
}
