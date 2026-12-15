package ai.multica.server.auth;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.ServerApplication;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.method.HandlerMethod;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=", "REDIS_URL=",
        "ACCESS_ALLOWED_EMAILS=", "MULTICA_PUBLIC_URL=https://api.example.test/"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Transactional
class McpAuthenticationDatabaseTest {
    @Autowired Authentication auth;
    @Autowired JdbcTemplate jdbc;
    private final UUID user = UUID.randomUUID();
    private final UUID workspace = UUID.randomUUID();
    private final UUID grant = UUID.randomUUID();
    private final String raw = "moa_" + UUID.randomUUID();

    @BeforeEach
    void seed() {
        jdbc.update("INSERT INTO \"user\" (id,name,email) VALUES (?, 'Reader', ?)", user, user + "@example.test");
        jdbc.update("""
                INSERT INTO mcp_oauth_grant(id,user_id,workspace_id,client_id,client_name,scopes)
                VALUES (?,?,?,?,'Fixture',ARRAY['mcp:read'])
                """, grant, user, workspace, "fixture-" + grant);
        jdbc.update("""
                INSERT INTO mcp_oauth_token(grant_id,user_id,workspace_id,token_hash,token_prefix,token_type,expires_at)
                VALUES (?,?,?,?,?,'access',now()+interval '1 hour')
                """, grant, user, workspace, AccountPolicy.hash(raw), raw.substring(0, 12));
    }

    private MockHttpServletRequest check(String token, int expected) throws Exception {
        var request = new MockHttpServletRequest("POST", "/api/w/project/mcp");
        request.addHeader("Authorization", "Bearer " + token);
        request.addHeader("X-Forwarded-Host", "other.example.test");
        request.addHeader("X-User-ID", UUID.randomUUID());
        var response = new MockHttpServletResponse();
        var method = new HandlerMethod(new ServerApplication(), ServerApplication.class.getMethod("main", String[].class));
        boolean accepted = auth.preHandle(request, response, method);
        assertThat(response.getStatus()).isEqualTo(expected);
        assertThat(accepted).isEqualTo(expected == 200);
        if (expected == 401) {
            assertThat(response.getHeader("WWW-Authenticate")).contains(
                    "https://api.example.test/.well-known/oauth-protected-resource/api/w/project/mcp");
        }
        if (!accepted) assertThat(request.getAttribute(Authentication.MCP_AUTH)).isNull();
        return request;
    }

    @Test
    void accessTokenCarriesWorkspaceAndLiveScopesAndRefreshesGrantUsage() throws Exception {
        var request = check(raw, 200);
        var principal = (Authentication.McpPrincipal) request.getAttribute(Authentication.MCP_AUTH);
        assertThat(principal.userId()).isEqualTo(user);
        assertThat(principal.workspaceId()).isEqualTo(workspace);
        assertThat(principal.grantId()).isEqualTo(grant);
        assertThat(principal.scopes()).containsExactly("mcp:read");
        assertThat(principal.name()).isEqualTo("Fixture");
        assertThat(jdbc.queryForObject("SELECT last_used_at IS NOT NULL FROM mcp_oauth_grant WHERE id=?", Boolean.class, grant)).isTrue();
        jdbc.update("UPDATE mcp_oauth_grant SET revoked_at=now() WHERE id=?", grant);
        check(raw, 401);
    }

    @Test
    void expiredRevokedAndRefreshTokensAreNeverAccepted() throws Exception {
        jdbc.update("UPDATE mcp_oauth_token SET expires_at=now() WHERE grant_id=?", grant);
        check(raw, 401);
        jdbc.update("UPDATE mcp_oauth_token SET expires_at=now()+interval '1 hour', token_type='refresh' WHERE grant_id=?", grant);
        check(raw, 401);
        jdbc.update("UPDATE mcp_oauth_token SET token_type='access',revoked_at=now() WHERE grant_id=?", grant);
        check(raw, 401);
    }

    @Test
    void patHasAnIndependentUsageTimestampAndHonorsScopes() throws Exception {
        var token = "mul_" + UUID.randomUUID();
        jdbc.update("""
                INSERT INTO personal_access_token(user_id,workspace_id,name,token_hash,token_prefix,scopes)
                VALUES (?,?,'Reader',?,?,ARRAY['mcp:read'])
                """, user, workspace, AccountPolicy.hash(token), token.substring(0, 12));
        check(token, 200);
        assertThat(jdbc.queryForObject("SELECT last_used_at IS NOT NULL FROM personal_access_token WHERE user_id=?", Boolean.class, user)).isTrue();
        jdbc.update("UPDATE personal_access_token SET scopes=ARRAY['unknown'] WHERE user_id=?", user);
        check(token, 403);
        jdbc.update("UPDATE personal_access_token SET revoked=true WHERE user_id=?", user);
        check(token, 401);
    }
}
