package ai.multica.server.reads;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.net.URLEncoder;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.web.util.UriComponentsBuilder;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class McpOAuthDatabaseTest extends IssueListFixture {
    private static final String REDIRECT = "http://127.0.0.1:9000/oauth/callback?flow=dev";
    private static final String CONSENT = "/api/oauth/mcp/authorize";
    private static final String GRANTS = "/api/oauth/mcp/grants";
    private final String verifier = UUID.randomUUID().toString() + UUID.randomUUID();

    private JsonNode execute(MockHttpServletRequestBuilder request, int expected) throws Exception {
        var result = mvc.perform(request).andExpect(status().is(expected)).andReturn().getResponse();
        assertThat(result.getHeader("Access-Control-Allow-Origin")).isEqualTo("*");
        if (result.getContentAsByteArray().length == 0) return null;
        assertThat(result.getHeader("Cache-Control")).isEqualTo("no-store");
        assertThat(result.getHeader("Pragma")).isEqualTo("no-cache");
        return json.readTree(result.getContentAsByteArray());
    }

    private JsonNode client(String method) throws Exception {
        return execute(post("/oauth/register").contentType("application/json").content(json.writeValueAsBytes(
                Map.of("redirect_uris", List.of(REDIRECT, REDIRECT), "token_endpoint_auth_method", method))), 201);
    }

    private MockHttpServletRequestBuilder decision(String client, String resource) throws Exception {
        var challenge = Base64.getUrlEncoder().withoutPadding().encodeToString(sha(verifier));
        return post(CONSENT).contentType("application/json").content(json.writeValueAsBytes(Map.of(
                "client_id", client, "workspace_id", workspace, "redirect_uri", REDIRECT,
                "code_challenge_method", "S256", "code_challenge", challenge, "resource", resource, "state", "a b")));
    }

    private static byte[] sha(String value) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8));
    }

    private String authorize(String id) throws Exception {
        var callback = response(decision(id, "https://api.example.test/w/list-" + workspace + "/mcp"), 200)
                .required("redirect_to").textValue();
        var query = UriComponentsBuilder.fromUri(URI.create(callback)).build().getQueryParams();
        assertThat(query.getFirst("flow")).isEqualTo("dev");
        return query.getFirst("code");
    }

    private MockHttpServletRequestBuilder exchange(String id, String code, String supplied) {
        return post("/oauth/token").contentType("application/x-www-form-urlencoded").content(
                "grant_type=authorization_code&code=" + code + "&client_id=" + id + "&redirect_uri="
                        + URLEncoder.encode(REDIRECT, UTF_8) + "&code_verifier=" + supplied);
    }

    @Test
    void confidentialClientsRequireProofAndStoreOnlyDigests() throws Exception {
        var client = client("client_secret_basic");
        var id = client.required("client_id").asText();
        var secret = client.required("client_secret").asText();
        assertThat(client.required("redirect_uris").size()).isOne();
        var code = authorize(id);
        execute(exchange(id, code, verifier), 401);
        var credentials = "Basic " + Base64.getEncoder().encodeToString((id + ":" + secret).getBytes(UTF_8));
        var issued = execute(exchange(id, code, verifier).header("Authorization", credentials), 200);
        assertThat(issued.required("scope").asText()).isEqualTo("mcp:read mcp:write");
        assertThat(jdbc.queryForObject("SELECT client_secret_hash FROM mcp_oauth_client WHERE client_id=?",
                String.class, id)).isEqualTo(HexFormat.of().formatHex(sha(secret)));
        for (String kind : List.of("access", "refresh")) {
            String raw = issued.required(kind + "_token").asText();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM mcp_oauth_token WHERE workspace_id=? AND token_hash=? AND token_type=?",
                    Integer.class, workspace, HexFormat.of().formatHex(sha(raw)), kind)).isOne();
        }
        var access = issued.required("access_token").asText();
        execute(post("/oauth/revoke").content("token=" + access), 200);
        assertThat(response(get(GRANTS), 200).size()).isOne();
        var refresh = issued.required("refresh_token").asText();
        execute(post("/oauth/revoke").content("token=" + refresh), 200);
        assertThat(response(get(GRANTS), 200).size()).isZero();
    }

    @Test
    void failedVerifierConsumesCodeAndExpiredCodesCannotCreateGrants() throws Exception {
        var id = client("none").required("client_id").asText();
        var code = authorize(id);
        execute(exchange(id, code, "x".repeat(60)), 400);
        var invalid = execute(exchange(id, code, verifier), 400);
        assertThat(invalid.required("error").asText()).isEqualTo("invalid_grant");
        var expired = authorize(id);
        jdbc.update("UPDATE mcp_oauth_auth_code SET expires_at = now() WHERE client_id = ?", id);
        execute(exchange(id, expired, verifier), 400);
        assertThat(response(get(GRANTS), 200).isEmpty()).isTrue();
    }

    @Test
    void consentRequiresMatchingResourceWorkspaceAndInteractiveAccount() throws Exception {
        var id = client("none").required("client_id").asText();
        response(decision(id, "https://api.example.test/w/other/mcp"), 400);
        response(decision(id, "https://unrelated.test/mcp"), 400);
        jdbc.update("UPDATE member SET role='guest' WHERE workspace_id=? AND user_id=?", workspace, user);
        response(decision(id, ""), 403);
        jdbc.update("UPDATE member SET role='owner' WHERE workspace_id=? AND user_id=?", workspace, user);
        token = "mul_" + UUID.randomUUID();
        jdbc.update("""
                INSERT INTO personal_access_token (user_id, name, token_hash, token_prefix)
                VALUES (?, 'Local', ?, ?)
                """, user, HexFormat.of().formatHex(sha(token)), token.substring(0, 12));
        response(decision(id, ""), 403);
        response(get(GRANTS), 200);
        jdbc.update("UPDATE personal_access_token SET workspace_id=? WHERE user_id=?", workspace, user);
        response(get("/api/oauth/mcp/client"), 403);
        response(get(GRANTS), 403);
        response(delete(GRANTS + "/" + UUID.randomUUID()), 403);
    }

    @Test
    void revokingRequiresOwnershipAndLosingMembershipInvalidatesBothTokens() throws Exception {
        var id = client("none").required("client_id").asText();
        var result = execute(exchange(id, authorize(id), verifier), 200);
        var grant = response(get(GRANTS), 200).requiredAt("/0/id").asText();
        var original = token;
        UUID other = UUID.randomUUID();
        jdbc.update("INSERT INTO \"user\" (id,name,email) VALUES (?,'Other',?)", other, other + "@example.test");
        token = sessions.issue(other, other + "@example.test", "Other");
        response(delete(GRANTS + "/" + grant), 404);
        token = original;
        assertThat(response(get(GRANTS), 200).size()).isOne();
        jdbc.update("DELETE FROM member WHERE workspace_id=? AND user_id=?", workspace, user);
        var refresh = "grant_type=refresh_token&refresh_token=" + result.required("refresh_token").asText();
        execute(post("/oauth/token").content(refresh), 400);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM mcp_oauth_token WHERE workspace_id=? AND revoked_at IS NOT NULL",
                Integer.class, workspace)).isEqualTo(2);
    }

    @Test
    void publicEndpointsHandleOptionsAndInvalidPayloadsWithoutAUser() throws Exception {
        for (String path : List.of("/oauth/register", "/oauth/token", "/oauth/revoke")) {
            execute(options(path), 204);
            execute(post(path).contentType("application/json").content("{} {}"), 400);
        }
        var invalid = execute(post("/oauth/register").content("{\"redirect_uris\":[\"http://app.example.test\"]}"), 400);
        assertThat(invalid.required("error").asText()).isEqualTo("invalid_redirect_uri");
    }
}
