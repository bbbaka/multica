package ai.multica.server.mcp;

import static ai.multica.server.mcp.OAuthInput.clean;
import static ai.multica.server.mcp.OAuthInput.generate;
import static ai.multica.server.mcp.OAuthInput.hash;
import static ai.multica.server.mcp.OAuthInput.noStore;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.mcp.OAuthInput.Invalid;
import ai.multica.server.mcp.OAuthInput.Parameters;
import ai.multica.server.mcp.OAuthStore.Client;
import ai.multica.server.publicapi.PublicRateLimiter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@NoSessionRequired
@RequestMapping("/oauth")
class OAuthPublicController {
    private final OAuthStore store;
    private final McpOrigins origins;
    private final PublicRateLimiter limits;

    OAuthPublicController(OAuthStore store, McpOrigins origins, PublicRateLimiter limits) {
        this.store = store;
        this.origins = origins;
        this.limits = limits;
    }

    @ExceptionHandler(Invalid.class)
    ResponseEntity<?> invalid(Invalid error) {
        return error.response();
    }

    @ExceptionHandler({DataAccessException.class, TransactionException.class})
    ResponseEntity<?> unavailable() {
        return new Invalid(500, "server_error", "oauth store unavailable").response();
    }

    @RequestMapping(path = {"/register", "/token", "/revoke"}, method = RequestMethod.OPTIONS)
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void options(HttpServletResponse response) {
        McpDiscoveryController.publicCors(response);
    }

    record Registration(String clientName, List<String> redirectUris, String tokenEndpointAuthMethod,
                        String clientUri, List<String> grantTypes, List<String> responseTypes) {}

    @PostMapping("/register")
    ResponseEntity<?> register(HttpServletRequest request, HttpServletResponse response) {
        McpDiscoveryController.publicCors(response);
        var limited = limits.checkRegistration(request);
        if (limited != null) return limited;
        var input = OAuthInput.json(request, Registration.class, "invalid_client_metadata");
        var redirects = OAuthUris.redirects(input.redirectUris());
        String method = clean(input.tokenEndpointAuthMethod());
        if (method.isEmpty()) method = "none";
        if (!Set.of("none", "client_secret_post", "client_secret_basic").contains(method)) {
            throw new Invalid("invalid_client_metadata", "unsupported token_endpoint_auth_method");
        }
        String uri = clean(input.clientUri());
        if (!uri.isEmpty() && !OAuthUris.httpUrl(uri)) {
            throw new Invalid("invalid_client_metadata", "client_uri must be a valid http(s) URL");
        }
        String name = OAuthUris.clientName(input.clientName(), redirects.getFirst());
        String clientId = generate("moc_", 16);
        String secret = method.equals("none") ? null : generate("mocs_", 32);
        long issued;
        try {
            issued = store.register(new Client(clientId, name, uri, method, secret == null ? null : hash(secret), redirects));
        } catch (DataAccessException e) {
            throw new Invalid(500, "server_error", "failed to register client");
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("client_id", clientId);
        result.put("client_name", name);
        result.put("redirect_uris", redirects);
        result.put("token_endpoint_auth_method", method);
        result.put("grant_types", List.of("authorization_code", "refresh_token"));
        result.put("response_types", List.of("code"));
        result.put("client_id_issued_at", issued);
        if (secret != null) {
            result.put("client_secret", secret);
            result.put("client_secret_expires_at", 0);
        }
        if (!uri.isEmpty()) result.put("client_uri", uri);
        return noStore(201).body(result);
    }

    private Client authenticate(String id, String secret) {
        var client = store.client(id);
        if (client == null) throw new Invalid(401, "invalid_client", "unknown client_id");
        if (!"none".equals(client.method())) {
            if (secret.isEmpty() || client.secretHash() == null) {
                throw new Invalid(401, "invalid_client", "client_secret is required");
            }
            if (!MessageDigest.isEqual(hash(secret).getBytes(UTF_8), client.secretHash().getBytes(UTF_8))) {
                throw new Invalid(401, "invalid_client", "invalid client_secret");
            }
        }
        return client;
    }

    @PostMapping("/token")
    ResponseEntity<?> token(HttpServletRequest request, HttpServletResponse response) {
        McpDiscoveryController.publicCors(response);
        var params = OAuthInput.parameters(request);
        var pair = switch (params.get("grant_type")) {
            case "authorization_code" -> exchange(request, params);
            case "refresh_token" -> refresh(params);
            default -> throw new Invalid("unsupported_grant_type", "supported grant_types are authorization_code and refresh_token");
        };
        return noStore(200).body(pair);
    }

    private static String checkResource(String expected, String supplied) {
        String normalized = OAuthUris.normalize(supplied);
        if (!expected.isEmpty() && !normalized.isEmpty() && !expected.equals(normalized)) {
            throw new Invalid("invalid_target", "resource parameter does not match authorized resource");
        }
        return normalized;
    }

    private OAuthStore.Pair exchange(HttpServletRequest request, Parameters params) {
        String code = params.get("code");
        String redirect = params.get("redirect_uri");
        String verifier = params.get("code_verifier");
        if (code.isEmpty() || redirect.isEmpty() || verifier.isEmpty()) {
            throw new Invalid("invalid_request", "code, redirect_uri, and code_verifier are required");
        }
        var credentials = params.credentials();
        if (credentials.id().isEmpty()) throw new Invalid("invalid_client", "client_id is required");
        var client = authenticate(credentials.id(), credentials.secret());
        var grant = store.consume(code);
        if (grant == null) throw new Invalid("invalid_grant", "authorization code is invalid, expired, or already used");
        if (!grant.client().equals(client.id()) || !grant.redirect().equals(redirect)) {
            throw new Invalid("invalid_grant", "authorization code does not match client_id or redirect_uri");
        }
        String supplied = checkResource(grant.resource(), params.get("resource"));
        if (!OAuthInput.verify(verifier, grant.challenge())) {
            throw new Invalid("invalid_grant", "PKCE code_verifier verification failed");
        }
        String effective = grant.resource();
        if (effective.isEmpty() && !supplied.isEmpty()) {
            OAuthUris.workspaceSlug(supplied, origins, request);
            effective = supplied;
        }
        try {
            return store.issue(client, grant.principal(), effective);
        } catch (DataAccessException | TransactionException e) {
            throw new Invalid(500, "server_error", "failed to issue tokens");
        }
    }

    private OAuthStore.Pair refresh(Parameters params) {
        String raw = params.get("refresh_token");
        if (raw.isEmpty()) throw new Invalid("invalid_request", "refresh_token is required");
        var row = store.token(raw);
        if (row == null) throw new Invalid("invalid_grant", "invalid refresh_token");
        if (!row.type().equals("refresh")) throw new Invalid("invalid_grant", "token is not a refresh token");
        var credentials = params.credentials();
        if (!credentials.id().isEmpty() && !credentials.id().equals(row.client())) {
            throw new Invalid("invalid_grant", "refresh_token does not belong to client_id");
        }
        authenticate(row.client(), credentials.secret());
        if (row.invalidated()) {
            store.revokeFamily(row.grant());
            throw new Invalid("invalid_grant", "refresh_token has been revoked or rotated");
        }
        if (row.expires().isBefore(Instant.now())) throw new Invalid("invalid_grant", "refresh_token has expired");
        checkResource(row.resource(), params.get("resource"));
        var owner = row.principal();
        String role = store.role(owner.user(), owner.workspace());
        if (role.isEmpty() || role.equals("guest")) {
            store.revokeFamily(row.grant());
            throw new Invalid("invalid_grant", "workspace access is no longer valid");
        }
        OAuthStore.Pair pair;
        try {
            pair = store.rotate(row);
        } catch (DataAccessException | TransactionException e) {
            throw new Invalid(500, "server_error", "failed to rotate refresh token");
        }
        if (pair == null) {
            // Another exchange committed between the initial lookup and the conditional update.
            store.revokeFamily(row.grant());
            throw new Invalid("invalid_grant", "refresh_token has already been rotated");
        }
        return pair;
    }

    @PostMapping("/revoke")
    ResponseEntity<Void> revoke(HttpServletRequest request, HttpServletResponse response) {
        McpDiscoveryController.publicCors(response);
        var params = OAuthInput.parameters(request);
        String raw = params.get("token");
        if (raw.isEmpty()) throw new Invalid("invalid_request", "token is required");
        var row = store.token(raw);
        if (row == null) return ResponseEntity.ok().build();
        var credentials = params.credentials();
        if (!credentials.id().isEmpty()) {
            if (!credentials.id().equals(row.client())) throw new Invalid(401, "invalid_client", "client_id mismatch");
            authenticate(row.client(), credentials.secret());
        }
        if (row.type().equals("refresh")) store.revokeFamily(row.grant());
        else store.revokeAccess(raw);
        return ResponseEntity.ok().build();
    }
}
