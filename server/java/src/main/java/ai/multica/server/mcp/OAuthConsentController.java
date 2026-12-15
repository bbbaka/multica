package ai.multica.server.mcp;

import static ai.multica.server.mcp.OAuthInput.clean;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.mcp.OAuthInput.Invalid;
import ai.multica.server.mcp.OAuthStore.Client;
import ai.multica.server.mcp.OAuthStore.Code;
import ai.multica.server.mcp.OAuthStore.Principal;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/oauth/mcp")
class OAuthConsentController {
    private static final List<String> READ = List.of("mcp:read");
    private static final List<String> WRITE = List.of("mcp:read", "mcp:write");
    private final OAuthStore store;
    private final McpOrigins origins;

    OAuthConsentController(OAuthStore store, McpOrigins origins) {
        this.store = store;
        this.origins = origins;
    }

    @ExceptionHandler(Invalid.class)
    ResponseEntity<?> error(Invalid error) {
        return ResponseEntity.status(error.status).body(Map.of("error", error.getMessage()));
    }

    private static Invalid reject(int status, String message) {
        return new Invalid(status, "invalid_request", message);
    }

    private static UUID user(HttpServletRequest request) {
        return (UUID) request.getAttribute(SessionTokens.USER_ID);
    }

    private static boolean bound(HttpServletRequest request) {
        return request.getAttribute("multica.patWorkspaceId") != null;
    }

    private static UUID id(String raw, String error) {
        if (raw.length() == 32) {
            raw = raw.substring(0, 8) + "-" + raw.substring(8, 12) + "-" + raw.substring(12, 16) + "-"
                    + raw.substring(16, 20) + "-" + raw.substring(20);
        }
        try {
            var uuid = UUID.fromString(raw);
            if (uuid.toString().equalsIgnoreCase(raw)) return uuid;
        } catch (IllegalArgumentException ignored) {
            // Return the field-specific validation response.
        }
        throw reject(400, error);
    }

    private static void required(String client, String redirect) {
        if (client.isEmpty() || redirect.isEmpty()) throw reject(400, "client_id and redirect_uri are required");
    }

    private Client registered(String id, String redirect) {
        try {
            var client = store.client(id);
            if (client == null) throw reject(404, "unknown OAuth client");
            if (!client.redirects().contains(redirect)) throw reject(400, "redirect_uri does not match registered client");
            return client;
        } catch (DataAccessException e) {
            throw reject(500, "failed to load OAuth client");
        }
    }

    private static List<String> requested(String raw) {
        var scopes = Arrays.asList(clean(raw).toLowerCase(Locale.ROOT).split("(?U)\\s+"));
        if (scopes.contains("write") || scopes.contains("mcp:write")) return WRITE;
        return scopes.contains("read") || scopes.contains("mcp:read") ? READ : WRITE;
    }

    @GetMapping("/client")
    ResponseEntity<?> info(HttpServletRequest request) {
        if (bound(request)) throw reject(403, "workspace-scoped tokens cannot access MCP OAuth management");
        String id = clean(request.getParameter("client_id"));
        String redirect = clean(request.getParameter("redirect_uri"));
        required(id, redirect);
        Client client = registered(id, redirect);
        String slug = OAuthUris.workspaceSlug(clean(request.getParameter("resource")), origins, request);
        return ResponseEntity.ok(Map.of("client_id", id, "client_name", client.name(), "client_uri", client.uri(),
                "redirect_uri", redirect, "redirect_host", OAuthUris.display(redirect), "locked_workspace_slug", slug,
                "requested_scopes", requested(request.getParameter("scope"))));
    }

    record Decision(String clientId, String redirectUri, String codeChallenge, String codeChallengeMethod, String state,
                    String workspaceId, String access, String resource) {}

    @PostMapping("/authorize")
    ResponseEntity<?> authorize(HttpServletRequest request) {
        if (request.getAttribute("multica.pat") != null) {
            throw reject(403, "personal access tokens cannot authorize OAuth clients; use an interactive session");
        }
        var input = OAuthInput.json(request, Decision.class, "invalid_request");
        String client = clean(input.clientId());
        String redirect = clean(input.redirectUri());
        required(client, redirect);
        if (!clean(input.codeChallengeMethod()).equals("S256")) throw reject(400, "PKCE code_challenge_method must be S256");
        String challenge = clean(input.codeChallenge());
        if (!OAuthInput.validChallenge(challenge)) throw reject(400, "invalid PKCE code_challenge");
        registered(client, redirect);
        String resource = clean(input.resource());
        String locked = OAuthUris.workspaceSlug(resource, origins, request);
        UUID workspace = id(clean(input.workspaceId()), "valid workspace_id is required");
        UUID user = user(request);
        try {
            String role = store.role(user, workspace);
            if (role.isEmpty()) throw reject(403, "you are not a member of the selected workspace");
            if (role.equals("guest")) throw reject(403, "guests cannot authorize MCP clients");
            String slug = store.slug(workspace);
            if (slug == null) throw reject(404, "workspace not found");
            if (!locked.isEmpty() && !locked.equalsIgnoreCase(slug)) {
                throw reject(400, "selected workspace does not match the requested MCP endpoint");
            }
        } catch (DataAccessException e) {
            throw reject(500, "failed to verify workspace membership");
        }
        var scopes = switch (clean(input.access())) {
            case "ro" -> READ;
            case "rw", "" -> WRITE;
            default -> throw reject(400, "access must be 'rw' or 'ro'");
        };
        var principal = new Principal(user, workspace, scopes);
        try {
            String code = store.createCode(new Code(principal, client, redirect, challenge, OAuthUris.normalize(resource)));
            return ResponseEntity.ok().header("Cache-Control", "no-store").body(Map.of("redirect_to",
                    OAuthUris.callback(redirect, code, input.state(), origins.issuer(request))));
        } catch (DataAccessException e) {
            throw reject(500, "failed to issue authorization code");
        }
    }

    @GetMapping("/grants")
    ResponseEntity<?> grants(HttpServletRequest request) {
        if (bound(request)) throw reject(403, "workspace-scoped tokens cannot list MCP OAuth connections");
        try {
            return ResponseEntity.ok(store.grants(user(request)));
        } catch (DataAccessException e) {
            throw reject(500, "failed to load connected OAuth clients");
        }
    }

    @DeleteMapping("/grants/{id}")
    ResponseEntity<?> revoke(HttpServletRequest request, @PathVariable String id) {
        if (bound(request)) throw reject(403, "workspace-scoped tokens cannot revoke MCP OAuth connections");
        try {
            if (!store.revokeOwned(id(id, "invalid grant id"), user(request))) throw reject(404, "OAuth connection not found");
            return ResponseEntity.noContent().build();
        } catch (DataAccessException e) {
            throw reject(500, "failed to revoke OAuth connection");
        }
    }
}
