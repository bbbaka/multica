package ai.multica.server.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.ServerApplication;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.web.servlet.error.BasicErrorController;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpMethod;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

@SpringBootTest(properties = {"JWT_SECRET=local-synthetic-route-test", "REDIS_URL=", "MULTICA_CLOUD_URL="})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class RouteAccessTest {
    private static final Set<String> PUBLIC = Set.of(
            "GET /health", "GET /readyz", "GET /healthz", "GET /api/config",
            "GET /api/share-links/{code}", "GET /api/site/star", "POST /api/site/star/turns",
            "POST /api/contact-sales", "POST /auth/logout", "POST /auth/send-code", "POST /auth/verify-code",
            "POST /auth/google", "GET /oauth/authorize", "GET /.well-known/oauth-authorization-server",
            "GET /.well-known/openid-configuration", "GET /.well-known/oauth-protected-resource/{*suffix}",
            "POST /oauth/register", "POST /oauth/token", "POST /oauth/revoke",
            "OPTIONS /oauth/register", "OPTIONS /oauth/token", "OPTIONS /oauth/revoke",
            "OPTIONS /.well-known/oauth-authorization-server", "OPTIONS /.well-known/openid-configuration",
            "OPTIONS /.well-known/oauth-protected-resource/{*suffix}", "POST /internal/dispatch",
            "GET /api/attachments/{id}/signed-download", "GET /api/avatars/{sig}/{*key}",
            "POST /api/webhooks/autopilots/{token}", "GET /ws", "GET /health/realtime",
            "GET /plugin-surfaces/{token}", "GET /v1/context", "GET /v1/issues/{issue_ref}", "PATCH /v1/issues/{issue_ref}",
            "GET /v1/issues/{issue_ref}/comments", "POST /v1/issues/{issue_ref}/comments",
            "GET /v1/tasks/{task_id}/messages", "GET /v1/storage/{scope}", "GET /v1/storage/{scope}/{key}",
            "PUT /v1/storage/{scope}/{key}", "DELETE /v1/storage/{scope}/{key}",
            "GET /api/apps/oauth/callback", "GET /api/integrations/composio/callback",
            "POST /api/apps/mcp", "POST /api/apps/mcp/{app}", "POST /api/apps/lark/proxy",
            "OPTIONS /mcp", "OPTIONS /api/mcp", "OPTIONS /w/{slug}/mcp", "OPTIONS /api/w/{slug}/mcp",
            "GET /api/github/setup", "POST /api/webhooks/github",
            "POST /api/webhooks/vcs/{connectionId}", "POST /api/webhooks/stripe");

    @Autowired RequestMappingHandlerMapping mapping;
    @Autowired MockMvc mvc;
    @Autowired Authentication authentication;

    @Test
    void aNewHandlerInTheApplicationRootPackageIsProtectedByDefault() throws Exception {
        var handler = new HandlerMethod(new ServerApplication(), ServerApplication.class.getMethod("main", String[].class));
        var response = new MockHttpServletResponse();
        assertThat(authentication.preHandle(new MockHttpServletRequest("GET", "/"), response, handler)).isFalse();
        assertThat(response.getStatus()).isEqualTo(401);
    }

    @Test
    void everyApplicationMappingOutsideTheExplicitExceptionsRequiresCredentials() throws Exception {
        var exceptions = new TreeSet<String>();
        var protectedRoutes = new TreeSet<String>();
        for (var route : mapping.getHandlerMethods().entrySet()) {
            var method = route.getValue();
            if (BasicErrorController.class.isAssignableFrom(method.getBeanType())) {
                continue;
            }
            boolean anonymous = method.getBeanType().isAnnotationPresent(NoSessionRequired.class)
                    || method.hasMethodAnnotation(NoSessionRequired.class);
            var verbs = route.getKey().getMethodsCondition().getMethods();
            assertThat(verbs).as("explicit method for %s", method).isNotEmpty();
            for (var verb : verbs) {
                for (String pattern : route.getKey().getPatternValues()) {
                    String key = verb + " " + pattern;
                    if (anonymous) {
                        exceptions.add(key);
                        continue;
                    }
                    protectedRoutes.add(key);
                    var target = URI.create(pattern.replaceAll("\\{[^}]+}", UUID.randomUUID().toString()));
                    mvc.perform(request(HttpMethod.valueOf(verb.name()), target)
                            .header("X-User-ID", UUID.randomUUID()).header("X-Actor-Source", "task_token")
                            .header("X-Workspace-ID", UUID.randomUUID())).andExpect(status().isUnauthorized());
                }
            }
        }
        assertThat(exceptions).containsExactlyInAnyOrderElementsOf(PUBLIC);
        assertThat(protectedRoutes).contains("GET /api/me", "POST /api/cli-token", "POST /api/tokens");

        var inventory = new TreeSet<>(protectedRoutes);
        inventory.addAll(exceptions);
        // CONNECT and QUERY have no RequestMethod enum. Exercise their filter before exporting them.
        for (String path : List.of("/mcp", "/api/mcp", "/w/{slug}/mcp", "/api/w/{slug}/mcp")) {
            for (String verb : List.of("CONNECT", "QUERY")) {
                mvc.perform(request(HttpMethod.valueOf(verb), URI.create(path.replace("{slug}", "example"))))
                        .andExpect(status().isUnauthorized());
                inventory.add(verb + " " + path);
            }
        }
        // The Spring catch-all includes its own base, which chi registers separately.
        for (String verb : List.of("GET", "OPTIONS")) {
            String base = "/.well-known/oauth-protected-resource";
            mvc.perform(request(HttpMethod.valueOf(verb), URI.create(base))).andExpect(status().is2xxSuccessful());
            inventory.add(verb + " " + base);
        }
        String output = System.getenv("MULTICA_TEST_JAVA_ROUTES");
        if (output != null && !output.isBlank()) Files.write(Path.of(output), inventory);
    }
}
