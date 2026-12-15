package ai.multica.server.plugins;

import ai.multica.server.GoJson;
import ai.multica.server.auth.Authentication;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.TreeSet;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.PathContainer;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

/** Apply bearer-only authentication and rate limits even to unmapped public API requests. */
@Component
@Order(1)
class PluginApiBoundary extends OncePerRequestFilter {
    private final ObjectProvider<RequestMappingHandlerMapping> routes;
    private final PluginRateLimiter limiter;
    private final ObjectMapper json;

    PluginApiBoundary(ObjectProvider<RequestMappingHandlerMapping> routes, PluginRateLimiter limiter, ObjectMapper json) {
        this.routes = routes;
        this.limiter = limiter;
        this.json = json;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String uri = request.getRequestURI();
        return !(uri.equals("/v1") || uri.startsWith("/v1/"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String auth = request.getHeader("Authorization");
        auth = auth == null ? "" : auth.strip();
        String token = auth.regionMatches(true, 0, "Bearer ", 0, 7) ? auth.substring(7).strip() : "";
        if (!token.startsWith("mpi_") && !token.startsWith("mpc_")) {
            write(response, ProblemResponses.problem(request, 401, "plugin_bearer_required", "plugin bearer token required"));
            return;
        }
        var rejection = limiter.check(request, token);
        if (rejection != null) {
            write(response, rejection);
            return;
        }

        // Spring supplies implicit HEAD and OPTIONS handlers. Only explicit Action API verbs apply.
        var path = PathContainer.parsePath(request.getRequestURI());
        var allowed = new TreeSet<String>();
        for (var entry : routes.getObject().getHandlerMethods().entrySet()) {
            if (entry.getValue().getBeanType() != PluginPublicController.class) {
                continue;
            }
            var patterns = entry.getKey().getPathPatternsCondition();
            if (patterns != null && patterns.getPatterns().stream().anyMatch(p -> p.matches(path))) {
                entry.getKey().getMethodsCondition().getMethods().forEach(method -> allowed.add(method.name()));
            }
        }
        if (allowed.isEmpty()) {
            write(response, ProblemResponses.problem(request, 404, "not_found", "resource not found"));
        } else if (!allowed.contains(request.getMethod())) {
            var headers = new HttpHeaders();
            headers.set("Allow", String.join(", ", allowed));
            write(response, ProblemResponses.problem(request, 405, "method_not_allowed", "method not allowed", null, headers));
        } else {
            request.setAttribute(Authentication.PLUGIN_BEARER_TOKEN, token);
            chain.doFilter(request, response);
        }
    }

    private void write(HttpServletResponse response, ResponseEntity<ProblemResponses.Problem> problem) throws IOException {
        response.setStatus(problem.getStatusCode().value());
        problem.getHeaders().forEach((name, values) -> response.setHeader(name, values.getFirst()));
        String encoded = GoJson.htmlSafe(json.writeValueAsString(problem.getBody()));
        response.getOutputStream().write((encoded + "\n").getBytes(StandardCharsets.UTF_8));
    }
}
