package ai.multica.server.mcpgateway;

import ai.multica.server.auth.Authentication;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.regex.Pattern;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(1)
class McpGatewayFilter extends OncePerRequestFilter {
    private static final Pattern GATEWAY = Pattern.compile("(?:/api)?(?:/w/[^/]+)?/mcp");
    private final Authentication auth;
    private final McpGatewayController gateway;

    McpGatewayFilter(Authentication auth, McpGatewayController gateway) {
        this.auth = auth;
        this.gateway = gateway;
    }

    @Override protected boolean shouldNotFilter(HttpServletRequest request) {
        return !GATEWAY.matcher(request.getRequestURI()).matches();
    }

    @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                              FilterChain chain) throws IOException, ServletException {
        response.setHeader("Access-Control-Allow-Origin", "*");
        response.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        response.setHeader("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept, MCP-Protocol-Version");
        response.setHeader("Access-Control-Expose-Headers", "WWW-Authenticate");
        // Servlet dispatch does not cover all chi methods. Never delegate TRACE to its echo handler.
        switch (request.getMethod()) {
            case "QUERY", "CONNECT", "TRACE" -> {
                if (auth.authenticateMcpGateway(request, response)) gateway.unsupported(request, response);
            }
            default -> chain.doFilter(request, response);
        }
    }
}
