package ai.multica.server.mcp;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;

@Component
public final class McpOrigins {
    private final String publicUrl;
    final String appUrl;

    McpOrigins(@Value("${MULTICA_PUBLIC_URL:}") String publicUrl,
               @Value("${MULTICA_APP_URL:}") String appUrl,
               @Value("${FRONTEND_ORIGIN:}") String frontendOrigin) {
        this.publicUrl = trimUrl(publicUrl);
        String app = trimUrl(appUrl);
        this.appUrl = app.isEmpty() ? trimUrl(frontendOrigin) : app;
    }

    public String issuer(HttpServletRequest request) {
        if (!publicUrl.isEmpty()) {
            return publicUrl;
        }
        return requestOrigin(request);
    }

    static String requestOrigin(HttpServletRequest request) {
        String scheme = first(request.getHeader("X-Forwarded-Proto"));
        if (!scheme.equals("https") && !scheme.equals("http")) {
            scheme = request.isSecure() ? "https" : "http";
        }
        String host = first(request.getHeader("X-Forwarded-Host"));
        if (host.isEmpty()) {
            String header = request.getHeader(HttpHeaders.HOST);
            host = header == null ? "" : header.strip();
        }
        return host.isEmpty() ? "" : scheme + "://" + host;
    }

    private static String first(String header) {
        return header == null ? "" : header.split(",", 2)[0].strip();
    }

    static String trimUrl(String value) {
        return value.strip().replaceFirst("/+$", "");
    }
}
