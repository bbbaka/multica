package ai.multica.server.mcpgateway;

import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.Authentication.McpPrincipal;
import ai.multica.server.auth.SessionTokens;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/** Each internal call has its own body, authenticated attributes and allowlisted inputs. */
final class McpRequest extends HttpServletRequestWrapper {
    private final Map<String, Object> attributes = new HashMap<>();
    private final Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private final Map<String, String[]> parameters = new HashMap<>();
    private final String method;
    private final int length;
    private final Body stream;

    McpRequest(McpSession session, String method, String workspace, Map<String, String> params,
               byte[] payload, String idempotencyKey) {
        super(session.request());
        this.method = method;
        this.length = payload.length;
        this.stream = new Body(payload);
        params.forEach((key, value) -> parameters.put(key, new String[]{value}));
        var principal = session.principal();
        attributes.put(SessionTokens.USER_ID, principal.userId());
        attributes.put(Authentication.MCP_AUTH, new McpPrincipal(principal.authType(), principal.tokenId(),
                principal.grantId(), session.client(), principal.tokenPrefix(), principal.userId(),
                principal.workspaceId(), principal.scopes()));
        if (principal.workspaceId() != null) {
            attributes.put(Authentication.WORKSPACE, principal.workspaceId());
        }
        headers.put("X-User-ID", principal.userId().toString());
        headers.put("X-Actor-Source", "mcp");
        if (!workspace.isEmpty()) headers.put("X-Workspace-ID", workspace);
        if (length > 0) headers.put("Content-Type", "application/json");
        if (!idempotencyKey.isEmpty()) headers.put("Idempotency-Key", idempotencyKey);
    }

    @Override public String getMethod() { return method; }
    @Override public Object getAttribute(String key) { return attributes.get(key); }
    @Override public Enumeration<String> getAttributeNames() { return Collections.enumeration(attributes.keySet()); }
    @Override public void setAttribute(String key, Object value) {
        if (value == null) removeAttribute(key);
        else attributes.put(key, value);
    }
    @Override public void removeAttribute(String key) { attributes.remove(key); }
    @Override public String getParameter(String key) { return parameters.containsKey(key) ? parameters.get(key)[0] : null; }
    @Override public String[] getParameterValues(String key) { return parameters.get(key); }
    @Override public Enumeration<String> getParameterNames() { return Collections.enumeration(parameters.keySet()); }
    @Override public Map<String, String[]> getParameterMap() { return Collections.unmodifiableMap(parameters); }
    @Override public String getQueryString() { return null; }
    @Override public Cookie[] getCookies() { return null; }
    @Override public String getHeader(String name) { return headers.get(name); }
    @Override public Enumeration<String> getHeaderNames() { return Collections.enumeration(headers.keySet()); }
    @Override public Enumeration<String> getHeaders(String name) {
        return headers.containsKey(name) ? Collections.enumeration(Collections.singleton(headers.get(name)))
                : Collections.emptyEnumeration();
    }
    @Override public int getIntHeader(String name) { return -1; }
    @Override public long getDateHeader(String name) { return -1; }
    @Override public String getContentType() { return headers.get("Content-Type"); }
    @Override public int getContentLength() { return length; }
    @Override public long getContentLengthLong() { return length; }
    @Override public ServletInputStream getInputStream() { return stream; }
    @Override public BufferedReader getReader() {
        return new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8));
    }

    private static final class Body extends ServletInputStream {
        private final ByteArrayInputStream bytes;
        Body(byte[] payload) { bytes = new ByteArrayInputStream(payload); }
        @Override public boolean isFinished() { return bytes.available() == 0; }
        @Override public boolean isReady() { return true; }
        @Override public int read() { return bytes.read(); }
        @Override public int read(byte[] b, int off, int len) { return bytes.read(b, off, len); }
        @Override public void setReadListener(ReadListener listener) { throw new UnsupportedOperationException(); }
    }
}
