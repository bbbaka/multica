package ai.multica.server.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.web.MockHttpServletRequest;

class OAuthInputTest {
    @ParameterizedTest
    @ValueSource(strings = {"https://10.0.0.3/return", "https://[fc00::2]/", "https://[fe80::1]/",
            "https://[::ffff:192.168.0.1]/", "https://0.0.0.0/", "http://example.test/return",
            "javascript:example", "file:///return", "tool://user@host/path", "tool:/callback#fragment", ""})
    void rejectsUnsafeRedirects(String address) {
        assertThatThrownBy(() -> OAuthUris.redirects(List.of(address))).isInstanceOf(OAuthInput.Invalid.class);
    }

    @Test
    void numericLoopbackAndCustomSchemesAreAllowedAndDuplicatesRetainOrder() {
        var uris = List.of("http://[::1]:8000/return", "http://localhost:3000", "custom:opaque", "https://app.example.test");
        var supplied = new java.util.ArrayList<>(uris);
        supplied.add(uris.getFirst());
        assertThat(OAuthUris.redirects(supplied)).isEqualTo(uris);
        assertThat(OAuthUris.clientName("", uris.get(2))).isEqualTo("Custom");
        assertThat(OAuthUris.clientName("👋".repeat(101), uris.getFirst())).isEqualTo("👋".repeat(100));
        assertThat(OAuthUris.callback("app:/cb?code=old&x=a&x=b", "new", "a&b", "https://a.test"))
                .isEqualTo("app:/cb?code=new&iss=https%3A%2F%2Fa.test&state=a%26b&x=a&x=b");
    }

    @Test
    void resourceChecksSchemeHostAndSlugAndPreservesQuery() {
        var origins = new McpOrigins("https://api.example.test", "https://app.example.test", "");
        var request = new MockHttpServletRequest();
        request.addHeader("Host", "localhost:1000");
        assertThat(OAuthUris.workspaceSlug("https://app.example.test/api/w/ws/mcp/", origins, request)).isEqualTo("ws");
        assertThat(OAuthUris.workspaceSlug("http://localhost:1000/mcp", origins, request)).isEmpty();
        assertThat(OAuthUris.normalize("https://API.EXAMPLE.TEST/w/WS/mcp/?a=b#ignored"))
                .isEqualTo("https://api.example.test/w/WS/mcp?a=b");
        for (var raw : List.of("https://unrelated.test/mcp", "https://api.example.test/api/w/a%2fb/mcp",
                "https://api.example.test/w/x", "custom:invalid")) {
            assertThatThrownBy(() -> OAuthUris.workspaceSlug(raw, origins, request)).isInstanceOf(OAuthInput.Invalid.class);
        }
    }

    @Test
    void boundedBodyReaderRejectsMalformedAndTrailingInput() {
        var request = new MockHttpServletRequest();
        request.setContentType("application/json");
        request.setContent(new byte[65537]);
        assertThatThrownBy(() -> OAuthInput.parameters(request)).hasMessage("request body too large");
        request.setContent("{} {}".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> OAuthInput.parameters(request)).hasMessage("invalid JSON request body");
        request.setContentType("application/x-www-form-urlencoded");
        request.setContent("bad=%xz".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> OAuthInput.parameters(request)).hasMessage("invalid form-encoded request body");
    }
}
