package ai.multica.server.mcpgateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.Authentication.McpPrincipal;
import ai.multica.server.issues.McpWriteBackend;
import ai.multica.server.publicapi.PublicRateLimiter;
import ai.multica.server.reads.McpReadBackend;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class McpProtocolTest {
    private final ObjectMapper json = new ObjectMapper();
    private final PublicRateLimiter limits = mock(PublicRateLimiter.class);
    private final McpReadBackend reads = mock(McpReadBackend.class);
    private final McpWriteBackend writes = mock(McpWriteBackend.class);
    private final McpAudit audit = mock(McpAudit.class);
    private final String credential = "mul_" + UUID.randomUUID();

    private McpPrincipal principal(String scope) {
        return new McpPrincipal("pat", UUID.randomUUID(), null, "Fixture", "prefix", UUID.randomUUID(), null,
                scope.isEmpty() ? List.of() : List.of(scope));
    }

    private MockHttpServletResponse post(String body, String scope, int status) throws Exception {
        var request = new MockHttpServletRequest("POST", "/mcp");
        request.addHeader("Authorization", "Bearer " + credential);
        request.setAttribute(Authentication.MCP_AUTH, principal(scope));
        request.setContent(body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var response = new MockHttpServletResponse();
        new McpGatewayController(json, reads, writes, limits, audit, "", "").post(request, response, null);
        assertThat(response.getStatus()).isEqualTo(status);
        return response;
    }

    private JsonNode rpc(String input, String scope) throws Exception {
        return json.readTree(post(input, scope, 200).getContentAsByteArray());
    }

    @Test
    void handlesBatchesNotificationsVersionsAndIdsWithoutState() throws Exception {
        var output = rpc("""
                [{"method":"initialize","params":{"protocolVersion":" 2025-11-25 "},"id":"hello"},
                 {"method":"ping","id":null},{"method":"notifications/initialized","id":99},
                 {"method":"initialize","id":0},{"method":"ping","id":5},
                 {"method":"missing","id":6},{"method":"tools/call","params":{"name":"search","arguments":[]},"id":7},
                 {"method":"resources/read","id":8}]
                """, "full");
        assertThat(output.size()).isEqualTo(6);
        assertThat(output.at("/0/id").asText()).isEqualTo("hello");
        assertThat(output.at("/0/result/protocolVersion").asText()).isEqualTo("2025-11-25");
        assertThat(output.at("/1/result/protocolVersion").asText()).isEqualTo("2025-03-26");
        assertThat(output.at("/2/result").isEmpty()).isTrue();
        assertThat(output.at("/3/error/code").asInt()).isEqualTo(-32601);
        assertThat(output.at("/4/error/code").asInt()).isEqualTo(-32602);
        assertThat(output.at("/5/error/code").asInt()).isEqualTo(-32602);
        assertThat(post("[{\"method\":\"ping\"},null]", "full", 202).getContentAsByteArray()).isEmpty();
        verifyNoInteractions(reads, writes, audit);
    }

    @Test
    void validatesAllBatchItemsBeforeAnySideEffectsAndLimitsTheBodyBeforeParsing() throws Exception {
        String write = "{\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"create_issue\"}}";
        for (String input : List.of("", "{", "{} {}", "true", "[] {}", "[1]", "[" + write + ",{\"method\":3}]")) {
            var error = rpc(input, "full");
            assertThat(error.required("id").isNull()).isTrue();
            assertThat(error.at("/error/code").asInt()).isEqualTo(-32700);
        }
        assertThat(rpc("[]", "full").at("/error/code").asInt()).isEqualTo(-32600);
        assertThat(post(" ".repeat(1 << 20), "full", 200).getContentAsString()).contains("parse error");
        assertThat(post(" ".repeat((1 << 20) + 1), "full", 413).getContentAsString()).contains("request too large");
        verifyNoInteractions(reads, writes, audit);
    }

    @Test
    void distinguishesCatalogVisibilityFromPlainToolErrors() throws Exception {
        String list = "{\"id\":1,\"method\":\"tools/list\"}";
        for (String scope : List.of("mcp:write", "full", "")) {
            var tools = rpc(list, scope).at("/result/tools");
            assertThat(tools.size()).isEqualTo(13);
            tools.forEach(tool -> assertThat(tool.at("/annotations/readOnlyHint").asBoolean())
                    .isEqualTo(!McpTools.isWrite(tool.get("name").textValue())));
        }
        var read = rpc(list, "mcp:read").at("/result/tools");
        assertThat(read.size()).isEqualTo(8);
        assertThat(read.findValuesAsText("name")).doesNotContain("create_doc", "edit_doc", "create_issue");
        var denied = rpc("{\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"edit_doc\"}}", "mcp:read");
        assertThat(denied.at("/result/isError").asBoolean()).isTrue();
        assertThat(denied.at("/result/content/0/text").asText()).contains("requires mcp:write scope");
        verifyNoInteractions(reads, writes);
    }

    @Test
    void rateLimitUsesOnlyTheAuthenticatedCredentialHash() throws Exception {
        when(limits.mcpExceeded(AccountPolicy.hash(credential))).thenReturn(true);
        var response = post("{}", "full", 429);
        assertThat(response.getHeader("Retry-After")).isEqualTo("60");
        assertThat(response.getContentAsString()).contains("MCP rate limit exceeded");
        verifyNoInteractions(reads, writes, audit);
    }

    @Test
    void handlesUriDecodingAndUnicodeBoundaries() {
        assertThat(McpResources.parse("multica://W/design/docs/ABC%2B123?view=1").ref()).isEqualTo("ABC+123");
        assertThatThrownBy(() -> McpResources.parse("multica://w/design/tasks/x"))
                .isInstanceOf(McpJson.Failure.class).hasMessageContaining("unsupported resource kind");
        assertThat(McpJson.truncate("😀界🚀", 7, 6, "...")).isEqualTo("😀...");
        assertThat(McpAudit.summarize("  😀 \t\n🚀AB", 3)).isEqualTo("😀 🚀…");
    }
}
