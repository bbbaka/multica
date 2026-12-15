package ai.multica.server.mcpgateway;

import static org.springframework.web.bind.annotation.RequestMethod.*;

import ai.multica.server.GoJson;
import ai.multica.server.RequestJson;
import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.Authentication.McpPrincipal;
import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.issues.McpWriteBackend;
import ai.multica.server.publicapi.PublicRateLimiter;
import ai.multica.server.reads.McpReadBackend;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping({"/mcp", "/api/mcp", "/w/{slug}/mcp", "/api/w/{slug}/mcp"})
class McpGatewayController {
    private static final int MAX_BODY = 1 << 20;
    private static final String INSTRUCTIONS =
            "Multica is the team workspace for human and AI agent work (issues, projects, docs, agents, squads). "
            + "Use search or get_project_context to load team context before acting. "
            + "Issue identifiers like MUL-123 are accepted wherever an issue ID is expected. "
            + "Use edit_doc with find-and-replace edits (or base_revision) so you do not overwrite teammate edits. "
            + "Use add_comment with idempotency_key when retrying writes.";
    private final ObjectMapper json;
    private final McpReadBackend reads;
    private final McpWriteBackend writes;
    private final PublicRateLimiter limits;
    private final McpAudit audit;
    private final String appUrl;
    private final JsonNode templates;
    private final List<JsonNode> tools;
    private final List<JsonNode> readTools;

    McpGatewayController(ObjectMapper json, McpReadBackend reads, McpWriteBackend writes, PublicRateLimiter limits,
                         McpAudit audit, @Value("${MULTICA_APP_URL:}") String app,
                         @Value("${FRONTEND_ORIGIN:}") String origin) throws IOException {
        this.json = json;
        this.reads = reads;
        this.writes = writes;
        this.limits = limits;
        this.audit = audit;
        var url = app.strip().replaceFirst("/+$", "");
        this.appUrl = url.isEmpty() ? origin.strip().replaceFirst("/+$", "") : url;
        try (var stream = new ClassPathResource("mcpgateway/catalog.json").getInputStream()) {
            JsonNode catalog = json.readTree(stream);
            templates = catalog.required("resourceTemplates");
            tools = java.util.stream.StreamSupport.stream(catalog.required("tools").spliterator(), false).toList();
            readTools = tools.stream().filter(t -> !McpTools.isWrite(t.required("name").textValue())).toList();
        }
    }

    @NoSessionRequired
    @RequestMapping(method = OPTIONS)
    void options(HttpServletResponse response) {
        response.setStatus(204);
    }

    @RequestMapping(method = {GET, HEAD, PUT, DELETE, PATCH, TRACE})
    void unsupported(HttpServletRequest request, HttpServletResponse response) throws IOException {
        if (limited(request, response)) return;
        response.setHeader("Allow", "POST");
        plain(response, 405, "method not allowed");
    }

    @RequestMapping(method = POST)
    void post(HttpServletRequest request, HttpServletResponse response,
              @PathVariable(required = false) String slug) throws IOException {
        if (limited(request, response)) return;
        var principal = (McpPrincipal) request.getAttribute(Authentication.MCP_AUTH);
        byte[] body;
        try {
            body = request.getInputStream().readNBytes(MAX_BODY + 1);
        } catch (IOException e) {
            plain(response, 400, "{\"error\":\"failed to read request body\"}");
            return;
        }
        if (body.length > MAX_BODY) {
            plain(response, 413, "{\"error\":\"request too large\"}");
            return;
        }

        // Decode the entire envelope before executing any item, including notification writes.
        boolean batch = new String(body, StandardCharsets.UTF_8).stripLeading().startsWith("[");
        List<Message> messages;
        try {
            messages = batch
                    ? Arrays.asList((Message[]) RequestJson.reader(Message[].class)
                            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(body))
                    : Collections.singletonList(RequestJson.reader(Message.class)
                            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(body));
        } catch (IOException e) {
            write(response, error(null, -32700, "parse error"));
            return;
        }
        if (messages.isEmpty()) {
            write(response, error(null, -32600, "empty batch"));
            return;
        }

        String workspace = first(request, "X-Workspace-Slug", "X-Workspace-ID");
        String client = McpAudit.client(principal, first(request, "X-MCP-Client", "User-Agent"));
        var session = new McpSession(request, principal, Objects.toString(slug, "").strip(), workspace,
                client, appUrl, json, reads, writes);
        var replies = new ArrayList<ObjectNode>();
        for (var message : messages) {
            if (message == null) continue;
            String method = Objects.toString(message.method(), "");
            if (method.startsWith("notifications/")) continue;
            ObjectNode reply;
            try {
                Object result = dispatch(session, method, message.params() == null ? json.nullNode() : message.params());
                reply = envelope(message.id()).set("result", json.valueToTree(result));
            } catch (RpcError e) {
                reply = error(message.id(), e.code, e.getMessage());
            }
            if (message.id() != null && !message.id().isNull()) replies.add(reply);
        }
        if (replies.isEmpty()) response.setStatus(202);
        else write(response, batch ? replies : replies.getFirst());
    }

    private Object dispatch(McpSession session, String method, JsonNode params) {
        return switch (method) {
            case "ping" -> Map.of();
            case "initialize" -> initialize(McpJson.text(params, "protocolVersion").strip());
            case "tools/list" -> Map.of("tools", session.writable() ? tools : readTools);
            case "tools/call" -> {
                String name = McpJson.text(params, "name");
                if (name.isBlank() || (params.hasNonNull("arguments") && !params.get("arguments").isObject())) {
                    throw new RpcError(-32602, "invalid params: tool name is required");
                }
                yield new McpTools(session, audit).execute(name, params.path("arguments"));
            }
            case "resources/templates/list" -> Map.of("resourceTemplates", templates);
            case "resources/list" -> new McpResources(session, audit).list();
            case "resources/read" -> {
                String uri = McpJson.text(params, "uri");
                if (uri.isBlank()) throw new RpcError(-32602, "invalid params: uri is required");
                yield new McpResources(session, audit).read(uri);
            }
            default -> throw new RpcError(-32601, "method not found: " + method);
        };
    }

    private static Object initialize(String requested) {
        String version = switch (requested) {
            case "2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25" -> requested;
            default -> "2025-03-26";
        };
        return Map.of("protocolVersion", version, "instructions", INSTRUCTIONS,
                "capabilities", Map.of("tools", Map.of(), "resources", Map.of("subscribe", false, "listChanged", false)),
                "serverInfo", Map.of("name", "multica", "version", "1.0.0"));
    }

    private boolean limited(HttpServletRequest request, HttpServletResponse response) throws IOException {
        if (!(request.getAttribute(Authentication.MCP_AUTH) instanceof McpPrincipal)) {
            plain(response, 401, "{\"error\":\"unauthorized\"}");
            return true;
        }
        String bearer = request.getHeader("Authorization").strip().substring(7).strip();
        if (!limits.mcpExceeded(AccountPolicy.hash(bearer))) return false;
        response.setHeader("Retry-After", "60");
        response.setStatus(429);
        write(response, Map.of("error", "MCP rate limit exceeded"));
        return true;
    }

    private static String first(HttpServletRequest request, String preferred, String fallback) {
        String value = request.getHeader(preferred);
        return value == null || value.isBlank() ? Objects.toString(request.getHeader(fallback), "").strip() : value.strip();
    }

    private ObjectNode envelope(JsonNode id) {
        return json.createObjectNode().put("jsonrpc", "2.0").set("id", id);
    }

    private ObjectNode error(JsonNode id, int code, String message) {
        var result = envelope(id);
        result.putObject("error").put("code", code).put("message", message);
        return result;
    }

    private void write(HttpServletResponse response, Object payload) throws IOException {
        response.setContentType("application/json");
        String encoded = GoJson.htmlSafe(json.writeValueAsString(payload)) + "\n";
        response.getOutputStream().write(encoded.getBytes(StandardCharsets.UTF_8));
    }

    private static void plain(HttpServletResponse response, int status, String message) throws IOException {
        response.setStatus(status);
        response.setContentType("text/plain; charset=utf-8");
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
    }

    private record Message(String jsonrpc, JsonNode id, String method, JsonNode params) {}

    static final class RpcError extends RuntimeException {
        final int code;
        RpcError(int code, String message) {
            super(message);
            this.code = code;
        }
    }
}
