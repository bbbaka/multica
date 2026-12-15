package ai.multica.server.mcpgateway;

import static ai.multica.server.mcpgateway.McpJson.*;
import static ai.multica.server.reads.McpReadBackend.Operation.*;

import ai.multica.server.auth.Authentication.McpPrincipal;
import ai.multica.server.issues.McpWriteBackend;
import ai.multica.server.reads.McpReadBackend;
import ai.multica.server.reads.McpReadBackend.Operation;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.http.ResponseEntity;

/** Immutable request context. No workspace selection is carried from one batch item to the next. */
record McpSession(HttpServletRequest request, McpPrincipal principal, String urlWorkspace, String headerWorkspace,
                  String client, String appUrl, ObjectMapper json, McpReadBackend reads, McpWriteBackend writes) {
    record Workspace(String id, String name, String slug, String issuePrefix) {
        boolean matches(String selector) {
            return id.equals(selector) || slug.equalsIgnoreCase(selector);
        }

        ObjectNode fields() {
            var node = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode()
                    .put("id", id).put("name", name).put("slug", slug);
            if (!issuePrefix.isEmpty()) node.put("issue_prefix", issuePrefix);
            return node;
        }
    }

    boolean writable() {
        var scopes = principal.scopes();
        return scopes == null || scopes.isEmpty() || scopes.contains("full") || scopes.contains("mcp:write");
    }

    boolean locked() {
        return principal.workspaceId() != null || !urlWorkspace.isEmpty();
    }

    List<Workspace> workspaces() {
        var result = new ArrayList<Workspace>();
        for (JsonNode node : get(WORKSPACES, null, "", Map.of())) {
            var ws = new Workspace(text(node, "id"), text(node, "name"), text(node, "slug"), text(node, "issue_prefix"));
            if (principal.workspaceId() != null && !ws.id().equals(principal.workspaceId().toString())) continue;
            if (urlWorkspace.isEmpty() || ws.matches(urlWorkspace)) result.add(ws);
        }
        if (result.isEmpty() && !urlWorkspace.isEmpty()) {
            throw new Failure("workspace " + quote(urlWorkspace) + " is not accessible with this token");
        }
        return result;
    }

    Workspace resolve(String selector) {
        var list = workspaces();
        if (list.isEmpty()) throw new Failure("no accessible workspaces found for this token");
        if (locked()) {
            var pinned = list.getFirst();
            if (!selector.isEmpty() && !pinned.matches(selector)) {
                throw new Failure("this MCP connection is locked to workspace " + quote(pinned.slug())
                        + " (" + pinned.id() + "); cannot access " + quote(selector));
            }
            return pinned;
        }
        String hint = selector.isEmpty() ? headerWorkspace : selector;
        for (var ws : list) {
            if (!hint.isEmpty() && ws.matches(hint)) return ws;
        }
        var slugs = list.stream().map(Workspace::slug).collect(Collectors.joining(", "));
        if (!selector.isEmpty()) {
            throw new Failure("workspace " + quote(selector) + " not found or not accessible; available workspaces: " + slugs);
        }
        if (list.size() == 1) return list.getFirst();
        throw new Failure("multiple workspaces available (" + slugs
                + "); pass the workspace parameter or connect to /w/{slug}/mcp");
    }

    void link(ObjectNode node, Workspace ws, String kind, String ref) {
        if (!appUrl.isEmpty() && !ws.slug().isEmpty() && !ref.isEmpty()) {
            node.put("url", appUrl + "/" + ws.slug() + "/" + kind + "/" + ref);
        }
    }

    JsonNode get(Operation operation, Workspace ws, String id, Map<String, String> query) {
        var inner = new McpRequest(this, "GET", ws == null ? "" : ws.id(), query, new byte[0], "");
        return decode(reads.invoke(operation, inner, id));
    }

    ObjectNode document(Operation operation, Workspace ws, String id, JsonNode payload) {
        String method = operation == UPDATE_DOC ? "PATCH" : "POST";
        var inner = new McpRequest(this, method, ws.id(), Map.of(), encode(payload), "");
        return (ObjectNode) decode(reads.invoke(operation, inner, id));
    }

    ObjectNode issue(McpWriteBackend.Operation operation, Workspace ws, String id, JsonNode payload, String key) {
        String method = operation == McpWriteBackend.Operation.UPDATE_ISSUE ? "PUT" : "POST";
        var inner = new McpRequest(this, method, ws.id(), Map.of(), encode(payload), key);
        return (ObjectNode) decode(writes.invoke(operation, inner, id));
    }

    private byte[] encode(JsonNode payload) {
        try {
            return json.writeValueAsBytes(payload);
        } catch (JsonProcessingException e) {
            throw new Failure("failed to encode request");
        }
    }

    private JsonNode decode(ResponseEntity<?> response) {
        JsonNode node;
        String raw;
        try {
            if (response.getBody() instanceof byte[] bytes) {
                raw = new String(bytes, StandardCharsets.UTF_8);
            } else if (response.getBody() instanceof String s) {
                raw = s;
            } else {
                raw = json.writeValueAsString(response.getBody());
            }
            try {
                node = json.readTree(raw);
            } catch (IOException e) {
                if (response.getStatusCode().is2xxSuccessful()) throw new Failure("failed to decode API response");
                node = json.nullNode();
            }
        } catch (JsonProcessingException e) {
            throw new Failure("failed to decode API response");
        }
        if (response.getStatusCode().is2xxSuccessful()) return node;
        String message = text(node, "error");
        if (message.isBlank()) message = text(node, "message");
        if (message.isBlank() && raw.strip().getBytes(StandardCharsets.UTF_8).length < 300) message = raw.strip();
        throw new Failure("API error (" + response.getStatusCode().value() + ")"
                + (message.isBlank() ? "" : ": " + message));
    }
}
