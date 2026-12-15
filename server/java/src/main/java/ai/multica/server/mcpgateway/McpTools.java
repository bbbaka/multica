package ai.multica.server.mcpgateway;

import static ai.multica.server.issues.McpWriteBackend.Operation.*;
import static ai.multica.server.mcpgateway.McpJson.*;
import static ai.multica.server.reads.McpReadBackend.Operation.*;

import ai.multica.server.mcpgateway.McpAudit.Metadata;
import ai.multica.server.mcpgateway.McpSession.Workspace;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;

record McpTools(McpSession session, McpAudit audit) {
    private static final Logger LOG = LoggerFactory.getLogger(McpTools.class);
    private static final Set<String> READS = Set.of("list_workspaces", "search", "get_project_context",
            "list_issues", "get_issue", "list_docs", "get_doc", "list_agents_and_squads");
    private static final Set<String> WRITES = Set.of("create_issue", "update_issue", "add_comment", "create_doc", "edit_doc");
    private static final Set<String> NULLABLE = Set.of("project_id", "parent_issue_id", "assignee_type", "assignee_id");

    static boolean isWrite(String name) { return WRITES.contains(name); }

    Object execute(String name, JsonNode args) {
        long start = System.nanoTime();
        boolean write = isWrite(name);
        String action = write ? "write" : "read";
        String selector = text(args, "workspace");
        if (!write && !READS.contains(name)) {
            String message = "unknown tool: " + name;
            audit.log(session, audit.deniedWorkspace(session, selector), name, action, "error", message, start,
                    new Metadata("", "", null, "", "", ""));
            return failure(message);
        }
        if (write && !session.writable()) {
            String message = "tool " + quote(name) + " requires mcp:write scope; this token is read-only";
            audit.log(session, audit.deniedWorkspace(session, selector), name, action, "denied", message, start,
                    Metadata.tool(name, args, null));
            return failure(message);
        }
        UUID workspace = null;
        try {
            ObjectNode result;
            if (name.equals("list_workspaces")) {
                List<Workspace> list = session.workspaces();
                if (list.size() == 1) workspace = ReadContext.parseId(list.getFirst().id());
                result = session.json().createObjectNode().put("locked_workspace", session.locked());
                ArrayNode items = result.putArray("workspaces");
                list.forEach(ws -> items.add(ws.fields()));
            } else {
                Workspace ws = session.resolve(selector);
                workspace = ReadContext.parseId(ws.id());
                result = switch (name) {
                    case "create_issue" -> createIssue(ws, args);
                    case "update_issue" -> updateIssue(ws, args);
                    case "add_comment" -> comment(ws, args);
                    case "create_doc" -> createDoc(ws, args);
                    case "edit_doc" -> editDoc(ws, args);
                    default -> new McpQueries(session, ws).invoke(name, args);
                };
            }
            audit.log(session, workspace, name, action, "ok", "", start, Metadata.tool(name, args, result));
            String encoded = name.equals("list_workspaces") ? session.json().writeValueAsString(result)
                    : session.json().writer(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                            .writeValueAsString(session.json().convertValue(result, Object.class));
            String value = truncate(encoded, 60_000, 59_880,
                    "\n... [truncated to fit context budget; use narrower filters or pagination]");
            return Map.of("content", List.of(Map.of("type", "text", "text", value)));
        } catch (Failure | DataAccessException e) {
            String message = e instanceof Failure ? e.getMessage() : "API error (500): internal server error";
            audit.log(session, workspace, name, action, "error", message, start, Metadata.tool(name, args, null));
            return failure(message);
        } catch (JsonProcessingException e) {
            LOG.warn("Unable to encode MCP tool response ({})", e.getClass().getSimpleName());
            return failure("failed to encode tool result");
        }
    }

    private static Object failure(String message) {
        return Map.of("isError", true, "content", List.of(Map.of("type", "text", "text", message)));
    }

    private ObjectNode entity(Workspace ws, String field, ObjectNode entity) {
        switch (field) {
            case "doc" -> session.link(entity, ws, "docs", text(entity, "id"));
            case "issue" -> session.link(entity, ws, "issues", text(entity, "identifier"));
        }
        return session.json().createObjectNode().put("workspace", ws.slug()).set(field, entity);
    }

    private static void copyStrings(JsonNode args, ObjectNode body, String... names) {
        for (String name : names) {
            if (!text(args, name).isEmpty()) body.put(name, text(args, name));
        }
    }

    private ObjectNode createIssue(Workspace ws, JsonNode args) {
        var body = session.json().createObjectNode().put("title", required(args, "title"));
        copyStrings(args, body, "description", "status", "priority", "project_id", "parent_issue_id",
                "assignee_type", "assignee_id", "due_date");
        return entity(ws, "issue", session.issue(CREATE_ISSUE, ws, "", body, ""));
    }

    private ObjectNode updateIssue(Workspace ws, JsonNode args) {
        String ref = required(args, "issue");
        ObjectNode updated = null;
        if (args.hasNonNull("description_edits")) {
            var edits = parseEdits(args, "description_edits");
            if (!edits.isEmpty()) {
                updated = session.issue(EDIT_DESCRIPTION, ws, ref,
                        session.json().createObjectNode().set("edits", edits), "");
            }
        }
        var body = session.json().createObjectNode();
        for (String field : List.of("title", "status", "priority", "project_id", "parent_issue_id",
                "assignee_type", "assignee_id", "description")) {
            if (!args.has(field)) continue;
            var node = args.get(field);
            if (NULLABLE.contains(field) && node.isTextual() && node.textValue().isBlank()) body.putNull(field);
            else body.set(field, node);
        }
        if (args.has("description_base_revision")) {
            body.put("description_base_revision", number(args, "description_base_revision", 0));
        }
        if (args.has("expected_revision")) {
            int revision = updated == null ? 0 : number(updated, "revision", 0);
            body.put("expected_revision", revision > 0 ? revision : number(args, "expected_revision", 0));
        }
        if (!body.isEmpty()) updated = session.issue(UPDATE_ISSUE, ws, ref, body, "");
        if (updated == null) throw new Failure("at least one field or description_edits must be provided");
        return entity(ws, "issue", updated);
    }

    private ObjectNode comment(Workspace ws, JsonNode args) {
        String ref = required(args, "issue");
        required(args, "content");
        var body = session.json().createObjectNode().put("content", text(args, "content"));
        String parent = text(args, "parent_comment_id").strip();
        if (!parent.isEmpty()) body.put("parent_id", parent);
        return entity(ws, "comment", session.issue(ADD_COMMENT, ws, ref, body, text(args, "idempotency_key").strip()));
    }

    private ObjectNode createDoc(Workspace ws, JsonNode args) {
        var body = session.json().createObjectNode().put("title", required(args, "title")).put("content", text(args, "content"));
        copyStrings(args, body, "folder_id", "visibility", "message");
        return entity(ws, "doc", session.document(CREATE_DOC, ws, "", body));
    }

    private ObjectNode editDoc(Workspace ws, JsonNode args) {
        String id = required(args, "doc_id");
        var body = session.json().createObjectNode();
        copyStrings(args, body, "message");
        if (args.hasNonNull("edits")) {
            var edits = parseEdits(args, "edits");
            if (edits.isEmpty()) throw new Failure("edits must not be empty");
            body.set("edits", edits);
            return entity(ws, "doc", session.document(EDIT_DOC, ws, id, body));
        }
        if (!args.has("title") && !args.has("content")) {
            throw new Failure("provide either edits or title/content with base_revision");
        }
        if (!args.has("base_revision")) {
            throw new Failure("base_revision (from get_doc) is required when updating title or content without edits");
        }
        body.put("base_revision", number(args, "base_revision", 0));
        for (String field : List.of("title", "content")) {
            if (args.has(field)) body.put(field, text(args, field));
        }
        return entity(ws, "doc", session.document(UPDATE_DOC, ws, id, body));
    }

    private ArrayNode parseEdits(JsonNode args, String field) {
        var source = args.get(field);
        var result = session.json().createArrayNode();
        String prefix = "invalid " + field + ": json: cannot unmarshal ";
        if (!source.isArray()) throw new Failure(prefix + type(source) + " into Go value of type []publicmcp.textEdit");
        for (var item : source) {
            if (!item.isObject() && !item.isNull()) {
                throw new Failure(prefix + type(item) + " into Go value of type publicmcp.textEdit");
            }
            var target = result.addObject();
            for (String key : List.of("old_text", "new_text")) {
                if (item.hasNonNull(key) && !item.get(key).isTextual()) {
                    throw new Failure(prefix + type(item.get(key)) + " into Go struct field textEdit."
                            + key + " of type string");
                }
                target.put(key, text(item, key));
            }
        }
        return result;
    }

    private static String type(JsonNode node) {
        return node.isBoolean() ? "bool" : node.getNodeType().name().toLowerCase(java.util.Locale.ROOT);
    }
}
