package ai.multica.server.mcpgateway;

import static ai.multica.server.mcpgateway.McpJson.*;
import static ai.multica.server.reads.McpReadBackend.Operation.*;

import ai.multica.server.mcpgateway.McpAudit.Metadata;
import ai.multica.server.mcpgateway.McpGatewayController.RpcError;
import ai.multica.server.mcpgateway.McpSession.Workspace;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.springframework.dao.DataAccessException;
import org.springframework.web.util.UriUtils;

record McpResources(McpSession session, McpAudit audit) {
    private static final String MIME = "text/markdown";
    private static final String FORMAT = " (expected multica://w/{slug}/{issues|docs|projects}/{id})";

    record Resource(String slug, String kind, String ref) {}

    static Resource parse(String raw) {
        String value = raw.strip();
        if (!value.startsWith("multica://")) throw new Failure("unsupported resource URI " + quote(raw) + FORMAT);
        URI uri;
        try {
            uri = URI.create(value.replace(" ", "%20"));
        } catch (IllegalArgumentException e) {
            throw new Failure("invalid resource URI " + quote(raw));
        }
        if (!"w".equalsIgnoreCase(uri.getRawAuthority())) {
            throw new Failure("invalid resource URI " + quote(raw) + " (expected multica://w/{slug}/...)");
        }
        var parts = uri.getPath().replaceAll("^/+|/+$", "").split("/", -1);
        if (parts.length != 3 || parts[0].isEmpty() || parts[2].isEmpty()) {
            throw new Failure("invalid resource URI " + quote(raw) + FORMAT);
        }
        String kind = parts[1].toLowerCase(Locale.ROOT);
        if (!Set.of("issues", "docs", "projects").contains(kind)) {
            throw new Failure("unsupported resource kind " + quote(parts[1]) + " (expected issues, docs, or projects)");
        }
        return new Resource(decode(parts[0], "workspace slug", raw), kind, decode(parts[2], "entity identifier", raw));
    }

    private static String decode(String part, String label, String raw) {
        try {
            var decoded = UriUtils.decode(part, StandardCharsets.UTF_8);
            if (!decoded.isBlank()) return decoded;
        } catch (IllegalArgumentException ignored) {
            // Use the same field-specific response for missing and malformed references.
        }
        throw new Failure("invalid " + label + " in resource URI " + quote(raw));
    }

    Object list() {
        long start = System.nanoTime();
        Workspace ws;
        try {
            ws = session.resolve("");
        } catch (Failure | DataAccessException e) {
            return Map.of("resources", List.of());
        }
        var result = new ArrayList<Map<String, String>>();
        var query = new McpQueries(session, ws);
        var issues = query.optional(ISSUES, "", Map.of("limit", "10", "status_categories", "unstarted,started"));
        for (var issue : issues.path("issues")) {
            var ref = text(issue, "identifier");
            if (ref.isEmpty()) ref = text(issue, "id");
            if (ref.isEmpty()) continue;
            String title = text(issue, "title");
            String status = text(issue, "status");
            String label = status.isEmpty() ? "Issue" : "Issue (" + status + ")";
            result.add(item(ws, "issues", ref, title.isEmpty() ? ref : ref + ": " + title, label));
        }
        for (String kind : List.of("docs", "projects")) {
            boolean docs = kind.equals("docs");
            var data = query.optional(docs ? DOCS : PROJECTS, "", docs ? Map.of() : Map.of("limit", "5"));
            int count = 0;
            for (var entity : data.path(kind)) {
                String id = text(entity, "id");
                if (id.isEmpty()) continue;
                String title = text(entity, "title");
                if (title.isEmpty()) title = docs ? "Untitled Doc" : id;
                result.add(item(ws, kind, id, title, docs ? "Document" : "Project"));
                if (++count == 5) break;
            }
        }
        audit.log(session, ReadContext.parseId(ws.id()), "resources/list", "read", "ok", "", start,
                Metadata.resource("", result.size() + " resources"));
        return Map.of("resources", result);
    }

    private static Map<String, String> item(Workspace ws, String kind, String ref, String name, String label) {
        String uri = "multica://w/" + UriUtils.encodePathSegment(ws.slug(), StandardCharsets.UTF_8)
                + "/" + kind + "/" + UriUtils.encodePathSegment(ref, StandardCharsets.UTF_8);
        return Map.of("uri", uri, "mimeType", MIME, "name", name, "description", label + " in " + ws.name());
    }

    Object read(String uri) {
        long start = System.nanoTime();
        var metadata = Metadata.resource(uri, uri);
        Resource resource = null;
        Workspace ws = null;
        try {
            resource = parse(uri);
            ws = session.resolve(resource.slug());
            String markdown = markdown(new McpQueries(session, ws), resource);
            String result = truncate(markdown, 60_000, 59_900, "\n\n... [truncated to fit context budget]");
            audit.log(session, ReadContext.parseId(ws.id()), "resources/read", "read", "ok", "", start, metadata);
            return Map.of("contents", List.of(Map.of("uri", uri, "mimeType", MIME, "text", result)));
        } catch (Failure | DataAccessException e) {
            var id = ws != null ? ReadContext.parseId(ws.id())
                    : audit.deniedWorkspace(session, resource == null ? "" : resource.slug());
            String message = e instanceof Failure ? e.getMessage() : "API error (500): internal server error";
            if (id != null) audit.log(session, id, "resources/read", "read", "error", message, start, metadata);
            throw new RpcError(resource == null ? -32602 : -32002, message);
        }
    }

    private String markdown(McpQueries query, Resource resource) {
        var ws = query.ws();
        var args = session.json().createObjectNode();
        String ref = resource.ref();
        var result = new StringBuilder();
        String workspace = "\n\n- **Workspace**: " + ws.name() + " (`" + ws.slug() + "`)\n";
        switch (resource.kind()) {
            case "issues" -> {
                var response = query.issue(args.put("issue", ref));
                var issue = response.path("issue");
                result.append("# ").append(text(issue, "identifier")).append(": ")
                        .append(text(issue, "title")).append(workspace);
                field(result, "Status", text(issue, "status"));
                field(result, "Priority", text(issue, "priority"));
                field(result, "URL", text(issue, "url"));
                section(result, "## Description", text(issue, "description"));
                comments(result, response.path("pinned_comments"), false);
                comments(result, response.path("comment_threads"), true);
            }
            case "docs" -> {
                var doc = query.doc(args.put("doc_id", ref)).path("doc");
                String title = text(doc, "title");
                result.append("# ").append(title.isEmpty() ? ref : title).append(workspace);
                field(result, "Doc ID", "`" + text(doc, "id") + "`");
                field(result, "Visibility", text(doc, "visibility"));
                field(result, "URL", text(doc, "url"));
                section(result, "---", text(doc, "content"));
            }
            case "projects" -> {
                var response = query.project(args.put("project", ref).put("max_issues", 20));
                var project = response.path("project");
                String title = text(project, "title");
                result.append("# ").append(title.isEmpty() ? ref : title).append(workspace);
                if (!text(project, "id").isEmpty()) field(result, "Project ID", "`" + text(project, "id") + "`");
                field(result, "Status", text(project, "status"));
                field(result, "URL", text(project, "url"));
                section(result, "## Overview", text(project, "description"));
                if (!response.path("issues").isEmpty()) result.append("\n## Active Issues\n\n");
                for (var issue : response.path("issues")) {
                    result.append("- **").append(text(issue, "identifier")).append("** (")
                            .append(text(issue, "status")).append("): ").append(text(issue, "title")).append('\n');
                }
                if (!response.path("linked_docs").isEmpty()) result.append("\n## Linked Docs\n\n");
                for (var doc : response.path("linked_docs")) {
                    result.append("- **").append(text(doc, "title")).append("** (`multica://w/")
                            .append(ws.slug()).append("/docs/").append(text(doc, "id")).append("`)\n");
                }
            }
        }
        return result.toString();
    }

    private static void field(StringBuilder result, String label, String value) {
        if (!value.isEmpty()) result.append("- **").append(label).append("**: ").append(value).append('\n');
    }

    private static void section(StringBuilder result, String title, String content) {
        if (!content.isBlank()) result.append('\n').append(title).append("\n\n").append(content.strip()).append('\n');
    }

    private static void comments(StringBuilder result, JsonNode rows, boolean threads) {
        if (rows.isEmpty()) return;
        result.append(threads ? "\n## Comment Threads\n\n" : "\n## Pinned Comments\n\n");
        for (var item : rows) {
            String content = text(item, "content").strip();
            if (content.isEmpty()) continue;
            result.append("- ");
            if (threads) result.append('[').append(text(item, "id")).append("] ");
            result.append(content).append('\n');
        }
    }
}
