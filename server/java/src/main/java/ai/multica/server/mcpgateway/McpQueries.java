package ai.multica.server.mcpgateway;

import static ai.multica.server.mcpgateway.McpJson.*;
import static ai.multica.server.reads.McpReadBackend.Operation.*;

import ai.multica.server.mcpgateway.McpSession.Workspace;
import ai.multica.server.reads.McpReadBackend.Operation;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.springframework.dao.DataAccessException;

record McpQueries(McpSession session, Workspace ws) {
    private static final Pattern MENTION = Pattern.compile("mention://doc/([0-9a-fA-F-]{36})");
    private static final String OPEN = "unstarted,started";

    ObjectNode invoke(String name, JsonNode args) {
        return switch (name) {
            case "search" -> search(args);
            case "get_project_context" -> project(args);
            case "list_issues" -> issues(args);
            case "get_issue" -> issue(args);
            case "list_docs" -> docs(args);
            case "get_doc" -> doc(args);
            case "list_agents_and_squads" -> agents();
            default -> throw new Failure("unknown tool: " + name);
        };
    }

    private ObjectNode output() {
        return session.json().createObjectNode().put("workspace", ws.slug());
    }

    private JsonNode get(Operation op, String id, Map<String, String> query) {
        return session.get(op, ws, id, query);
    }

    // The Go gateway tolerates unavailable pins, linked docs and project resources.
    JsonNode optional(Operation op, String id, Map<String, String> query) {
        try {
            return get(op, id, query);
        } catch (Failure | DataAccessException ignored) {
            return session.json().getNodeFactory().missingNode();
        }
    }

    private ArrayNode compact(JsonNode issues) {
        var result = session.json().createArrayNode();
        for (JsonNode item : issues) {
            var row = pick(item, "id", "identifier", "title", "status", "status_category", "priority",
                    "assignee_type", "assignee_id", "project_id", "parent_issue_id", "updated_at");
            session.link(row, ws, "issues", text(item, "identifier"));
            result.add(row);
        }
        return result;
    }

    private ObjectNode search(JsonNode args) {
        String query = required(args, "query");
        String limit = Integer.toString(Math.clamp(number(args, "limit", 10), 1, 25));
        Set<String> types = new LinkedHashSet<>();
        if (args.path("types").isArray()) {
            for (JsonNode item : args.path("types")) {
                if (!item.isTextual() || item.textValue().isEmpty()) continue;
                types.add(switch (item.textValue().strip().toLowerCase(Locale.ROOT)) {
                    case "issue", "issues" -> "issues";
                    case "doc", "docs" -> "docs";
                    case "project", "projects" -> "projects";
                    default -> throw new Failure("unsupported search type " + quote(item.textValue())
                            + " (expected issues, docs, or projects)");
                });
            }
        }
        if (types.isEmpty()) types.addAll(List.of("issues", "docs", "projects"));
        var result = output().put("query", query);
        var params = Map.of("q", query, "limit", limit);
        if (types.contains("issues")) {
            var issueParams = new HashMap<>(params);
            if (flag(args, "include_closed", false)) issueParams.put("include_closed", "true");
            result.set("issues", compact(get(ISSUE_SEARCH, "", issueParams).path("issues")));
        }
        if (types.contains("docs")) {
            var docs = result.putArray("docs");
            for (var item : get(DOC_SEARCH, "", params).path("docs")) {
                var row = pick(item, "id", "title", "visibility", "folder_id", "revision", "updated_at",
                        "match_source", "matched_snippet");
                session.link(row, ws, "docs", text(item, "id"));
                docs.add(row);
            }
        }
        if (types.contains("projects")) {
            var projects = result.putArray("projects");
            for (var item : get(PROJECT_SEARCH, "", params).path("projects")) {
                var row = pick(item, "id", "title", "status", "priority", "visibility", "issue_count",
                        "done_count", "updated_at");
                session.link(row, ws, "projects", text(item, "id"));
                projects.add(row);
            }
        }
        return result;
    }

    private ObjectNode issues(JsonNode args) {
        var query = new HashMap<String, String>();
        for (String key : List.of("project_id", "status", "priority", "assignee_id")) {
            String value = text(args, key);
            if (!value.isEmpty()) {
                query.put(switch (key) {
                    case "status" -> "statuses";
                    case "priority" -> "priorities";
                    default -> key;
                }, value);
            }
        }
        if (flag(args, "open_only", false)) query.put("status_categories", OPEN);
        int limit = Math.clamp(number(args, "limit", 25), 1, 50);
        int offset = Math.clamp(number(args, "offset", 0), 0, 10_000);
        query.put("limit", Integer.toString(limit));
        query.put("offset", Integer.toString(offset));
        var data = get(ISSUES, "", query);
        return output().put("total", number(data, "total", 0)).put("limit", limit).put("offset", offset)
                .set("issues", compact(data.path("issues")));
    }

    ObjectNode issue(JsonNode args) {
        String ref = required(args, "issue");
        var issue = (ObjectNode) get(ISSUE, ref, Map.of());
        session.link(issue, ws, "issues", text(issue, "identifier"));
        var result = output();
        result.set("issue", issue);
        if (!flag(args, "include_comments", true)) return result;
        String id = text(issue, "id").isEmpty() ? ref : text(issue, "id");
        var pinned = optional(PINNED, id, Map.of());
        result.set("pinned_comments", pinned.isArray() ? pinned : session.json().createArrayNode());
        String thread = text(args, "thread_id").strip();
        int tail = Math.clamp(number(args, "comment_limit", 20), 1, 50);
        var params = thread.isEmpty() ? Map.of("compact", "true", "roots_only", "true", "summary", "true")
                : Map.of("compact", "true", "thread", thread, "tail", Integer.toString(tail));
        var comments = get(COMMENTS, id, params);
        if (!thread.isEmpty()) result.put("thread_id", thread);
        result.set(thread.isEmpty() ? "comment_threads" : "comments",
                comments.isArray() ? comments : session.json().createArrayNode());
        return result;
    }

    private ObjectNode docs(JsonNode args) {
        String scope = text(args, "scope").strip();
        var result = (ObjectNode) get(DOCS, "", scope.isEmpty() ? Map.of() : Map.of("scope", scope));
        for (var doc : result.path("docs")) {
            if (doc instanceof ObjectNode node) session.link(node, ws, "docs", text(doc, "id"));
        }
        return result.put("workspace", ws.slug());
    }

    ObjectNode doc(JsonNode args) {
        var node = (ObjectNode) get(DOC, required(args, "doc_id"), Map.of());
        session.link(node, ws, "docs", text(node, "id"));
        return output().set("doc", node);
    }

    private ObjectNode agents() {
        var result = output();
        var agents = result.putArray("agents");
        for (var row : get(AGENTS, "", Map.of())) {
            agents.add(pick(row, "id", "name", "description", "status", "runtime_mode", "permission_mode"));
        }
        var squads = result.putArray("squads");
        for (var row : get(SQUADS, "", Map.of())) {
            squads.add(pick(row, "id", "name", "description", "leader_id", "member_count"));
        }
        return result;
    }

    ObjectNode project(JsonNode args) {
        String id = required(args, "project");
        ObjectNode project;
        try {
            project = (ObjectNode) get(PROJECT, id, Map.of());
        } catch (Failure first) {
            var list = optional(PROJECTS, "", Map.of("limit", "200"));
            if (list.isMissingNode()) throw first;
            id = matchProject(list.path("projects"), id);
            project = (ObjectNode) get(PROJECT, id, Map.of());
        }
        session.link(project, ws, "projects", id);
        var result = output();
        result.set("project", project);
        var resources = optional(RESOURCES, id, Map.of()).path("resources");
        result.set("resources", resources.isArray() ? resources : session.json().createArrayNode());
        var query = new HashMap<String, String>();
        query.put("project_id", id);
        query.put("limit", Integer.toString(Math.clamp(number(args, "max_issues", 25), 1, 50)));
        if (!flag(args, "include_closed_issues", false)) query.put("status_categories", OPEN);
        result.set("issues", compact(get(ISSUES, "", query).path("issues")));
        var docs = result.putArray("linked_docs");
        var ids = MENTION.matcher(text(project, "description")).results().map(m -> m.group(1)).distinct().limit(5);
        ids.forEach(docId -> {
            JsonNode doc = optional(DOC, docId, Map.of());
            if (!doc.isObject()) return;
            var row = pick(doc, "id", "title", "visibility", "revision", "updated_at");
            row.put("excerpt", truncate(text(doc, "content"), 2500, 2500, "\n... [use get_doc for full content]"));
            session.link(row, ws, "docs", docId);
            docs.add(row);
        });
        return result;
    }

    private String matchProject(JsonNode list, String selector) {
        var matches = new ArrayList<JsonNode>();
        for (var item : list) {
            String title = text(item, "title");
            if (title.equalsIgnoreCase(selector)) return text(item, "id");
            if (title.toLowerCase(Locale.ROOT).contains(selector.toLowerCase(Locale.ROOT))) matches.add(item);
        }
        if (matches.isEmpty()) throw new Failure("project " + quote(selector) + " not found in workspace " + ws.slug());
        if (matches.size() > 1) {
            String names = matches.stream().map(p -> text(p, "title") + " (" + text(p, "id") + ")")
                    .collect(Collectors.joining(", "));
            throw new Failure("multiple projects match " + quote(selector) + ": " + names);
        }
        return text(matches.getFirst(), "id");
    }
}
