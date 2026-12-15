package ai.multica.server.reads;

import static ai.multica.server.reads.IssueListParameters.trim;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.GoJson;
import ai.multica.server.RequestJson;
import ai.multica.server.reads.IssueListParameters.Failure;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.http.ResponseEntity;

final class IssueTableInput {
    static final JsonMapper JSON = JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .serializationInclusion(JsonInclude.Include.NON_NULL).build();
    private static final int SIZE = 1 << 20;
    private static final String INVALID = "invalid issue table query: ";
    private static final String SINGLE = INVALID + "request must contain one JSON object";

    private IssueTableInput() {}

    // Validate each endpoint against its own closed schema before normalizing arrays and defaults.
    private record Actor(String type, String id) {}
    private record Scope(String kind, List<String> assigneeTypes, String projectId, Actor actor, String relation) {}
    private record Date(String field, String start, String end) {}
    private record Node(String match, List<Node> children, String field, boolean negate, List<JsonNode> values) {}
    private record Filters(List<String> statuses, List<String> priorities, List<Actor> assignees, boolean includeNoAssignee,
                           List<Actor> creators, List<String> projectIds, boolean includeNoProject, List<String> projectStatuses,
                           List<String> labelIds, List<String> relations, List<String> dueDates, String today, List<String> negate,
                           Node advanced, Map<String, List<JsonNode>> properties, Date date, boolean workingOnly,
                           boolean idleOnly, List<String> workingIssueIds, List<String> unreadIssueIds, Boolean includeSubIssues) {}
    private record Sort(String field, String direction) {}
    private record Query(Scope scope, Filters filters, String search, Sort sort) {}
    private record Group(String categoryFormat, String kind, String propertyId, boolean includeEmpty,
                         String primary, String secondary, List<String> secondaryValues) {}
    private record Page(long limit, String cursor) {}
    private record Hierarchy(boolean enabled) {}
    private record Facet(String kind, String propertyId) {}
    record Rows(Query query, Group group, String groupKey, Hierarchy hierarchy, String parentId, Page page) {}
    record Groups(Query query, Group group, Page page) {}
    record Facets(Query query, List<Facet> facets, Boolean includeTotal) {}

    static ObjectNode read(HttpServletRequest request, Class<?> schema) {
        try {
            byte[] bytes = request.getInputStream().readNBytes(SIZE + 1);
            if (bytes.length > SIZE) {
                throw new Failure(INVALID + "http: request body too large");
            }
            try (var parser = JSON.createParser(bytes)) {
                if (parser.nextToken() == null) {
                    throw new Failure(INVALID + "EOF");
                }
                Object value = RequestJson.reader(schema).with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        .readValue(parser);
                try {
                    if (parser.nextToken() != null) {
                        throw new Failure(SINGLE);
                    }
                } catch (JsonParseException e) {
                    throw new Failure(SINGLE);
                }
                return value == null ? JSON.createObjectNode() : JSON.valueToTree(value);
            }
        } catch (UnrecognizedPropertyException e) {
            throw new Failure(INVALID + "json: unknown field " + JSON.getNodeFactory().textNode(e.getPropertyName()));
        } catch (MismatchedInputException e) {
            throw new Failure(INVALID + "invalid field type");
        } catch (IOException e) {
            throw new Failure(INVALID + "unexpected EOF");
        }
    }

    static List<String> strings(JsonNode array) {
        var result = new ArrayList<String>();
        for (var item : array) {
            result.add(item.asText(""));
        }
        return result;
    }

    static List<String> unique(JsonNode array) {
        return strings(array).stream().map(IssueListParameters::trim).filter(s -> !s.isEmpty()).distinct().sorted().toList();
    }

    private static void strings(ObjectNode obj, String key, JsonNode source) {
        List<String> values = unique(source.path(key));
        if (!values.isEmpty()) {
            obj.set(key, JSON.valueToTree(values));
        }
    }

    private static ObjectNode actor(JsonNode node) {
        return JSON.createObjectNode().put("type", node.path("type").asText("")).put("id", node.path("id").asText(""));
    }

    private static void actors(ObjectNode target, String key, JsonNode source) {
        var actors = new TreeMap<String, JsonNode>();
        for (var item : source.path(key)) {
            var value = actor(item);
            actors.put(value.path("type").asText() + ":" + value.path("id").asText(), value);
        }
        if (!actors.isEmpty()) {
            target.set(key, JSON.valueToTree(actors.values()));
        }
    }

    private static void text(ObjectNode target, String key, JsonNode source) {
        if (!source.path(key).asText("").isEmpty()) {
            target.put(key, source.path(key).asText());
        }
    }

    private static void flag(ObjectNode target, String key, JsonNode source) {
        if (source.path(key).asBoolean()) {
            target.put(key, true);
        }
    }

    private static ArrayNode raw(JsonNode values) {
        var byJson = new TreeMap<String, JsonNode>();
        for (var value : values) {
            byJson.put(value.toString(), value);
        }
        return JSON.createArrayNode().addAll(byJson.values());
    }

    private static ObjectNode advanced(JsonNode node) {
        var out = JSON.createObjectNode();
        text(out, "match", node);
        var children = JSON.createArrayNode();
        for (var item : node.path("children")) {
            var child = advanced(item);
            if (child.has("children") || child.has("values")) {
                children.add(child);
            }
        }
        if (!children.isEmpty()) {
            out.set("children", children);
        }
        text(out, "field", node);
        flag(out, "negate", node);
        var values = node.path("values");
        if (node.path("field").asText().startsWith("property:")) {
            if (!values.isEmpty()) {
                out.set("values", raw(values));
            }
        } else {
            strings(out, "values", node);
        }
        return out;
    }

    // Go marshals the normalized query struct in field declaration order and map keys in sorted order.
    static String fingerprint(UUID workspace, JsonNode query) {
        var input = JSON.createObjectNode().put("workspace_id", workspace.toString());
        var normalized = input.putObject("query");
        var scope = query.path("scope");
        var s = normalized.putObject("scope").put("kind", scope.path("kind").asText(""));
        strings(s, "assignee_types", scope);
        text(s, "project_id", scope);
        if (scope.hasNonNull("actor")) {
            s.set("actor", actor(scope.path("actor")));
        }
        text(s, "relation", scope);
        var f = query.path("filters");
        var out = normalized.putObject("filters");
        strings(out, "statuses", f);
        strings(out, "priorities", f);
        actors(out, "assignees", f);
        flag(out, "include_no_assignee", f);
        actors(out, "creators", f);
        strings(out, "project_ids", f);
        flag(out, "include_no_project", f);
        for (String name : List.of("project_statuses", "label_ids", "relations", "due_dates")) {
            strings(out, name, f);
        }
        text(out, "today", f);
        strings(out, "negate", f);
        if (f.hasNonNull("advanced")) {
            out.set("advanced", advanced(f.path("advanced")));
        }
        if (!f.path("properties").isEmpty()) {
            var values = new TreeMap<String, JsonNode>();
            f.path("properties").fields().forEachRemaining(entry -> values.put(entry.getKey(),
                    entry.getValue().isEmpty() ? JSON.nullNode() : raw(entry.getValue())));
            out.set("properties", JSON.valueToTree(values));
        }
        if (f.hasNonNull("date")) {
            out.set("date", f.get("date"));
        }
        flag(out, "working_only", f);
        flag(out, "idle_only", f);
        strings(out, "working_issue_ids", f);
        strings(out, "unread_issue_ids", f);
        if (f.hasNonNull("include_sub_issues")) {
            out.set("include_sub_issues", f.get("include_sub_issues"));
        }
        String search = trim(query.path("search").asText(""));
        if (!search.isEmpty()) {
            normalized.put("search", search);
        }
        var sort = query.path("sort");
        normalized.putObject("sort").put("field", sort.path("field").asText("")).put("direction", sort.path("direction").asText(""));
        for (String field : List.of("assignees", "working_issue_ids", "unread_issue_ids")) {
            if (f.hasNonNull(field) && f.get(field).isEmpty()) {
                input.put("explicit_empty_" + field.replace("issue_ids", "issues"), true);
            }
        }
        try {
            return "sha256:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes(input)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] bytes(JsonNode json) {
        return GoJson.htmlSafe(json.toString()).getBytes(UTF_8);
    }

    static String encode(JsonNode json) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes(json));
    }

    static byte[] decode(String encoded, String error) {
        try {
            if (encoded.contains("=")) {
                throw new Failure(error);
            }
            return Base64.getUrlDecoder().decode(encoded.replace("\r", "").replace("\n", ""));
        } catch (IllegalArgumentException e) {
            throw new Failure(error);
        }
    }

    static int limit(JsonNode page) {
        long value = page.path("limit").asLong();
        if (value < 0 || value > 100) {
            throw new Failure("page.limit must be between 1 and 100");
        }
        return value == 0 ? 50 : (int) value;
    }

    static JsonNode cursor(JsonNode page) {
        String encoded = page.path("cursor").asText("");
        if (trim(encoded).isEmpty()) {
            return null;
        }
        try {
            var cursor = JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(decode(encoded, "invalid cursor"));
            if (cursor != null && cursor.path("v").isIntegralNumber() && cursor.path("v").asLong() == 1) {
                for (String field : List.of("query", "group_key", "parent_id", "group_sort_key", "group_cursor_key",
                        "branch_identity", "sort_value", "row_created_at", "row_id")) {
                    if (cursor.hasNonNull(field) && !cursor.get(field).isTextual()) {
                        throw new Failure("invalid cursor");
                    }
                }
                if ((cursor.hasNonNull("group_order") && !cursor.get("group_order").isIntegralNumber())
                        || (cursor.hasNonNull("sort_is_null") && !cursor.get("sort_is_null").isBoolean())) {
                    throw new Failure("invalid cursor");
                }
                return cursor;
            }
        } catch (IOException e) {
            throw new Failure("invalid cursor");
        }
        throw new Failure("invalid cursor");
    }

    static ObjectNode next(String fingerprint, String groupKey, String parent, String branch) {
        var node = JSON.createObjectNode().put("v", 1).put("query", fingerprint);
        if (groupKey != null) {
            node.put("group_key", groupKey);
        }
        if (parent != null) {
            node.put("parent_id", parent);
        }
        return node.put("branch_identity", branch);
    }

    static void check(JsonNode cursor, String fingerprint, String group, String parent, String branch) {
        if (cursor == null) {
            return;
        }
        if (!fingerprint.equals(cursor.path("query").asText()) || !Objects.equals(group, cursor.path("group_key").textValue())
                || !Objects.equals(parent, cursor.path("parent_id").textValue())) {
            throw new Rejected(409, Map.of("error", "cursor_query_mismatch", "message", "cursor does not belong to this table query"));
        }
        if (!branch.equals(cursor.path("branch_identity").asText())) {
            throw new Rejected(409, Map.of("error", "cursor_query_mismatch", "message", "cursor does not belong to this table branch"));
        }
    }

    static final class Rejected extends RuntimeException {
        private final ResponseEntity<?> response;

        Rejected(int status, Map<String, String> payload) {
            response = ResponseEntity.status(status).body(payload);
        }

        ResponseEntity<?> response() {
            return response;
        }
    }
}
