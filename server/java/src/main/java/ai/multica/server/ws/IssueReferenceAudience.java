package ai.multica.server.ws;

import ai.multica.server.reads.ActivityReferences;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;

/** The source issue's audience does not imply read access to the issues or projects it references. */
final class IssueReferenceAudience {
    private static final String ISSUES = """
            SELECT i.id, i.project_id IS NOT NULL AND (p.id IS NULL OR p.visibility = 'private') AS restricted,
                   pm.user_id
            FROM issue i
            LEFT JOIN project p ON p.workspace_id = i.workspace_id AND p.id = i.project_id
            LEFT JOIN project_member pm ON pm.workspace_id = i.workspace_id AND pm.project_id = p.id
                                       AND p.visibility = 'private'
            WHERE i.workspace_id = ? AND i.id = ANY(?)
            """;
    private static final String PROJECTS = """
            SELECT p.id, p.visibility = 'private' AS restricted, pm.user_id
            FROM project p
            LEFT JOIN project_member pm ON pm.workspace_id = p.workspace_id AND pm.project_id = p.id
                                       AND p.visibility = 'private'
            WHERE p.workspace_id = ? AND p.id = ANY(?)
            """;

    private final JsonNode payload;
    private final Map<UUID, Set<UUID>> restricted = new HashMap<>();
    private final boolean activity;
    private final boolean moved;

    IssueReferenceAudience(JdbcClient jdbc, UUID workspaceId, String type, JsonNode payload) {
        this.payload = payload;
        activity = "activity:created".equals(type);
        moved = activity || !Objects.equals(payload.path("duplicate_of_issue_id").textValue(),
                payload.path("prev_duplicate_of_issue_id").textValue());
        if (!(payload instanceof ObjectNode top)
                || !(activity || "issue:created".equals(type) || "issue:updated".equals(type))) return;

        // A missing or malformed reference stays restricted to nobody.
        visit(top, id -> {
            restricted.computeIfAbsent(id, ignored -> new HashSet<>());
            return false;
        });
        if (restricted.isEmpty()) return;
        Object[] ids = restricted.keySet().stream().filter(Objects::nonNull).toArray();
        if (ids.length == 0) return;
        boolean projects = activity && "project_changed".equals(top.path("entry").path("action").textValue());
        jdbc.sql(projects ? PROJECTS : ISSUES).params(workspaceId, new SqlArrayValue("uuid", ids)).query(rs -> {
            while (rs.next()) {
                UUID id = rs.getObject("id", UUID.class);
                UUID reader = rs.getObject("user_id", UUID.class);
                if (!rs.getBoolean("restricted")) restricted.remove(id);
                else if (reader != null) restricted.get(id).add(reader);
            }
            return true;
        });
    }

    boolean needsPerReader() {
        return moved && restricted.values().stream().anyMatch(readers -> !readers.isEmpty());
    }

    JsonNode forReader(UUID userId) {
        if (restricted.isEmpty()) return payload;
        ObjectNode copy = payload.deepCopy();
        visit(copy, id -> restricted.containsKey(id)
                && (!moved || userId == null || !restricted.get(id).contains(userId)));
        return copy;
    }

    private void visit(ObjectNode top, Predicate<UUID> strip) {
        if (activity) {
            if (!(top.get("entry") instanceof ObjectNode entry)) return;
            String action = entry.path("action").asText("");
            List<String> keys = ActivityReferences.prefixes(action);
            if (keys.isEmpty() || !entry.has("details")) return;
            if (!(entry.get("details") instanceof ObjectNode details)) {
                if (strip.test(null)) entry.putObject("details");
                return;
            }
            for (String prefix : keys) {
                String key = prefix + "_id";
                String label = prefix + ("project_changed".equals(action) ? "_name" : "_identifier");
                if ((details.has(key) || details.has(label)) && strip.test(ReadContext.parseId(details.path(key).textValue()))) {
                    details.remove(List.of(key, label));
                }
            }
            return;
        }
        redactId(top, "duplicate_of_issue_id", strip);
        redactId(top, "prev_duplicate_of_issue_id", strip);
        if (!(top.get("issue") instanceof ObjectNode issue)) return;
        redactId(issue, "duplicate_of_issue_id", strip);
        if (issue.hasNonNull("duplicate_of")
                && strip.test(ReadContext.parseId(issue.path("duplicate_of").path("id").textValue()))) {
            // Omission preserves a client's cached original on an unrelated issue update.
            if (moved) issue.putNull("duplicate_of");
            else issue.remove("duplicate_of");
        }
    }

    private static void redactId(ObjectNode node, String key, Predicate<UUID> strip) {
        if (node.hasNonNull(key) && strip.test(ReadContext.parseId(node.path(key).textValue()))) node.putNull(key);
    }
}
