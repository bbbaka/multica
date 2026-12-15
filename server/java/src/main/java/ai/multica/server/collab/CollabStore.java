package ai.multica.server.collab;

import ai.multica.server.RequestJson;
import ai.multica.server.reads.ReadContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;

/** Inputs for a single version-checked snapshot, decoded before taking the row lock. */
public record CollabStore(long baseRevision, String content, byte[] state, List<Contributor> contributors,
                          UUID taskId, boolean stateOnly, String title, String message, String action,
                          Integer actionRef, List<String> seenMentions, boolean live) {
    public record Contributor(String type, UUID id) {}

    private record RawContributor(String type, String id) {}
    private record Doc(long baseRevision, String content, String ystate, List<RawContributor> contributors,
                       String taskId, boolean stateOnly, String title, String message, String action, Integer actionRef) {}
    private record Issue(long baseRevision, String content, String ystate, List<RawContributor> contributors,
                         String taskId, boolean stateOnly, List<String> seenMentions, boolean live) {}

    static CollabStore decode(byte[] bytes, boolean document) throws IOException {
        if (document) {
            Doc doc = RequestJson.reader(Doc.class).readValue(bytes);
            if (doc == null) throw new CollabFailure(400, "ystate must be base64");
            String message = clean(doc.message());
            String title = doc.title() == null ? null : clean(doc.title()).strip();
            if (message.codePointCount(0, message.length()) > 500) {
                throw new CollabFailure(400, "message must be at most 500 characters");
            }
            if (title != null && title.codePointCount(0, title.length()) > 300) {
                throw new CollabFailure(400, "title must be at most 300 characters");
            }
            String action = doc.action() == null || doc.action().isEmpty() ? "edit" : doc.action();
            if (!action.equals("edit") && !(action.equals("restore") && doc.actionRef() != null && doc.actionRef() > 0)) {
                throw new CollabFailure(400, "invalid action");
            }
            return new CollabStore(doc.baseRevision(), clean(doc.content()), decodeState(doc.ystate()),
                    contributors(doc.contributors()), ReadContext.parseId(doc.taskId()), doc.stateOnly(), title,
                    message, action, action.equals("restore") ? doc.actionRef() : null, List.of(), false);
        }
        Issue issue = RequestJson.reader(Issue.class).readValue(bytes);
        if (issue == null) throw new CollabFailure(400, "ystate must be base64");
        var seen = issue.seenMentions() == null ? List.<String>of() : issue.seenMentions().stream()
                .limit(1000).map(item -> Objects.toString(item, "")).toList();
        return new CollabStore(issue.baseRevision(), clean(issue.content()), decodeState(issue.ystate()),
                contributors(issue.contributors()), ReadContext.parseId(issue.taskId()), issue.stateOnly(),
                null, "", "", null, seen, issue.live());
    }

    private static String clean(String value) {
        if (value == null) return "";
        StringBuilder result = new StringBuilder(value.length());
        value.codePoints().filter(c -> c != 0)
                .forEach(c -> result.appendCodePoint(c >= 0xd800 && c <= 0xdfff ? 0xfffd : c));
        return result.toString();
    }

    private static byte[] decodeState(String value) {
        var encoded = Objects.toString(value, "").replace("\n", "").replace("\r", "");
        if (encoded.isEmpty() || encoded.length() % 4 != 0) throw new CollabFailure(400, "ystate must be base64");
        try {
            return Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException e) {
            throw new CollabFailure(400, "ystate must be base64");
        }
    }

    private static List<Contributor> contributors(List<RawContributor> source) {
        if (source == null) return List.of();
        List<Contributor> result = new ArrayList<>(source.size());
        for (var item : source) {
            UUID id = item == null ? null : ReadContext.parseId(item.id());
            if (id == null || !("member".equals(item.type()) || "agent".equals(item.type()))) {
                throw new CollabFailure(400, "invalid contributor");
            }
            result.add(new Contributor(item.type(), id));
        }
        return Collections.unmodifiableList(result);
    }

    /** Preserve editor order while checking both identity type and workspace, in one database round trip. */
    public List<Contributor> eligible(JdbcClient jdbc, UUID workspace) {
        if (contributors.isEmpty()) return List.of();
        var ids = contributors.stream().map(Contributor::id).distinct().toArray();
        var eligible = new HashSet<>(jdbc.sql("""
                SELECT 'member' AS type, user_id AS id FROM member
                WHERE workspace_id = :ws AND user_id = ANY(:members::uuid[])
                  AND role IN ('owner', 'admin', 'member', 'guest')
                UNION ALL
                SELECT 'agent' AS type, id FROM agent WHERE workspace_id = :ws AND id = ANY(:agents::uuid[])
                """).param("ws", workspace).param("members", new SqlArrayValue("uuid", ids))
                .param("agents", new SqlArrayValue("uuid", ids))
                .query((rs, row) -> new Contributor(rs.getString("type"), rs.getObject("id", UUID.class))).list());
        return contributors.stream().filter(eligible::contains).toList();
    }
}
