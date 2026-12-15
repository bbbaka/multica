package ai.multica.server.reads;

import static ai.multica.server.reads.DocumentMutationAccess.SQL;
import static ai.multica.server.reads.DocumentMutationContent.MAX_CHARS;
import static ai.multica.server.reads.DocumentMutationContent.size;

import ai.multica.server.collab.CollabFailure;
import ai.multica.server.collab.CollabSnapshot;
import ai.multica.server.collab.CollabStore;
import ai.multica.server.collab.CollabStore.Contributor;
import ai.multica.server.reads.DocumentMutationContent.Snapshot;
import ai.multica.server.reads.DocumentMutationContent.Writer;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CollabDocStore {
    private static final String GET = SQL.statement("GetDocForCollab", "id");
    private static final String LOCK = SQL.statement("GetDocByIDForUpdate", "id");
    private static final String UPSERT = SQL.statement("UpsertDocCollabState");
    private final JdbcClient jdbc;
    private final DocumentMutationContent content;
    private final ObjectMapper json;

    CollabDocStore(JdbcClient jdbc, DocumentMutationContent content, ObjectMapper json) {
        this.jdbc = jdbc;
        this.content = content;
        this.json = json;
    }

    public CollabSnapshot load(UUID id) {
        var doc = jdbc.sql(GET).param("id", id).query((rs, i) -> CollabSnapshot.load(rs, true)).optional()
                .orElseThrow(() -> new CollabFailure(404, "doc not found"));
        int actual = size(doc.content());
        if (actual > MAX_CHARS) throw CollabFailure.tooLong("content", MAX_CHARS, actual);
        return doc;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Map<String, Object> store(UUID id, CollabStore input) {
        var doc = jdbc.sql(LOCK).param("id", id).query((rs, i) -> DocReads.doc(rs, rs.getString("content")))
                .optional().orElseThrow(() -> new CollabFailure(404, "doc not found"));
        if (doc.revision() != input.baseRevision()) throw CollabFailure.conflict(doc.revision(), doc.content());

        String title = Objects.requireNonNullElse(input.title(), doc.title());
        if (!input.stateOnly() && (!input.action().equals("edit") || !input.message().isEmpty()
                || !doc.title().equals(title) || !doc.content().equals(input.content()))) {
            int actual = size(input.content());
            if (actual > MAX_CHARS && actual > size(doc.content())) throw CollabFailure.tooLong("content", MAX_CHARS, actual);
            var contributors = input.eligible(jdbc, doc.workspaceId());
            if (contributors.isEmpty()) contributors = List.of(new Contributor(doc.updatedByType(), doc.updatedById()));
            var first = contributors.getFirst();
            var writer = new Writer(doc.workspaceId(), first.type(), first.id(),
                    "agent".equals(first.type()) ? input.taskId() : null, json.valueToTree(contributors).toString());
            doc = content.persist(writer, doc, new Snapshot(title, input.content(), input.message(),
                    input.action(), input.actionRef()));
        }
        jdbc.sql(UPSERT).param("doc_id", id).param("workspace_id", doc.workspaceId())
                .param("ystate", input.state()).param("revision", doc.revision()).update();
        return Map.of("revision", doc.revision(), "title", doc.title());
    }
}
