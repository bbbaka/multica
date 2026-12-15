package ai.multica.server.reads;

import static ai.multica.server.reads.DocumentMutationAccess.SQL;
import static ai.multica.server.reads.DocumentMutationAccess.read;
import static ai.multica.server.reads.DocumentMutationAccess.text;

import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.DocReads.Doc;
import ai.multica.server.reads.DocumentMutationAccess.Author;
import ai.multica.server.reads.DocumentMutationAccess.Failure;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class DocumentMutationContent {
    static final int BODY_LIMIT = 6 << 20;
    static final int MAX_CHARS = 65536;
    private static final String CREATE = SQL.statement("CreateDoc");
    private static final String UPDATE = SQL.statement("UpdateDocContent");
    private static final String INSERT_VERSION = SQL.statement("InsertDocVersion");
    private static final String MERGE_MEMBER = SQL.statement("MergeCollabEditIntoVersion");
    private static final String MERGE_AGENT = SQL.statement("MergeDocEditIntoVersion");
    private static final String INSERT_REVISION = SQL.statement("InsertDocRevision");
    private static final String PRUNE = SQL.statement("PruneDocRevisions");
    private final DocumentMutationAccess access;
    private final DocumentMutationTree tree;
    private final JdbcClient jdbc;
    private final ObjectMapper json;

    DocumentMutationContent(DocumentMutationAccess access, DocumentMutationTree tree, JdbcClient jdbc, ObjectMapper json) {
        this.access = access;
        this.tree = tree;
        this.jdbc = jdbc;
        this.json = json;
    }

    private record Create(String title, String content, String folderId, String visibility, String message) {}
    record Snapshot(String title, String content, String message, String action, Integer actionRef) {}
    record Writer(UUID workspace, String type, UUID id, UUID taskId, String contributors) {}

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping({"/api/docs", "/api/docs/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        return access.write(request, "", "failed to create doc", author -> {
            var body = read(request, BODY_LIMIT, Create.class);
            String title = title(body.title());
            String content = text(body.content());
            String message = message(body.message());
            DocumentMutationTree.validateVisibility(body.visibility());
            checkLength(content, "");
            access.lockTree(author);
            var destination = tree.destination(author, body.folderId(), body.visibility(), false, false);
            var doc = access.scoped(CREATE, author).param("title", title).param("content", content)
                    .param("folder_id", destination.parent()).param("visibility", destination.visibility())
                    .param("owner_id", destination.owner()).param("author_type", author.type()).param("author_id", author.id())
                    .query((rs, i) -> DocReads.doc(rs, rs.getString("content"))).single();
            insert(writer(author), doc.id(), 1, new Snapshot(title, content, message, "create", null));
            recordRevision(doc);
            access.publish(author, "doc:created", doc.visibility(), doc.ownerId(), Map.of("doc", summary(doc)));
            return ResponseEntity.status(201).body(doc);
        });
    }

    // Caller holds GetDocForUpdate. An autosave may fold into the same version,
    // but every content change gets its own revision for future merge bases.
    Doc save(Author author, Doc current, Snapshot snapshot) {
        checkLength(snapshot.content(), current.content());
        if ("edit".equals(snapshot.action()) && current.title().equals(snapshot.title())
                && current.content().equals(snapshot.content())) {
            return current;
        }
        return persist(writer(author), current, snapshot);
    }

    Doc persist(Writer author, Doc current, Snapshot snapshot) {
        int number = current.versionCount();
        if (!merge(author, current, snapshot)) {
            insert(author, current.id(), ++number, snapshot);
        }
        Doc doc = jdbc.sql(UPDATE).param("workspace_id", author.workspace()).param("id", current.id()).param("title", snapshot.title())
                .param("content", snapshot.content()).param("version_count", number)
                .param("updated_by_type", author.type()).param("updated_by_id", author.id())
                .query((rs, i) -> DocReads.doc(rs, rs.getString("content"))).single();
        recordRevision(doc);
        access.publish(author.workspace(), author.type(), author.id(), "doc:updated", doc.visibility(), doc.ownerId(),
                Map.of("doc", summary(doc), "version", number));
        return doc;
    }

    private boolean merge(Writer author, Doc current, Snapshot snapshot) {
        if (!"edit".equals(snapshot.action()) || !snapshot.message().isEmpty()) {
            return false;
        }
        boolean member = "member".equals(author.type()) && author.taskId() == null;
        var merge = jdbc.sql(member ? MERGE_MEMBER : MERGE_AGENT)
                .param("doc_id", current.id()).param("number", current.versionCount())
                .param("title", snapshot.title()).param("content", snapshot.content());
        if (member) {
            merge.param("contributors", author.contributors());
        } else {
            merge.param("author_type", author.type()).param("author_id", author.id()).param("task_id", author.taskId());
        }
        return merge.update() == 1;
    }

    private void insert(Writer author, UUID id, int number, Snapshot snapshot) {
        UUID issue = null;
        if (author.taskId() != null) {
            issue = jdbc.sql("""
                    SELECT q.issue_id FROM agent_task_queue q JOIN agent a ON a.id = q.agent_id
                    WHERE q.id = ? AND q.agent_id = ? AND a.workspace_id = ?
                    """).param(author.taskId()).param(author.id()).param(author.workspace())
                    .query(UUID.class).optional().orElse(null);
        }
        jdbc.sql(INSERT_VERSION).param("workspace_id", author.workspace()).param("doc_id", id).param("number", number)
                .param("title", snapshot.title()).param("content", snapshot.content()).param("message", snapshot.message())
                .param("action", snapshot.action()).param("action_ref", snapshot.actionRef())
                .param("author_type", author.type()).param("author_id", author.id())
                .param("task_id", author.taskId()).param("issue_id", issue).param("contributors", author.contributors())
                .query((rs, i) -> rs.getInt("number")).single();
    }

    private Writer writer(Author author) {
        String contributors = json.valueToTree(List.of(new DocumentHistory.Contributor(author.type(), author.id().toString()))).toString();
        return new Writer(author.workspace(), author.type(), author.id(), author.taskId(), contributors);
    }

    private void recordRevision(Doc doc) {
        jdbc.sql(INSERT_REVISION).param("doc_id", doc.id()).param("revision", doc.revision())
                .param("content", doc.content()).update();
        jdbc.sql(PRUNE).param("doc_id", doc.id()).param("keep_from", doc.revision() - 50).update();
    }

    static Doc summary(Doc doc) {
        return new Doc(doc.id(), doc.workspaceId(), doc.folderId(), doc.title(), doc.position(), doc.revision(),
                doc.versionCount(), doc.visibility(), doc.ownerId(), doc.createdByType(), doc.createdById(),
                doc.updatedByType(), doc.updatedById(), doc.createdAt(), doc.updatedAt(), null);
    }

    static String title(String raw) {
        String name = IssueListParameters.trim(text(raw));
        if (size(name) > 300) {
            throw new Failure("title must be at most 300 characters");
        }
        return name;
    }

    static String message(String raw) {
        String value = text(raw);
        if (size(value) > 500) {
            throw new Failure("message must be at most 500 characters");
        }
        return value;
    }

    static int size(String value) {
        return value.codePointCount(0, value.length());
    }

    static void checkLength(String value, String previous) {
        int actual = size(value);
        if (actual > MAX_CHARS && actual > size(previous)) {
            throw tooLong(actual);
        }
    }

    static Failure tooLong(int actual) {
        String error = "content must be at most " + MAX_CHARS + " characters"
                + (actual > 0 ? " (got " + actual + ")" : "") + "; put long content in an attachment";
        return new Failure(413, actual == 0
                ? Map.of("error", error, "code", "field_too_long", "field", "content", "max_chars", MAX_CHARS)
                : Map.of("error", error, "code", "field_too_long", "field", "content", "max_chars", MAX_CHARS,
                        "actual_chars", actual));
    }
}
