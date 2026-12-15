package ai.multica.server.reads;

import static ai.multica.server.reads.DocumentMutationAccess.SQL;
import static ai.multica.server.reads.DocumentMutationAccess.parse;
import static ai.multica.server.reads.DocumentMutationAccess.read;
import static ai.multica.server.reads.DocumentMutationAccess.text;
import static ai.multica.server.reads.DocumentMutationContent.BODY_LIMIT;
import static ai.multica.server.reads.DocumentMutationContent.MAX_CHARS;
import static ai.multica.server.reads.DocumentMutationContent.message;
import static ai.multica.server.reads.DocumentMutationContent.size;
import static ai.multica.server.reads.DocumentMutationContent.title;
import static ai.multica.server.reads.DocumentMutationContent.tooLong;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.DocReads.Doc;
import ai.multica.server.reads.DocumentMutationAccess.Failure;
import ai.multica.server.reads.DocumentMutationContent.Snapshot;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/** Live documents must be merged by the collaboration service before a write reaches storage. */
@RestController
class DocumentMutationLocal {
    private static final String VERSION = SQL.statement("GetDocVersion", "doc_id", "number");
    private final DocumentMutationAccess access;
    private final DocumentMutationContent content;
    private final DocumentMutationCollaboration collaboration;
    private final JdbcClient jdbc;

    DocumentMutationLocal(DocumentMutationAccess access, DocumentMutationContent content,
                          DocumentMutationCollaboration collaboration, JdbcClient jdbc) {
        this.access = access;
        this.content = content;
        this.collaboration = collaboration;
        this.jdbc = jdbc;
    }

    private record Patch(String title, String content, long baseRevision, String message, String action, Integer actionRef) {}
    record Edit(String oldText, String newText, boolean replaceAll) {}
    private record Edits(List<Edit> edits, String message) {}
    record Written(@JsonUnwrapped Doc doc, boolean merged) {}

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PatchMapping({"/api/docs/{id}", "/api/docs/{id}/"})
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, "failed to update doc", author -> {
            UUID key = parse(id, "doc id");
            Patch patch = read(request, BODY_LIMIT, Patch.class);
            if (patch.baseRevision() <= 0) {
                throw new Failure("base_revision is required");
            }
            String action = patch.action() == null || patch.action().isEmpty() ? "edit" : patch.action();
            if (!Set.of("edit", "restore").contains(action)) {
                throw new Failure("action must be edit or restore");
            }
            boolean restore = "restore".equals(action);
            if (restore && (patch.actionRef() == null || patch.actionRef() <= 0)) {
                throw new Failure("action_ref is required for restore");
            }
            String title = patch.title() == null ? null : title(patch.title());
            String incoming = patch.content() == null ? null : text(patch.content());
            String message = message(patch.message());
            // The service stores through its callback. Never hold a doc row lock across that request.
            Doc live = collaboration.live(author);
            if (live != null) {
                Snapshot write = restore ? version(key, patch.actionRef(), message)
                        : new Snapshot(title, incoming, message, action, patch.actionRef());
                Written saved = collaboration.write(author, live, write, patch.baseRevision());
                if (saved != null) {
                    return ResponseEntity.ok(saved);
                }
            }
            return access.atomic(() -> {
                Doc doc = access.lockDoc(author, key);
                if (doc.revision() != patch.baseRevision()) {
                    throw conflict(key, patch.baseRevision(), doc.revision());
                }
                Snapshot write = restore ? version(key, patch.actionRef(), message)
                        : new Snapshot(title == null ? doc.title() : title,
                                incoming == null ? doc.content() : incoming, message, action, null);
                return ResponseEntity.ok(content.save(author, doc, write));
            });
        });
    }

    private Snapshot version(UUID id, int number, String message) {
        return jdbc.sql(VERSION).param("doc_id", id).param("number", number)
                .query((rs, n) -> new Snapshot(rs.getString("title"), rs.getString("content"),
                        message, "restore", number)).optional().orElseThrow(() -> new Failure("version not found"));
    }

    static Failure conflict(UUID id, long base, long current) {
        return new Failure(409, Map.of("error", "resource changed since it was loaded", "code", "revision_conflict",
                "resource_type", "doc", "resource_id", id, "expected_revision", base, "actual_revision", current));
    }

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping("/api/docs/{id}/edits")
    ResponseEntity<?> edit(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, "failed to edit doc", author -> {
            UUID key = parse(id, "doc id");
            Edits body = read(request, BODY_LIMIT, Edits.class);
            if (body.edits() == null || body.edits().isEmpty() || body.edits().size() > 100) {
                throw new Failure("edits must contain between 1 and 100 edits");
            }
            String message = message(body.message());
            var edits = body.edits().stream().map(e -> e == null ? new Edit("", "", false)
                    : new Edit(text(e.oldText()), text(e.newText()), e.replaceAll())).toList();
            Doc live = collaboration.live(author);
            if (live != null) {
                Written saved = collaboration.edit(author, live, edits, message);
                if (saved != null) {
                    return ResponseEntity.ok(saved);
                }
            }
            return access.atomic(() -> {
                Doc doc = access.lockDoc(author, key);
                var write = new Snapshot(doc.title(), apply(doc, edits), message, "edit", null);
                return ResponseEntity.ok(new Written(content.save(author, doc, write), false));
            });
        });
    }

    private static String apply(Doc doc, List<Edit> edits) {
        String value = doc.content();
        int limit = 4 * Math.max(MAX_CHARS, size(value));
        for (int i = 0; i < edits.size(); i++) {
            Edit edit = edits.get(i);
            String oldText = edit.oldText();
            if (oldText.isEmpty()) {
                throw editFailed(doc.revision(), doc.content(), i, "empty", 0);
            }
            int count = 0;
            for (int index = 0; (index = value.indexOf(oldText, index)) != -1; index += oldText.length()) {
                count++;
            }
            if (count == 0) {
                throw editFailed(doc.revision(), doc.content(), i, "not_found", 0);
            }
            if (count > 1 && !edit.replaceAll()) {
                throw editFailed(doc.revision(), doc.content(), i, "ambiguous", count);
            }
            String replacement = edit.newText();
            int growth = replacement.getBytes(UTF_8).length - oldText.getBytes(UTF_8).length;
            if (growth > 0 && growth > (limit - value.getBytes(UTF_8).length) / count) {
                throw tooLong(0);
            }
            value = value.replace(oldText, replacement);
        }
        return value;
    }

    static Failure editFailed(long revision, String content, int index, String reason, int count) {
        String message = switch (reason) {
            case "empty" -> "old_text must not be empty";
            case "ambiguous" -> "old_text matches more than once; quote more context or set replace_all";
            default -> "old_text was not found in the doc";
        };
        return new Failure(409, Map.of("error", message, "code", "doc_edit_failed", "actual_revision", revision,
                "content", content, "failure", count > 0 ? Map.of("reason", reason, "index", index, "matches", count)
                        : Map.of("reason", reason, "index", index)));
    }
}
