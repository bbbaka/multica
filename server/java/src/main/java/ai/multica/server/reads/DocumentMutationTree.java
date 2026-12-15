package ai.multica.server.reads;

import static ai.multica.server.reads.DocumentMutationAccess.SQL;
import static ai.multica.server.reads.DocumentMutationAccess.parse;
import static ai.multica.server.reads.DocumentMutationAccess.read;
import static ai.multica.server.reads.DocumentMutationAccess.text;

import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.DocReads.Folder;
import ai.multica.server.reads.DocumentMutationAccess.Author;
import ai.multica.server.reads.DocumentMutationAccess.Failure;
import jakarta.servlet.http.HttpServletRequest;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
class DocumentMutationTree {
    private static final String GET = SQL.statement("GetDocFolder", "id", "workspace_id");
    private static final String CREATE = SQL.statement("CreateDocFolder");
    private static final String RENAME = SQL.statement("RenameDocFolder");
    private static final String COUNT = SQL.statement("CountDocFolderChildren");
    private static final String DELETE = SQL.statement("DeleteDocFolder", "id", "workspace_id");
    private static final String LIST = SQL.statement("ListDocFolders", "workspace_id");
    private static final String DOCS = SQL.statement("ListDocsByIDs");
    private static final String BUMP_FOLDERS = SQL.statement("BumpUnlistedDocFolderPositions");
    private static final String BUMP_DOCS = SQL.statement("BumpUnlistedDocPositions");
    private static final String ORDER_FOLDERS = SQL.statement("ReorderDocFolders");
    private static final String ORDER_DOCS = SQL.statement("ReorderDocs");
    private final DocumentMutationAccess access;
    private final JdbcClient jdbc;

    DocumentMutationTree(DocumentMutationAccess access, JdbcClient jdbc) {
        this.access = access;
        this.jdbc = jdbc;
    }

    record Destination(UUID parent, String visibility, UUID owner) {}
    private record Create(String title, String parentId, String visibility) {}
    private record Rename(String title) {}
    private record Order(String kind, String parentId, String visibility, List<String> orderedIds) {}

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping({"/doc-folders", "/doc-folders/"})
    ResponseEntity<?> create(HttpServletRequest request) {
        return access.write(request, "", "failed to create folder", author -> {
            var body = read(request, 8192, Create.class);
            String name = title(body.title());
            validateVisibility(body.visibility());
            access.lockTree(author);
            var destination = destination(author, body.parentId(), body.visibility(), true, false);
            var folder = access.scoped(CREATE, author).param("title", name)
                    .param("parent_id", destination.parent()).param("visibility", destination.visibility())
                    .param("owner_id", destination.owner()).param("created_by_type", author.type())
                    .param("created_by_id", author.id()).query(DocReads::folder).single();
            access.publish(author, "doc_folder:created", folder.visibility(), folder.ownerId(), Map.of("folder", folder));
            return ResponseEntity.status(201).body(folder);
        });
    }

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PatchMapping({"/doc-folders/{id}", "/doc-folders/{id}/"})
    ResponseEntity<?> rename(HttpServletRequest request, @PathVariable String id) {
        return access.write(request, id, "failed to rename folder", author -> {
            UUID key = parse(id, "folder id");
            String name = title(read(request, 8192, Rename.class).title());
            access.lockTree(author);
            folder(author, key, 404);
            var folder = access.scoped(RENAME, author).param("id", key).param("title", name).query(DocReads::folder).single();
            access.publish(author, "doc_folder:updated", folder.visibility(), folder.ownerId(), Map.of("folder", folder));
            return ResponseEntity.ok(folder);
        });
    }

    @DeleteMapping({"/doc-folders/{id}", "/doc-folders/{id}/"})
    ResponseEntity<?> delete(HttpServletRequest request, @PathVariable String id) {
        return access.write(request, id, "failed to delete folder", author -> {
            UUID key = parse(id, "folder id");
            access.lockTree(author);
            Folder folder = folder(author, key, 404);
            if (author.task() != null || author.personalToken()) {
                throw new Failure(403, "only humans can delete folders");
            }
            if (!folder.visibility().equals("private") && !canManage(author, folder.createdByType(), folder.createdById())) {
                throw new Failure(403, "folder deletion is restricted to its creator, the creating agent's owner, and workspace owners or admins");
            }
            if (access.scoped(COUNT, author).param("folder_id", key).query(Integer.class).single() > 0) {
                throw new Failure(409, Map.of("code", "folder_not_empty", "error", "move or delete the folder's contents first"));
            }
            access.scoped(DELETE, author).param("id", key).update();
            access.publish(author, "doc_folder:deleted", folder.visibility(), folder.ownerId(), Map.of("folder_id", key));
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping("/docs/reorder")
    ResponseEntity<?> reorder(HttpServletRequest request) {
        return access.write(request, "", "failed to reorder docs", author -> {
            Order body = read(request, 256 << 10, Order.class);
            boolean folders = "folder".equals(body.kind());
            if (!folders && !"doc".equals(body.kind())) {
                throw new Failure("kind must be folder or doc");
            }
            validateVisibility(body.visibility());
            if (body.orderedIds() == null || body.orderedIds().isEmpty() || body.orderedIds().size() > 2000) {
                throw new Failure("ordered_ids must contain between 1 and 2000 ids");
            }
            var ids = new LinkedHashSet<UUID>();
            for (String raw : body.orderedIds()) {
                if (!ids.add(parse(raw, "ordered_ids"))) {
                    throw new Failure("ordered_ids must not contain duplicates");
                }
            }
            access.lockTree(author);
            var target = destination(author, body.parentId(), body.visibility(), true, true);
            if (folders) {
                var existing = new HashMap<UUID, Folder>();
                access.scoped(LIST, author).query(DocReads::folder).list().forEach(f -> existing.put(f.id(), f));
                for (UUID id : ids) {
                    Folder row = existing.get(id);
                    if (row == null || !author.visible(row.visibility(), row.ownerId())) {
                        throw new Failure(404, "folder not found");
                    }
                    checkScope(target, row.visibility(), row.ownerId(), "folders");
                    if (!Objects.equals(target.parent(), row.parentId())) {
                        checkCycle(existing, id, target.parent());
                    }
                }
            } else {
                var existing = new HashMap<UUID, Destination>();
                access.scoped(DOCS, author).param("ids", array(ids)).query((rs, n) -> {
                    existing.put(rs.getObject("id", UUID.class), new Destination(rs.getObject("folder_id", UUID.class),
                            rs.getString("visibility"), rs.getObject("owner_id", UUID.class)));
                    return true;
                }).list();
                for (UUID id : ids) {
                    Destination row = existing.get(id);
                    if (row == null || !author.visible(row.visibility(), row.owner())) {
                        throw new Failure(404, "doc not found");
                    }
                    checkScope(target, row.visibility(), row.owner(), "docs");
                }
            }
            String destination = folders ? "parent_id" : "folder_id";
            access.scoped(folders ? BUMP_FOLDERS : BUMP_DOCS, author).param("ids", array(ids))
                    .param("pos_offset", ids.size() + 1.0).param(destination, target.parent())
                    .param("visibility", target.visibility()).param("owner_id", target.owner()).update();
            int changed = access.scoped(folders ? ORDER_FOLDERS : ORDER_DOCS, author)
                    .param(destination, target.parent()).param("ids", array(ids)).update();
            if (changed != ids.size()) {
                throw new Failure(404, body.kind() + " not found");
            }
            var payload = new HashMap<String, Object>();
            payload.put("kind", body.kind());
            payload.put("parent_id", body.parentId());
            access.publish(author, "doc_folder:updated", target.visibility(), target.owner(), payload);
            return ResponseEntity.noContent().build();
        });
    }

    private static SqlArrayValue array(Set<UUID> ids) {
        return new SqlArrayValue("uuid", ids.toArray());
    }

    private static void checkScope(Destination target, String visibility, UUID owner, String noun) {
        if (!target.visibility().equals(visibility) || !Objects.equals(target.owner(), owner)) {
            throw new Failure(400, Map.of("code", "visibility_change_required",
                    "error", "cannot reorder " + noun + " across workspace and private scopes"));
        }
    }

    private static void checkCycle(Map<UUID, Folder> folders, UUID id, UUID parent) {
        for (int i = 0; parent != null && i <= folders.size(); i++) {
            if (id.equals(parent)) {
                throw new Failure(400, Map.of("code", "folder_cycle",
                        "error", "a folder cannot be moved into itself or one of its subfolders"));
            }
            var current = folders.get(parent);
            parent = current == null ? null : current.parentId();
        }
    }

    private boolean canManage(Author author, String type, UUID creator) {
        if (Set.of("admin", "owner").contains(author.ctx().role())) {
            return true;
        }
        if ("member".equals(type)) {
            return author.id().equals(creator);
        }
        return "agent".equals(type) && jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM agent WHERE workspace_id = ? AND id = ? AND owner_id = ?)
                """).param(author.workspace()).param(creator).param(author.id()).query(Boolean.class).single();
    }

    private Folder folder(Author author, UUID id, int missing) {
        return access.scoped(GET, author).param("id", id).query(DocReads::folder).optional()
                .filter(row -> author.visible(row.visibility(), row.ownerId()))
                .orElseThrow(() -> new Failure(missing, "folder not found"));
    }

    Destination destination(Author author, String parent, String visibility, boolean folder, boolean reorder) {
        boolean automatic = visibility == null || visibility.isEmpty();
        if (parent != null && !parent.isEmpty()) {
            var row = folder(author, parse(parent, folder ? "parent_id" : "folder_id"), 400);
            if (!automatic && !row.visibility().equals(visibility)) {
                throw new Failure("visibility does not match " + (folder ? "parent" : "destination") + " folder");
            }
            return new Destination(row.id(), row.visibility(), row.ownerId());
        }
        if ("private".equals(visibility)) {
            if (author.viewer() == null) {
                throw new Failure(403, reorder ? "private docs can only be reordered by their owner"
                        : "private " + (folder ? "folders" : "docs") + " can only be created by a member or their own agent");
            }
            return new Destination(null, "private", author.viewer());
        }
        if (automatic && !reorder && author.viewer() != null && author.task() != null && privateContext(author)) {
            return new Destination(null, "private", author.viewer());
        }
        return new Destination(null, "workspace", null);
    }

    private boolean privateContext(Author author) {
        return jdbc.sql("""
                SELECT q.chat_session_id IS NOT NULL OR EXISTS (
                    SELECT 1 FROM doc d WHERE d.id = q.doc_id AND d.workspace_id = a.workspace_id
                      AND d.visibility = 'private' AND d.owner_id = :viewer)
                FROM agent_task_queue q JOIN agent a ON a.id = q.agent_id
                WHERE q.id = :task AND q.agent_id = :agent AND a.workspace_id = :workspace
                """).param("task", author.taskId()).param("agent", author.id()).param("workspace", author.workspace())
                .param("viewer", author.viewer()).query(Boolean.class).single();
    }

    static void validateVisibility(String visibility) {
        if (visibility != null && !visibility.isEmpty() && !Set.of("workspace", "private").contains(visibility)) {
            throw new Failure("visibility must be workspace or private");
        }
    }

    private static String title(String raw) {
        String value = IssueListParameters.trim(text(raw));
        if (value.isEmpty() || value.codePointCount(0, value.length()) > 200) {
            throw new Failure("folder name must be between 1 and 200 characters");
        }
        return value;
    }
}
