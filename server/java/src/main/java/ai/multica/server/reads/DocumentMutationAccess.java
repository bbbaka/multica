package ai.multica.server.reads;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class DocumentMutationAccess {
    static final SqlcQueries SQL = SqlcQueries.load("doc.sql");
    private static final String LOCK = SQL.statement("LockDocTree");
    private static final String DOC = SQL.statement("GetDocForUpdate", "id", "workspace_id");
    private final WorkspaceAccess workspaces;
    private final JdbcClient jdbc;
    private final TransactionTemplate transaction;
    private final ApplicationEventPublisher events;

    DocumentMutationAccess(WorkspaceAccess workspaces, JdbcClient jdbc, PlatformTransactionManager transactions,
                           ApplicationEventPublisher events) {
        this.workspaces = workspaces;
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(transactions);
        this.events = events;
    }

    static final class Failure extends RuntimeException {
        private final ResponseEntity<?> response;

        Failure(String message) {
            this(400, message);
        }

        Failure(int status, String message) {
            this(status, Map.of("error", message));
        }

        Failure(int status, Map<String, Object> payload) {
            response = ResponseEntity.status(status).body(payload);
        }
    }

    record Author(ReadContext ctx, TaskActor task, UUID viewer, boolean personalToken) {
        UUID workspace() {
            return ctx.workspaceId();
        }

        UUID id() {
            return task == null ? ctx.userId() : task.agentId();
        }

        String type() {
            return task == null ? "member" : "agent";
        }

        UUID taskId() {
            return task == null ? null : task.taskId();
        }

        boolean visible(String visibility, UUID owner) {
            return "workspace".equals(visibility) || (viewer != null && viewer.equals(owner));
        }
    }

    ResponseEntity<?> write(HttpServletRequest request, String id, String failure,
                            Function<Author, ResponseEntity<?>> action) {
        return handle(request, id, failure, author -> atomic(() -> action.apply(author)));
    }

    <T> T atomic(Supplier<T> action) {
        return transaction.execute(status -> action.get());
    }

    ResponseEntity<?> handle(HttpServletRequest request, String id, String failure,
                             Function<Author, ResponseEntity<?>> action) {
        UUID user = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaces.handle(request, user, "document-mutation", id, ctx -> {
            var author = new Author(ctx, TaskActor.from(request), TaskActor.privateViewer(request, user),
                    request.getAttribute("multica.pat") != null);
            try {
                return action.apply(author);
            } catch (Failure e) {
                return e.response;
            } catch (TransactionException | DataAccessException e) {
                return ResponseEntity.internalServerError().body(Map.of("error", failure));
            }
        });
    }

    static <T> T read(HttpServletRequest request, int limit, Class<T> schema) {
        try {
            T value = RequestJson.read(request, limit, schema);
            return value != null ? value : RequestJson.reader(schema).readValue("{}");
        } catch (IOException e) {
            throw new Failure("invalid request body");
        }
    }

    static UUID parse(String raw, String field) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) {
            throw new Failure("invalid " + field);
        }
        return id;
    }

    static String text(String raw) {
        if (raw == null) {
            return "";
        }
        // PostgreSQL text rejects NUL. Repair lone UTF-16 surrogates as encoding/json does.
        StringBuilder value = new StringBuilder(raw.length());
        raw.codePoints().filter(c -> c != 0).forEach(c ->
                value.appendCodePoint(c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE ? 0xfffd : c));
        return value.toString();
    }

    JdbcClient.StatementSpec scoped(String query, Author author) {
        return jdbc.sql(query).param("workspace_id", author.workspace());
    }

    void lockTree(Author author) {
        scoped(LOCK, author).query((rs, row) -> true).single();
    }

    DocReads.Doc lockDoc(Author author, UUID id) {
        return scoped(DOC, author).param("id", id)
                .query((rs, n) -> DocReads.doc(rs, rs.getString("content"))).optional()
                .filter(doc -> author.visible(doc.visibility(), doc.ownerId()))
                .orElseThrow(() -> new Failure(404, "doc not found"));
    }

    void publish(Author author, String event, String visibility, UUID owner, Map<String, Object> payload) {
        publish(author.workspace(), author.type(), author.id(), event, visibility, owner, payload);
    }

    void publish(UUID workspace, String actorType, UUID actorId, String event, String visibility, UUID owner,
                 Map<String, Object> payload) {
        if ("private".equals(visibility) && owner == null) {
            throw new Failure(500, "missing private owner");
        }
        WorkspaceEvent.publish(events, new WorkspaceEvent(event, workspace, actorType, actorId,
                payload, "private".equals(visibility) ? owner : null));
    }
}
