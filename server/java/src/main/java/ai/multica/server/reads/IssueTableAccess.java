package ai.multica.server.reads;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.IssueListParameters.Failure;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.SQLException;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class IssueTableAccess {
    private final WorkspaceAccess access;
    private final TransactionTemplate readOnly;

    IssueTableAccess(WorkspaceAccess access, PlatformTransactionManager manager) {
        this.access = access;
        readOnly = new TransactionTemplate(manager);
        readOnly.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        readOnly.setReadOnly(true);
        readOnly.setTimeout(8);
    }

    record Input(ReadContext ctx, boolean task, ObjectNode body) {}

    ResponseEntity<?> handle(HttpServletRequest request, Class<?> schema, Function<Input, ?> query) {
        return access.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "issue-list", "", new Function<>() {
            private ObjectNode body;

            @Override
            public ResponseEntity<?> apply(ReadContext ctx) {
                return respond(() -> {
                    if (body == null) {
                        body = IssueTableInput.read(request, schema);
                    }
                    return query.apply(new Input(ctx, TaskActor.from(request) != null, body));
                });
            }
        });
    }

    static ResponseEntity<?> respond(Supplier<?> query) {
        try {
            return ResponseEntity.ok(query.get());
        } catch (Failure e) {
            return e.response();
        } catch (IssueTableInput.Rejected e) {
            return e.response();
        }
    }

    <T> T snapshot(String error, Supplier<T> query) {
        return check(error, () -> readOnly.execute(status -> query.get()));
    }

    static <T> T check(String error, Supplier<T> query) {
        try {
            return query.get();
        } catch (DataAccessException | TransactionException e) {
            if (e instanceof QueryTimeoutException || e instanceof TransactionTimedOutException
                    || e.getMostSpecificCause() instanceof SQLException cause && "57014".equals(cause.getSQLState())) {
                throw new IssueTableInput.Rejected(504, Map.of("error", "query_timeout", "message",
                        "The table query took too long. Narrow the filters and retry."));
            }
            throw new Failure(500, error);
        }
    }
}
