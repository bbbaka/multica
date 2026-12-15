package ai.multica.server.reads;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

@Component
class InboxReadGuard {
    private final Semaphore active;
    private final Semaphore queue = new Semaphore(20);
    private final int statementMs;
    private final int requestMs;
    private final DatabaseReads reads;

    InboxReadGuard(Environment env, DatabaseReads reads) {
        active = new Semaphore(setting(env, "INBOX_READ_CONCURRENCY", 2, 1, 20));
        statementMs = setting(env, "INBOX_READ_STATEMENT_TIMEOUT_MS", 3000, 1, 60000);
        int budget = setting(env, "INBOX_READ_TIMEOUT_MS", 5000, 1000, 120000);
        requestMs = budget < statementMs + 1000 ? statementMs + 2000 : budget;
        this.reads = reads;
    }

    ResponseEntity<?> read(long start, String message, Business business,
            Function<JdbcClient, ResponseEntity<?>> query) {
        try {
            if (!acquire()) {
                return busy();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(499).build();
        }
        try {
            return reads.transaction(business, (requestMs + 999) / 1000, db -> {
                if (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) > requestMs - statementMs - 750) {
                    return busy();
                }
                db.sql("SELECT set_config('statement_timeout', ?, true)")
                        .param(statementMs + "ms").query(String.class).single();
                return query.apply(db);
            });
        } catch (DataAccessException | TransactionException e) {
            if (e instanceof QueryTimeoutException
                    || e.getMostSpecificCause() instanceof SQLException sql && "57014".equals(sql.getSQLState())) {
                return busy();
            }
            return ResponseEntity.internalServerError().body(Map.of("error", message));
        } finally {
            active.release();
        }
    }

    private boolean acquire() throws InterruptedException {
        if (active.tryAcquire()) {
            return true;
        }
        if (!queue.tryAcquire()) {
            return false;
        }
        try {
            return active.tryAcquire(200, TimeUnit.MILLISECONDS);
        } finally {
            queue.release();
        }
    }

    private static ResponseEntity<?> busy() {
        return ResponseEntity.status(503).header("Retry-After", "1")
                .body(Map.of("error", "inbox is temporarily busy; retry shortly"));
    }

    private static int setting(Environment env, String key, int fallback, int min, int max) {
        try {
            int value = Integer.parseInt(env.getProperty(key, "").strip());
            return value < min || value > max ? fallback : value;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
