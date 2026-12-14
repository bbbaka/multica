package ai.multica.server.reads;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.config.PublicFeatureFlags;
import ai.multica.server.reads.SearchIndexReads.Failure;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.SQLException;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/search-index")
class SearchIndexController {
    private final WorkspaceAccess access;
    private final Environment env;
    private final SearchIndexReads reads;
    private final SearchIndexLimits limits;

    SearchIndexController(WorkspaceAccess access, Environment env, SearchIndexReads reads, SearchIndexLimits limits) {
        this.access = access;
        this.env = env;
        this.reads = reads;
        this.limits = limits;
    }

    @GetMapping("/manifest")
    ResponseEntity<?> manifest(HttpServletRequest request) {
        return handle(request, true, ctx -> {
            limits.bootstrap(ctx.workspaceId(), true);
            return reads.manifest(ctx);
        });
    }

    @GetMapping("/snapshot")
    ResponseEntity<?> snapshot(HttpServletRequest request) {
        return handle(request, false, ctx -> {
            int after = number(request, "after_number", 0, 0, Integer.MAX_VALUE);
            int limit = number(request, "limit", 200, 1, 500);
            limits.bootstrap(ctx.workspaceId(), false);
            return reads.snapshot(ctx, after, limit);
        });
    }

    private static int number(HttpServletRequest request, String key, int fallback, int min, int max) {
        String raw = request.getParameter(key);
        if (raw == null || raw.isEmpty()) {
            return fallback;
        }
        try {
            if (raw.matches("[+-]?[0-9]+")) {
                long value = Long.parseLong(raw);
                if (value >= min && (value <= max || "limit".equals(key))) {
                    return (int) Math.min(value, max);
                }
            }
        } catch (NumberFormatException ignored) {
            // Input outside the Go integer range has the same response as non-numeric text.
        }
        throw new Failure(400, "invalid " + key);
    }

    private record Input(String cursor, long limit) {}

    @PostMapping("/changes")
    ResponseEntity<?> changes(HttpServletRequest request) {
        // WorkspaceAccess can retry a read once after a grant change. Decode the POST body just once.
        return handle(request, false, new Function<>() {
            private SearchIndexCursor cursor;
            private int limit;

            @Override
            public Object apply(ReadContext ctx) {
                if (cursor == null) {
                    try {
                        Input input = RequestJson.read(request, SearchIndexCursor.MAX_BYTES + 1024, Input.class);
                        cursor = SearchIndexCursor.decode(input == null ? null : input.cursor());
                        limit = input.limit() > 0 ? (int) Math.min(input.limit(), 1000) : 500;
                    } catch (IOException e) {
                        throw new Failure(400, "invalid request body");
                    } catch (IllegalArgumentException e) {
                        throw new Failure(400, "invalid cursor");
                    }
                }
                limits.changes();
                return reads.changes(ctx, cursor, limit);
            }
        });
    }

    private ResponseEntity<?> handle(HttpServletRequest request, boolean manifest, Function<ReadContext, Object> action) {
        var user = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, user, "search-index", "", ctx -> {
            try {
                if (!PublicFeatureFlags.localSearchIndex(env, user, ctx.workspaceId())) {
                    return error(404, "local search index is disabled");
                }
                return ResponseEntity.ok(action.apply(ctx));
            } catch (Failure e) {
                if (e.status == 503) {
                    return ResponseEntity.status(503).header("Retry-After", "5").body(Map.of("error", e.getMessage()));
                }
                return error(e.status, e.getMessage());
            } catch (IOException | IllegalArgumentException e) {
                return error(500, "failed to read search index");
            } catch (DataAccessException | TransactionException e) {
                if (e.getMostSpecificCause() instanceof SQLException sql) {
                    if ("22P02".equals(sql.getSQLState()) && "POST".equals(request.getMethod())) {
                        return error(400, "invalid cursor");
                    }
                    if ("57014".equals(sql.getSQLState())) {
                        if (manifest) {
                            limits.manifestTimedOut(ctx.workspaceId());
                            return error(404, SearchIndexReads.TOO_LARGE);
                        }
                        return error(503, "search index read timed out; please retry");
                    }
                }
                return error(500, "failed to read search index");
            }
        });
    }

    private static ResponseEntity<?> error(int code, String message) {
        return ResponseEntity.status(code).body(Map.of("error", message));
    }
}
