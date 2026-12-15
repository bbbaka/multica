package ai.multica.server.collab;

import java.util.Map;

public final class CollabFailure extends RuntimeException {
    final int status;
    final Object payload;

    public CollabFailure(int status, String message) {
        this(status, Map.of("error", message));
    }

    public CollabFailure(int status, Object payload) {
        this.status = status;
        this.payload = payload;
    }

    public static CollabFailure conflict(long revision, String content) {
        return new CollabFailure(409, Map.of("revision", revision, "content", content));
    }

    public static CollabFailure tooLong(String field, int limit, int actual) {
        String error = field + " must be at most " + limit + " characters (got " + actual
                + "); put long content in an attachment";
        return new CollabFailure(413, Map.of("error", error, "field", field, "code", "field_too_long",
                "max_chars", limit, "actual_chars", actual));
    }
}
