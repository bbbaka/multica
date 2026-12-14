package ai.multica.server.reads;

import ai.multica.server.RequestJson;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Base64;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/** The client's cursor names PostgreSQL snapshots, never a principal or an authorization grant. */
@JsonInclude(JsonInclude.Include.NON_EMPTY)
@JsonPropertyOrder({"v", "s", "t", "x", "e", "i", "a"})
record SearchIndexCursor(long v, String s, String t, String x, String e, String i, long a) {
    static final int MAX_BYTES = 256 << 10;
    private static final int RULES = 1;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern UINT = Pattern.compile("[0-9]{1,20}");
    private static final Set<String> TYPES = Set.of("issue", "comment", "project");

    static SearchIndexCursor start(String since) {
        return new SearchIndexCursor(1, since, null, null, null, null, RULES);
    }

    SearchIndexCursor page(String target, String xid, String type, UUID id) {
        return new SearchIndexCursor(1, s, target, xid, type, id.toString(), RULES);
    }

    boolean currentRules() {
        return a == RULES;
    }

    boolean paged() {
        return t != null && !t.isEmpty();
    }

    String encode() {
        try {
            return Base64.getUrlEncoder().withoutPadding().encodeToString(JSON.writeValueAsBytes(this));
        } catch (IOException e) {
            throw new IllegalStateException("failed to encode search index cursor", e);
        }
    }

    static SearchIndexCursor decode(String value) {
        if (value == null || value.isEmpty() || value.length() > MAX_BYTES || value.indexOf('=') >= 0) {
            throw invalid();
        }
        try {
            byte[] raw = Base64.getUrlDecoder().decode(value);
            SearchIndexCursor cursor = RequestJson.reader(SearchIndexCursor.class)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(raw);
            if (cursor == null || cursor.v != 1 || !snapshot(cursor.s)) {
                throw invalid();
            }
            if (cursor.paged()) {
                if (!snapshot(cursor.t) || cursor.e == null || !TYPES.contains(cursor.e)
                        || ReadContext.parseId(cursor.i) == null) {
                    throw invalid();
                }
                unsigned(cursor.x);
            } else if ((cursor.x != null && !cursor.x.isEmpty()) || (cursor.e != null && !cursor.e.isEmpty())
                    || (cursor.i != null && !cursor.i.isEmpty())) {
                throw invalid();
            }
            return cursor;
        } catch (IOException | IllegalArgumentException e) {
            throw invalid();
        }
    }

    private static long unsigned(String value) {
        if (value == null || !UINT.matcher(value).matches()) {
            throw invalid();
        }
        return Long.parseUnsignedLong(value);
    }

    private static boolean snapshot(String text) {
        if (text == null) {
            return false;
        }
        String[] parts = text.split(":", 3);
        if (parts.length != 3) {
            return false;
        }
        long last = unsigned(parts[0]);
        long max = unsigned(parts[1]);
        if (last == 0 || Long.compareUnsigned(last, max) > 0) {
            return false;
        }
        // Validate in-progress XIDs iteratively. A regex over a large list can exhaust the stack.
        if (!parts[2].isEmpty()) {
            for (String item : parts[2].split(",", -1)) {
                long xid = unsigned(item);
                if (Long.compareUnsigned(xid, last) < 0 || Long.compareUnsigned(xid, max) >= 0) {
                    return false;
                }
                last = xid;
            }
        }
        return true;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("invalid cursor");
    }
}
