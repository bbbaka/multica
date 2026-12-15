package ai.multica.server.issues;

import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.type.LogicalType;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Strict JSON request parser (duplicate key detection, raw top-level field presence tracking,
 * bounded body reads, strict UUID parsing, and 3-way line merge for concurrent description edits).
 */
final class IssueJsonSupport {
    private static final JsonFactory FACTORY = new JsonFactory();
    static final JsonMapper STRICT_MAPPER = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT, DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .withCoercionConfig(LogicalType.Textual, config -> config
                    .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail))
            .build();

    private IssueJsonSupport() {}

    record ParsedObject(byte[] rawBytes, ObjectNode root, Map<String, JsonNode> rawFields) {
        boolean has(String field) {
            return rawFields.containsKey(field);
        }

        boolean isNull(String field) {
            JsonNode node = rawFields.get(field);
            return node == null || node.isNull();
        }

        <T> T bind(Class<T> type) {
            try {
                return STRICT_MAPPER.readerFor(type).readValue(rawBytes);
            } catch (IOException e) {
                throw IssueApiException.badRequest("invalid request body");
            }
        }
    }

    static byte[] readBoundedBytes(HttpServletRequest request, int maxBytes, String tooLargeMessage) {
        try {
            var in = request.getInputStream();
            byte[] buf = in.readNBytes(maxBytes + 1);
            if (buf.length > maxBytes) {
                throw IssueApiException.tooLarge(tooLargeMessage);
            }
            return buf;
        } catch (IssueApiException e) {
            throw e;
        } catch (IOException e) {
            throw IssueApiException.badRequest("invalid request body");
        }
    }

    static <T> T readBody(HttpServletRequest request, int maxBytes, Class<T> type) {
        byte[] raw = readBoundedBytes(
                request, maxBytes, "request body too large; put long content in an attachment");
        if (raw.length == 0) {
            throw IssueApiException.badRequest("invalid request body");
        }
        try {
            return STRICT_MAPPER.readerFor(type).readValue(raw);
        } catch (IOException e) {
            throw IssueApiException.badRequest("invalid request body");
        }
    }

    static <T> T readOptionalBody(HttpServletRequest request, int maxBytes, Class<T> type, T fallback) {
        byte[] raw = readBoundedBytes(request, maxBytes, "request body too large");
        String trimmed = new String(raw, StandardCharsets.UTF_8).strip();
        if (trimmed.isEmpty()) {
            return fallback;
        }
        try {
            return STRICT_MAPPER.readerFor(type).readValue(raw);
        } catch (IOException e) {
            throw IssueApiException.badRequest("invalid request body");
        }
    }

    static ParsedObject parseObject(HttpServletRequest request, int maxBytes, boolean rejectDuplicateTopLevelKeys) {
        byte[] raw = readBoundedBytes(
                request, maxBytes, "request body too large; put long content in an attachment");
        return parseObjectBytes(raw, rejectDuplicateTopLevelKeys);
    }

    static ParsedObject parseObjectBytes(byte[] raw, boolean rejectDuplicateTopLevelKeys) {
        if (raw == null || raw.length == 0) {
            throw IssueApiException.badRequest("invalid request body");
        }
        Set<String> seenKeys = new HashSet<>();
        try (JsonParser parser = FACTORY.createParser(raw)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw IssueApiException.badRequest("invalid request body");
            }
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() == null) {
                    throw IssueApiException.badRequest("invalid request body");
                }
                String key = parser.currentName();
                String normalized = key == null ? "" : key.toLowerCase(Locale.ROOT);
                if (rejectDuplicateTopLevelKeys && !seenKeys.add(normalized)) {
                    throw IssueApiException.badRequest("duplicate field \"" + key + "\" in request body");
                }
                parser.nextToken();
                parser.skipChildren();
            }
            JsonNode parsed = STRICT_MAPPER.readTree(raw);
            if (!(parsed instanceof ObjectNode obj)) {
                throw IssueApiException.badRequest("invalid request body");
            }
            Map<String, JsonNode> fields = new LinkedHashMap<>();
            var it = obj.fields();
            while (it.hasNext()) {
                var entry = it.next();
                fields.put(entry.getKey(), entry.getValue());
            }
            return new ParsedObject(raw, obj, fields);
        } catch (IssueApiException e) {
            throw e;
        } catch (IOException e) {
            throw IssueApiException.badRequest("invalid request body");
        }
    }

    static UUID parseUuidOrBadRequest(String raw, String fieldName) {
        UUID parsed = ReadContext.parseId(raw == null ? null : raw.strip());
        if (parsed == null) {
            throw IssueApiException.badRequest("invalid " + fieldName);
        }
        return parsed;
    }

    static UUID parseOptionalUuid(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return parseUuidOrBadRequest(raw, fieldName);
    }

    record MergeConflict(String current, String incoming) {}

    record MergeResult(String merged, List<MergeConflict> conflicts) {
        boolean clean() {
            return conflicts.isEmpty();
        }
    }

    /**
     * Line-oriented 3-way merge between {@code base}, {@code current}, and {@code incoming}.
     * Disjoint line hunks merge cleanly; overlapping unequal hunks report conflicts.
     */
    static MergeResult threeWayMerge(String base, String current, String incoming) {
        String b = base == null ? "" : base;
        String c = current == null ? "" : current;
        String i = incoming == null ? "" : incoming;
        if (b.equals(c)) {
            return new MergeResult(i, List.of());
        }
        if (b.equals(i) || c.equals(i)) {
            return new MergeResult(c, List.of());
        }

        List<String> baseLines = splitLinesPreservingEnds(b);
        List<String> curLines = splitLinesPreservingEnds(c);
        List<String> incLines = splitLinesPreservingEnds(i);

        List<EditHunk> curHunks = diffHunks(baseLines, curLines);
        List<EditHunk> incHunks = diffHunks(baseLines, incLines);

        StringBuilder out = new StringBuilder();
        List<MergeConflict> conflicts = new ArrayList<>();
        int basePos = 0;
        int ci = 0;
        int ii = 0;

        while (ci < curHunks.size() || ii < incHunks.size()) {
            EditHunk ch = ci < curHunks.size() ? curHunks.get(ci) : null;
            EditHunk ih = ii < incHunks.size() ? incHunks.get(ii) : null;

            if (ih == null || (ch != null && ch.end < ih.start
                    && !(ch.start == ch.end && ch.start == ih.start))) {
                appendRange(out, baseLines, basePos, ch.start);
                appendList(out, ch.replacement);
                basePos = ch.end;
                ci++;
            } else if (ch == null || (ih.end < ch.start
                    && !(ih.start == ih.end && ih.start == ch.start))) {
                appendRange(out, baseLines, basePos, ih.start);
                appendList(out, ih.replacement);
                basePos = ih.end;
                ii++;
            } else if (ch.start == ih.start && ch.end == ih.end && ch.replacement.equals(ih.replacement)) {
                appendRange(out, baseLines, basePos, ch.start);
                appendList(out, ch.replacement);
                basePos = ch.end;
                ci++;
                ii++;
            } else if (ch.end == ih.start && ch.start < ch.end && ih.start < ih.end) {
                // Strictly adjacent non-empty replacements do not overlap.
                appendRange(out, baseLines, basePos, ch.start);
                appendList(out, ch.replacement);
                basePos = ch.end;
                ci++;
            } else if (ih.end == ch.start && ih.start < ih.end && ch.start < ch.end) {
                appendRange(out, baseLines, basePos, ih.start);
                appendList(out, ih.replacement);
                basePos = ih.end;
                ii++;
            } else {
                // Overlapping cluster: expand until no further hunks overlap [clusterStart, clusterEnd].
                int clusterStart = Math.min(ch.start, ih.start);
                int clusterEnd = Math.max(ch.end, ih.end);
                int cStartIdx = ci;
                int iStartIdx = ii;
                boolean advanced = true;
                while (advanced) {
                    advanced = false;
                    while (ci < curHunks.size() && overlapsCluster(curHunks.get(ci), clusterStart, clusterEnd)) {
                        clusterEnd = Math.max(clusterEnd, curHunks.get(ci).end);
                        ci++;
                        advanced = true;
                    }
                    while (ii < incHunks.size() && overlapsCluster(incHunks.get(ii), clusterStart, clusterEnd)) {
                        clusterEnd = Math.max(clusterEnd, incHunks.get(ii).end);
                        ii++;
                        advanced = true;
                    }
                }
                appendRange(out, baseLines, basePos, clusterStart);
                String curSlice = renderCluster(baseLines, clusterStart, clusterEnd, curHunks.subList(cStartIdx, ci));
                String incSlice = renderCluster(baseLines, clusterStart, clusterEnd, incHunks.subList(iStartIdx, ii));
                if (Objects.equals(curSlice, incSlice)) {
                    out.append(curSlice);
                } else {
                    conflicts.add(new MergeConflict(curSlice, incSlice));
                    out.append(curSlice);
                }
                basePos = clusterEnd;
            }
        }
        appendRange(out, baseLines, basePos, baseLines.size());
        return new MergeResult(out.toString(), conflicts);
    }

    private static boolean overlapsCluster(EditHunk h, int start, int end) {
        if (h.start == h.end) {
            return h.start >= start && h.start <= end;
        }
        return h.start < end || (h.start == start && start == end);
    }

    private static String renderCluster(List<String> base, int start, int end, List<EditHunk> hunks) {
        StringBuilder sb = new StringBuilder();
        int pos = start;
        for (EditHunk h : hunks) {
            appendRange(sb, base, pos, h.start);
            appendList(sb, h.replacement);
            pos = h.end;
        }
        appendRange(sb, base, pos, end);
        return sb.toString();
    }

    private static void appendRange(StringBuilder sb, List<String> lines, int from, int to) {
        for (int idx = Math.max(0, from); idx < Math.min(lines.size(), to); idx++) {
            sb.append(lines.get(idx));
        }
    }

    private static void appendList(StringBuilder sb, List<String> lines) {
        for (String line : lines) {
            sb.append(line);
        }
    }

    private record EditHunk(int start, int end, List<String> replacement) {}

    private static List<String> splitLinesPreservingEnds(String text) {
        if (text.isEmpty()) {
            return List.of();
        }
        List<String> lines = new ArrayList<>();
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
            if (text.charAt(i) == '\n') {
                lines.add(text.substring(start, i + 1));
                start = i + 1;
            }
        }
        if (start < text.length()) {
            lines.add(text.substring(start));
        }
        return lines;
    }

    private static List<EditHunk> diffHunks(List<String> a, List<String> b) {
        int n = a.size();
        int m = b.size();
        int[][] dp = new int[n + 1][m + 1];
        for (int i = n - 1; i >= 0; i--) {
            for (int j = m - 1; j >= 0; j--) {
                if (a.get(i).equals(b.get(j))) {
                    dp[i][j] = dp[i + 1][j + 1] + 1;
                } else {
                    dp[i][j] = Math.max(dp[i + 1][j], dp[i][j + 1]);
                }
            }
        }
        List<EditHunk> hunks = new ArrayList<>();
        int i = 0;
        int j = 0;
        while (i < n || j < m) {
            if (i < n && j < m && a.get(i).equals(b.get(j))) {
                i++;
                j++;
                continue;
            }
            int startA = i;
            int startB = j;
            while (i < n || j < m) {
                if (i < n && j < m && a.get(i).equals(b.get(j))) {
                    break;
                }
                if (j == m || (i < n && dp[i + 1][j] >= dp[i][j + 1])) {
                    i++;
                } else {
                    j++;
                }
            }
            hunks.add(new EditHunk(startA, i, List.copyOf(b.subList(startB, j))));
        }
        return hunks;
    }

    record TextEdit(String oldText, String newText, boolean replaceAll) {}

    record EditFailure(String reason, int index, int matches) {}

    record ApplyEditsOutcome(String content, EditFailure failure) {}

    static ApplyEditsOutcome applySequentialEdits(String current, List<TextEdit> edits) {
        String text = current == null ? "" : current;
        for (int idx = 0; idx < edits.size(); idx++) {
            TextEdit edit = edits.get(idx);
            String oldText = edit.oldText() == null ? "" : edit.oldText();
            String newText = edit.newText() == null ? "" : edit.newText();
            if (oldText.isEmpty()) {
                return new ApplyEditsOutcome(text, new EditFailure("empty", idx, 0));
            }
            int matches = countOccurrences(text, oldText);
            if (matches == 0) {
                return new ApplyEditsOutcome(text, new EditFailure("not_found", idx, 0));
            }
            if (!edit.replaceAll() && matches > 1) {
                return new ApplyEditsOutcome(text, new EditFailure("ambiguous", idx, matches));
            }
            if (edit.replaceAll()) {
                text = text.replace(oldText, newText);
            } else {
                int pos = text.indexOf(oldText);
                text = text.substring(0, pos) + newText + text.substring(pos + oldText.length());
            }
        }
        return new ApplyEditsOutcome(text, null);
    }

    private static int countOccurrences(String text, String needle) {
        int count = 0;
        int pos = 0;
        while ((pos = text.indexOf(needle, pos)) >= 0) {
            count++;
            pos += needle.length();
        }
        return count;
    }

    static List<String> normalizeStringList(String[] values) {
        return values == null ? List.of() : Arrays.stream(values).filter(Objects::nonNull).toList();
    }
}
