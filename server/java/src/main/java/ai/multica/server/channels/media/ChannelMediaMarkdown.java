package ai.multica.server.channels.media;

import ai.multica.server.channels.media.ChannelMediaService.Media;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/** Positions refer to the provider's original text, before any placeholders have been replaced. */
final class ChannelMediaMarkdown {
    record Bound(UUID id, Media source, String filename) {
        String markdown(boolean issue) {
            String path = "/api/attachments/" + id + "/download";
            String label = issue ? filename : source.filename();
            if (label.isEmpty()) label = "attachment";
            label = label.replace("\\", "\\\\").replace("[", "\\[").replace("]", "\\]");
            if (issue) label = label.replace('\r', ' ').replace('\n', ' ');
            String link = source.contentType().startsWith("image/") ? "![](" + path + ")" : "[" + label + "](" + path + ")";
            return issue ? link + "\n\n<!-- multica:channel-media:" + id + " -->" : link;
        }
    }

    private record Edit(int start, int end, String text) {}
    private record Line(int start, int end) {}

    private final String body;
    private final List<Edit> edits = new ArrayList<>();

    ChannelMediaMarkdown(String body, List<Bound> attachments, boolean issue) {
        this.body = body;
        for (Bound item : attachments) {
            String marker = item.source().placeholder();
            if (marker == null || marker.isEmpty() || item.source().index() < 0) continue;
            int position = body.indexOf(marker);
            for (int n = 0; n < item.source().index() && position >= 0; n++) {
                position = body.indexOf(marker, position + marker.length());
            }
            if (position >= 0) edits.add(new Edit(position, position + marker.length(), item.markdown(issue)));
        }
        edits.sort(Comparator.comparingInt(Edit::start));
    }

    String inline() {
        if (edits.isEmpty()) return body;
        int offset = 0;
        StringBuilder out = new StringBuilder(body.length());
        for (Edit edit : edits) {
            if (edit.start() < offset) continue;
            out.append(body, offset, edit.start()).append(edit.text());
            offset = edit.end();
        }
        return out.append(body, offset, body.length()).toString();
    }

    /** A null result requests the append-only path, which also protects concurrent edits. */
    String issueDescription(String command) {
        if (command == null || edits.isEmpty()) return null;
        String expected = command.lines().map(String::strip)
                .filter(s -> s.equals("/issue") || s.startsWith("/issue ") || s.startsWith("/issue\t"))
                .findFirst().orElse(null);
        if (expected == null) return null;
        // The same command may also occur in a quoted message above the user's command.
        int count = (int) command.lines().filter(s -> expected.equals(s.strip())).count();
        Line before = commandLine(body, expected, count);
        if (before == null) return null;
        String composed = inline();
        Line after = commandLine(composed, expected, count);
        if (after == null) return null;
        var parts = edits.stream().filter(edit -> edit.start() < before.start()).map(Edit::text)
                .collect(Collectors.toCollection(ArrayList::new));
        String suffix = composed.substring(after.end()).strip();
        if (!suffix.isEmpty()) parts.add(suffix);
        String description = String.join("\n\n", parts);
        return edits.stream().anyMatch(edit -> description.contains(edit.text())) ? description : null;
    }

    private static Line commandLine(String text, String expected, int count) {
        List<Line> matches = new ArrayList<>();
        for (int start = 0; start < text.length();) {
            int next = text.indexOf('\n', start);
            int end = next < 0 ? text.length() : next + 1;
            if (expected.equals(text.substring(start, end).strip())) matches.add(new Line(start, end));
            start = end;
        }
        return matches.size() < count ? null : matches.get(matches.size() - count);
    }
}
