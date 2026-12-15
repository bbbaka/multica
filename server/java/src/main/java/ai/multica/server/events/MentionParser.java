package ai.multica.server.events;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * CommonMark-aware mention parser matching {@code [Label](mention://type/id)} outside fenced code
 * blocks, inline code spans, and image links, mirroring Go's {@code util.ParseMentions}.
 */
public final class MentionParser {
    private static final Pattern MENTION_LINK = Pattern.compile(
            "\\[@?([^\\]\\r\\n]+?)\\]\\(mention://(member|agent|squad|issue|all)/([0-9a-fA-F-]+|all)\\)");
    private static final Pattern FENCE_OPEN = Pattern.compile("^(?:[ ]{0,3}>[ ]?)*[ ]{0,3}(`{3,}|~{3,})(.*)$");

    private MentionParser() {}

    public record Mention(String type, String id) {}

    public static Map<Mention, String> firstLabels(String markdown) {
        Map<Mention, String> labels = new LinkedHashMap<>();
        Matcher links = MENTION_LINK.matcher(markdown);
        while (links.find()) {
            labels.putIfAbsent(new Mention(links.group(2), links.group(3)), links.group(1));
        }
        return labels;
    }

    public static List<Mention> parse(String markdown) {
        if (markdown == null || markdown.isEmpty() || !markdown.contains("mention://")) {
            return List.of();
        }
        String stripped = stripFencedAndInlineCode(markdown);
        Matcher matcher = MENTION_LINK.matcher(stripped);
        List<Mention> out = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        while (matcher.find()) {
            int start = matcher.start();
            if (start > 0 && stripped.charAt(start - 1) == '!') {
                continue;
            }
            String label = matcher.group(1);
            if (!hasVisibleLabel(label)) {
                continue;
            }
            String type = matcher.group(2);
            String id = matcher.group(3);
            if ("all".equals(type) && !"all".equals(id)) {
                continue;
            }
            if (!"all".equals(type) && "all".equals(id)) {
                continue;
            }
            String key = type + ":" + id;
            if (seen.add(key)) {
                out.add(new Mention(type, id));
            }
        }
        return List.copyOf(out);
    }

    private static String stripFencedAndInlineCode(String input) {
        String[] lines = input.split("\\r?\\n", -1);
        StringBuilder withoutFences = new StringBuilder(input.length());
        char fenceChar = 0;
        int fenceLen = 0;

        for (int idx = 0; idx < lines.length; idx++) {
            String line = lines[idx];
            if (fenceChar != 0) {
                if (isClosingFence(line, fenceChar, fenceLen)) {
                    fenceChar = 0;
                    fenceLen = 0;
                }
                withoutFences.append('\n');
                continue;
            }
            Matcher open = FENCE_OPEN.matcher(line);
            if (open.matches()) {
                String ticks = open.group(1);
                String info = open.group(2);
                if (ticks.charAt(0) != '`' || info.indexOf('`') < 0) {
                    fenceChar = ticks.charAt(0);
                    fenceLen = ticks.length();
                    withoutFences.append('\n');
                    continue;
                }
            }
            withoutFences.append(line);
            if (idx + 1 < lines.length) {
                withoutFences.append('\n');
            }
        }

        return stripInlineCodeSpans(withoutFences.toString());
    }

    private static boolean isClosingFence(String line, char fenceChar, int minLen) {
        int i = 0;
        int n = line.length();
        while (true) {
            int spaces = 0;
            while (i < n && line.charAt(i) == ' ' && spaces < 3) {
                i++;
                spaces++;
            }
            if (i < n && line.charAt(i) == '>') {
                i++;
                if (i < n && line.charAt(i) == ' ') {
                    i++;
                }
            } else {
                break;
            }
        }
        int run = 0;
        while (i < n && line.charAt(i) == fenceChar) {
            run++;
            i++;
        }
        if (run < minLen) {
            return false;
        }
        while (i < n) {
            char c = line.charAt(i);
            if (c != ' ' && c != '\t') {
                return false;
            }
            i++;
        }
        return true;
    }

    private static String stripInlineCodeSpans(String text) {
        if (text.indexOf('`') < 0) {
            return text;
        }
        StringBuilder out = new StringBuilder(text.length());
        int n = text.length();
        int i = 0;
        while (i < n) {
            char c = text.charAt(i);
            if (c == '\\' && i + 1 < n) {
                out.append(c).append(text.charAt(i + 1));
                i += 2;
                continue;
            }
            if (c != '`') {
                out.append(c);
                i++;
                continue;
            }
            int runStart = i;
            while (i < n && text.charAt(i) == '`') {
                i++;
            }
            int runLen = i - runStart;
            int closeStart = findMatchingBacktickRun(text, i, runLen);
            if (closeStart < 0) {
                out.append(text, runStart, i);
            } else {
                out.append(' ');
                i = closeStart + runLen;
            }
        }
        return out.toString();
    }

    private static int findMatchingBacktickRun(String text, int from, int targetLen) {
        int n = text.length();
        int i = from;
        while (i < n) {
            if (text.charAt(i) != '`') {
                i++;
                continue;
            }
            int start = i;
            while (i < n && text.charAt(i) == '`') {
                i++;
            }
            if (i - start == targetLen) {
                return start;
            }
        }
        return -1;
    }

    private static boolean hasVisibleLabel(String label) {
        if (label == null || label.isEmpty()) {
            return false;
        }
        int idx = 0;
        int len = label.length();
        while (idx < len) {
            int cp = label.codePointAt(idx);
            idx += Character.charCount(cp);
            if (Character.isWhitespace(cp) || Character.isSpaceChar(cp)) {
                continue;
            }
            int type = Character.getType(cp);
            if (type == Character.FORMAT || type == Character.CONTROL || type == Character.UNASSIGNED) {
                continue;
            }
            // Braille Pattern Blank (U+2800) and Hangul fillers are visually invisible.
            if (cp == 0x2800 || cp == 0x3164 || cp == 0x115F || cp == 0x1160 || cp == 0xFFA0) {
                continue;
            }
            return true;
        }
        return false;
    }
}
