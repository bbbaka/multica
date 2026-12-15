package ai.multica.server.plugins;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Set;

/**
 * Validates plugin surface entries as UTF-8 classic JavaScript scripts,
 * rejecting syntax errors as well as module-only constructs: static
 * {@code import}, {@code export}, {@code import.meta}, and top-level {@code await}.
 */
public final class SurfaceScriptValidator {
    private static final Set<String> REGEX_PRECEDING_KEYWORDS = Set.of(
            "return", "throw", "case", "delete", "void", "typeof", "instanceof",
            "in", "of", "new", "yield", "await", "else", "do");

    private static final Set<String> CONTROL_KEYWORDS = Set.of(
            "if", "for", "while", "switch", "catch", "with");

    private static final Set<String> METHOD_MODIFIERS = Set.of(
            "async", "static", "get", "set");

    private static final Set<String> BINARY_ONLY_OPS = Set.of(
            "===", "!==", "==", "!=", "<=", ">=", "&&", "||", "??",
            "%", "**", "instanceof", "in");

    private SurfaceScriptValidator() {}

    public static String decodeStrictUtf8(byte[] raw, String errorMessage) {
        CharsetDecoder decoder = StandardCharsets.UTF_8
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            CharBuffer decoded = decoder.decode(ByteBuffer.wrap(raw));
            return decoded.toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(errorMessage, e);
        }
    }

    public static void validate(String entry, byte[] content) {
        if (content == null || isBlankBytes(content)) {
            throw new IllegalArgumentException("surface entry \"" + entry + "\" is empty");
        }
        String source = decodeStrictUtf8(content, "surface entry \"" + entry + "\" must be UTF-8 text");
        boolean moduleOnly;
        try {
            moduleOnly = analyzeClassicScript(source);
        } catch (JsSyntaxException e) {
            throw new IllegalArgumentException(
                    "surface entry \"" + entry + "\" is not valid JavaScript: " + e.getMessage(), e);
        }
        if (moduleOnly) {
            throw new IllegalArgumentException(
                    "surface entry \"" + entry + "\" has top-level import/export/await or import.meta; "
                            + "a surface is a single classic script with no module graph, so bundle its dependencies in");
        }
    }

    private static boolean isBlankBytes(byte[] bytes) {
        for (byte b : bytes) {
            int c = b & 0xFF;
            if (c != ' ' && c != '\t' && c != '\n' && c != '\r' && c != '\f') {
                return false;
            }
        }
        return true;
    }

    static final class JsSyntaxException extends RuntimeException {
        JsSyntaxException(String message) {
            super(message);
        }
    }

    private enum TokenKind {
        IDENT,
        NUMBER,
        STRING,
        TEMPLATE,
        REGEX,
        PUNCT
    }

    private record Token(TokenKind kind, String text) {}

    /**
     * Tokenizes JavaScript source (handling strings, comments, regex literals, and
     * nested template expressions {@code `${...}`}), validates delimiter & declaration
     * structure, and returns {@code true} if module-only syntax is detected.
     */
    static boolean analyzeClassicScript(String src) {
        List<Token> tokens = tokenize(src);
        if (tokens.isEmpty()) {
            return false;
        }
        validateBasicSyntaxAndBrackets(tokens);
        return detectModuleConstructs(tokens);
    }

    private static List<Token> tokenize(String s) {
        List<Token> out = new ArrayList<>();
        int n = s.length();
        int i = 0;
        if (n >= 2 && s.charAt(0) == '#' && s.charAt(1) == '!') {
            while (i < n && s.charAt(i) != '\n' && s.charAt(i) != '\r') {
                i++;
            }
        }

        // Stack of brace depths inside template `${ ... }`: when >0 on top, matching `}` resumes template scanning.
        Deque<Integer> templateBraceStack = new ArrayDeque<>();

        while (i < n) {
            char c = s.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            // Comments
            if (c == '/' && i + 1 < n && s.charAt(i + 1) == '/') {
                i += 2;
                while (i < n && s.charAt(i) != '\n' && s.charAt(i) != '\r') {
                    i++;
                }
                continue;
            }
            if (c == '/' && i + 1 < n && s.charAt(i + 1) == '*') {
                i += 2;
                int close = s.indexOf("*/", i);
                if (close < 0) {
                    throw new JsSyntaxException("unterminated block comment");
                }
                i = close + 2;
                continue;
            }

            // Single or double quoted string
            if (c == '\'' || c == '"') {
                char quote = c;
                i++;
                while (i < n) {
                    char ch = s.charAt(i);
                    if (ch == '\\') {
                        if (i + 1 >= n) {
                            throw new JsSyntaxException("unterminated string escape");
                        }
                        i += 2;
                        continue;
                    }
                    if (ch == '\n' || ch == '\r') {
                        throw new JsSyntaxException("unterminated string literal");
                    }
                    if (ch == quote) {
                        i++;
                        quote = 0;
                        break;
                    }
                    i++;
                }
                if (quote != 0) {
                    throw new JsSyntaxException("unterminated string literal");
                }
                out.add(new Token(TokenKind.STRING, "\"\""));
                continue;
            }

            // Template literal
            if (c == '`') {
                i = scanTemplateTail(s, i + 1, out, templateBraceStack);
                continue;
            }

            // Closing brace that may finish `${ ... }` inside a template literal
            if (c == '}' && !templateBraceStack.isEmpty() && templateBraceStack.peek() == 0) {
                templateBraceStack.pop();
                out.add(new Token(TokenKind.PUNCT, ")"));
                i = scanTemplateTail(s, i + 1, out, templateBraceStack);
                continue;
            }

            if (c == '{' && !templateBraceStack.isEmpty()) {
                templateBraceStack.push(templateBraceStack.pop() + 1);
                out.add(new Token(TokenKind.PUNCT, "{"));
                i++;
                continue;
            }
            if (c == '}' && !templateBraceStack.isEmpty()) {
                templateBraceStack.push(templateBraceStack.pop() - 1);
                out.add(new Token(TokenKind.PUNCT, "}"));
                i++;
                continue;
            }

            // Regex literal vs division operator
            if (c == '/' && expectsRegex(out)) {
                i++;
                boolean inClass = false;
                boolean closed = false;
                while (i < n) {
                    char ch = s.charAt(i);
                    if (ch == '\\') {
                        if (i + 1 >= n || s.charAt(i + 1) == '\n' || s.charAt(i + 1) == '\r') {
                            throw new JsSyntaxException("unterminated regular expression");
                        }
                        i += 2;
                        continue;
                    }
                    if (ch == '\n' || ch == '\r') {
                        throw new JsSyntaxException("unterminated regular expression");
                    }
                    if (ch == '[') {
                        inClass = true;
                    } else if (ch == ']' && inClass) {
                        inClass = false;
                    } else if (ch == '/' && !inClass) {
                        i++;
                        closed = true;
                        break;
                    }
                    i++;
                }
                if (!closed) {
                    throw new JsSyntaxException("unterminated regular expression");
                }
                while (i < n && Character.isJavaIdentifierPart(s.charAt(i))) {
                    i++;
                }
                out.add(new Token(TokenKind.REGEX, "/r/"));
                continue;
            }

            // Numbers
            if ((c >= '0' && c <= '9') || (c == '.' && i + 1 < n && s.charAt(i + 1) >= '0' && s.charAt(i + 1) <= '9')) {
                int start = i;
                i++;
                while (i < n && (Character.isLetterOrDigit(s.charAt(i)) || s.charAt(i) == '.' || s.charAt(i) == '_')) {
                    if ((s.charAt(i) == 'e' || s.charAt(i) == 'E')
                            && i + 1 < n
                            && (s.charAt(i + 1) == '+' || s.charAt(i + 1) == '-')) {
                        i += 2;
                        continue;
                    }
                    i++;
                }
                out.add(new Token(TokenKind.NUMBER, s.substring(start, i)));
                continue;
            }

            // Identifiers / Keywords (including private `#ident`)
            if (isJsIdentStart(c) || (c == '#' && i + 1 < n && isJsIdentStart(s.charAt(i + 1)))) {
                int start = i;
                i++;
                while (i < n && isJsIdentPart(s.charAt(i))) {
                    i++;
                }
                out.add(new Token(TokenKind.IDENT, s.substring(start, i)));
                continue;
            }

            // Multi-char punctuators
            String punct = readPunctuator(s, i);
            if (punct == null) {
                throw new JsSyntaxException("unexpected character '" + c + "'");
            }
            out.add(new Token(TokenKind.PUNCT, punct));
            i += punct.length();
        }

        if (!templateBraceStack.isEmpty()) {
            throw new JsSyntaxException("unterminated template expression");
        }
        return out;
    }

    private static int scanTemplateTail(
            String s, int index, List<Token> out, Deque<Integer> templateBraceStack) {
        int n = s.length();
        int i = index;
        while (i < n) {
            char ch = s.charAt(i);
            if (ch == '\\') {
                if (i + 1 >= n) {
                    throw new JsSyntaxException("unterminated template literal");
                }
                i += 2;
                continue;
            }
            if (ch == '`') {
                out.add(new Token(TokenKind.TEMPLATE, "``"));
                return i + 1;
            }
            if (ch == '$' && i + 1 < n && s.charAt(i + 1) == '{') {
                // Represent `...${ expr }...` as synthetic `( expr )` around the expression so bracket balance holds.
                out.add(new Token(TokenKind.TEMPLATE, "`$`"));
                out.add(new Token(TokenKind.PUNCT, "+"));
                out.add(new Token(TokenKind.PUNCT, "("));
                templateBraceStack.push(0);
                return i + 2;
            }
            i++;
        }
        throw new JsSyntaxException("unterminated template literal");
    }

    private static boolean expectsRegex(List<Token> tokens) {
        if (tokens.isEmpty()) {
            return true;
        }
        Token prev = tokens.getLast();
        if (prev.kind() == TokenKind.IDENT) {
            return REGEX_PRECEDING_KEYWORDS.contains(prev.text());
        }
        if (prev.kind() == TokenKind.PUNCT) {
            String p = prev.text();
            return !")".equals(p) && !"]".equals(p) && !"++".equals(p) && !"--".equals(p);
        }
        return false;
    }

    private static boolean isJsIdentStart(char c) {
        return c == '$' || c == '_' || Character.isLetter(c);
    }

    private static boolean isJsIdentPart(char c) {
        return c == '$' || c == '_' || Character.isLetterOrDigit(c);
    }

    private static String readPunctuator(String s, int i) {
        int rem = s.length() - i;
        if (rem >= 4 && s.startsWith(">>>=", i)) {
            return ">>>=";
        }
        if (rem >= 3) {
            String t3 = s.substring(i, i + 3);
            switch (t3) {
                case "===", "!==", ">>>", "<<=", ">>=", "**=", "&&=", "||=", "??=", "...":
                    return t3;
                default:
                    break;
            }
        }
        if (rem >= 2) {
            String t2 = s.substring(i, i + 2);
            switch (t2) {
                case "=>", "==", "!=", "<=", ">=", "++", "--", "<<", ">>", "&&", "||", "??",
                        "?.", "**", "+=", "-=", "*=", "/=", "%=", "&=", "|=", "^=":
                    return t2;
                default:
                    break;
            }
        }
        char c = s.charAt(i);
        return switch (c) {
            case '(', ')', '[', ']', '{', '}', '.', ',', ';', ':', '?', '=', '!', '~',
                    '+', '-', '*', '/', '%', '&', '|', '^', '<', '>' -> String.valueOf(c);
            default -> null;
        };
    }

    private static void validateBasicSyntaxAndBrackets(List<Token> tokens) {
        Deque<String> brackets = new ArrayDeque<>();
        int size = tokens.size();

        for (int i = 0; i < size; i++) {
            Token tok = tokens.get(i);
            Token prev = i > 0 ? tokens.get(i - 1) : null;
            Token next = i + 1 < size ? tokens.get(i + 1) : null;

            if (tok.kind() == TokenKind.PUNCT) {
                switch (tok.text()) {
                    case "(", "[", "{" -> brackets.push(tok.text());
                    case ")" -> {
                        if (!"(".equals(brackets.poll())) {
                            throw new JsSyntaxException("unmatched ')'");
                        }
                    }
                    case "]" -> {
                        if (!"[".equals(brackets.poll())) {
                            throw new JsSyntaxException("unmatched ']'");
                        }
                    }
                    case "}" -> {
                        if (!"{".equals(brackets.poll())) {
                            throw new JsSyntaxException("unmatched '}'");
                        }
                    }
                    case "=" -> {
                        if (prev == null || next == null) {
                            throw new JsSyntaxException("unexpected '='");
                        }
                        if (prev.kind() == TokenKind.PUNCT
                                && !"]".equals(prev.text())
                                && !"}" .equals(prev.text())
                                && !")".equals(prev.text())) {
                            throw new JsSyntaxException("invalid assignment target before '='");
                        }
                    }
                    default -> {
                        if (BINARY_ONLY_OPS.contains(tok.text())) {
                            if (prev == null || next == null) {
                                throw new JsSyntaxException("unexpected operator '" + tok.text() + "'");
                            }
                        }
                    }
                }
            } else if (tok.kind() == TokenKind.IDENT) {
                boolean isMemberProp = prev != null && (".".equals(prev.text()) || "?.".equals(prev.text()));
                boolean isObjectKey = next != null && (":".equals(next.text()) || "(".equals(next.text()));
                if (!isMemberProp && !isObjectKey) {
                    if ("const".equals(tok.text()) || ("var".equals(tok.text()))) {
                        if (next == null
                                || !(next.kind() == TokenKind.IDENT
                                        || "{".equals(next.text())
                                        || "[".equals(next.text()))) {
                            throw new JsSyntaxException("expected binding identifier or pattern after " + tok.text());
                        }
                    } else if ("let".equals(tok.text())) {
                        // `let` as declaration keyword requires binding target (not `=`).
                        if (next != null && "=".equals(next.text())) {
                            throw new JsSyntaxException("unexpected '=' after let");
                        }
                    }
                }
            }
        }

        if (!brackets.isEmpty()) {
            throw new JsSyntaxException("unclosed '" + brackets.peek() + "'");
        }
    }

    private enum BraceKind {
        FUNCTION_BODY,
        CLASS_BODY,
        OBJECT_LITERAL,
        CONTROL_BLOCK
    }

    private record ArrowExprScope(int bracketDepth) {}

    private static boolean detectModuleConstructs(List<Token> tokens) {
        int n = tokens.size();
        // Match matching bracket indices in O(n) so we can jump/inspect param lists & blocks cleanly.
        int[] matchingClose = computeMatchingBrackets(tokens);

        int functionDepth = 0;
        int bracketDepth = 0;
        Deque<BraceKind> braceStack = new ArrayDeque<>();
        Deque<ArrowExprScope> conciseArrows = new ArrayDeque<>();
        // Indices where `functionDepth` changes (+1 or -1).
        int[] depthDeltaBefore = new int[n + 1];
        int[] depthDeltaAfter = new int[n + 1];

        // Pre-mark `function` declarations/expressions: `function [*] [name] (params) { body }`
        // and class/object methods: `[modifiers] (name | [computed]) (params) { body }`
        markFunctionsAndMethods(tokens, matchingClose, depthDeltaBefore, depthDeltaAfter);

        for (int i = 0; i < n; i++) {
            functionDepth += depthDeltaBefore[i];
            Token tok = tokens.get(i);
            Token prev = i > 0 ? tokens.get(i - 1) : null;
            Token next = i + 1 < n ? tokens.get(i + 1) : null;

            // Concise arrow expression body ends on `;`, or on `,` / `)` / `]` / `}` at outer depth.
            while (!conciseArrows.isEmpty()) {
                int targetDepth = conciseArrows.peek().bracketDepth();
                if (bracketDepth == targetDepth
                        && tok.kind() == TokenKind.PUNCT
                        && (";".equals(tok.text())
                                || ",".equals(tok.text())
                                || ")".equals(tok.text())
                                || "]".equals(tok.text())
                                || "}".equals(tok.text()))) {
                    conciseArrows.pop();
                    functionDepth--;
                } else {
                    break;
                }
            }

            if (tok.kind() == TokenKind.IDENT) {
                boolean afterDot = prev != null && (".".equals(prev.text()) || "?.".equals(prev.text()));
                boolean beforeColon = next != null && ":".equals(next.text())
                        && prev != null && ("{".equals(prev.text()) || ",".equals(prev.text()));

                if (!afterDot && !beforeColon) {
                    switch (tok.text()) {
                        case "import" -> {
                            // `import.meta` is module-only at EVERY depth.
                            if (next != null && ".".equals(next.text())
                                    && i + 2 < n && "meta".equals(tokens.get(i + 2).text())) {
                                return true;
                            }
                            // Dynamic `import(...)` is valid in classic scripts; anything else is static import.
                            if (next == null || !"(".equals(next.text())) {
                                return true;
                            }
                        }
                        case "export" -> {
                            boolean methodNamedExport = next != null && "(".equals(next.text())
                                    && !braceStack.isEmpty()
                                    && (braceStack.peek() == BraceKind.CLASS_BODY
                                            || braceStack.peek() == BraceKind.OBJECT_LITERAL);
                            if (!methodNamedExport) {
                                return true;
                            }
                        }
                        case "await" -> {
                            if (functionDepth == 0) {
                                return true;
                            }
                        }
                        default -> {}
                    }
                }
            }

            if (tok.kind() == TokenKind.PUNCT) {
                switch (tok.text()) {
                    case "{" -> {
                        bracketDepth++;
                        braceStack.push(classifyOpenBrace(tokens, i));
                    }
                    case "}" -> {
                        bracketDepth--;
                        if (!braceStack.isEmpty()) {
                            braceStack.pop();
                        }
                    }
                    case "(", "[" -> bracketDepth++;
                    case ")", "]" -> bracketDepth--;
                    case "=>" -> {
                        if (next != null && "{".equals(next.text())) {
                            int closeBrace = matchingClose[i + 1];
                            if (closeBrace > i + 1) {
                                depthDeltaBefore[i + 1] += 1;
                                depthDeltaAfter[closeBrace] -= 1;
                            }
                        } else {
                            functionDepth++;
                            conciseArrows.push(new ArrowExprScope(bracketDepth));
                        }
                    }
                    default -> {}
                }
            }

            functionDepth += depthDeltaAfter[i];
        }
        return false;
    }

    private static int[] computeMatchingBrackets(List<Token> tokens) {
        int n = tokens.size();
        int[] match = new int[n];
        for (int i = 0; i < n; i++) {
            match[i] = -1;
        }
        Deque<Integer> stack = new ArrayDeque<>();
        for (int i = 0; i < n; i++) {
            Token t = tokens.get(i);
            if (t.kind() != TokenKind.PUNCT) {
                continue;
            }
            switch (t.text()) {
                case "(", "[", "{" -> stack.push(i);
                case ")", "]", "}" -> {
                    Integer open = stack.poll();
                    if (open != null) {
                        match[open] = i;
                        match[i] = open;
                    }
                }
                default -> {}
            }
        }
        return match;
    }

    private static void markFunctionsAndMethods(
            List<Token> tokens, int[] matchingClose, int[] depthDeltaBefore, int[] depthDeltaAfter) {
        int n = tokens.size();
        Deque<BraceKind> braces = new ArrayDeque<>();

        for (int i = 0; i < n; i++) {
            Token tok = tokens.get(i);
            Token prev = i > 0 ? tokens.get(i - 1) : null;

            if (tok.kind() == TokenKind.PUNCT) {
                if ("{".equals(tok.text())) {
                    braces.push(classifyOpenBrace(tokens, i));
                    continue;
                } else if ("}".equals(tok.text())) {
                    if (!braces.isEmpty()) {
                        braces.pop();
                    }
                    continue;
                }
            }

            // 1. `function [*] [name] (params) { body }`
            if (tok.kind() == TokenKind.IDENT
                    && "function".equals(tok.text())
                    && (prev == null || (!".".equals(prev.text()) && !"?.".equals(prev.text())))) {
                int cursor = i + 1;
                if (cursor < n && "*".equals(tokens.get(cursor).text())) {
                    cursor++;
                }
                if (cursor < n && tokens.get(cursor).kind() == TokenKind.IDENT) {
                    cursor++;
                }
                if (cursor < n && "(".equals(tokens.get(cursor).text())) {
                    int closeParen = matchingClose[cursor];
                    if (closeParen > cursor && closeParen + 1 < n && "{".equals(tokens.get(closeParen + 1).text())) {
                        int closeBrace = matchingClose[closeParen + 1];
                        if (closeBrace > closeParen + 1) {
                            depthDeltaBefore[cursor] += 1;
                            depthDeltaAfter[closeBrace] -= 1;
                        }
                    }
                }
                continue;
            }

            // 2. Class or Object literal method: `[modifiers] [*] (name | [computed]) (params) { body }`
            // Note: `depthDeltaBefore` starts at `(params)`, NOT before `[computed]`, matching JS spec & Go AST!
            if (!braces.isEmpty()
                    && (braces.peek() == BraceKind.CLASS_BODY || braces.peek() == BraceKind.OBJECT_LITERAL)) {
                boolean atMemberStart = prev != null
                        && ("{".equals(prev.text())
                                || ";".equals(prev.text())
                                || ",".equals(prev.text())
                                || "}".equals(prev.text()));
                if (atMemberStart) {
                    int cursor = i;
                    while (cursor < n
                            && ((tokens.get(cursor).kind() == TokenKind.IDENT
                                            && METHOD_MODIFIERS.contains(tokens.get(cursor).text()))
                                    || "*".equals(tokens.get(cursor).text()))) {
                        // Don't consume `get`/`set`/`async`/`static` if immediately followed by `(` (the method IS named get/set/async)
                        if (cursor + 1 < n && "(".equals(tokens.get(cursor + 1).text())) {
                            break;
                        }
                        cursor++;
                    }
                    int keyEnd = -1;
                    if (cursor < n) {
                        Token keyTok = tokens.get(cursor);
                        if ("[".equals(keyTok.text())) {
                            int closeBracket = matchingClose[cursor];
                            if (closeBracket > cursor) {
                                keyEnd = closeBracket;
                            }
                        } else if (keyTok.kind() == TokenKind.IDENT
                                || keyTok.kind() == TokenKind.STRING
                                || keyTok.kind() == TokenKind.NUMBER) {
                            if (!(keyTok.kind() == TokenKind.IDENT && CONTROL_KEYWORDS.contains(keyTok.text()))) {
                                keyEnd = cursor;
                            }
                        }
                    }
                    if (keyEnd >= 0 && keyEnd + 1 < n && "(".equals(tokens.get(keyEnd + 1).text())) {
                        int openParen = keyEnd + 1;
                        int closeParen = matchingClose[openParen];
                        if (closeParen > openParen
                                && closeParen + 1 < n
                                && "{".equals(tokens.get(closeParen + 1).text())) {
                            int closeBrace = matchingClose[closeParen + 1];
                            if (closeBrace > closeParen + 1) {
                                depthDeltaBefore[openParen] += 1;
                                depthDeltaAfter[closeBrace] -= 1;
                            }
                        }
                    }
                }
            }
        }
    }

    private static BraceKind classifyOpenBrace(List<Token> tokens, int braceIdx) {
        if (braceIdx == 0) {
            return BraceKind.CONTROL_BLOCK;
        }
        Token prev = tokens.get(braceIdx - 1);
        if ("=>".equals(prev.text())) {
            return BraceKind.FUNCTION_BODY;
        }
        // Check if this `{` opens a `class` body: scan back to matching `class` keyword without crossing `;` or `{` or `}`
        for (int j = braceIdx - 1; j >= 0; j--) {
            Token t = tokens.get(j);
            if (t.kind() == TokenKind.PUNCT && (";".equals(t.text()) || "{".equals(t.text()) || "}".equals(t.text()))) {
                break;
            }
            if (t.kind() == TokenKind.IDENT && "class".equals(t.text())) {
                Token beforeClass = j > 0 ? tokens.get(j - 1) : null;
                if (beforeClass == null || (!".".equals(beforeClass.text()) && !"?.".equals(beforeClass.text()))) {
                    return BraceKind.CLASS_BODY;
                }
            }
        }
        if (")".equals(prev.text())) {
            return BraceKind.FUNCTION_BODY;
        }
        if (prev.kind() == TokenKind.IDENT) {
            return switch (prev.text()) {
                case "return", "yield", "await", "throw", "case", "of", "in", "delete", "void", "typeof" ->
                        BraceKind.OBJECT_LITERAL;
                default -> BraceKind.CONTROL_BLOCK;
            };
        }
        if (prev.kind() == TokenKind.PUNCT) {
            return switch (prev.text()) {
                case "=", "(", "[", ",", ":", "?", "&&", "||", "??", "+", "-" -> BraceKind.OBJECT_LITERAL;
                default -> BraceKind.CONTROL_BLOCK;
            };
        }
        return BraceKind.CONTROL_BLOCK;
    }
}
