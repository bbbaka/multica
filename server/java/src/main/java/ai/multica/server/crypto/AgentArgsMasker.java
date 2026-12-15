package ai.multica.server.crypto;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * Masks, restores, and detects secret values in agent launch arguments ({@code agent.custom_args}).
 * Port of {@code server/internal/agentsecret/args.go}.
 */
@Component
public final class AgentArgsMasker {
    public static final String ARG_MASK = "****";

    private static final Set<String> SECRET_WORDS = Set.of(
            "key",
            "apikey",
            "token",
            "secret",
            "password",
            "passwd",
            "pwd",
            "credential",
            "credentials",
            "auth",
            "authorization",
            "bearer",
            "cookie",
            "pat");

    private static final String[] SECRET_SUFFIXES = {"apikey", "token", "secret", "password"};
    private static final String[] NON_SECRET_PREFIXES = {"/", "./", "../", "~/", "$"};

    private static final Pattern ENV_VAR_NAME = Pattern.compile("\\A[A-Z][A-Z0-9_]*\\z");

    private static final List<Pattern> SECRET_VALUE_PATTERNS = List.of(
            Pattern.compile("\\Ask-[A-Za-z0-9_\\-]{16,}"),
            Pattern.compile("\\A(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}"),
            Pattern.compile("\\Agithub_pat_[A-Za-z0-9_]{20,}"),
            Pattern.compile("\\Aglpat-[A-Za-z0-9_\\-]{16,}"),
            Pattern.compile("\\Axox[abposr]-[A-Za-z0-9\\-]{10,}"),
            Pattern.compile("\\Axapp-[A-Za-z0-9\\-]{10,}"),
            Pattern.compile("\\A(AKIA|ASIA)[A-Z0-9]{16}\\z"),
            Pattern.compile("\\AAIza[0-9A-Za-z_\\-]{35}\\z"),
            Pattern.compile("\\Aya29\\.[0-9A-Za-z_\\-]{20,}"),
            Pattern.compile("\\AeyJ[A-Za-z0-9_\\-]{10,}\\.[A-Za-z0-9_\\-]{10,}\\.[A-Za-z0-9_\\-]{10,}"),
            Pattern.compile("\\Amul_[A-Za-z0-9]{20,}"));

    /**
     * Result of {@link #maskArgs(List)}, containing the masked argument list and whether any element changed.
     */
    public record MaskResult(List<String> args, boolean changed) {}

    public AgentArgsMasker() {}

    /**
     * Returns {@code args} with credential values replaced by {@link #ARG_MASK} ({@code "****"}),
     * along with {@code changed == true} if at least one argument was masked.
     */
    public static MaskResult maskArgs(List<String> args) {
        if (args == null || args.isEmpty()) {
            return new MaskResult(List.of(), false);
        }
        List<String> out = new ArrayList<>(args.size());
        boolean changed = false;
        boolean maskNext = false;

        for (String rawArg : args) {
            String arg = rawArg == null ? "" : rawArg;
            if (maskNext) {
                maskNext = false;
                if (!arg.startsWith("-") && (isNamedSecretValue(arg) || isSecretValue(arg))) {
                    out.add(ARG_MASK);
                    changed = true;
                    continue;
                }
            }
            int eq = arg.indexOf('=');
            if (eq > 0) {
                String name = arg.substring(0, eq);
                String value = arg.substring(eq + 1);
                if (!ARG_MASK.equals(value)
                        && ((isSecretName(name) && isNamedSecretValue(value)) || isSecretValue(value))) {
                    out.add(name + "=" + ARG_MASK);
                    changed = true;
                } else {
                    out.add(arg);
                }
                continue;
            }
            if (arg.startsWith("-")) {
                maskNext = isSecretName(arg);
                out.add(arg);
                continue;
            }
            if (!ARG_MASK.equals(arg) && isSecretValue(arg)) {
                out.add(ARG_MASK);
                changed = true;
            } else {
                out.add(arg);
            }
        }
        return new MaskResult(List.copyOf(out), changed);
    }

    /**
     * Restores round-tripped {@link #ARG_MASK} placeholders in {@code incoming} from {@code stored}
     * in order, requiring bare {@code "****"} tokens to appear after the same preceding token as in {@code stored}.
     */
    public static List<String> restoreMaskedArgs(List<String> incoming, List<String> stored) {
        if (incoming == null) {
            return List.of();
        }
        if (stored == null || stored.isEmpty()) {
            return List.copyOf(incoming);
        }
        MaskResult maskedResult = maskArgs(stored);
        if (!maskedResult.changed()) {
            return List.copyOf(incoming);
        }
        List<String> masked = maskedResult.args();
        boolean[] used = new boolean[stored.size()];
        List<String> out = new ArrayList<>(incoming.size());

        for (int i = 0; i < incoming.size(); i++) {
            String arg = incoming.get(i) == null ? "" : incoming.get(i);
            String resolved = arg;
            if (arg.contains(ARG_MASK)) {
                for (int j = 0; j < stored.size(); j++) {
                    String storedArg = stored.get(j) == null ? "" : stored.get(j);
                    String maskedArg = masked.get(j);
                    if (used[j] || Objects.equals(maskedArg, storedArg) || !Objects.equals(maskedArg, arg)) {
                        continue;
                    }
                    if (ARG_MASK.equals(arg) && !sameMaskContext(incoming, i, masked, j)) {
                        continue;
                    }
                    resolved = storedArg;
                    used[j] = true;
                    break;
                }
            }
            out.add(resolved);
        }
        return List.copyOf(out);
    }

    /**
     * Reports whether {@code args} still carries {@link #ARG_MASK} as a bare token or assignment value.
     */
    public static boolean hasMaskedValue(List<String> args) {
        if (args == null || args.isEmpty()) {
            return false;
        }
        for (String arg : args) {
            if (arg == null) {
                continue;
            }
            if (ARG_MASK.equals(arg)) {
                return true;
            }
            int eq = arg.indexOf('=');
            if (eq > 0 && ARG_MASK.equals(arg.substring(eq + 1))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the index of the first argument containing a credential, or {@code -1} if none.
     */
    public static int firstSecretArg(List<String> args) {
        if (args == null || args.isEmpty()) {
            return -1;
        }
        MaskResult result = maskArgs(args);
        if (!result.changed()) {
            return -1;
        }
        List<String> masked = result.args();
        for (int i = 0; i < args.size(); i++) {
            String orig = args.get(i) == null ? "" : args.get(i);
            if (!Objects.equals(masked.get(i), orig)) {
                return i;
            }
        }
        return -1;
    }

    static boolean isSecretName(String rawName) {
        if (rawName == null) {
            return false;
        }
        int start = 0;
        while (start < rawName.length() && rawName.charAt(start) == '-') {
            start++;
        }
        if (start >= rawName.length()) {
            return false;
        }
        String name = rawName.substring(start).toLowerCase(Locale.ROOT);
        for (String word : name.split("[-_.]")) {
            if (word.isEmpty()) {
                continue;
            }
            if (SECRET_WORDS.contains(word)) {
                return true;
            }
            for (String suffix : SECRET_SUFFIXES) {
                if (word.endsWith(suffix)) {
                    return true;
                }
            }
        }
        return false;
    }

    static boolean isSecretValue(String rawValue) {
        String value = trimQuotesAndSpace(rawValue);
        if (value.isEmpty()) {
            return false;
        }
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.startsWith("bearer ") || lower.startsWith("basic ") || lower.contains("authorization:")) {
            return true;
        }
        for (Pattern pattern : SECRET_VALUE_PATTERNS) {
            if (pattern.matcher(value).find()) {
                return true;
            }
        }
        return false;
    }

    static boolean isNamedSecretValue(String rawValue) {
        String value = trimQuotesAndSpace(rawValue);
        if (value.getBytes(StandardCharsets.UTF_8).length < 8
                || ARG_MASK.equals(value)
                || ENV_VAR_NAME.matcher(value).matches()) {
            return false;
        }
        for (String prefix : NON_SECRET_PREFIXES) {
            if (value.startsWith(prefix)) {
                return false;
            }
        }
        return true;
    }

    private static String trimQuotesAndSpace(String raw) {
        if (raw == null) {
            return "";
        }
        String s = raw.strip();
        int start = 0;
        int end = s.length();
        while (start < end && (s.charAt(start) == '"' || s.charAt(start) == '\'')) {
            start++;
        }
        while (end > start && (s.charAt(end - 1) == '"' || s.charAt(end - 1) == '\'')) {
            end--;
        }
        return s.substring(start, end);
    }

    private static boolean sameMaskContext(List<String> incoming, int i, List<String> masked, int j) {
        if (i == 0 || j == 0) {
            return i == 0 && j == 0;
        }
        String prevIncoming = incoming.get(i - 1) == null ? "" : incoming.get(i - 1);
        return Objects.equals(prevIncoming, masked.get(j - 1));
    }
}
