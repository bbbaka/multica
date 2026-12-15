package ai.multica.server.tasks;

import java.util.regex.Pattern;

/** Version gates shared with the Go daemon protocol in pkg/agent/version.go. */
public final class DaemonCliVersion {
    public static final String QUICK_CREATE = "0.2.21";
    public static final String QUICK_CREATE_FIELDS = "0.4.3";
    private static final Pattern DEVELOPMENT = Pattern.compile("^v?\\d+\\.\\d+\\.\\d+-\\d+-g[0-9a-fA-F]+");
    private static final Pattern VERSION = Pattern.compile("v?(\\d+)\\.(\\d+)\\.(\\d+)");

    private DaemonCliVersion() {}

    public static boolean atLeast(String detected, String minimum) {
        if (detected == null || detected.isBlank()) {
            return false;
        }
        String current = detected.strip();
        if (DEVELOPMENT.matcher(current).find()) {
            return true;
        }
        var actual = VERSION.matcher(current);
        var floor = VERSION.matcher(minimum);
        if (!actual.find() || !floor.find()) {
            return false;
        }
        try {
            for (int i = 1; i <= 3; i++) {
                int order = Long.compare(Long.parseLong(actual.group(i)), Long.parseLong(floor.group(i)));
                if (order != 0) {
                    return order > 0;
                }
            }
            return true;
        } catch (NumberFormatException ignored) {
            return false;
        }
    }
}
