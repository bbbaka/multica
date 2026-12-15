package ai.multica.server.plugins;

/**
 * Domain exception carrying a {@link PluginErrorKind}, user-facing message,
 * and an optional explicit problem code override.
 */
public final class PluginException extends RuntimeException {
    private final PluginErrorKind kind;
    private final String userMessage;
    private final String codeOverride;

    public PluginException(PluginErrorKind kind, String userMessage) {
        this(kind, userMessage, null, null);
    }

    public PluginException(PluginErrorKind kind, String userMessage, Throwable cause) {
        this(kind, userMessage, null, cause);
    }

    public PluginException(PluginErrorKind kind, String codeOverride, String userMessage) {
        this(kind, userMessage, codeOverride, null);
    }

    public PluginException(PluginErrorKind kind, String userMessage, String codeOverride, Throwable cause) {
        super(cause == null ? userMessage : userMessage + ": " + cause.getMessage(), cause);
        this.kind = kind == null ? PluginErrorKind.UNAVAILABLE : kind;
        this.userMessage = userMessage == null ? "" : userMessage;
        this.codeOverride = codeOverride;
    }

    public PluginErrorKind kind() {
        return kind;
    }

    public String userMessage() {
        return userMessage;
    }

    public String problemCode() {
        return codeOverride != null && !codeOverride.isEmpty() ? codeOverride : kind.problemCode();
    }

    public int httpStatus() {
        return kind.httpStatus();
    }

    public static PluginException invalid(String message) {
        return new PluginException(PluginErrorKind.INVALID, message);
    }

    public static PluginException notFound(String message) {
        return new PluginException(PluginErrorKind.NOT_FOUND, message);
    }

    public static PluginException conflict(String message) {
        return new PluginException(PluginErrorKind.CONFLICT, message);
    }

    public static PluginException forbidden(String message) {
        return new PluginException(PluginErrorKind.FORBIDDEN, message);
    }

    public static PluginException incompatible(String message) {
        return new PluginException(PluginErrorKind.INCOMPATIBLE, message);
    }

    public static PluginException quota(String message) {
        return new PluginException(PluginErrorKind.QUOTA, message);
    }

    public static PluginException unavailable(String message) {
        return new PluginException(PluginErrorKind.UNAVAILABLE, message);
    }

    public static PluginException unavailable(String message, Throwable cause) {
        return new PluginException(PluginErrorKind.UNAVAILABLE, message, cause);
    }
}
