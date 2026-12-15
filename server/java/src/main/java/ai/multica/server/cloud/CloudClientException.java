package ai.multica.server.cloud;

import java.util.Objects;

/**
 * Unchecked exception classifying {@link CloudClient} configuration and transport failures.
 */
public final class CloudClientException extends RuntimeException {

    public enum Kind {
        DISABLED,
        MISCONFIGURED,
        INVALID_REQUEST,
        TIMEOUT,
        BODY_TOO_LARGE,
        NETWORK
    }

    private final Kind kind;

    public CloudClientException(Kind kind, String message) {
        super(message);
        this.kind = Objects.requireNonNull(kind, "kind must not be null");
    }

    public CloudClientException(Kind kind, String message, Throwable cause) {
        super(message, cause);
        this.kind = Objects.requireNonNull(kind, "kind must not be null");
    }

    public Kind kind() {
        return kind;
    }

    public boolean isDisabled() {
        return kind == Kind.DISABLED;
    }

    public boolean isMisconfigured() {
        return kind == Kind.MISCONFIGURED;
    }

    public boolean isTimeout() {
        return kind == Kind.TIMEOUT;
    }

    public boolean isBodyTooLarge() {
        return kind == Kind.BODY_TOO_LARGE;
    }

    public boolean isNetwork() {
        return kind == Kind.NETWORK;
    }
}
