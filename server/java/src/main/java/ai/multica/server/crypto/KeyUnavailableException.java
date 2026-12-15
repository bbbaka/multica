package ai.multica.server.crypto;

/**
 * Thrown when a required data key is listed in {@code data_encryption_key} (or newer than any seen key)
 * but has not been unwrapped in this process yet. Transient and retryable.
 */
public final class KeyUnavailableException extends DataKeyException {
    public KeyUnavailableException() {
        super("datakey: data key is not loaded yet");
    }

    public KeyUnavailableException(String message) {
        super(message);
    }

    @Override
    public boolean isRetryable() {
        return true;
    }
}
