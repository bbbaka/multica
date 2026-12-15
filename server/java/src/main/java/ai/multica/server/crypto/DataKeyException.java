package ai.multica.server.crypto;

/**
 * Base runtime exception for data-key and agent-secret cryptographic failures.
 * Subclasses never carry raw plaintext or ciphertext bytes in their messages.
 */
public class DataKeyException extends RuntimeException {
    public DataKeyException(String message) {
        super(message);
    }

    public DataKeyException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Reports whether the failure is transient because a required data key is not loaded yet.
     */
    public boolean isRetryable() {
        return false;
    }
}
