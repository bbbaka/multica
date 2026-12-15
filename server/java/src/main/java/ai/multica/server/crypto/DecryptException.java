package ai.multica.server.crypto;

/**
 * Thrown when AES-256-GCM authentication fails (wrong key, tampered ciphertext, or mismatched AAD).
 * Never wraps the underlying JCA exception or includes input bytes.
 */
public final class DecryptException extends DataKeyException {
    public DecryptException() {
        super("datakey: ciphertext failed authentication");
    }
}
