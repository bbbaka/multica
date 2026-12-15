package ai.multica.server.crypto;

/**
 * Thrown when a ciphertext names a key ID that does not exist in the append-only key table
 * even though newer key IDs exist. Permanent failure; retrying cannot resolve it.
 */
public final class UnknownKeyException extends DataKeyException {
    public UnknownKeyException() {
        super("datakey: ciphertext uses a key id that is not in the key table");
    }
}
