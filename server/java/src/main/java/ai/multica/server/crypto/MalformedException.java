package ai.multica.server.crypto;

/**
 * Thrown when a sealed value is truncated, uses an unrecognized format byte,
 * has an invalid zero/negative key ID, or has a malformed envelope.
 */
public final class MalformedException extends DataKeyException {
    public MalformedException() {
        super("datakey: malformed ciphertext");
    }
}
