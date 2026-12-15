package ai.multica.server.crypto;

/**
 * Thrown when sealing is requested directly on a keyring or codec that currently has no loaded key.
 */
public final class NoKeyException extends DataKeyException {
    public NoKeyException() {
        super("datakey: no data key is available");
    }
}
