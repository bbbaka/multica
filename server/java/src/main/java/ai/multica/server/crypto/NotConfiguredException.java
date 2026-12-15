package ai.multica.server.crypto;

/**
 * Thrown when reading or sealing encrypted agent secrets in a process where
 * {@code MULTICA_DATA_KEY_KMS_KEY_ID} is not configured.
 */
public final class NotConfiguredException extends DataKeyException {
    public NotConfiguredException() {
        super("agentsecret: sealed value present but data key encryption is not configured");
    }
}
