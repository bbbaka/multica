package ai.multica.server.channels;

import java.time.Duration;
import java.util.Set;
import java.util.UUID;

/**
 * Sends to the immutable route captured when the task was enqueued. A nonempty placeholder ID
 * updates that provider message. Callers own delivery leases and persist the returned message ID.
 */
public interface ChannelTextSender {
    default boolean ownsConnection(UUID installationId) { return true; }

    default Set<UUID> ownedWecomInstallations() { return Set.of(); }

    String send(UUID taskId, String body, String placeholderId) throws DeliveryException, InterruptedException;

    default String sendAttachment(UUID taskId, UUID attachmentId, String filename, String contentType)
            throws DeliveryException, InterruptedException {
        throw new DeliveryException(Kind.REJECTED);
    }

    enum Kind {
        /** The provider rejected this attempt but supports retry, for example after rate limiting. */
        RETRY,
        /** No delivery is possible, or the route is no longer authorized. */
        REJECTED,
        /** The result is ambiguous. Retrying a new send could duplicate the message. */
        UNKNOWN,
        /** A different worker owns the connection that must deliver this reply. */
        NOT_OWNER
    }

    final class DeliveryException extends Exception {
        private final Kind kind;
        private final Duration retryAfter;

        public DeliveryException(Kind kind, Duration retryAfter) {
            super(kind.name());
            this.kind = kind;
            this.retryAfter = retryAfter == null ? Duration.ZERO : retryAfter;
        }

        public DeliveryException(Kind kind) {
            this(kind, Duration.ZERO);
        }

        public Kind kind() {
            return kind;
        }

        public Duration retryAfter() {
            return retryAfter;
        }
    }
}
