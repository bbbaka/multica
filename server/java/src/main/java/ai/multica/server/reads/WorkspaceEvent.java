package ai.multica.server.reads;

import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Mirrors the Go workspace event envelope. A private recipient must never be broadcast. */
public record WorkspaceEvent(String type, UUID workspaceId, String actorType, UUID actorId,
                             Map<String, Object> payload, UUID memberPrivateUserId) {
    public WorkspaceEvent(UUID workspaceId, String type, String actorType, UUID actorId, Map<String, Object> payload) {
        this(type, workspaceId, actorType, actorId, payload, null);
    }
    public static void publish(ApplicationEventPublisher publisher, ReadContext context, String type,
                        Map<String, Object> payload, UUID recipient) {
        publish(publisher, new WorkspaceEvent(type, context.workspaceId(), "member", context.userId(), payload, recipient));
    }

    public static void publish(ApplicationEventPublisher publisher, WorkspaceEvent event) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            publisher.publishEvent(event);
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                publisher.publishEvent(event);
            }
        });
    }
}
