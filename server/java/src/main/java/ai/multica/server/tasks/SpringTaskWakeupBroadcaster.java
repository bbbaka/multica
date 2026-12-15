package ai.multica.server.tasks;

import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Default Spring event-based {@link TaskWakeupBroadcaster} publishing {@link DaemonWakeupEvent}
 * after transaction commit (or immediately when invoked post-commit).
 */
@Component
public class SpringTaskWakeupBroadcaster implements TaskWakeupBroadcaster {
    private final ApplicationEventPublisher publisher;

    public SpringTaskWakeupBroadcaster(ApplicationEventPublisher publisher) {
        this.publisher = publisher;
    }

    @Override
    public void notifyTaskAvailable(UUID runtimeId, UUID agentId, UUID taskId) {
        if (runtimeId == null) {
            return;
        }
        publishAfterCommit(new DaemonWakeupEvent(runtimeId, agentId, taskId, DaemonWakeupEvent.KIND_TASK_AVAILABLE));
    }

    @Override
    public void notifyTaskSupplementAvailable(UUID runtimeId, UUID taskId) {
        // Even a replay for a task that just stopped running invalidates the poll marker.
        if (taskId != null) {
            publishAfterCommit(new DaemonWakeupEvent(
                    runtimeId, null, taskId, DaemonWakeupEvent.KIND_TASK_SUPPLEMENT_AVAILABLE));
        }
    }

    @Override
    public void notifyRuntimeMayHaveWork(UUID runtimeId) {
        if (runtimeId == null) {
            return;
        }
        publishAfterCommit(new DaemonWakeupEvent(runtimeId, null, null, DaemonWakeupEvent.KIND_RUNTIME_MAY_HAVE_WORK));
    }

    @Override
    public void notifyTaskTerminal(UUID runtimeId, UUID agentId, UUID taskId) {
        if (runtimeId == null || taskId == null) {
            return;
        }
        publishAfterCommit(new DaemonWakeupEvent(runtimeId, agentId, taskId, DaemonWakeupEvent.KIND_TASK_TERMINAL));
    }

    private void publishAfterCommit(DaemonWakeupEvent event) {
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
