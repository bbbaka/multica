package ai.multica.server.tasks;

import java.util.UUID;

/**
 * Decouples task queue mutations from the daemon WebSocket session hub so daemon notifications
 * fire post-commit without introducing a circular package dependency.
 */
public interface TaskWakeupBroadcaster {
    void notifyTaskAvailable(UUID runtimeId, UUID agentId, UUID taskId);

    void notifyTaskSupplementAvailable(UUID runtimeId, UUID taskId);

    void notifyRuntimeMayHaveWork(UUID runtimeId);

    void notifyTaskTerminal(UUID runtimeId, UUID agentId, UUID taskId);
}
