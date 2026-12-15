package ai.multica.server.tasks;

import java.util.UUID;

/**
 * Application event notifying connected daemon WebSocket sessions about task queue state changes.
 * Published post-commit after any workspace event for the same transition.
 */
public record DaemonWakeupEvent(UUID runtimeId, UUID agentId, UUID taskId, String kind) {
    public static final String KIND_TASK_AVAILABLE = "task_available";
    public static final String KIND_TASK_SUPPLEMENT_AVAILABLE = "task_supplement_available";
    public static final String KIND_RUNTIME_MAY_HAVE_WORK = "runtime_may_have_work";
    public static final String KIND_TASK_TERMINAL = "task_terminal";
}
