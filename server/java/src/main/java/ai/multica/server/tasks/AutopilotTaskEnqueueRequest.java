package ai.multica.server.tasks;

import java.util.UUID;

/** Parameters for enqueueing a {@code run_only} autopilot task and advancing {@code autopilot_run} to running. */
public record AutopilotTaskEnqueueRequest(
        UUID workspaceId,
        UUID autopilotId,
        UUID autopilotRunId,
        UUID triggerId,
        UUID agentId,
        UUID actorUserId,
        String autopilotTitle) {}
