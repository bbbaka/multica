package ai.multica.server.tasks;

import java.util.List;
import java.util.UUID;

/**
 * Optional collaborator that builds and seals per-run Composio MCP overlays before opening
 * the task enqueue write transaction.
 */
@FunctionalInterface
public interface RuntimeOverlaySealer {
    record SealedOverlay(String sealedOverlayJson, String connectedAppsJson) {
        public static final SealedOverlay EMPTY = new SealedOverlay(null, null);
    }

    SealedOverlay buildAndSeal(
            UUID workspaceId,
            UUID originatorUserId,
            UUID agentId,
            UUID agentOwnerId,
            List<String> composioToolkitAllowlist);
}
