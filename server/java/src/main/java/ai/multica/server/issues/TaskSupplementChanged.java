package ai.multica.server.issues;

import java.util.UUID;

/** A receipt affects the entire cached comment, which may steer more than one agent. */
public record TaskSupplementChanged(UUID workspaceId, UUID commentId) {}
