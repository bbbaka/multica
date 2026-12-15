package ai.multica.server.channels.delivery;

import java.util.UUID;

/** Published inside the terminal task transaction, before the after-commit notification. */
public record ChannelReplyPending(UUID workspace, UUID task) {}
