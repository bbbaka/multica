package ai.multica.server.workspaces;

import java.util.Collection;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;

/** A user's daemon needs a fresh workspace list, even if it has no runtime in the changed workspace. */
public record DaemonWorkspacesChanged(UUID userId) {
    static void publish(ApplicationEventPublisher events, Collection<UUID> users) {
        users.stream().filter(Objects::nonNull).distinct()
                .forEach(user -> events.publishEvent(new DaemonWorkspacesChanged(user)));
    }
}
