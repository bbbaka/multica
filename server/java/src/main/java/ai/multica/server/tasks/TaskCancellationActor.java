package ai.multica.server.tasks;

import java.util.UUID;

/** Point-in-time identity stamped onto a cancelled task when an actor explicitly stops it. */
public record TaskCancellationActor(String type, UUID id, String name) {
    public static final TaskCancellationActor SYSTEM = new TaskCancellationActor("system", null, null);

    public boolean isUserInitiated() {
        return "member".equals(type) || "agent".equals(type);
    }

    public String normalizedType() {
        return isUserInitiated() ? type : "system";
    }

    public UUID normalizedId() {
        return isUserInitiated() ? id : null;
    }

    public String normalizedName() {
        if (!isUserInitiated() || name == null || name.isBlank()) {
            return null;
        }
        return name.strip();
    }
}
