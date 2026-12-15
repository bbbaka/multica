package ai.multica.server.tasks;

import java.util.List;

/** Outcome of rerunning an issue or task (HTTP 202 Accepted semantics). */
public record RerunTaskResult(TaskRecord task, List<TaskRecord> clearedPendingTasks, boolean fresh) {
    public int httpStatus() {
        return 202;
    }
}
