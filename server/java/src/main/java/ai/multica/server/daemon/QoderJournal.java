package ai.multica.server.daemon;

import static com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility.ANY;

import ai.multica.server.daemon.RuntimeManagementService.QoderStoredSettings;
import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** On-disk format of the Go bridge, encrypted in cloud_agent_connection for managed runs. */
@JsonAutoDetect(fieldVisibility = ANY)
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
@JsonInclude(JsonInclude.Include.NON_EMPTY)
@JsonIgnoreProperties(ignoreUnknown = true)
final class QoderJournal {
    String binding;
    String runtimeId = "";
    List<String> cleanup = new ArrayList<>();
    List<Run> runs = new ArrayList<>();
    Run run;

    @JsonAutoDetect(fieldVisibility = ANY)
    @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonIgnoreProperties(ignoreUnknown = true)
    static final class Run {
        String priorSessionId = "";
        boolean continued;
        Instant deadline;
        Instant submissionDeadline;
        Instant retryAt;
        String agentId = "";
        String page = "";
        String taskId = "";
        String sessionId = "";
        String prompt = "";
        List<ObjectNode> resources = new ArrayList<>();
        List<ObjectNode> files = new ArrayList<>();
        boolean mountFiles;
        int mountedFiles;
        Instant credentialIssuedAt;
        List<ObjectNode> images = new ArrayList<>();
        String phase = "";
        String cursor = "";
        int seq;
        boolean started;
        String output = "";
        String failure = "";
        String outcome = "";
        ObjectNode quickCreate;
        ObjectNode reply;
        Credits credits = new Credits();
        ObjectNode leader;

        // Never write task bearer credentials to the restart journal.
        @JsonIgnore String taskToken = "";

        String taskPath() {
            return "/api/daemon/tasks/" + QoderApi.segment(taskId);
        }

        String sessionPath() {
            return "/sessions/" + QoderApi.segment(sessionId);
        }

        boolean hasPendingFiles() {
            return "final".equals(phase) && "completed".equals(outcome) && reply != null
                    && reply.path("handled").asInt() < reply.path("delivered").size();
        }

        void resetSession() {
            sessionId = priorSessionId = cursor = page = "";
            continued = false;
            mountedFiles = 0;
            credits = new Credits();
            submissionDeadline = null;
            phase = "prepared";
        }

        void reject(String reason) {
            phase = "final";
            outcome = "failed";
            failure = reason;
        }
    }

    @JsonAutoDetect(fieldVisibility = ANY)
    @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonIgnoreProperties(ignoreUnknown = true)
    static final class Credits {
        Long base;
        long spans;
        boolean spansSeen;
        Long session;
        String reportedFor = "";

        static long micros(double credits) {
            return credits > 0 && Double.isFinite(credits) ? Math.round(credits * 1_000_000) : 0;
        }

        void addSpan(double value) {
            spans += micros(value);
            spansSeen = true;
        }

        void total(double value, boolean continued) {
            session = continued && base == null ? null : Math.max(0, micros(value) - (base == null ? 0 : base));
        }
    }

    static QoderJournal read(ObjectMapper json, String raw, UUID workspace, QoderStoredSettings settings) {
        String binding = DaemonRuntimeCatalog.sha256Hex("\n" + workspace + "\n"
                + settings.base_url().replaceFirst("/+$", "") + "\n" + settings.environment_id());
        if (raw.isEmpty()) {
            var fresh = new QoderJournal();
            fresh.binding = binding;
            return fresh;
        }
        try {
            var state = json.readValue(raw, QoderJournal.class);
            if (state == null || !binding.equals(state.binding)) {
                throw new IllegalStateException("Execution state belongs to a different workspace or environment");
            }
            if (state.run != null) {
                state.runs.add(state.run);
                state.run = null;
            }
            Set<String> ids = new HashSet<>();
            for (Run r : state.runs) {
                if (r == null || r.taskId.isBlank() || !ids.add(r.taskId)) {
                    throw new IllegalStateException("Invalid task in execution state");
                }
                switch (r.phase) {
                    case "prepared", "creating", "final" -> {}
                    case "created", "sending", "running" -> {
                        if (r.sessionId.isBlank()) throw new IllegalStateException("Missing session in execution state");
                    }
                    default -> throw new IllegalStateException("Invalid execution phase");
                }
                // Go marshals zero time.Time values even with omitempty.
                if (zeroTime(r.deadline)) r.deadline = null;
                if (zeroTime(r.submissionDeadline)) r.submissionDeadline = null;
                if (zeroTime(r.credentialIssuedAt)) r.credentialIssuedAt = null;
            }
            return state;
        } catch (IOException e) {
            throw new IllegalStateException("Invalid execution state");
        }
    }

    private static boolean zeroTime(Instant value) {
        return value != null && value.getEpochSecond() == -62135596800L;
    }
}
