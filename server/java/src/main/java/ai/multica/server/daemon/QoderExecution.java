package ai.multica.server.daemon;

import ai.multica.server.channels.GitHubAndVcsService;
import ai.multica.server.daemon.QoderJournal.Credits;
import ai.multica.server.daemon.QoderJournal.Run;
import ai.multica.server.daemon.QoderSession.Rejected;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** One poll advances each run independently. Only journal failures stop the entire bridge immediately. */
final class QoderExecution {
    private static final Set<String> TERMINAL = Set.of("cancelled", "failed", "completed");
    private final QoderSession session;
    private final QoderResources resources;
    private final QoderPrompt prompt;
    private final QoderEvents events;
    private final QoderActions actions;
    private int turn;
    private int fileTurn;
    private boolean filesDue;

    QoderExecution(QoderSession session, GitHubAndVcsService github, ObjectMapper json) {
        this.session = session;
        resources = new QoderResources(session, github);
        prompt = new QoderPrompt(session, resources);
        events = new QoderEvents(session);
        actions = new QoderActions(session, json);
    }

    void step() {
        if (filesDue) {
            filesDue = false;
            Run run = nextFile();
            if (run != null) {
                fileTurn++;
                if (active(run, Duration.ofSeconds(5))) {
                    QoderReplyFiles.attachOne(session, run);
                    if (!run.hasPendingFiles()) deliver(run);
                }
                return;
            }
        }
        QoderApi.Failure first = null;
        List<Run> runs = List.copyOf(session.state.runs);
        for (int i = 0; i < runs.size() && available(); i++) {
            try {
                advance(runs.get(Math.floorMod(turn + i, runs.size())));
            } catch (QoderApi.Failure failure) {
                if (first == null) first = failure;
            }
        }
        turn++;
        while (session.state.runs.size() < session.settings.max_concurrency() && available()) {
            Run next;
            try {
                next = claim();
            } catch (QoderApi.Failure failure) {
                if (first == null) first = failure;
                break;
            }
            if (next == null) break;
            try {
                advance(next);
            } catch (QoderApi.Failure failure) {
                if (first == null) first = failure;
            }
        }
        filesDue = nextFile() != null;
        if (first != null) throw first;
    }

    private boolean available() {
        return !Thread.currentThread().isInterrupted() && session.local.deadlineNanos() > System.nanoTime();
    }

    private Run nextFile() {
        var runs = session.state.runs;
        for (int i = 0; i < runs.size(); i++) {
            var run = runs.get(Math.floorMod(fileTurn + i, runs.size()));
            if (run.hasPendingFiles()) return run;
        }
        return null;
    }

    private Run claim() {
        String path = "/api/daemon/runtimes/" + QoderApi.segment(session.state.runtimeId) + "/tasks/claim";
        var task = session.local.post(path, Map.of()).path("task");
        if (task.isMissingNode() || task.isNull()) return null;
        String id = task.path("id").asText("");
        if (id.isBlank() || session.state.runs.stream().anyMatch(active -> active.taskId.equals(id))) {
            throw new QoderApi.Failure(0, "invalid_claim");
        }
        Run run = new Run();
        run.taskId = id;
        try {
            prompt.prepare(run, task);
        } catch (Rejected | QoderApi.Failure failure) {
            run = new Run();
            run.taskId = id;
            run.reject(failure.getMessage());
        }
        run.deadline = deadline();
        session.state.runs.add(run);
        session.persist();
        return run;
    }

    private Instant deadline() {
        return Instant.now().plus(Duration.ofMinutes(session.settings.run_timeout_minutes()));
    }

    private void advance(Run run) {
        try {
            if (!"final".equals(run.phase)) {
                if (run.deadline == null) {
                    run.deadline = deadline();
                    session.persist();
                }
                Instant now = Instant.now();
                if (now.isAfter(run.deadline)
                        || (!run.started && run.submissionDeadline != null && now.isAfter(run.submissionDeadline))) {
                    session.queueCleanup(run.sessionId);
                    throw new Rejected("Qoder execution deadline exceeded");
                }
            }
            if (!active(run, Duration.ofSeconds(30))) return;
            if (!"final".equals(run.phase)) {
                if ("prepared".equals(run.phase) && !prepareSession(run)) return;
                session.local.post(run.taskPath() + "/session", Map.of("session_id", run.sessionId));
                if ("created".equals(run.phase) && !submit(run)) return;
                events.consume(run);
            }
        } catch (Rejected rejected) {
            run.reject(rejected.getMessage());
            session.persist();
        }
        if ("final".equals(run.phase)) deliver(run);
    }

    private boolean active(Run run, Duration limit) {
        String status;
        try {
            status = session.local.call("GET", run.taskPath() + "/status", null, limit).path("status").asText("");
        } catch (QoderApi.Failure error) {
            if (error.status != 404) throw error;
            status = null;
        }
        if (status == null || TERMINAL.contains(status)) {
            if (!"final".equals(run.phase)) session.queueCleanup(run.sessionId);
            if (status != null) events.reportCredits(run);
            if ("cancelled".equals(status)) session.local.post(run.taskPath() + "/cancel-ack", Map.of());
            session.remove(run);
            return false;
        }
        if ("final".equals(run.phase)) return true;
        if (run.retryAt != null && Instant.now().isBefore(run.retryAt)) return false;
        if ("running".equals(run.phase)) resources.refresh(run);
        if ("creating".equals(run.phase)) {
            throw new Rejected("Qoder session creation was not confirmed; inspect remote sessions before retrying");
        }
        if ("dispatched".equals(status)) session.local.post(run.taskPath() + "/start", Map.of());
        else if (!"running".equals(status)) throw new QoderApi.Failure(0, "unexpected_status");
        return true;
    }

    private boolean prepareSession(Run run) {
        var authorized = resources.authorize(run.resources);
        run.credentialIssuedAt = authorized.rotating() ? Instant.now() : null;
        if (!run.priorSessionId.isEmpty() && (run.files.isEmpty() || run.mountFiles)
                && reusable(run, authorized.fingerprint())) {
            run.sessionId = run.priorSessionId;
            run.continued = true;
            try {
                if (!authorized.rotating() || resources.rotate(run, authorized)) {
                    run.phase = "created";
                    session.persist();
                    return true;
                }
            } catch (QoderApi.Failure error) {
                if (error.status == 429) return retry(run, "prepared");
                throw error;
            }
        }
        if (run.continued) run.resetSession();
        var metadata = Map.of("source", "multica", "multica_task_id", run.taskId,
                "multica_workspace_id", session.workspace.toString(), "multica_resources", authorized.fingerprint());
        var payload = new ArrayList<>(authorized.repositories());
        payload.addAll(run.files);
        // An ambiguous response must never cause a second session to be created for this claim.
        run.phase = "creating";
        session.persist();
        try {
            var result = session.remote.post("/sessions", Map.of("agent", run.agentId,
                    "environment_id", session.settings.environment_id(), "title", "Multica run " + run.taskId,
                    "metadata", metadata, "resources", payload));
            String id = result.path("id").asText("");
            if (id.isBlank()) throw new QoderApi.Failure(0, "missing_session_id");
            run.sessionId = id;
            run.phase = "created";
            session.persist();
            return true;
        } catch (QoderApi.Failure error) {
            if (error.status == 429) return retry(run, "prepared");
            if (error.rejected()) throw new Rejected("Qoder rejected session creation: " + error.getMessage());
            throw error;
        }
    }

    private boolean reusable(Run run, String fingerprint) {
        for (Run other : session.state.runs) {
            if (other != run && other.sessionId.equals(run.priorSessionId)) return false;
        }
        JsonNode info;
        try {
            info = session.remote.get("/sessions/" + QoderApi.segment(run.priorSessionId));
        } catch (QoderApi.Failure error) {
            if (error.rejected()) return false;
            throw error;
        }
        JsonNode identity = info.path("agent");
        String agent = identity.isTextual() ? identity.asText() : identity.path("id").asText("");
        String environment = info.path("environment_id").asText("");
        if (!"idle".equals(info.path("status").asText())
                || (!agent.isEmpty() && !agent.equals(run.agentId))
                || (!environment.isEmpty() && !environment.equals(session.settings.environment_id()))
                || !fingerprint.equals(info.path("metadata").path("multica_resources").asText())) return false;
        run.credits = new Credits();
        var value = info.path("usage").path("total_credits");
        if (value.isNumber()) run.credits.base = Credits.micros(value.asDouble());
        return true;
    }

    private boolean submit(Run run) {
        try {
            if (run.continued) {
                if (run.cursor.isEmpty()) run.cursor = events.latest(run);
                while (run.mountedFiles < run.files.size()) {
                    session.remote.post(run.sessionPath() + "/resources", run.files.get(run.mountedFiles));
                    run.mountedFiles++;
                    session.persist();
                }
            }
            // If this POST times out, recover by finding our exact prompt in the event stream.
            run.phase = "sending";
            run.submissionDeadline = Instant.now().plusSeconds(120);
            session.persist();
            var content = new ArrayList<Map<String, ?>>();
            content.add(Map.of("type", "text", "text", run.prompt));
            for (var image : run.images) content.add(Map.of("type", "image", "source", image));
            session.remote.post(run.sessionPath() + "/events",
                    Map.of("events", List.of(Map.of("type", "user.message", "content", content))));
            run.phase = "running";
            run.images.clear();
            session.persist();
            return true;
        } catch (QoderApi.Failure error) {
            if (error.status == 429) return retry(run, "created");
            if (!error.rejected()) throw error;
            if (!run.continued) throw new Rejected("Qoder rejected the task message: " + error.getMessage());
            run.resetSession();
            session.persist();
            return false;
        }
    }

    private boolean retry(Run run, String phase) {
        run.phase = phase;
        run.submissionDeadline = null;
        run.retryAt = Instant.now().plusSeconds(30);
        session.persist();
        return false;
    }

    private void deliver(Run run) {
        if ("completed".equals(run.outcome)) {
            try {
                actions.quickIssue(run);
            } catch (Rejected error) {
                run.reject(error.getMessage());
                session.persist();
            }
        }
        if (run.hasPendingFiles()) return;
        events.reportCredits(run);
        if ("completed".equals(run.outcome)) {
            try {
                actions.leader(run);
            } catch (Rejected error) {
                run.reject(error.getMessage());
                session.persist();
            }
        }
        if ("completed".equals(run.outcome)) {
            session.local.post(run.taskPath() + "/complete", Map.of(
                    "session_id", run.sessionId, "output", QoderReplyFiles.output(run)));
        } else {
            session.local.post(run.taskPath() + "/fail", Map.of("session_id", run.sessionId,
                    "error", run.failure, "failure_reason", "qoder_cloud_execution"));
        }
        session.remove(run);
    }
}
