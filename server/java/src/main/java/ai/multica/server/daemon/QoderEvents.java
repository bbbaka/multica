package ai.multica.server.daemon;

import ai.multica.server.daemon.QoderJournal.Run;
import ai.multica.server.daemon.QoderSession.Rejected;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

/** Replay provider events from the last durable cursor. Entries before the submitted prompt belong to older turns. */
final class QoderEvents {
    private final QoderSession session;

    QoderEvents(QoderSession session) {
        this.session = session;
    }

    String latest(Run run) {
        var data = session.remote.get(run.sessionPath() + "/events?limit=1&order=desc").path("data");
        return data.isEmpty() ? "" : eventId(data.path(0));
    }

    private static String eventId(JsonNode event) {
        String id = event.path("id").asText("");
        if (id.isEmpty()) throw new QoderApi.Failure(0, "missing_event_id");
        return id;
    }

    void consume(Run run) {
        for (int limit : List.of(100, 10, 1)) {
            String page = limit == 100 || run.cursor.isEmpty() ? run.page : "";
            String url = run.sessionPath() + "/events?limit=" + limit + "&order=asc";
            if (!page.isEmpty()) url += "&page=" + URLEncoder.encode(page, StandardCharsets.UTF_8);
            else if (!run.cursor.isEmpty()) url += "&after_id=" + URLEncoder.encode(run.cursor, StandardCharsets.UTF_8);
            JsonNode batch;
            try {
                batch = session.remote.get(url);
            } catch (QoderApi.Failure error) {
                if (error.status == 404) throw new Rejected("Qoder session no longer exists");
                if (limit > 1 && "response_too_large".equals(error.code)) continue;
                throw error;
            }
            for (var event : batch.path("data")) {
                String id = eventId(event);
                if (run.cursor.equals(id)) continue;
                if ("user.message".equals(event.path("type").asText()) && run.prompt.equals(text(event))) {
                    run.started = true;
                    run.phase = "running";
                    run.images.clear();
                }
                if (run.started) apply(run, event, id);
                run.cursor = id;
                run.page = "";
                if (run.started) session.persist();
                if ("final".equals(run.phase)) return;
            }
            run.page = "";
            if (batch.path("has_more").asBoolean()) {
                String next = batch.path("next_page").asText("");
                if (next.isEmpty() || next.equals(page)) throw new QoderApi.Failure(0, "page_not_advanced");
                run.page = next;
            }
            session.persist();
            return;
        }
    }

    private void apply(Run run, JsonNode event, String id) {
        ObjectNode message = JsonNodeFactory.instance.objectNode();
        String output = null;
        String failure = null;
        switch (event.path("type").asText()) {
            case "span.model_request_end" -> {
                var value = event.path("model_usage").path("credits");
                if (value.isNumber()) run.credits.addSpan(value.asDouble());
            }
            case "session.usage" -> {
                var value = event.path("total_credits");
                if (value.isNumber()) run.credits.total(value.asDouble(), run.continued);
            }
            case "agent.artifact_delivered" -> QoderReplyFiles.add(run, event);
            case "agent.message" -> {
                output = text(event);
                message.put("type", "text").put("content", output);
            }
            case "agent.tool_use", "agent.mcp_tool_use" -> {
                message.put("type", "tool_use").put("call_id", id).put("tool", event.path("name").asText(""));
                message.set("input", event.get("input"));
            }
            case "agent.tool_result", "agent.mcp_tool_result" -> {
                message.put("type", "tool_result").put("output", text(event));
                String call = event.path("tool_use_id").asText("");
                if (!call.isEmpty()) message.put("call_id", call);
            }
            case "session.error" -> {
                var error = event.path("error");
                String detail = error.path("message").asText("");
                message.put("type", "error").put("content", detail);
                if (!"retrying".equals(error.path("retry_status").path("type").asText())) failure = detail;
            }
            case "session.status_idle" -> {
                String reason = event.path("stop_reason").path("type").asText("");
                if ("end_turn".equals(reason) && run.failure.isEmpty()) {
                    run.phase = "final";
                    run.outcome = "completed";
                } else {
                    run.reject(run.failure.isEmpty() ? "Qoder stopped: " + reason : run.failure);
                }
            }
            case "session.status_terminated", "session.deleted" -> run.reject("Qoder session terminated");
            default -> {}
        }
        if (!message.isEmpty()) {
            message.put("seq", run.seq + 1).put("idempotency_key", "qoder:" + id);
            session.local.post(run.taskPath() + "/messages", Map.of("messages", List.of(message)));
            run.seq++;
            if (output != null) run.output = output;
            if (failure != null) run.failure = failure;
        }
    }

    private static String text(JsonNode event) {
        var result = new StringJoiner("\n");
        for (var part : event.path("content")) {
            if ("text".equals(part.path("type").asText())) result.add(part.path("text").asText(""));
        }
        return result.toString();
    }

    void reportCredits(Run run) {
        if (run.sessionId.isEmpty() || run.sessionId.equals(run.credits.reportedFor)) return;
        try {
            var value = session.remote.get(run.sessionPath()).path("usage").path("total_credits");
            if (value.isNumber()) run.credits.total(value.asDouble(), run.continued);
        } catch (QoderApi.Failure ignored) {
            // Cumulative usage events and model spans are the fallback when the session no longer exists.
        }
        if (run.credits.session == null && !run.credits.spansSeen) return;
        long credits = run.credits.session == null ? run.credits.spans : run.credits.session;
        try {
            session.local.post(run.taskPath() + "/usage", Map.of("usage", List.of(
                    Map.of("provider", "qoder_cloud", "model", "", "credits_micros", credits))));
        } catch (QoderApi.Failure error) {
            if (!error.rejected()) throw error;
        }
        run.credits.reportedFor = run.sessionId;
        session.persist();
    }
}
