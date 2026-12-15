package ai.multica.server.issues;

import static ai.multica.server.issues.IssueWakeup.object;

import ai.multica.server.issues.IssueWakeup.Receipt;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.TreeMap;

/** Keeps machine-readable trigger facts and the bounded, backwards-compatible task note in sync. */
record WakeupEvidence(String note, ObjectNode value) {
    static final int LIMIT = 40_000;
    private static final String LEGACY = "Previous wakeup context (historical; follow the current instruction above):\n";
    private static final String OMITTED = "Some trigger details were omitted to keep this prompt bounded. Read current issue comments, runs and state before deciding what to do.\n";
    private static final String FACTS = "Trigger facts (read current state before deciding what to do):\n";
    private static final List<String> REFS = List.of("event_id", "occurred_at", "first_occurred_at", "coalesced_count",
            "task_id", "source_task_id", "comment_id", "thread_id", "attachment_id", "agent_id", "actor_type", "actor_id");

    static String nano(Instant instant) {
        return instant.toString().replaceFirst("(\\.\\d*?[1-9])0+Z$", "$1Z");
    }

    private static int bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }

    private static JsonNode ordered(JsonNode value) {
        if (value.isObject()) {
            var fields = new TreeMap<String, JsonNode>();
            value.fields().forEachRemaining(e -> fields.put(e.getKey(), ordered(e.getValue())));
            return object().setAll(fields);
        }
        if (value.isArray()) {
            ArrayNode a = JsonNodeFactory.instance.arrayNode();
            value.forEach(child -> a.add(ordered(child)));
            return a;
        }
        return value;
    }

    static String canonical(JsonNode payload) {
        return ordered(payload).toString().replace("<", "\\u003c").replace(">", "\\u003e")
                .replace("&", "\\u0026").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029");
    }

    private static String header(IssueWakeup w, String instruction) {
        String text = "Wakeup " + w.id() + " triggered. Instruction:\n" + instruction + "\n";
        if (w.scheduled()) {
            text += "This is a scheduled check. If it finds nothing that needs a reply, end with `multica issue wakeup checkin "
                    + w.issue() + " " + w.id() + " --note \"<what you checked and found>\"` instead of posting a comment; "
                    + "the note is shown on the rule. Post a comment when something changed, needs attention, or the check is done.\n";
        }
        return text + FACTS;
    }

    static String joined(IssueWakeup w, String instruction, List<Receipt> receipts) {
        StringBuilder note = new StringBuilder("Wakeup " + w.id()
                + " fired while this run was waiting to start, so it did not start a run of its own; handle it in this run. Instruction:\n"
                + instruction + "\n" + FACTS);
        int total = bytes(note.toString());
        for (var r : receipts) {
            String line = r.type() + " " + canonical(r.payload()) + "\n";
            if ((total += bytes(line)) > 12_000) {
                note.append(OMITTED);
                break;
            }
            note.append(line);
        }
        return note.toString();
    }

    static WakeupEvidence merge(IssueWakeup w, String instruction, TaskRecord previous, List<Receipt> receipts) {
        ObjectNode evidence = object().put("version", 1);
        if (previous != null && "event".equals(w.kind())) {
            var context = IssueWakeup.parse(previous.contextJson());
            var old = context == null ? null : context.path("wakeup_evidence");
            if (old instanceof ObjectNode stored && stored.path("version").asInt() == 1
                    && render(header(w, stored.path("instruction").asText(instruction)), stored).equals(previous.handoffNote())) {
                evidence = stored;
            } else if (previous.handoffNote() != null && !previous.handoffNote().isEmpty()) {
                evidence.put("legacy", previous.handoffNote());
            }
        }
        String header = header(w, instruction);
        int budget = Math.max(0, LIMIT - bytes(header) - bytes(OMITTED) - bytes(LEGACY));
        var facts = evidence.withArray("facts");
        int total = bytes(evidence.path("legacy").asText());
        for (var f : facts) total += bytes(line(f));
        for (var r : receipts) {
            JsonNode payload = r.payload();
            if (payload.path("coalesced_count").asInt() > 1) evidence.put("omitted", true);
            if (bytes(r.type()) + bytes(canonical(payload)) + 2 > budget) {
                ObjectNode refs = object().put("receipt_id", r.id().toString());
                for (String key : REFS) {
                    if (payload.has(key) && bytes(canonical(payload.get(key))) <= 256) refs.set(key, payload.get(key));
                }
                payload = refs;
                evidence.put("omitted", true);
            }
            var fact = facts.addObject().put("event_type", r.type());
            fact.set("payload", payload);
            total += bytes(line(fact));
            if (total > budget && evidence.has("legacy")) {
                total -= bytes(evidence.remove("legacy").asText());
                evidence.put("omitted", true);
            }
            while (total > budget && !facts.isEmpty()) {
                total -= bytes(line(facts.remove(0)));
                evidence.put("omitted", true);
            }
        }
        evidence.put("instruction", instruction);
        return new WakeupEvidence(render(header, evidence), evidence);
    }

    private static String line(JsonNode fact) {
        return fact.path("event_type").asText() + " " + canonical(fact.path("payload")) + "\n";
    }

    private static String render(String header, ObjectNode evidence) {
        StringBuilder note = new StringBuilder(header);
        if (evidence.path("omitted").asBoolean()) note.append(OMITTED);
        if (evidence.hasNonNull("legacy")) note.append(LEGACY).append(evidence.path("legacy").asText());
        evidence.path("facts").forEach(f -> note.append(line(f)));
        return note.toString();
    }
}
