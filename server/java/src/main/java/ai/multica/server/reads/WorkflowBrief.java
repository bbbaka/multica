package ai.multica.server.reads;

import static ai.multica.server.reads.IssueWorkflowMutationsRules.*;

import ai.multica.server.reads.IssueWorkflowReads.Handler;
import ai.multica.server.reads.IssueWorkflowReads.Step;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Shared by the workflow editor, assignment handoffs and daemon task claims. */
record WorkflowBrief(
        String issue, String workflow, String project, List<Step> steps, String key,
        Map<String, IssueStatusMutations.Entry> catalog, Function<Handler, String> displayName) {
    enum Format { STATUS_MAP, COMMANDS, LEGACY }

    // A null observerAssignee means the task runs for the assignee. Empty means unassigned.
    record Role(String boundStep, String movedBy, String observerAssignee) {
        static final Role ASSIGNEE = new Role("", "", null);

        boolean observer() {
            return observerAssignee != null;
        }

        boolean moved() {
            return !text(boundStep).isEmpty();
        }
    }

    private static final Pattern CONTROL = Pattern.compile("[\\x00-\\x08\\x0B-\\x1F\\x7F-\\x9F\\u2028\\u2029]");

    private static String clean(String value) {
        return trim(CONTROL.matcher(text(value).replace("\r\n", "\n")).replaceAll(""));
    }

    private static String line(String value) {
        return clean(value).replaceAll("(?U)\\s+", " ");
    }

    private static String firstLine(String value) {
        String hint = line(clean(value).split("\n", 2)[0]);
        return length(hint) > 160 ? hint.substring(0, hint.offsetByCodePoints(0, 159)) + "…" : hint;
    }

    private String name(String key) {
        var entry = catalog.get(key);
        String custom = entry == null || IssueStatusReads.CATEGORIES.contains(key) ? "" : line(entry.status().name());
        return custom.isEmpty() ? key : custom;
    }

    private String category(String key) {
        if (IssueStatusReads.CATEGORIES.contains(key)) {
            return IssueStatusMutations.category(key);
        }
        var entry = catalog.get(key);
        return entry == null ? "" : IssueStatusMutations.category(entry.category());
    }

    private String meaning(String key) {
        if ("in_review".equals(key)) {
            return "Delivered; awaiting review.";
        }
        if ("done".equals(key)) {
            return "Finished and accepted.";
        }
        var entry = catalog.get(key);
        return entry == null || IssueStatusReads.CATEGORIES.contains(key) ? "" : line(entry.status().description());
    }

    private Step step(String status) {
        for (var step : steps) {
            if (status.equals(step.statusKey())) return step;
        }
        return new Step(status, null, "", null, null);
    }

    private boolean has(String status) {
        return steps.stream().anyMatch(s -> s.statusKey().equals(status));
    }

    private boolean terminal(String status) {
        return Set.of("done", "closed").contains(category(status));
    }

    private String next(Step step) {
        if (!text(step.nextStatusKey()).isEmpty()) return step.nextStatusKey();
        int index = steps.indexOf(step);
        if (index < 0) return "";
        for (int i = index + 1; i < steps.size(); i++) {
            String status = steps.get(i).statusKey();
            if (!status.equals("blocked") && !category(status).equals("closed")) return status;
        }
        return "";
    }

    private String label(String status) {
        String name = name(status);
        return quote(name) + (name.equals(status) ? "" : " (" + status + ")");
    }

    private String handler(Step step) {
        return handsOff(step) ? line(displayName.apply(step.handler())) : "";
    }

    private String handoff(String status) {
        String who = handler(step(status));
        return who.isEmpty() ? "" : " — hands off to " + who;
    }

    private record Span(String start, String deliver, String until) {}

    // A daemon with step commands finishes all unhandled work in the current run.
    private Span span(Step current) {
        if (handsOff(current) || terminal(key) || key.equals("blocked") || !has(key)) return null;
        String start = "";
        String deliver = "";
        String until = "";
        var seen = new HashSet<String>();
        seen.add(key);
        for (String at = next(current); !at.isEmpty() && seen.add(at); at = next(step(at))) {
            if (handsOff(step(at)) || terminal(at)) {
                until = at;
                break;
            }
            if (at.equals("in_progress")) start = at;
            else deliver = at;
        }
        if (handsOff(step(until)) || deliver.isEmpty() && Set.of("backlog", "todo", "in_progress").contains(key)) {
            deliver = until;
        }
        return new Span(start, deliver, until);
    }

    String render(Format format, Role role) {
        Step current = step(key);
        boolean map = format == Format.STATUS_MAP;
        boolean legacy = format == Format.LEGACY;
        boolean settled = terminal(key) && text(current.nextStatusKey()).isEmpty()
                && text(current.backStatusKey()).isEmpty();
        Span span = format == Format.COMMANDS && !role.moved() && !role.observer() ? span(current) : null;
        var out = new StringBuilder("This project's workflow — ").append(line(workflow));
        if (!line(project).isEmpty()) out.append(" (").append(line(project)).append(")");
        out.append('\n');
        if (legacy && !role.moved()) {
            out.append("This workflow replaces the status rules in your runtime instructions: use only the status keys below");
            if (!has("in_review")) out.append(", never `in_review`");
            out.append(".\n");
        }
        if (role.moved()) {
            String mover = line(role.movedBy());
            out.append("This run remains bound to ").append(label(role.boundStep())).append(", but ")
                    .append(issue).append(" is now at ").append(label(key)).append(" (last moved by ")
                    .append(mover.isEmpty() ? "someone else" : mover).append(").\n")
                    .append("Do not change the issue's status in this run, including when starting or finishing work; ")
                    .append("this overrides the status rules in your runtime instructions. Do not retry a refused status change. ")
                    .append("Leave a comment if something needs attention. A member can review the current state and explicitly rerun the work.\n");
        } else if (role.observer()) {
            String assignee = line(role.observerAssignee());
            out.append(issue).append(" is at the ").append(quote(name(key))).append(" step and ")
                    .append(assignee.isEmpty() ? "is unassigned" : "is assigned to " + assignee)
                    .append(". You are not its assignee: leave the status to them unless you are explicitly asked to change it.\n");
        } else if (span != null) {
            out.append("You are handling ").append(issue).append(". Its ").append(quote(name(key)))
                    .append(" step has no handler, so the work the issue asks for is yours ");
            if (handsOff(step(span.until()))) {
                out.append("until it reaches the ").append(quote(name(span.until()))).append(" step")
                        .append(handoff(span.until())).append(".\n");
            } else {
                out.append("to finish.\n");
            }
        } else if (!map || settled || handsOff(current)) {
            if (settled) {
                out.append(issue).append(" has reached the terminal status ").append(label(key))
                        .append(". Leave the issue at this status unless a member explicitly asks you to reopen it.\n");
            } else {
                out.append("You are handling the ").append(quote(name(key))).append(" step of ").append(issue).append(".\n");
            }
            String instructions = clean(current.instructions());
            if (!instructions.isEmpty()) {
                out.append("\nStep instructions:\n> ").append(instructions.replace("\n", "\n> ")).append('\n');
            }
        }
        if (map) {
            appendMap(out);
        } else {
            out.append("\nStatuses in this workflow:\n");
            for (var step : steps) {
                String status = step.statusKey();
                appendStatus(out, status);
                out.append(handoff(status)).append(status.equals(key) ? "   ← current\n" : "\n");
            }
        }
        if (role.moved()) return out.toString();
        if (role.observer()) {
            out.append(map
                    ? "\nMoving the issue into a status that hands off reassigns it to that handler and starts their run.\n"
                    : "\nMoving the issue into a step that hands off reassigns it to that step's handler and starts their run.\n");
        } else if (!map && !settled) {
            appendMoves(out, current, span, legacy);
        }
        return out.toString();
    }

    private void appendMoves(StringBuilder out, Step current, Span span, boolean legacy) {
        out.append("\nYour moves:\n");
        String command = "multica issue status " + issue + " ";
        if (span != null && !span.start().isEmpty()) {
            out.append("Starting work  → ").append(command).append(span.start()).append('\n');
        }
        String next = span == null ? next(current) : span.deliver();
        if (terminal(key)) next = text(current.nextStatusKey());
        if (!next.isEmpty()) {
            out.append("Step done      → ").append(command).append(next).append(handoff(next)).append('\n');
        } else if (span != null) {
            out.append("Step done      → leave the issue at `").append(key).append("`; `done` is set by a human\n");
        }
        String back = text(current.backStatusKey());
        if (!back.isEmpty()) {
            out.append("Needs changes  → ").append(command).append(back).append(handoff(back)).append('\n');
        }
        if (has("blocked") && !terminal(key)) {
            out.append("Can't proceed  → ").append(command).append("blocked, then comment why\n");
        } else if (!back.isEmpty()) {
            out.append("Can't proceed  → comment why, then run Needs changes\n");
        } else {
            out.append("Can't proceed  → comment why and leave the status as it is\n");
        }
        if (span != null) {
            out.append("Steps without a handler hand nothing off and start no run: finish all of the issue's work in this run before Step done.\n");
        }
        if (legacy) {
            out.append("These commands are the only status moves for your step: set no status to mark that you started, ")
                    .append("and none to mark delivery — no separate `in_progress` or `in_review`.\n")
                    .append("Before your run ends, either run one of them or leave the issue at this step on purpose ")
                    .append("because its work continues. The system does not advance the status when your run ends.\n");
        }
        out.append("When the issue enters a step you handle, you get a run automatically — do not add a wakeup for that. ")
                .append("Wakeups for anything else (a time, a PR, another issue, a step someone else handles) are fine.\n");
    }

    private void appendStatus(StringBuilder out, String status) {
        out.append("- `").append(status).append('`');
        String name = name(status);
        if (!name.equals(status)) out.append(' ').append(name);
    }

    private void appendMap(StringBuilder out) {
        out.append("\nStatus map for ").append(issue).append(":\n");
        for (var step : steps) {
            String status = step.statusKey();
            appendStatus(out, status);
            String category = category(status);
            String meaning = meaning(status);
            if (category.equals("done") || category.equals("closed")) {
                out.append(" (").append(category).append(')');
            }
            if (!meaning.isEmpty()) {
                out.append(" — ").append(meaning);
            }
            out.append(status.equals(key) ? "   ← current\n" : "\n");
            String who = handler(step);
            if (!who.isEmpty()) {
                out.append("    Hands off to ").append(who).append('.');
                String hint = firstLine(step.instructions());
                if (!status.equals(key) && !hint.isEmpty()) {
                    out.append(" Their step: ").append(hint);
                }
                out.append('\n');
            }
            String next = handsOff(step) && !terminal(status) ? next(step) : text(step.nextStatusKey());
            String back = text(step.backStatusKey());
            if (!next.isEmpty() || !back.isEmpty()) {
                out.append("    Routes: ");
                if (!next.isEmpty()) {
                    out.append("next `").append(next).append('`');
                }
                if (!back.isEmpty()) {
                    out.append(next.isEmpty() ? "" : ", ").append("send back `").append(back).append('`');
                }
                out.append(".\n");
            }
        }
    }
}
