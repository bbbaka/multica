package ai.multica.server.issues;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.UuidV7;
import ai.multica.server.issues.IssueWakeup.Receipt;
import ai.multica.server.issues.WakeupConditions.Child;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class WakeupConditionsTest {
    @Test
    void eachStageRequiresAClosedPrefixFollowedByBacklogWork() {
        Child first = new Child(1, true, true, false);
        Child active = new Child(2, false, false, false);
        Child later = new Child(3, false, false, true);
        Child unstaged = new Child(null, true, false, false);
        assertThat(WakeupConditions.stages(List.of()).state()).isEmpty();
        assertThat(WakeupConditions.stages(List.of(first, active, later, unstaged)).state()).isEmpty();
        var stage = WakeupConditions.stages(List.of(later, first, unstaged));
        assertThat(stage.state()).isEqualTo("stage:1");
        assertThat(stage.facts().path("next_stage").asInt()).isEqualTo(3);
        assertThat(stage.facts().path("cancelled").asInt()).isEqualTo(1);
        assertThat(stage.facts().path("unstaged").path("closed").asInt()).isEqualTo(1);
        assertThat(WakeupConditions.stages(List.of(first, unstaged)).state()).isEqualTo("all");
    }

    @Test
    void userStageRequiresAnExistingStageAndIncludesUnfinishedEarlierWork() {
        Child open = new Child(1, false, false, false);
        Child closed = new Child(2, true, false, false);
        var c = IssueWakeup.object().put("stage", 2);
        assertThat(WakeupConditions.childrenDone(List.of(open, closed), c).state()).isEmpty();
        assertThat(WakeupConditions.childrenDone(List.of(closed), c).state()).isEqualTo("children:1");
        assertThat(WakeupConditions.childrenDone(List.of(closed), c.put("stage", 3)).state()).isEmpty();
    }

    @Test
    void pullingOneMatchOutOfASetCannotRetriggerTheOthers() {
        assertThat(WakeupConditions.newlyMet("pr:11,24", "pr:24")).isFalse();
        assertThat(WakeupConditions.newlyMet("pr:11,24", "pr:11,11,24")).isTrue();
        assertThat(WakeupConditions.newlyMet("pr:7@sha:SUCCESS:1", "pr:7@sha:SUCCESS:2")).isTrue();
        assertThat(WakeupConditions.newlyMet("ready", "ready")).isFalse();
        assertThat(WakeupConditions.newlyMet("", "ready")).isTrue();
    }

    @Test
    void canonicalDataAndReceiptKeysMatchGo() {
        assertThat(WakeupEvidence.nano(Instant.parse("2026-03-04T00:00:00.123400Z")))
                .isEqualTo("2026-03-04T00:00:00.1234Z");
        assertThat(WakeupEvidence.canonical(IssueWakeup.parse("{\"z\":0,\"a\":{\"x\":2,\"k\":\"<>&\"}}")))
                .isEqualTo("{\"a\":{\"k\":\"\\u003c\\u003e\\u0026\",\"x\":2},\"z\":0}");
    }

    @Test
    void evidenceBoundsUtf8BytesRetainsFreshReferencesAndDropsOversizedDetails() {
        var w = new IssueWakeup(UuidV7.next(), UuidV7.next(), UuidV7.next(), UuidV7.next(), UuidV7.next(), null, null,
                3, "Check the issue", "event", "continuous", null, List.of("comment.created"), null, "", true, null,
                null, null, null, null, null, null, "UTC", 0, 20, null, null, null, null);
        var inputs = IntStream.range(0, 100).mapToObj(i -> new Receipt(UuidV7.next(), "comment.created",
                IssueWakeup.object().put("event_id", "event-" + i)
                        .put("fields", "🚀".repeat(i == 99 ? 20000 : 250)), null)).toList();
        var evidence = WakeupEvidence.merge(w, w.instruction(), null, inputs);
        assertThat(evidence.note().getBytes(StandardCharsets.UTF_8)).hasSizeLessThanOrEqualTo(WakeupEvidence.LIMIT);
        assertThat(evidence.note()).contains(inputs.getLast().id().toString(), "event-99").doesNotContain("event-0");
        assertThat(evidence.value().path("omitted").asBoolean()).isTrue();
        assertThat(WakeupEvidence.joined(w, w.instruction(), inputs)).contains("Some trigger details were omitted");
    }
}
