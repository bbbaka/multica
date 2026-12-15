package ai.multica.server.chat;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.chat.ChatModels.QuickActionPillView;
import ai.multica.server.chat.ChatQuickActionText.Message;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ChatQuickActionTextTest {
    @Test
    void acceptsWrappedFencedAndEmbeddedListsAndChoosesOnePrimary() {
        String actions = """
                [{"label":" "},{"label":" View   changes "},{"label":"view changes"},
                {"label":"Ship","prompt":" Review the diff ","primary":true},
                {"label":"Review","primary":true},{"label":"More"}]
                """.strip();
        for (String raw : List.of(actions, "{\"actions\":" + actions + "}",
                "Notes\n```json\n" + actions + "\n```", "Here " + actions + " end", actions + " (done)")) {
            assertThat(ChatQuickActionText.parse(raw)).containsExactly(
                    new QuickActionPillView("View changes", "View changes", false),
                    new QuickActionPillView("Ship", "Review the diff", true),
                    new QuickActionPillView("Review", "Review", false));
        }
        assertThat(ChatQuickActionText.parse("[]\n```json\n[{\"label\":\"Retry\"}]\n```"))
                .containsExactly(new QuickActionPillView("Retry", "Retry", true));
        assertThat(ChatQuickActionText.parse("{\"actions\":[]}")).isEmpty();
        assertThat(ChatQuickActionText.parse("[{\"label\":1}]")).isEmpty();
        assertThat(ChatQuickActionText.parse("no suggestions")).isEmpty();
    }

    @Test
    void truncatesByCodePointAndRedactsBothVisibleStrings() {
        var parsed = ChatQuickActionText.parse("""
                [{"label":"%s","prompt":"%s"},{"label":"%s","prompt":"use %s"}]
                """.formatted("🌲".repeat(81), "🌲".repeat(501), "ghp_" + "x".repeat(36), "ghp_" + "y".repeat(36)));
        assertThat(parsed).containsExactly(
                new QuickActionPillView("🌲".repeat(79) + "…", "🌲".repeat(499) + "…", true),
                new QuickActionPillView("[REDACTED GITHUB TOKEN]", "use [REDACTED GITHUB TOKEN]", false));
    }

    @Test
    void onlyCompletedTurnsAndTheOriginalRetryInputReachThePrompt() {
        UUID owner = UUID.randomUUID();
        UUID prior = UUID.randomUUID();
        var target = new Message(UUID.randomUUID(), "assistant", "message",
                "a".repeat(2000) + " omitted " + "🌲".repeat(1000), "[{\"label\":\"New\"}]");
        var rows = List.of(
                new Message(UUID.randomUUID(), "user", "message", "queued", null),
                new Message(owner, "user", "message", "继续重试", null),
                new Message(prior, "assistant", "message", "answer", "[{\"label\":\"new\"},{\"label\":\"Old\"}]"),
                new Message(prior, "user", "message", "u".repeat(820), null),
                new Message(null, "assistant", "no_response", "hidden", null));
        assertThat(ChatQuickActionText.prompt(rows, target, owner))
                .startsWith("CONVERSATION (oldest first):\n[user]: " + "u".repeat(800)
                        + "…\n[agent]: answer\n[user]: 继续重试\n[agent]: " + "a".repeat(2000)
                        + "\n…[truncated]…\n" + "🌲".repeat(1000))
                .contains("\n- New\n- Old\n\nLANGUAGE RULE:", "most recent [user]")
                .doesNotContain("omitted", "queued", "hidden", "- new\n")
                .endsWith("Produce the follow-up suggestions for the latest agent reply.");
    }

    @Test
    void limitsContextToSixMessagesIncludingTheTarget() {
        var rows = java.util.stream.IntStream.range(0, 12)
                .mapToObj(n -> new Message(null, "assistant", "message", "previous " + n, null)).toList();
        var target = new Message(UUID.randomUUID(), "assistant", "message", "latest", null);
        assertThat(ChatQuickActionText.prompt(rows, target, target.task()))
                .contains("previous 4", "previous 0\n[agent]: latest", "(none)")
                .doesNotContain("previous 5");
    }
}
