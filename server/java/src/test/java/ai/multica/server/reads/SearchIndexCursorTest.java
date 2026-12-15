package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.config.PublicFeatureFlags;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

class SearchIndexCursorTest {
    private static String encode(String json) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void oversizedPagesHaveIndependentLeasesUntilHttpCompletion() {
        var limits = new SearchIndexLimits();
        var first = new ServletRequestAttributes(new MockHttpServletRequest());
        var second = new ServletRequestAttributes(new MockHttpServletRequest());
        var third = new ServletRequestAttributes(new MockHttpServletRequest());
        var previous = RequestContextHolder.getRequestAttributes();
        try {
            RequestContextHolder.setRequestAttributes(first);
            limits.oversized();
            limits.oversized();
            RequestContextHolder.setRequestAttributes(second);
            limits.oversized();
            RequestContextHolder.setRequestAttributes(third);
            assertThatThrownBy(limits::oversized).hasMessageContaining("busy");
            first.requestCompleted();
            limits.oversized();
            UUID ws = UUID.randomUUID();
            limits.manifestTimedOut(ws);
            assertThatThrownBy(() -> limits.bootstrap(ws, true)).hasMessageContaining("too large");
            limits.bootstrap(UUID.randomUUID(), true);
        } finally {
            second.requestCompleted();
            third.requestCompleted();
            RequestContextHolder.setRequestAttributes(previous);
        }
    }

    @Test
    void usesGoFieldOrderAndRawUrlEncoding() {
        var initial = SearchIndexCursor.start("3:9:3,4,7");
        assertThat(initial.encode()).isEqualTo(encode("{\"v\":1,\"s\":\"3:9:3,4,7\",\"a\":1}"));
        UUID id = UUID.randomUUID();
        var page = initial.page("9:9:", "3", "issue", id);
        assertThat(page.encode()).isEqualTo(encode("""
                {"v":1,"s":"3:9:3,4,7","t":"9:9:","x":"3","e":"issue","i":"%s","a":1}""".formatted(id)));
        assertThat(SearchIndexCursor.decode(page.encode())).isEqualTo(page);
        assertThat(SearchIndexCursor.decode(encode("{\"v\":1,\"s\":\"1:1:\"}")).currentRules()).isFalse();
    }

    @Test
    void rejectsInconsistentSnapshotRangesOverflowAndPartialKeysets() {
        for (String text : List.of("3:1:", "0:2:", "1:2:2", "3:9:1", "3:9:5,4", "1:9:5,",
                "1:18446744073709551616:", "2:2: ", "1::", "+1:1:")) {
            String cursor = encode("{\"v\":1,\"s\":\"" + text + "\"}");
            assertThatThrownBy(() -> SearchIndexCursor.decode(cursor)).hasMessage("invalid cursor");
        }
        for (var value : List.of("", "%%%", "X".repeat(262145), encode("{\"v\":9,\"s\":\"1:1:\"}"),
                encode("{\"v\":1,\"s\":\"1:1:\",\"x\":\"3\"}"), encode("{\"v\":1,\"s\":\"1:1:\"} []"),
                encode("{\"v\":1,\"s\":\"1:1:\",\"t\":\"2:3:\",\"x\":\"2\",\"e\":\"issue\"}"))) {
            assertThatThrownBy(() -> SearchIndexCursor.decode(value)).hasMessage("invalid cursor");
        }
    }

    @Test
    void localIndexDefaultsOnAndTargetsPeopleWithDenyTakingPrecedence(@TempDir Path dir) throws IOException {
        UUID user = UUID.randomUUID();
        UUID ws = UUID.randomUUID();
        var env = new MockEnvironment();
        assertThat(PublicFeatureFlags.localSearchIndex(env, user, ws)).isTrue();
        var file = dir.resolve("flags.yaml");
        Files.writeString(file, """
                local_search_index:
                  default: false
                  allow: ["%s"]
                  deny_by: workspace_id
                  deny: ["%s"]
                """.formatted(user, ws));
        env.setProperty("MULTICA_FEATURE_FLAGS_FILE", file.toString());
        assertThat(PublicFeatureFlags.localSearchIndex(env, user, ws)).isFalse();
        assertThat(PublicFeatureFlags.localSearchIndex(env, user, UUID.randomUUID())).isTrue();
        env.setProperty("FF_LOCAL_SEARCH_INDEX", "50%");
        int enabled = 0;
        for (int i = 0; i < 40; i++) {
            var id = new UUID(0, i);
            boolean first = PublicFeatureFlags.localSearchIndex(env, id, ws);
            assertThat(PublicFeatureFlags.localSearchIndex(env, id, UUID.randomUUID())).isEqualTo(first);
            enabled += first ? 1 : 0;
        }
        assertThat(enabled).isBetween(1, 39);
        env.setProperty("FF_LOCAL_SEARCH_INDEX", "off");
        assertThat(PublicFeatureFlags.localSearchIndex(env, user, UUID.randomUUID())).isFalse();
    }
}
