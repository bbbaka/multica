package ai.multica.server.collab;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

class CollabConfigurationTest {
    @Test
    void onlyConfiguredServicesOwnTheCallbackSocket() {
        var env = new MockEnvironment();
        assertThat(CollabCallbacks.address(env)).isNull();
        env.setProperty("COLLAB_CALLBACK_ADDR", "127.0.0.1:0");
        assertThat(CollabCallbacks.address(env)).isNull();
        env.setProperty("COLLAB_INTERNAL_URL", "http://127.0.0.1:8080");
        assertThat(CollabCallbacks.address(env)).isNull();
        env.setProperty("COLLAB_SECRET", "test");
        assertThat(CollabCallbacks.address(env).getAddress().isLoopbackAddress()).isTrue();
        env.setProperty("COLLAB_CALLBACK_ADDR", "");
        assertThat(CollabCallbacks.address(env)).isNull();
        env.setProperty("MULTICA_JAVA_PRIMARY", "true");
        assertThat(CollabCallbacks.address(env).getPort()).isEqualTo(8096);
        env.setProperty("COLLAB_CALLBACK_ADDR", " 9090 ");
        assertThat(CollabCallbacks.address(env).getPort()).isEqualTo(9090);
        assertThat(CollabCallbacks.address(env).getAddress().isAnyLocalAddress()).isTrue();
        env.setProperty("COLLAB_SECRET", "  ");
        assertThat(CollabCallbacks.address(env)).isNull();
    }

    @Test
    void validationDistinguishesDocumentVersionsAndIssueDescriptions() throws Exception {
        String data = """
                {"ystate":"AQID","action":"restore","action_ref":0,"base_revision":4,"content":"a\\u0000b"}
                """;
        assertThatThrownBy(() -> CollabStore.decode(data.getBytes(StandardCharsets.UTF_8), true))
                .isInstanceOf(CollabFailure.class);
        var issue = CollabStore.decode(data.getBytes(StandardCharsets.UTF_8), false);
        assertThat(issue.content()).isEqualTo("ab");
        assertThat(issue.baseRevision()).isEqualTo(4);
        assertThat(issue.state()).containsExactly(1, 2, 3);
        for (String value : new String[]{"", "AA", "AQI", "A!", "AQ==="}) {
            var json = "{\"ystate\":\"" + value + "\"}";
            assertThatThrownBy(() -> CollabStore.decode(json.getBytes(StandardCharsets.UTF_8), false))
                    .isInstanceOf(CollabFailure.class);
        }
    }
}
