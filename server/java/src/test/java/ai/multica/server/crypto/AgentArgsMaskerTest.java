package ai.multica.server.crypto;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AgentArgsMaskerTest {
    @Test
    void maskArgsMatchesAllGoCasesAndLeavesNonSecretsUntouched() {
        assertMasked(
                List.of("--api-key=abcdefghijkl", "--model", "gpt-5"),
                List.of("--api-key=****", "--model", "gpt-5"),
                true);
        assertMasked(
                List.of("--token", "abcdefghijkl", "--verbose"),
                List.of("--token", "****", "--verbose"),
                true);
        assertMasked(
                List.of("GITHUB_TOKEN=abcdefghijkl"),
                List.of("GITHUB_TOKEN=****"),
                true);
        assertMasked(
                List.of("-H", "Authorization: Bearer abcdefghijkl"),
                List.of("-H", "****"),
                true);
        assertMasked(
                List.of("sk-abcdefghijklmnopqrstuvwx"),
                List.of("****"),
                true);
        // Consecutive secret flags and assignment value following a secret flag.
        assertMasked(
                List.of("--token", "--password", "abcdefghijkl"),
                List.of("--token", "--password", "****"),
                true);
        assertMasked(
                List.of("--token", "FOO=abcdefghijkl"),
                List.of("--token", "****"),
                true);

        // Non-credentials: paths, env var references, short values, env var names, ordinary flags, existing masks.
        assertUnchanged(List.of("--key-file", "/etc/x/key.pem"));
        assertUnchanged(List.of("--key-file", "./local.pem", "--secret", "../up.pem", "--pwd", "~/secret"));
        assertUnchanged(List.of("--token", "$MY_TOKEN"));
        assertUnchanged(List.of("--auth", "oauth"));
        assertUnchanged(List.of("-c", "model_providers.azure.env_key=AZURE_OPENAI_API_KEY"));
        assertUnchanged(List.of("--max-tokens", "4096", "--permission-mode", "bypassPermissions"));
        assertUnchanged(List.of("--api-key=****"));
        assertUnchanged(List.of("--token", "****"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "sk-1234567890abcdef",
        "ghp_12345678901234567890",
        "gho_12345678901234567890",
        "ghu_12345678901234567890",
        "ghs_12345678901234567890",
        "ghr_12345678901234567890",
        "github_pat_1234567890_1234567890",
        "glpat-1234567890abcdef",
        "xoxb-1234567890",
        "xoxp-1234567890",
        "xapp-1234567890",
        "AKIA1234567890ABCDEF",
        "ASIA1234567890ABCDEF",
        "AIza12345678901234567890123456789012345",
        "ya29.12345678901234567890",
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.c2lnbmF0dXJlMTIzNDU2",
        "mul_12345678901234567890",
        "\"Bearer my-token-value\"",
        "'Basic dXNlcjpwYXNz'"
    })
    void maskArgsRecognizesEveryKnownTokenPattern(String token) {
        AgentArgsMasker.MaskResult standalone = AgentArgsMasker.maskArgs(List.of(token));
        assertThat(standalone.changed()).isTrue();
        assertThat(standalone.args()).containsExactly("****");

        AgentArgsMasker.MaskResult assigned = AgentArgsMasker.maskArgs(List.of("--header=" + token));
        assertThat(assigned.changed()).isTrue();
        assertThat(assigned.args()).containsExactly("--header=****");
    }

    @Test
    void restoreMaskedArgsAndHasMaskedValueEnforcePositionAndFlagContext() {
        List<String> stored = List.of("--api-key=first-secret-value", "--model", "x", "--token", "second-secret-value");
        List<String> masked = AgentArgsMasker.maskArgs(stored).args();

        // Exact round-trip restores originals.
        assertThat(AgentArgsMasker.restoreMaskedArgs(masked, stored)).isEqualTo(stored);

        // Editing surrounding flags preserves secrets in order.
        List<String> edited = new ArrayList<>();
        edited.add("--verbose");
        edited.addAll(masked);
        List<String> expectedEdited = new ArrayList<>();
        expectedEdited.add("--verbose");
        expectedEdited.addAll(stored);
        assertThat(AgentArgsMasker.restoreMaskedArgs(edited, stored)).isEqualTo(expectedEdited);

        // Foreign unmatched mask stays masked and is flagged by hasMaskedValue.
        List<String> foreign = AgentArgsMasker.restoreMaskedArgs(List.of("--other-key=****"), stored);
        assertThat(AgentArgsMasker.hasMaskedValue(foreign)).isTrue();
        assertThat(AgentArgsMasker.hasMaskedValue(stored)).isFalse();

        // Dropping the first secret flag pair must not hand its secret to the second secret flag.
        List<String> twoPairs =
                List.of("--api-key", "first-secret-value", "--other-token", "second-secret-value");
        assertThat(AgentArgsMasker.restoreMaskedArgs(List.of("--other-token", "****"), twoPairs))
                .containsExactly("--other-token", "second-secret-value");

        // Moving a bare mask under a non-secret flag must NOT restore the secret.
        List<String> movedToNote = AgentArgsMasker.restoreMaskedArgs(
                List.of("--note", "****"), List.of("--password", "my-custom-pass-123"));
        assertThat(AgentArgsMasker.hasMaskedValue(movedToNote)).isTrue();

        // Bare known-shape token at index 0 restores only at index 0, not when moved after --note.
        List<String> bare = List.of("sk-abcdefghijklmnopqrstuvwx");
        assertThat(AgentArgsMasker.restoreMaskedArgs(List.of("****"), bare)).isEqualTo(bare);
        assertThat(AgentArgsMasker.hasMaskedValue(
                        AgentArgsMasker.restoreMaskedArgs(List.of("--note", "****"), bare)))
                .isTrue();
    }

    @Test
    void firstSecretArgFindsFirstCredentialOrMinusOne() {
        assertThat(AgentArgsMasker.firstSecretArg(List.of("--model", "x", "--api-key=abcdefghijkl")))
                .isEqualTo(2);
        assertThat(AgentArgsMasker.firstSecretArg(List.of("--model", "x", "--add-dir", "/var/work")))
                .isEqualTo(-1);
    }

    private static void assertMasked(List<String> input, List<String> expected, boolean expectedChanged) {
        AgentArgsMasker.MaskResult res = AgentArgsMasker.maskArgs(input);
        assertThat(res.changed()).isEqualTo(expectedChanged);
        assertThat(res.args()).isEqualTo(expected);
    }

    private static void assertUnchanged(List<String> input) {
        assertMasked(input, input, false);
    }
}
