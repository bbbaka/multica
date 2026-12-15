package ai.multica.server.redact;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.Test;

class RedactTest {
    @Test
    void masksDirectAndEncodedSecretsWhileLeavingOrdinaryTextAlone() {
        String token = "mat_" + "a0".repeat(20);
        assertThat(Redact.text("run\\n" + token)).isEqualTo("run\\n[REDACTED_MULTICA_TOKEN]");
        String once = encode("example token=" + "b".repeat(40) + " stored");
        assertThat(Redact.text(once)).isEqualTo("[REDACTED BASE64 SECRET]");
        assertThat(Redact.text(encode(once))).isEqualTo("[REDACTED BASE64 SECRET]");
        assertThat(Redact.text(once.substring(0, 28) + "\r\n" + once.substring(28)))
                .isEqualTo("[REDACTED BASE64 SECRET]");
        String ordinary = encode("a normal fixture without private contents");
        assertThat(Redact.text(ordinary)).isEqualTo(ordinary);
        assertThat(Redact.text("short question?")).isEqualTo("short question?");
    }

    @Test
    void toolArgumentsAreCopiedAndBounded() {
        var root = new ObjectMapper().createObjectNode();
        root.putArray("items").addObject().put("input", "password=fixture").put("qty", 2);
        var deep = root.putObject("deep");
        for (int i = 0; i < 35; i++) deep = deep.putObject("child");
        deep.put("value", "private");
        root.put("ex\0ample", "a\0b");
        var copy = Redact.input(root);
        assertThat(copy.at("/items/0/input").asText()).isEqualTo("[REDACTED CREDENTIAL]");
        assertThat(copy.at("/items/0/qty").asInt()).isEqualTo(2);
        assertThat(copy.path("example").asText()).isEqualTo("ab");
        assertThat(copy.toString()).contains("[REDACTED DEPTH LIMIT]").doesNotContain("private");
        assertThat(root.at("/items/0/input").asText()).isEqualTo("password=fixture");
    }

    private String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
}
