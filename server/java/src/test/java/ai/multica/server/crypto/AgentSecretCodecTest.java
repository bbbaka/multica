package ai.multica.server.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

class AgentSecretCodecTest {
    private final ObjectMapper json = new ObjectMapper();

    private static byte[] testKey(int fill) {
        byte[] key = new byte[32];
        Arrays.fill(key, (byte) fill);
        return key;
    }

    private static UUID testWorkspace(int fillByte) {
        byte[] raw = new byte[16];
        Arrays.fill(raw, (byte) fillByte);
        ByteBuffer buf = ByteBuffer.wrap(raw).order(ByteOrder.BIG_ENDIAN);
        return new UUID(buf.getLong(), buf.getLong());
    }

    @Test
    void fieldConstantsAndAadSuffixMatchGoByteForByte() throws Exception {
        assertThat(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV).isEqualTo("agent.custom_env");
        assertThat(AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS).isEqualTo("agent.custom_args");
        assertThat(AgentSecretCodec.FIELD_AGENT_MCP_CONFIG).isEqualTo("agent.mcp_config");
        assertThat(AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG).isEqualTo("workspace_mcp_server.config");
        assertThat(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY)
                .isEqualTo("agent_task_queue.runtime_mcp_overlay");

        UUID ws = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        byte[] suffix = AgentSecretCodec.aadSuffix(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws);

        byte[] fieldBytes = "agent.custom_env".getBytes(StandardCharsets.US_ASCII);
        byte[] expectedUuidBytes = {
            (byte) 0x00, (byte) 0x11, (byte) 0x22, (byte) 0x33,
            (byte) 0x44, (byte) 0x55, (byte) 0x66, (byte) 0x77,
            (byte) 0x88, (byte) 0x99, (byte) 0xaa, (byte) 0xbb,
            (byte) 0xcc, (byte) 0xdd, (byte) 0xee, (byte) 0xff
        };
        assertThat(suffix).hasSize(fieldBytes.length + 1 + 16);
        assertThat(Arrays.copyOfRange(suffix, 0, fieldBytes.length)).isEqualTo(fieldBytes);
        assertThat(suffix[fieldBytes.length]).isEqualTo((byte) 0x00);
        assertThat(Arrays.copyOfRange(suffix, fieldBytes.length + 1, suffix.length)).isEqualTo(expectedUuidBytes);

        // Build a raw Go ciphertext packet manually and open it via AgentSecretCodec.
        byte[] header = {0x01, 0x00, 0x01, 0x11, 0x70}; // formatV1=1, keyId=70000
        byte[] fullAad = new byte[header.length + suffix.length];
        System.arraycopy(header, 0, fullAad, 0, header.length);
        System.arraycopy(suffix, 0, fullAad, header.length, suffix.length);

        byte[] nonce = {10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120};
        byte[] plain = "{\"OPENAI_API_KEY\":\"sk-live\"}".getBytes(StandardCharsets.UTF_8);
        Cipher gcm = Cipher.getInstance("AES/GCM/NoPadding");
        gcm.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(testKey(7), "AES"), new GCMParameterSpec(128, nonce));
        gcm.updateAAD(fullAad);
        byte[] body = gcm.doFinal(plain);

        byte[] goSealed = new byte[5 + 12 + body.length];
        System.arraycopy(header, 0, goSealed, 0, 5);
        System.arraycopy(nonce, 0, goSealed, 5, 12);
        System.arraycopy(body, 0, goSealed, 17, body.length);

        AgentSecretCodec codec = AgentSecretCodec.ofStatic(Map.of(70_000, testKey(7)), true);
        assertThat(codec.readString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws, "{}", goSealed))
                .isEqualTo("{\"OPENAI_API_KEY\":\"sk-live\"}");
    }

    @Test
    void openRejectsCrossWorkspaceCrossFieldRewrittenKeyAndMissingWorkspace() {
        AgentSecretCodec codec = AgentSecretCodec.ofStatic(Map.of(1, testKey(1)), true);
        UUID ws1 = testWorkspace(1);
        UUID ws2 = testWorkspace(2);
        byte[] secret = "{\"K\":\"supersecretvalue\"}".getBytes(StandardCharsets.UTF_8);

        assertThatThrownBy(() -> codec.seal(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, null, secret))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] sealed = codec.seal(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws1, secret);
        assertThat(new String(sealed, StandardCharsets.ISO_8859_1)).doesNotContain("supersecretvalue");

        // Wrong workspace -> DecryptException without leaking secret data.
        assertThatThrownBy(() -> codec.open(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws2, sealed))
                .isInstanceOf(DecryptException.class)
                .satisfies(err -> assertThat(err.getMessage()).doesNotContain("supersecret"));

        // Wrong field -> DecryptException.
        assertThatThrownBy(() -> codec.open(AgentSecretCodec.FIELD_AGENT_MCP_CONFIG, ws1, sealed))
                .isInstanceOf(DecryptException.class);

        // Rewritten key ID when both keys share identical material -> DecryptException.
        AgentSecretCodec twoKeys = AgentSecretCodec.ofStatic(Map.of(1, testKey(1), 2, testKey(1)), true);
        byte[] rewritten = sealed.clone();
        rewritten[4] = 2;
        assertThatThrownBy(() -> twoKeys.open(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws1, rewritten))
                .isInstanceOf(DecryptException.class);
    }

    @Test
    void readAndWriteRespectWriteModesPlaceholdersAndUnconfiguredMode() {
        UUID ws = testWorkspace(3);
        AgentSecretCodec sealedCodec = AgentSecretCodec.ofStatic(Map.of(1, testKey(1)), true);
        AgentSecretCodec plaintextModeCodec = AgentSecretCodec.ofStatic(Map.of(1, testKey(1)), false);
        AgentSecretCodec emptyKeyCodec = AgentSecretCodec.ofStatic(Map.of(), true);
        AgentSecretCodec unconfiguredCodec = AgentSecretCodec.unconfigured();

        byte[] envJson = "{\"API_KEY\":\"secret\"}".getBytes(StandardCharsets.UTF_8);
        AgentSecretCodec.Columns written = sealedCodec.write(
                AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                ws,
                envJson,
                AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT);
        assertThat(written.plainJson()).isEqualTo("{}");
        assertThat(written.sealed()).isNotNull();

        // Both sealed and plaintext-write-mode codecs read sealed values identically.
        assertThat(sealedCodec.readString(
                        AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws, written.plainJson(), written.sealed()))
                .isEqualTo("{\"API_KEY\":\"secret\"}");
        assertThat(plaintextModeCodec.readString(
                        AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws, written.plainJson(), written.sealed()))
                .isEqualTo("{\"API_KEY\":\"secret\"}");

        // Unconfigured codec rejects sealed rows with NotConfiguredException, but reads plaintext rows normally.
        assertThatThrownBy(() -> unconfiguredCodec.read(
                        AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                        ws,
                        AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT,
                        written.sealed()))
                .isInstanceOf(NotConfiguredException.class);
        assertThat(unconfiguredCodec.readString(
                        AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws, "{\"PLAIN\":\"ok\"}", null))
                .isEqualTo("{\"PLAIN\":\"ok\"}");

        // Plaintext mode, empty key table, and unconfigured mode all write plaintext and clear sealed to null.
        for (AgentSecretCodec c : List.of(plaintextModeCodec, emptyKeyCodec, unconfiguredCodec)) {
            AgentSecretCodec.Columns cols = c.write(
                    AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                    ws,
                    envJson,
                    AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT);
            assertThat(cols.plainJson()).isEqualTo("{\"API_KEY\":\"secret\"}");
            assertThat(cols.sealed()).isNull();
        }

        // Empty placeholders ({} and []) are NEVER sealed, even with leading/trailing whitespace.
        AgentSecretCodec.Columns emptyEnv = sealedCodec.write(
                AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                ws,
                " {} \n".getBytes(StandardCharsets.UTF_8),
                AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT);
        assertThat(emptyEnv.plainJson()).isEqualTo("{}");
        assertThat(emptyEnv.sealed()).isNull();

        AgentSecretCodec.Columns emptyArgs = sealedCodec.write(
                AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS,
                ws,
                " [] ".getBytes(StandardCharsets.UTF_8),
                AgentSecretCodec.PLACEHOLDER_EMPTY_ARRAY);
        assertThat(emptyArgs.plainJson()).isEqualTo("[]");
        assertThat(emptyArgs.sealed()).isNull();

        // Null placeholder (mcp_config / workspace_mcp_server.config) stores plainJson = null when sealed.
        AgentSecretCodec.Columns sealedMcp = sealedCodec.write(
                AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG,
                ws,
                "{\"type\":\"http\",\"url\":\"https://mcp.example.test\"}".getBytes(StandardCharsets.UTF_8),
                null);
        assertThat(sealedMcp.plainJson()).isNull();
        assertThat(sealedMcp.sealed()).isNotNull();

        // Null plaintext stores (null, null).
        AgentSecretCodec.Columns nullMcp =
                sealedCodec.write(AgentSecretCodec.FIELD_AGENT_MCP_CONFIG, ws, null, null);
        assertThat(nullMcp.plainJson()).isNull();
        assertThat(nullMcp.sealed()).isNull();
    }

    @Test
    void writeAndSealJsonFailRetryablyWhenKeysExistInTableButZeroUnwrap() {
        UUID ws = testWorkspace(1);
        DataKeyKeyring.KeyStore storeWithOneKey =
                () -> List.of(new DataKeyKeyring.KeyRow(1, "wrapped-1".getBytes(StandardCharsets.UTF_8)));
        DataKeyUnwrapper refusingKms = (id, wrapped) -> {
            throw new DataKeyException("AccessDeniedException");
        };

        try (DataKeyKeyring keyring = new DataKeyKeyring(
                storeWithOneKey,
                refusingKms,
                Duration.ofHours(1),
                Duration.ofMinutes(1),
                Duration.ofSeconds(10),
                Instant::now,
                false)) {
            AgentSecretCodec sealedMode = new AgentSecretCodec(keyring, true);
            assertThat(sealedMode.isConfigured()).isTrue();
            assertThat(sealedMode.hasKey()).isFalse();
            assertThat(sealedMode.writesSealed()).isFalse();

            byte[] secret = "{\"K\":\"v\"}".getBytes(StandardCharsets.UTF_8);
            assertThatThrownBy(() -> sealedMode.write(
                            AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                            ws,
                            secret,
                            AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT))
                    .isInstanceOf(KeyUnavailableException.class)
                    .satisfies(err -> assertThat(AgentSecretCodec.isRetryable(err)).isTrue());

            assertThatThrownBy(() -> sealedMode.sealJson(
                            AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, "{\"mcpServers\":{}}"))
                    .isInstanceOf(KeyUnavailableException.class);

            // Empty placeholder still writes cleanly without needing a key.
            AgentSecretCodec.Columns empty = sealedMode.write(
                    AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                    ws,
                    AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT,
                    AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT);
            assertThat(empty.plainJson()).isEqualTo("{}");
            assertThat(empty.sealed()).isNull();

            // Plaintext rollback mode writes plaintext even when keys fail to unwrap.
            AgentSecretCodec plaintextMode = new AgentSecretCodec(keyring, false);
            AgentSecretCodec.Columns plain = plaintextMode.write(
                    AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                    ws,
                    secret,
                    AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT);
            assertThat(plain.plainJson()).isEqualTo("{\"K\":\"v\"}");
            assertThat(plain.sealed()).isNull();
        }
    }

    @Test
    void sealJsonAndOpenJsonMatchGoRawStdBase64Envelope() throws Exception {
        UUID ws = testWorkspace(4);
        AgentSecretCodec codec = AgentSecretCodec.ofStatic(Map.of(1, testKey(1)), true);
        String overlay = "{\"mcpServers\":{\"composio\":{\"url\":\"https://example.test/x\"}}}";

        String envelope = codec.sealJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, overlay);
        assertThat(AgentSecretCodec.isSealedJson(envelope)).isTrue();
        assertThat(envelope).doesNotContain("example.test");

        // Must be a valid JSON string starting with "multica-sealed:v1:" and NO '=' base64 padding.
        JsonNode node = json.readTree(envelope);
        assertThat(node.isTextual()).isTrue();
        assertThat(node.textValue()).startsWith("multica-sealed:v1:").doesNotContain("=");

        String rawPayload = node.textValue().substring("multica-sealed:v1:".length());
        byte[] decodedSealed = Base64.getDecoder().decode(rawPayload);
        assertThat(AgentSecretCodec.keyIdOf(decodedSealed)).hasValue(1);

        // Round-trip openJson.
        assertThat(codec.openJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, envelope))
                .isEqualTo(overlay);

        // Legacy plaintext JSON objects, blank strings, and null pass through unchanged.
        assertThat(codec.openJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, overlay))
                .isEqualTo(overlay);
        assertThat(codec.openJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, null)).isNull();
        assertThat(codec.sealJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, "   ")).isEqualTo("   ");

        // Wrong workspace fails authentication.
        assertThatThrownBy(() -> codec.openJson(
                        AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, testWorkspace(5), envelope))
                .isInstanceOf(DecryptException.class);

        // Unconfigured codec fails on sealed envelope with NotConfiguredException.
        assertThatThrownBy(() -> AgentSecretCodec.unconfigured()
                        .openJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, envelope))
                .isInstanceOf(NotConfiguredException.class);

        // '=' padding or corrupt base64 in a sealed JSON envelope throws MalformedException.
        assertThatThrownBy(() -> codec.openJson(
                        AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, "\"multica-sealed:v1:YWJj=\""))
                .isInstanceOf(MalformedException.class);
        assertThatThrownBy(() -> codec.openJson(
                        AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, "\"multica-sealed:v1:not!base64\""))
                .isInstanceOf(MalformedException.class);

        // Plaintext write mode leaves overlay unsealed.
        AgentSecretCodec plaintextCodec = AgentSecretCodec.ofStatic(Map.of(1, testKey(1)), false);
        assertThat(plaintextCodec.sealJson(AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, ws, overlay))
                .isEqualTo(overlay);
    }

    @Test
    void parseWriteModeAcceptsSealedAndPlaintextAndRejectsInvalidValues() {
        assertThat(AgentSecretCodec.parseWriteMode(null)).isTrue();
        assertThat(AgentSecretCodec.parseWriteMode("")).isTrue();
        assertThat(AgentSecretCodec.parseWriteMode(" sealed ")).isTrue();
        assertThat(AgentSecretCodec.parseWriteMode("plaintext")).isFalse();

        assertThatThrownBy(() -> AgentSecretCodec.parseWriteMode("disabled"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("agentsecret: MULTICA_AGENT_SECRET_WRITE_MODE must be \"sealed\" or \"plaintext\"");
    }
}
