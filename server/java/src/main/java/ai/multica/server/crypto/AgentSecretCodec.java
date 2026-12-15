package ai.multica.server.crypto;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Seals and opens secret-bearing agent and workspace MCP configuration columns using shared data keys.
 *
 * <p>When {@code MULTICA_DATA_KEY_KMS_KEY_ID} is blank, this codec operates in unconfigured plaintext mode:
 * writes store plaintext with {@code null} sealed columns, and reading a row with a non-empty {@code *_sealed}
 * column throws {@link NotConfiguredException}.
 */
@Component
public final class AgentSecretCodec {
    private static final Logger LOG = LoggerFactory.getLogger(AgentSecretCodec.class);

    public static final String FIELD_AGENT_CUSTOM_ENV = "agent.custom_env";
    public static final String FIELD_AGENT_CUSTOM_ARGS = "agent.custom_args";
    public static final String FIELD_AGENT_MCP_CONFIG = "agent.mcp_config";
    public static final String FIELD_WORKSPACE_MCP_SERVER_CONFIG = "workspace_mcp_server.config";
    public static final String FIELD_TASK_RUNTIME_MCP_OVERLAY = "agent_task_queue.runtime_mcp_overlay";

    public static final String ENV_WRITE_MODE = "MULTICA_AGENT_SECRET_WRITE_MODE";
    public static final String WRITE_MODE_SEALED = "sealed";
    public static final String WRITE_MODE_PLAINTEXT = "plaintext";
    public static final String ENVELOPE_PREFIX = "multica-sealed:v1:";

    public static final byte[] PLACEHOLDER_EMPTY_OBJECT = "{}".getBytes(StandardCharsets.UTF_8);
    public static final byte[] PLACEHOLDER_EMPTY_ARRAY = "[]".getBytes(StandardCharsets.UTF_8);

    private static final String COUNT_KEYS_SQL = "SELECT COUNT(*)::bigint FROM data_encryption_key";
    private static final String HAS_SEALED_SECRETS_SQL = """
            SELECT EXISTS (
                SELECT 1 FROM agent
                WHERE custom_env_sealed IS NOT NULL OR custom_args_sealed IS NOT NULL OR mcp_config_sealed IS NOT NULL
            ) OR EXISTS (
                SELECT 1 FROM workspace_mcp_server WHERE config_sealed IS NOT NULL
            ) AS present
            """;

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /**
     * Pair of values to persist into {@code (<column>, <column>_sealed)} for a secret-bearing JSONB column.
     */
    public record Columns(String plainJson, byte[] sealed) {}

    private final DataKeyKeyring keyring;
    private final boolean writeSealed;
    private final JdbcClient jdbc;
    private volatile boolean missingConfiguration;

    @Autowired
    public AgentSecretCodec(
            Environment env,
            ObjectProvider<DataKeyKeyring> keyringProvider,
            ObjectProvider<JdbcClient> jdbcProvider) {
        this.writeSealed = parseWriteMode(env == null ? "" : env.getProperty(ENV_WRITE_MODE, ""));
        this.keyring = keyringProvider == null ? null : keyringProvider.getIfAvailable();
        this.jdbc = jdbcProvider == null ? null : jdbcProvider.getIfAvailable();
    }

    public AgentSecretCodec(DataKeyKeyring keyring, boolean writeSealed) {
        this(keyring, writeSealed, null);
    }

    public AgentSecretCodec(DataKeyKeyring keyring, boolean writeSealed, JdbcClient jdbc) {
        this.keyring = keyring;
        this.writeSealed = writeSealed;
        this.jdbc = jdbc;
    }

    /**
     * Builds an unconfigured codec equivalent to an unset {@code MULTICA_DATA_KEY_KMS_KEY_ID}.
     */
    public static AgentSecretCodec unconfigured() {
        return new AgentSecretCodec(null, true, null);
    }

    /**
     * Builds an unconfigured codec backed by {@link JdbcClient} for {@link #validateStartupState()}.
     */
    public static AgentSecretCodec unconfigured(JdbcClient jdbc) {
        return new AgentSecretCodec(null, true, jdbc);
    }

    /**
     * Builds a codec backed by static fixed 32-byte AES-256 keys (for unit tests and offline tools).
     */
    public static AgentSecretCodec ofStatic(Map<Integer, byte[]> keys, boolean writeSealed) {
        return new AgentSecretCodec(DataKeyKeyring.ofStatic(keys), writeSealed, null);
    }

    /**
     * Parses {@code MULTICA_AGENT_SECRET_WRITE_MODE}: {@code ""} or {@code "sealed"} returns {@code true};
     * {@code "plaintext"} returns {@code false}; any other value throws {@link IllegalArgumentException}.
     */
    public static boolean parseWriteMode(String raw) {
        String mode = raw == null ? "" : raw.strip();
        return switch (mode) {
            case "", WRITE_MODE_SEALED -> true;
            case WRITE_MODE_PLAINTEXT -> false;
            default -> throw new IllegalArgumentException(
                    "agentsecret: " + ENV_WRITE_MODE + " must be \"" + WRITE_MODE_SEALED + "\" or \""
                            + WRITE_MODE_PLAINTEXT + "\"");
        };
    }

    /**
     * Reports whether {@code error} (or any cause) represents a transient missing-key condition
     * ({@link KeyUnavailableException}).
     */
    public static boolean isRetryable(Throwable error) {
        Set<Throwable> seen = new HashSet<>();
        Throwable current = error;
        while (current != null && seen.add(current)) {
            if (current instanceof DataKeyException dke && dke.isRetryable()) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * Extracts the positive key ID from a V1 sealed header, or {@link OptionalInt#empty()} if invalid.
     */
    public static OptionalInt keyIdOf(byte[] sealed) {
        return DataKeyKeyring.keyIdOf(sealed);
    }

    /**
     * Reports whether {@code storedJson} is a {@code "multica-sealed:v1:..."} JSON string envelope.
     */
    public static boolean isSealedJson(String storedJson) {
        return envelopePayload(storedJson) != null;
    }

    /**
     * Reports whether {@code storedJson} is a {@code "multica-sealed:v1:..."} JSON string envelope.
     */
    public static boolean isSealedJson(byte[] storedJson) {
        if (storedJson == null || storedJson.length == 0) {
            return false;
        }
        return isSealedJson(new String(storedJson, StandardCharsets.UTF_8));
    }

    /**
     * Builds the AAD suffix {@code field_ascii || 0x00 || workspace_uuid_16_big_endian_bytes}
     * matching Go {@code agentsecret.sealContext}.
     */
    public static byte[] aadSuffix(String field, UUID workspaceId) {
        if (field == null || field.isEmpty()) {
            throw new IllegalArgumentException("agentsecret: field is required");
        }
        if (workspaceId == null) {
            throw new IllegalArgumentException("agentsecret: workspace id is required");
        }
        byte[] fieldBytes = field.getBytes(StandardCharsets.US_ASCII);
        byte[] suffix = new byte[fieldBytes.length + 1 + 16];
        System.arraycopy(fieldBytes, 0, suffix, 0, fieldBytes.length);
        suffix[fieldBytes.length] = 0x00;
        ByteBuffer.wrap(suffix, fieldBytes.length + 1, 16)
                .order(ByteOrder.BIG_ENDIAN)
                .putLong(workspaceId.getMostSignificantBits())
                .putLong(workspaceId.getLeastSignificantBits());
        return suffix;
    }

    /**
     * Reports whether data-key encryption is configured.
     */
    public boolean isConfigured() {
        return keyring != null;
    }

    /**
     * Reports whether at least one data key is loaded for sealing.
     */
    public boolean hasKey() {
        return keyring != null && keyring.hasKey();
    }

    /**
     * Reports whether new writes are encrypted ({@code hasKey() && writeMode == "sealed"}).
     */
    public boolean writesSealed() {
        return hasKey() && writeSealed;
    }

    /**
     * Returns the highest loaded key ID used to seal new values, or {@code 0} when none.
     */
    public int latestKeyId() {
        return keyring == null ? 0 : keyring.latestKeyId();
    }

    /**
     * Returns the number of loaded data keys.
     */
    public int keyCount() {
        return keyring == null ? 0 : keyring.keyCount();
    }

    /**
     * Returns the underlying {@link DataKeyKeyring}, or {@code null} when encryption is not configured.
     */
    public DataKeyKeyring keyring() {
        return keyring;
    }

    /**
     * Reloads the key table immediately if configured.
     */
    public void reload() {
        if (keyring != null) {
            keyring.reload();
        }
    }

    /**
     * Encrypts {@code plaintext} for {@code (field, workspaceId)} using the newest loaded key.
     */
    public byte[] seal(String field, UUID workspaceId, byte[] plaintext) {
        if (keyring == null) {
            throw new NotConfiguredException();
        }
        return keyring.seal(plaintext, aadSuffix(field, workspaceId));
    }

    /**
     * Decrypts {@code sealed} for {@code (field, workspaceId)}.
     */
    public byte[] open(String field, UUID workspaceId, byte[] sealed) {
        if (keyring == null) {
            throw new NotConfiguredException();
        }
        return keyring.open(sealed, aadSuffix(field, workspaceId));
    }

    /**
     * Reads the effective plaintext bytes of a {@code (plain, sealed)} column pair.
     * When {@code sealed} is {@code null} or empty, returns {@code plain} directly.
     */
    public byte[] read(String field, UUID workspaceId, byte[] plain, byte[] sealed) {
        if (sealed == null || sealed.length == 0) {
            return plain;
        }
        return open(field, workspaceId, sealed);
    }

    /**
     * Convenience string variant of {@link #read(String, UUID, byte[], byte[])} for JDBC JSONB + BYTEA pairs.
     */
    public String readString(String field, UUID workspaceId, String plainJson, byte[] sealed) {
        if (sealed == null || sealed.length == 0) {
            return plainJson;
        }
        return new String(open(field, workspaceId, sealed), StandardCharsets.UTF_8);
    }

    /**
     * Computes the {@code (plainJson, sealed)} column values to store for {@code plaintext}.
     *
     * <ul>
     *   <li>{@code plaintext == null} stores {@code (null, null)}.</li>
     *   <li>When writes are not sealed (and not blocked by unloaded keys), stores {@code (plaintext, null)}.</li>
     *   <li>When {@code placeholder != null} and trimmed {@code plaintext} equals {@code placeholder}
     *       (such as {@code {}} or {@code []}), stores {@code (placeholder, null)} without sealing.</li>
     *   <li>When {@code data_encryption_key} has rows in sealed write mode yet zero keys unwrapped,
     *       throws retryable {@link KeyUnavailableException}.</li>
     *   <li>Otherwise seals {@code plaintext} and stores {@code (placeholder, sealedBytes)}.</li>
     * </ul>
     */
    public Columns write(String field, UUID workspaceId, byte[] plaintext, byte[] placeholder) {
        if (plaintext == null) {
            return new Columns(null, null);
        }
        if (!writesSealed() && !cannotSeal()) {
            return new Columns(new String(plaintext, StandardCharsets.UTF_8), null);
        }
        String placeholderJson = placeholder == null ? null : new String(placeholder, StandardCharsets.UTF_8);
        if (placeholder != null && matchesPlaceholder(plaintext, placeholder)) {
            return new Columns(placeholderJson, null);
        }
        if (!writesSealed()) {
            throw new KeyUnavailableException();
        }
        byte[] sealed = seal(field, workspaceId, plaintext);
        return new Columns(placeholderJson, sealed);
    }

    /**
     * Convenience string wrapper for {@link #write(String, UUID, byte[], byte[])}.
     */
    public Columns writeString(String field, UUID workspaceId, String plaintextJson, String placeholderJson) {
        return write(
                field,
                workspaceId,
                plaintextJson == null ? null : plaintextJson.getBytes(StandardCharsets.UTF_8),
                placeholderJson == null ? null : placeholderJson.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Seals {@code rawJson} into a JSON string envelope {@code "\"multica-sealed:v1:<raw_std_base64>\""}
     * suitable for storing in a JSONB column (e.g. {@code agent_task_queue.runtime_mcp_overlay}).
     * Returns {@code rawJson} unchanged when {@code rawJson} is null/blank or writes are not sealed.
     */
    public String sealJson(String field, UUID workspaceId, String rawJson) {
        if (rawJson == null || rawJson.strip().isEmpty()) {
            return rawJson;
        }
        if (!writesSealed()) {
            if (cannotSeal()) {
                throw new KeyUnavailableException();
            }
            return rawJson;
        }
        byte[] sealed = seal(field, workspaceId, rawJson.getBytes(StandardCharsets.UTF_8));
        String encoded = Base64.getEncoder().withoutPadding().encodeToString(sealed);
        return "\"" + ENVELOPE_PREFIX + encoded + "\"";
    }

    /**
     * Opens a JSONB envelope created by {@link #sealJson(String, UUID, String)}.
     * Non-envelope JSON documents (e.g. legacy plaintext JSON objects) are returned unchanged.
     */
    public String openJson(String field, UUID workspaceId, String storedJson) {
        if (storedJson == null) {
            return null;
        }
        String payload = envelopePayload(storedJson);
        if (payload == null) {
            return storedJson;
        }
        byte[] sealed = decodeRawStdBase64(payload);
        byte[] plain = open(field, workspaceId, sealed);
        return new String(plain, StandardCharsets.UTF_8);
    }

    /**
     * Byte-array variant of {@link #sealJson(String, UUID, String)}.
     */
    public byte[] sealJsonBytes(String field, UUID workspaceId, byte[] rawJson) {
        if (rawJson == null) {
            return null;
        }
        String input = new String(rawJson, StandardCharsets.UTF_8);
        if (input.strip().isEmpty()) {
            return rawJson;
        }
        String out = sealJson(field, workspaceId, input);
        return out.equals(input) ? rawJson : out.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Byte-array variant of {@link #openJson(String, UUID, String)}.
     */
    public byte[] openJsonBytes(String field, UUID workspaceId, byte[] storedJson) {
        if (storedJson == null) {
            return null;
        }
        String payload = envelopePayload(new String(storedJson, StandardCharsets.UTF_8));
        if (payload == null) {
            return storedJson;
        }
        byte[] sealed = decodeRawStdBase64(payload);
        return open(field, workspaceId, sealed);
    }

    /**
     * Validates database and KMS startup invariants matching Go's {@code loadAgentSecrets}:
     * <ul>
     *   <li>When {@code MULTICA_DATA_KEY_KMS_KEY_ID} is unset: fails if {@code data_encryption_key} is non-empty
     *       or any sealed agent/MCP rows exist in the database.</li>
     *   <li>When {@code MULTICA_DATA_KEY_KMS_KEY_ID} is set: loads and unwraps all keys in strict mode
     *       (failing if rows exist and zero unwrap), and fails if the key table is empty while sealed rows exist.</li>
     * </ul>
     */
    public void validateStartupState() {
        if (keyring != null) {
            keyring.validateStartupState();
            if (!hasKey()) {
                if (jdbc != null && queryHasSealedSecrets()) {
                    throw new IllegalStateException(
                            "the database holds encrypted agent settings but the data_encryption_key table has no usable key");
                }
                LOG.warn(
                        "agent secret encryption is configured but the data_encryption_key table is empty: "
                                + "agent settings are stored unencrypted until a key is added");
            } else {
                LOG.info(
                        "agent secret encryption enabled: keys={}, latest_key_id={}, write_mode={}",
                        keyCount(),
                        latestKeyId(),
                        writesSealed() ? WRITE_MODE_SEALED : WRITE_MODE_PLAINTEXT);
            }
            return;
        }

        if (jdbc == null) {
            return;
        }
        long keyRows = queryKeyCount();
        boolean sealedPresent = queryHasSealedSecrets();
        if (keyRows > 0 || sealedPresent) {
            throw new IllegalStateException(
                    "the database holds agent secret keys or encrypted agent settings but "
                            + DataKeyKeyring.ENV_KMS_KEY_ID
                            + " is not set");
        }
        LOG.warn("agent secret encryption is not configured: agent env, args and MCP config are stored unencrypted");
    }

    /** Block new plaintext writes immediately while an unconfigured replica drains. */
    boolean checkForKeyActivation() {
        if (keyring == null && jdbc != null && queryKeyCount() > 0) missingConfiguration = true;
        return missingConfiguration;
    }

    private boolean cannotSeal() {
        return missingConfiguration || (keyring != null && writeSealed && keyring.inUse() && !keyring.hasKey());
    }

    private long queryKeyCount() {
        Long count = jdbc.sql(COUNT_KEYS_SQL).query(Long.class).single();
        return count == null ? 0L : count;
    }

    private boolean queryHasSealedSecrets() {
        Boolean present = jdbc.sql(HAS_SEALED_SECRETS_SQL).query(Boolean.class).single();
        return Boolean.TRUE.equals(present);
    }

    private static boolean matchesPlaceholder(byte[] plaintext, byte[] placeholder) {
        byte[] trimmed = new String(plaintext, StandardCharsets.UTF_8).strip().getBytes(StandardCharsets.UTF_8);
        return Arrays.equals(trimmed, placeholder);
    }

    private static String envelopePayload(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.strip();
        if (trimmed.length() < 2 || trimmed.charAt(0) != '"') {
            return null;
        }
        JsonNode node;
        try {
            node = JSON.readTree(trimmed);
        } catch (JsonProcessingException e) {
            return null;
        }
        if (node == null || !node.isTextual()) {
            return null;
        }
        String text = node.textValue();
        if (!text.startsWith(ENVELOPE_PREFIX)) {
            return null;
        }
        return text.substring(ENVELOPE_PREFIX.length());
    }

    private static byte[] decodeRawStdBase64(String payload) {
        if (payload.indexOf('=') >= 0 || payload.length() % 4 == 1) {
            throw new MalformedException();
        }
        for (int i = 0; i < payload.length(); i++) {
            char c = payload.charAt(i);
            boolean valid = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '+'
                    || c == '/';
            if (!valid) {
                throw new MalformedException();
            }
        }
        try {
            return Base64.getDecoder().decode(payload);
        } catch (IllegalArgumentException e) {
            throw new MalformedException();
        }
    }
}
