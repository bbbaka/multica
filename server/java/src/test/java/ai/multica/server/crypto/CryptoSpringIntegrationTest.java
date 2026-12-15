package ai.multica.server.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.ServerApplication;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.Arrays;
import java.util.UUID;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;

class CryptoSpringIntegrationTest {

    @Nested
    @SpringBootTest(
            classes = ServerApplication.class,
            properties = {
                "DATABASE_URL=postgres://localhost:1/unused",
                "REDIS_URL=",
                "MULTICA_DATA_KEY_KMS_KEY_ID="
            })
    class UnconfiguredStubDatabaseContextTest {
        @Autowired AgentSecretCodec codec;
        @Autowired AgentArgsMasker masker;

        @Test
        void bootsWithoutQueryingUnusedDatabaseAndWritesPlaintext() {
            assertThat(masker).isNotNull();
            assertThat(codec.isConfigured()).isFalse();
            assertThat(codec.hasKey()).isFalse();
            assertThat(codec.writesSealed()).isFalse();

            AgentSecretCodec.Columns cols = codec.write(
                    AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                    UUID.randomUUID(),
                    "{\"A\":\"1\"}".getBytes(StandardCharsets.UTF_8),
                    AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT);
            assertThat(cols.plainJson()).isEqualTo("{\"A\":\"1\"}");
            assertThat(cols.sealed()).isNull();
        }
    }

    @Nested
    @SpringBootTest(
            classes = ServerApplication.class,
            properties = {
                "DATABASE_URL=postgres://localhost:1/unused",
                "REDIS_URL=",
                "MULTICA_DATA_KEY_KMS_KEY_ID=arn:aws:kms:us-east-1:111122223333:key/stub-test"
            })
    class ConfiguredStubDatabaseContextTest {
        @Autowired AgentSecretCodec codec;
        @Autowired DataKeyKeyring keyring;

        @Test
        void bootsLazilyEvenWhenKmsIsConfiguredAgainstUnusedDatabaseUrl() {
            assertThat(codec.isConfigured()).isTrue();
            assertThat(keyring).isNotNull();
        }
    }

    @Nested
    @SpringBootTest(
            classes = {ServerApplication.class, DatabaseBackedKeyringTest.FakeKmsConfig.class},
            properties = {
                "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
                "REDIS_URL=",
                "MULTICA_DATA_KEY_KMS_KEY_ID=arn:aws:kms:us-east-1:111122223333:key/regression-test"
            })
    @EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
    @Transactional
    class DatabaseBackedKeyringTest {
        @TestConfiguration
        static class FakeKmsConfig {
            @Bean
            DataKeyUnwrapper testDataKeyUnwrapper() {
                return (keyId, wrappedKey) -> {
                    String expected = "pg-wrapped-" + keyId;
                    if (!expected.equals(new String(wrappedKey, StandardCharsets.UTF_8))) {
                        throw new DataKeyException("InvalidCiphertextException");
                    }
                    byte[] raw = new byte[32];
                    Arrays.fill(raw, (byte) (keyId & 0x7f));
                    return raw;
                };
            }
        }

        @Autowired JdbcClient jdbc;
        @Autowired AgentSecretCodec codec;
        @Autowired DataKeyKeyring keyring;

        @Test
        void loadsKeysFromPostgresSealsAgentColumnsAndValidatesStartupState() {
            int keyId1 = 910_001;
            int keyId2 = 910_002;
            jdbc.sql("INSERT INTO data_encryption_key (id, wrapped_key) VALUES (:id, :wrapped)")
                    .param("id", keyId1)
                    .param("wrapped", ("pg-wrapped-" + keyId1).getBytes(StandardCharsets.UTF_8), Types.BINARY)
                    .update();

            codec.validateStartupState();
            assertThat(codec.hasKey()).isTrue();
            assertThat(codec.latestKeyId()).isGreaterThanOrEqualTo(keyId1);

            UUID workspaceId = UUID.randomUUID();
            UUID userId = UUID.randomUUID();
            UUID agentId = UUID.randomUUID();
            jdbc.sql("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (:id, 'Crypto', :slug, 'CRY')")
                    .param("id", workspaceId)
                    .param("slug", "crypto-" + workspaceId)
                    .update();
            jdbc.sql("INSERT INTO \"user\" (id, name, email) VALUES (:id, 'Crypto User', :email)")
                    .param("id", userId)
                    .param("email", userId + "@example.test")
                    .update();

            AgentSecretCodec.Columns envCols = codec.writeString(
                    AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                    workspaceId,
                    "{\"OPENAI_API_KEY\":\"sk-secret-from-pg\"}",
                    "{}");
            assertThat(envCols.plainJson()).isEqualTo("{}");
            assertThat(envCols.sealed()).isNotNull();

            jdbc.sql("""
                    INSERT INTO agent (id, workspace_id, name, kind, runtime_mode, owner_id, permission_mode,
                        custom_env, custom_env_sealed)
                    VALUES (:id, :ws, 'SealedAgent', 'user', 'local', :owner, 'private',
                        :plain::jsonb, :sealed)
                    """)
                    .param("id", agentId)
                    .param("ws", workspaceId)
                    .param("owner", userId)
                    .param("plain", envCols.plainJson())
                    .param("sealed", envCols.sealed(), Types.BINARY)
                    .update();

            // Rotate by adding keyId2 without explicitly calling reload: miss-reload opens values sealed under keyId2!
            jdbc.sql("INSERT INTO data_encryption_key (id, wrapped_key) VALUES (:id, :wrapped)")
                    .param("id", keyId2)
                    .param("wrapped", ("pg-wrapped-" + keyId2).getBytes(StandardCharsets.UTF_8), Types.BINARY)
                    .update();

            byte[] key2Material = new byte[32];
            Arrays.fill(key2Material, (byte) (keyId2 & 0x7f));
            AgentSecretCodec replica2Codec =
                    AgentSecretCodec.ofStatic(java.util.Map.of(keyId2, key2Material), true);
            byte[] sealedByReplica2 = replica2Codec.seal(
                    AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS,
                    workspaceId,
                    "[\"--api-key=secret12345\"]".getBytes(StandardCharsets.UTF_8));

            assertThat(codec.readString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS, workspaceId, "[]", sealedByReplica2))
                    .isEqualTo("[\"--api-key=secret12345\"]");

            // Read persisted BYTEA back from Postgres and decrypt.
            String decryptedEnv = jdbc.sql(
                            "SELECT custom_env, custom_env_sealed FROM agent WHERE id = :id")
                    .param("id", agentId)
                    .query((rs, rowNum) -> codec.readString(
                            AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                            workspaceId,
                            rs.getString("custom_env"),
                            rs.getBytes("custom_env_sealed")))
                    .single();
            assertThat(decryptedEnv).isEqualTo("{\"OPENAI_API_KEY\":\"sk-secret-from-pg\"}");

            // Unconfigured codec against a DB holding keys/sealed values refuses startup validation.
            AgentSecretCodec unconfiguredWithDb = AgentSecretCodec.unconfigured(jdbc);
            assertThatThrownBy(unconfiguredWithDb::validateStartupState)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("MULTICA_DATA_KEY_KMS_KEY_ID is not set");
        }
    }
}
