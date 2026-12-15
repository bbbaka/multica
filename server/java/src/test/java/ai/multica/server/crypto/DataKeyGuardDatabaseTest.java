package ai.multica.server.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ai.multica.server.IsolatedTestSchema;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.dao.DataAccessResourceFailureException;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "MULTICA_DATA_KEY_KMS_KEY_ID="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class DataKeyGuardDatabaseTest {
    @Autowired JdbcConnectionDetails database;

    private IsolatedTestSchema schema() {
        return new IsolatedTestSchema(database, "data_encryption_key", "workspace_mcp_server", "agent");
    }

    private ApplicationContextRunner runner(AgentSecretCodec codec, String role) {
        return new ApplicationContextRunner()
                .withBean(AgentSecretCodec.class, () -> codec)
                .withUserConfiguration(DataKeyGuard.class)
                .withPropertyValues(role + "=true");
    }

    @Test
    void primaryAndWorkersRejectAKeyTableWithoutKmsAndCannotIgnoreSealedRows() {
        try (var schema = schema()) {
            var codec = AgentSecretCodec.unconfigured(schema.client);
            schema.db.update("INSERT INTO data_encryption_key(id, wrapped_key) VALUES (1, ?)", new byte[]{1});
            for (String role : new String[]{"MULTICA_JAVA_PRIMARY", "MULTICA_JAVA_WORKERS"}) {
                runner(codec, role).run(context -> assertThat(context.getStartupFailure())
                        .hasMessageContaining("MULTICA_DATA_KEY_KMS_KEY_ID is not set"));
            }
            schema.db.update("DELETE FROM data_encryption_key WHERE id=1");
            schema.db.update("""
                    INSERT INTO agent(workspace_id, name, runtime_mode, owner_id, status, custom_env_sealed)
                    VALUES (?, 'Secret test', 'local', ?, 'idle', ?)
                    """, UUID.randomUUID(), UUID.randomUUID(), new byte[]{1});
            runner(codec, "MULTICA_JAVA_PRIMARY").run(context -> assertThat(context.getStartupFailure())
                    .hasMessageContaining("MULTICA_DATA_KEY_KMS_KEY_ID is not set"));
            try (var ring = new DataKeyKeyring(schema.client, (id, wrapped) -> new byte[32], Duration.ofMinutes(1))) {
                runner(new AgentSecretCodec(ring, true, schema.client), "MULTICA_JAVA_PRIMARY")
                        .run(context -> assertThat(context.getStartupFailure()).hasMessageContaining("no usable key"));
            }
        }
    }

    @Test
    void aReplicaDrainsAndRejectsNewPlaintextWhenTheFirstKeyAppears() {
        try (var schema = schema()) {
            var codec = AgentSecretCodec.unconfigured(schema.client);
            runner(codec, "MULTICA_JAVA_PRIMARY").run(context -> {
                var guard = context.getBean(DataKeyGuard.class);
                var application = context.getSourceApplicationContext();
                guard.check();
                assertThat(application.isActive()).isTrue();
                schema.db.update("INSERT INTO data_encryption_key(id, wrapped_key) VALUES (1, ?)", new byte[]{2});
                guard.check();
                assertThat(application.isActive()).isFalse();
                var ws = UUID.randomUUID();
                assertThatThrownBy(() -> codec.write(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws,
                        "{\"test\":\"value\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        AgentSecretCodec.PLACEHOLDER_EMPTY_OBJECT)).isInstanceOf(KeyUnavailableException.class);
                assertThatThrownBy(() -> codec.sealJson(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ws, "{\"test\":\"value\"}"))
                        .isInstanceOf(KeyUnavailableException.class);
            });
            try (var ring = new DataKeyKeyring(schema.client, (id, wrapped) -> new byte[32], Duration.ofMinutes(1))) {
                var configured = new AgentSecretCodec(ring, true, schema.client);
                runner(configured, "MULTICA_JAVA_PRIMARY").run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(configured.latestKeyId()).isEqualTo(1);
                    context.getBean(DataKeyGuard.class).check();
                    assertThat(context.isActive()).isTrue();
                    assertThat(configured.writesSealed()).isTrue();
                });
            }
        }
    }

    @Test
    void transientDatabaseFailuresLeaveTheWatcherActive() {
        var codec = mock(AgentSecretCodec.class);
        when(codec.checkForKeyActivation()).thenThrow(new DataAccessResourceFailureException("test outage")).thenReturn(true);
        runner(codec, "MULTICA_JAVA_WORKERS").run(context -> {
            var guard = context.getBean(DataKeyGuard.class);
            var application = context.getSourceApplicationContext();
            guard.check();
            assertThat(application.isActive()).isTrue();
            guard.check();
            assertThat(application.isActive()).isFalse();
        });
    }
}
