package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ai.multica.server.crypto.AgentSecretCodec;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.env.MockEnvironment;

class AgentCatalogSecretsTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void kmsDeploymentsRegisterAllAgentCatalogHandlers() {
        for (String key : new String[]{"", "  ", "configured-key"}) {
            try (var context = new AnnotationConfigApplicationContext()) {
                context.setEnvironment(new MockEnvironment().withProperty("MULTICA_DATA_KEY_KMS_KEY_ID", key));
                context.register(AgentCatalogController.class, AgentCatalogSkillsRuntime.class,
                        AgentCatalogLabels.class, AgentCatalogSkills.class, AgentCatalogWorking.class);
                assertThat(context.containsBeanDefinition("agentCatalogController")).isTrue();
                assertThat(context.containsBeanDefinition("agentCatalogSkillsRuntime")).isTrue();
                assertThat(context.containsBeanDefinition("agentCatalogLabels")).isTrue();
                assertThat(context.containsBeanDefinition("agentCatalogSkills")).isTrue();
                assertThat(context.containsBeanDefinition("agentCatalogWorking")).isTrue();
            }
        }
    }

    @Test
    void populatesSealedAndPlaintextSecretsAndDegradesGracefullyWhenKeyMissing() throws Exception {
        byte[] rawKey = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);
        AgentSecretCodec codec = AgentSecretCodec.ofStatic(Map.of(1, rawKey), true);
        UUID workspaceId = UUID.randomUUID();
        UUID agentId = UUID.randomUUID();

        var envCols = codec.writeString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, workspaceId,
                "{\"API_KEY\":\"secret-1\",\"REGION\":\"us-east-1\"}", "{}");
        var argsCols = codec.writeString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS, workspaceId,
                "[\"--api-key\",\"super-secret-value\",\"--verbose\"]", "[]");
        var mcpCols = codec.writeString(AgentSecretCodec.FIELD_AGENT_MCP_CONFIG, workspaceId,
                "{\"docs\":{\"url\":\"https://mcp.example.test\"}}", null);

        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject("workspace_id", UUID.class)).thenReturn(workspaceId);
        when(rs.getString("id")).thenReturn(agentId.toString());
        when(rs.getString("runtime_config")).thenReturn("{\"gateway\":{\"token\":\"gw-secret\"}}");
        when(rs.getString("custom_env")).thenReturn(envCols.plainJson());
        when(rs.getBytes("custom_env_sealed")).thenReturn(envCols.sealed());
        when(rs.getString("custom_args")).thenReturn(argsCols.plainJson());
        when(rs.getBytes("custom_args_sealed")).thenReturn(argsCols.sealed());
        when(rs.getString("mcp_config")).thenReturn(mcpCols.plainJson());
        when(rs.getBytes("mcp_config_sealed")).thenReturn(mcpCols.sealed());

        var ownerView = json.createObjectNode();
        AgentCatalogSecrets.populate(json, codec, rs, ownerView, false, false, true);
        assertThat(ownerView.requiredAt("/runtime_config/gateway/token").asText()).isEqualTo("***");
        assertThat(ownerView.required("custom_env_key_count").asInt()).isEqualTo(2);
        assertThat(ownerView.required("has_custom_env").asBoolean()).isTrue();
        assertThat(ownerView.required("custom_args"))
                .isEqualTo(json.readTree("[\"--api-key\",\"super-secret-value\",\"--verbose\"]"));
        assertThat(ownerView.requiredAt("/mcp_config/docs/url").asText()).isEqualTo("https://mcp.example.test");
        assertThat(ownerView.required("mcp_config_redacted").asBoolean()).isFalse();

        var redactedView = json.createObjectNode();
        AgentCatalogSecrets.populate(json, codec, rs, redactedView, true, false, false);
        assertThat(redactedView.required("custom_args"))
                .isEqualTo(json.readTree("[\"--api-key\",\"****\",\"--verbose\"]"));
        assertThat(redactedView.required("custom_args_redacted").asBoolean()).isTrue();
        assertThat(redactedView.required("mcp_config").isNull()).isTrue();
        assertThat(redactedView.required("mcp_config_redacted").asBoolean()).isTrue();

        var unconfiguredView = json.createObjectNode();
        AgentCatalogSecrets.populate(json, AgentSecretCodec.unconfigured(), rs, unconfiguredView, true, false, false);
        assertThat(unconfiguredView.required("custom_env_key_count").asInt()).isZero();
        assertThat(unconfiguredView.required("has_custom_env").asBoolean()).isFalse();
        assertThat(unconfiguredView.required("custom_args")).isEqualTo(json.createArrayNode());
        assertThat(unconfiguredView.required("mcp_config").isNull()).isTrue();
        assertThat(unconfiguredView.required("mcp_config_redacted").asBoolean()).isFalse();

        assertThat(AgentMcpAssignments.transport(codec, workspaceId, UUID.randomUUID(),
                null, codec.seal(AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG, workspaceId,
                        "{\"type\":\"streamable-http\",\"url\":\"https://mcp.example.test\"}".getBytes(StandardCharsets.UTF_8))))
                .isEqualTo("http");
        assertThat(AgentMcpAssignments.transport(AgentSecretCodec.unconfigured(), workspaceId, UUID.randomUUID(),
                null, new byte[]{1, 2, 3})).isEqualTo("unknown");
    }

    @Test
    void masksOnlyCredentialValuesAndRetainsNonSecretFlagsAndReferences() throws Exception {
        var args = (ArrayNode) json.readTree("""
                ["--api-key","fake-for-test","--profile","sample","--accessToken=abcdefgh",
                "--password","--env_key=API_KEY","--key","/local/my-file","--key=$NAME",
                "EXAMPLE_PASSWORD='abcdefgh'","--header=Authorization: example","--name","Bearer test",
                "--secret=x","--token=****","--credential","演示值"]
                """);
        assertThat(AgentCatalogSecrets.mask(args)).isTrue();
        assertThat(args).isEqualTo(json.readTree("""
                ["--api-key","****","--profile","sample","--accessToken=****",
                "--password","--env_key=API_KEY","--key","/local/my-file","--key=$NAME",
                "EXAMPLE_PASSWORD=****","--header=****","--name","****",
                "--secret=x","--token=****","--credential","****"]
                """));
        assertThat(AgentCatalogSecrets.mask(args)).isFalse();
    }

    @Test
    void masksRecognizableValuesWithUnknownFlagNamesAndDoesNotMaskPaths() {
        var args = json.createArrayNode().add("--x=sk-" + "a".repeat(16)).add("mul_" + "a".repeat(20))
                .add("--secret=./sample.txt").add("--token=~/sample.txt").add("--key=../sample.txt")
                .add("--token=VARIABLE_NAME").add("--password=abcdefg").add("--next");
        assertThat(AgentCatalogSecrets.mask(args)).isTrue();
        assertThat(args.get(0).textValue()).isEqualTo("--x=****");
        assertThat(args.get(1).textValue()).isEqualTo("****");
        assertThat(AgentCatalogSecrets.mask(args)).isFalse();
        assertThat(args.toString()).contains("./sample.txt", "~/sample.txt", "../sample.txt", "VARIABLE_NAME", "abcdefg");
    }
}
