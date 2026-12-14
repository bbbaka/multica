package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.env.MockEnvironment;

class AgentCatalogSecretsTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void kmsDeploymentsExcludeOnlyHandlersThatProjectAgentConfiguration() {
        for (String key : new String[]{"", "  ", "configured-key"}) {
            try (var context = new AnnotationConfigApplicationContext()) {
                context.setEnvironment(new MockEnvironment().withProperty("MULTICA_DATA_KEY_KMS_KEY_ID", key));
                context.register(AgentCatalogController.class, AgentCatalogSkillsRuntime.class,
                        AgentCatalogLabels.class, AgentCatalogSkills.class, AgentCatalogWorking.class);
                assertThat(context.containsBeanDefinition("agentCatalogController")).isEqualTo(key.isBlank());
                assertThat(context.containsBeanDefinition("agentCatalogSkillsRuntime")).isEqualTo(key.isBlank());
                assertThat(context.containsBeanDefinition("agentCatalogLabels")).isTrue();
                assertThat(context.containsBeanDefinition("agentCatalogSkills")).isTrue();
                assertThat(context.containsBeanDefinition("agentCatalogWorking")).isTrue();
            }
        }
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
