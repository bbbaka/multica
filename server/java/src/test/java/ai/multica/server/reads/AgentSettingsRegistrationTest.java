package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.env.MockEnvironment;

class AgentSettingsRegistrationTest {
    @Test
    void kmsRemovesBothSidesOfMcpAssignmentsAndAllEnvironmentHandlers() {
        for (String value : new String[]{"", "configured"}) {
            try (var context = new AnnotationConfigApplicationContext()) {
                context.setEnvironment(new MockEnvironment().withProperty("MULTICA_DATA_KEY_KMS_KEY_ID", value));
                context.register(WorkspaceMcpServers.class, AgentMcpAssignments.class, AgentRestoreController.class,
                        AgentEnvironmentController.class, AgentEnvironment.class, AgentBuilderSessions.class,
                        AgentBuilderRuntime.class, AgentConnectedApps.class, AgentDingTalkGroups.class);
                for (String name : new String[]{"workspaceMcpServers", "agentMcpAssignments", "agentRestoreController",
                        "agentEnvironmentController", "agentEnvironment"}) {
                    assertThat(context.containsBeanDefinition(name)).as(name).isEqualTo(value.isEmpty());
                }
                for (String name : new String[]{"agentBuilderSessions", "agentBuilderRuntime", "agentConnectedApps",
                        "agentDingTalkGroups"}) {
                    assertThat(context.containsBeanDefinition(name)).as(name).isTrue();
                }
            }
        }
    }

    @Test
    void connectedAppsRequireTheIntegrationFlagAndItsStartupConfiguration() {
        var env = new MockEnvironment().withProperty("FF_COMPOSIO_MCP_APPS", "true");
        assertThat(AgentConnectedApps.configured(env)).isFalse();
        env.setProperty("COMPOSIO_API_KEY", "sample");
        env.setProperty("COMPOSIO_STATE_SECRET", "sample");
        assertThat(AgentConnectedApps.configured(env)).isFalse();
        env.setProperty("MULTICA_APP_URL", "https://example.test");
        assertThat(AgentConnectedApps.configured(env)).isTrue();
        env.setProperty("FF_COMPOSIO_MCP_APPS", "false");
        assertThat(AgentConnectedApps.configured(env)).isFalse();
    }
}
