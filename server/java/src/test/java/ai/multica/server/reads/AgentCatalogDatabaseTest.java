package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationUtils;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS=", "FF_COMPOSIO_MCP_APPS=true",
        "MULTICA_DATA_KEY_KMS_KEY_ID="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Transactional
class AgentCatalogDatabaseTest {
    private static final String ROOT = "/api/agents/";
    private static final String WORKING = "/api/working-agents";
    @Autowired ApplicationEvents events;
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;
    @Autowired ObjectMapper json;
    private final UUID workspace = UUID.randomUUID();
    private final UUID member = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private UUID runtime;
    private UUID mine;
    private String human;
    private String admin;

    @BeforeEach
    void setup() {
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Agents', ?, 'ACT')",
                workspace, "agents-" + workspace);
        for (UUID id : List.of(member, owner)) {
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Viewer', ?)", id, id + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)",
                    workspace, id, id.equals(owner) ? "owner" : "member");
        }
        human = sessions.issue(member, member + "@example.test", "Viewer");
        admin = sessions.issue(owner, owner + "@example.test", "Viewer");
        runtime = jdbc.queryForObject("""
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Runtime', 'local', 'codex', 'online', ?) RETURNING id
                """, UUID.class, workspace, owner);
        mine = agent(member, "user", "private");
    }

    private UUID agent(UUID user, String kind, String mode) {
        return jdbc.queryForObject("""
                INSERT INTO agent (workspace_id, name, kind, runtime_mode, owner_id, permission_mode)
                VALUES (?, ?, ?, 'local', ?, ?) RETURNING id
                """, UUID.class, workspace, "Agent-" + UUID.randomUUID(), kind, user, mode);
    }

    private UUID task(UUID agent, String status) {
        return jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, status) VALUES (?, ?, ?) RETURNING id
                """, UUID.class, agent, runtime, status);
    }

    private String machine(UUID caller, UUID originator) {
        String token = "mat_" + UUID.randomUUID();
        UUID source = task(caller, "running");
        jdbc.update("UPDATE agent_task_queue SET originator_user_id = ?, accountable_user_id = ? WHERE id = ?",
                originator, originator, source);
        jdbc.update("""
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (encode(sha256(?::bytea), 'hex'), ?, ?, ?, ?, now() + interval '1 day')
                """, token, source, caller, workspace, member);
        return token;
    }

    private JsonNode send(MockHttpServletRequestBuilder request, String token, int code) throws Exception {
        var result = mvc.perform(request.header("X-Workspace-ID", workspace).header("Authorization", "Bearer " + token))
                .andExpect(status().is(code)).andReturn().getResponse();
        return json.readTree(result.getContentAsByteArray());
    }

    @Test
    void filtersPrivateArchivedAndSystemRowsAndDerivesLegacyVisibilityFromTargets() throws Exception {
        var hidden = agent(owner, "user", "private");
        var shared = agent(owner, "user", "public_to");
        var system = agent(owner, "system", "private");
        jdbc.update("INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES (?, 'member', ?)",
                shared, member);
        assertThat(send(get(ROOT), human, 200).findValuesAsText("id"))
                .containsExactlyInAnyOrder(mine.toString(), shared.toString());
        assertThat(send(get(ROOT + shared + "/"), human, 200).required("visibility").asText()).isEqualTo("private");
        jdbc.update("INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES (?, 'workspace', ?)",
                shared, workspace);
        var detail = send(get(ROOT + shared), human, 200);
        assertThat(detail.required("visibility").asText()).isEqualTo("workspace");
        assertThat(detail.requiredAt("/invocation_targets/1/target_id").asText()).isEqualTo(workspace.toString());
        assertThat(detail.required("runtime_bound").asBoolean()).isFalse();
        assertThat(detail.required("runtime_id").asText()).isEmpty();
        send(get(ROOT + system), admin, 404);
        send(get(ROOT + "bad"), human, 400);
        send(get(ROOT + hidden), human, 403);
        send(get(ROOT + hidden), machine(mine, member), 200);
        assertThat(send(get("/api/agents"), admin, 200).findValuesAsText("id"))
                .contains(hidden.toString()).doesNotContain(system.toString());
        jdbc.update("UPDATE agent SET archived_at = now() WHERE id = ?", shared);
        assertThat(send(get(ROOT).param("include_archived", "1"), human, 200).size()).isOne();
        assertThat(send(get(ROOT).param("include_archived", "true"), human, 200).size()).isEqualTo(2);
        assertThat(send(get(ROOT + shared), human, 200).required("archived_at").isTextual()).isTrue();
    }

    @Test
    void keepsOwnerSecretsOutOfTaskResponsesAndHonorsWorkspacePolicyAndSealedTwins() throws Exception {
        jdbc.update("""
                UPDATE agent SET runtime_config = '{"gateway":{"token":"hidden-gateway","mode":"local"}}',
                    mcp_config = '{"example":"sample-config"}', custom_env = '{"ONE":"never-show","TWO":"never-show"}',
                    custom_args = '["--token=sample-only","--profile","example"]',
                    composio_toolkit_allowlist = ARRAY['test-tool'],
                    conversation_starters = '[{"label":"Help","prompt":"What?","internal":true}]'
                WHERE id = ?
                """, mine);
        var self = send(get(ROOT + mine), human, 200);
        assertThat(self).isEqualTo(send(get(ROOT), human, 200).required(0));
        assertThat(self.toString()).doesNotContain("never-show", "hidden-gateway", "internal");
        assertThat(self.requiredAt("/runtime_config/gateway/token").asText()).isEqualTo("***");
        assertThat(self.required("custom_env_key_count").asInt()).isEqualTo(2);
        assertThat(self.requiredAt("/mcp_config/example").asText()).isEqualTo("sample-config");
        assertThat(self.requiredAt("/custom_args/0").asText()).isEqualTo("--token=sample-only");
        assertThat(self.requiredAt("/composio_toolkit_allowlist/0").asText()).isEqualTo("test-tool");
        var manager = send(get(ROOT + mine), admin, 200);
        assertThat(manager.required("composio_toolkit_allowlist_redacted").asBoolean()).isTrue();
        assertThat(manager.has("composio_toolkit_allowlist")).isFalse();
        assertThat(manager.required("mcp_config")).isEqualTo(self.get("mcp_config"));
        var task = machine(mine, member);
        for (var value : List.of(send(get(ROOT + mine), task, 200), send(get(ROOT), task, 200).required(0))) {
            assertThat(value.toString()).doesNotContain("never-show", "sample-config", "sample-only", "test-tool");
            assertThat(value.required("mcp_config_redacted").asBoolean()).isTrue();
            assertThat(value.required("custom_args_redacted").asBoolean()).isTrue();
            assertThat(value.requiredAt("/custom_args/0").asText()).isEqualTo("--token=****");
        }
        jdbc.update("UPDATE workspace SET settings = '{\"always_redact_env\":true}' WHERE id = ?", workspace);
        var redacted = send(get(ROOT + mine), human, 200);
        assertThat(redacted.required("mcp_config").isNull()).isTrue();
        assertThat(redacted.required("custom_args_redacted").asBoolean()).isTrue();
        jdbc.update("UPDATE workspace SET settings = '{}' WHERE id = ?", workspace);
        jdbc.update("""
                UPDATE agent SET custom_args_sealed = 'fixture', custom_env_sealed = 'fixture',
                    mcp_config_sealed = 'fixture' WHERE id = ?
                """, mine);
        var sealed = send(get(ROOT + mine), human, 200);
        assertThat(sealed.required("mcp_config").isNull()).isTrue();
        assertThat(sealed.required("custom_args").isEmpty()).isTrue();
        assertThat(sealed.required("custom_env_key_count").asInt()).isZero();
    }

    @Test
    void includesDisabledBindingsButShowsAvailabilityOnlyForInaccessibleActiveRuntimes() throws Exception {
        var skill = jdbc.queryForObject("""
                INSERT INTO skill(workspace_id, name, created_by, content)
                VALUES (?, 'Sample', ?, 'private body') RETURNING id
                """, UUID.class, workspace, owner);
        jdbc.update("INSERT INTO agent_skill(agent_id, skill_id, enabled) VALUES (?, ?, false)", mine, skill);
        jdbc.update("UPDATE agent SET runtime_id = ? WHERE id = ?", runtime, mine);
        var self = send(get(ROOT + mine), human, 200);
        assertThat(self).isEqualTo(send(get(ROOT), human, 200).required(0));
        assertThat(self.requiredAt("/skills/0/id").asText()).isEqualTo(skill.toString());
        assertThat(self.requiredAt("/skills/0/enabled").asBoolean()).isFalse();
        assertThat(self.toString()).doesNotContain("private body");
        assertThat(self.required("runtime_availability").asText()).isEqualTo("online");
        assertThat(send(get(ROOT + mine), admin, 200).has("runtime_availability")).isFalse();
        jdbc.update("UPDATE agent_runtime SET status = 'offline', last_seen_at = now() WHERE id = ?", runtime);
        assertThat(send(get(ROOT + mine), human, 200).required("runtime_availability").asText()).isEqualTo("unstable");
        jdbc.update("UPDATE agent_runtime SET shared_with = ARRAY[?] WHERE id = ?", member, runtime);
        assertThat(send(get(ROOT + mine), human, 200).has("runtime_availability")).isFalse();
        jdbc.update("UPDATE agent_runtime SET shared_with = '{}' WHERE id = ?", runtime);
        jdbc.update("UPDATE agent SET archived_at = now() WHERE id = ?", mine);
        assertThat(send(get(ROOT + mine), human, 200).has("runtime_availability")).isFalse();
    }

    @Test
    void restrictsAgentLabelMutationsAndPublishesIdempotentUpdatesAfterCommit() throws Exception {
        var label = jdbc.queryForObject("""
                INSERT INTO issue_label (workspace_id, name, color, resource_type)
                VALUES (?, 'Example', '#ab12cd', 'agent') RETURNING id
                """, UUID.class, workspace);
        var path = ROOT + mine + "/labels";
        String body = json.writeValueAsString(Map.of("label_id", label));
        send(post(path).content("{}"), human, 400);
        send(post(path).content("{\"label_id\":\"bad\"}"), human, 400);
        send(post(path).content(json.writeValueAsString(Map.of("label_id", UUID.randomUUID()))), human, 404);
        String other = ROOT + agent(owner, "user", "private") + "/labels";
        send(post(other).content(body), human, 403);
        send(delete(other + "/" + label), human, 403);
        send(get(other), human, 200);
        for (String user : List.of(human, admin)) {
            var value = send(post(path).content(body), user, 200);
            assertThat(value.required("labels").size()).isOne();
            assertThat(value.requiredAt("/labels/0/id").asText()).isEqualTo(label.toString());
            assertThat(send(get(path), human, 200)).isEqualTo(value);
        }
        send(delete(path + "/bad"), human, 400);
        for (String user : List.of(human, admin)) {
            assertThat(send(delete(path + "/" + label), user, 200).required("labels").isEmpty()).isTrue();
        }
        assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
        TransactionSynchronizationUtils.triggerAfterCommit();
        var updates = events.stream(WorkspaceEvent.class).toList();
        assertThat(updates).hasSize(4).allMatch(event -> event.type().equals("label:updated"));
        assertThat(updates.getFirst().payload()).containsKey("label");
        assertThat(updates.getLast().payload()).containsEntry("label_id", label).containsEntry("resource_type", "agent");
    }

    @Test
    void restrictsWorkingIssueIdsAndGuestProjectionToPermittedProjects() throws Exception {
        var secret = jdbc.queryForObject("""
                INSERT INTO project (workspace_id, title, visibility) VALUES (?, 'Hidden', 'private') RETURNING id
                """, UUID.class, workspace);
        var issue = jdbc.queryForObject("""
                INSERT INTO issue (workspace_id, project_id, title, number, creator_type, creator_id, assignee_type, assignee_id)
                VALUES (?, ?, 'Example', 2, 'member', ?, 'agent', ?) RETURNING id
                """, UUID.class, workspace, secret, member, mine);
        jdbc.update("UPDATE agent_task_queue SET issue_id = ? WHERE id = ?", issue, task(mine, "running"));
        task(agent(owner, "user", "private"), "running");
        var partial = send(get(WORKING), human, 200);
        assertThat(partial.size()).isOne();
        assertThat(partial.requiredAt("/0/running_task_count").asInt()).isOne();
        assertThat(partial.requiredAt("/0/issue_ids").isEmpty()).isTrue();
        assertThat(send(get(WORKING).param("type", "issue").param("project", secret.toString()), human, 200)
                .isEmpty()).isTrue();
        send(get(WORKING).param("parent", "bad"), human, 400);
        send(get(WORKING).param("relation", "created"), human, 400);
        send(get(WORKING).param("type", "issue").param("scope", "mine").param("parent", issue.toString()), human, 400);
        jdbc.update("INSERT INTO project_member(workspace_id, project_id, user_id) VALUES (?, ?, ?)",
                workspace, secret, member);
        var created = send(get(WORKING).param("type", "issue").param("scope", "mine").param("relation", "created"),
                human, 200);
        assertThat(created.requiredAt("/0/issue_ids/0").asText()).isEqualTo(issue.toString());
        jdbc.update("UPDATE agent SET description = 'hidden description', runtime_id = ? WHERE id = ?", runtime, mine);
        jdbc.update("UPDATE member SET role = 'guest' WHERE workspace_id = ? AND user_id = ?", workspace, member);
        var guests = send(get(ROOT), human, 200);
        assertThat(guests.size()).isOne();
        assertThat(guests.requiredAt("/0/id").asText()).isEqualTo(mine.toString());
        assertThat(guests.requiredAt("/0/description").asText()).isEmpty();
        assertThat(guests.requiredAt("/0/runtime_id").asText()).isEmpty();
        assertThat(guests.requiredAt("/0/owner_id").isNull()).isTrue();
        assertThat(guests.requiredAt("/0/runtime_config").isObject()).isTrue();
        assertThat(send(get(WORKING), human, 200).isEmpty()).isTrue();
        send(get(ROOT + mine), human, 403);
        send(get(ROOT + mine + "/labels"), human, 403);
        send(post(ROOT + mine + "/labels"), human, 403);
    }

    private UUID skill(UUID scope, String name) {
        return jdbc.queryForObject("""
                INSERT INTO skill(workspace_id, name, created_by, content, config)
                VALUES (?, ?, ?, 'private body', '{"sample":true}') RETURNING id
                """, UUID.class, scope, name, owner);
    }

    private String assignment(UUID... skills) throws Exception {
        return json.writeValueAsString(Map.of("skill_ids", skills));
    }

    @Test
    void validatesSkillScopeBeforeReplacingAndPreservesDisabledBindingsDuringAdd() throws Exception {
        String path = ROOT + mine + "/skills";
        UUID first = skill(workspace, "First");
        UUID second = skill(workspace, "Second");
        UUID other = jdbc.queryForObject("""
                INSERT INTO workspace(name, slug, issue_prefix) VALUES ('Other', ?, 'OTHER') RETURNING id
                """, UUID.class, "other-" + workspace);
        UUID foreign = skill(other, "Foreign");
        send(put(path).content("not-json"), human, 400);
        send(put(path).content("{\"skill_ids\":[\"bad\"]}"), human, 400);
        var added = send(put(path).content(assignment(second, first, second)), human, 200);
        assertThat(added.findValuesAsText("id")).containsExactly(first.toString(), second.toString());
        assertThat(added.requiredAt("/0/config/sample").asBoolean()).isTrue();
        assertThat(added.requiredAt("/0/enabled").asBoolean()).isTrue();
        assertThat(added.required(0).has("labels")).isFalse();
        assertThat(added.required(0).has("content")).isFalse();
        send(put(path).content(assignment(first, foreign)), human, 404);
        assertThat(send(get(path), human, 200)).isEqualTo(added);
        String toggle = path + "/" + first + "/enabled";
        send(put(toggle).content("{\"enabled\":\"false\"}"), human, 400);
        send(put(toggle).content("{}"), human, 400);
        var disabled = send(put(toggle).content("{\"enabled\":false}"), admin, 200);
        assertThat(disabled.requiredAt("/0/enabled").asBoolean()).isFalse();
        assertThat(send(post(path + "/add").content(assignment(first)), human, 200)).isEqualTo(disabled);
        assertThat(send(delete(path + "/" + first), human, 200).size()).isOne();
        assertThat(send(delete(path + "/" + first), human, 200).size()).isOne();
        send(put(toggle).content("{\"enabled\":true}"), human, 404);
        send(delete(path + "/bad"), human, 400);
        assertThat(send(put(path).content("{}"), human, 200).isEmpty()).isTrue();
        TransactionSynchronizationUtils.triggerAfterCommit();
        var updates = events.stream(WorkspaceEvent.class).toList();
        assertThat(updates).hasSize(6).allMatch(event -> event.type().equals("agent:status"));
        assertThat(updates.getFirst().payload()).containsEntry("agent_id", mine).containsKey("skills");
        assertThat(updates.get(1).actorId()).isEqualTo(owner);
    }

    @Test
    void checksTaskAuthorityAndQoderPolicyForBindings() throws Exception {
        String path = ROOT + mine + "/skills";
        String body = assignment(skill(workspace, "First"));
        var shared = machine(mine, owner);
        send(get(path), shared, 200);
        send(put(path).content(body), shared, 403);
        var task = machine(mine, member);
        send(post(path + "/add").content(body), task, 200);
        String other = ROOT + agent(owner, "user", "private") + "/skills";
        send(get(other), human, 200);
        send(put(other).content(body), human, 403);
        jdbc.update("UPDATE agent SET runtime_id = ? WHERE id = ?", runtime, mine);
        jdbc.update("UPDATE agent_runtime SET provider = 'qoder_cloud' WHERE id = ?", runtime);
        assertThat(send(post(path + "/add").content(body), admin, 400).required("error").asText())
                .startsWith("Qoder agents take skills");
        send(put(path).content(body), human, 400);
        assertThat(send(put(path).content(assignment()), human, 200).isEmpty()).isTrue();
        jdbc.update("UPDATE member SET role = 'guest' WHERE workspace_id = ? AND user_id = ?", workspace, member);
        send(get(path), human, 403);
        send(put(path).content(body), human, 403);
        TransactionSynchronizationUtils.triggerAfterCommit();
        var updates = events.stream(WorkspaceEvent.class).toList();
        assertThat(updates).hasSize(2);
        assertThat(updates.getFirst().actorType()).isEqualTo("agent");
        assertThat(updates.getFirst().actorId()).isEqualTo(mine);
    }

    @Test
    void runtimeOverridesPreserveOtherKeysAndBroadcastOnlyRedactedBoundAgent() throws Exception {
        String path = ROOT + mine + "/runtime-skills/enabled";
        String body = """
                {"runtime_id":"%s","root":"provider","key":"dir/../item","name":" Test ",
                 "plugin":"ignored","enabled":false}
                """.formatted(runtime);
        send(put(path).content(body), human, 409);
        jdbc.update("""
                UPDATE agent SET runtime_id = ?, custom_args = '["--token=example-value"]',
                    mcp_config = '{"sample":"private-value"}', composio_toolkit_allowlist = ARRAY['private-tool'],
                    runtime_config = '{"gateway":{"token":"private-gateway"}}'
                WHERE id = ?
                """, runtime, mine);
        UUID skill = skill(workspace, "First");
        jdbc.update("INSERT INTO agent_skill(agent_id, skill_id) VALUES (?, ?)", mine, skill);
        send(put(path).content("{}"), human, 400);
        send(put(path).content(body.replace("dir/../item", "../bad")), human, 400);
        send(put(path).content(body.replace("dir/../item", "x".repeat(513))), human, 400);
        send(put(path).content(body.replace("provider", "plugin")), human, 400);
        send(put(path).content(body), human, 204);
        send(put(path).content(body), human, 204);
        var entry = send(get(ROOT + mine), human, 200).required("disabled_runtime_skills");
        assertThat(entry.size()).isOne();
        assertThat(entry.requiredAt("/0/key").asText()).isEqualTo("item");
        assertThat(entry.requiredAt("/0/name").asText()).isEqualTo("Test");
        assertThat(entry.required(0).has("plugin")).isFalse();
        send(put(path).content(body.replace("item", "next")), admin, 204);
        send(put(path).content(body.replace("false", "true")), human, 204);
        entry = send(get(ROOT + mine), human, 200).required("disabled_runtime_skills");
        assertThat(entry.size()).isOne();
        assertThat(entry.requiredAt("/0/key").asText()).isEqualTo("next");
        jdbc.update("UPDATE agent_runtime SET provider = 'claude' WHERE id = ?", runtime);
        send(put(path).content(body.replace("provider", "plugin")), human, 204);
        jdbc.update("UPDATE agent_runtime SET runtime_mode = 'cloud' WHERE id = ?", runtime);
        send(put(path).content(body), human, 400);
        TransactionSynchronizationUtils.triggerAfterCommit();
        var updates = events.stream(WorkspaceEvent.class).toList();
        assertThat(updates).hasSize(5);
        var payload = json.valueToTree(updates.getLast().payload());
        assertThat(payload.toString()).doesNotContain("private-value", "example-value", "private-tool", "private-gateway");
        assertThat(payload.requiredAt("/agent/skills/0/id").asText()).isEqualTo(skill.toString());
        assertThat(payload.requiredAt("/agent/disabled_runtime_skills/1/plugin").asText()).isEqualTo("ignored");
        assertThat(payload.requiredAt("/agent/custom_args/0").asText()).isEqualTo("--token=****");
    }
}
