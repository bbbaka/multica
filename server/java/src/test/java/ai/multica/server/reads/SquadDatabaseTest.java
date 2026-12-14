package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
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

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "MULTICA_CLOUD_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Transactional
class SquadDatabaseTest {
    private static final String BASE = "/api/squads";
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired SessionTokens sessions;
    @Autowired ApplicationEvents events;
    private final UUID workspace = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final UUID admin = UUID.randomUUID();
    private final UUID member = UUID.randomUUID();
    private final UUID peer = UUID.randomUUID();
    private final UUID guest = UUID.randomUUID();
    private UUID leader;
    private UUID runtime;
    private String token;

    @BeforeEach
    void setup() {
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Squads', ?)", workspace, "squads-" + workspace);
        for (UUID id : List.of(owner, admin, member, peer, guest)) {
            String role = id.equals(owner) ? "owner" : id.equals(admin) ? "admin" : id.equals(guest) ? "guest" : "member";
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, ?, ?)", id, role, id + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)", workspace, id, role);
        }
        runtime = jdbc.queryForObject("""
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Runtime', 'local', 'codex', 'online', ?) RETURNING id
                """, UUID.class, workspace, member);
        leader = agent("Lead", member, "private");
        jdbc.update("UPDATE agent SET runtime_id = ? WHERE id = ?", runtime, leader);
        as(member);
    }

    private void as(UUID user) {
        token = sessions.issue(user, user + "@example.test", "Person");
    }

    private JsonNode send(MockHttpServletRequestBuilder request, Object body, int expected) throws Exception {
        var response = mvc.perform(request.header("Authorization", "Bearer " + token).header("X-Workspace-ID", workspace)
                        .header("X-Agent-ID", peer).header("X-Actor-Source", "task_token")
                        .contentType("application/json").content(body instanceof String raw ? raw : json.writeValueAsString(body)))
                .andExpect(status().is(expected)).andReturn().getResponse();
        return json.readTree(response.getContentAsByteArray());
    }

    private List<WorkspaceEvent> committed() {
        assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
        TransactionSynchronizationUtils.triggerAfterCommit();
        return events.stream(WorkspaceEvent.class).toList();
    }

    private UUID agent(String name, UUID user, String mode) {
        return jdbc.queryForObject("""
                INSERT INTO agent (workspace_id, name, runtime_mode, owner_id, permission_mode)
                VALUES (?, ?, 'local', ?, ?) RETURNING id
                """, UUID.class, workspace, name, user, mode);
    }

    private String create() throws Exception {
        var created = send(post(BASE + "/"), Map.of("name", "Routing", "leader_id", leader), 201);
        assertThat(created.required("member_count").asInt()).isOne();
        assertThat(created.requiredAt("/member_preview/0/member_id").asText()).isEqualTo(leader.toString());
        assertThat(created.requiredAt("/member_preview/0/role").asText()).isEqualTo("leader");
        assertThat(created.required("creator_id").asText()).isEqualTo(member.toString());
        return BASE + "/" + created.required("id").asText();
    }

    private Map<String, Object> person(UUID id) {
        return Map.of("member_type", "member", "member_id", id);
    }

    private Map<String, Object> worker(UUID id) {
        return Map.of("member_type", "agent", "member_id", id);
    }

    @Test
    void scopeGuestRedactionAndCreatorOnlyManagement() throws Exception {
        String path = create();
        var own = send(get(path), "", 200);
        assertThat(send(get(BASE), "", 200).required(0)).isEqualTo(own);
        assertThat(send(get(BASE + "/involved"), "", 200).requiredAt("/squad_ids/0")).isEqualTo(own.required("id"));
        send(get(BASE + "/invalid"), "", 400);
        send(get(BASE + "/" + UUID.randomUUID()), "", 404);
        UUID foreign = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Other', ?)", foreign, "other-" + foreign);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')", foreign, member);
        mvc.perform(get(path).header("Authorization", "Bearer " + token).header("X-Workspace-ID", foreign))
                .andExpect(status().isNotFound());
        as(peer);
        assertThat(send(get(path), "", 200)).isEqualTo(own);
        send(get(path + "/members"), "", 200);
        send(get(path + "/members/status"), "", 200);
        send(get(path + "/briefs"), "", 403);
        send(put(path), "{", 403);
        send(post(path + "/members"), person(peer), 403);
        send(delete(path + "/members"), worker(leader), 403);
        send(patch(path + "/members/role"), worker(leader), 403);
        send(delete(path), "", 403);
        as(guest);
        assertThat(send(get(BASE), "", 200).isEmpty()).isTrue();
        assertThat(send(get(BASE + "/involved"), "", 200).required("squad_ids").isEmpty()).isTrue();
        for (var suffix : List.of("", "/members", "/members/status", "/briefs")) {
            send(get(path + suffix), "", 403);
        }
        send(post(BASE), Map.of(), 403);
        send(delete(path), "", 403);
        as(admin);
        send(put(path), Map.of("name", "Managed"), 200);
        as(owner);
        send(delete(path), "", 204);
        assertThat(committed()).extracting(WorkspaceEvent::type)
                .containsExactly("squad:created", "squad:updated", "squad:deleted");
    }

    @Test
    void validatesBodiesAgentAllowListsAndPreviewOrdering() throws Exception {
        send(post(BASE), "bad", 400);
        send(post(BASE), Map.of("name", 2), 400);
        send(post(BASE), Map.of("name", "missing leader"), 400);
        send(post(BASE), Map.of("name", "orphan", "leader_id", UUID.randomUUID()), 400);
        var restricted = agent("Worker", peer, "public_to");
        send(post(BASE), Map.of("name", "Routing", "leader_id", restricted), 403);
        String path = create();
        String roster = path + "/members";
        send(put(path), Map.of("name", ""), 400);
        send(put(path), Map.of("handoff_mode", "invalid"), 400);
        send(put(path), Map.of("leader_id", restricted), 403);
        send(post(roster), worker(restricted), 403);
        send(post(roster), person(UUID.randomUUID()), 400);
        send(post(roster), worker(UUID.randomUUID()), 400);
        send(post(roster), Map.of("member_type", "user", "member_id", owner), 400);
        jdbc.update("INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES (?, 'member', ?)",
                restricted, member);
        send(post(roster), worker(restricted), 201);
        send(post(roster), person(owner), 201);
        send(post(roster), person(peer), 201);
        send(post(roster), person(owner), 409);
        var changed = send(patch(roster + "/role"),
                Map.of("member_type", "member", "member_id", owner, "role", "triage"), 200);
        assertThat(changed.required("role").asText()).isEqualTo("triage");
        var renamed = send(put(path + "/"), Map.of("name", "Renamed", "description", "Worker test",
                "handoff_mode", "direct", "leader_id", restricted, "avatar_url", "  https://example.test/a.png  "), 200);
        assertThat(renamed.required("avatar_url").asText()).isEqualTo("https://example.test/a.png");
        assertThat(renamed.required("member_count").asInt()).isEqualTo(4);
        assertThat(renamed.required("member_preview").size()).isEqualTo(3);
        assertThat(renamed.requiredAt("/member_preview/0/member_id").asText()).isEqualTo(restricted.toString());
        assertThat(renamed.requiredAt("/member_preview/0/role").asText()).isEmpty();
        send(delete(roster), worker(restricted), 400);
        send(delete(roster), Map.of("member_type", "agent", "member_id", restricted.toString().toUpperCase()), 400);
        send(delete(roster), worker(leader), 204);
        send(delete(roster), worker(leader), 404);
        send(patch(roster + "/role"), worker(leader), 404);
        var updates = committed();
        assertThat(updates).hasSize(7).allMatch(e -> e.actorId().equals(member) && e.workspaceId().equals(workspace));
        assertThat(updates.get(1).payload()).containsOnlyKeys("squad_id");
        assertThat(updates.get(5).payload()).containsOnlyKeys("squad");
    }

    @Test
    void managerBriefIncludesEnabledSkillsAndExcludesRetiredAgentsAndSelf() throws Exception {
        String path = create();
        var worker = agent("Reviewer", member, "private");
        var retired = agent("Retired", member, "private");
        send(post(path + "/members"), Map.of("member_type", "agent", "member_id", worker, "role", "  review  "), 201);
        send(post(path + "/members"), worker(retired), 201);
        send(post(path + "/members"), person(peer), 201);
        jdbc.update("UPDATE agent SET archived_at = now() WHERE id = ?", retired);
        for (var name : List.of("Python", "Bash", "Disabled")) {
            var skill = jdbc.queryForObject("""
                    INSERT INTO skill (workspace_id, name, created_by, content)
                    VALUES (?, ?, ?, 'private content') RETURNING id
                    """, UUID.class, workspace, name, member);
            jdbc.update("INSERT INTO agent_skill (agent_id, skill_id, enabled) VALUES (?, ?, ?)",
                    worker, skill, !"Disabled".equals(name));
        }
        send(put(path), Map.of("instructions", "  Preserve data  ", "handoff_mode", "direct"), 200);
        var briefs = send(get(path + "/briefs"), "", 200).required("briefs");
        assertThat(briefs.size()).isEqualTo(2);
        assertThat(briefs.requiredAt("/0/brief").asText()).contains("## Squad Operating Protocol",
                "## Handoff Mode: Direct", "role: \"review\"", "skills: Bash, Python", "mention://member/" + peer)
                .doesNotContain("Disabled", "Retired", "private content").endsWith("Preserve data");
        assertThat(briefs.requiredAt("/1/brief").asText()).contains("## Squad Member Brief", "## Squad Rules",
                "Your role in this squad: \"review\".", "mention://agent/" + leader)
                .doesNotContain("## Squad Operating Protocol", "mention://agent/" + worker, "Retired");
    }

    private UUID task(UUID issue, String status) {
        return jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, status, issue_id, dispatched_at)
                VALUES (?, ?, ?, ?, now() - interval '2 minutes') RETURNING id
                """, UUID.class, leader, runtime, status, issue);
    }

    private UUID issue(UUID project, int number, String type, UUID assignee) {
        return jdbc.queryForObject("""
                INSERT INTO issue (workspace_id, project_id, title, number, creator_type, creator_id, assignee_type, assignee_id)
                VALUES (?, ?, 'Assigned', ?, 'member', ?, ?, ?) RETURNING id
                """, UUID.class, workspace, project, number, owner, type, assignee);
    }

    @Test
    void waitingTaskHasAnIssueButOnlyRunningWorkDrivesPresenceAndPrivateIssuesNeverLeak() throws Exception {
        String path = create() + "/members/status";
        var secret = jdbc.queryForObject("""
                INSERT INTO project (workspace_id, title, visibility) VALUES (?, 'Hidden', 'private') RETURNING id
                """, UUID.class, workspace);
        var visible = issue(null, 1, "agent", leader);
        task(visible, "waiting_local_directory");
        var idle = send(get(path), "", 200).requiredAt("/members/0");
        assertThat(idle.required("status").asText()).isEqualTo("idle");
        assertThat(idle.requiredAt("/active_issues/0/issue_id").asText()).isEqualTo(visible.toString());
        var hidden = issue(secret, 2, "agent", leader);
        task(hidden, "running");
        var working = send(get(path), "", 200).requiredAt("/members/0");
        assertThat(working.required("status").asText()).isEqualTo("working");
        assertThat(working.required("active_issues").size()).isOne();
        assertThat(working.toString()).doesNotContain(hidden.toString());
        assertThat(working.required("last_active_at").isTextual()).isTrue();
        jdbc.update("UPDATE agent SET archived_at = now() WHERE id = ?", leader);
        assertThat(send(get(path), "", 200).requiredAt("/members/0/status").asText()).isEqualTo("archived");
    }

    @Test
    void leaderRotationPausesAutopilotsThenArchiveReassignsIssuesWorkflowsAndAutopilots() throws Exception {
        String path = create();
        UUID squad = UUID.fromString(path.substring(BASE.length() + 1));
        UUID issue = issue(null, 1, "squad", squad);
        UUID automation = jdbc.queryForObject("""
                INSERT INTO autopilot (workspace_id, title, assignee_type, assignee_id, status, execution_mode,
                                      created_by_type, created_by_id)
                VALUES (?, 'Daily', 'squad', ?, 'active', 'create_issue', 'member', ?) RETURNING id
                """, UUID.class, workspace, squad, member);
        UUID workflow = jdbc.queryForObject("""
                INSERT INTO issue_workflow (workspace_id, name, initial_status_key, steps)
                VALUES (?, 'Route', 'todo', ?::jsonb) RETURNING id
                """, UUID.class, workspace, json.writeValueAsString(List.of(
                        Map.of("status_key", "todo", "handler", Map.of("type", "squad", "id", squad)))));
        UUID successor = agent("Next", member, "private");
        var rotated = send(put(path), Map.of("leader_id", successor), 200);
        assertThat(rotated.required("member_count").asInt()).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT pause_reason FROM autopilot WHERE id = ? AND status = 'paused'",
                String.class, automation)).isEqualTo("agent_runtime_required");
        send(delete(path), "", 204);
        send(delete(path), "", 400);
        assertThat(send(get(path), "", 200).required("archived_by").asText()).isEqualTo(member.toString());
        assertThat(send(get(BASE), "", 200).isEmpty()).isTrue();
        assertThat(jdbc.queryForObject("SELECT assignee_id FROM issue WHERE id = ? AND assignee_type = 'agent'",
                UUID.class, issue)).isEqualTo(successor);
        assertThat(jdbc.queryForObject("SELECT assignee_id FROM autopilot WHERE id = ? AND assignee_type = 'agent'",
                UUID.class, automation)).isEqualTo(successor);
        assertThat(jdbc.queryForObject("""
                SELECT steps->0->'handler'->>'id' FROM issue_workflow
                WHERE id = ? AND steps->0->'handler'->>'type' = 'agent'
                """, String.class, workflow)).isEqualTo(successor.toString());
        assertThat(committed()).extracting(WorkspaceEvent::type).containsExactly(
                "squad:created", "squad:updated", "autopilot:updated", "squad:deleted", "issue_workflow:changed");
    }

    private void asTask(UUID trigger) {
        UUID source = task(null, "running");
        token = "mat_" + UUID.randomUUID();
        jdbc.update("UPDATE agent_task_queue SET originator_user_id = ?, accountable_user_id = ? WHERE id = ?",
                trigger, trigger, source);
        jdbc.update("""
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (encode(sha256(?::bytea), 'hex'), ?, ?, ?, ?, now() + interval '1 day')
                """, token, source, leader, workspace, member);
    }

    @Test
    void taskCannotUseRuntimeOwnersAuthorityWhenTheTriggerIsDifferent() throws Exception {
        String path = create();
        asTask(peer);
        send(get(path), "", 200);
        send(get(path + "/briefs"), "", 403);
        send(put(path), Map.of("description", "other"), 403);
        send(post(BASE), Map.of("name", "Unreachable", "leader_id", leader), 403);
        asTask(member);
        send(put(path), Map.of("description", "mine"), 200);
        assertThat(committed()).extracting(WorkspaceEvent::type).containsExactly("squad:created", "squad:updated");
    }

    @Test
    void failedRenameRollsBackNewLeaderMembershipAndEmitsNoUpdate() throws Exception {
        String path = create();
        UUID successor = agent("Next", member, "private");
        // PostgreSQL text cannot store NUL. Fail the update after the new leader has been added.
        send(put(path), Map.of("name", "Bad\0Name", "leader_id", successor), 500);
        assertThat(send(get(path + "/members"), "", 200).size()).isOne();
        assertThat(send(get(path), "", 200).required("leader_id").asText()).isEqualTo(leader.toString());
        assertThat(committed()).extracting(WorkspaceEvent::type).containsExactly("squad:created");
    }
}
