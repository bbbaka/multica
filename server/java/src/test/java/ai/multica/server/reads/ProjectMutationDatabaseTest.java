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

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "MULTICA_CLOUD_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Transactional
class ProjectMutationDatabaseTest {
    private static final String BASE = "/api/projects";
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
    private String token;

    @BeforeEach
    void setup() {
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Projects', ?)", workspace, "projects-" + workspace);
        for (UUID id : List.of(owner, admin, member, peer, guest)) {
            String role = id.equals(owner) ? "owner" : id.equals(admin) ? "admin" : id.equals(guest) ? "guest" : "member";
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, ?, ?)", id, role, id + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)", workspace, id, role);
        }
        as(owner);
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

    private UUID project(boolean restricted, UUID... users) {
        UUID id = jdbc.queryForObject("""
                INSERT INTO project (workspace_id, title, visibility, creator_type, creator_id)
                VALUES (?, 'Roadmap', ?, 'member', ?) RETURNING id
                """, UUID.class, workspace, restricted ? "private" : "workspace", member);
        for (UUID user : users) {
            jdbc.update("INSERT INTO project_member (workspace_id, project_id, user_id) VALUES (?, ?, ?)", workspace, id, user);
        }
        return id;
    }

    private List<UUID> members(UUID project) {
        return jdbc.queryForList("SELECT user_id FROM project_member WHERE project_id = ? AND workspace_id = ?",
                UUID.class, project, workspace);
    }

    private List<WorkspaceEvent> committed() {
        assertThat(events.stream(WorkspaceEvent.class)).isEmpty();
        TransactionSynchronizationUtils.triggerAfterCommit();
        return events.stream(WorkspaceEvent.class).toList();
    }

    @Test
    void ordinaryProjectDefaultsAndDateHandlingMatchCreationAndPatchContracts() throws Exception {
        as(member);
        send(post(BASE), "bad", 400);
        send(post(BASE), Map.of("title", "\0"), 400);
        send(post(BASE), Map.of("title", "Example", "lead_type", "invalid"), 400);
        send(post(BASE), Map.of("title", "Example", "status", "active"), 400);
        send(post(BASE), Map.of("title", "Example", "priority", "critical"), 400);
        send(post(BASE), Map.of("title", "Example", "workflow_id", UUID.randomUUID()), 400);
        send(post(BASE), Map.of("title", "Example", "due_date", "2026-01-01T00:01:00Z"), 400);
        UUID workflow = jdbc.queryForObject("""
                INSERT INTO issue_workflow (workspace_id, name, initial_status_key, steps)
                VALUES (?, 'Test', 'todo', '[{"status_key":"todo"}]') RETURNING id
                """, UUID.class, workspace);
        var created = send(post(BASE + "/"), Map.of("title", "Example\0", "icon", "x", "description", "a\0b",
                "start_date", "2024-02-29", "due_date", "2026-01-01T08:00:00+08:00",
                "workflow_id", workflow, "member_ids", List.of("ignored")), 201);
        assertThat(created.required("title").asText()).isEqualTo("Example");
        assertThat(created.required("description").asText()).isEqualTo("ab");
        assertThat(created.required("status").asText()).isEqualTo("planned");
        assertThat(created.required("priority").asText()).isEqualTo("none");
        assertThat(created.required("visibility").asText()).isEqualTo("workspace");
        assertThat(created.required("creator_id").asText()).isEqualTo(member.toString());
        assertThat(created.required("due_date").asText()).isEqualTo("2026-01-01");
        assertThat(created.required("workflow_id").asText()).isEqualTo(workflow.toString());
        assertThat(created.has("resources")).isFalse();
        String path = BASE + "/" + created.required("id").asText();
        send(put(path), "{\"title\":\"ignored\"} {}", 400);
        send(put(path), Map.of("title", ""), 400);
        send(put(path), Map.of("lead_type", "invalid"), 400);
        send(put(path), Map.of("member_ids", List.of(owner)), 400);
        send(put(path), Map.of("visibility", "private"), 403);
        var updated = send(put(path + "/"), """
                {"status":"completed","description":null,"icon":null,"start_date":"","priority":"urgent"}
                """, 200);
        assertThat(updated.required("title").asText()).isEqualTo("Example");
        assertThat(updated.required("description").isNull()).isTrue();
        assertThat(updated.required("icon").isNull()).isTrue();
        assertThat(updated.required("status").asText()).isEqualTo("completed");
        assertThat(updated.required("priority").asText()).isEqualTo("urgent");
        assertThat(updated.required("start_date").isNull()).isTrue();
        assertThat(updated.required("due_date").asText()).isEqualTo("2026-01-01");
        assertThat(committed()).extracting(WorkspaceEvent::type).containsExactly("project:created", "project:updated");
    }

    @Test
    void privateCreationIsAtomicAndSeedsCreatorLeadAndMembersWithAnOrderedResourceEcho() throws Exception {
        as(member);
        var repo = Map.of("resource_type", "github_repo", "resource_ref", Map.of("url", "https://example.org/repo.git"),
                "label", " source ", "position", 7);
        var local = Map.of("resource_type", "local_directory",
                "resource_ref", Map.of("daemon_id", "local", "local_path", "/home/project"));
        var worktree = Map.of("resource_type", "local_directory",
                "resource_ref", Map.of("daemon_id", "absent", "local_path", "/home/project", "execution_mode", "worktree"));
        send(post(BASE), Map.of("title", "Duplicate", "resources", List.of(local, local)), 400);
        send(post(BASE), Map.of("title", "Duplicate", "resources", List.of(repo, repo)), 409);
        var denied = send(post(BASE), Map.of("title", "Rejected", "resources", List.of(worktree)), 422);
        assertThat(denied.required("code").asText()).isEqualTo("daemon_version_unsupported");
        send(post(BASE), Map.of("title", "Invalid", "visibility", "private",
                "member_ids", List.of(peer, UUID.randomUUID()), "resources", List.of(repo)), 400);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM project WHERE workspace_id = ?", Integer.class, workspace)).isZero();
        var result = send(post(BASE), Map.of("title", "Private", "visibility", "private", "lead_type", "member",
                "lead_id", peer, "member_ids", List.of(member, guest, guest), "resources", List.of(repo, local)), 201);
        UUID id = UUID.fromString(result.required("id").asText());
        assertThat(members(id)).containsExactlyInAnyOrder(member, peer, guest);
        assertThat(result.required("visibility").asText()).isEqualTo("private");
        assertThat(result.required("resource_count").asInt()).isEqualTo(2);
        assertThat(result.requiredAt("/resources/0/label").asText()).isEqualTo("source");
        assertThat(result.requiredAt("/resources/0/position").asInt()).isEqualTo(7);
        assertThat(result.requiredAt("/resources/1/position").asInt()).isEqualTo(1);
        assertThat(send(get(BASE + "/" + id), "", 200).has("resources")).isFalse();
        var empty = send(post(BASE), Map.of("title", "Solo", "visibility", "private"), 201);
        assertThat(empty.required("resources").isEmpty()).isTrue();
        var changes = committed();
        assertThat(changes).extracting(WorkspaceEvent::type).containsExactly("project:created", "project_resource:created",
                "project_resource:created", "project:created");
        assertThat(json.valueToTree(changes.getFirst().payload()).path("project").has("resources")).isFalse();
    }

    @Test
    void managerCanGrantOrWithdrawAccessButCannotRemoveTheCurrentLead() throws Exception {
        UUID id = project(true, member, peer);
        String path = BASE + "/" + id;
        as(owner);
        send(post(path + "/members"), "bad", 404);
        send(put(path), "bad", 404);
        send(post(path + "/archive"), "", 404);
        as(peer);
        send(post(path + "/members"), Map.of("user_ids", List.of(owner)), 403);
        send(delete(path + "/members/" + peer), "", 403);
        send(put(path), Map.of("lead_type", "member", "lead_id", peer), 403);
        as(member);
        send(post(path + "/members"), Map.of("user_ids", List.of(admin, UUID.randomUUID())), 400);
        assertThat(members(id)).containsExactlyInAnyOrder(member, peer);
        var result = send(post(path + "/members"), Map.of("user_ids", List.of(admin, admin, member)), 200);
        assertThat(result.required("manager_id").asText()).isEqualTo(member.toString());
        assertThat(result.required("total").asInt()).isEqualTo(3);
        send(put(path), Map.of("lead_type", "member", "lead_id", owner), 200);
        assertThat(members(id)).containsExactlyInAnyOrder(member, peer, owner, admin);
        send(delete(path + "/members/" + peer), "", 403);
        as(admin);
        send(delete(path + "/members/" + owner), "", 409);
        send(delete(path + "/members/" + peer), "", 204);
        send(delete(path + "/members/" + peer), "", 404);
        assertThat(members(id)).containsExactlyInAnyOrder(member, owner, admin);
        assertThat(committed()).extracting(WorkspaceEvent::type).containsExactly("project:members_changed",
                "project:members_changed", "project:updated", "project:members_changed");
    }

    @Test
    void visibilityChangeRollsBackOnUnknownMembersAndRefreshesTheWholeSearchProjection() throws Exception {
        UUID id = project(false);
        UUID issue = jdbc.queryForObject("""
                INSERT INTO issue (workspace_id, title, number, creator_type, creator_id, project_id)
                VALUES (?, 'Issue', 1, 'member', ?, ?) RETURNING id
                """, UUID.class, workspace, owner, id);
        UUID comment = jdbc.queryForObject("""
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content)
                VALUES (?, ?, 'member', ?, 'Discuss') RETURNING id
                """, UUID.class, workspace, issue, owner);
        String path = BASE + "/" + id;
        send(put(path), Map.of("title", "Rejected", "visibility", "private",
                "member_ids", List.of(member, UUID.randomUUID())), 400);
        assertThat(members(id)).isEmpty();
        assertThat(jdbc.queryForObject("SELECT title FROM project WHERE id = ?", String.class, id)).isEqualTo("Roadmap");
        jdbc.update("DELETE FROM search_index_change WHERE workspace_id = ?", workspace);
        var result = send(put(path), Map.of("visibility", "private", "member_ids", List.of(member)), 200);
        assertThat(result.required("issue_count").asInt()).isEqualTo(1);
        assertThat(members(id)).containsExactlyInAnyOrder(owner, member);
        assertThat(jdbc.queryForList("SELECT entity_id FROM search_index_change WHERE workspace_id = ?", UUID.class, workspace))
                .contains(id, issue, comment);
        send(put(path), Map.of("visibility", "workspace", "member_ids", List.of(guest)), 400);
        send(put(path), Map.of("visibility", "workspace", "member_ids", List.of(member)), 200);
        assertThat(members(id)).containsExactlyInAnyOrder(owner, member);
    }

    @Test
    void ownerRecoveryNotifiesTheExistingMembersOnceAndPreservesTheLead() throws Exception {
        UUID id = project(true, peer);
        jdbc.update("UPDATE project SET lead_type = 'member', lead_id = ? WHERE id = ?", peer, id);
        String path = BASE + "/" + id;
        as(admin);
        send(post(path + "/join"), "", 403);
        as(owner);
        send(post(BASE + "/" + project(false) + "/join"), "", 400);
        send(get(path), "", 404);
        var joined = send(post(path + "/join"), "", 200);
        assertThat(joined.required("lead_id").asText()).isEqualTo(peer.toString());
        assertThat(send(post(path + "/join"), "", 200)).isEqualTo(joined);
        send(get(path), "", 200);
        assertThat(members(id)).containsExactlyInAnyOrder(owner, peer);
        var notice = jdbc.queryForMap("""
                SELECT recipient_id, actor_id, issue_id, details->>'project_id' AS project, details->>'joined_by' AS name
                FROM inbox_item WHERE workspace_id = ? AND type = 'project_owner_joined'
                """, workspace);
        assertThat(notice).containsEntry("recipient_id", peer).containsEntry("actor_id", owner)
                .containsEntry("project", id.toString()).containsEntry("name", "owner").containsEntry("issue_id", null);
        var changes = committed();
        assertThat(changes).extracting(WorkspaceEvent::type).containsExactly("project:members_changed", "inbox:new");
        assertThat(changes.getLast().memberPrivateUserId()).isEqualTo(peer);
        var item = json.valueToTree(changes.getLast().payload()).required("item");
        assertThat(item.required("issue_id").isNull()).isTrue();
        assertThat(item.has("issue_status")).isFalse();
    }

    private UUID agent() {
        UUID runtime = jdbc.queryForObject("""
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Runtime', 'cloud', 'isolated_test', 'offline', ?) RETURNING id
                """, UUID.class, workspace, owner);
        return jdbc.queryForObject("""
                INSERT INTO agent (workspace_id, owner_id, name, runtime_mode, runtime_id)
                VALUES (?, ?, 'Worker', 'cloud', ?) RETURNING id
                """, UUID.class, workspace, owner, runtime);
    }

    @Test
    void archivingPausesActiveAutopilotsOnlyAndRestoringLeavesThemPaused() throws Exception {
        UUID id = project(false);
        UUID agent = agent();
        UUID autopilot = jdbc.queryForObject("""
                INSERT INTO autopilot (workspace_id, title, assignee_type, assignee_id, status, execution_mode,
                                      created_by_type, created_by_id, project_id)
                VALUES (?, 'Daily', 'agent', ?, 'active', 'create_issue', 'member', ?, ?) RETURNING id
                """, UUID.class, workspace, agent, owner, id);
        as(peer);
        String path = BASE + "/" + id;
        send(post(path + "/restore"), "", 409);
        var archived = send(post(path + "/archive"), "", 200);
        assertThat(archived.required("archived_by_id").asText()).isEqualTo(peer.toString());
        assertThat(archived.requiredAt("/paused_autopilot_ids/0").asText()).isEqualTo(autopilot.toString());
        send(post(path + "/archive"), "", 409);
        var restored = send(post(path + "/restore"), "", 200);
        assertThat(restored.required("archived_at").isNull()).isTrue();
        assertThat(restored.has("paused_autopilot_ids")).isFalse();
        assertThat(jdbc.queryForMap("SELECT status, pause_reason FROM autopilot WHERE id = ?", autopilot))
                .containsEntry("status", "paused").containsEntry("pause_reason", "project_archived");
        assertThat(send(post(path + "/archive"), "", 200).required("paused_autopilot_ids").isEmpty()).isTrue();
        var changes = committed();
        assertThat(changes).extracting(WorkspaceEvent::type).containsExactly("project:updated", "autopilot:updated",
                "project:updated", "project:updated");
        var payload = json.valueToTree(changes.get(1).payload()).required("autopilot");
        assertThat(payload.required("subscribers").isEmpty()).isTrue();
        assertThat(payload.required("pause_reason").asText()).isEqualTo("project_archived");
        assertThat(payload.has("can_write")).isFalse();
    }

    @Test
    void guestsCannotWriteAndOtherWorkspacesStayInvisible() throws Exception {
        UUID id = project(true, guest);
        as(guest);
        send(post(BASE), Map.of("title", "Denied"), 403);
        String path = BASE + "/" + id;
        send(put(path), "bad", 403);
        send(delete(path + "/members/" + guest), "", 403);
        for (String suffix : List.of("/join", "/members", "/archive", "/restore")) {
            send(post(path + suffix), "", 403);
        }
        as(owner);
        UUID other = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Foreign', ?)", other, "other-" + other);
        UUID foreign = jdbc.queryForObject("INSERT INTO project (workspace_id, title) VALUES (?, 'Foreign') RETURNING id",
                UUID.class, other);
        String hidden = BASE + "/" + foreign;
        send(put(hidden), "bad", 404);
        send(delete(hidden + "/members/" + guest), "", 404);
        for (String suffix : List.of("/join", "/members", "/archive", "/restore")) {
            send(post(hidden + suffix), "", 404);
        }
        assertThat(committed()).isEmpty();
    }

    @Test
    void tasksCanEditVisibleProjectsButNeverGrantAccessOrRecoverAsOwner() throws Exception {
        UUID agent = agent();
        UUID task = jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id, runtime_id, status, originator_user_id, accountable_user_id)
                SELECT id, runtime_id, 'running', ?, ? FROM agent WHERE id = ? RETURNING id
                """, UUID.class, owner, owner, agent);
        token = "mat_" + UUID.randomUUID();
        jdbc.update("""
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (encode(sha256(?::bytea), 'hex'), ?, ?, ?, ?, now() + interval '1 day')
                """, token, task, agent, workspace, owner);
        String path = BASE + "/" + project(true, owner);
        send(post(BASE), Map.of("title", "Private", "visibility", "private"), 403);
        send(post(path + "/join"), "", 403);
        send(post(path + "/members"), "bad", 403);
        send(delete(path + "/members/" + owner), "", 403);
        send(put(path), Map.of("visibility", "workspace"), 403);
        send(put(path), Map.of("lead_type", "member", "lead_id", peer), 403);
        var created = send(post(BASE), Map.of("title", "Agent project"), 201);
        assertThat(created.required("creator_type").asText()).isEqualTo("agent");
        assertThat(created.required("creator_id").asText()).isEqualTo(agent.toString());
        send(put(path), Map.of("title", "Allowed"), 200);
        var archived = send(post(path + "/archive"), "", 200);
        assertThat(archived.required("archived_by_type").asText()).isEqualTo("agent");
        var changes = committed();
        assertThat(changes).extracting(WorkspaceEvent::actorId).containsExactly(owner, owner, agent);
    }
}
