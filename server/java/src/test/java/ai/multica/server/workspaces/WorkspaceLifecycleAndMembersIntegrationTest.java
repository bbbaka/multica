package ai.multica.server.workspaces;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@SpringBootTest(properties = {
        "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
        "REDIS_URL=",
        "JWT_SECRET=workspace-mutations-integration-secret",
        "ACCESS_ALLOWED_EMAILS=",
        "CLOUDFRONT_KEY_PAIR_ID=",
        "S3_BUCKET=",
        "COLLAB_INTERNAL_URL=",
        "FF_BILLING_WORKSPACE_SUBSCRIPTIONS=true",
        "MULTICA_CLOUD_SERVICE_TOKEN=test-cloud-token",
        "MULTICA_PUBLIC_URL=https://api.example.test/"
})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class WorkspaceLifecycleAndMembersIntegrationTest {

    private static HttpServer mockCloud;
    private static final Map<UUID, String> SUBSCRIPTION_SUMMARIES = new ConcurrentHashMap<>();
    private static final Map<UUID, String> ENTITLEMENT_POLICIES = new ConcurrentHashMap<>();
    private static final Map<UUID, Boolean> SEAT_CAPACITY_FULL = new ConcurrentHashMap<>();

    @DynamicPropertySource
    static void registerCloudUrl(DynamicPropertyRegistry registry) throws IOException {
        if (mockCloud == null) {
            mockCloud = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            mockCloud.createContext("/api/v1/subscriptions/", exchange -> {
                String path = exchange.getRequestURI().getPath();
                // /api/v1/subscriptions/{wsId}/summary
                String[] parts = path.split("/");
                UUID wsId = UUID.fromString(parts[4]);
                String summary = SUBSCRIPTION_SUMMARIES.getOrDefault(
                        wsId,
                        "{\"cancel_at_period_end\":true,\"available_actions\":{\"checkout\":true}}");
                if ("500".equals(summary)) {
                    exchange.sendResponseHeaders(500, -1);
                    exchange.close();
                    return;
                }
                respondJson(exchange, 200, summary);
            });
            mockCloud.createContext("/api/v1/internal/entitlement-policies/", exchange -> {
                String path = exchange.getRequestURI().getPath();
                UUID wsId = UUID.fromString(path.substring(path.lastIndexOf('/') + 1));
                String policy = ENTITLEMENT_POLICIES.get(wsId);
                if (policy == null) {
                    policy = defaultAllOpenPolicyJson();
                }
                respondJson(exchange, 200, policy);
            });
            mockCloud.createContext("/api/v1/internal/subscriptions/", exchange -> {
                String path = exchange.getRequestURI().getPath();
                String[] parts = path.split("/");
                UUID wsId = UUID.fromString(parts[5]);
                boolean full = Boolean.TRUE.equals(SEAT_CAPACITY_FULL.get(wsId));
                String body = full
                        ? "{\"managed\":true,\"allowed\":false,\"reason\":\"capacity_full\"}"
                        : "{\"managed\":false,\"allowed\":true,\"reason\":\"\"}";
                respondJson(exchange, 200, body);
            });
            mockCloud.start();
        }
        registry.add("MULTICA_CLOUD_URL", () -> "http://127.0.0.1:" + mockCloud.getAddress().getPort());
    }

    @AfterAll
    static void stopCloud() {
        if (mockCloud != null) {
            mockCloud.stop(0);
            mockCloud = null;
        }
    }

    private static void respondJson(com.sun.net.httpserver.HttpExchange exchange, int code, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String defaultAllOpenPolicyJson() {
        String validUntil = Instant.now().plusSeconds(300).toString();
        return """
                {
                  "schema_version": 1,
                  "policy_revision": 1,
                  "subscription_version": 1,
                  "valid_until": "%s",
                  "valid_for_seconds": 60,
                  "gates": {
                    "autopilot_runs": {"action": "off"},
                    "members": {"action": "off"},
                    "guest_count": {"action": "off"},
                    "storage_bytes": {"action": "off"},
                    "dashboard_history_days": {"action": "off"}
                  },
                  "features": {
                    "private_projects": {"action": "off"},
                    "private_agents": {"action": "off"},
                    "custom_workflow_statuses": {"action": "off"},
                    "connected_apps": {"action": "off"},
                    "guests": {"action": "off"}
                  }
                }
                """.formatted(validUntil);
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired SessionTokens sessions;
    @Autowired WorkspaceTeardownService teardownService;

    private final List<UUID> createdWorkspaces = new ArrayList<>();
    private final List<UUID> createdUsers = new ArrayList<>();

    @AfterEach
    void cleanup() {
        for (UUID wsId : createdWorkspaces) {
            SUBSCRIPTION_SUMMARIES.remove(wsId);
            ENTITLEMENT_POLICIES.remove(wsId);
            SEAT_CAPACITY_FULL.remove(wsId);
            try {
                jdbc.update("DELETE FROM cloud_agent_connection WHERE workspace_id = ?", wsId);
                jdbc.update("DELETE FROM seat_capacity_outbox WHERE workspace_id = ?", wsId);
                teardownService.deleteWorkspaceData(wsId, null);
                jdbc.update("DELETE FROM workspace_object_purge WHERE workspace_id = ?", wsId);
            } catch (Exception ignored) {
            }
        }
        createdWorkspaces.clear();
        for (UUID uid : createdUsers) {
            try {
                jdbc.update("DELETE FROM member WHERE user_id = ?", uid);
                jdbc.update("DELETE FROM workspace_invitation WHERE inviter_id = ? OR invitee_user_id = ?", uid, uid);
                jdbc.update("DELETE FROM \"user\" WHERE id = ?", uid);
            } catch (Exception ignored) {
            }
        }
        createdUsers.clear();
    }

    private UUID createUser(String prefix) {
        UUID id = UUID.randomUUID();
        createdUsers.add(id);
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, ?, ?)",
                id, "User " + prefix, prefix + "-" + id + "@example.test");
        return id;
    }

    private String emailOf(UUID userId) {
        return jdbc.queryForObject("SELECT email FROM \"user\" WHERE id = ?", String.class, userId);
    }

    private String jwt(UUID userId) {
        return sessions.issue(userId, emailOf(userId), "User");
    }

    @Test
    void createUpdateEntitlementsAndDeleteWorkspaceEndToEnd() throws Exception {
        UUID owner = createUser("owner");
        UUID member = createUser("member");
        UUID guest = createUser("guest");

        // Reserved slug rejected with 400.
        mvc.perform(post("/api/workspaces/")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("name", "Reserved", "slug", "login"))))
                .andExpect(status().isBadRequest());

        // Route 1: POST /api/workspaces/ creates workspace with default bot identity + owner + 7 issue statuses.
        String slug = "ws-" + UUID.randomUUID().toString().substring(0, 8);
        MvcResult createRes = mvc.perform(post("/api/workspaces/")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "name", "  Acme Engineering  ",
                                "slug", slug,
                                "description", "Core workspace"))))
                .andExpect(status().isCreated())
                .andReturn();
        JsonNode wsJson = json.readTree(createRes.getResponse().getContentAsByteArray());
        UUID wsId = UUID.fromString(wsJson.get("id").asText());
        createdWorkspaces.add(wsId);

        assertThat(wsJson.get("name").asText()).isEqualTo("Acme Engineering");
        assertThat(wsJson.path("settings").path("agent_git_identity_mode").asText()).isEqualTo("bot");
        assertThat(wsJson.get("issue_prefix").asText()).isEqualTo(ReservedSlugs.defaultIssuePrefixFromSlug(slug));
        Integer statusCount = jdbc.queryForObject(
                "SELECT count(*) FROM issue_status WHERE workspace_id = ?", Integer.class, wsId);
        assertThat(statusCount).isEqualTo(7);

        // Duplicate slug rejected with 409.
        mvc.perform(post("/api/workspaces")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("name", "Dup", "slug", slug))))
                .andExpect(status().isConflict());

        // Add ordinary member and guest for RBAC and entitlement checks.
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", wsId, member);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'guest')", wsId, guest);

        // Routes 2 & 3: PATCH & PUT /api/workspaces/{id}/
        mvc.perform(patch("/api/workspaces/" + wsId)
                        .header("Authorization", "Bearer " + jwt(member))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Nope\"}"))
                .andExpect(status().isForbidden());

        MvcResult patchRes = mvc.perform(put("/api/workspaces/" + wsId + "/")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Acme Platform",
                                  "issue_prefix": "acp",
                                  "settings": {"github_auto_complete_on_pr_merge_enabled": true},
                                  "repos": [{"url": " https://github.com/multica-ai/multica.git ", "sparse_paths": ["server/java/"]}]
                                }
                                """))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode patched = json.readTree(patchRes.getResponse().getContentAsByteArray());
        assertThat(patched.get("name").asText()).isEqualTo("Acme Platform");
        assertThat(patched.get("issue_prefix").asText()).isEqualTo("ACP");
        assertThat(patched.path("settings").path("github_auto_done_on_pr_merge_enabled").asBoolean()).isTrue();
        assertThat(patched.path("repos").get(0).path("sparse_paths").get(0).asText()).isEqualTo("server/java");

        // Routes 6–9: Configure Cloud entitlement policy for wsId and verify features/limits/storage!
        ENTITLEMENT_POLICIES.put(wsId, """
                {
                  "schema_version": 1,
                  "policy_revision": 2,
                  "subscription_version": 2,
                  "valid_until": "%s",
                  "valid_for_seconds": 60,
                  "gates": {
                    "autopilot_runs": {"action": "off"},
                    "members": {"action": "enforce", "limit": 5},
                    "guest_count": {"action": "observe", "limit": 3},
                    "storage_bytes": {"action": "enforce", "limit": 10000},
                    "dashboard_history_days": {"action": "enforce", "limit": 30}
                  },
                  "features": {
                    "private_projects": {"action": "enforce"},
                    "guests": {"action": "off"}
                  }
                }
                """.formatted(Instant.now().plusSeconds(300).toString()));

        // Guest CAN read /features, CANNOT read /member-limit, /guest-limit, /storage-usage.
        MvcResult featRes = mvc.perform(get("/api/workspaces/" + wsId + "/features")
                        .header("Authorization", "Bearer " + jwt(guest)))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode featJson = json.readTree(featRes.getResponse().getContentAsByteArray());
        assertThat(featJson.path("features").path("private_projects").asText()).isEqualTo("locked");
        assertThat(featJson.path("features").path("guests").asText()).isEqualTo("available");
        assertThat(featJson.path("limits").path("dashboard_history_days").asInt()).isEqualTo(30);

        mvc.perform(get("/api/workspaces/" + wsId + "/member-limit")
                        .header("Authorization", "Bearer " + jwt(guest)))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/workspaces/" + wsId + "/guest-limit")
                        .header("Authorization", "Bearer " + jwt(guest)))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/workspaces/" + wsId + "/storage-usage")
                        .header("Authorization", "Bearer " + jwt(guest)))
                .andExpect(status().isForbidden());

        // Full member CAN read /member-limit, /guest-limit, /storage-usage.
        JsonNode memberLimitJson = json.readTree(mvc.perform(get("/api/workspaces/" + wsId + "/member-limit")
                        .header("Authorization", "Bearer " + jwt(member)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(memberLimitJson.get("action").asText()).isEqualTo("enforce");
        assertThat(memberLimitJson.get("limit").asLong()).isEqualTo(5L);
        assertThat(memberLimitJson.get("members").asLong()).isEqualTo(2L); // owner + member (guest excluded)

        JsonNode guestLimitJson = json.readTree(mvc.perform(get("/api/workspaces/" + wsId + "/guest-limit")
                        .header("Authorization", "Bearer " + jwt(member)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(guestLimitJson.get("action").asText()).isEqualTo("observe");
        assertThat(guestLimitJson.get("guests").asLong()).isEqualTo(1L);

        jdbc.update("""
                INSERT INTO attachment (id, workspace_id, uploader_type, uploader_id, filename, content_type, size_bytes, url)
                VALUES (?, ?, 'member', ?, 'spec.pdf', 'application/pdf', 4096, 'https://cdn.example.test/spec.pdf')
                """, UUID.randomUUID(), wsId, member);

        JsonNode storageJson = json.readTree(mvc.perform(get("/api/workspaces/" + wsId + "/storage-usage")
                        .header("Authorization", "Bearer " + jwt(member)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(storageJson.get("action").asText()).isEqualTo("enforce");
        assertThat(storageJson.get("used_bytes").asLong()).isEqualTo(4096L);
        assertThat(storageJson.get("limit_bytes").asLong()).isEqualTo(10000L);
        assertThat(storageJson.get("reached").asBoolean()).isFalse();

        // Route 5: POST /api/workspaces/{id}/leave (sole owner refused 400; guest & member succeed 204).
        mvc.perform(post("/api/workspaces/" + wsId + "/leave")
                        .header("Authorization", "Bearer " + jwt(owner)))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/workspaces/" + wsId + "/leave")
                        .header("Authorization", "Bearer " + jwt(guest)))
                .andExpect(status().isNoContent());

        // Route 4: DELETE /api/workspaces/{id}/
        // 1) Active Cloud subscription blocks deletion with 409 workspace_subscription_active.
        SUBSCRIPTION_SUMMARIES.put(
                wsId, "{\"cancel_at_period_end\":false,\"available_actions\":{\"checkout\":false}}");
        JsonNode subBlocked = json.readTree(mvc.perform(delete("/api/workspaces/" + wsId + "/")
                        .header("Authorization", "Bearer " + jwt(owner)))
                .andExpect(status().isConflict())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(subBlocked.get("code").asText()).isEqualTo("workspace_subscription_active");

        // 2) Cloud failure blocks deletion fail-closed with 503.
        SUBSCRIPTION_SUMMARIES.put(wsId, "500");
        mvc.perform(delete("/api/workspaces/" + wsId)
                        .header("Authorization", "Bearer " + jwt(owner)))
                .andExpect(status().isServiceUnavailable());

        // 3) Cancelled/free subscription + busy Qoder blocks with 409, then succeeds once Qoder drained!
        SUBSCRIPTION_SUMMARIES.remove(wsId);
        UUID qoderTokenId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO cloud_agent_connection (workspace_id, owner_id, token_id, provider, status, enabled, config_encrypted, journal_encrypted, busy_until)
                VALUES (?, ?, ?, 'qoder_cloud', 'active', true, 'enc', '', now() + interval '5 minutes')
                """, wsId, owner, qoderTokenId);
        mvc.perform(delete("/api/workspaces/" + wsId)
                        .header("Authorization", "Bearer " + jwt(owner)))
                .andExpect(status().isConflict());

        jdbc.update("UPDATE cloud_agent_connection SET busy_until = NULL WHERE workspace_id = ? AND provider = 'qoder_cloud'", wsId);
        mvc.perform(delete("/api/workspaces/" + wsId + "/")
                        .header("Authorization", "Bearer " + jwt(owner)))
                .andExpect(status().isNoContent());

        assertThat(jdbc.queryForObject("SELECT count(*) FROM workspace WHERE id = ?", Integer.class, wsId)).isZero();
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM workspace_object_purge WHERE workspace_id = ?", Integer.class, wsId)).isOne();
    }

    private record JoinFixture(UUID workspace, UUID invitee, UUID invitation, String code) {}

    private JoinFixture shareInvitation(int maxUses, boolean expiredInvitation) {
        UUID owner = createUser("owner");
        UUID invitee = createUser("joining");
        UUID workspace = UUID.randomUUID();
        UUID invitation = UUID.randomUUID();
        String code = "link-" + UUID.randomUUID().toString().substring(0, 12);
        createdWorkspaces.add(workspace);
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Joining', ?, 'JON')",
                workspace, "join-" + workspace.toString().substring(0, 8));
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')", workspace, owner);
        jdbc.update("""
                INSERT INTO workspace_invitation
                    (id, workspace_id, inviter_id, invitee_email, invitee_user_id, role, expires_at)
                VALUES (?, ?, ?, ?, ?, 'member', ?)
                """, invitation, workspace, owner, emailOf(invitee), invitee,
                OffsetDateTime.now(ZoneOffset.UTC).plusDays(expiredInvitation ? -1 : 1));
        jdbc.update("""
                INSERT INTO workspace_share_link (workspace_id, code, created_by, role, max_uses)
                VALUES (?, ?, ?, 'member', ?)
                """, workspace, code, owner, maxUses);
        return new JoinFixture(workspace, invitee, invitation, code);
    }

    private MockHttpServletRequestBuilder join(String code, UUID user) throws Exception {
        return post("/api/share-links/join")
                .header("Authorization", "Bearer " + jwt(user))
                .contentType(MediaType.APPLICATION_JSON)
                .content(json.writeValueAsString(Map.of("code", code)));
    }

    private void assertJoinState(JoinFixture fixture, int uses, String invitationStatus) {
        assertThat(jdbc.queryForObject("SELECT use_count FROM workspace_share_link WHERE code = ?",
                Integer.class, fixture.code())).isEqualTo(uses);
        assertThat(jdbc.queryForObject("SELECT status FROM workspace_invitation WHERE id = ?",
                String.class, fixture.invitation())).isEqualTo(invitationStatus);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM member WHERE workspace_id = ? AND role <> 'owner'",
                Integer.class, fixture.workspace())).isEqualTo(uses);
    }

    @Test
    void onboardingFailureRollsBackBothWaysToJoinAndTheLinkRemainsReusable() throws Exception {
        var fixture = shareInvitation(2, false);
        String fault = "onboarding_fault_" + fixture.invitee().toString().replace("-", "");
        jdbc.execute("CREATE FUNCTION " + fault + "() RETURNS trigger LANGUAGE plpgsql AS "
                + "$func$ BEGIN RAISE EXCEPTION 'fixture onboarding failure'; END $func$");
        try {
            jdbc.execute("CREATE TRIGGER " + fault + " BEFORE UPDATE OF onboarded_at ON \"user\" "
                    + "FOR EACH ROW WHEN (OLD.id = '" + fixture.invitee() + "') EXECUTE FUNCTION " + fault + "()");
            mvc.perform(join(fixture.code(), fixture.invitee()))
                    .andExpect(status().isInternalServerError())
                    .andExpect(jsonPath("$.error").value("failed to finalize onboarding"));
            assertJoinState(fixture, 0, "pending");
            mvc.perform(post("/api/invitations/" + fixture.invitation() + "/accept")
                            .header("Authorization", "Bearer " + jwt(fixture.invitee())))
                    .andExpect(status().isInternalServerError())
                    .andExpect(jsonPath("$.error").value("failed to mark user onboarded"));
            assertJoinState(fixture, 0, "pending");
            assertThat(jdbc.queryForObject("SELECT onboarded_at IS NULL FROM \"user\" WHERE id = ?",
                    Boolean.class, fixture.invitee())).isTrue();
        } finally {
            jdbc.execute("DROP TRIGGER IF EXISTS " + fault + " ON \"user\"");
            jdbc.execute("DROP FUNCTION " + fault + "()");
        }

        mvc.perform(join(fixture.code(), fixture.invitee())).andExpect(status().isOk());
        mvc.perform(join(fixture.code(), fixture.invitee())).andExpect(status().isConflict())
                .andExpect(jsonPath("$.error").value("you are already a member of this workspace"));
        assertJoinState(fixture, 1, "accepted");
        assertThat(jdbc.queryForObject("SELECT onboarded_at IS NOT NULL FROM \"user\" WHERE id = ?",
                Boolean.class, fixture.invitee())).isTrue();
    }

    @Test
    void linkDoesNotSettleAnExpiredInvitation() throws Exception {
        var fixture = shareInvitation(1, true);
        mvc.perform(join(fixture.code(), fixture.invitee())).andExpect(status().isOk());
        assertJoinState(fixture, 1, "pending");
    }

    @Test
    void concurrentJoinersCanOnlyClaimTheLastUseOnce() throws Exception {
        var fixture = shareInvitation(1, false);
        var first = join(fixture.code(), fixture.invitee());
        var second = join(fixture.code(), createUser("other"));
        var ready = new CyclicBarrier(2);
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = List.of(first, second).stream().map(request -> clients.submit(() -> {
                ready.await();
                return mvc.perform(request).andReturn().getResponse().getStatus();
            })).toList();
            int firstStatus = results.getFirst().get();
            int secondStatus = results.getLast().get();
            assertThat(List.of(firstStatus, secondStatus)).containsExactlyInAnyOrder(200, 404);
            assertJoinState(fixture, 1, firstStatus == 200 ? "accepted" : "pending");
        }
    }

    @Test
    void invitationsRoleTransitionsGuestProjectsShareLinksAndProjectDeletion() throws Exception {
        UUID owner = createUser("owner");
        UUID admin = createUser("admin");
        UUID invitee = createUser("invitee");
        UUID guestInvitee = createUser("guest-invitee");
        UUID shareJoiner = createUser("share-joiner");

        UUID wsId = UUID.randomUUID();
        createdWorkspaces.add(wsId);
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Collab', ?, 'COL')",
                wsId, "col-" + wsId.toString().substring(0, 8));
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')", wsId, owner);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'admin')", wsId, admin);

        UUID pubProject = UUID.randomUUID();
        UUID ownerPrivateProject = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO project (id, workspace_id, title, visibility, creator_type, creator_id)
                VALUES (?, ?, 'Public Roadmap', 'workspace', 'member', ?),
                       (?, ?, 'Owner Secret', 'private', 'member', ?)
                """, pubProject, wsId, admin, ownerPrivateProject, wsId, owner);
        jdbc.update("INSERT INTO project_member (workspace_id, project_id, user_id, added_by) VALUES (?, ?, ?, ?)",
                wsId, ownerPrivateProject, owner, owner);

        // Seat capacity full blocks member invitation with 409 seat_capacity_full.
        SEAT_CAPACITY_FULL.put(wsId, true);
        JsonNode fullErr = json.readTree(mvc.perform(post("/api/workspaces/" + wsId + "/members")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("email", emailOf(invitee), "role", "member"))))
                .andExpect(status().isConflict())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(fullErr.get("code").asText()).isEqualTo("seat_capacity_full");
        SEAT_CAPACITY_FULL.remove(wsId);

        // Admin cannot invite a guest into a private project hidden from admin!
        mvc.perform(post("/api/workspaces/" + wsId + "/members")
                        .header("Authorization", "Bearer " + jwt(admin))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "email", emailOf(guestInvitee),
                                "role", "guest",
                                "project_ids", List.of(ownerPrivateProject.toString())))))
                .andExpect(status().isBadRequest());

        // Owner invites guest into both pubProject and ownerPrivateProject -> 201 Created.
        JsonNode guestInv = json.readTree(mvc.perform(post("/api/workspaces/" + wsId + "/members/")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "email", emailOf(guestInvitee),
                                "role", "guest",
                                "project_ids", List.of(pubProject.toString(), ownerPrivateProject.toString())))))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray());
        UUID guestInvId = UUID.fromString(guestInv.get("id").asText());
        assertThat(guestInv.get("project_ids")).hasSize(2);

        // Wrong user cannot accept invitation -> 403.
        mvc.perform(post("/api/invitations/" + guestInvId + "/accept")
                        .header("Authorization", "Bearer " + jwt(invitee)))
                .andExpect(status().isForbidden());

        // Guest accepts invitation -> 200 OK + project_member rows created + idempotent re-accept.
        JsonNode acceptedGuest = json.readTree(mvc.perform(post("/api/invitations/" + guestInvId + "/accept")
                        .header("Authorization", "Bearer " + jwt(guestInvitee)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        UUID guestMemberId = UUID.fromString(acceptedGuest.get("id").asText());
        assertThat(acceptedGuest.get("role").asText()).isEqualTo("guest");
        assertThat(acceptedGuest.required("name").asText()).isNotBlank();
        assertThat(acceptedGuest.required("email").asText()).contains("@");
        assertThat(acceptedGuest.has("avatar_url")).isTrue();
        assertThat(jdbc.queryForObject("SELECT onboarded_at IS NOT NULL FROM \"user\" WHERE id=?",
                Boolean.class, guestInvitee)).isTrue();
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM project_member WHERE workspace_id = ? AND user_id = ?",
                Integer.class, wsId, guestInvitee)).isEqualTo(2);

        // Re-accept is idempotent!
        mvc.perform(post("/api/invitations/" + guestInvId + "/accept")
                        .header("Authorization", "Bearer " + jwt(guestInvitee)))
                .andExpect(status().isOk());

        // Route 13: Admin replaces guest's projects with empty list -> hidden ownerPrivateProject MUST be preserved!
        mvc.perform(put("/api/workspaces/" + wsId + "/members/" + guestMemberId + "/projects")
                        .header("Authorization", "Bearer " + jwt(admin))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"project_ids\":[]}"))
                .andExpect(status().isOk());
        List<UUID> survivingProjects = jdbc.queryForList(
                "SELECT project_id FROM project_member WHERE workspace_id = ? AND user_id = ?",
                UUID.class, wsId, guestInvitee);
        assertThat(survivingProjects).containsExactly(ownerPrivateProject);

        // Route 11: Promote guest -> member, then demote member -> guest (verifying runtime/agent archive).
        JsonNode promoted = json.readTree(mvc.perform(patch("/api/workspaces/" + wsId + "/members/" + guestMemberId)
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"role\":\"member\"}"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(promoted.get("role").asText()).isEqualTo("member");

        UUID runtimeId = UUID.randomUUID();
        UUID agentId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent_runtime (id, workspace_id, name, runtime_mode, provider, status, device_info, owner_id)
                VALUES (?, ?, 'Dev Mac', 'local', 'claude_code', 'online', 'macOS', ?)
                """, runtimeId, wsId, guestInvitee);
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_config, runtime_id, status, owner_id, visibility)
                VALUES (?, ?, 'Helper', 'local', '{}'::jsonb, ?, 'idle', ?, 'workspace')
                """, agentId, wsId, runtimeId, guestInvitee);

        JsonNode demoted = json.readTree(mvc.perform(patch("/api/workspaces/" + wsId + "/members/" + guestMemberId + "/")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "role", "guest",
                                "project_ids", List.of(pubProject.toString())))))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(demoted.get("role").asText()).isEqualTo("guest");
        assertThat(jdbc.queryForObject(
                "SELECT archived_at IS NOT NULL FROM agent WHERE id = ?", Boolean.class, agentId)).isTrue();
        assertThat(jdbc.queryForObject(
                "SELECT status FROM agent_runtime WHERE id = ?", String.class, runtimeId)).isEqualTo("offline");

        // Route 12: DELETE /api/workspaces/{id}/members/{memberId}
        mvc.perform(delete("/api/workspaces/" + wsId + "/members/" + guestMemberId)
                        .header("Authorization", "Bearer " + jwt(admin)))
                .andExpect(status().isNoContent());
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM member WHERE id = ?", Integer.class, guestMemberId)).isZero();

        // Route 15: POST /api/share-links/join (with max_uses = 1 and pending invitation settlement).
        String shareCode = "join-" + UUID.randomUUID().toString().substring(0, 12);
        jdbc.update("""
                INSERT INTO workspace_share_link (id, workspace_id, code, created_by, role, max_uses, use_count, is_active)
                VALUES (?, ?, ?, ?, 'member', 1, 0, true)
                """, UUID.randomUUID(), wsId, shareCode, owner);
        UUID pendingInv = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO workspace_invitation (id, workspace_id, inviter_id, invitee_email, invitee_user_id, role, expires_at)
                VALUES (?, ?, ?, ?, ?, 'member', ?)
                """, pendingInv, wsId, owner, emailOf(shareJoiner), shareJoiner,
                OffsetDateTime.now(ZoneOffset.UTC).plusDays(3));

        JsonNode joined = json.readTree(mvc.perform(post("/api/share-links/join")
                        .header("Authorization", "Bearer " + jwt(shareJoiner))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("code", shareCode))))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(joined.requiredAt("/member/role").asText()).isEqualTo("member");
        assertThat(joined.requiredAt("/member/user_id").asText()).isEqualTo(shareJoiner.toString());
        assertThat(joined.requiredAt("/member/name").asText()).isNotBlank();
        assertThat(joined.requiredAt("/member/email").asText()).contains("@");
        assertThat(joined.required("workspace_id").asText()).isEqualTo(wsId.toString());
        assertThat(joined.required("workspace_slug").asText())
                .isEqualTo(jdbc.queryForObject("SELECT slug FROM workspace WHERE id=?", String.class, wsId));
        assertThat(jdbc.queryForObject(
                "SELECT status FROM workspace_invitation WHERE id = ?", String.class, pendingInv))
                .isEqualTo("accepted");

        // Second user trying exhausted max_uses=1 link gets 404.
        mvc.perform(post("/api/share-links/join")
                        .header("Authorization", "Bearer " + jwt(invitee))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("code", shareCode))))
                .andExpect(status().isNotFound());

        // Route 16: DELETE /api/projects/{id}/
        // Non-creator member cannot delete pubProject -> 403; hidden private project returns 404 to admin; creator admin deletes pubProject -> 204.
        mvc.perform(delete("/api/projects/" + pubProject)
                        .header("Authorization", "Bearer " + jwt(shareJoiner))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isForbidden());
        mvc.perform(delete("/api/projects/" + ownerPrivateProject)
                        .header("Authorization", "Bearer " + jwt(admin))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isNotFound());
        mvc.perform(delete("/api/projects/" + pubProject + "/")
                        .header("Authorization", "Bearer " + jwt(admin))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isNoContent());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM project WHERE id = ?", Integer.class, pubProject)).isZero();
    }
}
