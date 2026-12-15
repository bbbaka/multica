package ai.multica.server.workspaces;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@SpringBootTest(properties = {
        "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
        "REDIS_URL=",
        "JWT_SECRET=doc-account-telemetry-integration-secret",
        "ACCESS_ALLOWED_EMAILS=",
        "CLOUDFRONT_KEY_PAIR_ID=",
        "S3_BUCKET=",
        "COLLAB_INTERNAL_URL=",
        "MULTICA_CLOUD_URL=",
        "MULTICA_PUBLIC_URL=https://api.example.test/"
})
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class DocumentAccountTelemetryIntegrationTest {

    private static HttpServer themeRegistry;

    @DynamicPropertySource
    static void registerThemeRegistry(DynamicPropertyRegistry registry) throws IOException {
        if (themeRegistry == null) {
            themeRegistry = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            byte[] shotBytes = new byte[]{(byte) 0x89, 'P', 'N', 'G', 9, 9};
            String indexJson = """
                    {
                      "themes": [
                        {
                          "id": "nord-dark",
                          "name": "Nord Dark",
                          "author": "Multica",
                          "repo": "multica-ai/nord",
                          "description": "Arctic palette",
                          "modes": ["dark"],
                          "version": "2.0.0",
                          "tag": "v2.0.0",
                          "package": {
                            "url": "https://example.invalid/nord.zip",
                            "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                            "size": 128
                          },
                          "screenshots": {"dark": "nord-dark.png"}
                        }
                      ]
                    }
                    """;
            themeRegistry.createContext("/index.json", ex -> {
                byte[] b = indexJson.getBytes(UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(200, b.length);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(b);
                }
            });
            themeRegistry.createContext("/nord-dark.png", ex -> {
                ex.getResponseHeaders().set("Content-Type", "image/png");
                ex.sendResponseHeaders(200, shotBytes.length);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(shotBytes);
                }
            });
            themeRegistry.start();
        }
        registry.add("MULTICA_THEME_REGISTRY_URL",
                () -> "http://127.0.0.1:" + themeRegistry.getAddress().getPort() + "/index.json");
    }

    @AfterAll
    static void stopRegistry() {
        if (themeRegistry != null) {
            themeRegistry.stop(0);
            themeRegistry = null;
        }
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired SessionTokens sessions;
    @Autowired WorkspaceMailService mailService;
    @Autowired AccountDeletionCleanupRunner cleanupRunner;
    @Autowired WorkspaceTeardownService teardownService;

    private final List<UUID> createdWorkspaces = new ArrayList<>();
    private final List<UUID> createdUsers = new ArrayList<>();

    @AfterEach
    void cleanup() {
        mailService.setDeletionCodeListener(null);
        for (UUID wsId : createdWorkspaces) {
            try {
                teardownService.deleteWorkspaceData(wsId, null);
                jdbc.update("DELETE FROM workspace_object_purge WHERE workspace_id = ?", wsId);
            } catch (Exception ignored) {
            }
        }
        createdWorkspaces.clear();
        for (UUID uid : createdUsers) {
            try {
                jdbc.update("DELETE FROM account_deletion WHERE user_id = ?", uid);
                jdbc.update("DELETE FROM feedback WHERE user_id = ?", uid);
                jdbc.update("DELETE FROM client_usage_daily WHERE user_id = ?", uid);
                jdbc.update("DELETE FROM personal_access_token WHERE user_id = ?", uid);
                jdbc.update("DELETE FROM member WHERE user_id = ?", uid);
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

    private String issuePat(UUID userId) throws Exception {
        String raw = "mul_" + UUID.randomUUID().toString().replace("-", "");
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw.getBytes(UTF_8)));
        jdbc.update("""
                INSERT INTO personal_access_token (id, user_id, name, token_hash, token_prefix)
                VALUES (?, ?, 'CLI PAT', ?, 'mul_test')
                """, UUID.randomUUID(), userId, hash);
        return raw;
    }

    @Test
    void documentDeleteMoveFolderMoveAndThreadedCommentsWithAgentTasks() throws Exception {
        UUID owner = createUser("doc-owner");
        UUID creator = createUser("doc-creator");
        UUID bystander = createUser("doc-bystander");

        UUID wsId = UUID.randomUUID();
        createdWorkspaces.add(wsId);
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Docs WS', ?, 'DOC')",
                wsId, "docs-" + wsId.toString().substring(0, 8));
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')", wsId, owner);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", wsId, creator);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", wsId, bystander);

        UUID runtimeId = UUID.randomUUID();
        UUID ownerAgentId = UUID.randomUUID();
        UUID bystanderAgentId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent_runtime (id, workspace_id, name, runtime_mode, provider, status, device_info, owner_id)
                VALUES (?, ?, 'Doc Runtime', 'local', 'claude_code', 'online', 'macOS', ?)
                """, runtimeId, wsId, creator);
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_config, runtime_id, status, owner_id, visibility, permission_mode)
                VALUES (?, ?, 'CreatorBot', 'local', '{}'::jsonb, ?, 'idle', ?, 'workspace', 'public_to'),
                       (?, ?, 'BystanderBot', 'local', '{}'::jsonb, ?, 'idle', ?, 'workspace', 'public_to')
                """, ownerAgentId, wsId, runtimeId, creator, bystanderAgentId, wsId, runtimeId, bystander);
        jdbc.update("""
                INSERT INTO agent_invocation_target (agent_id, target_type, target_id)
                VALUES (?, 'workspace', ?), (?, 'workspace', ?)
                """, ownerAgentId, wsId, bystanderAgentId, wsId);

        // Create folders and doc via existing /api/doc-folders & /api/docs routes.
        UUID rootFolder = UUID.fromString(json.readTree(mvc.perform(post("/api/doc-folders")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"title\":\"Specs\",\"visibility\":\"workspace\"}"))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray()).get("id").asText());

        UUID childFolder = UUID.fromString(json.readTree(mvc.perform(post("/api/doc-folders")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("title", "Subspecs", "parent_id", rootFolder.toString()))))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray()).get("id").asText());

        UUID privateFolder = UUID.fromString(json.readTree(mvc.perform(post("/api/doc-folders")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"title\":\"My Drafts\",\"visibility\":\"private\"}"))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray()).get("id").asText());

        UUID docId = UUID.fromString(json.readTree(mvc.perform(post("/api/docs")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "title", "Architecture RFC",
                                "content", "Hello world architecture spec",
                                "folder_id", childFolder.toString()))))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray()).get("id").asText());

        // Route 19: POST /api/doc-folders/{id}/move rejects cycle with 400 folder_cycle.
        JsonNode cycleErr = json.readTree(mvc.perform(post("/api/doc-folders/" + rootFolder + "/move")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("parent_id", childFolder.toString()))))
                .andExpect(status().isBadRequest())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(cycleErr.get("code").asText()).isEqualTo("folder_cycle");

        // Route 20: POST /api/docs/{id}/comments/ creates root discussion, notifies @mentioned member, and enqueues @agent task!
        JsonNode rootComment = json.readTree(mvc.perform(post("/api/docs/" + docId + "/comments/")
                        .header("Authorization", "Bearer " + jwt(bystander))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "content", "Question for [@Owner](mention://member/" + owner + ") and [@Bot](mention://agent/" + bystanderAgentId + ")",
                                "anchor_quote", "architecture spec",
                                "anchor_prefix", "Hello world ",
                                "anchor_suffix", ""))))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray());
        UUID rootCommentId = UUID.fromString(rootComment.get("id").asText());
        assertThat(rootComment.get("anchor_quote").asText()).isEqualTo("architecture spec");

        // Verify inbox notification for @mentioned owner and queued doc task for bystanderAgentId!
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'doc_mentioned'",
                Integer.class, wsId, owner)).isOne();
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM agent_task_queue WHERE doc_id = ? AND doc_thread_id = ? AND agent_id = ? AND status = 'queued'",
                Integer.class, docId, rootCommentId, bystanderAgentId)).isOne();

        // Reply to root comment without explicit @mention continues with the thread's agent and coalesces into the queued task!
        JsonNode reply1 = json.readTree(mvc.perform(post("/api/docs/" + docId + "/comments")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "parent_id", rootCommentId.toString(),
                                "content", "Follow-up detail"))))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray());
        UUID reply1Id = UUID.fromString(reply1.get("id").asText());
        assertThat(reply1.get("parent_id").asText()).isEqualTo(rootCommentId.toString());

        // Replying to a reply flattens 1-level onto rootCommentId!
        JsonNode reply2 = json.readTree(mvc.perform(post("/api/docs/" + docId + "/comments")
                        .header("Authorization", "Bearer " + jwt(owner))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "parent_id", reply1Id.toString(),
                                "content", "Nested reply flattened"))))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray());
        UUID reply2Id = UUID.fromString(reply2.get("id").asText());
        assertThat(reply2.get("parent_id").asText()).isEqualTo(rootCommentId.toString());

        // Route 21: DELETE /api/docs/{id}/comments/{docCommentId}
        // Non-author gets 403.
        mvc.perform(delete("/api/docs/" + docId + "/comments/" + reply2Id)
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isForbidden());
        // Deleting a reply leaves the root thread's queued task alive!
        mvc.perform(delete("/api/docs/" + docId + "/comments/" + reply2Id)
                        .header("Authorization", "Bearer " + jwt(owner))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isNoContent());
        assertThat(jdbc.queryForObject(
                "SELECT status FROM agent_task_queue WHERE doc_id = ? AND doc_thread_id = ?",
                String.class, docId, rootCommentId)).isEqualTo("queued");

        // Route 18: POST /api/docs/{id}/move across scope without explicit visibility returns 400 visibility_change_required.
        JsonNode visReqErr = json.readTree(mvc.perform(post("/api/docs/" + docId + "/move")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("folder_id", privateFolder.toString()))))
                .andExpect(status().isBadRequest())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(visReqErr.get("code").asText()).isEqualTo("visibility_change_required");

        // Moving doc into creator's private folder WITH visibility='private' succeeds AND cancels bystander-originated doc task!
        JsonNode movedPrivate = json.readTree(mvc.perform(post("/api/docs/" + docId + "/move")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "folder_id", privateFolder.toString(),
                                "visibility", "private"))))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(movedPrivate.get("visibility").asText()).isEqualTo("private");
        assertThat(movedPrivate.get("owner_id").asText()).isEqualTo(creator.toString());
        assertThat(jdbc.queryForObject(
                "SELECT status FROM agent_task_queue WHERE doc_id = ? AND doc_thread_id = ?",
                String.class, docId, rootCommentId)).isEqualTo("cancelled");

        // Move back to workspace root so we can test PAT rejection and creator deletion on Route 17.
        mvc.perform(post("/api/docs/" + docId + "/move")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"folder_id\":null,\"visibility\":\"workspace\"}"))
                .andExpect(status().isOk());

        // Start another doc comment + task to verify deleteDoc cancels doc tasks, and verify root comment deletion cancels thread task.
        JsonNode secondRoot = json.readTree(mvc.perform(post("/api/docs/" + docId + "/comments")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "content", "Check [@Bot](mention://agent/" + ownerAgentId + ")",
                                "anchor_quote", "Hello world"))))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsByteArray());
        UUID secondRootId = UUID.fromString(secondRoot.get("id").asText());
        assertThat(jdbc.queryForObject(
                "SELECT status FROM agent_task_queue WHERE doc_id = ? AND doc_thread_id = ?",
                String.class, docId, secondRootId)).isEqualTo("queued");

        mvc.perform(delete("/api/docs/" + docId + "/comments/" + secondRootId)
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isNoContent());
        assertThat(jdbc.queryForObject(
                "SELECT status FROM agent_task_queue WHERE doc_id = ? AND doc_thread_id = ?",
                String.class, docId, secondRootId)).isEqualTo("cancelled");

        // Route 17: DELETE /api/docs/{id}/ MUST reject mul_ PAT with 403 "only humans can delete docs"!
        String creatorPat = issuePat(creator);
        JsonNode patRejected = json.readTree(mvc.perform(delete("/api/docs/" + docId + "/")
                        .header("Authorization", "Bearer " + creatorPat)
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isForbidden())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(patRejected.get("error").asText()).isEqualTo("only humans can delete docs");

        // Bystander cannot delete creator's workspace doc -> 403.
        mvc.perform(delete("/api/docs/" + docId)
                        .header("Authorization", "Bearer " + jwt(bystander))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isForbidden());

        // Signed-in creator session deletes doc -> 204.
        mvc.perform(delete("/api/docs/" + docId + "/")
                        .header("Authorization", "Bearer " + jwt(creator))
                        .header("X-Workspace-ID", wsId.toString()))
                .andExpect(status().isNoContent());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM doc WHERE id = ?", Integer.class, docId)).isZero();
    }

    @Test
    void accountDeletionPreflightCodeCommitAndCleanupRunnerEndToEnd() throws Exception {
        UUID doomed = createUser("doomed");
        UUID coMember = createUser("comember");
        String doomedEmail = emailOf(doomed);
        String doomedJwt = jwt(doomed);
        String doomedPat = issuePat(doomed);

        // Sole-member workspace (to be deleted) and multi-member workspace (initially sole owner -> blocker!).
        UUID soleWs = UUID.randomUUID();
        UUID sharedWs = UUID.randomUUID();
        createdWorkspaces.add(soleWs);
        createdWorkspaces.add(sharedWs);
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Solo', ?, 'SOL'), (?, 'Shared', ?, 'SHR')",
                soleWs, "solo-" + soleWs.toString().substring(0, 8),
                sharedWs, "shrd-" + sharedWs.toString().substring(0, 8));
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')", soleWs, doomed);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner')", sharedWs, doomed);
        UUID coMemberRowId = jdbc.queryForObject(
                "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'admin') RETURNING id",
                UUID.class, sharedWs, coMember);

        // Personal chat session in sharedWs to verify personal_data cleanup!
        UUID agentId = UUID.randomUUID();
        UUID chatSessionId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_config, status, visibility)
                VALUES (?, ?, 'ChatBot', 'local', '{}'::jsonb, 'idle', 'workspace')
                """, agentId, sharedWs);
        jdbc.update("""
                INSERT INTO chat_session (id, workspace_id, agent_id, creator_id, title, status)
                VALUES (?, ?, ?, ?, 'Personal Chat', 'active')
                """, chatSessionId, sharedWs, agentId, doomed);

        // PAT is rejected on all /api/me/deletion* routes with 403!
        mvc.perform(get("/api/me/deletion/preflight")
                        .header("Authorization", "Bearer " + doomedPat))
                .andExpect(status().isForbidden());

        // Route 22: Preflight reports sole_owner blocker on sharedWs and workspaces_to_delete=[soleWs].
        JsonNode preflight1 = json.readTree(mvc.perform(get("/api/me/deletion/preflight")
                        .header("Authorization", "Bearer " + doomedJwt))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(preflight1.get("can_delete").asBoolean()).isFalse();
        assertThat(preflight1.get("blockers").get(0).get("kind").asText()).isEqualTo("sole_owner");
        assertThat(preflight1.get("workspaces_to_delete")).hasSize(1);
        assertThat(preflight1.get("workspaces_to_delete").get(0).get("id").asText()).isEqualTo(soleWs.toString());

        // Route 23: Requesting code while blocked returns 409 account_deletion_blocked.
        JsonNode codeBlocked = json.readTree(mvc.perform(post("/api/me/deletion/code")
                        .header("Authorization", "Bearer " + doomedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("email", doomedEmail))))
                .andExpect(status().isConflict())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(codeBlocked.get("code").asText()).isEqualTo("account_deletion_blocked");

        // Promote coMember to co-owner so blocker clears!
        jdbc.update("UPDATE member SET role = 'owner' WHERE id = ?", coMemberRowId);

        JsonNode preflight2 = json.readTree(mvc.perform(get("/api/me/deletion/preflight")
                        .header("Authorization", "Bearer " + doomedJwt))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(preflight2.get("can_delete").asBoolean()).isTrue();

        // Email mismatch returns 400 email_mismatch.
        JsonNode mismatch = json.readTree(mvc.perform(post("/api/me/deletion/code")
                        .header("Authorization", "Bearer " + doomedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"email\":\"wrong@example.test\"}"))
                .andExpect(status().isBadRequest())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(mismatch.get("code").asText()).isEqualTo("email_mismatch");

        // Capture verification code via listener + verify 60s cooldown 429!
        AtomicReference<String> capturedCode = new AtomicReference<>();
        mailService.setDeletionCodeListener((to, code) -> capturedCode.set(code));

        mvc.perform(post("/api/me/deletion/code")
                        .header("Authorization", "Bearer " + doomedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("email", doomedEmail.toUpperCase()))))
                .andExpect(status().isOk());
        assertThat(capturedCode.get()).matches("[0-9]{6}");

        mvc.perform(post("/api/me/deletion/code")
                        .header("Authorization", "Bearer " + doomedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of("email", doomedEmail))))
                .andExpect(status().isTooManyRequests());

        // Wrong code returns 400 invalid_code.
        String wrongCode = "000000".equals(capturedCode.get()) ? "999999" : "000000";
        JsonNode badCode = json.readTree(mvc.perform(post("/api/me/deletion")
                        .header("Authorization", "Bearer " + doomedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "email", doomedEmail,
                                "code", wrongCode,
                                "workspace_ids_to_delete", List.of(soleWs.toString())))))
                .andExpect(status().isBadRequest())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(badCode.get("code").asText()).isEqualTo("invalid_code");

        // Omitting soleWs from workspace_ids_to_delete returns 409 account_deletion_changed!
        JsonNode changed = json.readTree(mvc.perform(post("/api/me/deletion")
                        .header("Authorization", "Bearer " + doomedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "email", doomedEmail,
                                "code", capturedCode.get(),
                                "workspace_ids_to_delete", List.of()))))
                .andExpect(status().isConflict())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(changed.get("code").asText()).isEqualTo("account_deletion_changed");

        // Route 24: Confirmed deletion succeeds with 200 {"status":"deleted"} and clears cookies!
        MvcResult delRes = mvc.perform(post("/api/me/deletion")
                        .header("Authorization", "Bearer " + doomedJwt)
                        .header("X-Client-Platform", "desktop")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json.writeValueAsString(Map.of(
                                "email", doomedEmail,
                                "code", capturedCode.get(),
                                "workspace_ids_to_delete", List.of(soleWs.toString())))))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(json.readTree(delRes.getResponse().getContentAsByteArray()).get("status").asText())
                .isEqualTo("deleted");
        assertThat(delRes.getResponse().getHeaders(HttpHeaders.SET_COOKIE))
                .anyMatch(h -> h.startsWith("multica_auth=;"));

        // Tombstoned user's JWT and PAT are immediately rejected with 401!
        mvc.perform(get("/api/me").header("Authorization", "Bearer " + doomedJwt))
                .andExpect(status().isUnauthorized());
        mvc.perform(get("/api/me").header("Authorization", "Bearer " + doomedPat))
                .andExpect(status().isUnauthorized());

        // Wait or drive cleanupRunner to completion and assert soleWs deleted, sharedWs left, chat deleted, row completed!
        UUID deletionId = jdbc.queryForObject(
                "SELECT id FROM account_deletion WHERE user_id = ?", UUID.class, doomed);
        for (int i = 0; i < 40; i++) {
            String st = jdbc.queryForObject(
                    "SELECT status FROM account_deletion WHERE id = ?", String.class, deletionId);
            if ("completed".equals(st)) {
                break;
            }
            cleanupRunner.runCleanup(deletionId);
            Thread.sleep(50);
        }

        assertThat(jdbc.queryForObject(
                "SELECT status FROM account_deletion WHERE id = ?", String.class, deletionId))
                .isEqualTo("completed");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM workspace WHERE id = ?", Integer.class, soleWs)).isZero();
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM member WHERE workspace_id = ? AND user_id = ?",
                Integer.class, sharedWs, doomed)).isZero();
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM chat_session WHERE id = ?", Integer.class, chatSessionId)).isZero();
    }

    @Test
    void themeStoreFeedbackRateLimitAndClientUsageStrictValidation() throws Exception {
        UUID user = createUser("telemetry");
        UUID wsId = UUID.randomUUID();
        createdWorkspaces.add(wsId);
        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Telemetry', ?, 'TEL')",
                wsId, "tel-" + wsId.toString().substring(0, 8));
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", wsId, user);

        // Routes 25 & 27: GET /api/theme-store/themes & /screenshots/{mode}
        JsonNode themesResp = json.readTree(mvc.perform(get("/api/theme-store/themes")
                        .header("Authorization", "Bearer " + jwt(user)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsByteArray());
        assertThat(themesResp.get("themes")).hasSize(1);
        assertThat(themesResp.get("themes").get(0).get("id").asText()).isEqualTo("nord-dark");

        mvc.perform(get("/api/theme-store/themes/nord-dark/screenshots/dark")
                        .header("Authorization", "Bearer " + jwt(user)))
                .andExpect(status().isOk());
        mvc.perform(get("/api/theme-store/themes/unknown-theme/package")
                        .header("Authorization", "Bearer " + jwt(user)))
                .andExpect(status().isNotFound());

        // Route 28: POST /api/feedback (context validation + 10/hour rate limit -> 429).
        mvc.perform(post("/api/feedback")
                        .header("Authorization", "Bearer " + jwt(user))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"message":"Bug report","context":{"kind":"unknown_kind","trigger":"nav","error":{"name":"E","message":"M"}}}
                                """))
                .andExpect(status().isBadRequest());

        for (int i = 0; i < 10; i++) {
            mvc.perform(post("/api/feedback")
                            .header("Authorization", "Bearer " + jwt(user))
                            .header("X-Client-Platform", "desktop")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(json.writeValueAsString(Map.of(
                                    "message", "Feedback #" + i,
                                    "workspace_id", wsId.toString(),
                                    "context", Map.of(
                                            "kind", "desktop_route_error",
                                            "trigger", "route",
                                            "error", Map.of("name", "TypeError", "message", "boom"))))))
                    .andExpect(status().isCreated());
        }
        mvc.perform(post("/api/feedback")
                        .header("Authorization", "Bearer " + jwt(user))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"message\":\"11th submission\"}"))
                .andExpect(status().isTooManyRequests());

        // Route 29: POST /api/client-usage
        UUID installId = UUID.randomUUID();
        // Unknown JSON field rejected with 400.
        mvc.perform(post("/api/client-usage")
                        .header("Authorization", "Bearer " + jwt(user))
                        .header("X-Client-Platform", "web")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"install_id\":\"" + installId + "\",\"extra\":1}"))
                .andExpect(status().isBadRequest());

        // Trailing JSON token rejected with 400.
        mvc.perform(post("/api/client-usage")
                        .header("Authorization", "Bearer " + jwt(user))
                        .header("X-Client-Platform", "web")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"install_id\":\"" + installId + "\"}{}"))
                .andExpect(status().isBadRequest());

        // Runtime probe rejected from web platform with 400.
        mvc.perform(post("/api/client-usage")
                        .header("Authorization", "Bearer " + jwt(user))
                        .header("X-Client-Platform", "web")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"install_id":"%s","runtime":{"probe_result":"error"}}
                                """.formatted(installId)))
                .andExpect(status().isBadRequest());

        // Non-member / unknown workspace rejected with 403!
        mvc.perform(post("/api/client-usage")
                        .header("Authorization", "Bearer " + jwt(user))
                        .header("X-Client-Platform", "desktop")
                        .header("X-Workspace-ID", UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"install_id\":\"" + installId + "\"}"))
                .andExpect(status().isForbidden());

        // Valid desktop runtime probe -> 204, followed by activity-only ping preserving runtime snapshot!
        mvc.perform(post("/api/client-usage")
                        .header("Authorization", "Bearer " + jwt(user))
                        .header("X-Client-Platform", "desktop")
                        .header("X-Client-Version", "0.9.5")
                        .header("X-Client-OS", "macOS")
                        .header("X-Workspace-ID", wsId.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "install_id": "%s",
                                  "runtime": {
                                    "probe_result": "success",
                                    "runtime_count": 2,
                                    "provider_summary": {"claude_code": 1, "codex": 1},
                                    "online_count": 2,
                                    "offline_count": 0
                                  }
                                }
                                """.formatted(installId)))
                .andExpect(status().isNoContent());

        mvc.perform(post("/api/client-usage")
                        .header("Authorization", "Bearer " + jwt(user))
                        .header("X-Client-Platform", "desktop")
                        .header("X-Client-Version", "0.9.6")
                        .header("X-Client-OS", "macOS")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"install_id\":\"" + installId + "\"}"))
                .andExpect(status().isNoContent());

        Map<String, Object> row = jdbc.queryForMap(
                "SELECT client_version, os, workspace_id, probe_result, runtime_count FROM client_usage_daily WHERE user_id = ? AND install_id = ?",
                user, installId);
        assertThat(row.get("client_version")).isEqualTo("0.9.6");
        assertThat(row.get("os")).isEqualTo("macos");
        assertThat(row.get("workspace_id")).isEqualTo(wsId);
        assertThat(row.get("probe_result")).isEqualTo("success");
        assertThat(((Number) row.get("runtime_count")).intValue()).isEqualTo(2);
    }
}
