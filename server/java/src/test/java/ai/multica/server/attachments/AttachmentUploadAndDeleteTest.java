package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.storage.LocalObjectStorage;
import ai.multica.server.storage.ObjectStorage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.awt.Color;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import javax.imageio.ImageIO;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationUtils;

@SpringBootTest(
        properties = {
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=",
            "JWT_SECRET=attachment-upload-delete-test-secret",
            "ACCESS_ALLOWED_EMAILS=",
            "CLOUDFRONT_KEY_PAIR_ID=",
            "S3_BUCKET=",
            "COLLAB_INTERNAL_URL=",
            "MULTICA_PUBLIC_URL=https://api.example.test/"
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Transactional
class AttachmentUploadAndDeleteTest {
    private static final Path ROOT =
            Path.of("../bin/java/attachments-test-" + UUID.randomUUID()).toAbsolutePath().normalize();

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    @Autowired
    SessionTokens sessions;

    @Autowired
    ObjectStorage objectStorage;

    @Autowired
    ApplicationEvents events;

    private final UUID workspace = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final UUID member = UUID.randomUUID();
    private final UUID guest = UUID.randomUUID();
    private final UUID openProject = UUID.randomUUID();
    private final UUID privateProject = UUID.randomUUID();
    private String ownerToken;
    private String memberToken;
    private String guestToken;

    @DynamicPropertySource
    static void configureLocal(DynamicPropertyRegistry registry) {
        registry.add("LOCAL_UPLOAD_DIR", ROOT::toString);
        registry.add("LOCAL_UPLOAD_BASE_URL", () -> "https://api.example.test");
    }

    @BeforeEach
    void setup() throws Exception {
        Files.createDirectories(ROOT);
        jdbc.update(
                "INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Uploads', ?, 'UPL')",
                workspace,
                "uploads-" + workspace);
        insertUserAndMember(owner, "Owner", "owner");
        insertUserAndMember(member, "Member", "member");
        insertUserAndMember(guest, "Guest", "guest");
        ownerToken = sessions.issue(owner, owner + "@example.test", "Owner");
        memberToken = sessions.issue(member, member + "@example.test", "Member");
        guestToken = sessions.issue(guest, guest + "@example.test", "Guest");

        jdbc.update(
                """
                INSERT INTO project (id, workspace_id, title, visibility)
                VALUES (?, ?, 'Open', 'workspace'), (?, ?, 'Secret', 'private')
                """,
                openProject,
                workspace,
                privateProject,
                workspace);
        jdbc.update(
                "INSERT INTO project_member (workspace_id, project_id, user_id) VALUES (?, ?, ?)",
                workspace,
                openProject,
                guest);
    }

    @AfterEach
    void cleanupWorkspaceFiles() throws Exception {
        deleteTreeIfExists(ROOT.resolve("workspaces").resolve(workspace.toString()));
        deleteTreeIfExists(ROOT.resolve("users").resolve(owner.toString()));
        deleteTreeIfExists(ROOT.resolve("users").resolve(member.toString()));
        deleteTreeIfExists(ROOT.resolve("users").resolve(guest.toString()));
    }

    @AfterAll
    static void cleanupRoot() throws Exception {
        deleteTreeIfExists(ROOT);
    }

    private static void deleteTreeIfExists(Path target) throws IOException {
        if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var stream = Files.walk(target)) {
            for (Path p : stream.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }

    private void insertUserAndMember(UUID id, String name, String role) {
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, ?, ?)", id, name, id + "@example.test");
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)", workspace, id, role);
    }

    private UUID createIssue(int number, UUID projectId) {
        return jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, project_id, number, position, creator_type, creator_id, revision)
                VALUES (?, 'Issue', 'todo', ?, ?, ?, 'member', ?, 10) RETURNING id
                """,
                UUID.class,
                workspace,
                projectId,
                number,
                number,
                owner);
    }

    private static String sha256Hex(String raw) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw.getBytes(UTF_8)));
    }

    private byte[] pngBytes(int w, int h) throws IOException {
        BufferedImage img = new BufferedImage(w, h, BufferedImage.TYPE_INT_RGB);
        var g = img.createGraphics();
        g.setColor(Color.BLUE);
        g.fillRect(0, 0, w, h);
        g.dispose();
        var out = new ByteArrayOutputStream();
        ImageIO.write(img, "png", out);
        return out.toByteArray();
    }

    @Test
    void userUploadWithoutWorkspaceStoresFileWithoutDatabaseRowAndRejectsWorkspaceBoundPat() throws Exception {
        byte[] data = pngBytes(32, 24);
        var file = new MockMultipartFile("file", "Avatar.PNG", "application/octet-stream", data);

        // Form field workspace_id must be ignored (only headers/URL query select workspace)
        var res = mvc.perform(multipart("/api/upload-file")
                        .file(file)
                        .param("workspace_id", workspace.toString())
                        .header("Authorization", "Bearer " + memberToken))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode body = json.readTree(res.getContentAsByteArray());
        UUID mintedId = UUID.fromString(body.required("id").asText());
        assertThat(mintedId.version()).isEqualTo(7);
        assertThat(body.required("filename").asText()).isEqualTo("Avatar.PNG");
        assertThat(body.required("url").asText())
                .isEqualTo("https://api.example.test/uploads/users/" + member + "/" + mintedId + ".PNG");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM attachment WHERE id = ?", Long.class, mintedId))
                .isZero();

        Path storedPath = ((LocalObjectStorage) objectStorage)
                .rootDir()
                .resolve("users")
                .resolve(member.toString())
                .resolve(mintedId + ".PNG");
        assertThat(Files.readAllBytes(storedPath)).isEqualTo(data);

        // Workspace-bound PAT cannot upload outside its workspace
        String rawPat = "mul_" + UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO personal_access_token (user_id, name, token_hash, token_prefix, workspace_id)
                VALUES (?, 'Bound', ?, ?, ?)
                """,
                member,
                sha256Hex(rawPat),
                rawPat.substring(0, 12),
                workspace);
        var patErr = mvc.perform(multipart("/api/upload-file")
                        .file(file)
                        .header("Authorization", "Bearer " + rawPat))
                .andExpect(status().isForbidden())
                .andReturn()
                .getResponse();
        assertThat(json.readTree(patErr.getContentAsByteArray()).required("error").asText())
                .isEqualTo("token is bound to a different workspace");
    }

    @Test
    void workspaceUploadsEnforceBoundUrlRuleSniffMimeDimensionsGuestDraftAndPublishEvents() throws Exception {
        UUID issueId = createIssue(1, openProject);
        UUID hiddenIssueId = createIssue(2, privateProject);

        // 1. Unbound workspace upload keeps raw /uploads/... URL and overrides .svg content_type
        var svgPart = new MockMultipartFile("file", "icon.svg", "text/plain", "<svg></svg>".getBytes(UTF_8));
        var unboundRes = mvc.perform(multipart("/api/upload-file")
                        .file(svgPart)
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-Slug", "uploads-" + workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode unbound = json.readTree(unboundRes.getContentAsByteArray());
        assertThat(unbound.required("content_type").asText()).isEqualTo("image/svg+xml");
        assertThat(unbound.required("url").asText()).contains("/uploads/workspaces/" + workspace + "/");
        assertThat(unbound.required("markdown_url").asText())
                .isEqualTo("https://api.example.test/api/attachments/" + unbound.required("id").asText() + "/download");
        assertThat(unbound.has("attachment_download_url")).isFalse();

        // 2. Bound issue upload rewrites url to markdown_url, records dimensions, bumps issue.revision, and emits event
        byte[] image = pngBytes(240, 120);
        var imgPart = new MockMultipartFile("file", "chart.png", "application/octet-stream", image);
        var boundRes = mvc.perform(multipart("/api/upload-file")
                        .file(imgPart)
                        .param("issue_id", issueId.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode bound = json.readTree(boundRes.getContentAsByteArray());
        assertThat(bound.required("issue_id").asText()).isEqualTo(issueId.toString());
        assertThat(bound.required("url").asText()).isEqualTo(bound.required("markdown_url").asText());
        assertThat(bound.required("width").asInt()).isEqualTo(240);
        assertThat(bound.required("height").asInt()).isEqualTo(120);
        assertThat(bound.required("content_type").asText()).isEqualTo("image/png");
        assertThat(jdbc.queryForObject("SELECT revision FROM issue WHERE id = ?", Long.class, issueId))
                .isEqualTo(11L);

        // Hidden project issue_id -> 403 invalid issue_id
        mvc.perform(multipart("/api/upload-file")
                        .file(imgPart)
                        .param("issue_id", hiddenIssueId.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden());

        // 3. Guest upload with issue_id (MUL-9420): stays unbound draft (issue_id == null, raw /uploads/... url)
        var guestRes = mvc.perform(multipart("/api/upload-file")
                        .file(imgPart)
                        .param("issue_id", issueId.toString())
                        .header("Authorization", "Bearer " + guestToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode guestAtt = json.readTree(guestRes.getContentAsByteArray());
        assertThat(guestAtt.required("issue_id").isNull()).isTrue();
        assertThat(guestAtt.required("url").asText()).contains("/uploads/workspaces/" + workspace + "/");
        assertThat(jdbc.queryForObject("SELECT revision FROM issue WHERE id = ?", Long.class, issueId))
                .isEqualTo(11L);

        // 4. Comment upload: guest rejected on member's comment, succeeds on own live comment, rejected on tombstone
        UUID memberComment = jdbc.queryForObject(
                """
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content, revision)
                VALUES (?, ?, 'member', ?, 'Member note', 1) RETURNING id
                """,
                UUID.class,
                workspace,
                issueId,
                member);
        mvc.perform(multipart("/api/upload-file")
                        .file(imgPart)
                        .param("comment_id", memberComment.toString())
                        .header("Authorization", "Bearer " + guestToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden());

        UUID guestComment = jdbc.queryForObject(
                """
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content, revision)
                VALUES (?, ?, 'member', ?, 'Guest note', 5) RETURNING id
                """,
                UUID.class,
                workspace,
                issueId,
                guest);
        var commentUpload = mvc.perform(multipart("/api/upload-file")
                        .file(imgPart)
                        .param("comment_id", guestComment.toString())
                        .header("Authorization", "Bearer " + guestToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode commentAtt = json.readTree(commentUpload.getContentAsByteArray());
        assertThat(commentAtt.required("comment_id").asText()).isEqualTo(guestComment.toString());
        assertThat(jdbc.queryForObject("SELECT revision FROM comment WHERE id = ?", Long.class, guestComment))
                .isEqualTo(6L);

        // Tombstoned comment refuses upload
        jdbc.update("UPDATE comment SET deleted_at = now() WHERE id = ?", memberComment);
        mvc.perform(multipart("/api/upload-file")
                        .file(imgPart)
                        .param("comment_id", memberComment.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden());

        TransactionSynchronizationUtils.triggerAfterCommit();
        List<WorkspaceEvent> published = events.stream(WorkspaceEvent.class).toList();
        assertThat(published)
                .extracting(WorkspaceEvent::type)
                .contains("issue_attachments:changed", "comment:updated");
    }

    @Test
    void chatSessionAndAgentTaskUploadsEnforceOwnershipAgentVisibilityAndTaskBinding() throws Exception {
        UUID runtimeId = jdbc.queryForObject(
                """
                INSERT INTO agent_runtime (workspace_id, name, runtime_mode, provider, status, owner_id)
                VALUES (?, 'Test RT', 'cloud', 'isolated_test', 'online', ?) RETURNING id
                """,
                UUID.class,
                workspace,
                owner);
        UUID privateAgent = jdbc.queryForObject(
                """
                INSERT INTO agent (workspace_id, name, runtime_mode, runtime_id, visibility, permission_mode, status, owner_id)
                VALUES (?, 'Private Bot', 'cloud', ?, 'private', 'private', 'idle', ?) RETURNING id
                """,
                UUID.class,
                workspace,
                runtimeId,
                owner);
        UUID sharedAgent = jdbc.queryForObject(
                """
                INSERT INTO agent (workspace_id, name, runtime_mode, runtime_id, visibility, permission_mode, status, owner_id)
                VALUES (?, 'Shared Bot', 'cloud', ?, 'workspace', 'public_to', 'idle', ?) RETURNING id
                """,
                UUID.class,
                workspace,
                runtimeId,
                owner);
        jdbc.update(
                "INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES (?, 'workspace', ?)",
                sharedAgent,
                workspace);

        // Member's explicitly-created chat session with sharedAgent -> 200 OK
        UUID publicSession = jdbc.queryForObject(
                """
                INSERT INTO chat_session (workspace_id, agent_id, creator_id, title, status, explicitly_created_at)
                VALUES (?, ?, ?, 'Chat', 'active', now()) RETURNING id
                """,
                UUID.class,
                workspace,
                sharedAgent,
                member);
        var txt = new MockMultipartFile("file", "notes.txt", "text/plain", "chat notes".getBytes(UTF_8));
        var chatOk = mvc.perform(multipart("/api/upload-file")
                        .file(txt)
                        .param("chat_session_id", publicSession.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        assertThat(json.readTree(chatOk.getContentAsByteArray())
                        .required("chat_session_id")
                        .asText())
                .isEqualTo(publicSession.toString());

        // Malformed chat_session_id -> 400 "invalid chat session id"
        var badChat = mvc.perform(multipart("/api/upload-file")
                        .file(txt)
                        .param("chat_session_id", "not-a-uuid")
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isBadRequest())
                .andReturn()
                .getResponse();
        assertThat(json.readTree(badChat.getContentAsByteArray()).required("error").asText())
                .isEqualTo("invalid chat session id");

        // Member session pointing at privateAgent (not accessible to member) -> 403
        UUID lostAccessSession = jdbc.queryForObject(
                """
                INSERT INTO chat_session (workspace_id, agent_id, creator_id, title, status, explicitly_created_at)
                VALUES (?, ?, ?, 'Private Chat', 'active', now()) RETURNING id
                """,
                UUID.class,
                workspace,
                privateAgent,
                member);
        mvc.perform(multipart("/api/upload-file")
                        .file(txt)
                        .param("chat_session_id", lostAccessSession.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden());

        // Hidden channel-command-only session (explicitly_created_at IS NULL and no public message) -> 404
        UUID hiddenCommandSession = jdbc.queryForObject(
                """
                INSERT INTO chat_session (workspace_id, agent_id, creator_id, title, status, explicitly_created_at)
                VALUES (?, ?, ?, 'Cmd', 'active', NULL) RETURNING id
                """,
                UUID.class,
                workspace,
                sharedAgent,
                member);
        mvc.perform(multipart("/api/upload-file")
                        .file(txt)
                        .param("chat_session_id", hiddenCommandSession.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isNotFound());

        // task_id upload requires mat_ task token
        UUID chatTask = jdbc.queryForObject(
                """
                INSERT INTO agent_task_queue (agent_id, runtime_id, chat_session_id, status, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, 'running', ?, ?) RETURNING id
                """,
                UUID.class,
                sharedAgent,
                runtimeId,
                publicSession,
                member,
                member);
        mvc.perform(multipart("/api/upload-file")
                        .file(txt)
                        .param("task_id", chatTask.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden());

        String matToken = "mat_" + UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (?, ?, ?, ?, ?, now() + interval '1 hour')
                """,
                sha256Hex(matToken),
                chatTask,
                sharedAgent,
                workspace,
                owner);

        var taskUpload = mvc.perform(multipart("/api/upload-file")
                        .file(txt)
                        .param("task_id", chatTask.toString())
                        .header("Authorization", "Bearer " + matToken))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        JsonNode taskAtt = json.readTree(taskUpload.getContentAsByteArray());
        assertThat(taskAtt.required("uploader_type").asText()).isEqualTo("agent");
        assertThat(taskAtt.required("uploader_id").asText()).isEqualTo(sharedAgent.toString());
        assertThat(taskAtt.required("chat_session_id").asText()).isEqualTo(publicSession.toString());
    }

    @Test
    void deleteAttachmentEnforcesPermissionsRemovesFilesAndThumbAndEmitsEvents() throws Exception {
        UUID issueId = createIssue(10, openProject);
        // Upload large-dimension PNG bound to issue so thumbnail can be generated and deleted
        byte[] largePng = pngBytes(80, 60);
        var uploadRes = mvc.perform(multipart("/api/upload-file")
                        .file(new MockMultipartFile("file", "diagram.png", "image/png", largePng))
                        .param("issue_id", issueId.toString())
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse();
        UUID attId = UUID.fromString(json.readTree(uploadRes.getContentAsByteArray())
                .required("id")
                .asText());

        Path wsDir = ((LocalObjectStorage) objectStorage)
                .rootDir()
                .resolve("workspaces")
                .resolve(workspace.toString());
        Path mainFile = wsDir.resolve(attId + ".png");
        Path thumbFile = wsDir.resolve(attId + ".png.thumb");
        Files.write(thumbFile, largePng);
        assertThat(Files.exists(mainFile)).isTrue();
        assertThat(Files.exists(thumbFile)).isTrue();

        // Guest denied -> 403 insufficient permissions
        mvc.perform(delete("/api/attachments/" + attId)
                        .header("Authorization", "Bearer " + guestToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden());

        // Another non-admin member denied -> 403 not authorized to delete this attachment
        UUID otherMember = UUID.randomUUID();
        insertUserAndMember(otherMember, "Other", "member");
        String otherToken = sessions.issue(otherMember, otherMember + "@example.test", "Other");
        var nonUploaderRes = mvc.perform(delete("/api/attachments/" + attId)
                        .header("Authorization", "Bearer " + otherToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isForbidden())
                .andReturn()
                .getResponse();
        assertThat(json.readTree(nonUploaderRes.getContentAsByteArray())
                        .required("error")
                        .asText())
                .isEqualTo("not authorized to delete this attachment");

        // source_context_id != null is immutable -> 404 attachment not found
        UUID sourceCtxId = UUID.randomUUID();
        jdbc.update("UPDATE attachment SET source_context_id = ? WHERE id = ?", sourceCtxId, attId);
        mvc.perform(delete("/api/attachments/" + attId)
                        .header("Authorization", "Bearer " + memberToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isNotFound());
        jdbc.update("UPDATE attachment SET source_context_id = NULL WHERE id = ?", attId);

        // Workspace owner (admin/owner) can delete member's attachment -> 204, bumps issue.revision, deletes files
        mvc.perform(delete("/api/attachments/" + attId)
                        .header("Authorization", "Bearer " + ownerToken)
                        .header("X-Workspace-ID", workspace))
                .andExpect(status().isNoContent());

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM attachment WHERE id = ?", Long.class, attId))
                .isZero();
        assertThat(jdbc.queryForObject("SELECT revision FROM issue WHERE id = ?", Long.class, issueId))
                .isEqualTo(12L);
        assertThat(Files.exists(mainFile)).isFalse();
        assertThat(Files.exists(thumbFile)).isFalse();
    }
}
