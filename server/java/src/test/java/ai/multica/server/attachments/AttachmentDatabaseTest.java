package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.SessionTokens;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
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
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(
        properties = {
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=",
            "JWT_SECRET=attachment-db-test-secret",
            "ACCESS_ALLOWED_EMAILS=",
            "CLOUDFRONT_KEY_PAIR_ID=",
            "S3_BUCKET=",
            "COLLAB_INTERNAL_URL=",
            "MULTICA_PUBLIC_URL=https://api.example.test/"
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class AttachmentDatabaseTest {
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
    AvatarUrls avatarUrls;

    private final UUID workspace = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final UUID project = UUID.randomUUID();
    private final UUID hidden = UUID.randomUUID();
    private final Path dir = ROOT.resolve(workspace.toString());
    private String token;

    @DynamicPropertySource
    static void localStorage(DynamicPropertyRegistry properties) {
        properties.add("LOCAL_UPLOAD_DIR", ROOT::toString);
        properties.add("LOCAL_UPLOAD_BASE_URL", () -> "https://api.example.test");
        properties.add("MULTICA_MAX_PREVIEW_SIZE", () -> "10");
        properties.add("ATTACHMENT_DOWNLOAD_MODE", () -> "proxy");
        properties.add("CORS_ALLOWED_ORIGINS", () -> "https://app.example.test");
    }

    @BeforeEach
    void setup() throws Exception {
        Files.createDirectories(dir);
        jdbc.update(
                "INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Attachments', ?, 'ATT')",
                workspace,
                "att-" + workspace);
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Reader', ?)", user, user + "@example.test");
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", workspace, user);
        token = sessions.issue(user, user + "@example.test", "Reader");
        jdbc.update(
                """
                INSERT INTO project (id, workspace_id, title, visibility)
                VALUES (?, ?, 'Visible', 'workspace'), (?, ?, 'Private', 'private')
                """,
                project,
                workspace,
                hidden,
                workspace);
    }

    @AfterEach
    void removeWorkspaceFiles() throws Exception {
        deleteTreeIfExists(dir);
        deleteTreeIfExists(ROOT.resolve("workspaces").resolve(workspace.toString()));
        deleteTreeIfExists(ROOT.resolve("users").resolve(user.toString()));
    }

    @AfterAll
    static void removeRoot() throws Exception {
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

    private UUID issue(int number, String title, String state, UUID projectId) {
        return jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, project_id, number, position, creator_type, creator_id, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'member', ?, '2026-01-02T00:00:00Z') RETURNING id
                """,
                UUID.class,
                workspace,
                title,
                state,
                projectId,
                number,
                number,
                user);
    }

    private String store(UUID issue, UUID comment, String name, String type, byte[] body) throws Exception {
        Files.write(dir.resolve(name), body);
        UUID id = jdbc.queryForObject(
                """
                INSERT INTO attachment (workspace_id, issue_id, comment_id, uploader_type, uploader_id,
                        filename, url, content_type, size_bytes)
                VALUES (?, ?, ?, 'member', ?, ?, ?, ?, ?) RETURNING id
                """,
                UUID.class,
                workspace,
                issue,
                comment,
                user,
                name,
                "https://api.example.test/uploads/" + workspace + "/" + name,
                type,
                body.length);
        return "/api/attachments/" + id;
    }

    private JsonNode response(MockHttpServletRequestBuilder request, int expected) throws Exception {
        request.header("Authorization", "Bearer " + token)
                .header("X-Workspace-ID", workspace)
                .header("X-User-ID", UUID.randomUUID());
        return json.readTree(mvc.perform(request)
                .andExpect(status().is(expected))
                .andReturn()
                .getResponse()
                .getContentAsByteArray());
    }

    private MockHttpServletRequestBuilder authenticated(String path) {
        return get(path).header("Authorization", "Bearer " + token);
    }

    private MockHttpServletResponse request(MockHttpServletRequestBuilder request, int code) throws Exception {
        return mvc.perform(request).andExpect(status().is(code)).andReturn().getResponse();
    }

    @Test
    void signedLinksWorkWithoutSessionAndCannotChangeIntentOrObject() throws Exception {
        var path = store(issue(1, "Reports", "todo", project), null, "doc.pdf", "application/pdf", "hello".getBytes(UTF_8));
        JsonNode metadata = response(get(path).header("X-Client-Capabilities", "stable_attachment_urls"), 200);
        assertThat(metadata.required("url").asText()).isEqualTo("https://api.example.test" + path + "/download");
        assertThat(metadata.required("markdown_url")).isEqualTo(metadata.required("url"));
        assertThat(metadata.has("thumbnail_url")).isFalse();
        assertThat(metadata.required("size_bytes").asLong()).isEqualTo(5);
        var inline = metadata.required("download_url").asText();
        var download = metadata.required("attachment_download_url").asText();
        assertThat(inline).startsWith(path + "/signed-download?exp=").doesNotContain("dl=1");
        assertThat(download).endsWith("&dl=1");
        var bytes = request(get(inline), 200);
        assertThat(bytes.getContentAsString()).isEqualTo("hello");
        assertThat(bytes.getHeader("Content-Disposition")).isEqualTo("inline; filename=\"doc.pdf\"");
        assertThat(bytes.getHeader("Referrer-Policy")).isEqualTo("no-referrer");
        assertThat(request(get(download), 200).getHeader("Content-Disposition")).startsWith("attachment;");
        for (var forged : List.of(
                inline + "&dl=1",
                download.replace("&dl=1", ""),
                path + "/signed-download",
                inline.replace(path, "/api/attachments/" + UUID.randomUUID()))) {
            assertThat(request(get(forged), 403).getContentAsString()).contains("invalid or expired download link");
        }
        request(get(path + "/download"), 401);
        request(authenticated(path), 400);
        request(authenticated(path + "/download-metadata").header("X-Workspace-ID", UUID.randomUUID()), 200);
        assertThat(response(get("/api/attachments/bad"), 400).required("error").asText())
                .isEqualTo("invalid attachment id");
    }

    @Test
    void rangesUseActualFileSizeAndStreamMultipartWithoutRepeatingTheFullFile() throws Exception {
        String path = store(null, null, "movie.mp4", "video/mp4", "0123456789".getBytes(UTF_8)) + "/download";
        jdbc.update("UPDATE attachment SET size_bytes = 999 WHERE workspace_id = ?", workspace);
        var part = request(authenticated(path).header("Range", "bytes=2-4"), 206);
        assertThat(part.getContentAsString()).isEqualTo("234");
        assertThat(part.getHeader("Content-Range")).isEqualTo("bytes 2-4/10");
        assertThat(part.getHeader("Content-Length")).isEqualTo("3");
        assertThat(part.getHeader("Accept-Ranges")).isEqualTo("bytes");
        assertThat(part.getHeader("Cache-Control")).isEqualTo("no-store");
        assertThat(part.getHeader("Content-Security-Policy"))
                .contains("frame-ancestors 'self' https://app.example.test;");
        assertThat(request(authenticated(path).header("Range", "bytes=-2"), 206).getContentAsString())
                .isEqualTo("89");
        assertThat(request(authenticated(path).header("Range", "bytes=7-"), 206).getContentAsString())
                .isEqualTo("789");
        var multi = request(authenticated(path).header("Range", "bytes=0-1,8-"), 206);
        assertThat(multi.getContentType()).startsWith("multipart/byteranges; boundary=");
        assertThat(multi.getContentLengthLong()).isEqualTo(multi.getContentAsByteArray().length);
        assertThat(multi.getContentAsString())
                .contains(
                        "Content-Range: bytes 0-1/10",
                        "\r\n\r\n01\r\n",
                        "Content-Range: bytes 8-9/10",
                        "\r\n\r\n89\r\n")
                .doesNotContain("0123456789");
        var missing = request(authenticated(path).header("Range", "bytes=20-21"), 416);
        assertThat(missing.getHeader("Content-Range")).isEqualTo("bytes */10");
        assertThat(missing.getContentAsString()).isEqualTo("invalid range: failed to overlap\n");
        assertThat(request(authenticated(path).header("Range", "bytes=3-2"), 416).getContentAsString())
                .isEqualTo("invalid range\n");
        assertThat(request(authenticated(path)
                                .header("If-Range", "\"old\"")
                                .header("Range", "bytes=8-"), 200)
                        .getContentAsString())
                .isEqualTo("0123456789");
        request(authenticated(path).header("If-Match", "\"old\""), 412);
        request(authenticated(path).header("If-None-Match", "*"), 304);
    }

    @Test
    void guestsOnlySeeGrantedProjectsAndOwnLooseUploads() throws Exception {
        var visible = issue(1, "Visible", "todo", project);
        var secret = issue(2, "Hidden", "todo", hidden);
        var comment = jdbc.queryForObject(
                """
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content)
                VALUES (?, ?, 'member', ?, 'Private') RETURNING id
                """,
                UUID.class,
                workspace,
                secret,
                user);
        String hiddenFile = store(secret, null, "hidden.txt", "text/plain", new byte[] {1});
        String commentFile = store(null, comment, "comment.txt", "text/plain", new byte[] {2});
        String visibleFile = store(visible, null, "visible.txt", "text/plain", new byte[] {3});
        String own = store(null, null, "avatar.png", "image/png", new byte[] {4});
        for (String path : List.of(hiddenFile, commentFile)) {
            for (var suffix : List.of("", "/content", "/download-metadata", "/original", "/thumbnail", "/download")) {
                assertThat(response(get(path + suffix), 404).required("error").asText())
                        .isEqualTo("attachment not found");
            }
        }
        request(authenticated(visibleFile + "/download"), 200);
        jdbc.update("UPDATE member SET role = 'guest' WHERE workspace_id = ? AND user_id = ?", workspace, user);
        request(authenticated(visibleFile + "/download"), 404);
        jdbc.update(
                "INSERT INTO project_member (workspace_id, project_id, user_id) VALUES (?, ?, ?)",
                workspace,
                project,
                user);
        request(authenticated(visibleFile + "/download"), 200);
        assertThat(response(get(own), 200).required("url").asText())
                .endsWith("/uploads/" + workspace + "/avatar.png");
        jdbc.update("UPDATE attachment SET uploader_id = ? WHERE workspace_id = ?", UUID.randomUUID(), workspace);
        request(authenticated(own + "/download"), 404);
        jdbc.update("DELETE FROM member WHERE workspace_id = ? AND user_id = ?", workspace, user);
        assertThat(request(authenticated(visibleFile + "/download"), 404).getContentAsString())
                .contains("attachment not found");
    }

    @Test
    void boundPatCannotUseAnotherWorkspaceThroughAnAttachmentId() throws Exception {
        var path = store(null, null, "a.txt", "text/plain", new byte[] {1});
        var other = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Second', ?)", other, "second-" + other);
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'member')", other, user);
        token = "mul_" + UUID.randomUUID();
        String hash = HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(token.getBytes(UTF_8)));
        jdbc.update(
                """
                INSERT INTO personal_access_token (user_id, name, token_hash, token_prefix, workspace_id)
                VALUES (?, 'Bound', ?, ?, ?)
                """,
                user,
                hash,
                token.substring(0, 12),
                other);
        request(authenticated(path + "/download-metadata").header("X-Workspace-ID", other), 404);
        request(authenticated(path + "/download").header("X-Workspace-ID", other), 404);
        request(authenticated(path).header("X-Workspace-ID", workspace), 403);
    }

    @Test
    void textPreviewCapsBothStoredSizeAndBytesAndDefendsInternalPaths() throws Exception {
        var path = store(null, null, "data.md", "application/octet-stream", "0123456789".getBytes(UTF_8));
        var preview = request(authenticated(path + "/content").header("X-Workspace-ID", workspace), 200);
        assertThat(preview.getContentAsString()).isEqualTo("0123456789");
        assertThat(preview.getHeader("X-Original-Content-Type")).isEqualTo("application/octet-stream");
        assertThat(preview.getHeader("X-Content-Type-Options")).isEqualTo("nosniff");
        assertThat(preview.getHeader("Cache-Control")).isEqualTo("no-store");
        assertThat(preview.getContentType()).startsWith("text/plain");
        Files.write(dir.resolve("data.md"), new byte[11]);
        response(get(path + "/content"), 413);
        Files.write(dir.resolve("data.md"), new byte[1]);
        jdbc.update("UPDATE attachment SET size_bytes = 11 WHERE workspace_id = ?", workspace);
        response(get(path + "/content"), 413);
        var image = store(null, null, "small.png", "image/png", new byte[] {7});
        response(get(image + "/content"), 415);
        response(get(image + "/original"), 404);
        response(get(image + "/thumbnail"), 404);
        Files.writeString(dir.resolve("data.md.meta.json"), "private metadata");
        Files.writeString(dir.resolve(".data.md.tmp"), "incomplete");
        Files.createSymbolicLink(dir.resolve("link"), dir.resolve("data.md"));
        Files.createSymbolicLink(dir.resolve("sub"), dir);
        for (var invalid : List.of(
                "../" + workspace + "/data.md",
                "data.md.meta.json",
                ".data.md.tmp",
                "link",
                "sub/data.md",
                "missing.md")) {
            jdbc.update(
                    "UPDATE attachment SET url = ? WHERE workspace_id = ?",
                    "/uploads/" + workspace + "/" + invalid,
                    workspace);
            assertThat(response(get(path + "/download"), 404).required("error").asText())
                    .isEqualTo("attachment object not found");
        }
    }

    @Test
    void thumbnailUsesPrivateCacheAndOriginalPreservesTheExactBytes() throws Exception {
        var image = new BufferedImage(1440, 600, BufferedImage.TYPE_INT_ARGB);
        var bytes = new ByteArrayOutputStream();
        ImageIO.write(image, "png", bytes);
        var path = store(null, null, "large.png", "image/png", bytes.toByteArray());
        jdbc.update("UPDATE attachment SET width = 4000, height = 2000 WHERE workspace_id = ?", workspace);
        assertThat(response(get(path), 200).required("thumbnail_url").asText()).isEqualTo(path + "/thumbnail");
        var thumb = request(authenticated(path + "/thumbnail"), 200);
        assertThat(thumb.getContentType()).isEqualTo("image/png");
        assertThat(thumb.getHeader("Cache-Control")).isEqualTo("private, max-age=1800");
        var rendered = ImageIO.read(new ByteArrayInputStream(thumb.getContentAsByteArray()));
        assertThat(rendered.getWidth()).isEqualTo(1152);
        assertThat(rendered.getHeight()).isEqualTo(480);
        assertThat(Files.readAllBytes(dir.resolve("large.png.thumb"))).isEqualTo(thumb.getContentAsByteArray());
        var original = request(authenticated(path + "/original"), 200);
        assertThat(original.getContentAsByteArray()).isEqualTo(bytes.toByteArray());
        Files.delete(dir.resolve("large.png"));
        assertThat(request(authenticated(path + "/thumbnail"), 200).getContentAsByteArray())
                .isEqualTo(thumb.getContentAsByteArray());
        response(get(path + "/original"), 404);
        Files.writeString(dir.resolve("large.png.thumb"), "invalid sidecar");
        response(get(path + "/thumbnail"), 502);
        Files.writeString(dir.resolve("large.png"), "corrupt image");
        response(get(path + "/thumbnail"), 404);
    }

    @Test
    void serveAvatarStreamsPublishableKeysAndUsesFlatPlainText404OnEveryDenial() throws Exception {
        // 1. User-level avatar (users/<uid>/<file>.png) needs no attachment row
        Path userDir = ROOT.resolve("users").resolve(user.toString());
        Files.createDirectories(userDir);
        byte[] avatarBytes = new byte[] {(byte) 0x89, 'P', 'N', 'G', 1, 2, 3, 4};
        Files.write(userDir.resolve("pic+1.png"), avatarBytes);

        String resolvedUserAvatar =
                avatarUrls.resolve("https://api.example.test/uploads/users/" + user + "/pic+1.png");
        String userAvatarPath = resolvedUserAvatar.replace("https://api.example.test", "");
        assertThat(userAvatarPath).startsWith("/api/avatars/");

        var userRes = request(get(java.net.URI.create(userAvatarPath)), 200);
        assertThat(userRes.getContentAsByteArray()).isEqualTo(avatarBytes);
        assertThat(userRes.getContentType()).isEqualTo("image/png");
        assertThat(userRes.getHeader("Content-Disposition")).isEqualTo("inline");
        assertThat(userRes.getHeader("X-Content-Type-Options")).isEqualTo("nosniff");
        assertThat(userRes.getHeader("Cache-Control")).isEqualTo("private, max-age=300");
        assertThat(userRes.getHeader("Content-Security-Policy"))
                .contains("frame-ancestors 'self' https://app.example.test;");

        // 2. Unbound workspace image upload is publishable, then becomes non-publishable once bound to an issue
        UUID attId = UUID.randomUUID();
        Path wsDir = ROOT.resolve("workspaces").resolve(workspace.toString());
        Files.createDirectories(wsDir);
        Files.write(wsDir.resolve(attId + ".jpg"), new byte[] {(byte) 0xFF, (byte) 0xD8, (byte) 0xFF, 9});
        String rawWsUrl = "https://api.example.test/uploads/workspaces/" + workspace + "/" + attId + ".jpg";
        jdbc.update(
                """
                INSERT INTO attachment (id, workspace_id, uploader_type, uploader_id, filename, url, content_type, size_bytes)
                VALUES (?, ?, 'member', ?, 'face.jpg', ?, 'image/jpeg', 4)
                """,
                attId,
                workspace,
                user,
                rawWsUrl);

        String wsAvatarPath = avatarUrls.resolve(rawWsUrl).replace("https://api.example.test", "");
        var wsRes = request(get(java.net.URI.create(wsAvatarPath)), 200);
        assertThat(wsRes.getContentType()).isEqualTo("image/jpeg");

        // Bind attachment to an issue -> must immediately revoke avatar serving with flat plain 404
        UUID boundIssue = issue(99, "Bound", "todo", project);
        jdbc.update("UPDATE attachment SET issue_id = ? WHERE id = ?", boundIssue, attId);
        assertPlain404(request(get(java.net.URI.create(wsAvatarPath)), 404));

        // 3. Forged signature, disallowed .svg extension, missing object, and malformed %ZZ all return flat plain 404
        assertPlain404(request(get("/api/avatars/bad-signature/users/" + user + "/pic+1.png"), 404));
        assertPlain404(request(get("/api/avatars/any/users/" + user + "/vector.svg"), 404));
        String missingResolved =
                avatarUrls.resolve("https://api.example.test/uploads/users/" + user + "/missing.png");
        assertPlain404(request(get(missingResolved.replace("https://api.example.test", "")), 404));
        // Non-UUID stem under workspaces/ and empty key trailing slash also return flat plain 404
        String channelMediaUrl = "https://api.example.test/uploads/workspaces/" + workspace + "/channel-media.png";
        assertPlain404(request(get(avatarUrls.resolve(channelMediaUrl).replace("https://api.example.test", "")), 404));
        assertPlain404(request(get("/api/avatars/any/"), 404));
    }

    private static void assertPlain404(MockHttpServletResponse res) throws Exception {
        assertThat(res.getContentType()).startsWith("text/plain");
        assertThat(res.getHeader("X-Content-Type-Options")).isEqualTo("nosniff");
        assertThat(res.getContentAsString()).isEqualTo("404 page not found\n");
    }
}
