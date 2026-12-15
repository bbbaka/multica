package ai.multica.server.agents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.ServerApplication;
import ai.multica.server.agents.SsrfSafeHttpFetcher.FetchedResponse;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationUtils;

@SpringBootTest(
        classes = {ServerApplication.class, SkillImportDatabaseTest.MockSkillUpstreamConfig.class},
        properties = {
            "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
            "REDIS_URL=",
            "JWT_SECRET=skill-import-test-secret",
            "ACCESS_ALLOWED_EMAILS=",
            "MULTICA_DATA_KEY_KMS_KEY_ID=",
            "MULTICA_CLOUD_URL="
        })
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
@Transactional
class SkillImportDatabaseTest {
    private static final Map<String, FetchedResponse> UPSTREAM_RESPONSES = new ConcurrentHashMap<>();

    @TestConfiguration
    static class MockSkillUpstreamConfig {
        @Bean
        @Primary
        SsrfSafeHttpFetcher mockSsrfSafeHttpFetcher() {
            SsrfSafeHttpFetcher.DnsResolver dns = host -> switch (host) {
                case "clawhub.ai", "www.clawhub.ai",
                        "skills.sh", "www.skills.sh",
                        "github.com", "www.github.com",
                        "api.github.com", "raw.githubusercontent.com",
                        "skills.example.org" ->
                        new InetAddress[]{InetAddress.getByName("93.184.216.34")};
                case "internal-rebind.example.org" ->
                        new InetAddress[]{InetAddress.getByName("10.0.0.42")};
                default -> InetAddress.getAllByName(host);
            };
            SsrfSafeHttpFetcher.Transport transport = (uri, headers, timeout, maxBytes) -> {
                FetchedResponse canned = UPSTREAM_RESPONSES.get(uri.toString());
                if (canned != null) {
                    if (canned.body().length > maxBytes) {
                        throw new SsrfSafeHttpFetcher.ImportCapExceededException(
                                "file exceeds " + maxBytes + " byte limit");
                    }
                    return canned;
                }
                return new FetchedResponse(404, Map.of(), "not found".getBytes(StandardCharsets.UTF_8));
            };
            return new SsrfSafeHttpFetcher(dns, transport);
        }
    }

    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate jdbc;
    @Autowired SessionTokens sessions;
    @Autowired ObjectMapper json;
    @Autowired ApplicationEvents events;

    private UUID workspace;
    private UUID admin;
    private UUID creator;
    private UUID bystander;
    private String adminToken;
    private String creatorToken;
    private String bystanderToken;

    @BeforeEach
    void setUp() {
        UPSTREAM_RESPONSES.clear();
        workspace = UUID.randomUUID();
        admin = UUID.randomUUID();
        creator = UUID.randomUUID();
        bystander = UUID.randomUUID();

        jdbc.update("INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Skills', ?, 'SKL')",
                workspace, "skills-" + workspace);
        for (UUID id : List.of(admin, creator, bystander)) {
            jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'User', ?)", id, id + "@example.test");
            jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)",
                    workspace, id, id.equals(admin) ? "owner" : "member");
        }
        adminToken = sessions.issue(admin, admin + "@example.test", "Admin");
        creatorToken = sessions.issue(creator, creator + "@example.test", "Creator");
        bystanderToken = sessions.issue(bystander, bystander + "@example.test", "Bystander");
    }

    private static void stubJson(String url, int status, String jsonBody) {
        UPSTREAM_RESPONSES.put(url, new FetchedResponse(
                status, Map.of("Content-Type", "application/json"), jsonBody.getBytes(StandardCharsets.UTF_8)));
    }

    private static void stubText(String url, int status, String textBody) {
        UPSTREAM_RESPONSES.put(url, new FetchedResponse(
                status, Map.of("Content-Type", "text/plain"), textBody.getBytes(StandardCharsets.UTF_8)));
    }

    private static void stubRedirect(String url, int status, String location) {
        UPSTREAM_RESPONSES.put(url, new FetchedResponse(status, Map.of("Location", location), new byte[0]));
    }

    private JsonNode send(MockHttpServletRequestBuilder req, String token, int expectedStatus) throws Exception {
        byte[] body = mvc.perform(req
                        .header("X-Workspace-ID", workspace.toString())
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().is(expectedStatus))
                .andReturn()
                .getResponse()
                .getContentAsByteArray();
        return body.length == 0 ? json.nullNode() : json.readTree(body);
    }

    @Test
    void importsFromClawHubSkillsShGitHubRawAndDirectHttpsAndEnforcesSsrfProtection() throws Exception {
        // 1. ClawHub import
        stubJson("https://clawhub.ai/api/v1/skills/deploy-helper", 200, """
                {
                  "skill": {"displayName": "Deploy Helper", "summary": "V1 summary", "tags": {"latest": "1.0.0"}}
                }
                """);
        stubJson("https://clawhub.ai/api/v1/skills/deploy-helper/versions/1.0.0", 200, """
                {
                  "version": {"files": [{"path": "SKILL.md"}, {"path": "scripts/deploy.sh"}, {"path": "logo.png"}]}
                }
                """);
        stubText("https://clawhub.ai/api/v1/skills/deploy-helper/file?path=SKILL.md&version=1.0.0", 200,
                "# Deploy V1\n");
        stubText("https://clawhub.ai/api/v1/skills/deploy-helper/file?path=scripts%2Fdeploy.sh&version=1.0.0", 200,
                "echo deploy\n");

        JsonNode chCreated = send(post("/api/skills/import")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"https://clawhub.ai/acme/deploy-helper\"}"),
                creatorToken, 201);
        UUID chSkillId = UUID.fromString(chCreated.required("id").asText());
        assertThat(chCreated.required("name").asText()).isEqualTo("Deploy Helper");
        assertThat(chCreated.requiredAt("/config/origin/type").asText()).isEqualTo("clawhub");
        assertThat(chCreated.required("files")).hasSize(1);
        assertThat(chCreated.requiredAt("/files/0/path").asText()).isEqualTo("scripts/deploy.sh");

        // 2. skills.sh import via GitHub recursive tree + raw.githubusercontent.com
        stubJson("https://api.github.com/repos/acme/skills", 200, "{\"default_branch\":\"main\"}");
        stubJson("https://api.github.com/repos/acme/skills/git/trees/main?recursive=1", 200, """
                {
                  "truncated": false,
                  "tree": [
                    {"path": "skills/pptx/SKILL.md", "type": "blob", "size": 64},
                    {"path": "skills/pptx/guides/tips.md", "type": "blob", "size": 12}
                  ]
                }
                """);
        stubText("https://raw.githubusercontent.com/acme/skills/main/skills/pptx/SKILL.md", 200, """
                ---
                name: PPTX Studio
                description: Slides generator
                ---
                # PPTX
                """);
        stubText("https://raw.githubusercontent.com/acme/skills/main/skills/pptx/guides/tips.md", 200, "Use grids.");

        JsonNode shCreated = send(post("/api/skills/import")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"https://skills.sh/acme/skills/pptx\"}"),
                creatorToken, 201);
        assertThat(shCreated.required("name").asText()).isEqualTo("PPTX Studio");
        assertThat(shCreated.requiredAt("/config/origin/type").asText()).isEqualTo("skills_sh");
        assertThat(shCreated.requiredAt("/files/0/path").asText()).isEqualTo("guides/tips.md");

        // 3. GitHub slash-bearing branch ref disambiguation + raw.githubusercontent.com direct URL
        stubText("https://api.github.com/repos/acme/mono/commits/release/v2/skills/audit", 404, "");
        stubText("https://api.github.com/repos/acme/mono/commits/release/v2/skills", 404, "");
        stubText("https://api.github.com/repos/acme/mono/commits/release/v2", 200, "abc123sha");
        stubJson("https://api.github.com/repos/acme/mono/git/trees/release/v2?recursive=1", 200, """
                {
                  "truncated": false,
                  "tree": [
                    {"path": "skills/audit/SKILL.md", "type": "blob", "size": 50},
                    {"path": "skills/audit/check.py", "type": "blob", "size": 18}
                  ]
                }
                """);
        stubText("https://raw.githubusercontent.com/acme/mono/release/v2/skills/audit/SKILL.md", 200,
                "---\nname: Security Audit\ndescription: Checks code\n---\n# Audit");
        stubText("https://raw.githubusercontent.com/acme/mono/release/v2/skills/audit/check.py", 200, "print(1)");

        JsonNode ghCreated = send(post("/api/skills/import")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"https://github.com/acme/mono/tree/release/v2/skills/audit\"}"),
                creatorToken, 201);
        assertThat(ghCreated.required("name").asText()).isEqualTo("Security Audit");
        assertThat(ghCreated.requiredAt("/config/origin/ref").asText()).isEqualTo("release/v2");
        assertThat(ghCreated.requiredAt("/config/origin/path").asText()).isEqualTo("skills/audit");
        assertThat(ghCreated.required("files")).hasSize(1);

        stubText("https://raw.githubusercontent.com/acme/rawrepo/main/ops/SKILL.md", 200,
                "---\nname: Raw Ops\ndescription: Direct raw\n---\n# Raw");
        JsonNode rawCreated = send(post("/api/skills/import")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"https://raw.githubusercontent.com/acme/rawrepo/main/ops/SKILL.md\"}"),
                creatorToken, 201);
        assertThat(rawCreated.required("name").asText()).isEqualTo("Raw Ops");
        assertThat(rawCreated.requiredAt("/config/origin/type").asText()).isEqualTo("github");

        // 4. Direct HTTPS skill URL import & refresh
        stubText("https://skills.example.org/handbook/SKILL.md", 200,
                "---\nname: Ops Handbook\ndescription: V1\n---\n# Handbook V1");
        JsonNode httpsCreated = send(post("/api/skills/import")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"https://skills.example.org/handbook/SKILL.md\"}"),
                creatorToken, 201);
        UUID httpsSkillId = UUID.fromString(httpsCreated.required("id").asText());
        assertThat(httpsCreated.required("name").asText()).isEqualTo("Ops Handbook");
        assertThat(httpsCreated.requiredAt("/config/origin/type").asText()).isEqualTo("https");

        // 5. Strict SSRF blocking (non-HTTPS, loopback, private IP, link-local IMDS, DNS rebind, open redirect)
        stubRedirect("https://skills.example.org/open-redirect", 302, "https://127.0.0.1:8443/internal");
        for (String blockedUrl : List.of(
                "http://skills.example.org/handbook/SKILL.md",
                "https://127.0.0.1/SKILL.md",
                "https://[::1]/SKILL.md",
                "https://10.0.0.5/SKILL.md",
                "https://192.168.1.10/SKILL.md",
                "https://169.254.169.254/latest/meta-data",
                "https://localhost/SKILL.md",
                "https://internal-rebind.example.org/SKILL.md",
                "https://skills.example.org/open-redirect")) {
            send(post("/api/skills/import")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(json.writeValueAsString(Map.of("url", blockedUrl))),
                    creatorToken, 400);
        }

        // Verify initial import recorded version 1 (source = "import") readable via GET /api/skills/{id}/versions.
        JsonNode versions = send(get("/api/skills/" + chSkillId + "/versions"), creatorToken, 200);
        assertThat(versions).hasSize(1);
        assertThat(versions.requiredAt("/0/version").asInt()).isEqualTo(1);
        assertThat(versions.requiredAt("/0/source").asText()).isEqualTo("import");

        // Refresh direct HTTPS skill after upstream update!
        stubText("https://skills.example.org/handbook/SKILL.md", 200,
                "---\nname: Ops Handbook\ndescription: V2\n---\n# Handbook V2");
        JsonNode refreshedHttps = send(post("/api/skills/" + httpsSkillId + "/refresh"), adminToken, 200);
        assertThat(refreshedHttps.required("description").asText()).isEqualTo("V2");
        assertThat(refreshedHttps.required("content").asText()).contains("# Handbook V2");
    }

    @Test
    void handlesArchiveUploadOnConflictStrategiesRefreshPermissionsAndVersionHistory() throws Exception {
        Map<String, String> archiveFiles = new LinkedHashMap<>();
        archiveFiles.put("bundle/SKILL.md", "---\nname: Linter\ndescription: V1\n---\n# Linter V1");
        archiveFiles.put("bundle/rules/base.md", "rule-1");
        byte[] zipBytes = AgentValidationAndSsrfTest.buildZip(archiveFiles);

        MockMultipartFile upload1 = new MockMultipartFile(
                "file", "linter.skill", "application/zip", zipBytes);
        JsonNode imported = send(multipart("/api/skills/import").file(upload1), creatorToken, 201);
        assertThat(imported.required("status").asText()).isEqualTo("created");
        UUID skillId = UUID.fromString(imported.requiredAt("/skill/id").asText());

        // Archive-uploaded skill has no refreshable origin -> 422 on refresh!
        assertThat(send(post("/api/skills/" + skillId + "/refresh"), creatorToken, 422)
                .required("error").asText()).contains("not imported from a refreshable source");

        // Conflict strategies: fail (409), skip (200), rename (201), overwrite (creator-only 200, admin non-creator 403).
        JsonNode conflictFail = send(multipart("/api/skills/import").file(upload1).param("on_conflict", "fail"),
                bystanderToken, 409);
        assertThat(conflictFail.required("status").asText()).isEqualTo("conflict");
        assertThat(conflictFail.requiredAt("/existing_skill/id").asText()).isEqualTo(skillId.toString());

        JsonNode conflictSkip = send(multipart("/api/skills/import").file(upload1).param("on_conflict", "skip"),
                bystanderToken, 200);
        assertThat(conflictSkip.required("status").asText()).isEqualTo("skipped");

        JsonNode conflictRename = send(multipart("/api/skills/import").file(upload1).param("on_conflict", "rename"),
                bystanderToken, 201);
        assertThat(conflictRename.required("status").asText()).isEqualTo("created");
        assertThat(conflictRename.requiredAt("/skill/name").asText()).isEqualTo("Linter-2");

        // Even workspace admin cannot overwrite another user's skill via import --on-conflict overwrite!
        Map<String, String> archiveV2 = new LinkedHashMap<>();
        archiveV2.put("bundle/SKILL.md", "---\nname: Linter\ndescription: V2\n---\n# Linter V2");
        MockMultipartFile upload2 = new MockMultipartFile(
                "file", "linter.skill", "application/zip", AgentValidationAndSsrfTest.buildZip(archiveV2));
        send(multipart("/api/skills/import").file(upload2).param("on_conflict", "overwrite"),
                adminToken, 403);

        // Creator CAN overwrite, creating version 2 and removing stale supporting files!
        JsonNode overwritten = send(multipart("/api/skills/import").file(upload2).param("on_conflict", "overwrite"),
                creatorToken, 200);
        assertThat(overwritten.required("status").asText()).isEqualTo("updated");
        assertThat(overwritten.requiredAt("/skill/description").asText()).isEqualTo("V2");
        assertThat(overwritten.requiredAt("/skill/files")).isEmpty();

        // Test RefreshSkill: preserves custom config keys, adopts upstream rename, records baseline + refresh versions!
        UUID legacyRefreshable = jdbc.queryForObject("""
                INSERT INTO skill (workspace_id, name, description, content, config, created_by)
                VALUES (?, 'Old Claw Skill', 'Legacy', '# Legacy',
                        '{"custom_flag":true,"origin":{"type":"clawhub","source_url":"https://clawhub.ai/acme/chg","slug":"chg"}}'::jsonb,
                        ?)
                RETURNING id
                """, UUID.class, workspace, creator);

        // Bystander rejected BEFORE network call (403).
        send(post("/api/skills/" + legacyRefreshable + "/refresh"), bystanderToken, 403);

        stubJson("https://clawhub.ai/api/v1/skills/chg", 200, """
                {"skill": {"displayName": "Renamed Claw Skill", "summary": "Fresh", "tags": {"latest": "2.0.0"}}}
                """);
        stubJson("https://clawhub.ai/api/v1/skills/chg/versions/2.0.0", 200, """
                {"version": {"files": [{"path": "SKILL.md"}, {"path": "extra.txt"}]}}
                """);
        stubText("https://clawhub.ai/api/v1/skills/chg/file?path=SKILL.md&version=2.0.0", 200, "# Fresh Body");
        stubText("https://clawhub.ai/api/v1/skills/chg/file?path=extra.txt&version=2.0.0", 200, "extra-data");

        // Workspace admin CAN refresh!
        JsonNode refreshed = send(post("/api/skills/" + legacyRefreshable + "/refresh"), adminToken, 200);
        assertThat(refreshed.required("name").asText()).isEqualTo("Renamed Claw Skill");
        assertThat(refreshed.requiredAt("/config/custom_flag").asBoolean()).isTrue();
        assertThat(refreshed.requiredAt("/config/origin/slug").asText()).isEqualTo("chg");
        assertThat(refreshed.required("files")).hasSize(1);

        // Baseline (v1) + Refresh (v2) recorded in skill_version!
        JsonNode refreshVersions = send(get("/api/skills/" + legacyRefreshable + "/versions"), creatorToken, 200);
        assertThat(refreshVersions).hasSize(2);
        assertThat(refreshVersions.requiredAt("/0/version").asInt()).isEqualTo(2);
        assertThat(refreshVersions.requiredAt("/0/source").asText()).isEqualTo("refresh");
        assertThat(refreshVersions.requiredAt("/1/version").asInt()).isEqualTo(1);
        assertThat(refreshVersions.requiredAt("/1/source").asText()).isEqualTo("baseline");

        // Mismatched origin.type vs source_url -> 422 without hitting upstream!
        UUID mismatched = jdbc.queryForObject("""
                INSERT INTO skill (workspace_id, name, description, content, config, created_by)
                VALUES (?, 'Bad Origin', '', '#',
                        '{"origin":{"type":"github","source_url":"https://clawhub.ai/acme/chg"}}'::jsonb, ?)
                RETURNING id
                """, UUID.class, workspace, creator);
        send(post("/api/skills/" + mismatched + "/refresh"), creatorToken, 422);

        TransactionSynchronizationUtils.triggerAfterCommit();
        List<String> skillEvents = events.stream(WorkspaceEvent.class).map(WorkspaceEvent::type).toList();
        assertThat(skillEvents).contains("skill:created", "skill:updated");
    }
}
