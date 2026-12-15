package ai.multica.server.issues;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.UuidV7;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.storage.ObjectStorage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

/**
 * Shared PostgreSQL fixture builders and HTTP helpers for {@code ai.multica.server.issues}
 * integration tests. Every test creates its own isolated workspace UUID so parallel test runs
 * never interfere with each other.
 */
abstract class IssuesTestFixtureSupport {
    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    protected MockMvc mvc;

    @Autowired
    protected ObjectMapper json;

    @Autowired
    protected SessionTokens sessions;

    @Autowired
    protected ObjectStorage storage;

    protected UUID createWorkspace(String prefix) {
        UUID ws = UuidV7.next();
        jdbc.update(
                "INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, ?, ?, ?)",
                ws,
                "WS " + ws,
                "ws-" + ws,
                prefix);
        return ws;
    }

    protected UUID createMember(UUID workspaceId, String role, String name) {
        UUID userId = UuidV7.next();
        String email = userId + "@multica.test";
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, ?, ?)", userId, name, email);
        jdbc.update(
                "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, ?)",
                workspaceId,
                userId,
                role);
        return userId;
    }

    protected String bearerFor(UUID userId) {
        return sessions.issue(userId, userId + "@multica.test", "Member");
    }

    protected UUID createProject(UUID workspaceId, String title, String visibility, UUID leadUserId) {
        UUID projectId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO project (id, workspace_id, title, visibility, lead_type, lead_id)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                projectId,
                workspaceId,
                title,
                visibility,
                leadUserId == null ? null : "member",
                leadUserId);
        return projectId;
    }

    protected void addProjectMember(UUID workspaceId, UUID projectId, UUID userId) {
        jdbc.update(
                "INSERT INTO project_member (workspace_id, project_id, user_id) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                workspaceId,
                projectId,
                userId);
    }

    protected UUID createOnlineRuntime(UUID workspaceId, UUID ownerUserId, List<String> capabilities) {
        UUID runtimeId = UuidV7.next();
        List<String> caps = capabilities == null ? List.of() : capabilities;
        jdbc.update(
                """
                INSERT INTO agent_runtime (
                    id, workspace_id, daemon_id, name, runtime_mode, provider, status, owner_id,
                    last_seen_at, metadata
                ) VALUES (?, ?, ?, 'Test Runtime', 'local', 'claude', 'online', ?, now(), ?::jsonb)
                """,
                runtimeId,
                workspaceId,
                "daemon-" + runtimeId,
                ownerUserId,
                toJson(Map.of("capabilities", caps, "cli_version", "0.4.3")));
        return runtimeId;
    }

    protected UUID createUserAgent(UUID workspaceId, UUID runtimeId, UUID ownerUserId, String name) {
        UUID agentId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO agent (
                    id, workspace_id, runtime_id, owner_id, name, runtime_mode, kind, visibility, permission_mode
                ) VALUES (?, ?, ?, ?, ?, 'local', 'user', 'workspace', 'private')
                """,
                agentId,
                workspaceId,
                runtimeId,
                ownerUserId,
                name);
        return agentId;
    }

    protected UUID createSquad(UUID workspaceId, UUID leaderAgentId, UUID creatorUserId, String name) {
        UUID squadId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO squad (id, workspace_id, name, leader_id, creator_id)
                VALUES (?, ?, ?, ?, ?)
                """,
                squadId,
                workspaceId,
                name,
                leaderAgentId,
                creatorUserId);
        return squadId;
    }

    protected UUID createLabel(UUID workspaceId, String name, String color) {
        UUID labelId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO issue_label (id, workspace_id, resource_type, name, description, color)
                VALUES (?, ?, 'issue', ?, '', ?)
                """,
                labelId,
                workspaceId,
                name,
                color);
        return labelId;
    }

    protected UUID createIssueProperty(UUID workspaceId, String name, String type, String configJson) {
        UUID propId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO issue_property (id, workspace_id, name, type, description, icon, config, position)
                VALUES (?, ?, ?, ?, '', 'tag', ?::jsonb, 1)
                """,
                propId,
                workspaceId,
                name,
                type,
                configJson == null ? "{}" : configJson);
        return propId;
    }

    protected UUID createUnboundAttachment(
            UUID workspaceId, String uploaderType, UUID uploaderId, String filename, String textBody)
            throws IOException {
        UUID attId = UuidV7.next();
        byte[] bytes = textBody.getBytes(UTF_8);
        String key = "workspaces/" + workspaceId + "/uploads/" + attId + "-" + filename;
        String url = storage.upload(key, bytes, "text/plain", filename);
        jdbc.update(
                """
                INSERT INTO attachment (
                    id, workspace_id, uploader_type, uploader_id, filename, url, content_type, size_bytes
                ) VALUES (?, ?, ?, ?, ?, ?, 'text/plain', ?)
                """,
                attId,
                workspaceId,
                uploaderType,
                uploaderId,
                filename,
                url,
                bytes.length);
        return attId;
    }

    protected String mintLiveTaskToken(
            UUID workspaceId, UUID userId, UUID agentId, UUID taskId) {
        String raw = "mat_" + UuidV7.next().toString().replace("-", "");
        jdbc.update(
                """
                INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at)
                VALUES (?, ?, ?, ?, ?, now() + interval '1 hour')
                """,
                sha256Hex(raw),
                taskId,
                agentId,
                workspaceId,
                userId);
        return raw;
    }

    protected UUID insertRunningTask(
            UUID workspaceId,
            UUID issueId,
            UUID agentId,
            UUID runtimeId,
            UUID originatorUserId,
            String status) {
        UUID taskId = UuidV7.next();
        jdbc.update(
                """
                INSERT INTO agent_task_queue (
                    id, agent_id, runtime_id, issue_id, status, priority,
                    originator_user_id, accountable_user_id
                ) VALUES (?, ?, ?, ?, ?, 2, ?, ?)
                """,
                taskId,
                agentId,
                runtimeId,
                issueId,
                status,
                originatorUserId,
                originatorUserId);
        return taskId;
    }

    protected JsonNode exchangeJson(
            MockHttpServletRequestBuilder builder,
            String bearerToken,
            UUID workspaceId,
            Object body,
            int expectedStatus)
            throws Exception {
        MockHttpServletRequestBuilder req = builder
                .header("Authorization", "Bearer " + bearerToken)
                .header("X-Workspace-ID", workspaceId.toString());
        if (body != null) {
            String payload = body instanceof String s ? s : toJson(body);
            req.contentType("application/json").content(payload);
        }
        MvcResult res = mvc.perform(req).andExpect(status().is(expectedStatus)).andReturn();
        byte[] bytes = res.getResponse().getContentAsByteArray();
        if (bytes.length == 0) {
            return json.nullNode();
        }
        return json.readTree(bytes);
    }

    protected String toJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    protected static SqlArrayValue uuidArray(List<UUID> ids) {
        return new SqlArrayValue("uuid", ids.toArray());
    }

    private static String sha256Hex(String raw) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(raw.getBytes(UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
