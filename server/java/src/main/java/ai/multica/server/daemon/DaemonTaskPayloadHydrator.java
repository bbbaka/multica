package ai.multica.server.daemon;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.daemon.DaemonModels.RuntimeProfileRow;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.TaskRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;

/**
 * Hydrates the full {@code AgentTaskResponse} JSON payload returned to daemons on task claim,
 * pending list, prepare-lease, start, wait-local-directory, complete, and fail routes.
 *
 * <p>Decrypts {@code agent.custom_env_sealed}, {@code agent.custom_args_sealed},
 * {@code agent.mcp_config_sealed}, {@code workspace_mcp_server.config_sealed}, and
 * {@code agent_task_queue.runtime_mcp_overlay} using {@link AgentSecretCodec}.
 */
@Component
public class DaemonTaskPayloadHydrator {
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");

    private static final String LIST_ACTIVE_ISSUE_SIBLINGS =
            AGENT_SQL.statement("ListActiveIssueSiblingTasks");
    private static final String GET_LAST_TASK_SESSION =
            AGENT_SQL.statement("GetLastTaskSession", "agent_id", "issue_id");
    private static final String GET_LATEST_TASK_ROLLOUT_MISSING =
            AGENT_SQL.statement("GetLatestTaskRolloutMissing", "agent_id", "issue_id");
    private static final String LIST_SUPPLEMENT_METADATA =
            SUPPLEMENT_SQL.statement("ListTaskSupplementMetadata");

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final AgentSecretCodec secrets;
    private final AvatarUrls avatars;
    private final DaemonAccessService access;

    public DaemonTaskPayloadHydrator(
            JdbcClient jdbc,
            ObjectMapper json,
            AgentSecretCodec secrets,
            AvatarUrls avatars,
            DaemonAccessService access) {
        this.jdbc = jdbc;
        this.json = json;
        this.secrets = secrets;
        this.avatars = avatars;
        this.access = access;
    }

    public record HydratedClaim(
            ObjectNode payload,
            List<UUID> embeddedCommentIds,
            String issueSnapshotJson,
            boolean hasRemoteMcpConnections) {}

    public ObjectNode hydrateStatusResponse(TaskRecord task, UUID workspaceId) {
        return hydrateInternal(task, workspaceId, false, false).payload();
    }

    public HydratedClaim hydrateForClaim(TaskRecord task, UUID workspaceId, boolean allowSkillRefs, boolean allowThreadConcurrency) {
        return hydrateInternal(task, workspaceId, allowSkillRefs, allowThreadConcurrency);
    }

    private HydratedClaim hydrateInternal(
            TaskRecord task,
            UUID workspaceId,
            boolean allowSkillRefs,
            boolean allowThreadConcurrency) {
        ObjectNode out = json.createObjectNode();
        UUID wsId = workspaceId != null ? workspaceId : access.resolveTaskWorkspaceChecked(task);
        String wsStr = wsId == null ? "" : wsId.toString();

        out.put("id", task.id().toString());
        out.put("workspace_id", wsStr);
        putUuidOrNull(out, "issue_id", task.issueId());
        putUuidOrNull(out, "chat_session_id", task.chatSessionId());
        putUuidOrNull(out, "doc_id", task.docId());
        if (task.docThreadId() != null) {
            out.put("doc_comment_thread_id", task.docThreadId().toString());
        }
        if (task.docId() != null) {
            String docTitle = querySingleString("SELECT title FROM document WHERE id = :id", Map.of("id", task.docId()));
            if (docTitle != null && !docTitle.isEmpty()) {
                out.put("doc_title", docTitle);
            }
        }

        JsonNode contextNode = parseJson(task.contextJson(), json.createObjectNode());
        JsonNode resultNode = parseJson(task.resultJson(), json.createObjectNode());

        out.put("task_kind", computeTaskKind(task, contextNode));

        // Chat task fields
        if (task.chatSessionId() != null) {
            hydrateChatFields(out, task);
        }

        out.put("agent_id", task.agentId().toString());
        out.put("runtime_id", task.runtimeId() == null ? "" : task.runtimeId().toString());

        // Custom runtime profile fields if runtime has profile_id
        if (task.runtimeId() != null) {
            hydrateRuntimeProfileFields(out, task.runtimeId(), wsId);
        }

        out.put("status", task.status() == null ? "queued" : task.status());

        String waitReason = querySingleString(
                "SELECT wait_reason FROM agent_task_queue WHERE id = :id", Map.of("id", task.id()));
        if (waitReason != null && !waitReason.isEmpty()) {
            out.put("wait_reason", waitReason);
        }

        // Supplement & process cleanup capabilities
        hydrateSupplementMetadata(out, task, wsId, resultNode);

        out.put("priority", task.priority());
        out.set("context", contextNode.isObject() ? contextNode : json.createObjectNode());
        out.set("result", resultNode.isObject() ? resultNode : json.createObjectNode());
        if (task.error() != null) {
            out.put("error", task.error());
        } else {
            out.putNull("error");
        }
        if (task.failureReason() != null) {
            out.put("failure_reason", task.failureReason());
        } else {
            out.putNull("failure_reason");
        }
        out.put("attempt", task.attempt());
        out.put("max_attempts", task.maxAttempts());
        putUuidOrNull(out, "retry_of_task_id", task.retryOfTaskId());
        putUuidOrNull(out, "rerun_of_task_id", task.rerunOfTaskId());

        boolean freshRerun = contextNode.path("fresh_rerun").asBoolean(false);
        out.put("fresh_session", task.forceFreshSession() || freshRerun);

        // Prior session & workdir resolution
        hydratePriorSession(out, task, allowThreadConcurrency, freshRerun);

        if (task.branchName() != null && !task.branchName().isEmpty()) {
            out.put("branch_name", task.branchName());
        }
        if (task.workDir() != null && !task.workDir().isEmpty()) {
            out.put("work_dir", task.workDir());
            String rel = DaemonRuntimeCatalog.relativeWorkDir(task.workDir(), wsStr, task.id().toString());
            if (!rel.isEmpty()) {
                out.put("relative_work_dir", rel);
            }
        }

        Timestamp prepareLeaseTs = queryPrepareLease(task.id());
        putStringOrNull(out, "dispatched_at", DaemonRuntimeCatalog.formatRfc3339Nano(task.dispatchedAt()));
        putStringOrNull(out, "prepare_lease_expires_at", DaemonRuntimeCatalog.formatRfc3339Nano(prepareLeaseTs));
        putStringOrNull(out, "started_at", DaemonRuntimeCatalog.formatRfc3339(task.startedAt()));
        putStringOrNull(out, "completed_at", DaemonRuntimeCatalog.formatRfc3339(task.completedAt()));
        out.put("created_at", DaemonRuntimeCatalog.formatRfc3339(
                task.createdAt() != null ? task.createdAt() : Instant.now()));

        // Comments, active sibling runs, and issue snapshot
        List<UUID> embeddedComments = new ArrayList<>();
        String issueSnapshotJson = null;
        putUuidOrNull(out, "trigger_comment_id", task.triggerCommentId());
        putUuidOrNull(out, "comment_thread_id", task.commentThreadId());
        if (task.issueId() != null && wsId != null) {
            issueSnapshotJson = hydrateIssueAndCommentContext(out, task, wsId, embeddedComments);
        } else {
            ArrayNode delivered = out.putArray("delivered_comment_ids");
            for (UUID cid : task.deliveredCommentIds()) {
                delivered.add(cid.toString());
            }
        }

        if (task.triggerSummary() != null) {
            out.put("trigger_summary", task.triggerSummary());
        } else {
            out.putNull("trigger_summary");
        }

        // Agent definition with decrypted secrets & skills
        List<ObjectNode> remoteMcpConnections = new ArrayList<>();
        if (wsId != null) {
            hydrateAgentAndWorkspace(out, task, wsId, allowSkillRefs, remoteMcpConnections);
        }

        // Attribution
        hydrateAttribution(out, task);

        putUuidOrNull(out, "squad_id", task.squadId());
        out.put("is_leader_task", task.isLeaderTask());

        if (contextNode.has("wakeup_joined") && contextNode.get("wakeup_joined").isArray()) {
            out.set("wakeup_joined", contextNode.get("wakeup_joined"));
        }

        // Runtime MCP overlay (decrypted via AgentSecretCodec.openJson)
        if (task.runtimeMcpOverlay() != null && !task.runtimeMcpOverlay().isBlank() && wsId != null) {
            String opened = secrets.openJson(
                    AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, wsId, task.runtimeMcpOverlay());
            JsonNode overlayNode = parseJson(opened, null);
            if (overlayNode != null && overlayNode.isObject() && !overlayNode.isEmpty()) {
                out.set("runtime_mcp_overlay", overlayNode);
            }
        }

        if (!remoteMcpConnections.isEmpty()) {
            ArrayNode remoteArr = out.putArray("remote_mcp_connections");
            remoteMcpConnections.forEach(remoteArr::add);
        }

        if (task.runtimeConnectedApps() != null && !task.runtimeConnectedApps().isBlank()) {
            JsonNode appsNode = parseJson(task.runtimeConnectedApps(), null);
            if (appsNode != null && appsNode.isArray() && !appsNode.isEmpty()) {
                out.set("connected_apps", appsNode);
            }
        }

        return new HydratedClaim(out, List.copyOf(embeddedComments), issueSnapshotJson, !remoteMcpConnections.isEmpty());
    }

    private void hydrateChatFields(ObjectNode out, TaskRecord task) {
        UUID inputTaskId = task.chatInputTaskId() != null ? task.chatInputTaskId() : task.id();
        record ChatMsgRow(UUID id, String content) {}
        ChatMsgRow msg = jdbc.sql("""
                SELECT id, content FROM chat_message
                WHERE chat_session_id = :cs AND task_id = :tid AND role = 'user'
                ORDER BY created_at DESC LIMIT 1
                """)
                .param("cs", task.chatSessionId())
                .param("tid", inputTaskId)
                .query((rs, i) -> new ChatMsgRow(rs.getObject("id", UUID.class), rs.getString("content")))
                .optional()
                .orElse(null);
        if (msg != null) {
            out.put("chat_message", msg.content() == null ? "" : msg.content());
            List<ObjectNode> atts = jdbc.sql("""
                    SELECT id, filename, content_type
                    FROM attachment
                    WHERE chat_message_id = :mid
                    ORDER BY created_at ASC
                    """)
                    .param("mid", msg.id())
                    .query((rs, i) -> {
                        ObjectNode a = json.createObjectNode();
                        a.put("id", rs.getObject("id", UUID.class).toString());
                        a.put("filename", Objects.toString(rs.getString("filename"), ""));
                        a.put("content_type", Objects.toString(rs.getString("content_type"), "application/octet-stream"));
                        return a;
                    })
                    .list();
            if (!atts.isEmpty()) {
                ArrayNode attArr = out.putArray("chat_attachments");
                atts.forEach(attArr::add);
            }
        }
        jdbc.sql("SELECT project_id FROM chat_session WHERE id = :id")
                .param("id", task.chatSessionId())
                .query((rs, i) -> rs.getObject("project_id", UUID.class))
                .optional()
                .ifPresent(pid -> {
                    if (pid != null) {
                        out.put("chat_project_id", pid.toString());
                    }
                });
    }

    private void hydrateRuntimeProfileFields(ObjectNode out, UUID runtimeId, UUID workspaceId) {
        if (workspaceId == null) {
            return;
        }
        RuntimeProfileRow profile = jdbc.sql("""
                SELECT p.*
                FROM agent_runtime ar
                JOIN runtime_profile p ON p.id = ar.profile_id AND p.workspace_id = ar.workspace_id
                WHERE ar.id = :rid AND ar.workspace_id = :ws
                """)
                .param("rid", runtimeId)
                .param("ws", workspaceId)
                .query((rs, i) -> RuntimeProfileRow.fromResultSet(rs))
                .optional()
                .orElse(null);
        if (profile != null) {
            out.put("runtime_profile_id", profile.id().toString());
            out.put("runtime_command_name", profile.commandName() == null ? "" : profile.commandName());
            ArrayNode fixed = out.putArray("runtime_fixed_args");
            for (String arg : profile.fixedArgsList(json)) {
                fixed.add(arg);
            }
        }
    }

    private void hydrateSupplementMetadata(ObjectNode out, TaskRecord task, UUID workspaceId, JsonNode resultNode) {
        if (resultNode != null && resultNode.isObject()) {
            String cleanupCap = resultNode.path("process_cleanup_capability").asText("");
            if (!cleanupCap.isEmpty()) {
                out.put("process_cleanup_capability", cleanupCap);
            }
        }
        if (workspaceId == null) {
            out.put("can_supplement", false);
            return;
        }
        record SuppMeta(String capability, List<UUID> commentIds) {}
        SuppMeta meta = jdbc.sql(LIST_SUPPLEMENT_METADATA)
                .param("workspace_id", workspaceId)
                .param("task_ids", new SqlArrayValue("uuid", new Object[]{task.id()}))
                .query((rs, i) -> new SuppMeta(
                        rs.getString("capability"),
                        DaemonModels.readUuidArray(rs.getArray("comment_ids"))))
                .optional()
                .orElse(null);
        if (meta != null && meta.capability() != null && !meta.capability().isEmpty()) {
            out.put("supplement_capability", meta.capability());
            if (!meta.commentIds().isEmpty()) {
                ArrayNode cids = out.putArray("supplement_comment_ids");
                meta.commentIds().forEach(id -> cids.add(id.toString()));
            }
            out.put("can_supplement", "running".equals(task.status()));
        } else {
            out.put("can_supplement", false);
        }
    }

    private void hydratePriorSession(
            ObjectNode out,
            TaskRecord task,
            boolean allowThreadConcurrency,
            boolean freshRerun) {
        if (task.forceFreshSession() || freshRerun) {
            return;
        }
        if (task.sessionId() != null && !task.sessionId().isEmpty()) {
            out.put("prior_session_id", task.sessionId());
            if (task.workDir() != null && !task.workDir().isEmpty()) {
                out.put("prior_work_dir", task.workDir());
            }
            return;
        }
        if (task.chatSessionId() != null) {
            jdbc.sql("SELECT session_id, work_dir, runtime_id FROM chat_session WHERE id = :id")
                    .param("id", task.chatSessionId())
                    .query((rs, i) -> {
                        UUID sessRt = rs.getObject("runtime_id", UUID.class);
                        String sid = rs.getString("session_id");
                        String wdir = rs.getString("work_dir");
                        if (sid != null && !sid.isEmpty() && Objects.equals(sessRt, task.runtimeId())) {
                            out.put("prior_session_id", sid);
                        }
                        if (wdir != null && !wdir.isEmpty()) {
                            out.put("prior_work_dir", wdir);
                        }
                        return true;
                    })
                    .optional();
            return;
        }
        if (task.issueId() != null) {
            try {
                jdbc.sql(GET_LAST_TASK_SESSION)
                        .param("agent_id", task.agentId())
                        .param("issue_id", task.issueId())
                        .param("thread_scoped", allowThreadConcurrency)
                        .param("comment_thread_id", task.commentThreadId(), java.sql.Types.OTHER)
                        .query((rs, i) -> {
                            UUID sessRt = rs.getObject("runtime_id", UUID.class);
                            String sid = rs.getString("session_id");
                            String wdir = rs.getString("work_dir");
                            if (sid != null && !sid.isEmpty() && Objects.equals(sessRt, task.runtimeId())) {
                                out.put("prior_session_id", sid);
                            }
                            if (wdir != null && !wdir.isEmpty()) {
                                out.put("prior_work_dir", wdir);
                            }
                            return true;
                        })
                        .optional();
                Boolean rolloutMissing = jdbc.sql(GET_LATEST_TASK_ROLLOUT_MISSING)
                        .param("agent_id", task.agentId())
                        .param("issue_id", task.issueId())
                        .param("thread_scoped", allowThreadConcurrency)
                        .param("comment_thread_id", task.commentThreadId(), java.sql.Types.OTHER)
                        .query(Boolean.class)
                        .optional()
                        .orElse(false);
                if (Boolean.TRUE.equals(rolloutMissing)) {
                    out.put("prior_session_rollout_missing", true);
                }
            } catch (DataAccessException ignored) {
            }
        }
    }

    private String hydrateIssueAndCommentContext(
            ObjectNode out,
            TaskRecord task,
            UUID workspaceId,
            List<UUID> embeddedComments) {
        if (task.triggerCommentId() != null) {
            jdbc.sql("""
                    SELECT c.id, c.content, c.parent_id, c.edited_at, c.revision
                    FROM comment c
                    WHERE c.id = :id AND c.workspace_id = :ws AND c.deleted_at IS NULL
                    """)
                    .param("id", task.triggerCommentId())
                    .param("ws", workspaceId)
                    .query((rs, i) -> {
                        embeddedComments.add(task.triggerCommentId());
                        out.put("trigger_comment_content", Objects.toString(rs.getString("content"), ""));
                        Timestamp editedAt = rs.getTimestamp("edited_at");
                        if (editedAt != null) {
                            out.put("trigger_comment_edited_at", DaemonRuntimeCatalog.formatRfc3339(editedAt));
                        }
                        int rev = rs.getInt("revision");
                        if (rev > 0) {
                            out.put("trigger_comment_revision", rev);
                        }
                        UUID parentId = rs.getObject("parent_id", UUID.class);
                        out.put("reply_parent_comment_id", (parentId != null ? parentId : task.triggerCommentId()).toString());
                        return true;
                    })
                    .optional();
        }

        if (!task.coalescedCommentIds().isEmpty()) {
            ArrayNode cidArr = out.putArray("coalesced_comment_ids");
            task.coalescedCommentIds().forEach(id -> cidArr.add(id.toString()));

            List<ObjectNode> coalescedNodes = jdbc.sql("""
                    SELECT c.id,
                           comment_thread_root_id(c.id)::uuid AS thread_id,
                           c.author_type,
                           COALESCE(u.name, a.name, 'System') AS author_name,
                           c.content,
                           c.created_at,
                           c.edited_at,
                           c.revision,
                           c.parent_id
                    FROM comment c
                    LEFT JOIN "user" u ON c.author_type = 'member' AND u.id = c.author_id
                    LEFT JOIN agent a ON c.author_type = 'agent' AND a.id = c.author_id
                    WHERE c.workspace_id = :ws
                      AND c.id = ANY(:ids::uuid[])
                      AND c.deleted_at IS NULL
                    ORDER BY c.created_at ASC, c.id ASC
                    """)
                    .param("ws", workspaceId)
                    .param("ids", new SqlArrayValue("uuid", task.coalescedCommentIds().toArray()))
                    .query((rs, i) -> {
                        UUID cid = rs.getObject("id", UUID.class);
                        embeddedComments.add(cid);
                        ObjectNode cn = json.createObjectNode();
                        cn.put("id", cid.toString());
                        UUID tid = rs.getObject("thread_id", UUID.class);
                        if (tid != null) {
                            cn.put("thread_id", tid.toString());
                        }
                        cn.put("author_type", Objects.toString(rs.getString("author_type"), "member"));
                        cn.put("author_name", Objects.toString(rs.getString("author_name"), ""));
                        cn.put("content", Objects.toString(rs.getString("content"), ""));
                        cn.put("created_at", DaemonRuntimeCatalog.formatRfc3339(rs.getTimestamp("created_at")));
                        Timestamp edited = rs.getTimestamp("edited_at");
                        if (edited != null) {
                            cn.put("edited_at", DaemonRuntimeCatalog.formatRfc3339(edited));
                        }
                        int rev = rs.getInt("revision");
                        if (rev > 0) {
                            cn.put("revision", rev);
                        }
                        UUID pid = rs.getObject("parent_id", UUID.class);
                        cn.put("reply_parent_id", (pid != null ? pid : cid).toString());
                        return cn;
                    })
                    .list();
            if (!coalescedNodes.isEmpty()) {
                ArrayNode cArr = out.putArray("coalesced_comments");
                coalescedNodes.forEach(cArr::add);
            }
        }

        Set<UUID> effectiveDelivered = new LinkedHashSet<>(task.deliveredCommentIds());
        effectiveDelivered.addAll(embeddedComments);
        ArrayNode deliveredArr = out.putArray("delivered_comment_ids");
        effectiveDelivered.forEach(id -> deliveredArr.add(id.toString()));

        // Active sibling runs on the issue
        List<ObjectNode> siblings = jdbc.sql(LIST_ACTIVE_ISSUE_SIBLINGS)
                .param("issue_id", task.issueId())
                .param("exclude_task_id", task.id())
                .param("workspace_id", workspaceId)
                .query((rs, i) -> {
                    ObjectNode s = json.createObjectNode();
                    s.put("task_id", rs.getObject("id", UUID.class).toString());
                    s.put("agent_id", rs.getObject("agent_id", UUID.class).toString());
                    s.put("agent_name", Objects.toString(rs.getString("agent_name"), ""));
                    s.put("status", Objects.toString(rs.getString("status"), ""));
                    UUID ctid = rs.getObject("comment_thread_id", UUID.class);
                    if (ctid != null) {
                        s.put("comment_thread_id", ctid.toString());
                    }
                    String wid = rs.getString("wakeup_id");
                    if (wid != null && !wid.isEmpty()) {
                        s.put("wakeup_id", wid);
                    }
                    String sum = rs.getString("trigger_summary");
                    if (sum != null && !sum.isEmpty()) {
                        s.put("trigger_summary", sum);
                    }
                    return s;
                })
                .list();
        if (!siblings.isEmpty()) {
            ArrayNode sibArr = out.putArray("active_sibling_runs");
            siblings.forEach(sibArr::add);
        }

        // Issue snapshot JSON & project resources
        return jdbc.sql("SELECT title, description, status, priority, assignee_type, assignee_id, project_id FROM issue WHERE id = :id")
                .param("id", task.issueId())
                .query((rs, i) -> {
                    UUID projectId = rs.getObject("project_id", UUID.class);
                    if (projectId != null) {
                        hydrateProjectResources(out, workspaceId, projectId);
                    }
                    ObjectNode snap = json.createObjectNode();
                    snap.put("title", Objects.toString(rs.getString("title"), ""));
                    snap.put("status", Objects.toString(rs.getString("status"), ""));
                    snap.put("priority", Objects.toString(rs.getString("priority"), "none"));
                    String aType = rs.getString("assignee_type");
                    UUID aId = rs.getObject("assignee_id", UUID.class);
                    if (aType != null && aId != null) {
                        snap.put("assignee", aType + ":" + aId);
                    }
                    try {
                        return json.writeValueAsString(snap);
                    } catch (Exception e) {
                        return "{}";
                    }
                })
                .optional()
                .orElse(null);
    }

    private void hydrateProjectResources(ObjectNode out, UUID workspaceId, UUID projectId) {
        List<ObjectNode> resources = jdbc.sql("""
                SELECT id, type, name, url, description, daemon_id, local_path, execution_mode, branch_prefix
                FROM project_resource
                WHERE workspace_id = :ws AND project_id = :pid
                ORDER BY position ASC, created_at ASC
                """)
                .param("ws", workspaceId)
                .param("pid", projectId)
                .query((rs, i) -> {
                    ObjectNode r = json.createObjectNode();
                    r.put("id", rs.getObject("id", UUID.class).toString());
                    r.put("type", Objects.toString(rs.getString("type"), "repository"));
                    r.put("name", Objects.toString(rs.getString("name"), ""));
                    putIfNonEmpty(r, "url", rs.getString("url"));
                    putIfNonEmpty(r, "description", rs.getString("description"));
                    putIfNonEmpty(r, "daemon_id", rs.getString("daemon_id"));
                    putIfNonEmpty(r, "local_path", rs.getString("local_path"));
                    putIfNonEmpty(r, "execution_mode", rs.getString("execution_mode"));
                    putIfNonEmpty(r, "branch_prefix", rs.getString("branch_prefix"));
                    return r;
                })
                .list();
        if (!resources.isEmpty()) {
            ArrayNode arr = out.putArray("project_resources");
            resources.forEach(arr::add);
        }
    }

    private void hydrateAgentAndWorkspace(
            ObjectNode out,
            TaskRecord task,
            UUID workspaceId,
            boolean allowSkillRefs,
            List<ObjectNode> remoteMcpConnections) {
        jdbc.sql("""
                SELECT id, name, instructions, custom_env, custom_env_sealed,
                       custom_args, custom_args_sealed, mcp_config, mcp_config_sealed,
                       model, thinking_level, service_tier, disabled_runtime_skills, runtime_config
                FROM agent
                WHERE id = :id
                """)
                .param("id", task.agentId())
                .query((rs, i) -> {
                    ObjectNode agentNode = out.putObject("agent");
                    agentNode.put("id", rs.getObject("id", UUID.class).toString());
                    agentNode.put("name", Objects.toString(rs.getString("name"), ""));
                    agentNode.put("instructions", Objects.toString(rs.getString("instructions"), ""));

                    hydrateAgentSkills(agentNode, task.agentId(), workspaceId, allowSkillRefs);

                    String envRaw = secrets.readString(
                            AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV,
                            workspaceId,
                            rs.getString("custom_env"),
                            rs.getBytes("custom_env_sealed"));
                    agentNode.set("custom_env", parseJson(envRaw, json.createObjectNode()));

                    String argsRaw = secrets.readString(
                            AgentSecretCodec.FIELD_AGENT_CUSTOM_ARGS,
                            workspaceId,
                            rs.getString("custom_args"),
                            rs.getBytes("custom_args_sealed"));
                    agentNode.set("custom_args", parseJson(argsRaw, json.createArrayNode()));

                    String mcpRaw = secrets.readString(
                            AgentSecretCodec.FIELD_AGENT_MCP_CONFIG,
                            workspaceId,
                            rs.getString("mcp_config"),
                            rs.getBytes("mcp_config_sealed"));
                    ObjectNode mergedMcp = mergeAgentAndWorkspaceMcp(
                            workspaceId, task.agentId(), mcpRaw, remoteMcpConnections);
                    if (!mergedMcp.isEmpty()) {
                        agentNode.set("mcp_config", mergedMcp);
                    }

                    putIfNonEmpty(agentNode, "model", rs.getString("model"));
                    putIfNonEmpty(agentNode, "thinking_level", rs.getString("thinking_level"));
                    putIfNonEmpty(agentNode, "service_tier", rs.getString("service_tier"));

                    JsonNode disabledSkills = parseJson(rs.getString("disabled_runtime_skills"), null);
                    if (disabledSkills != null && disabledSkills.isArray() && !disabledSkills.isEmpty()) {
                        agentNode.set("disabled_runtime_skills", disabledSkills);
                    }
                    JsonNode runtimeCfg = parseJson(rs.getString("runtime_config"), json.createObjectNode());
                    agentNode.set("runtime_config", runtimeCfg);
                    return true;
                })
                .optional();

        // Workspace repos & settings
        jdbc.sql("SELECT repos, settings FROM workspace WHERE id = :id")
                .param("id", workspaceId)
                .query((rs, i) -> {
                    JsonNode reposNode = parseJson(rs.getString("repos"), json.createArrayNode());
                    out.set("repos", reposNode.isArray() ? reposNode : json.createArrayNode());
                    JsonNode settingsNode = parseJson(rs.getString("settings"), json.createObjectNode());
                    out.set("workspace_settings", settingsNode.isObject() ? settingsNode : json.createObjectNode());
                    return true;
                })
                .optional();
    }

    private ObjectNode mergeAgentAndWorkspaceMcp(
            UUID workspaceId,
            UUID agentId,
            String agentMcpRaw,
            List<ObjectNode> remoteMcpConnections) {
        ObjectNode out = json.createObjectNode();
        JsonNode agentMcp = parseJson(agentMcpRaw, null);
        if (agentMcp != null && agentMcp.isObject()) {
            out.setAll((ObjectNode) agentMcp);
        }
        // Assigned workspace MCP servers
        try {
            jdbc.sql("""
                    SELECT s.id, s.name, s.transport, s.config, s.config_sealed
                    FROM agent_mcp_server ams
                    JOIN workspace_mcp_server s ON s.id = ams.mcp_server_id
                    WHERE ams.agent_id = :aid AND s.workspace_id = :ws AND s.enabled = true
                    ORDER BY s.created_at ASC
                    """)
                    .param("aid", agentId)
                    .param("ws", workspaceId)
                    .query((rs, i) -> {
                        String name = rs.getString("name");
                        String cfgStr = secrets.readString(
                                AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG,
                                workspaceId,
                                rs.getString("config"),
                                rs.getBytes("config_sealed"));
                        JsonNode cfg = parseJson(cfgStr, null);
                        if (name != null && !name.isEmpty() && cfg != null && cfg.isObject()) {
                            ObjectNode mcpServers = out.has("mcpServers") && out.get("mcpServers").isObject()
                                    ? (ObjectNode) out.get("mcpServers")
                                    : out.putObject("mcpServers");
                            if (!mcpServers.has(name)) {
                                mcpServers.set(name, cfg);
                            }
                        }
                        return true;
                    })
                    .list();
        } catch (DataAccessException ignored) {
        }

        // Plugin MCP contributions when plugins_v1 is enabled
        if (access.isPluginsV1Enabled()) {
            try {
                jdbc.sql("""
                        SELECT id, plugin_key, manifest, mcp_approvals
                        FROM plugin_installation
                        WHERE workspace_id = :ws AND enabled = true
                        ORDER BY created_at ASC
                        """)
                        .param("ws", workspaceId)
                        .query((rs, i) -> {
                            UUID instId = rs.getObject("id", UUID.class);
                            JsonNode manifest = parseJson(rs.getString("manifest"), json.createObjectNode());
                            JsonNode approvals = parseJson(rs.getString("mcp_approvals"), json.createObjectNode());
                            JsonNode hooks = manifest.path("contributes").path("hooks");
                            if (hooks.isArray()) {
                                for (JsonNode h : hooks) {
                                    if ("mcp".equals(h.path("transport").path("type").asText())) {
                                        String hookKey = h.path("key").asText("");
                                        JsonNode approved = approvals.path(hookKey).path("tools");
                                        if (!hookKey.isEmpty() && approved.isArray() && !approved.isEmpty()) {
                                            ObjectNode conn = json.createObjectNode();
                                            conn.put("id", "plugin:" + instId + ":" + hookKey);
                                            conn.put("url", h.path("transport").path("url").asText(""));
                                            conn.set("approved_tools", approved);
                                            remoteMcpConnections.add(conn);
                                        }
                                    }
                                }
                            }
                            return true;
                        })
                        .list();
            } catch (DataAccessException ignored) {
            }
        }
        return out;
    }

    private void hydrateAgentSkills(
            ObjectNode agentNode,
            UUID agentId,
            UUID workspaceId,
            boolean allowSkillRefs) {
        record SkillRow(UUID id, String name, String description, String content) {}
        List<SkillRow> skills = jdbc.sql("""
                SELECT s.id, s.name, s.description, s.content
                FROM agent_skill ags
                JOIN skill s ON s.id = ags.skill_id
                WHERE ags.agent_id = :aid AND s.workspace_id = :ws
                ORDER BY s.created_at ASC
                """)
                .param("aid", agentId)
                .param("ws", workspaceId)
                .query((rs, i) -> new SkillRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        rs.getString("description"),
                        rs.getString("content")))
                .list();
        if (skills.isEmpty()) {
            agentNode.putArray("skills");
            return;
        }
        Map<UUID, List<ObjectNode>> filesBySkill = new LinkedHashMap<>();
        List<UUID> skillIds = skills.stream().map(SkillRow::id).toList();
        jdbc.sql("""
                SELECT skill_id, path, content
                FROM skill_file
                WHERE skill_id = ANY(:ids::uuid[])
                ORDER BY path ASC
                """)
                .param("ids", new SqlArrayValue("uuid", skillIds.toArray()))
                .query((rs, i) -> {
                    UUID sid = rs.getObject("skill_id", UUID.class);
                    String path = Objects.toString(rs.getString("path"), "");
                    String content = Objects.toString(rs.getString("content"), "");
                    byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
                    ObjectNode fn = json.createObjectNode();
                    fn.put("path", path);
                    fn.put("content", content);
                    fn.put("sha256", DaemonRuntimeCatalog.sha256Hex(content));
                    fn.put("size_bytes", bytes.length);
                    filesBySkill.computeIfAbsent(sid, k -> new ArrayList<>()).add(fn);
                    return true;
                })
                .list();

        ArrayNode skillsArr = agentNode.putArray("skills");
        ArrayNode refsArr = allowSkillRefs ? agentNode.putArray("skill_refs") : null;
        for (SkillRow s : skills) {
            String content = Objects.toString(s.content(), "");
            List<ObjectNode> files = filesBySkill.getOrDefault(s.id(), List.of());
            String bundleHash = computeSkillBundleHash(s.name(), s.description(), content, files);
            int totalBytes = content.getBytes(StandardCharsets.UTF_8).length
                    + files.stream().mapToInt(f -> f.path("size_bytes").asInt(0)).sum();

            if (allowSkillRefs && refsArr != null) {
                ObjectNode ref = json.createObjectNode();
                ref.put("id", s.id().toString());
                ref.put("source", "workspace");
                ref.put("name", Objects.toString(s.name(), ""));
                ref.put("hash", bundleHash);
                ref.put("size_bytes", totalBytes);
                refsArr.add(ref);
            } else {
                ObjectNode sn = buildSkillBundleNode(
                        s.id().toString(), "workspace", s.name(), s.description(), content, bundleHash, totalBytes, files);
                skillsArr.add(sn);
            }
        }
    }

    public ObjectNode buildSkillBundleNode(
            String id,
            String source,
            String name,
            String description,
            String content,
            String hash,
            int sizeBytes,
            List<ObjectNode> files) {
        ObjectNode sn = json.createObjectNode();
        sn.put("id", id);
        sn.put("source", source);
        sn.put("name", Objects.toString(name, ""));
        sn.put("description", Objects.toString(description, ""));
        sn.put("hash", hash);
        sn.put("size_bytes", sizeBytes);
        sn.put("content", Objects.toString(content, ""));
        ArrayNode fArr = sn.putArray("files");
        if (files != null) {
            files.forEach(fArr::add);
        }
        return sn;
    }

    public static String computeSkillBundleHash(
            String name, String description, String content, List<ObjectNode> files) {
        StringBuilder sb = new StringBuilder();
        sb.append(Objects.toString(name, "")).append('\0')
                .append(Objects.toString(description, "")).append('\0')
                .append(Objects.toString(content, "")).append('\0');
        if (files != null) {
            for (ObjectNode f : files) {
                sb.append(f.path("path").asText("")).append('\0')
                        .append(f.path("sha256").asText("")).append('\0');
            }
        }
        return DaemonRuntimeCatalog.sha256Hex(sb.toString());
    }

    private void hydrateAttribution(ObjectNode out, TaskRecord task) {
        ObjectNode attr = out.putObject("attribution");
        String source = task.originatorSource();
        attr.put("source", source == null || source.isEmpty() ? "unattributed" : source);
        if (task.accountableUserId() != null) {
            attr.put("accountable_user_id", task.accountableUserId().toString());
        }
        if (task.delegatedFromTaskId() != null) {
            attr.put("delegated_from_task_id", task.delegatedFromTaskId().toString());
        }
        UUID initUid = task.initiatorUserId() != null ? task.initiatorUserId() : task.accountableUserId();
        if (initUid != null) {
            attr.set("initiator", loadUserActorNode(initUid));
        }
        if (task.originatorUserId() != null) {
            attr.set("originator", loadUserActorNode(task.originatorUserId()));
        }
    }

    private ObjectNode loadUserActorNode(UUID userId) {
        ObjectNode actor = json.createObjectNode();
        actor.put("type", "member");
        actor.put("id", userId.toString());
        jdbc.sql("SELECT name, avatar_url FROM \"user\" WHERE id = :id")
                .param("id", userId)
                .query((rs, i) -> {
                    putIfNonEmpty(actor, "name", rs.getString("name"));
                    String av = avatars.resolve(rs.getString("avatar_url"));
                    putIfNonEmpty(actor, "avatar_url", av);
                    return true;
                })
                .optional();
        return actor;
    }

    private static String computeTaskKind(TaskRecord task, JsonNode contextNode) {
        if (task.chatSessionId() != null) {
            return "chat";
        }
        if (task.docId() != null) {
            return "doc_comment";
        }
        if (task.autopilotRunId() != null && task.issueId() == null) {
            return "autopilot_run_only";
        }
        if (task.issueId() == null || "quick_create".equals(contextNode.path("type").asText())) {
            return "quick_create";
        }
        return "issue";
    }

    private Timestamp queryPrepareLease(UUID taskId) {
        try {
            return jdbc.sql("SELECT prepare_lease_expires_at FROM agent_task_queue WHERE id = :id")
                    .param("id", taskId)
                    .query((rs, i) -> rs.getTimestamp("prepare_lease_expires_at"))
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            return null;
        }
    }

    private String querySingleString(String sql, Map<String, Object> params) {
        try {
            var spec = jdbc.sql(sql);
            for (var entry : params.entrySet()) {
                spec = spec.param(entry.getKey(), entry.getValue());
            }
            return spec.query(String.class).optional().orElse(null);
        } catch (DataAccessException e) {
            return null;
        }
    }

    private JsonNode parseJson(String raw, JsonNode fallback) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            JsonNode n = json.readTree(raw);
            return n == null || n.isNull() ? fallback : n;
        } catch (Exception e) {
            return fallback;
        }
    }

    private static void putUuidOrNull(ObjectNode node, String field, UUID val) {
        if (val != null) {
            node.put(field, val.toString());
        } else {
            node.putNull(field);
        }
    }

    private static void putStringOrNull(ObjectNode node, String field, String val) {
        if (val != null) {
            node.put(field, val);
        } else {
            node.putNull(field);
        }
    }

    private static void putIfNonEmpty(ObjectNode node, String field, String val) {
        if (val != null && !val.isEmpty()) {
            node.put(field, val);
        }
    }
}
