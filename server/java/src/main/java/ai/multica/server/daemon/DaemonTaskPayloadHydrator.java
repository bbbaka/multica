package ai.multica.server.daemon;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.apps.AppOverlay;
import ai.multica.server.channels.GitHubAndVcsService;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.daemon.DaemonAccessService.DaemonPrincipal;
import ai.multica.server.daemon.DaemonModels.RuntimeProfileRow;
import ai.multica.server.reads.IssueStatusReads;
import ai.multica.server.reads.ProjectWorkflowBrief;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.workspaces.WorkspaceRepoValidator;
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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;

/**
 * Separates claim payloads from the status returned to daemons on pending and lifecycle routes.
 *
 * <p>Only claims decrypt {@code agent.custom_env_sealed}, {@code agent.custom_args_sealed},
 * {@code agent.mcp_config_sealed}, {@code workspace_mcp_server.config_sealed}, and
 * {@code agent_task_queue.runtime_mcp_overlay} using {@link AgentSecretCodec}.
 */
@Component
public class DaemonTaskPayloadHydrator {
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final SqlcQueries ATTACHMENTS = SqlcQueries.load("attachment.sql");
    private static final SqlcQueries CHAT_SUPPLEMENTS = SqlcQueries.load("chat_supplement.sql");
    private static final SqlcQueries CHANNEL = SqlcQueries.load("channel.sql");

    private static final SqlcQueries PROJECT = SqlcQueries.load("project.sql");
    private static final SqlcQueries PROJECT_RESOURCES = SqlcQueries.load("project_resource.sql");
    private static final String GET_LAST_CHAT_SESSION = sessionSql(CHAT.statement("GetLastChatTaskSession"));
    private static final String LIST_ACTIVE_ISSUE_SIBLINGS =
            AGENT_SQL.statement("ListActiveIssueSiblingTasks");
    private static final String GET_LAST_TASK_SESSION =
            sessionSql(AGENT_SQL.statement("GetLastTaskSession", "agent_id", "issue_id"));
    private static final String GET_LATEST_TASK_ROLLOUT_MISSING =
            AGENT_SQL.statement("GetLatestTaskRolloutMissing", "agent_id", "issue_id");
    private static final String LIST_SUPPLEMENT_METADATA =
            SUPPLEMENT_SQL.statement("ListTaskSupplementMetadata");

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final AgentSecretCodec secrets;
    private final AvatarUrls avatars;
    private final DaemonAccessService access;
    private static final String LIST_STATUSES = SqlcQueries.load("issue_status.sql").statement("ListIssueStatusEntries");
    private final AppOverlay apps;
    private final GitHubAndVcsService github;
    private final String wecomLocale;
    private final SquadBriefing squads;
    private final ProjectWorkflowBrief workflows;

    public DaemonTaskPayloadHydrator(
            JdbcClient jdbc,
            ObjectMapper json,
            AgentSecretCodec secrets,
            AvatarUrls avatars,
            DaemonAccessService access,
            AppOverlay apps,
            GitHubAndVcsService github,
            SquadBriefing squads,
            ProjectWorkflowBrief workflows,
            Environment env) {
        this.jdbc = jdbc;
        this.json = json;
        this.secrets = secrets;
        this.avatars = avatars;
        this.access = access;
        this.apps = apps;
        this.github = github;
        this.squads = squads;
        this.workflows = workflows;
        wecomLocale = "en".equalsIgnoreCase(env.getProperty("MULTICA_WECOM_DEFAULT_LOCALE", "").strip())
                ? "en" : "zh-Hans";
    }

    public record HydratedClaim(
            ObjectNode payload,
            List<UUID> embeddedCommentIds,
            String issueSnapshotJson,
            boolean hasRemoteMcpConnections) {}

    public ObjectNode hydrateStatusResponse(TaskRecord task, UUID workspaceId) {
        return hydrateInternal(task, workspaceId, false, false, false).payload();
    }

    public HydratedClaim hydrateForClaim(TaskRecord task, UUID workspaceId, DaemonPrincipal principal) {
        HydratedClaim claim = hydrateInternal(task, workspaceId, principal.hasCapability("skill-bundle-refs-v1"),
                principal.hasCapability("thread-concurrency-v1"), true);
        ObjectNode out = claim.payload();
        ProjectWorkflowBrief.Result workflow = null;
        if (task.issueId() != null && out.hasNonNull("project_id")) {
            workflow = workflows.forClaim(workspaceId, task, principal.hasCapability("workflow-status-rules-v1"),
                    principal.hasCapability("workflow-status-map-v1"));
            if (workflow != null) {
                var data = out.putObject("project_workflow").put("brief", workflow.brief());
                if (workflow.statusMap()) data.put("status_map", true);
            }
        }
        squads.apply(out, task, workspaceId, context(task), principal.hasCapability("cli-comment-steer-v1"), workflow);
        if (task.dispatchedAt() != null) out.put("start_claim_supported", true);
        out.put("leader_role_resolved", true);
        out.put("docs_enabled", true);
        return claim;
    }

    private HydratedClaim hydrateInternal(
            TaskRecord task,
            UUID workspaceId,
            boolean allowSkillRefs,
            boolean allowThreadConcurrency,
            boolean claim) {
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
        if (claim && task.docId() != null) {
            String docTitle = querySingleString("SELECT title FROM doc WHERE id=:id AND workspace_id=:workspace",
                    Map.of("id", task.docId(), "workspace", wsId));
            if (docTitle != null && !docTitle.isEmpty()) {
                out.put("doc_title", docTitle);
            }
        }

        JsonNode contextNode = context(task);
        JsonNode resultNode = parseJson(task.resultJson(), json.createObjectNode());

        out.put("task_kind", computeTaskKind(task, contextNode));

        out.put("agent_id", task.agentId().toString());
        out.put("runtime_id", task.runtimeId() == null ? "" : task.runtimeId().toString());

        // Custom runtime profile fields if runtime has profile_id
        if (claim && task.runtimeId() != null) {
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
        Timestamp resumedAt = null;
        if (claim) {
            resumedAt = hydratePriorSession(out, task, wsId, allowThreadConcurrency, freshRerun);
            if (task.chatSessionId() != null) hydrateChatFields(out, task, wsId, contextNode);
        }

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
        putUuidOrNull(out, "parent_task_id", task.parentTaskId());
        putUuidOrNull(out, "squad_id", task.squadId());
        out.put("is_leader_task", task.isLeaderTask());
        out.put("kind", computeTaskKind(task, contextNode));
        // Pending lists and lifecycle acknowledgements do not authorize a second delivery.
        // They never materialize chat input, claim credentials, captured prompts or sealed settings.
        if (!claim) {
            ArrayNode delivered = out.putArray("delivered_comment_ids");
            task.deliveredCommentIds().forEach(id -> delivered.add(id.toString()));
            return new HydratedClaim(out, List.of(), null, false);
        }
        if (task.issueId() != null && wsId != null) {
            issueSnapshotJson = hydrateIssueAndCommentContext(out, task, wsId, embeddedComments, resumedAt);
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

        if (contextNode.hasNonNull("wakeup_id")) out.put("wakeup_id", contextNode.path("wakeup_id").asText());
        if (contextNode.hasNonNull("wakeup_system")) {
            out.put("wakeup_system_rule", contextNode.path("wakeup_system").asText());
        }
        if (task.handoffNote() != null && !task.handoffNote().isBlank()) out.put("handoff_note", task.handoffNote());

        boolean live = "running".equals(task.status()) || "dispatched".equals(task.status());
        if (task.runtimeMcpOverlay() != null && !task.runtimeMcpOverlay().isBlank() && wsId != null) {
            String opened = secrets.openJson(
                    AgentSecretCodec.FIELD_TASK_RUNTIME_MCP_OVERLAY, wsId, task.runtimeMcpOverlay());
            JsonNode overlayNode = apps.authorize(task.id(), parseJson(opened, null), live);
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
                apps.authorizeCli(out, task.id(), appsNode, live);
            }
        }

        return new HydratedClaim(out, List.copyOf(embeddedComments), issueSnapshotJson, !remoteMcpConnections.isEmpty());
    }

    JsonNode context(TaskRecord task) {
        return parseJson(task.contextJson(), json.createObjectNode());
    }

    // Called under the dispatch-generation lock. A capture belongs to one live task in a retry chain.
    String hydrateClaimSource(TaskRecord task, UUID workspace, ObjectNode out) {
        if (task.issueId() != null || task.chatSessionId() != null || task.autopilotRunId() != null) return null;
        JsonNode context = context(task);
        if (!"quick_create".equals(context.path("type").asText())) return null;
        if (!workspace.equals(ReadContext.parseId(context.path("workspace_id").asText()))) {
            return "Task workspace does not match runtime.";
        }
        String prompt = context.path("prompt").asText("");
        out.put("quick_create_prompt", prompt);
        out.put("thread_name", prompt);
        out.put("quick_create_priority", context.path("priority").asText(""));
        out.put("quick_create_due_date", context.path("due_date").asText(""));
        if (context.path("attachment_ids").isArray()) {
            ArrayNode ids = out.putArray("quick_create_attachment_ids");
            context.path("attachment_ids").forEach(id -> {
                if (id.isTextual()) ids.add(id.asText());
            });
        }
        UUID project = ReadContext.parseId(context.path("project_id").asText());
        if (project != null) hydrateProject(out, workspace, project);
        String source = context.path("source_context_id").asText("");
        UUID parentId = ReadContext.parseId(context.path("parent_issue_id").textValue());
        if (parentId != null) {
            String identifier = jdbc.sql("""
                    SELECT w.issue_prefix || '-' || i.number FROM issue i JOIN workspace w ON w.id=i.workspace_id
                    WHERE i.id=? AND i.workspace_id=?
                    """).params(parentId, workspace).query(String.class).optional().orElse(null);
            // A captured thread survives deletion of its source issue. Do not recreate the stale parent link.
            if (identifier != null || source.isEmpty()) out.put("parent_issue_id", parentId.toString());
            if (identifier != null) out.put("parent_issue_identifier", identifier);
        }
        if (source.isEmpty()) return null;
        UUID capture = ReadContext.parseId(source);
        if (capture == null) return "Captured source context is invalid. Start again from the branch point.";
        String snapshot = jdbc.sql("""
                SELECT snapshot FROM issue_source_context
                WHERE workspace_id=:workspace AND id=:id AND state='pending' AND origin_task_id=:task
                FOR SHARE
                """)
                .param("workspace", workspace).param("id", capture).param("task", task.id())
                .query(String.class).optional().orElse(null);
        JsonNode data = parseJson(snapshot, null);
        if (data == null) return "Captured source context is no longer available. Start again from the branch point.";
        out.set("quick_create_source_context", data);
        return null;
    }

    private record ChatInput(UUID id, String role, String content, boolean memberMessage, Timestamp mediaPending) {}

    private void hydrateChatFields(ObjectNode out, TaskRecord task, UUID workspace, JsonNode context) {
        record Session(String title, boolean intro, UUID project, boolean qoder, String language) {}
        Session session = jdbc.sql("""
                SELECT s.title, s.is_agent_intro, s.project_id, r.provider='qoder_cloud' AS qoder, u.language
                FROM chat_session s
                LEFT JOIN agent_runtime r ON r.workspace_id=s.workspace_id AND r.id=:runtime
                LEFT JOIN "user" u ON r.provider='qoder_cloud' AND u.id=COALESCE(:initiator, s.creator_id)
                WHERE s.id=:id AND s.workspace_id=:workspace AND s.agent_id=:agent
                """)
                .param("id", task.chatSessionId()).param("workspace", workspace).param("agent", task.agentId())
                .param("runtime", task.runtimeId(), java.sql.Types.OTHER)
                .param("initiator", task.initiatorUserId(), java.sql.Types.OTHER)
                .query((rs,i) -> new Session(rs.getString("title"), rs.getBoolean("is_agent_intro"),
                        rs.getObject("project_id", UUID.class), rs.getBoolean("qoder"), rs.getString("language"))).single();
        if (session.intro() && !jdbc.sql(CHAT.statement("ChatSessionHasUserMessage", "id"))
                .param("id", task.chatSessionId()).query(Boolean.class).single()) out.put("chat_intro", true);
        if (session.project() != null) hydrateProject(out, workspace, session.project());
        jdbc.sql(CHANNEL.statement("GetChannelTaskDelivery", "task")).param("task", task.id())
                .query((rs,i) -> {
                    String type = rs.getString("channel_type");
                    out.put("chat_channel_type", type);
                    out.put("chat_type", rs.getString("chat_type"));
                    String thread = rs.getString("channel_thread_id");
                    if ("slack".equals(type) && thread != null && !thread.isEmpty()
                            && !thread.equals(rs.getString("channel_message_id"))) out.put("chat_in_thread", true);
                    return true;
                }).optional();

        if (session.qoder()) {
            out.put("chat_notice_locale", noticeLocale(out.path("chat_channel_type").asText(""),
                    out.path("chat_type").asText(""), session.language(), wecomLocale));
        }
        boolean legacy = task.chatInputTaskId() == null;
        var rows = jdbc.sql(legacy ? CHAT.statement("ListChatMessagesForLegacyTask", "id")
                                   : CHAT.statement("ListChatInputMessages", "id"))
                .param("id", legacy ? task.chatSessionId() : task.chatInputTaskId())
                .query((rs,i) -> {
                    if (!task.chatSessionId().equals(rs.getObject("chat_session_id", UUID.class))) {
                        throw new IllegalStateException("Chat input belongs to a different session");
                    }
                    return new ChatInput(rs.getObject("id", UUID.class), rs.getString("role"),
                            rs.getString("content"), "message".equals(rs.getString("message_kind"))
                                    && !rs.getBoolean("channel_ingested"), rs.getTimestamp("channel_media_pending_until"));
                }).list();
        if (legacy) {
            int start = rows.size();
            while (start > 0 && "user".equals(rows.get(start - 1).role())) start--;
            Instant now = Instant.now();
            int end = start;
            while (end < rows.size() && (rows.get(end).mediaPending() == null
                    || !rows.get(end).mediaPending().toInstant().isAfter(now))) end++;
            rows = rows.subList(start, end);
        }
        UUID[] ids = rows.stream().map(ChatInput::id).toArray(UUID[]::new);
        Set<UUID> delivered = Set.of();
        String prior = out.path("prior_session_id").asText("");
        if (ids.length > 0 && task.retryOfTaskId() != null && !prior.isEmpty()) {
            delivered = Set.copyOf(jdbc.sql(CHAT_SUPPLEMENTS.statement("ListChatGuidanceInProviderSession"))
                    .param("workspace_id", workspace).param("message_ids", new SqlArrayValue("uuid", (Object[]) ids))
                    .param("session_id", prior).param("runtime_id", task.runtimeId()).query(UUID.class).list());
        }
        String sender = context.path("chat_input_actor_type").asText("");
        List<String> full = new ArrayList<>(), member = new ArrayList<>(), resume = new ArrayList<>();
        for (ChatInput row : rows) {
            if (row.content() == null || row.content().isBlank()) continue;
            full.add(row.content());
            if ("member".equals(sender) && row.memberMessage()) member.add(row.content());
            if (!delivered.contains(row.id())) resume.add(row.content());
        }
        String message = String.join("\n\n", full);
        out.put("chat_message", message);
        if (!sender.isEmpty()) out.put("chat_skill_message", String.join("\n\n", member));
        if (!delivered.isEmpty()) out.put("chat_resume_message", String.join("\n\n", resume));
        out.put("thread_name", session.title() == null || session.title().isBlank() ? message : session.title());
        if (ids.length > 0) hydrateChatAttachments(out, workspace, ids);
    }

    private void hydrateChatAttachments(ObjectNode out, UUID workspace, UUID[] ids) {
        Map<UUID,List<ObjectNode>> attachments = new LinkedHashMap<>();
        jdbc.sql(ATTACHMENTS.statement("ListAttachmentsByChatMessageIDs", "ids", "workspace"))
                .param("ids", new SqlArrayValue("uuid", (Object[]) ids)).param("workspace", workspace)
                .query((rs,i) -> {
                    UUID message = rs.getObject("chat_message_id", UUID.class);
                    attachments.computeIfAbsent(message, key -> new ArrayList<>()).add(json.createObjectNode()
                            .put("id", rs.getString("id")).put("filename", rs.getString("filename"))
                            .put("content_type", rs.getString("content_type")));
                    return true;
                }).list();
        if (!attachments.isEmpty()) {
            ArrayNode values = out.putArray("chat_message_attachments");
            for (UUID id : ids) attachments.getOrDefault(id, List.of()).forEach(values::add);
        }
    }

    static String noticeLocale(String channel, String type, String language, String wecomLocale) {
        if ((channel.isEmpty() || "p2p".equals(type)) && language != null && !language.isBlank()) {
            return language.strip();
        }
        return switch (channel) {
            case "wecom" -> wecomLocale;
            case "dingtalk", "lark" -> "zh-Hans";
            default -> "en";
        };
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

    // Spring's named-parameter parser treats '?' in a PostgreSQL dollar-quoted
    // regex as a placeholder. Requote the static sqlc literals before binding.
    private static String sessionSql(String sql) {
        return Pattern.compile("\\$filter\\$(.*?)\\$filter\\$", Pattern.DOTALL).matcher(sql)
                .replaceAll(m -> Matcher.quoteReplacement("'" + m.group(1).replace("'", "''") + "'"));
    }

    private Timestamp hydratePriorSession(
            ObjectNode out, TaskRecord task, UUID workspace, boolean allowThreadConcurrency, boolean freshRerun) {
        if (task.forceFreshSession() || freshRerun) return null;
        if (task.chatSessionId() != null) {
            if (task.channelContextRevision() == null) {
                jdbc.sql("""
                        SELECT session_id, work_dir, runtime_id FROM chat_session
                        WHERE id=:id AND workspace_id=:workspace AND agent_id=:agent
                        """)
                        .param("id", task.chatSessionId()).param("workspace", workspace).param("agent", task.agentId())
                        .query((rs, i) -> applyPriorSession(out, task, rs)).optional();
            }
            if (task.channelContextRevision() != null || !out.has("prior_session_id") || !out.has("prior_work_dir")) {
                jdbc.sql(GET_LAST_CHAT_SESSION).param("chat_session_id", task.chatSessionId())
                        .param("channel_context_revision", task.channelContextRevision(), java.sql.Types.BIGINT)
                        .query((rs, i) -> applyPriorSession(out, task, rs)).optional();
            }
            if (jdbc.sql(AGENT_SQL.statement("GetLatestChatTaskRolloutMissing"))
                    .param("chat_session_id", task.chatSessionId())
                    .param("channel_context_revision", task.channelContextRevision(), java.sql.Types.BIGINT)
                    .query(Boolean.class).optional().orElse(false)) out.put("prior_session_resume_unavailable", true);
            return null;
        }
        if (task.sessionId() != null && !task.sessionId().isEmpty()) {
            out.put("prior_session_id", task.sessionId());
            putIfNonEmpty(out, "prior_work_dir", task.workDir());
            return null;
        }
        if (task.issueId() == null) return null;
        var started = jdbc.sql(GET_LAST_TASK_SESSION)
                .param("agent_id", task.agentId()).param("issue_id", task.issueId())
                .param("thread_scoped", allowThreadConcurrency)
                .param("comment_thread_id", task.commentThreadId(), java.sql.Types.OTHER)
                .query((rs, i) -> {
                    applyPriorSession(out, task, rs);
                    return out.has("prior_session_id") ? rs.getTimestamp("started_at") : null;
                }).optional();
        if (jdbc.sql(GET_LATEST_TASK_ROLLOUT_MISSING)
                .param("agent_id", task.agentId()).param("issue_id", task.issueId())
                .param("thread_scoped", allowThreadConcurrency)
                .param("comment_thread_id", task.commentThreadId(), java.sql.Types.OTHER)
                .query(Boolean.class).optional().orElse(false)) out.put("prior_session_resume_unavailable", true);
        return started.orElse(null);
    }

    private static boolean applyPriorSession(ObjectNode out, TaskRecord task, ResultSet rs) throws SQLException {
        if (!out.has("prior_session_id") && Objects.equals(task.runtimeId(), rs.getObject("runtime_id", UUID.class))) {
            putIfNonEmpty(out, "prior_session_id", rs.getString("session_id"));
        }
        if (!out.has("prior_work_dir")) putIfNonEmpty(out, "prior_work_dir", rs.getString("work_dir"));
        return true;
    }

    private static void includeEditedComment(ObjectNode target, String prefix, Timestamp resumedAt, ResultSet rs)
            throws SQLException {
        if (resumedAt == null) return;
        Timestamp updated = rs.getTimestamp("updated_at");
        Timestamp created = rs.getTimestamp("created_at");
        long revision = rs.getLong("revision");
        if (revision <= 1 || created == null || updated == null || !created.before(resumedAt) || !updated.after(resumedAt)
                || (revision == 2 && updated.equals(rs.getTimestamp("resolved_at")))) return;
        target.put(prefix + "edited_at", DaemonRuntimeCatalog.formatRfc3339(updated));
        target.put(prefix + "revision", revision);
    }

    private String hydrateIssueAndCommentContext(
            ObjectNode out,
            TaskRecord task,
            UUID workspaceId,
            List<UUID> embeddedComments,
            Timestamp resumedAt) {
        if (task.triggerCommentId() != null) {
            jdbc.sql("""
                    SELECT c.id, c.content, c.parent_id, c.created_at, c.updated_at, c.resolved_at, c.revision, c.author_type,
                           comment_thread_root_id(c.id) AS thread_id, COALESCE(u.name,a.name,'System') AS author_name
                    FROM comment c
                    LEFT JOIN "user" u ON c.author_type='member' AND u.id=c.author_id
                    LEFT JOIN agent a ON c.author_type='agent' AND a.id=c.author_id AND a.workspace_id=c.workspace_id
                    WHERE c.id = :id AND c.workspace_id = :ws AND c.issue_id = :issue AND c.deleted_at IS NULL
                    """)
                    .param("id", task.triggerCommentId())
                    .param("ws", workspaceId)
                    .param("issue", task.issueId())
                    .query((rs, i) -> {
                        embeddedComments.add(task.triggerCommentId());
                        out.put("trigger_author_type", rs.getString("author_type"));
                        out.put("trigger_author_name", rs.getString("author_name"));
                        out.put("trigger_thread_id", rs.getString("thread_id"));
                        out.put("trigger_comment_content", Objects.toString(rs.getString("content"), ""));
                        includeEditedComment(out, "trigger_comment_", resumedAt, rs);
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
                           c.updated_at, c.resolved_at,
                           c.revision,
                           c.parent_id
                    FROM comment c
                    LEFT JOIN "user" u ON c.author_type = 'member' AND u.id = c.author_id
                    LEFT JOIN agent a ON c.author_type = 'agent' AND a.id = c.author_id
                    WHERE c.workspace_id = :ws AND c.issue_id = :issue
                      AND c.id = ANY(:ids::uuid[])
                      AND c.deleted_at IS NULL
                    ORDER BY c.created_at ASC, c.id ASC
                    """)
                    .param("ws", workspaceId)
                    .param("issue", task.issueId())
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
                        includeEditedComment(cn, "", resumedAt, rs);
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
        return jdbc.sql("""
                SELECT i.title, i.description, i.status, i.priority, i.assignee_type, i.assignee_id,
                       i.project_id, i.number, w.issue_prefix
                FROM issue i JOIN workspace w ON w.id=i.workspace_id
                WHERE i.id=:id AND i.workspace_id=:workspace
                """)
                .param("id", task.issueId())
                .param("workspace", workspaceId)
                .query((rs, i) -> {
                    String prefix = rs.getString("issue_prefix");
                    out.put("issue_identifier", (prefix.isEmpty() ? "#" : prefix + "-") + rs.getInt("number"));
                    out.put("thread_name", rs.getString("title"));
                    out.put("issue_status", rs.getString("status"));
                    putIfNonEmpty(out, "issue_assignee_type", rs.getString("assignee_type"));
                    putIfNonEmpty(out, "issue_assignee_id", rs.getString("assignee_id"));
                    UUID projectId = rs.getObject("project_id", UUID.class);
                    if (projectId != null) {
                        hydrateProject(out, workspaceId, projectId);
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

    private void hydrateProject(ObjectNode out, UUID workspaceId, UUID projectId) {
        boolean found = jdbc.sql(PROJECT.statement("GetProjectInWorkspace", "project", "workspace"))
                .param("workspace", workspaceId).param("project", projectId)
                .query((rs, i) -> {
                    out.put("project_id", projectId.toString());
                    out.put("project_title", rs.getString("title"));
                    putIfNonEmpty(out, "project_description", rs.getString("description"));
                    out.put("project_archived", rs.getTimestamp("archived_at") != null);
                    return true;
                }).optional().orElse(false);
        if (!found) return;
        ArrayNode resources = json.createArrayNode();
        ArrayNode repos = json.createArrayNode();
        jdbc.sql(PROJECT_RESOURCES.statement("ListProjectResourcesInWorkspace", "project", "workspace"))
                .param("workspace", workspaceId).param("project", projectId)
                .query((rs, i) -> {
                    String kind = rs.getString("resource_type");
                    JsonNode ref = parseJson(rs.getString("resource_ref"), json.createObjectNode());
                    ObjectNode resource = resources.addObject().put("id", rs.getString("id")).put("resource_type", kind);
                    resource.set("resource_ref", ref);
                    putIfNonEmpty(resource, "label", rs.getString("label"));
                    if ("github_repo".equals(kind) && !ref.path("url").asText("").isEmpty()) {
                        ObjectNode repo = repos.addObject().put("url", ref.path("url").asText());
                        putIfNonEmpty(repo, "ref", ref.path("ref").asText("").strip());
                        if (ref.path("sparse_paths").isArray()) {
                            List<String> paths = new ArrayList<>();
                            ref.path("sparse_paths").forEach(path -> paths.add(path.asText("")));
                            try {
                                var normalized = WorkspaceRepoValidator.normalizeSparsePaths(paths);
                                if (!normalized.isEmpty()) repo.set("sparse_paths", json.valueToTree(normalized));
                            } catch (IllegalArgumentException ignored) {
                                // Go retains the repository and drops an invalid sparse checkout.
                            }
                        }
                    }
                    return true;
                }).list();
        if (!resources.isEmpty()) out.set("project_resources", resources);
        if (!repos.isEmpty()) out.set("repos", repos);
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
                WHERE id = :id AND workspace_id = :ws
                """)
                .param("id", task.agentId())
                .param("ws", workspaceId)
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
        jdbc.sql("SELECT repos, settings, slug, context FROM workspace WHERE id = :id")
                .param("id", workspaceId)
                .query((rs, i) -> {
                    out.put("workspace_slug", rs.getString("slug"));
                    putIfNonEmpty(out, "workspace_context", rs.getString("context"));
                    JsonNode reposNode = parseJson(rs.getString("repos"), json.createArrayNode());
                    if (!out.has("repos")) out.set("repos", reposNode.isArray() ? reposNode : json.createArrayNode());
                    JsonNode settingsNode = parseJson(rs.getString("settings"), json.createObjectNode());
                    out.set("workspace_settings", settingsNode.isObject() ? settingsNode : json.createObjectNode());
                    boolean bot = "bot".equals(settingsNode.path("agent_git_identity_mode").asText());
                    out.put("agent_git_identity_mode", bot ? "bot" : "host");
                    return true;
                })
                .optional();
        if ("bot".equals(out.path("agent_git_identity_mode").asText())) {
            var bot = github.botIdentity();
            out.put("github_bot_name", bot.login()).put("github_bot_email", bot.email());
        }
        var statuses = json.createArrayNode();
        int omitted = jdbc.sql(LIST_STATUSES).param("workspace_id", workspaceId).param("include_archived", false)
                .query((rs, i) -> {
                    if (rs.getBoolean("is_system")) return false;
                    if (statuses.size() == 30) return true;
                    String key = rs.getString("key");
                    var status = statuses.addObject().put("key", key).put("name", rs.getString("name"))
                            .put("category", IssueStatusReads.wireCategory(key, rs.getString("category")));
                    putIfNonEmpty(status, "description", rs.getString("description"));
                    return false;
                }).list().stream().mapToInt(extra -> extra ? 1 : 0).sum();
        if (!statuses.isEmpty()) out.set("issue_statuses", statuses);
        if (omitted > 0) out.put("issue_statuses_omitted", omitted);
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
