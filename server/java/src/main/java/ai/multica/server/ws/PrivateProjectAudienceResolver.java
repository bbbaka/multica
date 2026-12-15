package ai.multica.server.ws;

import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Resolves private-project realtime audiences (MUL-8472 / MUL-9284), cross-issue private duplicate
 * reference redaction, and restricted agent tool-detail readers ({@code tool_details_visibility = 'restricted'}).
 */
@Component
public class PrivateProjectAudienceResolver {
    private static final Duration CACHE_TTL = Duration.ofSeconds(2);
    private static final int MAX_TASK_CACHE = 4096;

    private static final Set<String> WORKSPACE_VISIBLE_TASK_EVENTS = Set.of(
            "task:queued",
            "task:coalesced",
            "task:dispatch",
            "task:running",
            "task:waiting_local_directory",
            "task:usage",
            "task:completed",
            "task:failed",
            "task:cancelled");

    public record AudienceDecision(boolean privateScope, List<UUID> recipients, boolean error) {
        public static AudienceDecision workspaceWide() {
            return new AudienceDecision(false, List.of(), false);
        }

        public static AudienceDecision failed() {
            return new AudienceDecision(false, List.of(), true);
        }
    }

    public record ToolDetailsAudience(boolean restricted, Set<UUID> readers) {
        public boolean allows(UUID userId) {
            return !restricted || (userId != null && readers.contains(userId));
        }
    }

    private record CachedWorkspace(Instant loadedAt, Map<UUID, List<UUID>> privateProjects) {}

    private record TaskKey(UUID workspaceId, UUID taskId) {}

    private record CachedTaskProjects(Instant loadedAt, List<UUID> projectIds) {}

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final ConcurrentHashMap<UUID, CachedWorkspace> workspaceCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<TaskKey, CachedTaskProjects> taskCache = new ConcurrentHashMap<>();

    public PrivateProjectAudienceResolver(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public boolean isWorkspaceVisibleTaskLifecycle(String eventType) {
        return eventType != null && WORKSPACE_VISIBLE_TASK_EVENTS.contains(eventType);
    }

    public void invalidateForEvent(UUID workspaceId, String eventType, UUID taskId) {
        if (workspaceId == null || eventType == null) {
            return;
        }
        if (eventType.startsWith("project:") || eventType.startsWith("member:")) {
            workspaceCache.remove(workspaceId);
            taskCache.keySet().removeIf(k -> workspaceId.equals(k.workspaceId()));
            return;
        }
        if (eventType.startsWith("issue:") || eventType.startsWith("autopilot:")) {
            taskCache.keySet().removeIf(k -> workspaceId.equals(k.workspaceId()));
            return;
        }
        if (taskId != null && ("task:queued".equals(eventType)
                || "task:completed".equals(eventType)
                || "task:failed".equals(eventType)
                || "task:cancelled".equals(eventType))) {
            taskCache.remove(new TaskKey(workspaceId, taskId));
        }
    }

    public AudienceDecision resolveAudience(WorkspaceEvent event, JsonNode rawPayload) {
        UUID workspaceId = event.workspaceId();
        String type = event.type();
        if (workspaceId == null || type == null) {
            return AudienceDecision.workspaceWide();
        }
        UUID taskId = extractTaskId(rawPayload);
        invalidateForEvent(workspaceId, type, taskId);
        if (isWorkspaceVisibleTaskLifecycle(type)) {
            return AudienceDecision.workspaceWide();
        }

        Map<UUID, List<UUID>> privateProjects;
        try {
            privateProjects = loadWorkspacePrivateProjects(workspaceId);
        } catch (DataAccessException e) {
            return AudienceDecision.failed();
        }
        if (privateProjects.isEmpty()) {
            return AudienceDecision.workspaceWide();
        }

        List<UUID> referencedProjects;
        try {
            referencedProjects = resolveEventProjectIds(workspaceId, type, rawPayload, taskId);
        } catch (DataAccessException e) {
            return AudienceDecision.failed();
        }
        if (referencedProjects.isEmpty()) {
            return AudienceDecision.workspaceWide();
        }

        List<UUID> members = null;
        boolean narrowed = false;
        for (UUID projectId : referencedProjects) {
            if (projectId == null) {
                continue;
            }
            List<UUID> projectMembers = privateProjects.get(projectId);
            if (projectMembers == null) {
                continue;
            }
            if (!narrowed) {
                members = new ArrayList<>(projectMembers);
                narrowed = true;
            } else {
                Set<UUID> keep = new LinkedHashSet<>(projectMembers);
                members.retainAll(keep);
            }
        }
        if (!narrowed) {
            return AudienceDecision.workspaceWide();
        }
        return new AudienceDecision(true, List.copyOf(members), false);
    }

    public ToolDetailsAudience resolveToolDetailsAudience(UUID workspaceId, WorkspaceEvent event, JsonNode payload) {
        if (workspaceId == null || payload == null) {
            return new ToolDetailsAudience(false, Set.of());
        }
        String msgType = payload.path("type").asText("");
        if (!"tool_use".equals(msgType) && !"tool_result".equals(msgType)) {
            return new ToolDetailsAudience(false, Set.of());
        }

        UUID agentId = null;
        if ("agent".equals(event.actorType()) && event.actorId() != null) {
            agentId = event.actorId();
        }
        if (agentId == null) {
            UUID taskId = extractTaskId(payload);
            if (taskId != null) {
                try {
                    agentId = jdbc.sql("SELECT agent_id FROM agent_task_queue WHERE id = ?")
                            .param(taskId)
                            .query(UUID.class)
                            .optional()
                            .orElse(null);
                } catch (DataAccessException e) {
                    return new ToolDetailsAudience(true, Set.of());
                }
            }
        }
        if (agentId == null) {
            return new ToolDetailsAudience(false, Set.of());
        }

        try {
            record AgentVisRow(UUID ownerId, String visibility) {}
            AgentVisRow row = jdbc.sql("""
                    SELECT owner_id, tool_details_visibility AS visibility
                    FROM agent WHERE id = ? AND workspace_id = ?
                    """)
                    .params(agentId, workspaceId)
                    .query(AgentVisRow.class)
                    .optional()
                    .orElse(null);
            if (row == null || !"restricted".equals(row.visibility())) {
                return new ToolDetailsAudience(false, Set.of());
            }
            Set<UUID> readers = new LinkedHashSet<>(jdbc.sql("""
                    SELECT user_id FROM member
                    WHERE workspace_id = ? AND (role IN ('owner', 'admin') OR (user_id = ? AND role <> 'guest'))
                    """)
                    .params(workspaceId, row.ownerId())
                    .query(UUID.class)
                    .list());
            return new ToolDetailsAudience(true, Collections.unmodifiableSet(readers));
        } catch (DataAccessException e) {
            return new ToolDetailsAudience(true, Set.of());
        }
    }

    public JsonNode stripToolDetails(JsonNode payload) {
        if (!(payload instanceof ObjectNode obj)) {
            return payload;
        }
        ObjectNode copy = obj.deepCopy();
        copy.remove("input");
        copy.put("output", "");
        copy.put("content", "");
        copy.remove("output_truncated");
        copy.put("details_hidden", true);
        return copy;
    }

    /**
     * Strips cross-issue duplicate references pointing into a private project when delivering a
     * workspace-wide {@code issue:created} or {@code issue:updated} frame.
     */
    public JsonNode sanitizePrivateDuplicateRefs(UUID workspaceId, String eventType, JsonNode payload) {
        if (workspaceId == null
                || payload == null
                || !(payload instanceof ObjectNode top)
                || (!"issue:created".equals(eventType) && !"issue:updated".equals(eventType))) {
            return payload;
        }
        JsonNode issueNode = top.get("issue");
        UUID dupId = ReadContext.parseId(textOrNull(top, "duplicate_of_issue_id"));
        if (dupId == null && issueNode != null && issueNode.isObject()) {
            dupId = ReadContext.parseId(textOrNull(issueNode, "duplicate_of_issue_id"));
            if (dupId == null && issueNode.path("duplicate_of").isObject()) {
                dupId = ReadContext.parseId(textOrNull(issueNode.path("duplicate_of"), "id"));
            }
        }
        UUID prevDupId = ReadContext.parseId(textOrNull(top, "prev_duplicate_of_issue_id"));
        if (dupId == null && prevDupId == null) {
            return payload;
        }

        boolean stripDup = isIssueInPrivateProject(workspaceId, dupId);
        boolean stripPrevDup = isIssueInPrivateProject(workspaceId, prevDupId);
        if (!stripDup && !stripPrevDup) {
            return payload;
        }

        ObjectNode copy = top.deepCopy();
        if (stripDup) {
            if (copy.has("duplicate_of_issue_id")) {
                copy.putNull("duplicate_of_issue_id");
            }
            if (copy.path("issue").isObject()) {
                ObjectNode issueCopy = (ObjectNode) copy.get("issue");
                if (issueCopy.has("duplicate_of_issue_id")) {
                    issueCopy.putNull("duplicate_of_issue_id");
                }
                if (issueCopy.has("duplicate_of")) {
                    issueCopy.putNull("duplicate_of");
                }
            }
        }
        if (stripPrevDup && copy.has("prev_duplicate_of_issue_id")) {
            copy.putNull("prev_duplicate_of_issue_id");
        }
        return copy;
    }

    public UUID resolveChatSessionOwner(UUID workspaceId, UUID chatSessionId) {
        if (workspaceId == null || chatSessionId == null) {
            return null;
        }
        try {
            return jdbc.sql("SELECT creator_id FROM chat_session WHERE id = ? AND workspace_id = ?")
                    .params(chatSessionId, workspaceId)
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            return null;
        }
    }

    private boolean isIssueInPrivateProject(UUID workspaceId, UUID issueId) {
        if (issueId == null) {
            return false;
        }
        try {
            Boolean priv = jdbc.sql("""
                    SELECT p.visibility = 'private'
                    FROM issue i
                    JOIN project p ON p.id = i.project_id
                    WHERE i.id = ? AND i.workspace_id = ?
                    """)
                    .params(issueId, workspaceId)
                    .query(Boolean.class)
                    .optional()
                    .orElse(false);
            return Boolean.TRUE.equals(priv);
        } catch (DataAccessException e) {
            return true;
        }
    }

    private Map<UUID, List<UUID>> loadWorkspacePrivateProjects(UUID workspaceId) {
        Instant now = Instant.now();
        CachedWorkspace cached = workspaceCache.get(workspaceId);
        if (cached != null && Duration.between(cached.loadedAt(), now).compareTo(CACHE_TTL) < 0) {
            return cached.privateProjects();
        }
        record AudienceRow(UUID projectId, UUID userId) {}
        List<AudienceRow> rows = jdbc.sql("""
                SELECT p.id AS project_id, pm.user_id
                FROM project p
                LEFT JOIN project_member pm ON pm.project_id = p.id
                LEFT JOIN member m ON m.workspace_id = p.workspace_id AND m.user_id = pm.user_id
                WHERE p.workspace_id = ? AND p.visibility = 'private'
                ORDER BY p.id, pm.user_id
                """)
                .param(workspaceId)
                .query((rs, i) -> {
                    UUID pid = rs.getObject("project_id", UUID.class);
                    UUID uid = rs.getObject("user_id", UUID.class);
                    return new AudienceRow(pid, uid);
                })
                .list();

        Set<UUID> nonGuestMembers = rows.isEmpty()
                ? Set.of()
                : new LinkedHashSet<>(jdbc.sql("""
                        SELECT user_id FROM member
                        WHERE workspace_id = ? AND role IN ('owner', 'admin', 'member')
                        """)
                        .param(workspaceId)
                        .query(UUID.class)
                        .list());

        Map<UUID, List<UUID>> projects = new LinkedHashMap<>();
        for (AudienceRow row : rows) {
            List<UUID> list = projects.computeIfAbsent(row.projectId(), ignored -> new ArrayList<>());
            if (row.userId() != null && nonGuestMembers.contains(row.userId()) && !list.contains(row.userId())) {
                list.add(row.userId());
            }
        }
        Map<UUID, List<UUID>> immutable = new HashMap<>(projects.size());
        projects.forEach((k, v) -> immutable.put(k, List.copyOf(v)));
        Map<UUID, List<UUID>> wrapped = Collections.unmodifiableMap(immutable);
        workspaceCache.put(workspaceId, new CachedWorkspace(now, wrapped));
        return wrapped;
    }

    private List<UUID> resolveEventProjectIds(
            UUID workspaceId, String eventType, JsonNode payload, UUID taskId) {
        if (payload == null || !payload.isObject()) {
            return List.of();
        }
        List<UUID> out = new ArrayList<>(2);
        boolean isProjectEvent = eventType.startsWith("project:") || eventType.startsWith("project_resource:");
        if (isProjectEvent && payload.path("project").isObject()) {
            UUID pid = ReadContext.parseId(textOrNull(payload.path("project"), "id"));
            if (pid != null) {
                return List.of(pid);
            }
        }
        if ((isProjectEvent || "project:members_changed".equals(eventType) || "issue:deleted".equals(eventType))
                && payload.has("project_id")) {
            UUID pid = ReadContext.parseId(textOrNull(payload, "project_id"));
            return pid != null ? List.of(pid) : List.of();
        }
        if (eventType.startsWith("autopilot:")) {
            if (payload.path("autopilot").isObject() && payload.path("autopilot").has("project_id")) {
                UUID pid = ReadContext.parseId(textOrNull(payload.path("autopilot"), "project_id"));
                return pid != null ? List.of(pid) : List.of();
            }
            UUID apId = ReadContext.parseId(textOrNull(payload, "autopilot_id"));
            if (apId != null) {
                UUID pid = jdbc.sql("SELECT project_id FROM autopilot WHERE id = ? AND workspace_id = ?")
                        .params(apId, workspaceId)
                        .query((rs, i) -> rs.getObject("project_id", UUID.class))
                        .optional()
                        .orElse(null);
                return pid != null ? List.of(pid) : List.of();
            }
        }

        // Issue events (including cross-project move intersection via prev_project_id).
        UUID prevProjectId = ReadContext.parseId(textOrNull(payload, "prev_project_id"));
        if (prevProjectId != null) {
            out.add(prevProjectId);
        }
        if (payload.path("issue").isObject()) {
            JsonNode issue = payload.path("issue");
            if (issue.has("project_id")) {
                UUID pid = ReadContext.parseId(textOrNull(issue, "project_id"));
                if (pid != null && !out.contains(pid)) {
                    out.add(pid);
                }
                return out;
            }
            UUID issueId = ReadContext.parseId(textOrNull(issue, "id"));
            if (issueId != null) {
                UUID pid = lookupIssueProjectId(issueId);
                if (pid != null && !out.contains(pid)) {
                    out.add(pid);
                }
                return out;
            }
        }

        UUID topIssueId = ReadContext.parseId(textOrNull(payload, "issue_id"));
        if (topIssueId == null && payload.path("comment").isObject()) {
            topIssueId = ReadContext.parseId(textOrNull(payload.path("comment"), "issue_id"));
        }
        if (topIssueId != null) {
            UUID pid = lookupIssueProjectId(topIssueId);
            if (pid != null && !out.contains(pid)) {
                out.add(pid);
            }
            return out;
        }

        UUID commentId = ReadContext.parseId(textOrNull(payload, "comment_id"));
        if (commentId == null && payload.path("comment").isObject()) {
            commentId = ReadContext.parseId(textOrNull(payload.path("comment"), "id"));
        }
        if (commentId != null) {
            UUID pid = jdbc.sql("""
                    SELECT i.project_id FROM comment c
                    JOIN issue i ON i.id = c.issue_id
                    WHERE c.id = ?
                    """)
                    .param(commentId)
                    .query((rs, i) -> rs.getObject("project_id", UUID.class))
                    .optional()
                    .orElse(null);
            return pid != null ? List.of(pid) : List.of();
        }

        if (payload.path("linked_issue_ids").isArray()) {
            for (JsonNode idNode : payload.path("linked_issue_ids")) {
                UUID linkedId = ReadContext.parseId(idNode.asText(null));
                if (linkedId != null) {
                    UUID pid = lookupIssueProjectId(linkedId);
                    if (pid != null && !out.contains(pid)) {
                        out.add(pid);
                    }
                }
            }
            if (!out.isEmpty()) {
                return out;
            }
        }

        boolean hasChatSession = textOrNull(payload, "chat_session_id") != null;
        if (taskId != null && !hasChatSession) {
            return resolveTaskProjectIds(workspaceId, taskId);
        }
        return out;
    }

    private UUID lookupIssueProjectId(UUID issueId) {
        return jdbc.sql("SELECT project_id FROM issue WHERE id = ?")
                .param(issueId)
                .query((rs, i) -> rs.getObject("project_id", UUID.class))
                .optional()
                .orElse(null);
    }

    private List<UUID> resolveTaskProjectIds(UUID workspaceId, UUID taskId) {
        Instant now = Instant.now();
        TaskKey key = new TaskKey(workspaceId, taskId);
        CachedTaskProjects cached = taskCache.get(key);
        if (cached != null && Duration.between(cached.loadedAt(), now).compareTo(CACHE_TTL) < 0) {
            return cached.projectIds();
        }
        record TaskRefs(UUID issueId, UUID autopilotRunId, String contextJson) {}
        TaskRefs refs = jdbc.sql("""
                SELECT issue_id, autopilot_run_id, context::text AS context_json
                FROM agent_task_queue WHERE id = ?
                """)
                .param(taskId)
                .query((rs, i) -> new TaskRefs(
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("autopilot_run_id", UUID.class),
                        rs.getString("context_json")))
                .optional()
                .orElse(null);
        if (refs == null) {
            return List.of();
        }
        List<UUID> projects = new ArrayList<>(2);
        if (refs.issueId() != null) {
            UUID pid = lookupIssueProjectId(refs.issueId());
            if (pid != null) {
                projects.add(pid);
            }
        }
        if (refs.autopilotRunId() != null) {
            UUID pid = jdbc.sql("""
                    SELECT a.project_id FROM autopilot_run r
                    JOIN autopilot a ON a.id = r.autopilot_id
                    WHERE r.id = ?
                    """)
                    .param(refs.autopilotRunId())
                    .query((rs, i) -> rs.getObject("project_id", UUID.class))
                    .optional()
                    .orElse(null);
            if (pid != null && !projects.contains(pid)) {
                projects.add(pid);
            }
        }
        if (refs.contextJson() != null && !refs.contextJson().isBlank()) {
            try {
                JsonNode ctx = json.readTree(refs.contextJson());
                UUID ctxPid = ReadContext.parseId(textOrNull(ctx, "project_id"));
                if (ctxPid != null && !projects.contains(ctxPid)) {
                    projects.add(ctxPid);
                }
            } catch (Exception ignored) {
            }
        }
        List<UUID> immutable = List.copyOf(projects);
        if (taskCache.size() >= MAX_TASK_CACHE) {
            taskCache.clear();
        }
        taskCache.put(key, new CachedTaskProjects(now, immutable));
        return immutable;
    }

    private static UUID extractTaskId(JsonNode payload) {
        if (payload == null || !payload.isObject()) {
            return null;
        }
        UUID id = ReadContext.parseId(textOrNull(payload, "task_id"));
        if (id == null && payload.path("task").isObject()) {
            id = ReadContext.parseId(textOrNull(payload.path("task"), "id"));
        }
        return id;
    }

    private static String textOrNull(JsonNode node, String field) {
        if (node == null || !node.isObject()) {
            return null;
        }
        JsonNode val = node.get(field);
        return val != null && val.isTextual() && !val.asText().isEmpty() ? val.asText() : null;
    }
}
