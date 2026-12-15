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

    record TranscriptAudience(UUID recipient, ToolDetailsAudience tools) {}

    /**
     * Resolve the task independently of the wire payload, which omits chat and doc ids.
     * Deleting a chat can clear its task's foreign key. An orphan has no valid audience.
     */
    TranscriptAudience transcript(UUID workspace, UUID taskId, UUID recipient, String messageType) {
        if (workspace == null || taskId == null) return null;
        record Row(UUID chat, UUID creator, UUID doc, String visibility, UUID docOwner,
                   UUID originator, UUID agentOwner, boolean restricted) {}
        Row row = jdbc.sql("""
                SELECT t.chat_session_id, c.creator_id, t.doc_id, d.visibility, d.owner_id,
                       t.originator_user_id, a.owner_id, a.tool_details_visibility = 'restricted'
                FROM agent_task_queue t
                JOIN agent a ON a.id = t.agent_id AND a.workspace_id = ?
                LEFT JOIN chat_session c ON c.id = t.chat_session_id AND c.workspace_id = a.workspace_id
                LEFT JOIN doc d ON d.id = t.doc_id AND d.workspace_id = a.workspace_id
                WHERE t.id = ?
                  AND (t.issue_id IS NOT NULL OR t.chat_session_id IS NOT NULL
                       OR t.doc_id IS NOT NULL OR t.autopilot_run_id IS NOT NULL
                       OR (t.context->>'type' = 'quick_create' AND t.context->>'workspace_id' = a.workspace_id::text))
                """)
                .params(workspace, taskId)
                .query((rs, i) -> new Row(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                        rs.getObject(3, UUID.class), rs.getString(4), rs.getObject(5, UUID.class),
                        rs.getObject(6, UUID.class), rs.getObject(7, UUID.class), rs.getBoolean(8)))
                .optional().orElse(null);
        if (row == null) return null;
        UUID owner = null;
        if (row.chat() != null) {
            owner = row.creator();
            if (owner == null) return null;
        } else if (row.doc() != null && !"workspace".equals(row.visibility())) {
            // A deleted document's history stays limited to the run's originator.
            owner = row.visibility() == null ? row.originator() : row.docOwner();
            if (owner == null) return null;
        }
        if (owner != null && recipient != null && !owner.equals(recipient)) return null;
        boolean restricted = row.restricted() && ("tool_use".equals(messageType) || "tool_result".equals(messageType));
        Set<UUID> readers = restricted ? new LinkedHashSet<>(jdbc.sql("""
                SELECT user_id FROM member
                WHERE workspace_id = ? AND (role IN ('owner', 'admin') OR (user_id = ? AND role <> 'guest'))
                """).params(workspace, row.agentOwner()).query(UUID.class).list()) : Set.of();
        return new TranscriptAudience(owner != null ? owner : recipient, new ToolDetailsAudience(restricted, readers));
    }

    boolean isMember(UUID workspaceId, UUID userId) {
        return jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM member WHERE workspace_id = ? AND user_id = ?
                               AND role IN ('owner','admin','member'))
                """).params(workspaceId, userId).query(Boolean.class).single();
    }

    public JsonNode stripToolDetails(JsonNode payload) {
        if (!(payload instanceof ObjectNode obj)) {
            return payload;
        }
        ObjectNode copy = obj.deepCopy();
        copy.remove(List.of("input", "output", "content", "output_truncated"));
        copy.put("details_hidden", true);
        return copy;
    }

    IssueReferenceAudience issueReferences(UUID workspaceId, String type, JsonNode payload) {
        return new IssueReferenceAudience(jdbc, workspaceId, type, payload);
    }

    List<UUID> members(UUID workspaceId) {
        return jdbc.sql("SELECT user_id FROM member WHERE workspace_id = ? AND role IN ('owner', 'admin', 'member')")
                .param(workspaceId).query(UUID.class).list();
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
                LEFT JOIN project_member pm ON pm.project_id = p.id AND pm.workspace_id = p.workspace_id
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
                : new LinkedHashSet<>(members(workspaceId));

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
                UUID pid = lookupIssueProjectId(workspaceId, issueId);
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
            UUID pid = lookupIssueProjectId(workspaceId, topIssueId);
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
                    WHERE c.id = ? AND i.workspace_id = ?
                    """)
                    .params(commentId, workspaceId)
                    .query((rs, i) -> rs.getObject("project_id", UUID.class))
                    .optional()
                    .orElse(null);
            return pid != null ? List.of(pid) : List.of();
        }

        if (payload.path("linked_issue_ids").isArray()) {
            for (JsonNode idNode : payload.path("linked_issue_ids")) {
                UUID linkedId = ReadContext.parseId(idNode.asText(null));
                if (linkedId != null) {
                    UUID pid = lookupIssueProjectId(workspaceId, linkedId);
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

    private UUID lookupIssueProjectId(UUID workspaceId, UUID issueId) {
        return jdbc.sql("SELECT project_id FROM issue WHERE id = ? AND workspace_id = ?")
                .params(issueId, workspaceId)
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
            UUID pid = lookupIssueProjectId(workspaceId, refs.issueId());
            if (pid != null) {
                projects.add(pid);
            }
        }
        if (refs.autopilotRunId() != null) {
            UUID pid = jdbc.sql("""
                    SELECT a.project_id FROM autopilot_run r
                    JOIN autopilot a ON a.id = r.autopilot_id
                    WHERE r.id = ? AND a.workspace_id = ?
                    """)
                    .params(refs.autopilotRunId(), workspaceId)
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
