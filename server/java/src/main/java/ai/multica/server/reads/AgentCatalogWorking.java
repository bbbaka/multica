package ai.multica.server.reads;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class AgentCatalogWorking {
    private static final String LIST = SqlcQueries.load("agent.sql").statement("ListWorkspaceWorkingAgents", "workspace");
    private static final String REFS = SqlcQueries.load("issue.sql").statement("ListIssueRefsInWorkspace");
    private static final Set<String> TYPES = Set.of("", "issue", "autopilot", "chat");
    private static final Set<String> RELATIONS = Set.of("assigned", "created", "involved", "any");
    private final WorkspaceAccess workspace;
    private final AgentStatsPrivacy privacy;
    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;
    private final AvatarUrls avatars;

    AgentCatalogWorking(WorkspaceAccess workspace, AgentStatsPrivacy privacy, JdbcClient jdbc, DatabaseReads databaseReads, AvatarUrls avatars) {
        this.workspace = workspace;
        this.privacy = privacy;
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
        this.avatars = avatars;
    }

    private record Row(UUID id, String name, String avatarUrl, int runningTaskCount, List<UUID> issueIds) {}

    @TaskPermission
    @GetMapping("/api/working-agents")
    ResponseEntity<?> list(HttpServletRequest request) {
        return workspace.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "working-agents", "",
                ctx -> filter(request, ctx));
    }

    private ResponseEntity<?> filter(HttpServletRequest request, ReadContext ctx) {
        String type = parameter(request, "type");
        if (!TYPES.contains(type)) {
            return error(400, "invalid type: must be issue, autopilot, or chat");
        }
        String scope = parameter(request, "scope");
        String relation = parameter(request, "relation");
        switch (scope) {
            case "" -> {
                if (!relation.isEmpty()) {
                    return error(400, "relation requires scope=mine");
                }
            }
            case "mine" -> {
                if (!"issue".equals(type)) {
                    return error(400, "scope=mine requires type=issue");
                }
                if (relation.isEmpty()) {
                    relation = "any";
                }
                if (!RELATIONS.contains(relation)) {
                    return error(400, "invalid relation: must be assigned, created, involved, or any");
                }
            }
            default -> {
                return error(400, "invalid scope: must be mine");
            }
        }
        UUID parent = null;
        String raw = parameter(request, "parent");
        if (!raw.isEmpty()) {
            if (!"issue".equals(type)) {
                return error(400, "parent requires type=issue");
            }
            if (!scope.isEmpty()) {
                return error(400, "parent cannot be combined with scope");
            }
            parent = ReadContext.parseId(raw);
            if (parent == null) {
                return error(400, "invalid parent");
            }
        }
        UUID project = null;
        raw = parameter(request, "project");
        if (!raw.isEmpty()) {
            if (!"issue".equals(type)) {
                return error(400, "project requires type=issue");
            }
            if (!scope.isEmpty() || parent != null) {
                return error(400, "project cannot be combined with scope or parent");
            }
            project = ReadContext.parseId(raw);
            if (project == null) {
                return error(400, "invalid project");
            }
        }
        String failure = "failed to resolve project access";
        try {
            var hidden = new HashSet<>(ctx.hiddenProjectIds());
            if (hidden.contains(project) || (parent != null && !hidden.isEmpty()
                    && visibleIssues(ctx, hidden, Set.of(parent)).isEmpty())) {
                return ResponseEntity.ok(List.of());
            }
            failure = "failed to list workspace working agents";
            String filter = relation;
            UUID parentId = parent;
            UUID projectId = project;
            var rows = databaseReads.read(Business.WORKING_AGENTS, db -> db.sql(LIST).param("workspace", ctx.workspaceId()).param("work_type", type)
                    .param("mine_relation", filter).param("member_id", scope.isEmpty() ? null : ctx.userId())
                    .param("parent_issue_id", parentId).param("project_id", projectId).query((rs, index) -> {
                        var array = rs.getArray("issue_ids");
                        try {
                            return new Row(rs.getObject("id", UUID.class), rs.getString("name"),
                                    avatars.resolve(rs.getString("avatar_url")), rs.getInt("running_task_count"),
                                    new ArrayList<>(Arrays.asList((UUID[]) array.getArray())));
                        } finally {
                            array.free();
                        }
                    }).list());
            failure = "failed to resolve agent access";
            Set<UUID> allowed = privacy.visibleAgents(ctx, TaskActor.from(request));
            var visible = rows.stream().filter(row -> allowed.contains(row.id())).toList();
            if (!hidden.isEmpty()) {
                failure = "failed to resolve project access";
                Set<UUID> ids = new HashSet<>();
                visible.forEach(row -> ids.addAll(row.issueIds()));
                var issues = visibleIssues(ctx, hidden, ids);
                // The activity count is agent-wide even when issue identities are private.
                visible.forEach(row -> row.issueIds().retainAll(issues));
            }
            return ResponseEntity.ok(visible);
        } catch (DataAccessException e) {
            return error(500, failure);
        }
    }

    private Set<UUID> visibleIssues(ReadContext ctx, Set<UUID> hidden, Set<UUID> ids) {
        var visible = new HashSet<UUID>();
        if (!ids.isEmpty()) {
            jdbc.sql(REFS).param("workspace_id", ctx.workspaceId()).param("ids", new SqlArrayValue("uuid", ids.toArray()))
                    .query(rs -> {
                        if (!hidden.contains(rs.getObject("project_id", UUID.class))) {
                            visible.add(rs.getObject("id", UUID.class));
                        }
                    });
        }
        return visible;
    }

    private static String parameter(HttpServletRequest request, String name) {
        String value = request.getParameter(name);
        return value == null ? "" : value.strip();
    }
}
