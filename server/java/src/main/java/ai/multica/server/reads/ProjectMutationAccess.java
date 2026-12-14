package ai.multica.server.reads;

import ai.multica.server.auth.TaskAccess;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.ProjectReads.Row;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

@Service
class ProjectMutationAccess {
    private static final SqlcQueries SQL = SqlcQueries.load("project_member.sql");
    private static final String MEMBER = SqlcQueries.load("member.sql")
            .statement("GetMemberByUserAndWorkspace", "user_id", "workspace_id");
    private static final String MANAGERS = "only workspace admins and the member who manages this project's access can ";
    private final JdbcClient jdbc;
    private final TaskAccess tasks;
    private final boolean cloud;

    ProjectMutationAccess(JdbcClient jdbc, TaskAccess tasks, @Value("${MULTICA_CLOUD_URL:}") String cloudUrl) {
        this.jdbc = jdbc;
        this.tasks = tasks;
        this.cloud = !cloudUrl.strip().replaceFirst("/+$", "").isEmpty();
    }

    static final class Failure extends RuntimeException {
        final ResponseEntity<?> response;
        Failure(int code, String error) {
            this(ResponseEntity.status(code).body(Map.of("error", error)));
        }
        Failure(ResponseEntity<?> response) {
            this.response = response;
        }
    }

    static UUID parse(String raw, String field) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) {
            throw new Failure(400, "invalid " + field);
        }
        return id;
    }

    static Set<UUID> parseIds(List<String> raw, String field) {
        var ids = new LinkedHashSet<UUID>();
        if (raw != null) {
            raw.forEach(value -> ids.add(parse(value, field)));
        }
        return ids;
    }

    static void human(TaskActor task) {
        if (task != null) {
            throw new Failure(403, "agents cannot change project access");
        }
    }

    void checkMember(ReadContext ctx, TaskActor task) {
        if (task == null) {
            String role = jdbc.sql("SELECT role FROM member WHERE workspace_id = ? AND user_id = ? FOR SHARE")
                    .params(ctx.workspaceId(), ctx.userId()).query(String.class).optional().orElse(null);
            if (!ctx.role().equals(role) || "guest".equals(role)) {
                throw new Failure(403, "insufficient permissions");
            }
        } else {
            var current = tasks.scope(task);
            if (!current.role().equals(ctx.role()) || "guest".equals(current.role())
                    || (!ctx.id().isEmpty() && !current.hiddenProjectIds().equals(ctx.hiddenProjectIds()))) {
                throw new Failure(403, "insufficient permissions");
            }
        }
    }

    Row lock(ReadContext ctx, TaskActor task, boolean recovery) {
        if (recovery) {
            human(task);
            if (!"owner".equals(ctx.role())) {
                throw new Failure(403, "only workspace owners can list or join private projects they are not a member of");
            }
        }
        UUID id = parse(ctx.id(), "project id");
        if (!recovery && (ctx.hiddenProjectIds().contains(id)
                || !ctx.hiddenProjectIds().isEmpty() && new UUID(-1, -1).equals(id))) {
            throw new Failure(404, "project not found");
        }
        var project = jdbc.sql("SELECT * FROM project WHERE id = ? AND workspace_id = ? FOR NO KEY UPDATE")
                .params(id, ctx.workspaceId()).query(ProjectReads::mapRow).optional()
                .orElseThrow(() -> new Failure(404, "project not found"));
        // Re-read grants after waiting on any concurrent visibility or member update.
        checkMember(ctx, task);
        if (recovery && !restricted(project)) {
            throw new Failure(400, "project is not private");
        }
        if (!recovery && task == null && restricted(project) && !members(project).contains(ctx.userId())) {
            throw new Failure(404, "project not found");
        }
        return project;
    }

    private static boolean restricted(Row project) {
        return "private".equals(project.extra().visibility());
    }

    void manager(ReadContext ctx, Row project, String operation) {
        if (ctx.role().equals("owner") || ctx.role().equals("admin")) {
            return;
        }
        if (restricted(project) && scoped("GetProjectAccessManager", project).query(UUID.class).optional()
                .filter(ctx.userId()::equals).isPresent()) {
            return;
        }
        throw new Failure(403, MANAGERS + operation);
    }

    private JdbcClient.StatementSpec scoped(String name, Row project) {
        return jdbc.sql(SQL.statement(name)).param("project_id", project.fields().id())
                .param("workspace_id", project.fields().workspaceId());
    }

    List<UUID> members(Row project) {
        return scoped("ListProjectMemberUserIDs", project).query(UUID.class).list();
    }

    // Self-hosted deployments have no feature provider. Cloud additions must go through Go.
    void privateAddition() {
        if (cloud) {
            throw new Failure(503, "private project feature check unavailable");
        }
    }

    void add(ReadContext ctx, Row project, Set<UUID> requested) {
        var inserted = insert(ctx, project, requested);
        // Inspect only real additions inside the transaction. Existing grants remain idempotent.
        if (cloud && !inserted.isEmpty()) {
            if (restricted(project)) {
                privateAddition();
            }
            var roles = jdbc.sql("SELECT role FROM member WHERE workspace_id = ? AND user_id = ANY(?::uuid[]) FOR SHARE")
                    .params(ctx.workspaceId(), new SqlArrayValue("uuid", inserted.toArray())).query(String.class).list();
            if (roles.size() != inserted.size() || roles.contains("guest")) {
                throw new Failure(503, "guest project feature check unavailable");
            }
        }
        if (inserted.size() < requested.size()) {
            var all = Set.copyOf(members(project));
            for (UUID user : requested) {
                if (!all.contains(user)) {
                    throw new Failure(400, "user " + user + " is not a member of this workspace");
                }
            }
        }
    }

    boolean join(ReadContext ctx, Row project) {
        return !insert(ctx, project, Set.of(ctx.userId())).isEmpty();
    }

    private List<UUID> insert(ReadContext ctx, Row project, Set<UUID> requested) {
        return scoped("AddProjectMembers", project).param("added_by", ctx.userId())
                .param("user_ids", new SqlArrayValue("uuid", requested.toArray()))
                .query((rs, index) -> rs.getObject("user_id", UUID.class)).list();
    }

    void remove(ReadContext ctx, Row project, UUID target) {
        manager(ctx, project, "remove project members");
        if ("member".equals(project.fields().leadType()) && target.equals(project.fields().leadId())) {
            throw new Failure(409, "change the project lead before removing the current lead");
        }
        if (scoped("DeleteProjectMember", project).param("user_id", target).update() == 0) {
            throw new Failure(404, "project member not found");
        }
    }

    void touch(Row project) {
        try {
            scoped("TouchProjectSearchIndexEntries", project).update();
        } catch (DataAccessException e) {
            throw new Failure(500, "failed to update search index");
        }
    }

    Row visibility(Row project, String target) {
        return jdbc.sql(SQL.statement("UpdateProjectVisibility")).param("id", project.fields().id())
                .param("workspace_id", project.fields().workspaceId()).param("visibility", target)
                .query(ProjectReads::mapRow).single();
    }

    record Change(String visibility, Set<UUID> additions) {}

    Change prepare(ReadContext ctx, TaskActor task, Row project, String requested, List<String> ids,
                   String leadType, UUID leadId) {
        boolean changed = !Objects.equals(leadType, project.fields().leadType())
                || !Objects.equals(leadId, project.fields().leadId());
        boolean memberLead = "member".equals(leadType) && leadId != null;
        if (changed && restricted(project)) {
            human(task);
            manager(ctx, project, "change the project lead");
        }
        boolean switching = requested != null && !requested.equals(project.extra().visibility());
        if (switching) {
            if (!"private".equals(requested) && !"workspace".equals(requested)) {
                throw new Failure(400, "invalid visibility: must be one of workspace, private");
            }
            human(task);
            manager(ctx, project, "change project visibility");
            if ("private".equals(requested)) {
                var grant = parseIds(ids, "member_ids");
                grant.add(ctx.userId());
                if (memberLead && (changed || jdbc.sql(MEMBER).param("workspace_id", ctx.workspaceId())
                        .param("user_id", leadId).query((rs, i) -> true).optional().isPresent())) {
                    grant.add(leadId);
                }
                privateAddition();
                return new Change(requested, grant);
            }
        }
        if (!restricted(project) || switching) {
            var supplied = parseIds(ids, "member_ids");
            if (!supplied.isEmpty() && !members(project).containsAll(supplied)) {
                throw new Failure(400, "member_ids only adds members to a private project");
            }
            return new Change(switching ? requested : null, Set.of());
        }
        if (ids != null && !ids.isEmpty()) {
            human(task);
        }
        var grant = parseIds(ids, "member_ids");
        if (!grant.isEmpty()) {
            manager(ctx, project, "add members");
        }
        if (changed && memberLead && !grant.contains(leadId) && !members(project).contains(leadId)) {
            grant.add(leadId);
        }
        return new Change(null, grant);
    }
}
