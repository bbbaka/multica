package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.AgentCatalogAccess.Agent;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/agents/{id}/skills")
class AgentCatalogSkills {
    private static final String READ = SkillLibrary.SKILLS.statement("ListAgentSkillSummaries", "agent")
            .replace("WHERE ask.agent_id", "WHERE s.workspace_id = :workspace AND ask.agent_id");
    private static final String CLEAR = SkillLibrary.SKILLS.statement("RemoveAllAgentSkills", "agent");
    private static final String ADD = SkillLibrary.SKILLS.statement("AddAgentSkill", "agent", "skill");
    private static final String SET = SkillLibrary.SKILLS.statement("SetAgentSkillEnabled", "agent", "skill", "enabled");
    private static final String REMOVE = SkillLibrary.SKILLS.statement("RemoveAgentSkill", "agent", "skill");
    static final String RUNTIME = SqlcQueries.load("runtime.sql").statement("GetAgentRuntimeForWorkspace", "runtime", "workspace")
            .replace("SELECT *", "SELECT provider, runtime_mode");
    private final AgentCatalogAccess access;
    private final JdbcClient jdbc;
    private final SkillLibrary library;
    private final TransactionTemplate tx;
    private final ApplicationEventPublisher events;

    AgentCatalogSkills(AgentCatalogAccess access, JdbcClient jdbc, SkillLibrary library,
                       PlatformTransactionManager transactions, ApplicationEventPublisher events) {
        this.access = access;
        this.jdbc = jdbc;
        this.library = library;
        this.tx = new TransactionTemplate(transactions);
        this.events = events;
    }

    private record Skills(List<String> skillIds) {}
    private record Toggle(Boolean enabled) {}

    @TaskPermission
    @GetMapping
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, false, (ctx, agent) -> summary(request, ctx, agent, false));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping
    ResponseEntity<?> replace(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, true, (ctx, agent) -> assign(request, ctx, agent, true));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/add")
    ResponseEntity<?> add(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, true, (ctx, agent) -> assign(request, ctx, agent, false));
    }

    private ResponseEntity<?> assign(HttpServletRequest request, ReadContext ctx, Agent agent, boolean replace) {
        Skills body;
        try {
            body = RequestJson.read(request, Skills.class);
        } catch (IOException e) {
            return error(400, "invalid request body");
        }
        var ids = new LinkedHashSet<UUID>();
        if (body != null && body.skillIds() != null) {
            for (String raw : body.skillIds()) {
                UUID skill = ReadContext.parseId(raw);
                if (skill == null) {
                    return error(400, "invalid skill_ids");
                }
                ids.add(skill);
            }
        }
        // Validate the whole set before clearing any existing bindings, including disabled ones.
        if (!ids.isEmpty()) {
            try {
                int count = jdbc.sql("SELECT count(*) FROM skill WHERE workspace_id = :workspace AND id = ANY(:ids::uuid[])")
                        .param("workspace", ctx.workspaceId()).param("ids", new SqlArrayValue("uuid", ids.toArray()))
                        .query(Integer.class).single();
                if (count != ids.size()) {
                    return error(404, "skill not found");
                }
            } catch (DataAccessException e) {
                return error(404, "skill not found");
            }
            if (agent.runtime() != null && qoder(ctx, agent)) {
                return error(400, "Qoder agents take skills, tools, credentials and model from the Qoder Agent; remove them from this agent");
            }
        }
        try {
            var failure = tx.execute(status -> {
                boolean clearing = replace;
                try {
                    if (replace) {
                        jdbc.sql(CLEAR).param("agent", agent.id()).update();
                        clearing = false;
                    }
                    for (UUID id : ids) {
                        jdbc.sql(ADD).param("agent", agent.id()).param("skill", id).update();
                    }
                    return null;
                } catch (DataAccessException e) {
                    status.setRollbackOnly();
                    return error(500, clearing ? "failed to clear agent skills" : "failed to add agent skill");
                }
            });
            if (failure != null) {
                return failure;
            }
        } catch (TransactionException e) {
            return error(500, e instanceof org.springframework.transaction.CannotCreateTransactionException
                    ? "failed to start transaction" : "failed to commit");
        }
        return summary(request, ctx, agent, true);
    }

    private boolean qoder(ReadContext ctx, Agent agent) {
        try {
            return jdbc.sql(RUNTIME).param("runtime", agent.runtime()).param("workspace", ctx.workspaceId())
                    .query((rs, row) -> "qoder_cloud".equals(rs.getString("provider"))).optional().orElse(false);
        } catch (DataAccessException ignored) {
            return false;
        }
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/{skillId}/enabled")
    ResponseEntity<?> enabled(HttpServletRequest request, @PathVariable String id, @PathVariable String skillId) {
        return access.handle(request, id, true, (ctx, agent) -> {
            UUID skill = ReadContext.parseId(skillId);
            if (skill == null) {
                return error(400, "invalid skill_id");
            }
            Toggle body;
            try {
                body = RequestJson.read(request, Toggle.class);
            } catch (IOException e) {
                return error(400, "enabled is required");
            }
            if (body == null || body.enabled() == null) {
                return error(400, "enabled is required");
            }
            try {
                if (jdbc.sql(SET).param("agent", agent.id()).param("skill", skill).param("enabled", body.enabled())
                        .update() == 0) {
                    return error(404, "agent skill not found");
                }
            } catch (DataAccessException e) {
                return error(500, "failed to update agent skill");
            }
            return summary(request, ctx, agent, true);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{skillId}")
    ResponseEntity<?> remove(HttpServletRequest request, @PathVariable String id, @PathVariable String skillId) {
        return access.handle(request, id, true, (ctx, agent) -> {
            UUID skill = ReadContext.parseId(skillId);
            if (skill == null) {
                return error(400, "invalid skill_id");
            }
            try {
                jdbc.sql(REMOVE).param("agent", agent.id()).param("skill", skill).update();
            } catch (DataAccessException e) {
                return error(500, "failed to remove agent skill");
            }
            return summary(request, ctx, agent, true);
        });
    }

    private ResponseEntity<?> summary(HttpServletRequest request, ReadContext ctx, Agent agent, boolean notify) {
        try {
            var skills = jdbc.sql(READ).param("workspace", ctx.workspaceId()).param("agent", agent.id())
                    .query((rs, i) -> library.summary(rs).put("enabled", rs.getBoolean("enabled"))).list();
            if (notify) {
                publish(events, request, ctx, Map.of("agent_id", agent.id(), "skills", skills));
            }
            return ResponseEntity.ok(skills);
        } catch (DataAccessException e) {
            return error(500, "failed to list agent skills");
        }
    }

    static void publish(ApplicationEventPublisher events, HttpServletRequest request, ReadContext ctx, Map<String, Object> payload) {
        var task = TaskActor.from(request);
        WorkspaceEvent.publish(events, new WorkspaceEvent("agent:status", ctx.workspaceId(),
                task == null ? "member" : "agent", task == null ? ctx.userId() : task.agentId(), payload, null));
    }
}
