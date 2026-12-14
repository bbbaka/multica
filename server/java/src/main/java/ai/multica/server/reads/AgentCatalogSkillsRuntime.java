package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.AgentCatalogAccess.Agent;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Conditional;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Conditional(AgentCatalogController.Unsealed.class)
class AgentCatalogSkillsRuntime {
    private static final SqlcQueries AGENTS = SqlcQueries.load("agent.sql");
    private static final String LOCK = AgentCatalogProjection.select(AGENTS.statement("GetAgentForUpdate", "id"))
            .replace("FOR UPDATE", "AND workspace_id = :workspace AND kind = 'user' FOR UPDATE");
    private static final String UPDATE = AGENTS.statement("UpdateAgentDisabledRuntimeSkills", "id", "skills")
            .replace("= :skills,", "= :skills::jsonb,").replace("RETURNING *", "RETURNING id");
    private static final String MOVED = "agent is no longer assigned to this runtime";
    private final AgentCatalogAccess access;
    private final AgentCatalogProjection projection;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ApplicationEventPublisher events;

    AgentCatalogSkillsRuntime(AgentCatalogAccess access, AgentCatalogProjection projection, JdbcClient jdbc,
                              PlatformTransactionManager transactions, ApplicationEventPublisher events) {
        this.access = access;
        this.projection = projection;
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactions);
        this.events = events;
    }

    private record Toggle(String runtimeId, String root, String key, String name, String plugin, Boolean enabled) {}
    private record RuntimeInfo(String mode, String provider) {}
    private record Identity(String runtime, String provider, String root, String key, String plugin) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/api/agents/{id}/runtime-skills/enabled")
    ResponseEntity<?> toggle(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, true, (ctx, agent) -> change(request, ctx, agent));
    }

    private ResponseEntity<?> change(HttpServletRequest request, ReadContext ctx, Agent agent) {
        Toggle body;
        try {
            body = RequestJson.read(request, Toggle.class);
        } catch (IOException e) {
            body = null;
        }
        if (body == null || body.enabled() == null) {
            return error(400, "runtime_id, root, key, and enabled are required");
        }
        UUID runtime = ReadContext.parseId(body.runtimeId());
        if (runtime == null) {
            return error(400, "invalid runtime_id");
        }
        if (!runtime.equals(agent.runtime())) {
            return error(409, MOVED);
        }
        RuntimeInfo info;
        try {
            info = jdbc.sql(AgentCatalogSkills.RUNTIME).param("runtime", runtime).param("workspace", ctx.workspaceId())
                    .query((rs, row) -> new RuntimeInfo(rs.getString("runtime_mode"), rs.getString("provider")))
                    .optional().orElse(null);
        } catch (DataAccessException e) {
            info = null;
        }
        if (info == null) {
            return error(404, "runtime not found");
        }
        if (!"local".equals(info.mode()) || !("codex".equals(info.provider()) || "claude".equals(info.provider()))) {
            return error(400, "runtime skill controls are only supported for codex and claude");
        }
        String root = trim(body.root());
        String key = clean(trim(body.key()));
        String plugin = "plugin".equals(root) ? trim(body.plugin()) : "";
        boolean valid = "provider".equals(root) || "universal".equals(root)
                || ("plugin".equals(root) && !plugin.isEmpty() && "claude".equals(info.provider()));
        if (key == null || !valid) {
            return error(400, "invalid runtime skill identity");
        }
        String name = trim(body.name());
        if (name.getBytes(StandardCharsets.UTF_8).length > 512) {
            return error(400, "invalid runtime skill name");
        }
        var identity = new Identity(body.runtimeId(), info.provider(), root, key, plugin);
        return save(request, ctx, agent, identity, name, body.enabled());
    }

    private ResponseEntity<?> save(HttpServletRequest request, ReadContext ctx, Agent agent,
                                   Identity identity, String name, boolean enabled) {
        ObjectNode updated;
        try {
            updated = tx.execute(status -> {
                // Lock only the agent. Two machines may otherwise overwrite unrelated overrides.
                var row = jdbc.sql(LOCK).param("id", agent.id()).param("workspace", ctx.workspaceId())
                        .query((rs, i) -> projection.project(rs, AgentCatalogProjection.Viewer.broadcast())).single();
                if (!agent.runtime().toString().equals(row.path("runtime_id").asText())) {
                    return null;
                }
                var skills = row.withArray("disabled_runtime_skills");
                modify(skills, identity, name, enabled);
                jdbc.sql(UPDATE).param("skills", skills.toString()).param("id", agent.id()).query(UUID.class).single();
                return row;
            });
        } catch (CannotCreateTransactionException e) {
            return error(500, "failed to begin transaction");
        } catch (TransactionException e) {
            return error(500, "failed to commit");
        } catch (org.springframework.dao.IncorrectResultSizeDataAccessException e) {
            return error(500, "failed to load agent");
        } catch (DataAccessException e) {
            return error(500, "failed to update runtime skill");
        }
        if (updated == null) {
            return error(409, MOVED);
        }
        var agents = Map.of(agent.id(), updated);
        try {
            projection.targets(agents);
        } catch (DataAccessException ignored) {
            // The settings are committed. A missing enrichment must not turn success into a retry.
        }
        try {
            projection.skills(ctx.workspaceId(), agents, agent.id());
        } catch (DataAccessException ignored) {
            // The next catalog read will reload bindings.
        }
        AgentCatalogSkills.publish(events, request, ctx, Map.of("agent", updated));
        return ResponseEntity.noContent().build();
    }

    private static void modify(ArrayNode skills, Identity target, String name, boolean enabled) {
        for (int index = skills.size() - 1; index >= 0; index--) {
            var skill = skills.get(index);
            if (target.equals(new Identity(skill.path("runtime_id").asText(), skill.path("provider").asText(),
                    skill.path("root").asText(), skill.path("key").asText(), skill.path("plugin").asText("")))) {
                skills.remove(index);
            }
        }
        if (!enabled) {
            var entry = skills.addObject().put("runtime_id", target.runtime()).put("provider", target.provider())
                    .put("root", target.root()).put("key", target.key());
            if (!name.isEmpty()) {
                entry.put("name", name);
            }
            if (!target.plugin().isEmpty()) {
                entry.put("plugin", target.plugin());
            }
        }
    }

    private static String trim(String raw) {
        return raw == null ? "" : raw.strip();
    }

    // The key belongs to the remote runtime. Normalize it lexically without touching the server filesystem.
    private static String clean(String raw) {
        if (raw.isEmpty() || raw.startsWith("/") || raw.getBytes(StandardCharsets.UTF_8).length > 512) {
            return null;
        }
        var parts = new ArrayDeque<String>();
        for (String part : raw.split("/")) {
            if ("..".equals(part)) {
                if (parts.pollLast() == null) {
                    return null;
                }
            } else if (!part.isEmpty() && !".".equals(part)) {
                parts.addLast(part);
            }
        }
        return parts.isEmpty() ? null : String.join("/", parts);
    }
}
