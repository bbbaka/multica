package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import com.fasterxml.jackson.databind.node.TextNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Conditional;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/agents")
@Conditional(AgentCatalogController.Unsealed.class)
class AgentEnvironmentController {
    private static final Pattern VARIABLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final String MACHINE = "agents may not access env management endpoints";
    private final AgentCatalogAccess access;
    private final WorkspaceAccess workspace;
    private final AgentEnvironment environment;

    AgentEnvironmentController(AgentCatalogAccess access, WorkspaceAccess workspace, AgentEnvironment environment) {
        this.access = access;
        this.workspace = workspace;
        this.environment = environment;
    }

    private record Update(Map<String, String> customEnv) {}
    private record Batch(List<String> agentIds, Map<String, String> set, List<String> unset, boolean dryRun) {}

    @TaskPermission
    @GetMapping("/{id}/env")
    ResponseEntity<?> reveal(HttpServletRequest request, @PathVariable String id) {
        return single(request, id, true);
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/{id}/env")
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id) {
        return single(request, id, false);
    }

    private ResponseEntity<?> single(HttpServletRequest request, String id, boolean read) {
        return access.handle(request, id, false, (ctx, agent) -> {
            if (TaskActor.from(request) != null) {
                return error(403, MACHINE);
            }
            if (!AgentCatalogAccess.manager(ctx) && !ctx.userId().equals(agent.owner())) {
                return error(403, "only the agent owner or a workspace owner/admin can manage this agent's env");
            }
            if (read) {
                return environment.reveal(ctx, agent.id());
            }
            Update body;
            try {
                body = RequestJson.read(request, Update.class);
            } catch (IOException e) {
                return error(400, "invalid request body");
            }
            return environment.replace(ctx, agent.id(), body == null || body.customEnv() == null ? Map.of() : body.customEnv());
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/env/batch")
    ResponseEntity<?> batch(HttpServletRequest request) {
        var user = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspace.handle(request, user, "agent-catalog-detail", "", ctx -> apply(request, ctx));
    }

    private ResponseEntity<?> apply(HttpServletRequest request, ReadContext ctx) {
        if (TaskActor.from(request) != null) {
            return error(403, MACHINE);
        }
        Batch body;
        try {
            body = RequestJson.read(request, Batch.class);
        } catch (IOException e) {
            return error(400, "invalid request body");
        }
        if (body == null || body.agentIds() == null || body.agentIds().isEmpty()) {
            return error(400, "agent_ids is required");
        }
        var unique = new LinkedHashSet<>(body.agentIds());
        if (unique.size() > 200) {
            return error(400, "at most 200 agents per request");
        }
        Map<String, String> set = body.set() == null ? Map.of() : body.set();
        var unset = new LinkedHashSet<String>();
        if (body.unset() != null) {
            body.unset().forEach(key -> unset.add(key == null ? "" : key));
        }
        if (set.isEmpty() && unset.isEmpty()) {
            return error(400, "set or unset is required");
        }
        if (set.size() + unset.size() > 100) {
            return error(400, "at most 100 keys per request");
        }
        for (var entry : set.entrySet()) {
            if (!VARIABLE.matcher(entry.getKey()).matches()) {
                return error(400, "invalid variable name " + TextNode.valueOf(entry.getKey()));
            }
            if ("****".equals(entry.getValue())) {
                return error(400, "\"****\" is a reserved placeholder, not a value");
            }
        }
        for (String key : unset) {
            if (!VARIABLE.matcher(key).matches()) {
                return error(400, "invalid variable name " + TextNode.valueOf(key));
            }
            if (set.containsKey(key)) {
                return error(400, TextNode.valueOf(key) + " is both set and unset");
            }
        }
        var ids = new ArrayList<UUID>();
        for (var raw : unique) {
            UUID id = ReadContext.parseId(raw);
            if (id == null) {
                return error(400, "invalid agent id");
            }
            ids.add(id);
        }
        var results = new ArrayList<AgentEnvironment.Result>();
        for (UUID id : ids) {
            results.add(environment.apply(ctx, id, set, unset, body.dryRun()));
        }
        return ResponseEntity.ok(Map.of("dry_run", body.dryRun(), "results", results));
    }
}
