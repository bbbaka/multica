package ai.multica.server.reads;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class QuickActions {
    private static final SqlcQueries SQL = SqlcQueries.load("quick_action.sql");
    private static final String LIST = SQL.statement("ListQuickActions");
    private static final String GET = SQL.statement("GetQuickAction", "id", "workspace_id").replaceFirst(";$", "");
    private static final String COUNT = SQL.statement("CountActiveQuickActions", "workspace_id");
    private static final String CREATE = SQL.statement("CreateQuickAction");
    private static final String UPDATE = SQL.statement("UpdateQuickAction", "id", "workspace_id");
    private static final String DELETE = SQL.statement("DeleteQuickAction", "id", "workspace_id");
    private static final Pattern TEMPLATE = Pattern.compile("\\{\\{[^}]*}}");
    private static final Pattern MENTION = Pattern.compile("mention://(agent|squad|member|all)/");
    private static final String TARGETS = """
            SELECT a.id, 'agent' AS kind, a.name, a.id AS agent_id, a.owner_id, a.permission_mode
            FROM agent a WHERE a.workspace_id = :workspace AND a.archived_at IS NULL
              AND (NOT :catalog OR a.kind = 'user')
            UNION ALL
            SELECT s.id, 'squad', s.name, a.id, a.owner_id, a.permission_mode
            FROM squad s JOIN agent a ON a.id = s.leader_id AND a.workspace_id = s.workspace_id
            WHERE s.workspace_id = :workspace AND s.archived_at IS NULL AND a.archived_at IS NULL
              AND (NOT :catalog OR a.kind = 'user')
            """;
    private static final String RESOLVE = """
            SELECT t.id, t.kind, t.name, t.owner_id,
                (t.permission_mode = 'public_to' AND EXISTS (
                    SELECT 1 FROM agent_invocation_target i WHERE i.agent_id = t.agent_id AND i.target_type = 'workspace'
                )) AS broad,
                (t.permission_mode = 'public_to' AND EXISTS (
                    SELECT 1 FROM agent_invocation_target i WHERE i.agent_id = t.agent_id
                      AND i.target_type = 'member' AND i.target_id = :viewer
                )) AS allowed
            FROM (
            """ + TARGETS + ") t";
    private final JdbcClient jdbc;

    QuickActions(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    static class Failure extends RuntimeException {
        final int status;

        Failure(int status, String message) {
            super(message);
            this.status = status;
        }

        Failure(String message) {
            this(400, message);
        }
    }

    record Input(String name, String description, String assigneeType, String assigneeId,
                 String prompt, String visibility, String status) {}
    record Action(UUID id, UUID workspaceId, String name, String description, String assigneeType, String assigneeId,
                  String prompt, String visibility, String status, String lastUsedAt, long useCount, UUID createdById,
                  String createdAt, String updatedAt) {}
    record Item(@JsonUnwrapped Action action, @JsonInclude(JsonInclude.Include.NON_EMPTY) String targetName,
                boolean targetPublic, boolean targetMissing) {}
    private record Binding(String type, UUID id) {}
    private record Target(Binding binding, String name, UUID owner, boolean broad, boolean allowed) {}
    private static final Target UNBOUND = new Target(new Binding("", null), "", null, true, true);

    private static Action row(ResultSet rs, int index) throws SQLException {
        return new Action(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                rs.getString("name"), rs.getString("description"), rs.getString("assignee_type"),
                Objects.toString(rs.getString("assignee_id"), ""), rs.getString("prompt"), rs.getString("visibility"),
                rs.getString("status"), ReadContext.timestamp(rs.getTimestamp("last_used_at")), rs.getLong("use_count"),
                rs.getObject("created_by_id", UUID.class), ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")));
    }

    private static Target target(ResultSet rs, int index) throws SQLException {
        return new Target(new Binding(rs.getString("kind"), rs.getObject("id", UUID.class)), rs.getString("name"),
                rs.getObject("owner_id", UUID.class), rs.getBoolean("broad"), rs.getBoolean("allowed"));
    }

    private Target resolve(UUID workspace, Binding binding, UUID viewer) {
        if (binding.type().isEmpty()) return UNBOUND;
        return jdbc.sql(RESOLVE + " WHERE t.id = :target AND t.kind = :type").param("workspace", workspace)
                .param("catalog", false).param("viewer", viewer).param("target", binding.id()).param("type", binding.type())
                .query(QuickActions::target).optional().orElse(null);
    }

    private static Item project(Action action, Target target) {
        return new Item(action, target == null ? "" : target.name(), target != null && target.broad(), target == null);
    }

    List<Item> list(ReadContext ctx, UUID viewer, boolean archived) {
        var actions = jdbc.sql(LIST).param("workspace_id", ctx.workspaceId()).param("viewer_id", viewer)
                .param("include_archived", archived).query(QuickActions::row).list();
        if (actions.isEmpty()) return List.of();
        var targets = new java.util.HashMap<Binding, Target>();
        targets.put(UNBOUND.binding(), UNBOUND);
        jdbc.sql(RESOLVE).param("workspace", ctx.workspaceId()).param("viewer", viewer).param("catalog", true)
                .query(QuickActions::target).list().forEach(t -> targets.put(t.binding(), t));
        return actions.stream().map(a -> project(a, targets.get(binding(a.assigneeType(), a.assigneeId())))).toList();
    }

    Action load(ReadContext ctx, String raw, UUID viewer, boolean lock) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) throw new Failure("invalid quick action id");
        return jdbc.sql(GET + (lock ? " FOR UPDATE" : "")).param("id", id).param("workspace_id", ctx.workspaceId())
                .query(QuickActions::row).optional().filter(a -> !a.visibility().equals("private") || a.createdById().equals(viewer))
                .orElseThrow(() -> new Failure(404, "quick action not found"));
    }

    private static String visibility(String value) {
        return switch (Objects.toString(value, "").strip()) {
            case "", "public" -> "public";
            case "private" -> "private";
            default -> throw new Failure("visibility must be \"public\" or \"private\"");
        };
    }

    private static String text(String value, String field, int limit) {
        String clean = Objects.toString(value, "").strip();
        if (clean.isEmpty() && !field.equals("description")) throw new Failure(field + " is required");
        if (clean.codePointCount(0, clean.length()) > limit) {
            throw new Failure(field + " must be at most " + limit + " characters");
        }
        return clean;
    }

    private static String prompt(String value) {
        var result = text(value, "prompt", 4000);
        var token = TEMPLATE.matcher(result);
        if (token.find()) throw new Failure("template variables are not supported yet; remove " + token.group()
                + " — the agent already reads this issue");
        if (MENTION.matcher(result).find()) throw new Failure("the prompt cannot @mention an agent, squad, or person; "
                + "a quick action reaches exactly the one target it is bound to (an issue link is fine)");
        return result;
    }

    private static Binding binding(String type, String raw) {
        if (type.isEmpty() && raw.isEmpty()) return UNBOUND.binding();
        if (!type.equals("squad") && !type.equals("agent")) throw new Failure("assignee_type must be \"agent\" or \"squad\"");
        if (raw.isBlank()) throw new Failure("assignee_id is required");
        UUID id = ReadContext.parseId(raw);
        if (id == null) throw new Failure("invalid assignee_id");
        return new Binding(type, id);
    }

    private Target validate(ReadContext ctx, Binding binding, String visibility) {
        var target = resolve(ctx.workspaceId(), binding, ctx.userId());
        if (target == null) throw new Failure("assignee not found in this workspace");
        if (visibility.equals("public") && !target.broad()) {
            throw new Failure("a public quick action must use an agent every workspace member can trigger; "
                    + "make the agent public or set this action to private");
        }
        return target;
    }

    private static void manage(ReadContext ctx, String visibility) {
        if ("public".equals(visibility) && !ctx.role().equals("owner") && !ctx.role().equals("admin")) {
            throw new Failure(403, "insufficient permissions");
        }
    }

    private void capacity(UUID workspace, boolean create) {
        if (jdbc.sql(COUNT).param("workspace_id", workspace).query(Long.class).single() >= 30) {
            throw new Failure("a workspace can have at most 30 active quick actions" + (create ? "; archive one first" : ""));
        }
    }

    Item create(ReadContext ctx, Input input) {
        String visibility = visibility(input.visibility());
        manage(ctx, visibility);
        String name = text(input.name(), "name", 32);
        var binding = binding(Objects.toString(input.assigneeType(), ""), Objects.toString(input.assigneeId(), ""));
        String prompt = prompt(input.prompt());
        String description = text(input.description(), "description", 200);
        var target = validate(ctx, binding, visibility);
        capacity(ctx.workspaceId(), true);
        var row = jdbc.sql(CREATE).param("workspace_id", ctx.workspaceId()).param("name", name)
                .param("assignee_type", binding.type()).param("assignee_id", binding.id())
                .param("description", description).param("prompt", prompt).param("visibility", visibility)
                .param("created_by_type", "member").param("created_by_id", ctx.userId()).query(QuickActions::row).single();
        return project(row, target);
    }

    Item update(ReadContext ctx, Action action, Input input) {
        String visibility = input.visibility() == null ? action.visibility() : visibility(input.visibility());
        manage(ctx, visibility);
        manage(ctx, action.visibility());
        String name = input.name() == null ? null : text(input.name(), "name", 32);
        String description = input.description() == null ? null : text(input.description(), "description", 200);
        var binding = binding(Objects.toString(input.assigneeType(), action.assigneeType()),
                Objects.toString(input.assigneeId(), action.assigneeId()));
        var target = validate(ctx, binding, visibility);
        String prompt = input.prompt() == null ? null : prompt(input.prompt());
        if (input.status() != null) {
            if (!input.status().equals("active") && !input.status().equals("archived")) {
                throw new Failure("status must be \"active\" or \"archived\"");
            }
            if (input.status().equals("active") && !action.status().equals("active")) capacity(ctx.workspaceId(), false);
        }
        var row = jdbc.sql(UPDATE).param("id", action.id()).param("workspace_id", ctx.workspaceId()).param("name", name)
                .param("description", description).param("assignee_type", binding.type()).param("assignee_id", binding.id())
                .param("prompt", prompt).param("visibility", visibility).param("status", input.status())
                .query(QuickActions::row).single();
        return project(row, target);
    }

    void delete(ReadContext ctx, Action action) {
        manage(ctx, action.visibility());
        jdbc.sql(DELETE).param("id", action.id()).param("workspace_id", ctx.workspaceId()).update();
    }

    ResponseEntity<?> render(ReadContext ctx, Action action, UUID originator) {
        var binding = binding(action.assigneeType(), action.assigneeId());
        var target = resolve(ctx.workspaceId(), binding, originator);
        if (target == null) return ResponseEntity.status(409).body(Map.of(
                "error", "the target is unavailable", "reason_code", "target_unavailable"));
        if (target == UNBOUND) return ResponseEntity.ok(Map.of("content", action.prompt()));
        if (!target.broad() && !target.allowed() && (originator == null || !originator.equals(target.owner()))) {
            return ResponseEntity.status(403).body(Map.of(
                    "error", "you don't have permission to use this target", "reason_code", "invocation_not_allowed"));
        }
        return ResponseEntity.ok(Map.of("content", "[@" + target.name() + "](mention://" + binding.type() + "/"
                + binding.id() + ")\n\n" + action.prompt()));
    }
}
