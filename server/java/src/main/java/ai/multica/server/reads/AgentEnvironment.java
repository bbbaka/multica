package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.crypto.DataKeyException;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class AgentEnvironment {
    private static final Logger LOG = LoggerFactory.getLogger(AgentEnvironment.class);
    private static final String READ = """
            SELECT id, name, owner_id, runtime_id, custom_env, custom_env_sealed
            FROM agent WHERE id = :id AND workspace_id = :workspace AND kind = 'user'
            """;
    private static final SqlcQueries AGENTS = SqlcQueries.load("agent.sql");
    private static final String UPDATE = AGENTS.statement("UpdateAgentCustomEnv", "id", "custom_env")
            .replace("WHERE id = :id", "WHERE id = :id AND workspace_id = :workspace")
            .replace("RETURNING *", "RETURNING id");
    private static final String PROJECT = AgentCatalogProjection.select(
            AGENTS.statement("GetAgentInWorkspace", "id", "workspace"));
    private static final String ACTIVITY = SqlcQueries.load("activity.sql")
            .statement("CreateActivity", "workspace", "issue", "actor_type", "actor_id", "action", "details")
            .replace("RETURNING *", "RETURNING id");
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final TransactionTemplate tx;
    private final AgentCatalogProjection projection;
    private final ApplicationEventPublisher events;
    private final AgentSecretCodec secrets;

    @Autowired
    AgentEnvironment(JdbcClient jdbc, ObjectMapper json, PlatformTransactionManager manager,
                     AgentCatalogProjection projection, ApplicationEventPublisher events,
                     AgentSecretCodec secrets) {
        this.jdbc = jdbc;
        this.json = json;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        this.projection = projection;
        this.events = events;
        this.secrets = secrets == null ? AgentSecretCodec.unconfigured() : secrets;
    }

    private static final class Denied extends RuntimeException {
        final int status;
        final String reason;

        Denied(int status, String message, String reason) {
            super(message);
            this.status = status;
            this.reason = reason;
        }
    }

    private record Row(UUID id, String name, UUID runtime, Map<String, String> env) {}

    private Row load(ReadContext ctx, UUID agent, boolean lock) {
        String sql = lock ? READ + " FOR UPDATE" : READ;
        return jdbc.sql(sql).param("id", agent).param("workspace", ctx.workspaceId()).query((rs, i) -> {
            if (!AgentCatalogAccess.manager(ctx) && !ctx.userId().equals(rs.getObject("owner_id", UUID.class))) {
                throw new Denied(403, "only the agent owner or a workspace owner/admin can manage this agent's env", "forbidden");
            }
            String rawEnv;
            try {
                rawEnv = secrets.readString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ctx.workspaceId(),
                        rs.getString("custom_env"), rs.getBytes("custom_env_sealed"));
            } catch (DataKeyException e) {
                LOG.error("agent secret: cannot open sealed value field={} row_id={} error={}",
                        AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, agent, e.getMessage());
                throw new Denied(500, "failed to read env", "error");
            }
            Map<String, String> env = new HashMap<>();
            if (rawEnv != null && !rawEnv.isBlank()) {
                try {
                    var values = json.readTree(rawEnv);
                    if (values != null && values.isObject()) {
                        var fields = values.fields();
                        while (fields.hasNext()) {
                            var field = fields.next();
                            if (!field.getValue().isTextual() && !field.getValue().isNull()) {
                                env.clear();
                                break;
                            }
                            env.put(field.getKey(), field.getValue().asText(""));
                        }
                    }
                } catch (JsonProcessingException invalid) {
                    throw new Denied(500, "failed to read env", "error");
                }
            }
            return new Row(agent, rs.getString("name"), rs.getObject("runtime_id", UUID.class), env);
        }).optional().orElseThrow(() -> new Denied(404, "agent not found", "not_found"));
    }

    private void audit(ReadContext ctx, Row row, boolean reveal, ObjectNode details) {
        details.put("agent_id", row.id().toString()).put("agent_name", row.name());
        try {
            jdbc.sql(ACTIVITY).param("workspace", ctx.workspaceId()).param("issue", null)
                    .param("actor_type", "member").param("actor_id", ctx.userId())
                    .param("action", reveal ? "agent_env_revealed" : "agent_env_updated")
                    .param("details", details.toString(), Types.OTHER).param("id", IssueAttributeEffects.newId())
                    .query(UUID.class).single();
        } catch (DataAccessException failure) {
            throw new Denied(500, reveal ? "audit log write failed; refusing to serve env without a recorded reveal"
                    : "audit log write failed; env update rolled back", "error");
        }
    }

    ResponseEntity<?> reveal(ReadContext ctx, UUID id) {
        try {
            var row = tx.execute(status -> {
                var agent = load(ctx, id, false);
                var details = json.createObjectNode().put("key_count", agent.env().size());
                details.set("revealed_keys", json.valueToTree(new TreeSet<>(agent.env().keySet())));
                audit(ctx, agent, true, details);
                return agent;
            });
            return ResponseEntity.ok(Map.of("agent_id", id, "custom_env", row.env()));
        } catch (Denied e) {
            return error(e.status, e.getMessage());
        } catch (DataAccessException | TransactionException e) {
            return error(500, "failed to read env");
        }
    }

    private record Plan(Map<String, String> env, List<String> added, List<String> changed,
                        List<String> removed, List<String> preserved) {
        boolean unchanged() {
            return added.isEmpty() && changed.isEmpty() && removed.isEmpty();
        }
    }

    private static Plan plan(Map<String, String> current, Map<String, String> set, Set<String> unset, boolean batch) {
        var next = batch ? new HashMap<>(current) : new HashMap<String, String>();
        var added = new ArrayList<String>();
        var changed = new ArrayList<String>();
        var removed = new ArrayList<String>();
        var preserved = new ArrayList<String>();
        for (var key : new TreeSet<>(set.keySet())) {
            String value = set.get(key) == null ? "" : set.get(key);
            if (!batch && "****".equals(value)) {
                if (current.containsKey(key)) {
                    next.put(key, current.get(key));
                    preserved.add(key);
                }
                continue;
            }
            if (!current.containsKey(key)) {
                added.add(key);
            } else if (batch || !value.equals(current.get(key))) {
                // A batch preview must not disclose whether a candidate matches the stored value.
                changed.add(key);
            }
            next.put(key, value);
        }
        for (var key : new TreeSet<>(current.keySet())) {
            if (batch ? unset.contains(key) : !set.containsKey(key)) {
                next.remove(key);
                removed.add(key);
            }
        }
        return new Plan(next, added, changed, removed, preserved);
    }

    private void validateRuntime(ReadContext ctx, Row row, Plan plan) {
        if (!plan.env().isEmpty() && row.runtime() != null && jdbc.sql(AgentCatalogSkills.RUNTIME)
                .param("workspace", ctx.workspaceId()).param("runtime", row.runtime())
                .query((rs, i) -> "qoder_cloud".equals(rs.getString("provider"))).optional().orElse(false)) {
            throw new Denied(400, "Qoder agents take skills, tools, credentials and model from the Qoder Agent; remove them from this agent",
                    "unsupported_runtime");
        }
    }

    private ObjectNode persist(ReadContext ctx, Row row, Plan plan, boolean batch) {
        AgentSecretCodec.Columns cols;
        try {
            cols = secrets.writeString(AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, ctx.workspaceId(),
                    json.valueToTree(plan.env()).toString(), "{}");
        } catch (DataKeyException e) {
            LOG.error("agent secret: cannot seal value field={} row_id={} error={}",
                    AgentSecretCodec.FIELD_AGENT_CUSTOM_ENV, row.id(), e.getMessage());
            throw new Denied(500, "failed to encrypt env", "error");
        }
        jdbc.sql(UPDATE).param("workspace", ctx.workspaceId()).param("id", row.id())
                .param("custom_env", cols.plainJson(), Types.OTHER)
                .param("custom_env_sealed", cols.sealed(), Types.BINARY).query(UUID.class).single();
        var details = json.createObjectNode();
        keys(details, "added_keys", plan.added(), batch);
        keys(details, "changed_keys", plan.changed(), batch);
        keys(details, "removed_keys", plan.removed(), batch);
        keys(details, "preserved_keys", plan.preserved(), batch);
        if (batch) {
            details.put("batch", true);
        }
        audit(ctx, row, false, details);
        return jdbc.sql(PROJECT).param("workspace", ctx.workspaceId()).param("id", row.id())
                .query((rs, i) -> projection.project(rs, AgentCatalogProjection.Viewer.broadcast())).single();
    }

    private void keys(ObjectNode details, String key, List<String> values, boolean batch) {
        // Single-agent audit records preserve Go's nil slices, batch records use arrays.
        details.set(key, json.valueToTree(!batch && values.isEmpty() ? null : values));
    }

    private void publish(ReadContext ctx, UUID id, ObjectNode agent) {
        projection.skills(ctx.workspaceId(), Map.of(id, agent), id);
        WorkspaceEvent.publish(events, ctx, "agent:status", Map.of("agent", agent), null);
    }

    private record Update(Plan plan, ObjectNode agent) {}

    ResponseEntity<?> replace(ReadContext ctx, UUID id, Map<String, String> input) {
        Update result;
        try {
            result = tx.execute(status -> {
                var row = load(ctx, id, true);
                var plan = plan(row.env(), input, Set.of(), false);
                validateRuntime(ctx, row, plan);
                return new Update(plan, persist(ctx, row, plan, false));
            });
        } catch (Denied e) {
            return error(e.status, e.getMessage());
        } catch (DataAccessException | TransactionException e) {
            return error(500, "failed to update env");
        }
        try {
            publish(ctx, id, result.agent());
        } catch (DataAccessException e) {
            return error(500, "failed to load agent skills");
        }
        return ResponseEntity.ok(Map.of("agent_id", id, "custom_env", result.plan().env()));
    }

    record Result(UUID agentId, String status, @JsonInclude(JsonInclude.Include.NON_NULL) String reason,
                  List<String> added, List<String> overwritten, List<String> removed) {
        static Result skipped(UUID id, String reason) {
            return new Result(id, "error".equals(reason) ? "failed" : "skipped", reason, List.of(), List.of(), List.of());
        }
    }

    Result apply(ReadContext ctx, UUID id, Map<String, String> set, Set<String> unset, boolean preview) {
        Update update;
        try {
            update = tx.execute(status -> {
                var row = load(ctx, id, !preview);
                var plan = plan(row.env(), set, unset, true);
                if (plan.unchanged()) {
                    return new Update(plan, null);
                }
                validateRuntime(ctx, row, plan);
                return new Update(plan, preview ? null : persist(ctx, row, plan, true));
            });
        } catch (Denied e) {
            return Result.skipped(id, e.reason);
        } catch (DataAccessException | TransactionException e) {
            return Result.skipped(id, "error");
        }
        if (update.agent() != null) {
            try {
                publish(ctx, id, update.agent());
            } catch (DataAccessException ignored) {
                // The environment and its audit row already committed independently of other agents.
            }
        }
        var plan = update.plan();
        return new Result(id, plan.unchanged() ? "unchanged" : "updated", null,
                plan.added(), plan.changed(), plan.removed());
    }
}
