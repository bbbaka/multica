package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.crypto.DataKeyException;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashMap;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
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
@RequestMapping("/api/workspaces/{id}/mcp-servers")
class WorkspaceMcpServers {
    private static final Logger LOG = LoggerFactory.getLogger(WorkspaceMcpServers.class);
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]+");
    private static final SqlcQueries SQL = SqlcQueries.load("workspace_mcp.sql");
    private static final String FIELDS = """
            id, workspace_id, name, created_at, updated_at, config, config_sealed
            """;
    private static final String LIST = SQL.statement("ListWorkspaceMcpServers", "workspace")
            .replace("SELECT *", "SELECT " + FIELDS);
    private static final String COUNT = SQL.statement("CountWorkspaceMcpServerAgents", "workspace");
    private static final String WORKSPACE = SqlcQueries.load("workspace.sql")
            .statement("LockWorkspaceForChatSessionCreate", "workspace");
    private static final String CREATE = SQL.statement("CreateWorkspaceMcpServer", "workspace", "name", "config", "user")
            .replace("RETURNING *", "RETURNING " + FIELDS);
    private static final String UPDATE = SQL.statement("UpdateWorkspaceMcpServer", "id", "workspace")
            .replace("RETURNING *", "RETURNING " + FIELDS);
    private static final String LOCK = SQL.statement("LockWorkspaceMcpServerForUpdate", "id", "workspace");
    private static final String REMOVE = SQL.statement("DeleteWorkspaceMcpServer", "id", "workspace");
    private static final String SWEEP = SQL.statement("DeleteAgentMcpServersByServer", "id");
    private final WorkspaceAccess workspace;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final AgentSecretCodec secrets;

    @Autowired
    WorkspaceMcpServers(WorkspaceAccess workspace, JdbcClient jdbc, PlatformTransactionManager manager,
                        AgentSecretCodec secrets) {
        this.workspace = workspace;
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(manager);
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        this.secrets = secrets == null ? AgentSecretCodec.unconfigured() : secrets;
    }

    private record Server(UUID id, UUID workspaceId, String name, String transport,
                          @JsonInclude(JsonInclude.Include.NON_NULL) Long agentCount, String createdAt, String updatedAt) {}

    private Server project(ResultSet rs, Long count) throws SQLException {
        UUID serverId = rs.getObject("id", UUID.class);
        UUID workspaceId = rs.getObject("workspace_id", UUID.class);
        String transport = AgentMcpAssignments.transport(secrets, workspaceId, serverId,
                rs.getString("config"), rs.getBytes("config_sealed"));
        return new Server(serverId, workspaceId, rs.getString("name"), transport, count,
                ReadContext.timestamp(rs.getTimestamp("created_at")),
                ReadContext.timestamp(rs.getTimestamp("updated_at")));
    }

    @TaskPermission
    @GetMapping
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        return workspace.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "workspace-mcp", id, ctx -> {
            try {
                var counts = new HashMap<UUID, Long>();
                jdbc.sql(COUNT).param("workspace", ctx.workspaceId()).query(rs -> {
                    counts.put(rs.getObject("server_id", UUID.class), rs.getLong("agent_count"));
                });
                return ResponseEntity.ok(jdbc.sql(LIST).param("workspace", ctx.workspaceId())
                        .query((rs, i) -> project(rs, counts.getOrDefault(rs.getObject("id", UUID.class), 0L))).list());
            } catch (DataAccessException e) {
                return error(500, "failed to list workspace MCP servers");
            }
        });
    }

    private ResponseEntity<?> write(HttpServletRequest request, String id, Function<ReadContext, ResponseEntity<?>> action) {
        return workspace.handle(request, (UUID) request.getAttribute(SessionTokens.USER_ID), "workspace-mcp", id, ctx -> {
            if (!AgentCatalogAccess.manager(ctx)) {
                return error(403, "insufficient permissions");
            }
            if (TaskActor.from(request) != null) {
                return error(403, "only a person signed in to Multica can do this, not an agent run or machine token; "
                        + "ask the user to do it themselves in Multica");
            }
            return action.apply(ctx);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping
    ResponseEntity<?> create(HttpServletRequest request, @PathVariable String id) {
        return write(request, id, ctx -> save(request, ctx, null));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/{serverId}")
    ResponseEntity<?> update(HttpServletRequest request, @PathVariable String id, @PathVariable String serverId) {
        return write(request, id, ctx -> {
            UUID server = ReadContext.parseId(serverId);
            return server == null ? error(400, "invalid server id") : save(request, ctx, server);
        });
    }

    private ResponseEntity<?> save(HttpServletRequest request, ReadContext ctx, UUID server) {
        AgentSettingsInput body;
        try {
            body = AgentSettingsInput.read(request, "config");
        } catch (IOException e) {
            return error(400, "invalid request body");
        }
        boolean create = server == null;
        if (create && body.name().isEmpty()) {
            return error(400, "name is required");
        }
        if (!body.name().isEmpty() && !NAME.matcher(body.name()).matches()) {
            return error(400, "name may only contain letters, digits, hyphens, and underscores");
        }
        if (create || body.data() != null) {
            if (body.empty() && body.data() != null) {
                return error(400, "config must not be empty");
            }
            if (!body.object()) {
                return error(400, "config must be a JSON object");
            }
        }
        AgentSecretCodec.Columns cols = new AgentSecretCodec.Columns(null, null);
        if (create || body.data() != null) {
            try {
                cols = secrets.writeString(AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG,
                        ctx.workspaceId(), body.data(), null);
            } catch (DataKeyException e) {
                LOG.error("agent secret: cannot seal value field={} workspace_id={} error={}",
                        AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG, ctx.workspaceId(), e.getMessage());
                return error(500, create ? "failed to create the MCP server" : "failed to update the MCP server");
            }
        }
        var sealedCols = cols;
        try {
            return tx.execute(status -> {
                if (create && jdbc.sql(WORKSPACE).param("workspace", ctx.workspaceId())
                        .query(UUID.class).optional().isEmpty()) {
                    return error(404, "workspace not found");
                }
                var query = jdbc.sql(create ? CREATE : UPDATE).param("workspace", ctx.workspaceId())
                        .param("name", body.name().isEmpty() ? null : body.name())
                        .param("config", sealedCols.plainJson(), Types.OTHER)
                        .param("config_sealed", sealedCols.sealed(), Types.BINARY);
                if (create) {
                    query.param("user", ctx.userId());
                } else {
                    query.param("id", server).param("set_config", body.data() != null);
                }
                var row = query.query((rs, i) -> project(rs, null)).optional().orElse(null);
                return row == null ? error(404, "MCP server not found") : ResponseEntity.status(create ? 201 : 200).body(row);
            });
        } catch (DuplicateKeyException e) {
            return error(409, "an MCP server with this name already exists in the workspace");
        } catch (DataAccessException | TransactionException e) {
            return create ? error(500, "failed to create the MCP server") : error(500, "failed to update the MCP server");
        }
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{serverId}")
    ResponseEntity<?> delete(HttpServletRequest request, @PathVariable String id, @PathVariable String serverId) {
        return write(request, id, ctx -> {
            UUID server = ReadContext.parseId(serverId);
            if (server == null) {
                return error(400, "invalid server id");
            }
            try {
                return tx.execute(status -> {
                    // Assignment takes this row FOR SHARE before insertion. No binding can land after the sweep.
                    if (jdbc.sql(LOCK).param("workspace", ctx.workspaceId()).param("id", server)
                            .query(UUID.class).optional().isEmpty() || jdbc.sql(REMOVE)
                            .param("workspace", ctx.workspaceId()).param("id", server).update() == 0) {
                        return error(404, "MCP server not found");
                    }
                    jdbc.sql(SWEEP).param("id", server).update();
                    return ResponseEntity.noContent().build();
                });
            } catch (DataAccessException | TransactionException e) {
                return error(500, "failed to delete the MCP server");
            }
        });
    }
}
