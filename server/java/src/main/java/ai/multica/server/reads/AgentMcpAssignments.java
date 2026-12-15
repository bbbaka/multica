package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.crypto.AgentSecretCodec;
import ai.multica.server.crypto.DataKeyException;
import ai.multica.server.reads.AgentCatalogAccess.Agent;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Locale;
import java.util.UUID;
import java.util.function.BiFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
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
@RequestMapping("/api/agents/{id}/mcp-servers")
class AgentMcpAssignments {
    private static final Logger LOG = LoggerFactory.getLogger(AgentMcpAssignments.class);
    private static final SqlcQueries MCP = SqlcQueries.load("workspace_mcp.sql");
    private static final String LIST = MCP.statement("ListAgentMcpServers", "agent")
            .replace("WHERE ams.agent_id", "WHERE s.workspace_id = :workspace AND ams.agent_id");
    private static final String WORKSPACE = SqlcQueries.load("workspace.sql")
            .statement("LockWorkspaceForChatSessionCreate", "workspace");
    private static final String SERVER = MCP.statement("LockWorkspaceMcpServerForShare", "server", "workspace");
    private static final String ADD = MCP.statement("AddAgentMcpServer", "agent", "server");
    private static final String ENABLE = MCP.statement("SetAgentMcpServerEnabled", "agent", "server", "enabled");
    private static final String REMOVE = MCP.statement("RemoveAgentMcpServer", "agent", "server");
    private final AgentCatalogAccess access;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final AgentSecretCodec secrets;

    @Autowired
    AgentMcpAssignments(AgentCatalogAccess access, JdbcClient jdbc, PlatformTransactionManager transactions,
                        AgentSecretCodec secrets) {
        this.access = access;
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactions);
        this.secrets = secrets == null ? AgentSecretCodec.unconfigured() : secrets;
    }

    private record Entry(String type, JsonNode command, JsonNode url) {}
    private record Server(UUID id, UUID workspaceId, String name, String transport, boolean enabled,
                          String createdAt, String updatedAt) {}
    private record Add(String serverId) {}
    private record Toggle(Boolean enabled) {}

    // The inventory must not return the server configuration. An explicit transport,
    // even one unknown to older clients, always wins over command or URL inference.
    static String transport(String config) {
        if (config == null) {
            return "unknown";
        }
        try {
            Entry entry = RequestJson.reader(Entry.class).readValue(config);
            if (entry != null) {
                String declared = entry.type() == null ? "" : entry.type().strip().toLowerCase(Locale.ROOT);
                return switch (declared) {
                    case "local", "stdio" -> "stdio";
                    case "remote", "http", "streamable-http" -> "http";
                    case "" -> entry.command() != null ? "stdio" : entry.url() != null ? "http" : "unknown";
                    default -> declared;
                };
            }
        } catch (IOException ignored) {
            // Malformed entries have no known transport.
        }
        return "unknown";
    }

    static String transport(AgentSecretCodec secrets, UUID workspaceId, UUID serverId, String plain, byte[] sealed) {
        String config;
        try {
            config = (secrets == null ? AgentSecretCodec.unconfigured() : secrets)
                    .readString(AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG, workspaceId, plain, sealed);
        } catch (DataKeyException e) {
            LOG.error("agent secret: cannot open sealed value field={} row_id={} error={}",
                    AgentSecretCodec.FIELD_WORKSPACE_MCP_SERVER_CONFIG, serverId, e.getMessage());
            return "unknown";
        }
        return transport(config);
    }

    @TaskPermission
    @GetMapping
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, false, this::servers);
    }

    private ResponseEntity<?> servers(ReadContext ctx, Agent agent) {
        try {
            return ResponseEntity.ok(jdbc.sql(LIST).param("agent", agent.id()).param("workspace", ctx.workspaceId())
                    .query((rs, row) -> {
                        UUID serverId = rs.getObject("id", UUID.class);
                        String transport = transport(secrets, ctx.workspaceId(), serverId,
                                rs.getString("config"), rs.getBytes("config_sealed"));
                        return new Server(serverId, ctx.workspaceId(), rs.getString("name"), transport,
                                rs.getBoolean("enabled"), ReadContext.timestamp(rs.getTimestamp("created_at")),
                                ReadContext.timestamp(rs.getTimestamp("updated_at")));
                    }).list());
        } catch (DataAccessException e) {
            return error(500, "failed to list the agent's MCP servers");
        }
    }

    private ResponseEntity<?> write(HttpServletRequest request, String id,
                                    BiFunction<ReadContext, Agent, ResponseEntity<?>> action) {
        return access.handle(request, id, false, (ctx, agent) -> {
            if (TaskActor.from(request) != null) {
                return error(403, "agents cannot modify MCP server assignments");
            }
            if (!AgentCatalogAccess.manager(ctx) && !ctx.userId().equals(agent.owner())) {
                return error(403, "insufficient permissions");
            }
            return action.apply(ctx, agent);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping
    ResponseEntity<?> add(HttpServletRequest request, @PathVariable String id) {
        return write(request, id, (ctx, agent) -> {
            Add body;
            try {
                body = RequestJson.read(request, Add.class);
            } catch (IOException e) {
                return error(400, "invalid request body");
            }
            var server = ReadContext.parseId(body == null || body.serverId() == null ? null : body.serverId().strip());
            if (server == null) {
                return error(400, "invalid server_id");
            }
            try {
                var failure = tx.execute(status -> {
                    // Take the workspace key-share lock before the MCP row share lock.
                    if (jdbc.sql(WORKSPACE).param("workspace", ctx.workspaceId()).query(UUID.class).optional().isEmpty()) {
                        return error(404, "workspace not found");
                    }
                    if (jdbc.sql(SERVER).param("workspace", ctx.workspaceId()).param("server", server)
                            .query(UUID.class).optional().isEmpty()) {
                        return error(404, "MCP server not found in this workspace");
                    }
                    jdbc.sql(ADD).param("agent", agent.id()).param("server", server).update();
                    return null;
                });
                if (failure != null) {
                    return failure;
                }
            } catch (DataAccessException | TransactionException e) {
                return error(500, "failed to add the MCP server");
            }
            return servers(ctx, agent);
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/{serverId}/enabled")
    ResponseEntity<?> enable(HttpServletRequest request, @PathVariable String id, @PathVariable String serverId) {
        return write(request, id, (ctx, agent) -> change(ctx, agent, serverId, request));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/{serverId}")
    ResponseEntity<?> remove(HttpServletRequest request, @PathVariable String id, @PathVariable String serverId) {
        return write(request, id, (ctx, agent) -> change(ctx, agent, serverId, null));
    }

    private ResponseEntity<?> change(ReadContext ctx, Agent agent, String raw, HttpServletRequest toggle) {
        UUID server = ReadContext.parseId(raw);
        if (server == null) {
            return error(400, "invalid server id");
        }
        var query = jdbc.sql(toggle == null ? REMOVE : ENABLE).param("agent", agent.id()).param("server", server);
        if (toggle != null) {
            Toggle body;
            try {
                body = RequestJson.read(toggle, Toggle.class);
            } catch (IOException e) {
                return error(400, "invalid request body");
            }
            if (body == null || body.enabled() == null) {
                return error(400, "enabled is required");
            }
            query.param("enabled", body.enabled());
        }
        try {
            if (query.update() == 0) {
                return error(404, "this MCP server is not assigned to the agent");
            }
        } catch (DataAccessException e) {
            return error(500, toggle == null ? "failed to remove the MCP server" : "failed to update the MCP server");
        }
        return servers(ctx, agent);
    }
}
