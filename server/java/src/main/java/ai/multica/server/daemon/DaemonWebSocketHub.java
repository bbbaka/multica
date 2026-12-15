package ai.multica.server.daemon;

import ai.multica.server.daemon.DaemonAccessService.DaemonPrincipal;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.BatchClaimRequest;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.DaemonModels.HeartbeatResponse;
import ai.multica.server.daemon.DaemonModels.RuntimeLease;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.tasks.DaemonWakeupEvent;
import ai.multica.server.workspaces.DaemonWorkspacesChanged;
import ai.multica.server.ws.DaemonRelayFrame;
import ai.multica.server.ws.RealtimeMetrics;
import ai.multica.server.ws.ShardedRedisRealtimeRelay;
import ai.multica.server.ws.UlidGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/**
 * Live WebSocket hub for {@code GET /api/daemon/ws} handling pre-upgrade runtime lease validation,
 * bounded 16-frame outbound backpressure (evicting slow clients), 8-concurrency {@code tasks.claim}
 * RPC dispatch, {@code daemon:heartbeat} -> {@code daemon:heartbeat_ack}, and post-commit push
 * wakeups from {@link DaemonWakeupEvent}.
 */
@Component
public class DaemonWebSocketHub extends TextWebSocketHandler {
    private static final Logger LOG = LoggerFactory.getLogger(DaemonWebSocketHub.class);

    public static final String ATTR_CONNECTION_STATE = "multica.daemon.wsState";
    public static final int MAX_MESSAGE_BYTES = 64 * 1024;
    public static final int SEND_QUEUE_CAPACITY = 16;
    public static final int MAX_IN_FLIGHT_RPC = 8;
    public static final Duration MEMBERSHIP_RECHECK_INTERVAL = Duration.ofSeconds(60);
    public static final List<String> SERVER_CAPABILITIES = List.of("rpc-v1", "task-terminal-hint-v1");

    private static final SqlcQueries RUNTIME_SQL = SqlcQueries.load("runtime.sql");
    private static final String GET_HEARTBEAT_LEASES = RUNTIME_SQL.statement("GetAgentRuntimeHeartbeatLeases");
    private static final String POISON_FRAME = "__CLOSE__";

    private final JdbcClient jdbc;
    private final DaemonAccessService access;
    private final DaemonClaimAndLifecycleService claimService;
    private final RuntimeRedisStores stores;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;
    private final RealtimeMetrics metrics;
    private final ShardedRedisRealtimeRelay relay;
    private final LinkedHashSet<String> invalidations = new LinkedHashSet<>();

    private volatile HeartbeatProcessor heartbeatProcessor;

    private final Map<String, ClientConnection> connections = new ConcurrentHashMap<>();
    private final Map<UUID, Set<ClientConnection>> byRuntime = new ConcurrentHashMap<>();
    private final Map<UUID, Set<ClientConnection>> byWorkspace = new ConcurrentHashMap<>();
    private final Map<UUID, Set<ClientConnection>> byUser = new ConcurrentHashMap<>();

    @FunctionalInterface
    public interface HeartbeatProcessor {
        HeartbeatResponse process(
                UUID runtimeId,
                RuntimeLease lease,
                boolean supportsBatchImport,
                boolean supportsQueuedUpdate,
                Consumer<Instant> scheduled);
    }

    public DaemonWebSocketHub(
            JdbcClient jdbc,
            DaemonAccessService access,
            @Lazy DaemonClaimAndLifecycleService claimService,
            RuntimeRedisStores stores,
            ObjectMapper json, RealtimeMetrics metrics, ShardedRedisRealtimeRelay relay,
            ApplicationEventPublisher events) {
        this.events = events;
        this.relay = relay;
        this.metrics = metrics;
        this.jdbc = jdbc;
        this.access = access;
        this.claimService = claimService;
        this.stores = stores;
        this.json = json;
    }

    public void registerHeartbeatProcessor(HeartbeatProcessor processor) {
        this.heartbeatProcessor = processor;
    }

    public record WsHandshakeState(
            DaemonPrincipal principal,
            Map<UUID, RuntimeLease> runtimeLeases,
            Set<UUID> workspaceIds) {}

    /**
     * Validates query params and batch-authorizes every requested runtime lease in one DB round
     * trip BEFORE upgrading HTTP to WebSocket {@code 101 Switching Protocols}.
     */
    public WsHandshakeState prepareHandshake(HttpServletRequest request, DaemonPrincipal principal) {
        Set<UUID> runtimeIds = new LinkedHashSet<>();
        String single = request.getParameter("runtime_id");
        if (single != null && !single.isBlank()) {
            runtimeIds.add(DaemonAccessService.parseUuidOrBadRequest(single, "runtime_id"));
        }
        String multi = request.getParameter("runtime_ids");
        if (multi != null && !multi.isBlank()) {
            for (String part : multi.split(",")) {
                String trimmed = part.strip();
                if (!trimmed.isEmpty()) {
                    runtimeIds.add(DaemonAccessService.parseUuidOrBadRequest(trimmed, "runtime_id"));
                }
            }
        }

        if (runtimeIds.isEmpty() && principal.userId() == null) {
            throw new DaemonApiException(400, "runtime_ids or user identity required");
        }

        Map<UUID, RuntimeLease> leases = new LinkedHashMap<>();
        Set<UUID> workspaceIds = new LinkedHashSet<>();
        if (principal.daemonWorkspaceId() != null) {
            workspaceIds.add(principal.daemonWorkspaceId());
        }

        if (!runtimeIds.isEmpty()) {
            List<RuntimeLease> rows;
            try {
                rows = jdbc.sql(GET_HEARTBEAT_LEASES)
                        .param("ids", new SqlArrayValue("uuid", runtimeIds.toArray()))
                        .query((rs, i) -> RuntimeLease.fromResultSet(rs))
                        .list();
            } catch (DataAccessException e) {
                throw new DaemonApiException(500, "failed to load runtime");
            }
            if (rows.size() != runtimeIds.size()) {
                throw new DaemonApiException(404, "runtime not found");
            }
            for (RuntimeLease row : rows) {
                access.requireDaemonRuntimeAuthorized(principal, row.workspaceId(), row.daemonId(), row.ownerId());
                leases.put(row.id(), row);
                workspaceIds.add(row.workspaceId());
            }
        }

        return new WsHandshakeState(principal, leases, Set.copyOf(workspaceIds));
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        session.setTextMessageSizeLimit(MAX_MESSAGE_BYTES);
        WsHandshakeState hs = (WsHandshakeState) session.getAttributes().get(ATTR_CONNECTION_STATE);
        if (hs == null) {
            closeQuietly(session, CloseStatus.POLICY_VIOLATION);
            return;
        }
        ClientConnection client = new ClientConnection(session, hs);
        connections.put(session.getId(), client);
        metrics.recordDaemonConnect();
        for (UUID rtId : client.leases.keySet()) {
            byRuntime.computeIfAbsent(rtId, k -> new CopyOnWriteArraySet<>()).add(client);
        }
        for (UUID wsId : hs.workspaceIds()) {
            byWorkspace.computeIfAbsent(wsId, k -> new CopyOnWriteArraySet<>()).add(client);
        }
        if (hs.principal().userId() != null) {
            byUser.computeIfAbsent(hs.principal().userId(), k -> new CopyOnWriteArraySet<>()).add(client);
        }
        client.startWriter();
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        if (message.getPayloadLength() > MAX_MESSAGE_BYTES) {
            closeQuietly(session, CloseStatus.TOO_BIG_TO_PROCESS);
            return;
        }
        ClientConnection client = connections.get(session.getId());
        if (client == null || client.closed.get()) {
            return;
        }
        JsonNode root;
        try {
            root = json.readTree(message.getPayload());
        } catch (Exception e) {
            BusinessEvent.DAEMON_WS_MESSAGE_RECEIVED.record(events, "invalid");
            return;
        }
        if (root == null || !root.isObject()) {
            BusinessEvent.DAEMON_WS_MESSAGE_RECEIVED.record(events, "invalid");
            return;
        }
        String type = root.path("type").asText("");
        BusinessEvent.DAEMON_WS_MESSAGE_RECEIVED.record(events,
                type.startsWith("daemon:") ? type.substring("daemon:".length()) : type);
        JsonNode payload = root.path("payload");
        switch (type) {
            case "daemon:heartbeat" -> handleInboundHeartbeat(client, payload);
            case "daemon:rpc_request" -> handleInboundRpc(client, payload);
            default -> {
                // Unknown inbound event types are ignored cleanly.
            }
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        ClientConnection client = connections.remove(session.getId());
        if (client != null) {
            unregisterClient(client);
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        ClientConnection client = connections.remove(session.getId());
        if (client != null) {
            unregisterClient(client);
        }
        closeQuietly(session, CloseStatus.SERVER_ERROR);
    }

    @PreDestroy
    public void shutdown() {
        for (ClientConnection client : new ArrayList<>(connections.values())) {
            unregisterClient(client);
            closeQuietly(client.session, CloseStatus.GOING_AWAY);
        }
        connections.clear();
    }

    // =========================================================================
    // Inbound Frame Handlers
    // =========================================================================

    private void handleInboundHeartbeat(ClientConnection client, JsonNode payload) {
        String rawRuntimeId = payload.path("runtime_id").asText("");
        UUID runtimeId = ai.multica.server.reads.ReadContext.parseId(rawRuntimeId);
        if (runtimeId == null) {
            return;
        }
        RuntimeLease lease = client.leases.get(runtimeId);
        if (lease == null) {
            sendRuntimeGoneToClient(client, runtimeId);
            return;
        }
        Instant now = Instant.now();
        Instant lastVerified = client.membershipVerifiedAt.getOrDefault(lease.workspaceId(), Instant.EPOCH);
        if (Duration.between(lastVerified, now).compareTo(MEMBERSHIP_RECHECK_INTERVAL) >= 0) {
            if (!access.verifyDaemonWorkspaceAccess(client.principal, lease.workspaceId())) {
                detachRuntimeFromClient(client, runtimeId);
                sendRuntimeGoneToClient(client, runtimeId);
                return;
            }
            client.membershipVerifiedAt.put(lease.workspaceId(), now);
        }

        boolean supportsBatchImport = payload.path("supports_batch_import").asBoolean(false);
        boolean supportsQueuedUpdate = payload.path("supports_queued_update").asBoolean(false);

        Thread.ofVirtual().name("daemon-ws-hb").start(() -> {
            HeartbeatProcessor proc = this.heartbeatProcessor;
            if (proc == null) {
                return;
            }
            try {
                HeartbeatResponse ack = proc.process(runtimeId, lease, supportsBatchImport, supportsQueuedUpdate,
                        scheduled -> client.leases.computeIfPresent(runtimeId, (id, cur) ->
                                cur.lastSeenAt() != null && cur.lastSeenAt().isAfter(scheduled) ? cur
                                        : new RuntimeLease(cur.id(), cur.workspaceId(), cur.daemonId(),
                                                cur.ownerId(), "online", scheduled)));
                if (ack == null || Boolean.TRUE.equals(ack.runtime_gone())) {
                    detachRuntimeFromClient(client, runtimeId);
                    sendRuntimeGoneToClient(client, runtimeId);
                    return;
                }
                client.enqueueFrame(encodeFrame("daemon:heartbeat_ack", ack));
            } catch (Exception e) {
                LOG.debug("Daemon WS heartbeat failed for runtime {}: {}", runtimeId, e.getMessage());
            }
        });
    }

    private void handleInboundRpc(ClientConnection client, JsonNode payload) {
        String requestId = payload.path("request_id").asText("");
        String method = payload.path("method").asText("");
        JsonNode body = payload.path("body");

        if (!client.rpcSemaphore.tryAcquire()) {
            sendRpcResponse(client, requestId, 429, null, "too many in-flight rpc requests");
            return;
        }

        Thread.ofVirtual().name("daemon-ws-rpc").start(() -> {
            try {
                if (!"tasks.claim".equals(method)) {
                    sendRpcResponse(client, requestId, 404, null, "unknown rpc method: " + method);
                    return;
                }
                BatchClaimRequest claimReq;
                try {
                    claimReq = body == null || body.isMissingNode() || body.isNull()
                            ? null
                            : json.treeToValue(body, BatchClaimRequest.class);
                } catch (Exception e) {
                    sendRpcResponse(client, requestId, 400, null, "invalid request body");
                    return;
                }
                ObjectNode respBody = claimService.claimTasksByRuntime(client.principal, claimReq);
                sendRpcResponse(client, requestId, 200, respBody, "");
            } catch (DaemonApiException dae) {
                sendRpcResponse(client, requestId, dae.status(), null, dae.getMessage());
            } catch (Exception e) {
                LOG.warn("Daemon WS RPC '{}' failed: {}", method, e.getMessage());
                sendRpcResponse(client, requestId, 500, null, "internal server error");
            } finally {
                client.rpcSemaphore.release();
            }
        });
    }

    private void sendRpcResponse(
            ClientConnection client, String requestId, int status, JsonNode body, String error) {
        ObjectNode rpcPayload = json.createObjectNode();
        rpcPayload.put("request_id", requestId == null ? "" : requestId);
        rpcPayload.put("status", status);
        if (body != null && !body.isNull()) {
            rpcPayload.set("body", body);
        }
        rpcPayload.put("error", error == null ? "" : error);
        client.enqueueFrame(encodeFrame("daemon:rpc_response", rpcPayload));
    }

    // =========================================================================
    // Outbound Push Wakeups & Event Listeners
    // =========================================================================

    @EventListener
    public void onDaemonWakeup(DaemonWakeupEvent event) {
        if (event == null || event.kind() == null) return;
        switch (event.kind()) {
            case DaemonWakeupEvent.KIND_TASK_AVAILABLE, DaemonWakeupEvent.KIND_RUNTIME_MAY_HAVE_WORK -> {
                if (event.runtimeId() == null) return;
                stores.bumpClaimVersion(event.runtimeId());
                taskHint("daemon:task_available", event.runtimeId(), event.taskId());
            }
            case DaemonWakeupEvent.KIND_TASK_SUPPLEMENT_AVAILABLE ->
                    notifySupplementAvailable(event.runtimeId(), event.taskId());
            case DaemonWakeupEvent.KIND_TASK_TERMINAL -> {
                if (event.runtimeId() != null && event.taskId() != null) {
                    taskHint("daemon:task_terminal", event.runtimeId(), event.taskId());
                }
            }
            default -> {}
        }
    }

    private void taskHint(String type, UUID runtimeId, UUID taskId) {
        ObjectNode payload = json.createObjectNode().put("runtime_id", runtimeId.toString());
        if (taskId != null) payload.put("task_id", taskId.toString());
        notifyLocalAndRelay(type, taskId, payload);
    }

    public void notifySupplementAvailable(UUID runtimeId, UUID taskId) {
        if (taskId == null) return;
        stores.bumpSupplementGate(taskId);
        if (runtimeId != null) taskHint("daemon:task_supplement_available", runtimeId, taskId);
    }

    public void notifyPendingWork(UUID runtimeId, String kind) {
        if (runtimeId == null) return;
        ObjectNode payload = json.createObjectNode().put("runtime_id", runtimeId.toString());
        if (kind != null && !kind.isEmpty()) payload.put("kind", kind);
        notifyLocalAndRelay("daemon:pending_work", runtimeId, payload);
    }

    public void notifyRuntimeProfilesChanged(UUID workspaceId, UUID runtimeProfileId) {
        if (workspaceId == null) return;
        ObjectNode payload = json.createObjectNode().put("workspace_id", workspaceId.toString());
        if (runtimeProfileId != null) payload.put("runtime_profile_id", runtimeProfileId.toString());
        notifyLocalAndRelay("daemon:runtime_profiles_changed", workspaceId, payload);
    }

    @TransactionalEventListener(fallbackExecution = true)
    public void onWorkspacesChanged(DaemonWorkspacesChanged event) {
        UUID userId = event.userId();
        if (userId != null) notifyLocalAndRelay("daemon:workspaces_changed", userId, json.createObjectNode());
    }

    public void notifyRuntimeGone(UUID runtimeId) {
        if (runtimeId == null) return;
        notifyLocalAndRelay("daemon:heartbeat_ack", runtimeId, json.createObjectNode()
                .put("runtime_id", runtimeId.toString()).put("status", "runtime_gone").put("runtime_gone", true));
    }

    private void notifyLocalAndRelay(String type, UUID shardKey, ObjectNode payload) {
        String eventId = UlidGenerator.next();
        String scopeId = shardKey == null ? eventId : shardKey.toString();
        String frame = encodeFrame(type, payload);
        // A daemon can still wake immediately while the Redis writer is unavailable.
        deliver(type, payload, new DaemonRelayFrame(scopeId, eventId, frame));
        if (relay.supportsShardedRelay()) {
            boolean success = relay.publish(eventId, type, "daemon_runtime", scopeId, "", "", frame);
            metrics.recordDaemonRelay("daemon:heartbeat_ack".equals(type), success ? "published_total" : "publish_errors");
        }
    }

    @EventListener
    public void onDaemonRelay(DaemonRelayFrame frame) {
        JsonNode message;
        try {
            message = json.readTree(frame.payloadJson());
        } catch (IOException ignored) {
            message = json.nullNode();
        }
        String type = message.path("type").asText("");
        metrics.recordDaemonRelay("daemon:heartbeat_ack".equals(type), "received_total");
        deliver(type, message.path("payload"), frame);
    }

    private void deliver(String type, JsonNode payload, DaemonRelayFrame frame) {
        UUID runtimeId = ReadContext.parseId(payload.path("runtime_id").textValue());
        boolean gone = "daemon:heartbeat_ack".equals(type);
        Set<ClientConnection> targets = switch (type) {
            case "daemon:task_available", "daemon:pending_work" ->
                    runtimeId == null ? null : byRuntime.get(runtimeId);
            case "daemon:task_supplement_available", "daemon:task_terminal" ->
                    runtimeId == null || !payload.path("task_id").isTextual() || payload.path("task_id").asText().isEmpty()
                            ? null : byRuntime.get(runtimeId);
            case "daemon:runtime_profiles_changed" -> {
                UUID workspace = ReadContext.parseId(payload.path("workspace_id").textValue());
                yield workspace == null ? null : byWorkspace.get(workspace);
            }
            case "daemon:workspaces_changed" -> {
                UUID user = ReadContext.parseId(frame.scopeId());
                yield user == null ? null : byUser.get(user);
            }
            case "daemon:heartbeat_ack" -> runtimeId != null && "runtime_gone".equals(payload.path("status").textValue())
                    && payload.path("runtime_gone").isBoolean() && payload.path("runtime_gone").booleanValue()
                    ? byRuntime.remove(runtimeId) : null;
            default -> null;
        };
        boolean delivered = false;
        boolean duplicate = false;
        if (targets != null) {
            for (ClientConnection client : targets) {
                if (gone) client.leases.remove(runtimeId);
                if (client.markSeen(frame.eventId())) {
                    client.enqueueOrEvict(frame.payloadJson());
                    delivered |= !client.closed.get();
                } else duplicate = true;
            }
        }
        if (gone && frame.eventId() != null && !frame.eventId().isEmpty()) {
            // Invalidate newly registered connections even on a replay. Only a no-target
            // loopback counts as a duplicate, and a first miss cannot consume a later hit.
            synchronized (invalidations) {
                if (targets == null || targets.isEmpty()) duplicate |= invalidations.contains(frame.eventId());
                else if (invalidations.add(frame.eventId()) && invalidations.size() > 512) invalidations.removeFirst();
            }
        }
        if (delivered || !duplicate) {
            metrics.recordDaemonRelay(gone, delivered ? "delivered_hit_total" : "delivered_miss_total");
        }
    }

    private void sendRuntimeGoneToClient(ClientConnection client, UUID runtimeId) {
        HeartbeatResponse gone = new HeartbeatResponse(
                runtimeId.toString(),
                "runtime_gone",
                SERVER_CAPABILITIES,
                Boolean.TRUE,
                null,
                null,
                null,
                null,
                null);
        client.enqueueOrEvict(encodeFrame("daemon:heartbeat_ack", gone));
    }

    private void detachRuntimeFromClient(ClientConnection client, UUID runtimeId) {
        client.leases.remove(runtimeId);
        Set<ClientConnection> set = byRuntime.get(runtimeId);
        if (set != null) {
            set.remove(client);
        }
    }

    private String encodeFrame(String type, Object payload) {
        try {
            Map<String, Object> msg = new LinkedHashMap<>(2);
            msg.put("type", type);
            msg.put("payload", payload);
            return json.writeValueAsString(msg);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize daemon WS frame", e);
        }
    }

    private void unregisterClient(ClientConnection client) {
        if (!client.closed.compareAndSet(false, true)) {
            return;
        }
        connections.remove(client.session.getId());
        metrics.recordDaemonDisconnect();
        for (UUID rtId : client.initialRuntimeIds) {
            Set<ClientConnection> s = byRuntime.get(rtId);
            if (s != null) {
                s.remove(client);
            }
        }
        for (UUID wsId : client.workspaceIds) {
            Set<ClientConnection> s = byWorkspace.get(wsId);
            if (s != null) {
                s.remove(client);
            }
        }
        if (client.principal.userId() != null) {
            Set<ClientConnection> s = byUser.get(client.principal.userId());
            if (s != null) {
                s.remove(client);
            }
        }
        client.sendQueue.offer(POISON_FRAME);
    }

    private static void closeQuietly(WebSocketSession session, CloseStatus status) {
        try {
            if (session != null && session.isOpen()) {
                session.close(status);
            }
        } catch (IOException ignored) {
        }
    }

    private final class ClientConnection {
        final WebSocketSession session;
        final DaemonPrincipal principal;
        final Map<UUID, RuntimeLease> leases = new ConcurrentHashMap<>();
        final Set<UUID> initialRuntimeIds;
        final Set<UUID> workspaceIds;
        final Map<UUID, Instant> membershipVerifiedAt = new ConcurrentHashMap<>();
        final BlockingQueue<String> sendQueue = new ArrayBlockingQueue<>(SEND_QUEUE_CAPACITY + 2);
        final Semaphore rpcSemaphore = new Semaphore(MAX_IN_FLIGHT_RPC);
        final AtomicBoolean closed = new AtomicBoolean(false);
        private final LinkedHashSet<String> seen = new LinkedHashSet<>();

        synchronized boolean markSeen(String eventId) {
            if (eventId == null || eventId.isEmpty()) return true;
            if (!seen.add(eventId)) return false;
            if (seen.size() > 128) seen.removeFirst();
            return true;
        }

        ClientConnection(WebSocketSession session, WsHandshakeState hs) {
            this.session = session;
            this.principal = hs.principal();
            this.leases.putAll(hs.runtimeLeases());
            this.initialRuntimeIds = Set.copyOf(hs.runtimeLeases().keySet());
            this.workspaceIds = hs.workspaceIds();
            Instant now = Instant.now();
            for (UUID wsId : hs.workspaceIds()) {
                this.membershipVerifiedAt.put(wsId, now);
            }
        }

        void startWriter() {
            Thread.ofVirtual().name("daemon-ws-writer-" + session.getId()).start(() -> {
                try {
                    while (!closed.get() && session.isOpen()) {
                        String frame = sendQueue.poll(54, TimeUnit.SECONDS);
                        if (POISON_FRAME.equals(frame)) {
                            break;
                        }
                        if (frame == null) {
                            if (session.isOpen()) {
                                synchronized (session) {
                                    session.sendMessage(new org.springframework.web.socket.PingMessage());
                                }
                            }
                            continue;
                        }
                        synchronized (session) {
                            if (session.isOpen()) {
                                session.sendMessage(new TextMessage(frame));
                                metrics.recordDaemonMessage();
                            }
                        }
                    }
                } catch (Exception ignored) {
                } finally {
                    unregisterClient(this);
                    closeQuietly(session, CloseStatus.NORMAL);
                }
            });
        }

        void enqueueFrame(String frame) {
            if (closed.get() || frame == null) {
                return;
            }
            if (sendQueue.size() >= SEND_QUEUE_CAPACITY || !sendQueue.offer(frame)) {
                evictSlowClient();
            }
        }

        void enqueueOrEvict(String frame) {
            enqueueFrame(frame);
        }

        private void evictSlowClient() {
            metrics.recordDaemonEviction();
            unregisterClient(this);
            closeQuietly(session, CloseStatus.SESSION_NOT_RELIABLE);
        }
    }
}
