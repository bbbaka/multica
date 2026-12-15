package ai.multica.server.ws;

import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.PongMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.AbstractWebSocketHandler;

/**
 * Scope-room WebSocket hub managing connected clients, Mode A (pre-upgrade) and Mode B
 * (post-upgrade first-frame) authentication, {@code ping}/{@code subscribe}/{@code unsubscribe}
 * frames, bounded replay history, 128-entry ULID deduplication, continuous DB membership
 * re-authorization, and {@code member:removed}/{@code account:deleted} eviction.
 */
@Component
public class ClientRealtimeHub extends AbstractWebSocketHandler implements DisposableBean {
    private static final Logger LOG = LoggerFactory.getLogger(ClientRealtimeHub.class);

    public static final String ATTR_WORKSPACE_ID = "multica.ws.workspaceId";
    public static final String ATTR_PREAUTH_USER_ID = "multica.ws.preAuthUserId";

    public static final String SCOPE_WORKSPACE = "workspace";
    public static final String SCOPE_USER = "user";
    public static final String SCOPE_WORKSPACE_MEMBER = "workspace_member";
    public static final String SCOPE_TASK = "task";
    public static final String SCOPE_CHAT = "chat";

    public static final int INBOUND_READ_LIMIT = 65_536;
    public static final int SEND_BUFFER_LIMIT = 256;
    public static final int DEDUP_CAPACITY = 128;
    public static final int REPLAY_BUFFER_CAPACITY = 512;
    private static final Duration AUTH_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration REPLAY_GRACE = Duration.ofMinutes(5);

    public record ScopeKey(String type, String id) {}

    public record ReplayEntry(
            String eventId,
            String scopeType,
            String scopeId,
            String excludeWorkspaceId,
            String frameJson,
            Instant createdAt) {}

    private final WsAuthSupport authSupport;
    private final RealtimeMetrics metrics;
    private final JdbcClient jdbc;
    private final ObjectMapper json;

    private final Object hubLock = new Object();
    private final Map<String, ClientConnection> connectionsBySessionId = new ConcurrentHashMap<>();
    private final Map<ScopeKey, Set<ClientConnection>> rooms = new LinkedHashMap<>();
    private BiConsumer<ScopeKey, Boolean> roomListener;
    private final Deque<ReplayEntry> replayBuffer = new ArrayDeque<>(REPLAY_BUFFER_CAPACITY);

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2, r -> {
        Thread t = Thread.ofPlatform().daemon(true).name("multica-ws-timer").unstarted(r);
        return t;
    });

    public ClientRealtimeHub(
            WsAuthSupport authSupport,
            RealtimeMetrics metrics,
            JdbcClient jdbc,
            ObjectMapper json) {
        this.authSupport = authSupport;
        this.metrics = metrics;
        this.jdbc = jdbc;
        this.json = json;
        this.scheduler.scheduleAtFixedRate(this::sendKeepalivePings, 54, 54, TimeUnit.SECONDS);
    }

    @Override
    public void destroy() {
        scheduler.shutdownNow();
        for (ClientConnection conn : List.copyOf(connectionsBySessionId.values())) {
            conn.closeQuietly(CloseStatus.GOING_AWAY);
        }
    }

    public static String workspaceMemberScopeId(UUID workspaceId, UUID userId) {
        return workspaceId + ":" + userId;
    }

    public static String workspaceMemberScopeId(String workspaceId, String userId) {
        return workspaceId + ":" + userId;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        session.setTextMessageSizeLimit(INBOUND_READ_LIMIT);
        session.setBinaryMessageSizeLimit(INBOUND_READ_LIMIT);

        UUID workspaceId = (UUID) session.getAttributes().get(ATTR_WORKSPACE_ID);
        UUID preAuthUserId = (UUID) session.getAttributes().get(ATTR_PREAUTH_USER_ID);
        if (workspaceId == null) {
            closeWithStatus(session, CloseStatus.BAD_DATA);
            return;
        }

        ClientConnection client = new ClientConnection(session, workspaceId, preAuthUserId);
        connectionsBySessionId.put(session.getId(), client);

        if (preAuthUserId != null) {
            registerAuthenticatedClient(client);
        } else {
            client.authTimeoutFuture = scheduler.schedule(() -> {
                if (!client.authenticated.get()) {
                    client.writeRawAndClose("{\"error\":\"auth timeout or read error\"}", CloseStatus.POLICY_VIOLATION);
                }
            }, AUTH_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Override
    protected void handleBinaryMessage(WebSocketSession session, BinaryMessage message) {
        // Gorilla's ReadMessage accepts JSON in either data-frame format.
        handleTextMessage(session, new TextMessage(StandardCharsets.UTF_8.decode(message.getPayload())));
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        if (message.getPayloadLength() > INBOUND_READ_LIMIT) {
            metrics.recordInboundTooLarge();
            closeWithStatus(session, CloseStatus.TOO_BIG_TO_PROCESS);
            return;
        }
        ClientConnection client = connectionsBySessionId.get(session.getId());
        if (client == null || client.stopped.get()) {
            return;
        }

        if (!client.authenticated.get()) {
            handleFirstFrameAuth(client, message.getPayload());
            return;
        }

        handleClientFrame(client, message.getPayload());
    }

    @Override
    protected void handlePongMessage(WebSocketSession session, PongMessage message) {
        ClientConnection client = connectionsBySessionId.get(session.getId());
        if (client != null) {
            client.lastPongAt = Instant.now();
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        if (exception != null && exception.getMessage() != null
                && (exception.getMessage().contains("1009")
                        || exception.getMessage().toLowerCase().contains("too big")
                        || exception.getMessage().toLowerCase().contains("buffer overflow"))) {
            metrics.recordInboundTooLarge();
        }
        ClientConnection client = connectionsBySessionId.get(session.getId());
        if (client != null) {
            unregisterClient(client);
            client.closeQuietly(CloseStatus.SERVER_ERROR);
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        if (status != null && status.getCode() == CloseStatus.TOO_BIG_TO_PROCESS.getCode()) {
            metrics.recordInboundTooLarge();
        }
        ClientConnection client = connectionsBySessionId.remove(session.getId());
        if (client != null) {
            client.cancelAuthTimer();
            unregisterClient(client);
        }
    }

    private void handleFirstFrameAuth(ClientConnection client, String rawPayload) {
        client.cancelAuthTimer();
        String token;
        try {
            JsonNode frame = json.readTree(rawPayload);
            if (frame == null || !frame.isObject() || !"auth".equals(frame.path("type").asText())) {
                client.writeRawAndClose(
                        "{\"error\":\"expected auth message as first frame\"}", CloseStatus.NORMAL);
                return;
            }
            token = frame.path("payload").path("token").textValue();
            if (token == null || token.isEmpty()) {
                client.writeRawAndClose(
                        "{\"error\":\"expected auth message as first frame\"}", CloseStatus.NORMAL);
                return;
            }
        } catch (JsonProcessingException e) {
            client.writeRawAndClose(
                    "{\"error\":\"expected auth message as first frame\"}", CloseStatus.NORMAL);
            return;
        }

        WsAuthSupport.AuthResult authRes = authSupport.authenticateToken(token, client.workspaceId);
        if (!authRes.ok()) {
            client.writeRawAndClose(authRes.errorJson(), CloseStatus.NORMAL);
            return;
        }

        boolean member;
        try {
            member = authSupport.isNonGuestMember(authRes.userId(), client.workspaceId);
        } catch (DataAccessException e) {
            client.writeRawAndClose("{\"error\":\"membership lookup failed\"}", CloseStatus.NORMAL);
            return;
        }
        if (!member) {
            client.writeRawAndClose("{\"error\":\"not a member of this workspace\"}", CloseStatus.NORMAL);
            return;
        }

        client.userId = authRes.userId();
        if (!client.writeImmediate("{\"type\":\"auth_ack\"}", false)) {
            client.closeQuietly(CloseStatus.GOING_AWAY);
            return;
        }
        registerAuthenticatedClient(client);
    }

    private void registerAuthenticatedClient(ClientConnection client) {
        if (!client.authenticated.compareAndSet(false, true)) {
            return;
        }
        synchronized (hubLock) {
            if (client.stopped.get() || !client.session.isOpen()) {
                return;
            }
            client.registered = true;
        }
        metrics.recordConnect();
        subscribe(client, SCOPE_WORKSPACE, client.workspaceId.toString());
        subscribe(client, SCOPE_USER, client.userId.toString());
        subscribe(
                client,
                SCOPE_WORKSPACE_MEMBER,
                workspaceMemberScopeId(client.workspaceId, client.userId));
    }

    private void unregisterClient(ClientConnection client) {
        client.stopped.set(true);
        List<String> emptiedTypes = new ArrayList<>();
        boolean wasRegistered;
        synchronized (hubLock) {
            wasRegistered = client.registered;
            client.registered = false;
            for (ScopeKey key : List.copyOf(client.subscriptions)) {
                Set<ClientConnection> room = rooms.get(key);
                if (room != null) {
                    room.remove(client);
                    if (room.isEmpty()) {
                        removeRoom(key);
                        emptiedTypes.add(key.type());
                    }
                }
            }
            client.subscriptions.clear();
        }
        if (wasRegistered) {
            metrics.recordDisconnect();
        }
        for (String scopeType : emptiedTypes) {
            metrics.decRoom(scopeType);
        }
    }

    private void handleClientFrame(ClientConnection client, String rawPayload) {
        JsonNode root;
        try {
            root = json.readTree(rawPayload);
        } catch (JsonProcessingException e) {
            return;
        }
        if (root == null || !root.isObject()) {
            return;
        }
        String type = root.path("type").asText("");
        switch (type) {
            case "ping" -> enqueueControlFrame(client, "{\"type\":\"pong\"}");
            case "subscribe", "unsubscribe" -> {
                JsonNode payload = root.path("payload");
                String scope = payload.path("scope").isTextual() ? payload.path("scope").textValue() : "";
                String id = payload.path("id").isTextual() ? payload.path("id").textValue() : "";
                if (!payload.isObject() || scope.isEmpty() || id.isEmpty()) {
                    enqueueControlJson(client, Map.of(
                            "type", type + "_error",
                            "payload", Map.of("scope", scope, "id", id, "error", "invalid payload")));
                    return;
                }
                if ("subscribe".equals(type)) {
                    handleSubscribe(client, scope, id);
                } else {
                    handleUnsubscribe(client, scope, id);
                }
            }
            default -> {
                // Unknown inbound frame ignored for forward compatibility.
            }
        }
    }

    private void handleSubscribe(ClientConnection client, String scope, String id) {
        switch (scope) {
            case SCOPE_WORKSPACE -> {
                if (!client.workspaceId.toString().equals(id)) {
                    denySubscribe(client, scope, id, "forbidden");
                    return;
                }
                subscribe(client, scope, client.workspaceId.toString());
            }
            case SCOPE_USER -> {
                if (!client.userId.toString().equals(id)) {
                    denySubscribe(client, scope, id, "forbidden");
                    return;
                }
                subscribe(client, scope, client.userId.toString());
            }
            case SCOPE_TASK -> {
                ScopeAuthVerdict verdict = authorizeTaskScope(client.userId, client.workspaceId, id);
                if (verdict != ScopeAuthVerdict.ALLOWED) {
                    denySubscribe(
                            client,
                            scope,
                            id,
                            verdict == ScopeAuthVerdict.LOOKUP_FAILED ? "lookup_failed" : "forbidden");
                    return;
                }
                subscribe(client, scope, id);
            }
            case SCOPE_CHAT -> {
                ScopeAuthVerdict verdict = authorizeChatScope(client.userId, client.workspaceId, id);
                if (verdict != ScopeAuthVerdict.ALLOWED) {
                    denySubscribe(
                            client,
                            scope,
                            id,
                            verdict == ScopeAuthVerdict.LOOKUP_FAILED ? "lookup_failed" : "forbidden");
                    return;
                }
                subscribe(client, scope, id);
            }
            default -> {
                denySubscribe(client, scope, id, "unknown_scope");
                return;
            }
        }
        enqueueControlJson(client, Map.of(
                "type", "subscribe_ack",
                "payload", Map.of("scope", scope, "id", id)));
    }

    private void handleUnsubscribe(ClientConnection client, String scope, String id) {
        unsubscribe(client, scope, id);
        enqueueControlJson(client, Map.of(
                "type", "unsubscribe_ack",
                "payload", Map.of("scope", scope, "id", id)));
    }

    private void denySubscribe(ClientConnection client, String scope, String id, String reason) {
        metrics.recordSubscribeDenied(scope);
        enqueueControlJson(client, Map.of(
                "type", "subscribe_error",
                "payload", Map.of("scope", scope, "id", id, "error", reason)));
    }

    private enum ScopeAuthVerdict {
        ALLOWED, FORBIDDEN, LOOKUP_FAILED
    }

    private ScopeAuthVerdict authorizeTaskScope(UUID userId, UUID workspaceId, String rawTaskId) {
        UUID taskId = ReadContext.parseId(rawTaskId);
        if (taskId == null) {
            return ScopeAuthVerdict.FORBIDDEN;
        }
        try {
            record TaskScopeRow(UUID issueId, UUID chatSessionId) {}
            TaskScopeRow task = jdbc.sql("""
                    SELECT issue_id, chat_session_id FROM agent_task_queue WHERE id = ?
                    """)
                    .param(taskId)
                    .query((rs, i) -> new TaskScopeRow(
                            rs.getObject("issue_id", UUID.class),
                            rs.getObject("chat_session_id", UUID.class)))
                    .optional()
                    .orElse(null);
            if (task == null) {
                return ScopeAuthVerdict.FORBIDDEN;
            }
            if (task.issueId() != null) {
                Boolean ok = jdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM issue i
                            LEFT JOIN project p ON p.id = i.project_id
                            WHERE i.id = ? AND i.workspace_id = ?
                              AND (p.id IS NULL OR p.visibility <> 'private' OR EXISTS (
                                  SELECT 1 FROM project_member pm
                                  WHERE pm.project_id = p.id AND pm.user_id = ?
                              ))
                        )
                        """)
                        .params(task.issueId(), workspaceId, userId)
                        .query(Boolean.class)
                        .single();
                return Boolean.TRUE.equals(ok) ? ScopeAuthVerdict.ALLOWED : ScopeAuthVerdict.FORBIDDEN;
            }
            if (task.chatSessionId() != null) {
                return authorizeChatScope(userId, workspaceId, task.chatSessionId().toString());
            }
            return ScopeAuthVerdict.FORBIDDEN;
        } catch (DataAccessException e) {
            return ScopeAuthVerdict.LOOKUP_FAILED;
        }
    }

    private ScopeAuthVerdict authorizeChatScope(UUID userId, UUID workspaceId, String rawSessionId) {
        UUID sessionId = ReadContext.parseId(rawSessionId);
        if (sessionId == null) {
            return ScopeAuthVerdict.FORBIDDEN;
        }
        try {
            Boolean ok = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM chat_session
                        WHERE id = ? AND workspace_id = ? AND creator_id = ?
                    )
                    """)
                    .params(sessionId, workspaceId, userId)
                    .query(Boolean.class)
                    .single();
            return Boolean.TRUE.equals(ok) ? ScopeAuthVerdict.ALLOWED : ScopeAuthVerdict.FORBIDDEN;
        } catch (DataAccessException e) {
            return ScopeAuthVerdict.LOOKUP_FAILED;
        }
    }

    void observeRooms(BiConsumer<ScopeKey, Boolean> listener) {
        synchronized (hubLock) {
            roomListener = listener;
            if (listener != null) rooms.keySet().forEach(key -> listener.accept(key, true));
        }
    }

    private void removeRoom(ScopeKey key) {
        rooms.remove(key);
        if (roomListener != null) roomListener.accept(key, false);
    }

    public boolean subscribe(ClientConnection client, String scopeType, String scopeId) {
        if (scopeType == null || scopeType.isEmpty() || scopeId == null || scopeId.isEmpty()) {
            return false;
        }
        ScopeKey key = new ScopeKey(scopeType, scopeId);
        boolean first = false;
        synchronized (hubLock) {
            if (!client.registered || client.stopped.get()) {
                return false;
            }
            if (!client.subscriptions.add(key)) {
                return false;
            }
            Set<ClientConnection> room = rooms.get(key);
            if (room == null) {
                room = new LinkedHashSet<>();
                rooms.put(key, room);
                if (roomListener != null) roomListener.accept(key, true);
                first = true;
            }
            room.add(client);
        }
        metrics.recordSubscribe(scopeType);
        if (first) {
            metrics.incRoom(scopeType);
        }
        return true;
    }

    public boolean unsubscribe(ClientConnection client, String scopeType, String scopeId) {
        if (scopeType == null || scopeType.isEmpty() || scopeId == null || scopeId.isEmpty()) {
            return false;
        }
        ScopeKey key = new ScopeKey(scopeType, scopeId);
        boolean emptied = false;
        synchronized (hubLock) {
            if (!client.registered || !client.subscriptions.remove(key)) {
                return false;
            }
            Set<ClientConnection> room = rooms.get(key);
            if (room != null) {
                room.remove(client);
                if (room.isEmpty()) {
                    removeRoom(key);
                    emptied = true;
                }
            }
        }
        metrics.recordUnsubscribe(scopeType);
        if (emptied) {
            metrics.decRoom(scopeType);
        }
        return true;
    }

    public void broadcastToWorkspace(UUID workspaceId, String frameJson, String eventId) {
        if (workspaceId != null) {
            broadcastToScope(SCOPE_WORKSPACE, workspaceId.toString(), frameJson, eventId);
        }
    }

    public void broadcastToScope(String scopeType, String scopeId, String frameJson, String eventId) {
        if (scopeType == null || scopeType.isEmpty() || scopeId == null || scopeId.isEmpty()) {
            return;
        }
        recordReplay(eventId, scopeType, scopeId, "", frameJson);

        if (SCOPE_WORKSPACE.equals(scopeType) && tryHandleMemberRemoval(scopeId, frameJson, eventId)) {
            return;
        }
        deliverToRoom(new ScopeKey(scopeType, scopeId), frameJson, eventId, null, null);
    }

    public void sendToUser(String userId, String frameJson, String excludeWorkspaceId, String eventId) {
        if (userId == null || userId.isEmpty()) {
            return;
        }
        recordReplay(eventId, SCOPE_USER, userId, excludeWorkspaceId == null ? "" : excludeWorkspaceId, frameJson);
        if (isAccountDeletedFrame(userId, frameJson)) {
            disconnectUser(userId, frameJson);
            return;
        }
        deliverToRoom(
                new ScopeKey(SCOPE_USER, userId),
                frameJson,
                eventId,
                excludeWorkspaceId,
                null);
    }

    public void broadcastGlobal(String frameJson, String eventId) {
        List<ClientConnection> targets;
        synchronized (hubLock) {
            targets = connectionsBySessionId.values().stream()
                    .filter(c -> c.registered && !c.stopped.get())
                    .toList();
        }
        dispatchToTargets(targets, frameJson, eventId, null, null);
    }

    public void disconnectUser(String userId, String finalFrameJson) {
        List<ClientConnection> targets;
        synchronized (hubLock) {
            targets = connectionsBySessionId.values().stream()
                    .filter(client -> client.registered && client.userId.toString().equals(userId))
                    .toList();
        }
        for (ClientConnection client : targets) {
            unregisterClient(client);
            client.writeRawAndClose(finalFrameJson, CloseStatus.NORMAL);
        }
    }

    public List<ReplayEntry> replaySince(Instant since) {
        synchronized (hubLock) {
            pruneReplayLocked(Instant.now());
            List<ReplayEntry> out = new ArrayList<>();
            for (ReplayEntry entry : replayBuffer) {
                if (since == null || !entry.createdAt().isBefore(since)) {
                    out.add(entry);
                }
            }
            return out;
        }
    }

    private void recordReplay(
            String eventId, String scopeType, String scopeId, String excludeWorkspaceId, String frameJson) {
        if (eventId == null || eventId.isEmpty()) {
            return;
        }
        Instant now = Instant.now();
        synchronized (hubLock) {
            pruneReplayLocked(now);
            if (replayBuffer.size() >= REPLAY_BUFFER_CAPACITY) {
                replayBuffer.pollFirst();
            }
            replayBuffer.addLast(
                    new ReplayEntry(eventId, scopeType, scopeId, excludeWorkspaceId, frameJson, now));
        }
    }

    private void pruneReplayLocked(Instant now) {
        Instant cutoff = now.minus(REPLAY_GRACE);
        while (!replayBuffer.isEmpty() && replayBuffer.peekFirst().createdAt().isBefore(cutoff)) {
            replayBuffer.pollFirst();
        }
    }

    private boolean tryHandleMemberRemoval(String workspaceId, String frameJson, String eventId) {
        UUID removedUserId = extractRemovedUserId(frameJson);
        if (removedUserId == null) {
            return false;
        }
        // Peers receive member:removed immediately; target user's sockets are re-verified & closed.
        deliverToRoom(
                new ScopeKey(SCOPE_WORKSPACE, workspaceId),
                frameJson,
                eventId,
                null,
                removedUserId.toString());

        List<ClientConnection> targetSockets;
        synchronized (hubLock) {
            targetSockets = connectionsBySessionId.values().stream()
                    .filter(c -> c.registered && removedUserId.equals(c.userId)
                            && c.workspaceId.toString().equals(workspaceId))
                    .toList();
        }
        UUID wsUuid = ReadContext.parseId(workspaceId);
        for (ClientConnection target : targetSockets) {
            boolean stillMember = false;
            try {
                stillMember = wsUuid != null && authSupport.isNonGuestMember(removedUserId, wsUuid);
            } catch (DataAccessException ignored) {
                stillMember = false;
            }
            if (!stillMember) {
                unregisterClient(target);
                target.writeRawAndClose(frameJson, CloseStatus.NORMAL);
            } else if (target.markSeen(eventId)) {
                deliverEventToClient(target, frameJson);
            }
        }
        return true;
    }

    private UUID extractRemovedUserId(String frameJson) {
        if (!frameJson.contains("\"member:removed\"")) {
            return null;
        }
        try {
            JsonNode node = json.readTree(frameJson);
            if (!"member:removed".equals(node.path("type").asText())) {
                return null;
            }
            String uid = node.path("payload").path("user_id").asText("");
            if (uid.isEmpty()) {
                uid = node.path("payload").path("member").path("user_id").asText("");
            }
            return ReadContext.parseId(uid);
        } catch (JsonProcessingException e) {
            return null;
        }
    }

    private boolean isAccountDeletedFrame(String userId, String frameJson) {
        if (!frameJson.contains("\"account:deleted\"")) {
            return false;
        }
        try {
            JsonNode node = json.readTree(frameJson);
            if (!"account:deleted".equals(node.path("type").asText())) {
                return false;
            }
            String payloadUid = node.path("payload").path("user_id").asText("");
            return userId.equals(payloadUid);
        } catch (JsonProcessingException e) {
            return false;
        }
    }

    private void deliverToRoom(
            ScopeKey key,
            String frameJson,
            String eventId,
            String excludeWorkspaceId,
            String excludeUserId) {
        List<ClientConnection> targets;
        synchronized (hubLock) {
            Set<ClientConnection> room = rooms.get(key);
            if (room == null || room.isEmpty()) {
                return;
            }
            targets = List.copyOf(room);
        }
        dispatchToTargets(targets, frameJson, eventId, excludeWorkspaceId, excludeUserId);
    }

    private void dispatchToTargets(
            List<ClientConnection> targets,
            String frameJson,
            String eventId,
            String excludeWorkspaceId,
            String excludeUserId) {
        List<ClientConnection> slow = null;
        long sent = 0;
        for (ClientConnection client : targets) {
            if (client.stopped.get() || !client.session.isOpen()) {
                continue;
            }
            if (excludeWorkspaceId != null
                    && !excludeWorkspaceId.isEmpty()
                    && client.workspaceId.toString().equalsIgnoreCase(excludeWorkspaceId)) {
                continue;
            }
            if (excludeUserId != null
                    && !excludeUserId.isEmpty()
                    && client.userId != null
                    && client.userId.toString().equalsIgnoreCase(excludeUserId)) {
                continue;
            }
            if (!client.markSeen(eventId)) {
                continue;
            }
            SendStatus status = deliverEventToClient(client, frameJson);
            if (status == SendStatus.SENT) {
                sent++;
            } else if (status == SendStatus.SLOW) {
                if (slow == null) {
                    slow = new ArrayList<>();
                }
                slow.add(client);
            }
        }
        if (sent > 0) {
            metrics.addMessagesSent(sent);
        }
        if (slow != null && !slow.isEmpty()) {
            evictSlowClients(slow);
        }
    }

    private enum SendStatus {
        SENT, SLOW, CLOSED
    }

    private SendStatus deliverEventToClient(ClientConnection client, String frameJson) {
        if (!client.tryReserveQueueSlot()) {
            return SendStatus.SLOW;
        }
        try {
            // Continuous primary-DB membership check on every outbound event write (MUL-9420).
            boolean activeMember;
            try {
                activeMember = authSupport.isNonGuestMember(client.userId, client.workspaceId);
            } catch (DataAccessException e) {
                activeMember = false;
            }
            if (!activeMember) {
                unregisterClient(client);
                client.closeQuietly(CloseStatus.POLICY_VIOLATION);
                return SendStatus.CLOSED;
            }
            return client.writeImmediate(frameJson, true) ? SendStatus.SENT : SendStatus.CLOSED;
        } finally {
            client.releaseQueueSlot();
        }
    }

    private void evictSlowClients(List<ClientConnection> slow) {
        int evicted = 0;
        List<String> emptiedTypes = new ArrayList<>();
        synchronized (hubLock) {
            for (ClientConnection client : slow) {
                if (!client.registered) {
                    continue;
                }
                client.registered = false;
                client.stopped.set(true);
                for (ScopeKey key : List.copyOf(client.subscriptions)) {
                    Set<ClientConnection> room = rooms.get(key);
                    if (room != null) {
                        room.remove(client);
                        if (room.isEmpty()) {
                            removeRoom(key);
                            emptiedTypes.add(key.type());
                        }
                    }
                }
                client.subscriptions.clear();
                evicted++;
            }
        }
        if (evicted > 0) {
            metrics.recordSlowEvictions(evicted);
        }
        for (String t : emptiedTypes) {
            metrics.decRoom(t);
        }
        for (ClientConnection client : slow) {
            client.closeQuietly(CloseStatus.GOING_AWAY);
        }
    }

    private void enqueueControlJson(ClientConnection client, Map<String, Object> body) {
        try {
            enqueueControlFrame(client, json.writeValueAsString(body));
        } catch (JsonProcessingException ignored) {
        }
    }

    private void enqueueControlFrame(ClientConnection client, String frameJson) {
        if (!client.tryReserveQueueSlot()) {
            evictSlowClients(List.of(client));
            return;
        }
        try {
            client.writeImmediate(frameJson, false);
        } finally {
            client.releaseQueueSlot();
        }
    }

    private void sendKeepalivePings() {
        PingMessage ping = new PingMessage(ByteBuffer.wrap(new byte[0]));
        for (ClientConnection client : List.copyOf(connectionsBySessionId.values())) {
            if (!client.authenticated.get() || client.stopped.get() || !client.session.isOpen()) {
                continue;
            }
            if (!client.sendPing(ping)) {
                unregisterClient(client);
                client.closeQuietly(CloseStatus.GOING_AWAY);
            }
        }
    }

    private static void closeWithStatus(WebSocketSession session, CloseStatus status) {
        try {
            if (session.isOpen()) {
                session.close(status);
            }
        } catch (IOException ignored) {
        }
    }

    public static final class ClientConnection {
        private final WebSocketSession session;
        private final UUID workspaceId;
        private volatile UUID userId;
        private final AtomicBoolean authenticated = new AtomicBoolean(false);
        private final AtomicBoolean stopped = new AtomicBoolean(false);
        private volatile boolean registered = false;
        private volatile ScheduledFuture<?> authTimeoutFuture;
        private volatile Instant lastPongAt = Instant.now();

        private final Object writeLock = new Object();
        private final Object queueLock = new Object();
        private int inFlightFrames = 0;

        private final Set<ScopeKey> subscriptions = new LinkedHashSet<>();
        private final Object dedupLock = new Object();
        private final Set<String> seenSet = new LinkedHashSet<>(DEDUP_CAPACITY);
        private final Deque<String> seenQueue = new ArrayDeque<>(DEDUP_CAPACITY);

        ClientConnection(WebSocketSession session, UUID workspaceId, UUID userId) {
            this.session = session;
            this.workspaceId = workspaceId;
            this.userId = userId;
        }

        void cancelAuthTimer() {
            ScheduledFuture<?> f = authTimeoutFuture;
            if (f != null) {
                f.cancel(false);
                authTimeoutFuture = null;
            }
        }

        boolean tryReserveQueueSlot() {
            synchronized (queueLock) {
                if (stopped.get() || inFlightFrames >= SEND_BUFFER_LIMIT) {
                    return false;
                }
                inFlightFrames++;
                return true;
            }
        }

        void releaseQueueSlot() {
            synchronized (queueLock) {
                if (inFlightFrames > 0) {
                    inFlightFrames--;
                }
            }
        }

        boolean markSeen(String eventId) {
            if (eventId == null || eventId.isEmpty()) {
                return true;
            }
            synchronized (dedupLock) {
                if (!seenSet.add(eventId)) {
                    return false;
                }
                seenQueue.addLast(eventId);
                if (seenQueue.size() > DEDUP_CAPACITY) {
                    String oldest = seenQueue.pollFirst();
                    if (oldest != null) {
                        seenSet.remove(oldest);
                    }
                }
                return true;
            }
        }

        boolean writeImmediate(String frameJson, boolean checkStopped) {
            synchronized (writeLock) {
                if ((checkStopped && stopped.get()) || !session.isOpen()) {
                    return false;
                }
                try {
                    session.sendMessage(new TextMessage(frameJson.getBytes(StandardCharsets.UTF_8)));
                    return true;
                } catch (IOException | RuntimeException e) {
                    LOG.debug("WebSocket send failed for session {}: {}", session.getId(), e.getMessage());
                    return false;
                }
            }
        }

        boolean sendPing(PingMessage ping) {
            synchronized (writeLock) {
                if (stopped.get() || !session.isOpen()) {
                    return false;
                }
                try {
                    session.sendMessage(ping);
                    return true;
                } catch (IOException | RuntimeException e) {
                    return false;
                }
            }
        }

        void writeRawAndClose(String frameJson, CloseStatus status) {
            stopped.set(true);
            synchronized (writeLock) {
                try {
                    if (session.isOpen() && frameJson != null && !frameJson.isEmpty()) {
                        session.sendMessage(new TextMessage(frameJson.getBytes(StandardCharsets.UTF_8)));
                    }
                } catch (IOException | RuntimeException ignored) {
                }
                try {
                    if (session.isOpen()) {
                        session.close(status != null ? status : CloseStatus.NORMAL);
                    }
                } catch (IOException | RuntimeException ignored) {
                }
            }
        }

        void closeQuietly(CloseStatus status) {
            stopped.set(true);
            synchronized (writeLock) {
                try {
                    if (session.isOpen()) {
                        session.close(status != null ? status : CloseStatus.NORMAL);
                    }
                } catch (IOException | RuntimeException ignored) {
                }
            }
        }
    }
}
