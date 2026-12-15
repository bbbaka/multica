package ai.multica.server.ws;

import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.ws.PrivateProjectAudienceResolver.AudienceDecision;
import ai.multica.server.ws.PrivateProjectAudienceResolver.ToolDetailsAudience;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Global {@link WorkspaceEvent} listener implementing Multica's outbound WebSocket event routing:
 * <ul>
 *   <li>Internal bus key sanitization ({@code issue:updated}, {@code task:failed})</li>
 *   <li>Restricted tool-details redaction ({@code task:message} {@code tool_use}/{@code tool_result})</li>
 *   <li>Personal user-scope routing ({@code inbox:*}, {@code invitation:*}, {@code account:deleted}, {@code chat:reply_notification})</li>
 *   <li>Creator-private chat session routing ({@code chat:*}, chat {@code task:message})</li>
 *   <li>Member-private routing ({@code pin:*}, {@code issue_view_preference:changed})</li>
 *   <li>Private-project audience filtering & cross-issue duplicate reference stripping</li>
 *   <li>Dual local {@link ClientRealtimeHub} + optional {@link ShardedRedisRealtimeRelay} delivery</li>
 * </ul>
 */
@Component
public class RealtimeBroadcastPipeline {
    private static final Logger LOG = LoggerFactory.getLogger(RealtimeBroadcastPipeline.class);

    private static final List<String> ISSUE_UPDATED_STRIP_KEYS = List.of(
            "prev_description",
            "prev_title",
            "description_live_editors",
            "description_seen_mentions",
            "prev_duplicate_of_identifier",
            "prev_project_id",
            "prev_stage",
            "blockers_added",
            "blockers_removed");

    private static final Set<String> PERSONAL_EVENTS = Set.of(
            "inbox:new",
            "inbox:read",
            "inbox:unread",
            "inbox:archived",
            "inbox:unarchived",
            "inbox:deleted",
            "inbox:batch-read",
            "inbox:batch-archived",
            "inbox:snoozed",
            "inbox:unsnoozed",
            "invitation:created",
            "invitation:revoked",
            "issue_unread:changed",
            "account:deleted",
            "chat:reply_notification");

    private static final Set<String> MEMBER_PRIVATE_EVENTS = Set.of(
            "issue_view_preference:changed",
            "pin:created",
            "pin:deleted",
            "pin:reordered");

    private final ClientRealtimeHub hub;
    private final ShardedRedisRealtimeRelay relay;
    private final PrivateProjectAudienceResolver audienceResolver;
    private final RealtimeMetrics metrics;
    private final ObjectMapper json;

    public RealtimeBroadcastPipeline(
            ClientRealtimeHub hub,
            ShardedRedisRealtimeRelay relay,
            PrivateProjectAudienceResolver audienceResolver,
            RealtimeMetrics metrics,
            ObjectMapper json) {
        this.hub = hub;
        this.relay = relay;
        this.audienceResolver = audienceResolver;
        this.metrics = metrics;
        this.json = json;
    }

    @EventListener
    public void onWorkspaceEvent(WorkspaceEvent event) {
        if (event == null || event.type() == null || event.type().isEmpty()) {
            return;
        }
        try {
            routeEvent(event);
        } catch (RuntimeException e) {
            LOG.warn("Realtime broadcast failed for event {}: {}", event.type(), e.getMessage());
        }
    }

    private void routeEvent(WorkspaceEvent event) {
        String type = event.type();
        JsonNode rawPayload = event.payload() == null ? json.createObjectNode() : json.valueToTree(event.payload());

        // 1. Personal user-only events.
        if (PERSONAL_EVENTS.contains(type)) {
            handlePersonalEvent(event, rawPayload);
            return;
        }

        // 2. Dual user + workspace events (invitation:accepted, invitation:declined, member:added).
        if ("invitation:accepted".equals(type) || "invitation:declined".equals(type)) {
            if (event.actorId() != null) {
                JsonNode sanitized = projectOutbound(type, rawPayload);
                metrics.recordEvent(type);
                emitToUser(
                        event.actorId().toString(),
                        type,
                        sanitized,
                        event.actorType(),
                        event.actorId(),
                        event.workspaceId() == null ? "" : event.workspaceId().toString());
            }
        } else if ("member:added".equals(type)) {
            String addedUserId = rawPayload.path("member").path("user_id").asText("");
            if (!addedUserId.isEmpty()) {
                JsonNode sanitized = projectOutbound(type, rawPayload);
                metrics.recordEvent(type);
                emitToUser(
                        addedUserId,
                        type,
                        sanitized,
                        event.actorType(),
                        event.actorId(),
                        event.workspaceId() == null ? "" : event.workspaceId().toString());
            }
        }

        // 3. Restricted tool details check on task:message (tool_use / tool_result).
        if ("task:message".equals(type) && event.workspaceId() != null) {
            ToolDetailsAudience toolAudience =
                    audienceResolver.resolveToolDetailsAudience(event.workspaceId(), event, rawPayload);
            if (toolAudience.restricted()) {
                routeRestrictedToolMessage(event, rawPayload, toolAudience);
                return;
            }
        }

        // 4. Chat-private events (all chat:* events + task:message carrying chat_session_id).
        if (isChatPrivateEvent(type, rawPayload)) {
            UUID ownerId = resolveChatOwner(event, rawPayload);
            if (ownerId == null || event.workspaceId() == null) {
                LOG.warn("Dropping chat-private event {} without resolved session owner", type);
                return;
            }
            JsonNode sanitized = projectOutbound(type, rawPayload);
            metrics.recordEvent(type);
            emitToScope(
                    ClientRealtimeHub.SCOPE_WORKSPACE_MEMBER,
                    ClientRealtimeHub.workspaceMemberScopeId(event.workspaceId(), ownerId),
                    type,
                    sanitized,
                    event.actorType(),
                    event.actorId());
            return;
        }

        // 5. Member-private events.
        if (event.memberPrivateUserId() != null || MEMBER_PRIVATE_EVENTS.contains(type)) {
            if (event.memberPrivateUserId() == null || event.workspaceId() == null) {
                LOG.warn("Dropping member-private event {} without recipient", type);
                return;
            }
            JsonNode sanitized = projectOutbound(type, rawPayload);
            metrics.recordEvent(type);
            emitToScope(
                    ClientRealtimeHub.SCOPE_WORKSPACE_MEMBER,
                    ClientRealtimeHub.workspaceMemberScopeId(event.workspaceId(), event.memberPrivateUserId()),
                    type,
                    sanitized,
                    event.actorType(),
                    event.actorId());
            return;
        }

        // 6. Private-project audience filtering (resolved BEFORE stripping prev_project_id).
        if (event.workspaceId() != null) {
            AudienceDecision decision = audienceResolver.resolveAudience(event, rawPayload);
            if (decision.error()) {
                LOG.warn("Dropping event {}: private-project audience lookup failed", type);
                return;
            }
            JsonNode sanitized = projectOutbound(type, rawPayload);
            if (decision.privateScope()) {
                metrics.recordEvent(type);
                for (UUID recipientId : decision.recipients()) {
                    emitToScope(
                            ClientRealtimeHub.SCOPE_WORKSPACE_MEMBER,
                            ClientRealtimeHub.workspaceMemberScopeId(event.workspaceId(), recipientId),
                            type,
                            sanitized,
                            event.actorType(),
                            event.actorId());
                }
                return;
            }

            // Public workspace broadcast: strip any cross-issue reference pointing to a private project.
            JsonNode safePublicPayload =
                    audienceResolver.sanitizePrivateDuplicateRefs(event.workspaceId(), type, sanitized);
            metrics.recordEvent(type);
            emitToScope(
                    ClientRealtimeHub.SCOPE_WORKSPACE,
                    event.workspaceId().toString(),
                    type,
                    safePublicPayload,
                    event.actorType(),
                    event.actorId());
            return;
        }

        // 7. Global daemon status events without workspace_id.
        if (type.startsWith("daemon:")) {
            JsonNode sanitized = projectOutbound(type, rawPayload);
            metrics.recordEvent(type);
            emitGlobal(type, sanitized, event.actorType(), event.actorId());
        }
    }

    private void routeRestrictedToolMessage(
            WorkspaceEvent event, JsonNode rawPayload, ToolDetailsAudience toolAudience) {
        UUID wsId = event.workspaceId();
        JsonNode fullPayload = projectOutbound(event.type(), rawPayload);
        JsonNode strippedPayload = audienceResolver.stripToolDetails(fullPayload);

        if (isChatPrivateEvent(event.type(), rawPayload)) {
            UUID ownerId = resolveChatOwner(event, rawPayload);
            if (ownerId == null) {
                return;
            }
            metrics.recordEvent(event.type());
            JsonNode chosen = toolAudience.allows(ownerId) ? fullPayload : strippedPayload;
            emitToScope(
                    ClientRealtimeHub.SCOPE_WORKSPACE_MEMBER,
                    ClientRealtimeHub.workspaceMemberScopeId(wsId, ownerId),
                    event.type(),
                    chosen,
                    event.actorType(),
                    event.actorId());
            return;
        }

        if (event.memberPrivateUserId() != null) {
            UUID target = event.memberPrivateUserId();
            metrics.recordEvent(event.type());
            JsonNode chosen = toolAudience.allows(target) ? fullPayload : strippedPayload;
            emitToScope(
                    ClientRealtimeHub.SCOPE_WORKSPACE_MEMBER,
                    ClientRealtimeHub.workspaceMemberScopeId(wsId, target),
                    event.type(),
                    chosen,
                    event.actorType(),
                    event.actorId());
            return;
        }

        AudienceDecision decision = audienceResolver.resolveAudience(event, rawPayload);
        if (decision.error()) {
            return;
        }
        if (decision.privateScope()) {
            metrics.recordEvent(event.type());
            for (UUID recipientId : decision.recipients()) {
                JsonNode chosen = toolAudience.allows(recipientId) ? fullPayload : strippedPayload;
                emitToScope(
                        ClientRealtimeHub.SCOPE_WORKSPACE_MEMBER,
                        ClientRealtimeHub.workspaceMemberScopeId(wsId, recipientId),
                        event.type(),
                        chosen,
                        event.actorType(),
                        event.actorId());
            }
            return;
        }

        // Workspace-visible run: send full frame to sorted authorized readers first, then stripped to workspace.
        metrics.recordEvent(event.type());
        List<UUID> sortedReaders = new ArrayList<>(toolAudience.readers());
        sortedReaders.sort(Comparator.comparing(UUID::toString));
        for (UUID readerId : sortedReaders) {
            emitToScope(
                    ClientRealtimeHub.SCOPE_WORKSPACE_MEMBER,
                    ClientRealtimeHub.workspaceMemberScopeId(wsId, readerId),
                    event.type(),
                    fullPayload,
                    event.actorType(),
                    event.actorId());
        }
        emitToScope(
                ClientRealtimeHub.SCOPE_WORKSPACE,
                wsId.toString(),
                event.type(),
                strippedPayload,
                event.actorType(),
                event.actorId());
    }

    private void handlePersonalEvent(WorkspaceEvent event, JsonNode rawPayload) {
        String type = event.type();
        if ("account:deleted".equals(type)) {
            UUID target = event.actorId() != null ? event.actorId() : event.memberPrivateUserId();
            if (target == null) {
                target = ReadContext.parseId(rawPayload.path("user_id").asText(null));
            }
            if (target == null) {
                return;
            }
            metrics.recordEvent(type);
            ObjectNode payload = json.createObjectNode();
            payload.put("user_id", target.toString());
            emitToUser(target.toString(), type, payload, event.actorType(), event.actorId(), "");
            return;
        }

        String recipientId = null;
        if (event.memberPrivateUserId() != null) {
            recipientId = event.memberPrivateUserId().toString();
        }
        if (recipientId == null || recipientId.isEmpty()) {
            if ("inbox:new".equals(type)) {
                recipientId = rawPayload.path("item").path("recipient_id").asText("");
            } else if ("inbox:snoozed".equals(type)) {
                recipientId = rawPayload.path("recipient_id").asText("");
                if (recipientId.isEmpty()) {
                    recipientId = rawPayload.path("item").path("recipient_id").asText("");
                }
            } else if ("invitation:created".equals(type)) {
                recipientId = rawPayload.path("invitation").path("invitee_user_id").asText("");
            } else if ("invitation:revoked".equals(type)) {
                recipientId = rawPayload.path("invitee_user_id").asText("");
            } else {
                recipientId = rawPayload.path("recipient_id").asText("");
                if (recipientId.isEmpty()) {
                    recipientId = rawPayload.path("user_id").asText("");
                }
            }
        }
        if (recipientId == null || recipientId.isEmpty()) {
            return;
        }
        JsonNode sanitized = projectOutbound(type, rawPayload);
        metrics.recordEvent(type);
        emitToUser(recipientId, type, sanitized, event.actorType(), event.actorId(), "");
    }

    private boolean isChatPrivateEvent(String type, JsonNode payload) {
        if (type.startsWith("chat:")) {
            return !"chat:reply_notification".equals(type);
        }
        return "task:message".equals(type) && !payload.path("chat_session_id").asText("").isEmpty();
    }

    private UUID resolveChatOwner(WorkspaceEvent event, JsonNode payload) {
        if (event.memberPrivateUserId() != null) {
            return event.memberPrivateUserId();
        }
        UUID chatSessionId = ReadContext.parseId(payload.path("chat_session_id").asText(null));
        if (chatSessionId != null && event.workspaceId() != null) {
            return audienceResolver.resolveChatSessionOwner(event.workspaceId(), chatSessionId);
        }
        return null;
    }

    public JsonNode projectOutbound(String eventType, JsonNode payload) {
        if (!(payload instanceof ObjectNode obj)) {
            return payload;
        }
        if ("issue:updated".equals(eventType)) {
            ObjectNode copy = obj.deepCopy();
            for (String key : ISSUE_UPDATED_STRIP_KEYS) {
                copy.remove(key);
            }
            return copy;
        }
        if ("task:failed".equals(eventType) && obj.has("error")) {
            ObjectNode copy = obj.deepCopy();
            copy.remove("error");
            return copy;
        }
        return payload;
    }

    private void emitToScope(
            String scopeType,
            String scopeId,
            String eventType,
            JsonNode payload,
            String actorType,
            UUID actorId) {
        String eventId = UlidGenerator.next();
        String frame = encodeFrame(eventType, payload, actorType, actorId, eventId);
        if (frame == null) {
            return;
        }
        hub.broadcastToScope(scopeType, scopeId, frame, eventId);
        if (relay.isEnabled()) {
            relay.publish(
                    eventId,
                    eventType,
                    scopeType,
                    scopeId,
                    "",
                    actorId == null ? "" : actorId.toString(),
                    frame);
        }
    }

    private void emitToUser(
            String userId,
            String eventType,
            JsonNode payload,
            String actorType,
            UUID actorId,
            String excludeWorkspaceId) {
        String eventId = UlidGenerator.next();
        String frame = encodeFrame(eventType, payload, actorType, actorId, eventId);
        if (frame == null) {
            return;
        }
        hub.sendToUser(userId, frame, excludeWorkspaceId, eventId);
        if (relay.isEnabled()) {
            relay.publish(
                    eventId,
                    eventType,
                    ClientRealtimeHub.SCOPE_USER,
                    userId,
                    excludeWorkspaceId,
                    actorId == null ? "" : actorId.toString(),
                    frame);
        }
    }

    private void emitGlobal(String eventType, JsonNode payload, String actorType, UUID actorId) {
        String eventId = UlidGenerator.next();
        String frame = encodeFrame(eventType, payload, actorType, actorId, eventId);
        if (frame == null) {
            return;
        }
        hub.broadcastGlobal(frame, eventId);
        if (relay.isEnabled()) {
            relay.publish(
                    eventId,
                    eventType,
                    "global",
                    "all",
                    "",
                    actorId == null ? "" : actorId.toString(),
                    frame);
        }
    }

    private String encodeFrame(
            String eventType, JsonNode payload, String actorType, UUID actorId, String eventId) {
        Map<String, Object> envelope = new LinkedHashMap<>(5);
        envelope.put("type", eventType);
        envelope.put("payload", payload);
        envelope.put("actor_id", actorId == null ? "" : actorId.toString());
        envelope.put("actor_type", actorType == null ? "" : actorType);
        envelope.put("event_id", eventId);
        try {
            return json.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            LOG.warn("Failed to encode realtime frame for {}: {}", eventType, e.getMessage());
            return null;
        }
    }
}
