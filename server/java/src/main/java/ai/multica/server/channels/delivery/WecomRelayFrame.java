package ai.multica.server.channels.delivery;

/** Internal Redis relay messages are never client WebSocket frames. */
public record WecomRelayFrame(String scopeId, String eventId, String payloadJson) {}
