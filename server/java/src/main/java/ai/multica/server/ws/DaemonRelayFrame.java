package ai.multica.server.ws;

/** A Redis wakeup intended only for authenticated daemon control sockets. */
public record DaemonRelayFrame(String scopeId, String eventId, String payloadJson) {}
