package ai.multica.server.collab;

import java.io.IOException;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.AbstractWebSocketHandler;

/** Relay one fragment at a time, so a slow peer cannot accumulate an unbounded send queue. */
final class CollabSocket extends AbstractWebSocketHandler implements WebSocket.Listener {
    private final Runnable release;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile WebSocket service;
    private volatile WebSocketSession browser;

    CollabSocket(Runnable release) {
        this.release = release;
    }

    @Override public void onOpen(WebSocket socket) {
        // Delay demand until the browser handshake completes.
        attach(socket);
    }

    void attach(WebSocket socket) {
        service = socket;
        if (closed.get()) socket.abort();
    }

    @Override public void afterConnectionEstablished(WebSocketSession session) throws IOException {
        browser = session;
        if (closed.get()) session.close(CloseStatus.SERVER_ERROR);
        else service.request(1);
    }

    @Override public boolean supportsPartialMessages() { return true; }

    @Override protected void handleBinaryMessage(WebSocketSession session, BinaryMessage message) {
        service.sendBinary(message.getPayload(), message.isLast()).join();
    }

    @Override protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        service.sendText(message.getPayload(), message.isLast()).join();
    }

    @Override public CompletionStage<?> onBinary(WebSocket socket, ByteBuffer data, boolean last) {
        return forward(socket, new BinaryMessage(data, last));
    }

    @Override public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
        return forward(socket, new TextMessage(data, last));
    }

    private CompletionStage<?> forward(WebSocket socket, WebSocketMessage<?> message) {
        try {
            if (!closed.get()) {
                browser.sendMessage(message);
                socket.request(1);
            }
        } catch (IOException | RuntimeException e) {
            stop();
        }
        return null;
    }

    @Override public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        if (!closed.compareAndSet(false, true)) return;
        release.run();
        int code = status.getCode();
        if (code < 3000 || code > 4999) code = 1000;
        service.sendClose(code, "").exceptionally(error -> {
            service.abort();
            return null;
        });
    }

    @Override public CompletionStage<?> onClose(WebSocket socket, int statusCode, String reason) {
        if (closed.compareAndSet(false, true)) {
            release.run();
            closeBrowser(statusCode == 1005 ? CloseStatus.NORMAL : new CloseStatus(statusCode, reason));
        }
        return null;
    }

    @Override public void onError(WebSocket socket, Throwable error) { stop(); }

    @Override public void handleTransportError(WebSocketSession session, Throwable error) { stop(); }

    void stop() {
        if (!closed.compareAndSet(false, true)) return;
        release.run();
        if (service != null) service.abort();
        closeBrowser(CloseStatus.SERVER_ERROR);
    }

    private void closeBrowser(CloseStatus status) {
        try {
            if (browser != null && browser.isOpen()) browser.close(status);
        } catch (IOException ignored) {
            // Both endpoints are already closing.
        }
    }
}
