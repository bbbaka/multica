package ai.multica.server.ops;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** A separate socket and handler tree. Internal endpoints never enter the public MVC router. */
public final class IsolatedServer implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(IsolatedServer.class);
    private final String name;
    private final InetSocketAddress bind;
    private final HttpHandler handler;
    private final int drainSeconds;
    private final AtomicInteger active = new AtomicInteger();
    private volatile HttpServer server;
    private ExecutorService executor;

    public IsolatedServer(String name, InetSocketAddress address, HttpHandler handler, int drainSeconds) {
        this.name = name;
        this.bind = address;
        this.handler = handler;
        this.drainSeconds = drainSeconds;
    }

    public static InetSocketAddress parseAddress(String value) {
        if (value == null || value.isBlank()) return null;
        String input = value.strip();
        int split = input.lastIndexOf(':');
        String host = split < 0 ? "" : input.substring(0, split);
        String port = input.substring(split + 1);
        if (!port.matches("[0-9]{1,5}") || Integer.parseInt(port) > 65535) {
            throw new IllegalArgumentException("Expected a host and numeric port");
        }
        if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
        else if (host.contains(":")) throw new IllegalArgumentException("IPv6 addresses require brackets");
        return host.isEmpty() ? new InetSocketAddress(Integer.parseInt(port))
                : new InetSocketAddress(host, Integer.parseInt(port));
    }

    @Override
    public synchronized void start() {
        if (bind == null || isRunning()) return;
        try {
            var socket = HttpServer.create(bind, 128);
            socket.createContext("/", this::serve);
            executor = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name(name + "-", 0).factory());
            socket.setExecutor(executor);
            socket.start();
            server = socket;
            LOG.info("{} listener started on {}", name, address());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot bind " + name + " listener", e);
        }
    }

    private void serve(HttpExchange exchange) {
        active.incrementAndGet();
        try (exchange) {
            try {
                handler.handle(exchange);
            } catch (Exception e) {
                LOG.warn("{} handler failed ({})", name, e.getClass().getSimpleName());
                if (exchange.getResponseCode() < 0) {
                    send(exchange, 500, "text/plain; charset=utf-8", "Internal Server Error\n".getBytes(StandardCharsets.UTF_8));
                }
            }
        } catch (IOException disconnected) {
            LOG.debug("{} client disconnected", name);
        } finally {
            active.decrementAndGet();
        }
    }

    public static void send(HttpExchange exchange, int status, String type, byte[] payload) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", type);
        if ("HEAD".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Content-Length", Integer.toString(payload.length));
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, payload.length);
            exchange.getResponseBody().write(payload);
        }
    }

    public InetSocketAddress address() {
        HttpServer current = server;
        return current == null ? bind : current.getAddress();
    }

    @Override
    public synchronized void stop() {
        if (server == null) return;
        server.stop(active.get() > 0 ? drainSeconds : 0);
        server = null;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(1, TimeUnit.SECONDS)) executor.shutdownNow();
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return server != null;
    }

    @Override
    public int getPhase() {
        return switch (name) {
            case "maintenance" -> Integer.MAX_VALUE;
            case "metrics" -> 0;
            default -> Integer.MAX_VALUE - 2048;
        };
    }
}
