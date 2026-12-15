package ai.multica.server.channels.delivery;

import ai.multica.server.channels.ChannelTextSender;
import ai.multica.server.channels.delivery.ChannelReplyStore.Target;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workers.ReplicaJob;
import ai.multica.server.ws.ShardedRedisRealtimeRelay;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/** Bounded per-chat ordering. Waiting through a provider rate limit never occupies a delivery slot. */
@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_DOMAIN_LISTENERS", havingValue = "true")
final class ChannelReplyDispatcher implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelReplyDispatcher.class);
    private static final int MAX_QUEUED = 64;
    private static final int MAX_PER_SESSION = 8;
    private static final Duration MAX_RETRY = Duration.ofMinutes(5);
    private final ChannelReplyStore store;
    private final ChannelTextSender sender;
    private final ChannelReplyDelivery delivery;
    private final WecomReplyRelay relay;
    private final Semaphore slots = new Semaphore(4, true);
    private final Map<UUID, ArrayDeque<Job>> queues = new HashMap<>();
    private int pending;
    private volatile boolean running;
    private ExecutorService executor;

    private enum Kind { STREAM, TERMINAL, RELAY, RECOVER }
    private record Job(UUID workspace, UUID session, UUID task, Kind kind, UUID installation) {
        UUID lane() { return session == null ? task : session; }
    }

    ChannelReplyDispatcher(ChannelReplyStore store, ChannelTextSender sender, ShardedRedisRealtimeRelay sharded,
                           StringRedisTemplate redis, ObjectMapper json) {
        this.store = store;
        this.sender = sender;
        this.delivery = new ChannelReplyDelivery(store, sender);
        this.relay = new WecomReplyRelay(sharded, redis, json, store);
    }

    @EventListener
    void reserve(ChannelReplyPending event) {
        if (event.workspace() == null || event.task() == null) return;
        store.resolve(event.workspace(), event.task()).ifPresent(store::reserve);
    }

    @EventListener
    void event(WorkspaceEvent event) {
        if (!running || event.workspaceId() == null || event.payload() == null) return;
        var payload = event.payload();
        if (Boolean.TRUE.equals(payload.get("retry_pending"))) return;
        Kind kind = switch (event.type()) {
            case "task:message" -> "text".equals(payload.get("type")) ? Kind.STREAM : null;
            case "chat:done", "task:failed", "task:cancelled" -> Kind.TERMINAL;
            default -> null;
        };
        if (kind == null) return;
        UUID task = uuid(payload.get("task_id"));
        UUID session = uuid(payload.get("chat_session_id"));
        if (task == null || (session == null && kind == Kind.STREAM && payload.containsKey("issue_id"))) return;
        enqueue(new Job(event.workspaceId(), session, task, kind, null));
    }

    @EventListener
    void relayed(WecomRelayFrame frame) {
        if (!running) return;
        relay.parse(frame).filter(request -> sender.ownsConnection(request.installation())).ifPresent(request ->
                enqueue(new Job(request.workspace(), request.session(), request.task(), Kind.RELAY, request.installation())));
    }

    @Bean
    ReplicaJob recoverChannelDeliveries() {
        return new ReplicaJob("channel-replies", Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(20), () -> {
            if (!running) return;
            for (UUID task : store.recoverable(sender.ownedWecomInstallations())) {
                var target = store.resolve(null, task).orElse(null);
                if (target != null && (!"wecom".equals(target.platform()) || sender.ownsConnection(target.installation()))) {
                    enqueue(new Job(target.workspace(), target.session(), task, Kind.RECOVER, target.installation()));
                }
            }
        });
    }

    private synchronized void enqueue(Job job) {
        if (!running) return;
        var queue = queues.get(job.lane());
        if (queue != null) {
            if (queue.stream().anyMatch(other -> job.task().equals(other.task()) &&
                    other.kind() != Kind.STREAM && job.kind() != Kind.STREAM)) return;
            if (job.kind() == Kind.STREAM && queue.size() > 1 && job.equals(queue.peekLast())) return;
        }
        if (pending >= MAX_QUEUED || (queue != null && queue.size() >= MAX_PER_SESSION)) {
            if (job.kind() != Kind.STREAM) LOG.warn("Channel reply queue full for task {}", job.task());
            return;
        }
        if (queue == null) {
            queue = new ArrayDeque<>();
            queues.put(job.lane(), queue);
        }
        queue.addLast(job);
        pending++;
        if (queue.size() == 1) executor.submit(() -> drain(job));
    }

    private void drain(Job first) {
        Job job = first;
        while (job != null) {
            try {
                process(job);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException error) {
                LOG.warn("Channel reply deferred for task {} ({})", job.task(), error.getClass().getSimpleName());
            }
            synchronized (this) {
                var queue = queues.get(job.lane());
                if (queue == null || queue.peekFirst() != job) return;
                pending--;
                queue.removeFirst();
                if (queue.isEmpty()) queues.remove(job.lane());
                job = queue.peekFirst();
            }
        }
    }

    private void process(Job job) throws InterruptedException {
        long deadline = System.nanoTime() + MAX_RETRY.toNanos();
        while (!Thread.currentThread().isInterrupted()) {
            Duration wait;
            slots.acquire();
            try {
                var target = store.resolve(job.workspace(), job.task()).orElse(null);
                if (target == null || job.session() != null && !job.session().equals(target.session())
                        || job.installation() != null && !job.installation().equals(target.installation())) return;
                wait = send(job.kind(), target);
            } finally {
                slots.release();
            }
            if (wait.isZero() || !running || wait.compareTo(Duration.ofNanos(deadline - System.nanoTime())) > 0) return;
            Thread.sleep(wait);
        }
    }

    private Duration send(Kind kind, Target target) throws InterruptedException {
        if (kind == Kind.STREAM) {
            if (!"telegram".equals(target.platform()) || !"running".equals(target.status())) return Duration.ZERO;
            delivery.partial(target, store.partialText(target));
            return Duration.ZERO;
        }
        if (!"wecom".equals(target.platform())) {
            return kind == Kind.RELAY ? Duration.ZERO : delivery.terminal(target);
        }
        if (sender.ownsConnection(target.installation())) return relay.deliver(target, delivery);
        if (kind != Kind.TERMINAL) return Duration.ZERO;
        // A successful XADD cannot prove the current socket holder saw the event.
        store.reserve(target);
        if ("completed".equals(target.status()) && !store.closed(target)) {
            relay.forward(target, !store.attachments(target).isEmpty());
        }
        return Duration.ZERO;
    }

    private static UUID uuid(Object raw) {
        if (raw instanceof UUID id) return id;
        try {
            return UUID.fromString(Objects.toString(raw, ""));
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    @Override
    public synchronized void start() {
        if (running) return;
        executor = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("channel-reply-", 0).factory());
        running = true;
    }

    @Override
    public void stop() {
        ExecutorService pool;
        synchronized (this) {
            if (!running) return;
            running = false;
            pool = executor;
            pool.shutdown();
        }
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) pool.shutdownNow();
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            synchronized (this) {
                if (executor == pool) {
                    queues.clear();
                    pending = 0;
                }
            }
        }
    }

    @Override public boolean isRunning() { return running; }

    // Drain while supervised sockets are still held by the replica workers.
    @Override public int getPhase() { return Integer.MAX_VALUE - 2048; }
}
