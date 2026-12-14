package ai.multica.server.reads;

import ai.multica.server.reads.SearchIndexReads.Failure;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;

@Component
class SearchIndexLimits {
    private final Semaphore bootstrap = new Semaphore(4);
    private final Semaphore changes = new Semaphore(16);
    private final Semaphore oversized = new Semaphore(2);
    private final ConcurrentHashMap<UUID, Instant> declined = new ConcurrentHashMap<>();

    void manifestTimedOut(UUID workspace) {
        declined.put(workspace, Instant.now().plusSeconds(3600));
    }

    void bootstrap(UUID workspace, boolean manifest) {
        if (manifest && declined.computeIfPresent(workspace,
                (id, until) -> Instant.now().isAfter(until) ? null : until) != null) {
            throw new Failure(404, SearchIndexReads.TOO_LARGE);
        }
        acquire(bootstrap, "bootstrap", 2);
    }

    void changes() {
        acquire(changes, "changes", 2);
    }

    void oversized() {
        acquire(oversized, "oversized", 0);
    }

    // Hold the permit through JSON serialization. A workspace access retry shares the same lease.
    private void acquire(Semaphore slots, String name, int wait) {
        RequestAttributes request = RequestContextHolder.currentRequestAttributes();
        String key = getClass().getName() + "." + name;
        if (request.getAttribute(key, RequestAttributes.SCOPE_REQUEST) != null) {
            return;
        }
        try {
            if (slots.tryAcquire(wait, TimeUnit.SECONDS)) {
                request.setAttribute(key, true, RequestAttributes.SCOPE_REQUEST);
                request.registerDestructionCallback(key, slots::release, RequestAttributes.SCOPE_REQUEST);
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        throw new Failure(503, "search index is busy; retry later");
    }
}
