package ai.multica.server.daemon;

import ai.multica.server.channels.GitHubAndVcsService;
import ai.multica.server.daemon.QoderConnections.Target;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.stereotype.Component;

/** Process leadership is shared with the Go server. Every workspace also has a revision-fenced execution lease. */
@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_WORKERS", havingValue = "true")
final class QoderSupervisor implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(QoderSupervisor.class);
    private static final Duration RECONCILE = Duration.ofSeconds(5);
    private static final Duration POLL = Duration.ofSeconds(3);
    private final DataSource elections;
    private final QoderConnections store;
    private final GitHubAndVcsService github;
    private final ObjectMapper json;
    private Thread supervisor;

    @Autowired
    QoderSupervisor(JdbcConnectionDetails database, QoderConnections store, GitHubAndVcsService github, ObjectMapper json) {
        this(electionSource(database), store, github, json);
    }

    QoderSupervisor(DriverManagerDataSource elections, QoderConnections store, GitHubAndVcsService github, ObjectMapper json) {
        this.elections = elections;
        this.store = store;
        this.github = github;
        this.json = json;
    }

    private static DriverManagerDataSource electionSource(JdbcConnectionDetails database) {
        // A session lock must never return to a connection pool. Closing this connection ends leadership.
        var source = new DriverManagerDataSource(database.getJdbcUrl(), database.getUsername(), database.getPassword());
        var limits = new Properties();
        limits.setProperty("connectTimeout", "5");
        limits.setProperty("socketTimeout", "15");
        source.setConnectionProperties(limits);
        return source;
    }

    @EventListener
    void ready(ApplicationReadyEvent event) {
        if (event.getApplicationContext() instanceof ServletWebServerApplicationContext web) {
            start("http://127.0.0.1:" + web.getWebServer().getPort());
        }
    }

    synchronized void start(String url) {
        if (supervisor != null || !store.configured()) return;
        supervisor = Thread.ofVirtual().name("qoder-supervisor").start(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    elect(url);
                } catch (SQLException | RuntimeException failure) {
                    if (!Thread.currentThread().isInterrupted()) {
                        LOG.warn("Managed runtime leadership unavailable ({})", failure.getClass().getSimpleName());
                    }
                }
                if (!pause(RECONCILE)) return;
            }
        });
    }

    private void elect(String url) throws SQLException {
        try (var connection = elections.getConnection()) {
            var leader = JdbcClient.create(new SingleConnectionDataSource(connection, true));
            if (!leader.sql("SELECT pg_try_advisory_lock(71243,8191)").query(Boolean.class).single()) return;
            Map<Target, Thread> workers = new HashMap<>();
            Map<Target, Retry> retries = new HashMap<>();
            try {
                do {
                    reconcile(url, leader, workers, retries);
                } while (pause(RECONCILE));
            } finally {
                workers.values().forEach(Thread::interrupt);
                workers.values().forEach(QoderSupervisor::join);
            }
        }
    }

    private record Retry(int count, Instant after) {}

    private void reconcile(String url, JdbcClient leader, Map<Target, Thread> workers, Map<Target, Retry> retries) {
        Map<UUID, Target> desired = store.refresh(leader);
        retries.keySet().removeIf(target -> !target.equals(desired.get(target.workspace())));
        var iterator = workers.entrySet().iterator();
        while (iterator.hasNext()) {
            var entry = iterator.next();
            Target target = entry.getKey();
            Thread worker = entry.getValue();
            if (!target.equals(desired.get(target.workspace()))) {
                worker.interrupt();
                join(worker);
                iterator.remove();
            } else if (!worker.isAlive()) {
                iterator.remove();
                int failures = retries.containsKey(target) ? retries.get(target).count() + 1 : 1;
                retries.put(target, new Retry(failures, Instant.now().plusSeconds(10L << Math.min(failures - 1, 5))));
            }
        }
        if (Thread.currentThread().isInterrupted()) return;
        store.cleanupInactive(leader);
        for (Target target : desired.values()) {
            if (Thread.currentThread().isInterrupted()) return;
            Retry retry = retries.get(target);
            if (workers.containsKey(target) || (retry != null && Instant.now().isBefore(retry.after()))) continue;
            workers.put(target, Thread.ofVirtual().name("qoder-workspace-" + target.workspace())
                    .start(() -> run(url, target)));
        }
    }

    private void run(String url, Target target) {
        try {
            var session = new QoderSession(store, target, url);
            var execution = new QoderExecution(session, github, json);
            store.status(target, "starting", "");
            session.register();
            do {
                try {
                    session.poll(execution::step);
                } catch (QoderApi.Failure error) {
                    if (Thread.currentThread().isInterrupted()) return;
                    LOG.debug("Managed runtime poll will retry for workspace {} (HTTP {})", target.workspace(), error.status);
                }
            } while (pause(POLL));
        } catch (RuntimeException error) {
            if (Thread.currentThread().isInterrupted()) return;
            LOG.warn("Managed runtime stopped for workspace {} ({})", target.workspace(), error.getClass().getSimpleName());
            try {
                store.status(target, "error", error instanceof IllegalArgumentException
                        ? "invalid execution configuration" : "remote execution unavailable; retrying");
            } catch (RuntimeException failure) {
                LOG.warn("Could not update managed runtime status for workspace {}", target.workspace());
            }
        }
    }

    private static boolean pause(Duration duration) {
        try {
            Thread.sleep(duration);
            return true;
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void join(Thread thread) {
        boolean interrupted = false;
        while (thread.isAlive()) {
            try {
                thread.join();
            } catch (InterruptedException stopped) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    @EventListener(ContextClosedEvent.class)
    @PreDestroy
    @Override
    public synchronized void close() {
        if (supervisor != null) {
            supervisor.interrupt();
            join(supervisor);
            supervisor = null;
        }
    }
}
