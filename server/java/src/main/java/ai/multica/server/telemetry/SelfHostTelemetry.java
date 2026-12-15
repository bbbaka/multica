package ai.multica.server.telemetry;

import ai.multica.server.telemetry.TelemetryWorker.Delivery;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_WORKERS", havingValue = "true")
final class SelfHostTelemetry {
    private static final Logger LOG = LoggerFactory.getLogger(SelfHostTelemetry.class);
    private static final URI ENDPOINT = URI.create("https://telemetry.multica.ai/v1/telemetry/events");
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private final Environment env;
    private final JdbcConnectionDetails database;
    private Thread loop;

    SelfHostTelemetry(Environment env, JdbcConnectionDetails database) {
        this.env = env;
        this.database = database;
    }

    static boolean enabled(String raw) {
        var setting = raw.strip();
        return !"1".equals(setting) && !"true".equalsIgnoreCase(setting);
    }

    @EventListener(ApplicationReadyEvent.class)
    synchronized void start() {
        if (loop != null) return;
        if (!enabled(env.getProperty("DO_NOT_TRACK", ""))) {
            LOG.info("Self-host telemetry disabled via DO_NOT_TRACK");
            return;
        }
        var source = new DriverManagerDataSource(database.getJdbcUrl(), database.getUsername(), database.getPassword());
        var limits = new Properties();
        limits.setProperty("connectTimeout", "4");
        limits.setProperty("socketTimeout", "6");
        source.setConnectionProperties(limits);
        var version = env.getProperty("multica.version", env.getProperty("VERSION", "dev"));
        LOG.info("Self-host telemetry enabled");
        loop = Thread.ofVirtual().name("instance-telemetry").start(() -> run(source, version));
    }

    private void run(DriverManagerDataSource source, String version) {
        try (var client = HttpClient.newBuilder().connectTimeout(TIMEOUT)
                .followRedirects(HttpClient.Redirect.NEVER).build()) {
            var worker = new TelemetryWorker(source, version, body -> send(client, ENDPOINT, body));
            while (!Thread.currentThread().isInterrupted()) {
                Instant next = worker.runOnce(Instant.now());
                Thread.sleep(Duration.between(Instant.now(), next));
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    static Delivery send(HttpClient client, URI target, byte[] body) throws InterruptedException {
        var request = HttpRequest.newBuilder(target).timeout(TIMEOUT).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        try {
            var response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            try (var ignored = response.body()) {
                int status = response.statusCode();
                if (status == 202) return Delivery.ACCEPTED;
                return status == 429 || status >= 500 ? Delivery.RETRY : Delivery.STOP_FOR_DAY;
            }
        } catch (IOException error) {
            return Delivery.RETRY;
        }
    }

    @PreDestroy
    synchronized void stop() {
        if (loop == null) return;
        loop.interrupt();
        try {
            loop.join(Duration.ofSeconds(7));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
