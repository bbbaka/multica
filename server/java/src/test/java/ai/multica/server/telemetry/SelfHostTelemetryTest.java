package ai.multica.server.telemetry;

import static ai.multica.server.telemetry.TelemetryWorker.Delivery.ACCEPTED;
import static ai.multica.server.telemetry.TelemetryWorker.Delivery.RETRY;
import static ai.multica.server.telemetry.TelemetryWorker.Delivery.STOP_FOR_DAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.mock.env.MockEnvironment;

class SelfHostTelemetryTest {
    @Test
    void optOutPrecedesStoreAndTransportCreation() {
        for (var value : List.of("1", " TRUE ", "True", " true\n")) {
            assertThat(SelfHostTelemetry.enabled(value)).isFalse();
            var database = mock(JdbcConnectionDetails.class);
            var worker = new SelfHostTelemetry(new MockEnvironment().withProperty("DO_NOT_TRACK", value), database);
            worker.start();
            worker.stop();
            verifyNoInteractions(database);
        }
        for (var value : List.of("", "0", "false", "yes")) {
            assertThat(SelfHostTelemetry.enabled(value)).isTrue();
        }
    }

    @Test
    void bucketLimitsAndReleaseAllowlistDoNotLeakBuildDetails() {
        assertThat(List.of(-1, 0, 1, 2, 5, 6, 20, 21, 100, 101, 999999).stream()
                .map(InstanceSnapshot::bucket)).containsExactly(
                        "0", "0", "1", "2-5", "2-5", "6-20", "6-20", "21-100", "21-100", "101+", "101+");
        assertThat(InstanceSnapshot.tasks(-1)).isZero();
        assertThat(InstanceSnapshot.tasks(Long.MAX_VALUE)).isEqualTo(1_000_000);
        assertThat(InstanceSnapshot.version(" 0.0.0-rc.99 ")).isEqualTo("v0.0.0-rc.99");
        assertThat(InstanceSnapshot.version("v9999.2.3-alpha")).isEqualTo("v9999.2.3-alpha");
        for (String build : List.of("dev", "v1.2.3+build", "v01.2.3", "1.2.3-beta.0", "1.2.3-rc.1000",
                "custom/branch", "1.2.3-snapshot", "10000.1.0", "1.2.3-rc.01")) {
            assertThat(InstanceSnapshot.version(build)).isEqualTo("unknown");
        }
    }

    @Test
    void scheduleUsesUnsignedBigEndianJitterAndClipsAtSixHours() {
        var instance = UUID.fromString("a0b0c0d0-1111-4222-8333-444455556666");
        var day = LocalDate.of(2026, 4, 17);
        var midnight = day.atStartOfDay(ZoneOffset.UTC).toInstant();
        assertThat(TelemetryWorker.scheduledAt(instance, day)).isEqualTo(midnight.plusNanos(9_699_168_348_087L));
        assertThat(TelemetryWorker.backoff(instance, day, 0)).isEqualTo(Duration.ofNanos(65_887_372_869L));
        assertThat(TelemetryWorker.backoff(instance, day, 2)).isEqualTo(Duration.ofNanos(132_839_690_333L));
        assertThat(TelemetryWorker.backoff(instance, day, 9)).isEqualTo(Duration.ofNanos(17_751_320_927_040L));
        assertThat(TelemetryWorker.backoff(instance, day, 10)).isEqualTo(Duration.ofHours(6));
        assertThat(TelemetryWorker.backoff(instance, day, Integer.MAX_VALUE)).isEqualTo(Duration.ofHours(6));
    }

    @Test
    void onlyAcceptedCommitsAndRedirectsNeverForwardTheBody() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        List<String> requests = new CopyOnWriteArrayList<>();
        var root = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/");
        var body = new byte[] {'{', '}'};
        server.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                requests.add(exchange.getRequestMethod() + " " + path + " "
                        + exchange.getRequestHeaders().getFirst("Content-Type") + " "
                        + new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                exchange.getResponseHeaders().add("Location", "/202");
                exchange.sendResponseHeaders(Integer.parseInt(path.substring(1)), -1);
            }
        });
        server.start();
        try (var client = HttpClient.newHttpClient()) {
            assertThat(SelfHostTelemetry.send(client, root.resolve("202"), body)).isEqualTo(ACCEPTED);
            for (String code : List.of("429", "500", "503")) {
                assertThat(SelfHostTelemetry.send(client, root.resolve(code), body)).isEqualTo(RETRY);
            }
            for (String code : List.of("200", "204", "307", "400")) {
                assertThat(SelfHostTelemetry.send(client, root.resolve(code), body)).isEqualTo(STOP_FOR_DAY);
            }
            assertThat(requests).hasSize(8).allMatch(s -> s.startsWith("POST /") && s.endsWith(" application/json {}"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void cancellingTheWorkerInterruptsAnInFlightRequest() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        server.createContext("/", exchange -> {
            try (exchange) {
                entered.countDown();
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        var interrupted = new AtomicBoolean();
        try (var client = HttpClient.newHttpClient(); var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var call = executor.submit(() -> {
                try {
                    var target = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/");
                    SelfHostTelemetry.send(client, target, new byte[0]);
                } catch (InterruptedException e) {
                    interrupted.set(true);
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();
            call.cancel(true);
        } finally {
            release.countDown();
            server.stop(0);
        }
        assertThat(interrupted).isTrue();
    }
}
