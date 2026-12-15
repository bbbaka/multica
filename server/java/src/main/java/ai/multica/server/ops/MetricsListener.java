package ai.multica.server.ops;

import ai.multica.server.DatabaseReads;
import ai.multica.server.channels.media.ChannelMediaReconciler;
import ai.multica.server.ws.RealtimeMetrics;
import com.sun.net.httpserver.HttpExchange;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.CounterWithCallback;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.core.metrics.GaugeWithCallback;
import io.prometheus.metrics.core.metrics.Histogram;
import io.prometheus.metrics.core.metrics.Info;
import io.prometheus.metrics.expositionformats.OpenMetricsTextFormatWriter;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;
import java.util.function.ToIntFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerMapping;

@Configuration(value = "metricsConfiguration", proxyBeanMethods = false)
@ConditionalOnProperty(name = "METRICS_ADDR")
class MetricsListener {
    private static final Logger LOG = LoggerFactory.getLogger(MetricsListener.class);
    private final PrometheusRegistry registry = new PrometheusRegistry();
    private final InetSocketAddress address;

    MetricsListener(@Value("${METRICS_ADDR:}") String address, @Value("${VERSION:dev}") String version,
            @Value("${COMMIT:unknown}") String commit, DatabaseReads reads, RealtimeMetrics realtime,
            ChannelMediaReconciler media) {
        this.address = IsolatedServer.parseAddress(address);
        if (this.address == null) return;
        if (this.address.isUnresolved() || !this.address.getAddress().isLoopbackAddress()) {
            LOG.warn("Metrics listener is reachable beyond loopback. Restrict it to the monitoring network.");
        }
        JvmMetrics.builder().register(registry);
        Info.builder().name("multica_build").help("Build information for the Multica server binary.")
                .labelNames("version", "commit").register(registry)
                .setLabelValues(version.isBlank() ? "dev" : version, commit.isBlank() ? "unknown" : commit);
        poolMetric(reads, "acquired_conns", active(HikariPoolMXBean::getActiveConnections));
        poolMetric(reads, "idle_conns", active(HikariPoolMXBean::getIdleConnections));
        poolMetric(reads, "total_conns", active(HikariPoolMXBean::getTotalConnections));
        poolMetric(reads, "max_conns", HikariDataSource::getMaximumPoolSize);
        CounterWithCallback.builder().name("multica_db_read_routes_total")
                .help("Routing decisions including replica selection and primary retry.")
                .labelNames("business", "role", "reason")
                .callback(callback -> reads.routes().forEach((route, count) ->
                        callback.call(count, route.business(), route.role(), route.reason())))
                .register(registry);
        for (String key : media.counters().keySet()) {
            CounterWithCallback.builder().name("multica_channel_media_reconciler_" + key + "_total")
                    .help("Channel media reconciliation " + key + ".")
                    .callback(callback -> callback.call(media.counters().get(key))).register(registry);
        }
        GaugeWithCallback.builder().name("multica_realtime_active_connections").help("Current realtime connections.")
                .callback(callback -> callback.call(realtime.activeConnections())).register(registry);
        GaugeWithCallback.builder().name("multica_daemonws_active_connections").help("Current daemon connections.")
                .callback(callback -> callback.call(realtime.daemonSnapshot().get("active_connections"))).register(registry);
        for (String key : Set.of("connects_total", "disconnects_total", "slow_evictions_total",
                "messages_sent_total", "messages_dropped_total", "inbound_too_large_total")) {
            CounterWithCallback.builder().name("multica_realtime_" + key).help("Realtime " + key + ".")
                    .callback(callback -> callback.call(((Number) realtime.snapshot().get(key)).longValue())).register(registry);
        }
        for (String key : Set.of("connects_total", "disconnects_total", "slow_evictions_total")) {
            CounterWithCallback.builder().name("multica_daemonws_" + key).help("Daemon WebSocket " + key + ".")
                    .callback(callback -> callback.call(realtime.daemonSnapshot().get(key))).register(registry);
        }
    }

    private static ToIntFunction<HikariDataSource> active(ToIntFunction<HikariPoolMXBean> measure) {
        return source -> {
            var stats = source.getHikariPoolMXBean();
            return stats == null ? 0 : measure.applyAsInt(stats);
        };
    }

    private void poolMetric(DatabaseReads reads, String name, ToIntFunction<HikariDataSource> measure) {
        GaugeWithCallback.builder().name("multica_db_pool_" + name).help("Database pool " + name + ".")
                .labelNames("role").callback(callback -> reads.pools().forEach((role, source) -> {
                    callback.call(measure.applyAsInt(source), role);
                })).register(registry);
    }

    @Bean
    IsolatedServer metricsListener() {
        return new IsolatedServer("metrics", address, this::scrape, 5);
    }

    private void scrape(HttpExchange exchange) throws IOException {
        if (!"/metrics".equals(exchange.getRequestURI().getPath())) {
            IsolatedServer.send(exchange, 404, "text/plain; charset=utf-8", "404 page not found\n".getBytes(StandardCharsets.UTF_8));
            return;
        }
        String accept = exchange.getRequestHeaders().getFirst("Accept");
        var buffer = new ByteArrayOutputStream();
        boolean open = accept != null && accept.contains("application/openmetrics-text");
        if (open) new OpenMetricsTextFormatWriter(false, false).write(buffer, registry.scrape());
        else new PrometheusTextFormatWriter(false).write(buffer, registry.scrape());
        String type = open ? "application/openmetrics-text; version=1.0.0; charset=utf-8"
                : "text/plain; version=0.0.4; charset=utf-8";
        IsolatedServer.send(exchange, 200, type, buffer.toByteArray());
    }

    @Bean
    @Order(-1)
    OncePerRequestFilter httpMetricsFilter() {
        return new HttpMetricsFilter(registry, address != null);
    }

    private static final class HttpMetricsFilter extends OncePerRequestFilter {
        private static final Set<String> PROBES = Set.of("/health", "/readyz", "/healthz");
        private static final Set<String> PLATFORMS = Set.of("server", "web", "desktop", "cli", "daemon", "mobile", "ios");
        private static final Set<String> VERBS = Set.of("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS");
        private static final Set<String> CLIENT_ROUTES = Set.of("/api/daemon/heartbeat", "/api/daemon/workspaces",
                "/api/daemon/runtimes/{runtimeId}/tasks/claim", "/api/daemon/tasks/{taskId}/status",
                "/api/daemon/tasks/{taskId}/messages", "/api/daemon/tasks/{taskId}/supplements/claim", "/api/issues/{id}",
                "/api/issues/{id}/children", "/api/issues/{id}/comments", "/api/issues/{id}/timeline",
                "/api/issues/{id}/task-runs", "/api/issues/{id}/wakeups", "/api/issues/{id}/system-wakeups",
                "/api/issues/{id}/environments", "/api/issues/table/rows", "/api/issue-wakeup-summaries");
        private final boolean enabled;
        private final Counter requests;
        private final Counter byClient;
        private final Gauge inFlight;
        private final Histogram duration;

        HttpMetricsFilter(PrometheusRegistry registry, boolean enabled) {
            this.enabled = enabled;
            requests = Counter.builder().name("multica_http_requests_total").help("Completed API requests.")
                    .labelNames("method", "route", "status").register(registry);
            byClient = Counter.builder().name("multica_http_requests_by_client_total").help("Requests by client.")
                    .labelNames("platform", "method", "route", "task_bound").register(registry);
            inFlight = Gauge.builder().name("multica_http_in_flight_requests").help("Active API requests.").register(registry);
            duration = Histogram.builder().name("multica_http_request_duration_seconds").help("API response latency.")
                    .labelNames("method", "route", "status").classicOnly()
                    .classicUpperBounds(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10).register(registry);
        }

        @Override
        protected boolean shouldNotFilter(HttpServletRequest request) {
            return !enabled || PROBES.contains(request.getRequestURI());
        }

        @Override
        protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                throws IOException, ServletException {
            inFlight.inc();
            long start = System.nanoTime();
            try {
                chain.doFilter(request, response);
            } finally {
                inFlight.dec();
                var pattern = request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE);
                String route = pattern == null ? "unmatched" : pattern.toString();
                String method = VERBS.contains(request.getMethod()) ? request.getMethod() : "other";
                String status = Integer.toString(response.getStatus());
                requests.labelValues(method, route, status).inc();
                duration.labelValues(method, route, status).observe((System.nanoTime() - start) / 1e9);
                String platform = request.getHeader("X-Client-Platform");
                platform = platform == null ? "" : platform.strip().toLowerCase(Locale.ROOT);
                String task = request.getHeader("X-Task-ID");
                byClient.labelValues(PLATFORMS.contains(platform) ? platform : "unknown", method,
                        CLIENT_ROUTES.contains(route) ? route : "other", Boolean.toString(task != null && !task.isEmpty())).inc();
            }
        }
    }
}
