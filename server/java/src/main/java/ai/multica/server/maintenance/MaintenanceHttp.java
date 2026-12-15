package ai.multica.server.maintenance;

import ai.multica.server.ops.IsolatedServer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;

@Configuration(proxyBeanMethods = false)
class MaintenanceHttp implements HttpHandler {
    private static final Pattern ROUTE = Pattern.compile(
            "/maintenance/jobs(?:/([^/]+)(?:/(advance|pause|resume|cancel|configure))?)?");
    private final MaintenanceJobs jobs;
    private final ObjectMapper mapper;

    MaintenanceHttp(MaintenanceJobs jobs, ObjectMapper mapper) {
        this.jobs = jobs;
        this.mapper = mapper;
    }

    @Bean
    IsolatedServer maintenanceListener(@Value("${MAINTENANCE_PORT:}") String port) {
        return new IsolatedServer("maintenance", address(port), this, 16);
    }

    static InetSocketAddress address(String port) {
        if (port.isEmpty()) return null;
        if (!port.matches("[0-9]{1,5}") || Integer.parseInt(port) < 1 || Integer.parseInt(port) > 65535) {
            throw new IllegalArgumentException("MAINTENANCE_PORT must be 1..65535");
        }
        return new InetSocketAddress("127.0.0.1", Integer.parseInt(port));
    }

    static final class Failure extends RuntimeException {
        final int status;
        final boolean retryable;
        JsonNode job;

        Failure(int status, String message, boolean retryable) {
            super(message);
            this.status = status;
            this.retryable = retryable;
        }

        Failure withJob(JsonNode job) {
            this.job = job;
            return this;
        }
    }

    static Failure invalid(String details) {
        return new Failure(400, "invalid maintenance request" + (details.isEmpty() ? "" : ": " + details), false);
    }

    static Failure conflict() {
        return new Failure(409, "maintenance job conflict", false);
    }

    static Failure busy() {
        return new Failure(409, "maintenance job busy", true);
    }

    static Failure databaseFailure(DataAccessException exception) {
        String state = exception.getMostSpecificCause() instanceof SQLException sql ? sql.getSQLState() : "";
        if ("55P03".equals(state)) return busy();
        if ("23505".equals(state)) return conflict();
        boolean retry = state != null && Set.of("40P01", "40001", "57014").contains(state);
        return new Failure(500, "maintenance database operation failed", retry);
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        var match = ROUTE.matcher(exchange.getRequestURI().getPath());
        if (!match.matches()) {
            text(exchange, 404, "404 page not found");
            return;
        }
        String id = match.group(1);
        String action = match.group(2);
        boolean read = id != null && action == null;
        if (read ? !Set.of("GET", "HEAD").contains(exchange.getRequestMethod()) : !"POST".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", read ? "GET, HEAD" : "POST");
            text(exchange, 405, "Method Not Allowed");
            return;
        }
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        try {
            UUID uuid = null;
            if (id != null) {
                try {
                    uuid = UUID.fromString(id);
                    if (!uuid.toString().equalsIgnoreCase(id)) throw invalid("");
                } catch (IllegalArgumentException malformed) {
                    throw invalid("");
                }
            }
            ObjectNode job;
            if (read) {
                job = jobs.get(uuid);
            } else {
                var data = exchange.getRequestBody().readNBytes(16385);
                if (data.length > 16384) throw invalid("");
                JsonNode body = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(data);
                if (body == null || body.isNull() || body.isMissingNode()) throw invalid("");
                if (!body.isObject()) throw invalid("expected JSON object");
                job = uuid == null ? jobs.create(body) : jobs.mutate(uuid, action, body);
            }
            respond(exchange, 200, job, null);
        } catch (JsonProcessingException e) {
            fail(exchange, invalid(""));
        } catch (Failure e) {
            fail(exchange, e);
        } catch (DataAccessException e) {
            fail(exchange, databaseFailure(e));
        }
    }

    private void fail(HttpExchange exchange, Failure error) throws IOException {
        respond(exchange, error.status, error.job, error);
    }

    private void respond(HttpExchange exchange, int status, JsonNode job, Failure error) throws IOException {
        var body = mapper.createObjectNode();
        if (job != null) body.set("job", job);
        if (error != null) {
            body.put("error", error.getMessage());
            if (error.retryable) body.put("retryable", true);
        }
        IsolatedServer.send(exchange, status, "application/json",
                (mapper.writeValueAsString(body) + "\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void text(HttpExchange exchange, int status, String message) throws IOException {
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        IsolatedServer.send(exchange, status, "text/plain; charset=utf-8", (message + "\n").getBytes(StandardCharsets.UTF_8));
    }
}
