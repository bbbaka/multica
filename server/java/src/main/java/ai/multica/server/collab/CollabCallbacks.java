package ai.multica.server.collab;

import ai.multica.server.GoJson;
import ai.multica.server.issues.CollabIssueStore;
import ai.multica.server.ops.IsolatedServer;
import ai.multica.server.reads.CollabDocStore;
import ai.multica.server.reads.ReadContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration(proxyBeanMethods = false)
class CollabCallbacks implements HttpHandler {
    private static final Logger LOG = LoggerFactory.getLogger(CollabCallbacks.class);
    private static final Pattern ROUTE = Pattern.compile("/internal/collab/(docs|issues)/([^/]+)(/store|/)?");
    private static final int MAX_BYTES = 16 << 20;
    private final byte[] secret;
    private final ObjectMapper json;
    private final CollabDocStore docs;
    private final CollabIssueStore issues;
    private final TransactionTemplate tx;

    CollabCallbacks(Environment env, ObjectMapper json, CollabDocStore docs, CollabIssueStore issues,
                    PlatformTransactionManager transactions) {
        secret = env.getProperty("COLLAB_SECRET", "").strip().getBytes(StandardCharsets.UTF_8);
        this.json = json;
        this.docs = docs;
        this.issues = issues;
        this.tx = new TransactionTemplate(transactions);
    }

    static boolean enabled(Environment env) {
        return !env.getProperty("COLLAB_INTERNAL_URL", "").isBlank() && !env.getProperty("COLLAB_SECRET", "").isBlank();
    }

    static InetSocketAddress address(Environment env) {
        if (!enabled(env)) return null;
        String address = env.getProperty("COLLAB_CALLBACK_ADDR", "").strip();
        if (address.isEmpty() && env.getProperty("MULTICA_JAVA_PRIMARY", Boolean.class, false)) address = ":8096";
        return IsolatedServer.parseAddress(address);
    }

    @Bean
    IsolatedServer collabListener(Environment env) {
        return new IsolatedServer("collab", address(env), this, 60);
    }

    @Override public void handle(HttpExchange exchange) throws IOException {
        var route = ROUTE.matcher(exchange.getRequestURI().getPath());
        if (!route.matches()) {
            exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            IsolatedServer.send(exchange, 404, "text/plain; charset=utf-8",
                    "404 page not found\n".getBytes(StandardCharsets.UTF_8));
            return;
        }
        String supplied = Objects.toString(exchange.getRequestHeaders().getFirst("X-Collab-Secret"), "");
        if (secret.length == 0 || !MessageDigest.isEqual(secret, supplied.getBytes(StandardCharsets.UTF_8))) {
            send(exchange, 401, Map.of("error", "unauthorized"));
            return;
        }
        boolean store = "/store".equals(route.group(3));
        String method = store ? "POST" : "GET";
        if (!method.equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", method);
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        boolean document = "docs".equals(route.group(1));
        String kind = document ? "doc" : "issue";
        var id = ReadContext.parseId(route.group(2));
        if (id == null) {
            send(exchange, 400, Map.of("error", "invalid " + kind + " id"));
            return;
        }
        Object response;
        try {
            if (store) {
                byte[] body = exchange.getRequestBody().readNBytes(MAX_BYTES + 1);
                if (body.length > MAX_BYTES) throw new CollabFailure(413, "request body too large");
                var input = CollabStore.decode(body, document);
                response = tx.execute(status -> document ? docs.store(id, input) : issues.store(id, input));
            } else {
                response = document ? docs.load(id) : issues.load(id);
            }
        } catch (CollabFailure e) {
            send(exchange, e.status, e.payload);
            return;
        } catch (IOException e) {
            send(exchange, 400, Map.of("error", "invalid request body"));
            return;
        } catch (RuntimeException e) {
            LOG.warn("Collaboration callback failed for {} {} ({})", kind, id, e.getClass().getSimpleName());
            String error = store ? "failed to store " + (document ? "doc" : "issue description") : "failed to load " + kind;
            send(exchange, 500, Map.of("error", error));
            return;
        }
        send(exchange, 200, response);
    }

    private void send(HttpExchange exchange, int status, Object body) throws IOException {
        String encoded = GoJson.htmlSafe(json.writeValueAsString(body)) + "\n";
        IsolatedServer.send(exchange, status, "application/json", encoded.getBytes(StandardCharsets.UTF_8));
    }
}
