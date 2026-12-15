package ai.multica.server.chat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

class ChatQuickActionClientTest {
    private record Response(int code, Object body, Map<String, String> headers) {}

    private final ObjectMapper json = new ObjectMapper();
    private final ConcurrentLinkedQueue<Response> replies = new ConcurrentLinkedQueue<>();
    private final List<JsonNode> requests = new CopyOnWriteArrayList<>();
    private final MockEnvironment env = new MockEnvironment();
    private HttpServer server;
    private ChatQuickActionClient client;

    @BeforeEach
    void setup() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                JsonNode request = json.readTree(exchange.getRequestBody());
                requests.add(request);
                Response reply = replies.remove();
                reply.headers().forEach(exchange.getResponseHeaders()::set);
                byte[] bytes = json.writeValueAsBytes(reply.body());
                exchange.sendResponseHeaders(reply.code(), bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        env.setProperty("MULTICA_LLM_BASE_URL", "http://127.0.0.1:" + server.getAddress().getPort() + "/v1/");
    }

    @AfterEach
    void cleanup() {
        if (client != null) client.close();
        server.stop(0);
    }

    private String generate() throws Exception {
        return client.generate("input", System.nanoTime() + Duration.ofSeconds(8).toNanos());
    }

    private Response answer(String finish, String content) {
        return new Response(200, Map.of("choices", List.of(
                Map.of("finish_reason", finish, "message", Map.of("content", content)))), Map.of());
    }

    @Test
    void compatibilityFallbacksAreIndependentOfTransportRetries() throws Exception {
        env.setProperty("MULTICA_LLM_MAX_RETRIES", "0");
        env.setProperty("MULTICA_LLM_DISABLE_THINKING", "true");
        client = new ChatQuickActionClient(env, json);
        assertThat(client.enabled()).isTrue();
        replies.add(new Response(400, Map.of("error", Map.of(
                "param", "max_completion_tokens", "code", "unsupported_parameter")), Map.of()));
        replies.add(new Response(400, Map.of("error", Map.of(
                "param", "reasoning_effort", "message", "Unsupported parameter: reasoning_effort")), Map.of()));
        replies.add(answer("stop", "{\"actions\":[]}"));
        assertThat(generate()).isEqualTo("{\"actions\":[]}");
        assertThat(requests).hasSize(3);
        JsonNode first = requests.getFirst();
        assertThat(first.required("max_completion_tokens").asInt()).isEqualTo(2048);
        assertThat(first.required("reasoning_effort").asText()).isEqualTo("none");
        assertThat(first.has("temperature")).isFalse();
        assertThat(first.requiredAt("/response_format/type").asText()).isEqualTo("json_object");
        assertThat(first.requiredAt("/chat_template_kwargs/enable_thinking").booleanValue()).isFalse();
        assertThat(first.requiredAt("/messages/0/content").asText()).isEqualTo(ChatQuickActionText.SYSTEM);
        assertThat(first.requiredAt("/messages/1/content").asText()).isEqualTo("input");
        assertThat(requests.get(1).required("max_tokens").asInt()).isEqualTo(2048);
        assertThat(requests.getLast().has("reasoning_effort")).isFalse();
        assertThat(requests.getLast().has("max_completion_tokens")).isFalse();
    }

    @Test
    void retriesRateLimitsButRejectsIncompleteOutputAndNonRetryableErrors() throws Exception {
        env.setProperty("MULTICA_LLM_MAX_RETRIES", "1");
        env.setProperty("MULTICA_LLM_DEFAULT_MODEL", "local");
        client = new ChatQuickActionClient(env, json);
        replies.add(new Response(429, Map.of(), Map.of("retry-after-ms", "1")));
        replies.add(answer("stop", "[]"));
        assertThat(generate()).isEqualTo("[]");
        assertThat(requests).hasSize(2);
        assertThat(requests.getFirst().required("temperature").asDouble()).isEqualTo(0.3);
        assertThat(requests.getFirst().has("chat_template_kwargs")).isFalse();
        replies.add(answer("length", "[]"));
        replies.add(answer("stop", "  "));
        replies.add(new Response(500, Map.of(), Map.of("x-should-retry", "false")));
        replies.add(new Response(400, Map.of("error", Map.of(
                "param", "max_completion_tokens", "code", "invalid_value")), Map.of()));
        for (int i = 0; i < 4; i++) assertThatThrownBy(this::generate).isInstanceOf(IOException.class);
        assertThat(requests).hasSize(6);
    }

    @Test
    void deadlineAppliesAcrossAttemptsAndBeforeRequestDispatch() throws Exception {
        client = new ChatQuickActionClient(env, json);
        replies.add(new Response(503, Map.of(), Map.of("Retry-After", "120")));
        assertThatThrownBy(this::generate).isInstanceOf(HttpTimeoutException.class);
        assertThatThrownBy(() -> client.generate("input", System.nanoTime() - 1))
                .isInstanceOf(HttpTimeoutException.class);
        assertThat(requests).hasSize(1);
    }

    @Test
    void validatesConfigurationEvenWhenDisabled() {
        var empty = new MockEnvironment();
        assertThat(new ChatQuickActionClient(empty, json).enabled()).isFalse();
        for (String value : List.of("-1", "6", "one")) {
            assertThatThrownBy(() -> new ChatQuickActionClient(
                    empty.withProperty("MULTICA_LLM_MAX_RETRIES", value), json))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("MULTICA_LLM_MAX_RETRIES");
        }
        empty.setProperty("MULTICA_LLM_MAX_RETRIES", "0");
        empty.setProperty("MULTICA_LLM_DISABLE_THINKING", "sometimes");
        assertThatThrownBy(() -> new ChatQuickActionClient(empty, json)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("MULTICA_LLM_DISABLE_THINKING");
    }
}
