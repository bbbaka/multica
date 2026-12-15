package ai.multica.server.chat;

import ai.multica.server.ProviderResponses;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** The JSON completion contract used by the chat suggestion pass in server/pkg/llm. */
@Component
final class ChatQuickActionClient {
    private static final String DEFAULT_MODEL = "gpt-6-luna";
    private static final int MAX_RESPONSE_BYTES = 1 << 20;
    private final ObjectMapper json;
    private final HttpClient client;
    private final String endpoint;
    private final String key;
    private final String model;
    private final int retries;
    private final boolean disableThinking;

    ChatQuickActionClient(Environment env, ObjectMapper json) {
        this.json = json;
        key = env.getProperty("MULTICA_LLM_API_KEY", "").strip();
        String base = env.getProperty("MULTICA_LLM_BASE_URL", "").strip();
        String configured = env.getProperty("MULTICA_LLM_DEFAULT_MODEL", "").strip();
        model = configured.isEmpty() ? DEFAULT_MODEL : configured;
        String retrySetting = env.getProperty("MULTICA_LLM_MAX_RETRIES", "").strip();
        try {
            retries = retrySetting.isEmpty() ? 2 : Integer.parseInt(retrySetting);
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("MULTICA_LLM_MAX_RETRIES must be an integer between 0 and 5");
        }
        if (retries < 0 || retries > 5) {
            throw new IllegalArgumentException("MULTICA_LLM_MAX_RETRIES must be between 0 and 5");
        }
        disableThinking = switch (env.getProperty("MULTICA_LLM_DISABLE_THINKING", "").strip().toLowerCase(Locale.ROOT)) {
            case "", "0", "false" -> false;
            case "1", "true" -> true;
            default -> throw new IllegalArgumentException("MULTICA_LLM_DISABLE_THINKING must be true, false, 1 or 0");
        };
        client = key.isEmpty() && base.isEmpty() ? null : HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(4)).followRedirects(HttpClient.Redirect.NEVER).build();
        endpoint = (base.isEmpty() ? "https://api.openai.com/v1" : base.replaceFirst("/+$", "")) + "/chat/completions";
    }

    @PreDestroy
    void close() {
        if (client != null) client.shutdownNow();
    }

    boolean enabled() {
        return client != null;
    }

    String generate(String prompt, long deadline) throws IOException, InterruptedException {
        if (!enabled()) throw new IOException("Chat suggestions are disabled");
        var body = json.createObjectNode().put("model", model).put("max_completion_tokens", 2048);
        body.putObject("response_format").put("type", "json_object");
        var messages = body.putArray("messages");
        messages.addObject().put("role", "system").put("content", ChatQuickActionText.SYSTEM);
        messages.addObject().put("role", "user").put("content", prompt);
        String family = model.toLowerCase(Locale.ROOT);
        if (family.equals(DEFAULT_MODEL) || family.equals("gpt-5.6") || family.startsWith("gpt-5.6-")) {
            body.put("reasoning_effort", "none");
        } else {
            body.put("temperature", 0.3);
        }
        if (disableThinking) body.putObject("chat_template_kwargs").put("enable_thinking", false);

        for (int changes = 0; ; changes++) {
            var response = send(json.writeValueAsBytes(body), deadline);
            if (response.statusCode() == 400 && changes < 2
                    && adaptUnsupportedParameter(body, json.readTree(response.body()).path("error"))) continue;
            if (response.statusCode() / 100 != 2) throw new IOException("Chat completion was unsuccessful");
            JsonNode choice = json.readTree(response.body()).path("choices").path(0);
            JsonNode content = choice.path("message").path("content");
            if ("length".equals(choice.path("finish_reason").asText())
                    || !content.isTextual() || content.textValue().isBlank()) {
                throw new IOException("Chat completion did not return a complete answer");
            }
            return content.textValue();
        }
    }

    private static boolean adaptUnsupportedParameter(ObjectNode body, JsonNode error) {
        String code = error.path("code").asText("");
        if (!"unsupported_parameter".equals(code) && !(code.isEmpty()
                && error.path("message").asText("").strip().toLowerCase(Locale.ROOT)
                        .startsWith("unsupported parameter"))) return false;
        return switch (error.path("param").asText("")) {
            case "max_completion_tokens" -> {
                JsonNode tokens = body.remove("max_completion_tokens");
                if (tokens != null) body.set("max_tokens", tokens);
                yield tokens != null;
            }
            case "reasoning_effort" -> body.remove("reasoning_effort") != null;
            default -> false;
        };
    }

    private HttpResponse<byte[]> send(byte[] body, long deadline) throws IOException, InterruptedException {
        for (int attempt = 0; ; attempt++) {
            Duration remaining = Duration.ofNanos(deadline - System.nanoTime());
            if (!remaining.isPositive()) throw new HttpTimeoutException("Chat suggestion deadline exceeded");
            var builder = HttpRequest.newBuilder(URI.create(endpoint)).timeout(remaining)
                    .header("Content-Type", "application/json").header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body));
            if (!key.isEmpty()) builder.header("Authorization", "Bearer " + key);
            HttpHeaders headers = null;
            try {
                var response = client.send(builder.build(), ProviderResponses.bounded(MAX_RESPONSE_BYTES, remaining));
                if (attempt == retries || !retryable(response)) return response;
                headers = response.headers();
            } catch (IOException failure) {
                if (attempt == retries) throw failure;
            }
            long delay = retryDelayMillis(headers, attempt);
            if (delay >= Duration.ofNanos(deadline - System.nanoTime()).toMillis()) {
                throw new HttpTimeoutException("Retry exceeds the chat suggestion deadline");
            }
            Thread.sleep(delay);
        }
    }

    private static boolean retryable(HttpResponse<?> response) {
        int status = response.statusCode();
        if (status / 100 == 2) return false;
        return switch (response.headers().firstValue("x-should-retry").orElse("")) {
            case "true" -> true;
            case "false" -> false;
            default -> status == 408 || status == 409 || status == 429 || status >= 500;
        };
    }

    private static long retryDelayMillis(HttpHeaders headers, int attempt) {
        if (headers != null) {
            try {
                String millis = headers.firstValue("retry-after-ms").orElse("");
                if (!millis.isEmpty()) return Math.max(0, Long.parseLong(millis));
                String value = headers.firstValue("Retry-After").orElse("");
                if (value.matches("[0-9]+")) return Math.multiplyExact(1000L, Long.parseLong(value));
                if (!value.isEmpty()) {
                    Instant retryAt = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                    return Math.max(0, Duration.between(Instant.now(), retryAt).toMillis());
                }
            } catch (NumberFormatException | ArithmeticException | DateTimeParseException ignored) {
                // An invalid hint falls back to the same backoff as an absent one.
            }
        }
        long ceiling = Math.min(8000, 500L << attempt);
        return ThreadLocalRandom.current().nextLong(ceiling * 3 / 4, ceiling + 1);
    }
}
