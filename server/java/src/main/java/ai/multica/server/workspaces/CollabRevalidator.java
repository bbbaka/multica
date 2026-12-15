package ai.multica.server.workspaces;

import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;

/**
 * Best-effort asynchronous notifier to the Hocuspocus collab service ({@code /internal/revalidate})
 * when workspace, member, project, or document access changes or closes.
 */
@Service
class CollabRevalidator implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(CollabRevalidator.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final URI revalidateUri;
    private final String secret;
    private final HttpClient http;
    private final ObjectMapper json;

    CollabRevalidator(Environment env, ObjectMapper json) {
        this.json = json;
        String baseUrl = env.getProperty("COLLAB_INTERNAL_URL", "").strip();
        String configuredSecret = env.getProperty("COLLAB_SECRET", "").strip();
        if (!baseUrl.isEmpty() && !configuredSecret.isEmpty()) {
            String trimmed = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
            URI parsed = null;
            try {
                parsed = URI.create(trimmed + "/internal/revalidate");
            } catch (IllegalArgumentException e) {
                LOG.warn("Invalid COLLAB_INTERNAL_URL, collab revalidation disabled");
            }
            this.revalidateUri = parsed;
            this.secret = configuredSecret;
            this.http = parsed != null
                    ? HttpClient.newBuilder()
                            .connectTimeout(TIMEOUT)
                            .followRedirects(HttpClient.Redirect.NEVER)
                            .build()
                    : null;
        } else {
            this.revalidateUri = null;
            this.secret = "";
            this.http = null;
        }
    }

    boolean enabled() {
        return http != null && revalidateUri != null;
    }

    @EventListener
    void onProjectAccessChange(WorkspaceEvent event) {
        if (!enabled() || event.workspaceId() == null) return;
        switch (event.type()) {
            case "project:updated", "project:members_changed", "project:deleted" -> revalidateIssues(event.workspaceId());
            case "issue:updated" -> {
                if (!Boolean.TRUE.equals(event.payload().get("project_changed"))) return;
                JsonNode issue = json.valueToTree(event.payload().get("issue"));
                UUID id = ReadContext.parseId(issue.path("id").asText(""));
                if (id != null) {
                    sendAsync(Map.of("workspace_id", event.workspaceId().toString(), "document", "issue:" + id,
                            "not_before", Instant.now().toEpochMilli()));
                }
            }
        }
    }

    @Override
    @PreDestroy
    public void close() {
        if (http != null) {
            http.close();
        }
    }

    void closeWorkspace(UUID workspaceId) {
        if (!enabled() || workspaceId == null) {
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workspace_id", workspaceId.toString());
        body.put("not_before", Instant.now().toEpochMilli());
        body.put("close", true);
        sendAsync(body);
    }

    void revalidateMember(UUID workspaceId, UUID userId, boolean close) {
        if (!enabled() || workspaceId == null || userId == null) {
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workspace_id", workspaceId.toString());
        body.put("actor", Map.of("type", "member", "id", userId.toString()));
        body.put("not_before", Instant.now().toEpochMilli());
        if (close) {
            body.put("close", true);
        }
        sendAsync(body);
    }

    void revalidateIssues(UUID workspaceId) {
        if (!enabled() || workspaceId == null) {
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workspace_id", workspaceId.toString());
        body.put("type", "issue");
        body.put("not_before", Instant.now().toEpochMilli());
        sendAsync(body);
    }

    void revalidateDoc(UUID workspaceId, UUID docId, boolean close) {
        if (!enabled() || workspaceId == null || docId == null) {
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workspace_id", workspaceId.toString());
        body.put("document", "doc:" + docId);
        body.put("not_before", Instant.now().toEpochMilli());
        if (close) {
            body.put("close", true);
        }
        sendAsync(body);
    }

    void closeMemberAcrossAllWorkspaces(UUID userId) {
        if (!enabled() || userId == null) {
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("actor", Map.of("type", "member", "id", userId.toString()));
        body.put("not_before", Instant.now().toEpochMilli());
        body.put("close", true);
        sendAsync(body);
    }

    private void sendAsync(Map<String, Object> payload) {
        Thread.ofVirtual().name("collab-revalidate").start(() -> {
            try {
                byte[] bytes = json.writeValueAsBytes(payload);
                HttpRequest req = HttpRequest.newBuilder(revalidateUri)
                        .header("Content-Type", "application/json")
                        .header("X-Collab-Secret", secret)
                        .timeout(TIMEOUT)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(bytes))
                        .build();
                http.send(req, HttpResponse.BodyHandlers.discarding());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                LOG.debug("Collab revalidate notification failed: {}", e.getMessage());
            }
        });
    }
}
