package ai.multica.server.autopilots;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller exposing all 21 autopilot and public webhook routes.
 */
@RestController
public class AutopilotController {
    private static final String ROUTE_AUTOPILOTS = "autopilots";

    private final WorkspaceAccess access;
    private final AutopilotService autopilotService;
    private final AutopilotDispatchService dispatchService;

    public AutopilotController(
            WorkspaceAccess access,
            AutopilotService autopilotService,
            AutopilotDispatchService dispatchService) {
        this.access = access;
        this.autopilotService = autopilotService;
        this.dispatchService = dispatchService;
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping({"/api/autopilots", "/api/autopilots/"})
    public ResponseEntity<?> listAutopilots(
            HttpServletRequest request,
            @RequestParam(name = "status", required = false) String status) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(autopilotService.listAutopilots(request, ctx, status)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"/api/autopilots", "/api/autopilots/"})
    public ResponseEntity<?> createAutopilot(HttpServletRequest request) {
        return withWorkspace(request, ctx -> {
            JsonNode body = readJsonOrBadRequest(request);
            return ResponseEntity.status(HttpStatus.CREATED).body(autopilotService.createAutopilot(request, ctx, body));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/autopilots/cron-preview")
    public ResponseEntity<?> cronPreview(
            HttpServletRequest request,
            @RequestParam(name = "expr", required = false) String expr,
            @RequestParam(name = "tz", required = false) String tz) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(autopilotService.cronPreview(expr, tz)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/autopilots/usage")
    public ResponseEntity<?> getUsage(HttpServletRequest request) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(autopilotService.getQuotaUsage(ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping({"/api/autopilots/{id}", "/api/autopilots/{id}/"})
    public ResponseEntity<?> getAutopilot(
            HttpServletRequest request, @PathVariable("id") String id) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(autopilotService.getAutopilot(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping({"/api/autopilots/{id}", "/api/autopilots/{id}/"})
    public ResponseEntity<?> updateAutopilot(
            HttpServletRequest request, @PathVariable("id") String id) {
        return withWorkspace(request, ctx -> {
            JsonNode body = readJsonOrBadRequest(request);
            return ResponseEntity.ok(autopilotService.updateAutopilot(request, ctx, id, body));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({"/api/autopilots/{id}", "/api/autopilots/{id}/"})
    public ResponseEntity<?> deleteAutopilot(
            HttpServletRequest request, @PathVariable("id") String id) {
        return withWorkspace(request, ctx -> {
            autopilotService.deleteAutopilot(request, ctx, id);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/autopilots/{id}/collaborators")
    public ResponseEntity<?> addCollaborator(
            HttpServletRequest request, @PathVariable("id") String id) {
        return withWorkspace(request, ctx -> {
            JsonNode body = readJsonOrBadRequest(request);
            return ResponseEntity.status(HttpStatus.CREATED).body(autopilotService.addCollaborator(request, ctx, id, body));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/api/autopilots/{id}/collaborators/{userId}")
    public ResponseEntity<?> removeCollaborator(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("userId") String userId) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(autopilotService.removeCollaborator(request, ctx, id, userId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/autopilots/{id}/deliveries")
    public ResponseEntity<?> listDeliveries(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @RequestParam(name = "limit", required = false) String limit,
            @RequestParam(name = "offset", required = false) String offset) {
        return withWorkspace(
                request,
                ctx -> ResponseEntity.ok(dispatchService.listDeliveries(ctx, id, parseIntOrNull(limit), parseIntOrNull(offset))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/autopilots/{id}/deliveries/{deliveryId}")
    public ResponseEntity<?> getDelivery(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("deliveryId") String deliveryId) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(dispatchService.getDelivery(ctx, id, deliveryId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/autopilots/{id}/deliveries/{deliveryId}/replay")
    public ResponseEntity<?> replayDelivery(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("deliveryId") String deliveryId) {
        return withWorkspace(
                request,
                ctx -> ResponseEntity.status(HttpStatus.ACCEPTED).body(dispatchService.replayDelivery(request, ctx, id, deliveryId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/autopilots/{id}/runs")
    public ResponseEntity<?> listRuns(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @RequestParam(name = "limit", required = false) String limit,
            @RequestParam(name = "offset", required = false) String offset) {
        return withWorkspace(
                request,
                ctx -> ResponseEntity.ok(autopilotService.listRuns(ctx, id, parseIntOrNull(limit), parseIntOrNull(offset))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/autopilots/{id}/runs/{runId}")
    public ResponseEntity<?> getRun(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("runId") String runId) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(autopilotService.getRun(ctx, id, runId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/autopilots/{id}/trigger")
    public ResponseEntity<?> triggerAutopilot(
            HttpServletRequest request, @PathVariable("id") String id) {
        return withWorkspace(request, ctx -> ResponseEntity.ok(dispatchService.triggerManual(request, ctx, id)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/autopilots/{id}/triggers")
    public ResponseEntity<?> createTrigger(
            HttpServletRequest request, @PathVariable("id") String id) {
        return withWorkspace(request, ctx -> {
            JsonNode body = readJsonOrBadRequest(request);
            return ResponseEntity.status(HttpStatus.CREATED).body(autopilotService.createTrigger(request, ctx, id, body));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping({
        "/api/autopilots/{id}/triggers/{triggerId}",
        "/api/autopilots/{id}/triggers/{triggerId}/"
    })
    public ResponseEntity<?> updateTrigger(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("triggerId") String triggerId) {
        return withWorkspace(request, ctx -> {
            JsonNode body = readJsonOrBadRequest(request);
            return ResponseEntity.ok(autopilotService.updateTrigger(request, ctx, id, triggerId, body));
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({
        "/api/autopilots/{id}/triggers/{triggerId}",
        "/api/autopilots/{id}/triggers/{triggerId}/"
    })
    public ResponseEntity<?> deleteTrigger(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("triggerId") String triggerId) {
        return withWorkspace(request, ctx -> {
            autopilotService.deleteTrigger(request, ctx, id, triggerId);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/autopilots/{id}/triggers/{triggerId}/rotate-webhook-token")
    public ResponseEntity<?> rotateWebhookToken(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("triggerId") String triggerId) {
        return withWorkspace(
                request, ctx -> ResponseEntity.ok(autopilotService.rotateWebhookToken(request, ctx, id, triggerId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/api/autopilots/{id}/triggers/{triggerId}/signing-secret")
    public ResponseEntity<?> setSigningSecret(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("triggerId") String triggerId) {
        return withWorkspace(request, ctx -> {
            JsonNode body = readJsonOrBadRequest(request);
            return ResponseEntity.ok(autopilotService.setSigningSecret(request, ctx, id, triggerId, body));
        });
    }

    @NoSessionRequired
    @PostMapping("/api/webhooks/autopilots/{token}")
    public ResponseEntity<?> handleWebhook(
            HttpServletRequest request, @PathVariable("token") String token) {
        return executeHandled(() -> {
            var outcome = dispatchService.handlePublicWebhook(request, token);
            return ResponseEntity.status(outcome.status()).body(outcome.body());
        });
    }

    @FunctionalInterface
    private interface WorkspaceAction {
        ResponseEntity<?> run(ReadContext ctx) throws Exception;
    }

    private ResponseEntity<?> withWorkspace(HttpServletRequest request, WorkspaceAction action) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, ROUTE_AUTOPILOTS, "", ctx -> executeHandled(() -> action.run(ctx)));
    }

    private ResponseEntity<?> executeHandled(Callable<ResponseEntity<?>> call) {
        try {
            return call.call();
        } catch (AutopilotApiException e) {
            HttpHeaders headers = new HttpHeaders();
            e.headers().forEach(headers::set);
            return ResponseEntity.status(e.status())
                    .contentType(MediaType.APPLICATION_JSON)
                    .headers(headers)
                    .body(e.body());
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Unexpected autopilot endpoint failure", e);
        }
    }

    private JsonNode readJsonOrBadRequest(HttpServletRequest request) {
        try {
            JsonNode parsed = RequestJson.read(request, JsonNode.class);
            if (parsed == null || !parsed.isObject()) {
                throw AutopilotApiException.of(400, "invalid request body");
            }
            return parsed;
        } catch (IOException e) {
            throw AutopilotApiException.of(400, "invalid request body");
        }
    }

    private static Integer parseIntOrNull(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return Integer.parseInt(raw.strip());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
