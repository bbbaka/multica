package ai.multica.server.daemon;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.RuntimeManagementService.CreateRuntimeProfileRequest;
import ai.multica.server.daemon.RuntimeManagementService.UnbindAndDeleteRequest;
import ai.multica.server.reads.WorkspaceAccess;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Exposes all 6 Workspace Custom Runtime Profile routes ({@code /api/workspaces/{id}/runtime-profiles*})
 * and all 8 Qoder Cloud Agents routes ({@code /api/workspaces/{id}/qoder*}).
 */
@RestController
public class WorkspaceRuntimeProfileAndQoderController {
    private static final String OP_WORKSPACE_RUNTIMES = "workspace-runtimes";
    private static final String OP_WORKSPACE_QODER = "workspace-qoder";
    private static final int QODER_BODY_READ_LIMIT = 64 * 1024;

    private final WorkspaceAccess workspaceAccess;
    private final RuntimeManagementService service;
    private final ObjectMapper json;

    public WorkspaceRuntimeProfileAndQoderController(
            WorkspaceAccess workspaceAccess,
            RuntimeManagementService service,
            ObjectMapper json) {
        this.workspaceAccess = workspaceAccess;
        this.service = service;
        this.json = json;
    }

    @ExceptionHandler(DaemonApiException.class)
    public ResponseEntity<Map<String, Object>> handleDaemonApiException(DaemonApiException ex) {
        return ex.toResponse();
    }

    // =========================================================================
    // Workspace Custom Runtime Profiles (6 routes)
    // =========================================================================

    @TaskPermission
    @GetMapping("/api/workspaces/{id}/runtime-profiles")
    public ResponseEntity<?> listRuntimeProfiles(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_RUNTIMES, id, ctx ->
                ResponseEntity.ok(service.listRuntimeProfiles(ctx)));
    }

    @PostMapping("/api/workspaces/{id}/runtime-profiles")
    public ResponseEntity<?> createRuntimeProfile(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_RUNTIMES, id, ctx -> {
            CreateRuntimeProfileRequest body =
                    readRequired(request, CreateRuntimeProfileRequest.class);
            return ResponseEntity.status(201)
                    .body(service.createRuntimeProfile(request, ctx, body));
        });
    }

    @TaskPermission
    @GetMapping("/api/workspaces/{id}/runtime-profiles/{profileId}")
    public ResponseEntity<?> getRuntimeProfile(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("profileId") String profileId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_RUNTIMES, id, ctx ->
                ResponseEntity.ok(service.getRuntimeProfile(ctx, profileId)));
    }

    @PutMapping("/api/workspaces/{id}/runtime-profiles/{profileId}")
    public ResponseEntity<?> putRuntimeProfile(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("profileId") String profileId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_RUNTIMES, id, ctx -> {
            JsonNode body = readRequiredJsonNode(request);
            return ResponseEntity.ok(service.updateRuntimeProfile(request, ctx, profileId, body));
        });
    }

    @PatchMapping("/api/workspaces/{id}/runtime-profiles/{profileId}")
    public ResponseEntity<?> patchRuntimeProfile(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("profileId") String profileId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_RUNTIMES, id, ctx -> {
            JsonNode body = readRequiredJsonNode(request);
            return ResponseEntity.ok(service.updateRuntimeProfile(request, ctx, profileId, body));
        });
    }

    @DeleteMapping("/api/workspaces/{id}/runtime-profiles/{profileId}")
    public ResponseEntity<?> deleteRuntimeProfile(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("profileId") String profileId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_RUNTIMES, id, ctx ->
                ResponseEntity.ok(service.deleteRuntimeProfile(request, ctx, profileId)));
    }

    // =========================================================================
    // Workspace Qoder Cloud Agents (8 routes)
    // =========================================================================

    @TaskPermission
    @GetMapping("/api/workspaces/{id}/qoder")
    public ResponseEntity<?> getQoderConnection(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, ctx ->
                ResponseEntity.ok(service.getQoderConnection(ctx)));
    }

    @PutMapping("/api/workspaces/{id}/qoder")
    public ResponseEntity<?> saveQoderConnection(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, ctx -> {
            byte[] rawBody = readRawBody(request, QODER_BODY_READ_LIMIT);
            return ResponseEntity.ok(service.saveQoderConnection(request, ctx, rawBody, false));
        });
    }

    @DeleteMapping("/api/workspaces/{id}/qoder")
    public ResponseEntity<?> disconnectQoderConnection(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, ctx -> {
            UnbindAndDeleteRequest body = readOptional(request, UnbindAndDeleteRequest.class);
            return ResponseEntity.ok(service.disconnectQoderConnection(request, ctx, body));
        });
    }

    @TaskPermission
    @GetMapping("/api/workspaces/{id}/qoder/agents")
    public ResponseEntity<?> listQoderAgents(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, service::listQoderAgents);
    }

    @PostMapping("/api/workspaces/{id}/qoder/check")
    public ResponseEntity<?> checkQoderConnection(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, ctx -> {
            byte[] rawBody = readRawBody(request, QODER_BODY_READ_LIMIT);
            return ResponseEntity.ok(service.checkQoderConnection(request, ctx, rawBody));
        });
    }

    @PostMapping("/api/workspaces/{id}/qoder/environments")
    public ResponseEntity<?> listQoderEnvironments(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, ctx -> {
            byte[] rawBody = readRawBody(request, QODER_BODY_READ_LIMIT);
            return service.listQoderEnvironments(request, ctx, rawBody);
        });
    }

    @PostMapping("/api/workspaces/{id}/qoder/resume")
    public ResponseEntity<?> resumeQoderConnection(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, ctx -> {
            byte[] rawBody = readRawBody(request, QODER_BODY_READ_LIMIT);
            return ResponseEntity.ok(service.saveQoderConnection(request, ctx, rawBody, true));
        });
    }

    @PostMapping("/api/workspaces/{id}/qoder/stop")
    public ResponseEntity<?> stopQoderConnection(
            HttpServletRequest request, @PathVariable("id") String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_WORKSPACE_QODER, id, ctx ->
                ResponseEntity.ok(service.stopQoderConnection(request, ctx)));
    }

    private static byte[] readRawBody(HttpServletRequest request, int maxBytes) {
        try {
            return request.getInputStream().readNBytes(maxBytes + 1);
        } catch (IOException ex) {
            throw new DaemonApiException(400, "invalid request body");
        }
    }

    private static <T> T readRequired(HttpServletRequest request, Class<T> type) {
        try {
            byte[] bytes = request.getInputStream().readAllBytes();
            if (isBlankBytes(bytes)) {
                throw new DaemonApiException(400, "invalid request body");
            }
            T parsed = RequestJson.reader(type).readValue(bytes);
            if (parsed == null) {
                throw new DaemonApiException(400, "invalid request body");
            }
            return parsed;
        } catch (DaemonApiException ex) {
            throw ex;
        } catch (IOException ex) {
            throw new DaemonApiException(400, "invalid request body");
        }
    }

    private static <T> T readOptional(HttpServletRequest request, Class<T> type) {
        try {
            byte[] bytes = request.getInputStream().readAllBytes();
            if (isBlankBytes(bytes)) {
                return null;
            }
            return RequestJson.reader(type).readValue(bytes);
        } catch (IOException ex) {
            throw new DaemonApiException(400, "invalid request body");
        }
    }

    private JsonNode readRequiredJsonNode(HttpServletRequest request) {
        try {
            byte[] bytes = request.getInputStream().readAllBytes();
            if (isBlankBytes(bytes)) {
                throw new DaemonApiException(400, "invalid request body");
            }
            JsonNode node = json.readTree(bytes);
            if (node == null || node.isNull()) {
                throw new DaemonApiException(400, "invalid request body");
            }
            return node;
        } catch (DaemonApiException ex) {
            throw ex;
        } catch (IOException ex) {
            throw new DaemonApiException(400, "invalid request body");
        }
    }

    private static boolean isBlankBytes(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return true;
        }
        for (byte b : bytes) {
            if (b != ' ' && b != '\t' && b != '\r' && b != '\n') {
                return false;
            }
        }
        return true;
    }
}
