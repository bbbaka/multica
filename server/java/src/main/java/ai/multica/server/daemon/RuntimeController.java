package ai.multica.server.daemon;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.RuntimeManagementService.CreateLocalSkillImportRequest;
import ai.multica.server.daemon.RuntimeManagementService.InitiateUpdateRequest;
import ai.multica.server.daemon.RuntimeManagementService.RevokeWorkspaceAccessRequest;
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
import org.springframework.web.bind.annotation.RestController;

/**
 * Exposes all 21 {@code /api/runtimes/*} workspace runtime management, analytics, local-skill,
 * model-discovery, and CLI-update routes.
 */
@RestController
public class RuntimeController {
    private static final String OP_RUNTIMES = "runtimes";

    private final WorkspaceAccess workspaceAccess;
    private final RuntimeManagementService service;
    private final ObjectMapper json;

    public RuntimeController(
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

    @TaskPermission
    @GetMapping({"/api/runtimes", "/api/runtimes/"})
    public ResponseEntity<?> listAgentRuntimes(HttpServletRequest request) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.listAgentRuntimes(ctx, request.getParameter("owner"))));
    }

    @PatchMapping({"/api/runtimes/{runtimeId}", "/api/runtimes/{runtimeId}/"})
    public ResponseEntity<?> updateAgentRuntime(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx -> {
            JsonNode body = readRequiredJsonNode(request);
            return service.updateAgentRuntime(request, ctx, runtimeId, body);
        });
    }

    @DeleteMapping({"/api/runtimes/{runtimeId}", "/api/runtimes/{runtimeId}/"})
    public ResponseEntity<?> deleteAgentRuntime(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.deleteAgentRuntime(request, ctx, runtimeId)));
    }

    @PostMapping("/api/runtimes/{runtimeId}/archive-agents-and-delete")
    public ResponseEntity<?> archiveAgentsAndDeleteRuntime(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx -> {
            UnbindAndDeleteRequest body = readOptional(request, UnbindAndDeleteRequest.class);
            return ResponseEntity.ok(service.unbindAgentsAndDeleteRuntime(request, ctx, runtimeId, body));
        });
    }

    @PostMapping("/api/runtimes/{runtimeId}/unbind-agents-and-delete")
    public ResponseEntity<?> unbindAgentsAndDeleteRuntime(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx -> {
            UnbindAndDeleteRequest body = readOptional(request, UnbindAndDeleteRequest.class);
            return ResponseEntity.ok(service.unbindAgentsAndDeleteRuntime(request, ctx, runtimeId, body));
        });
    }

    @PostMapping("/api/runtimes/{runtimeId}/revoke-workspace-access")
    public ResponseEntity<?> revokeRuntimeWorkspaceAccess(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx -> {
            RevokeWorkspaceAccessRequest body = readOptional(request, RevokeWorkspaceAccessRequest.class);
            return service.revokeRuntimeWorkspaceAccess(request, ctx, runtimeId, body);
        });
    }

    @TaskPermission
    @GetMapping("/api/runtimes/{runtimeId}/activity")
    public ResponseEntity<?> getRuntimeActivity(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getRuntimeActivity(ctx, runtimeId, request.getParameter("tz"))));
    }

    @TaskPermission
    @GetMapping("/api/runtimes/{runtimeId}/rate-limits")
    public ResponseEntity<?> getRuntimeRateLimits(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getRuntimeRateLimits(ctx, runtimeId)));
    }

    @TaskPermission
    @GetMapping("/api/runtimes/{runtimeId}/usage")
    public ResponseEntity<?> getRuntimeUsage(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getRuntimeUsage(
                        ctx, runtimeId, request.getParameter("days"), request.getParameter("tz"))));
    }

    @TaskPermission
    @GetMapping("/api/runtimes/{runtimeId}/usage/by-agent")
    public ResponseEntity<?> getRuntimeUsageByAgent(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getRuntimeUsageByAgent(
                        ctx, runtimeId, request.getParameter("days"), request.getParameter("tz"))));
    }

    @TaskPermission
    @GetMapping("/api/runtimes/{runtimeId}/usage/by-hour")
    public ResponseEntity<?> getRuntimeUsageByHour(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getRuntimeUsageByHour(
                        ctx, runtimeId, request.getParameter("days"), request.getParameter("tz"))));
    }

    @PostMapping("/api/runtimes/{runtimeId}/local-skills")
    public ResponseEntity<?> initiateListLocalSkills(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.initiateListLocalSkills(request, ctx, runtimeId)));
    }

    @GetMapping("/api/runtimes/{runtimeId}/local-skills/{requestId}")
    public ResponseEntity<?> getLocalSkillListRequest(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("requestId") String requestId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getLocalSkillListRequest(request, ctx, runtimeId, requestId)));
    }

    @PostMapping("/api/runtimes/{runtimeId}/local-skills/import")
    public ResponseEntity<?> initiateImportLocalSkill(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx -> {
            CreateLocalSkillImportRequest body =
                    readRequired(request, CreateLocalSkillImportRequest.class);
            return ResponseEntity.ok(service.initiateImportLocalSkill(request, ctx, runtimeId, body));
        });
    }

    @GetMapping("/api/runtimes/{runtimeId}/local-skills/import/{requestId}")
    public ResponseEntity<?> getLocalSkillImportRequest(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("requestId") String requestId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getLocalSkillImportRequest(request, ctx, runtimeId, requestId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/runtimes/{runtimeId}/models")
    public ResponseEntity<?> initiateListModels(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.initiateListModels(ctx, runtimeId, request.getParameter("refresh"))));
    }

    @TaskPermission
    @GetMapping("/api/runtimes/{runtimeId}/models/{requestId}")
    public ResponseEntity<?> getModelListRequest(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("requestId") String requestId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getModelListRequest(ctx, runtimeId, requestId)));
    }

    @TaskPermission
    @GetMapping("/api/runtimes/{runtimeId}/update")
    public ResponseEntity<?> getActiveUpdate(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getActiveUpdate(request, ctx, runtimeId)));
    }

    @PostMapping("/api/runtimes/{runtimeId}/update")
    public ResponseEntity<?> initiateUpdate(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx -> {
            InitiateUpdateRequest body = readRequired(request, InitiateUpdateRequest.class);
            return ResponseEntity.ok(service.initiateUpdate(request, ctx, runtimeId, body));
        });
    }

    @GetMapping("/api/runtimes/{runtimeId}/update/{updateId}")
    public ResponseEntity<?> getUpdate(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("updateId") String updateId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.getUpdate(request, ctx, runtimeId, updateId)));
    }

    @PostMapping("/api/runtimes/{runtimeId}/update/{updateId}/cancel")
    public ResponseEntity<?> cancelUpdate(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("updateId") String updateId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, OP_RUNTIMES, "", ctx ->
                ResponseEntity.ok(service.cancelUpdate(request, ctx, runtimeId, updateId)));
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
