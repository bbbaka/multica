package ai.multica.server.daemon;

import ai.multica.server.GoJson;
import ai.multica.server.RequestJson;
import ai.multica.server.daemon.DaemonAccessService.DaemonPrincipal;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.AckSupplementRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.BatchClaimRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.ClaimSupplementRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.EnvironmentCommandResultRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.InvokeAgentHookRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.PinTaskSessionRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.ReportTaskEnvironmentConfigsRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.ReportTaskEnvironmentsRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.ResolveSkillBundlesRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.TaskCancelAckRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.TaskCompleteRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.TaskFailRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.TaskMessageBatchRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.TaskProgressRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.TaskStartRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.TaskUsageBatchRequest;
import ai.multica.server.daemon.DaemonClaimAndLifecycleService.WaitLocalDirectoryRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.BatchIssueGcRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.BatchWorkspaceGcRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.DaemonRegisterRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.DaemonWorkspacesResult;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.DeregisterRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.GitHubRepoTokenRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.HeartbeatRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.LocalSkillImportResultRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.LocalSkillListResultRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.ModelListResultRequest;
import ai.multica.server.daemon.DaemonLifecycleAndWorkspaceService.UpdateResultRequest;
import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.http.server.ServletServerHttpResponse;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.socket.server.HandshakeFailureException;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;

/**
 * Exposes all 46 {@code /api/daemon/*} HTTP and WebSocket routes for Multica daemons.
 */
@RestController
public class DaemonController {
    private static final int ISSUE_GC_MAX_BODY_BYTES = 64 * 1024;
    private static final int WORKSPACE_GC_MAX_BODY_BYTES = 256 * 1024;

    private final DaemonLifecycleAndWorkspaceService lifecycleService;
    private final DaemonClaimAndLifecycleService claimService;
    private final DaemonWebSocketHub wsHub;
    private final ObjectMapper json;
    private final DefaultHandshakeHandler handshakeHandler = new DefaultHandshakeHandler();

    public DaemonController(
            DaemonLifecycleAndWorkspaceService lifecycleService,
            DaemonClaimAndLifecycleService claimService,
            DaemonWebSocketHub wsHub,
            ObjectMapper json) {
        this.lifecycleService = lifecycleService;
        this.claimService = claimService;
        this.wsHub = wsHub;
        this.json = json;
    }

    @ExceptionHandler(DaemonApiException.class)
    public ResponseEntity<Map<String, Object>> handleDaemonApiException(DaemonApiException ex) {
        return ex.toResponse();
    }

    // =========================================================================
    // A. Daemon Lifecycle, Batch Claim & WebSocket (6 routes)
    // =========================================================================

    @PostMapping("/api/daemon/register")
    public ResponseEntity<?> register(HttpServletRequest request) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        DaemonRegisterRequest body = readRequired(request, DaemonRegisterRequest.class);
        return ResponseEntity.ok(lifecycleService.registerDaemon(principal, body));
    }

    @PostMapping("/api/daemon/heartbeat")
    public ResponseEntity<?> heartbeat(HttpServletRequest request) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        HeartbeatRequest body = readRequired(request, HeartbeatRequest.class);
        return ResponseEntity.ok(lifecycleService.heartbeatDaemon(principal, body));
    }

    @PostMapping("/api/daemon/deregister")
    public ResponseEntity<?> deregister(HttpServletRequest request) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        DeregisterRequest body = readRequired(request, DeregisterRequest.class);
        return ResponseEntity.ok(lifecycleService.deregisterDaemon(principal, body));
    }

    @PostMapping("/api/daemon/claim")
    public ResponseEntity<?> claimLegacy(HttpServletRequest request) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        BatchClaimRequest body = readRequired(request, BatchClaimRequest.class);
        return ResponseEntity.ok(claimService.claimTasksByRuntime(principal, body));
    }

    @PostMapping("/api/daemon/tasks/claim")
    public ResponseEntity<?> claimBatch(HttpServletRequest request) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        BatchClaimRequest body = readRequired(request, BatchClaimRequest.class);
        return ResponseEntity.ok(claimService.claimTasksByRuntime(principal, body));
    }

    @GetMapping("/api/daemon/ws")
    public void daemonWebSocket(HttpServletRequest request, HttpServletResponse response) throws IOException {
        DaemonWebSocketHub.WsHandshakeState state;
        try {
            DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
            state = wsHub.prepareHandshake(request, principal);
        } catch (DaemonApiException ex) {
            writeJsonMap(response, ex.status(), ex.body());
            return;
        }

        String upgrade = request.getHeader(HttpHeaders.UPGRADE);
        if (upgrade == null || !"websocket".equalsIgnoreCase(upgrade.strip())) {
            writeJsonMap(response, 400, Map.of("error", "websocket upgrade required"));
            return;
        }

        Map<String, Object> attrs = new HashMap<>(2);
        attrs.put(DaemonWebSocketHub.ATTR_CONNECTION_STATE, state);
        try {
            handshakeHandler.doHandshake(
                    new ServletServerHttpRequest(request),
                    new ServletServerHttpResponse(response),
                    wsHub,
                    attrs);
        } catch (HandshakeFailureException ex) {
            if (!response.isCommitted()) {
                writeJsonMap(response, 400, Map.of("error", "websocket handshake failed"));
            }
        }
    }

    // =========================================================================
    // B. Daemon Workspace & GC Check Routes (10 routes)
    // =========================================================================

    @GetMapping("/api/daemon/workspaces")
    public ResponseEntity<?> listDaemonWorkspaces(HttpServletRequest request) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        DaemonWorkspacesResult res = lifecycleService.listDaemonWorkspaces(principal);
        if (ifNoneMatchMatches(request.getHeader(HttpHeaders.IF_NONE_MATCH), res.etag())) {
            return ResponseEntity.status(304)
                    .header(HttpHeaders.CACHE_CONTROL, "private, no-cache")
                    .header(HttpHeaders.ETAG, res.etag())
                    .build();
        }
        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, "private, no-cache")
                .header(HttpHeaders.ETAG, res.etag())
                .body(res.items());
    }

    @PostMapping("/api/daemon/workspaces/{workspaceId}/gc-check")
    public ResponseEntity<?> batchWorkspaceGcCheck(
            HttpServletRequest request, @PathVariable("workspaceId") String workspaceId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        BatchWorkspaceGcRequest body =
                readRequiredBounded(request, BatchWorkspaceGcRequest.class, WORKSPACE_GC_MAX_BODY_BYTES);
        return ResponseEntity.ok(lifecycleService.batchWorkspaceGcCheck(principal, workspaceId, body));
    }

    @PostMapping("/api/daemon/workspaces/{workspaceId}/issues/gc-check")
    public ResponseEntity<?> batchIssueGcCheck(
            HttpServletRequest request, @PathVariable("workspaceId") String workspaceId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        BatchIssueGcRequest body =
                readRequiredBounded(request, BatchIssueGcRequest.class, ISSUE_GC_MAX_BODY_BYTES);
        return ResponseEntity.ok(lifecycleService.batchIssueGcCheck(principal, workspaceId, body));
    }

    @PostMapping("/api/daemon/workspaces/{workspaceId}/github/repo-token")
    public ResponseEntity<?> issueDaemonGitHubRepoToken(
            HttpServletRequest request, @PathVariable("workspaceId") String workspaceId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        GitHubRepoTokenRequest body = readRequired(request, GitHubRepoTokenRequest.class);
        return ResponseEntity.ok(lifecycleService.issueDaemonGitHubRepoToken(principal, workspaceId, body));
    }

    @GetMapping("/api/daemon/workspaces/{workspaceId}/repos")
    public ResponseEntity<?> getDaemonWorkspaceRepos(
            HttpServletRequest request, @PathVariable("workspaceId") String workspaceId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(lifecycleService.getDaemonWorkspaceRepos(principal, workspaceId));
    }

    @GetMapping("/api/daemon/workspaces/{workspaceId}/runtime-profiles")
    public ResponseEntity<?> daemonListRuntimeProfiles(
            HttpServletRequest request, @PathVariable("workspaceId") String workspaceId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(lifecycleService.daemonListRuntimeProfiles(
                principal, workspaceId, request.getParameter("daemon_id")));
    }

    @GetMapping("/api/daemon/autopilot-runs/{runId}/gc-check")
    public ResponseEntity<?> getAutopilotRunGcCheck(
            HttpServletRequest request, @PathVariable("runId") String runId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(lifecycleService.getAutopilotRunGcCheck(principal, runId));
    }

    @GetMapping("/api/daemon/chat-sessions/{sessionId}/gc-check")
    public ResponseEntity<?> getChatSessionGcCheck(
            HttpServletRequest request, @PathVariable("sessionId") String sessionId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(lifecycleService.getChatSessionGcCheck(principal, sessionId));
    }

    @GetMapping("/api/daemon/issues/{issueId}/gc-check")
    public ResponseEntity<?> getIssueGcCheck(
            HttpServletRequest request, @PathVariable("issueId") String issueId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(lifecycleService.getIssueGcCheck(principal, issueId));
    }

    @GetMapping("/api/daemon/tasks/{taskId}/gc-check")
    public ResponseEntity<?> getTaskGcCheck(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(lifecycleService.getTaskGcCheck(principal, taskId));
    }

    // =========================================================================
    // C. Runtime-Scoped Daemon Routes (11 routes)
    // =========================================================================

    @GetMapping("/api/daemon/runtimes/{runtimeId}/tasks/pending")
    public ResponseEntity<?> listPendingTasksByRuntime(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(claimService.listPendingTasksByRuntime(principal, runtimeId));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/tasks/claim")
    public ResponseEntity<?> claimTaskByRuntime(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(claimService.claimTaskByRuntime(principal, runtimeId));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/tasks/{taskId}/prepare-lease")
    public ResponseEntity<?> extendTaskPrepareLease(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(claimService.extendTaskPrepareLease(principal, runtimeId, taskId));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/tasks/{taskId}/skill-bundles/resolve")
    public ResponseEntity<?> resolveTaskSkillBundles(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        ResolveSkillBundlesRequest body = readRequired(request, ResolveSkillBundlesRequest.class);
        return ResponseEntity.ok(claimService.resolveTaskSkillBundles(principal, runtimeId, taskId, body));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/recover-orphans")
    public ResponseEntity<?> recoverOrphanedTasks(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(claimService.recoverOrphanedTasks(principal, runtimeId));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/environment-commands/claim")
    public ResponseEntity<?> claimEnvironmentCommands(
            HttpServletRequest request, @PathVariable("runtimeId") String runtimeId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(claimService.claimEnvironmentCommands(principal, runtimeId));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/environment-commands/{commandId}/result")
    public ResponseEntity<?> reportEnvironmentCommandResult(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("commandId") String commandId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        EnvironmentCommandResultRequest body = readRequired(request, EnvironmentCommandResultRequest.class);
        return ResponseEntity.ok(
                claimService.reportEnvironmentCommandResult(principal, runtimeId, commandId, body));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/local-skills/{requestId}/result")
    public ResponseEntity<?> reportLocalSkillListResult(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("requestId") String requestId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        LocalSkillListResultRequest body = readRequired(request, LocalSkillListResultRequest.class);
        return ResponseEntity.ok(
                lifecycleService.reportLocalSkillListResult(principal, runtimeId, requestId, body));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/local-skills/import/{requestId}/result")
    public ResponseEntity<?> reportLocalSkillImportResult(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("requestId") String requestId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        LocalSkillImportResultRequest body = readRequired(request, LocalSkillImportResultRequest.class);
        return ResponseEntity.ok(
                lifecycleService.reportLocalSkillImportResult(principal, runtimeId, requestId, body));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/models/{requestId}/result")
    public ResponseEntity<?> reportModelListResult(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("requestId") String requestId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        ModelListResultRequest body = readRequired(request, ModelListResultRequest.class);
        return ResponseEntity.ok(
                lifecycleService.reportModelListResult(principal, runtimeId, requestId, body));
    }

    @PostMapping("/api/daemon/runtimes/{runtimeId}/update/{updateId}/result")
    public ResponseEntity<?> reportUpdateResult(
            HttpServletRequest request,
            @PathVariable("runtimeId") String runtimeId,
            @PathVariable("updateId") String updateId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        UpdateResultRequest body = readRequired(request, UpdateResultRequest.class);
        return ResponseEntity.ok(lifecycleService.reportUpdateResult(principal, runtimeId, updateId, body));
    }

    // =========================================================================
    // D. Task-Scoped Daemon Lifecycle Routes (19 routes)
    // =========================================================================

    @PostMapping("/api/daemon/tasks/{taskId}/start")
    public ResponseEntity<?> startTask(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        TaskStartRequest body = readOptional(request, TaskStartRequest.class);
        return ResponseEntity.ok(claimService.startTask(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/progress")
    public ResponseEntity<?> reportTaskProgress(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        TaskProgressRequest body = readRequired(request, TaskProgressRequest.class);
        return ResponseEntity.ok(claimService.reportTaskProgress(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/messages")
    public ResponseEntity<?> reportTaskMessages(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        TaskMessageBatchRequest body = readRequired(request, TaskMessageBatchRequest.class);
        return ResponseEntity.ok(claimService.reportTaskMessages(principal, taskId, body));
    }

    @GetMapping("/api/daemon/tasks/{taskId}/messages")
    public ResponseEntity<?> listTaskMessages(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        String since = request.getParameter("since");
        return ResponseEntity.ok(claimService.listTaskMessages(principal, taskId,
                since == null ? request.getParameter("since_seq") : since));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/usage")
    public ResponseEntity<?> reportTaskUsage(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        TaskUsageBatchRequest body = readRequired(request, TaskUsageBatchRequest.class);
        return ResponseEntity.ok(claimService.reportTaskUsage(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/rate-limits")
    public ResponseEntity<Void> reportTaskRateLimits(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        JsonNode body = readRequiredJsonNode(request);
        claimService.reportTaskRateLimits(principal, taskId, body);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/api/daemon/tasks/{taskId}/session")
    public ResponseEntity<Void> pinTaskSession(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        PinTaskSessionRequest body = readRequired(request, PinTaskSessionRequest.class);
        claimService.pinTaskSession(principal, taskId, body);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/api/daemon/tasks/{taskId}/context-receipt")
    public ResponseEntity<Void> reportTaskContextReceipt(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        JsonNode body = readRequiredJsonNode(request);
        claimService.reportTaskContextReceipt(principal, taskId, body);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/api/daemon/tasks/{taskId}/environments")
    public ResponseEntity<?> reportTaskEnvironments(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        ReportTaskEnvironmentsRequest body = readRequired(request, ReportTaskEnvironmentsRequest.class);
        return ResponseEntity.ok(claimService.reportTaskEnvironments(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/environment-configs")
    public ResponseEntity<?> reportTaskEnvironmentConfigs(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        ReportTaskEnvironmentConfigsRequest body =
                readRequired(request, ReportTaskEnvironmentConfigsRequest.class);
        return ResponseEntity.ok(claimService.reportTaskEnvironmentConfigs(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/wait-local-directory")
    public ResponseEntity<?> markTaskWaitingLocalDirectory(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        WaitLocalDirectoryRequest body = readOptional(request, WaitLocalDirectoryRequest.class);
        return ResponseEntity.ok(claimService.markTaskWaitingLocalDirectory(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/supplements/claim")
    public ResponseEntity<?> claimTaskSupplement(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        ClaimSupplementRequest body = readOptional(request, ClaimSupplementRequest.class);
        return ResponseEntity.ok(claimService.claimTaskSupplement(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/supplements/{commentId}/ack")
    public ResponseEntity<?> ackTaskSupplement(
            HttpServletRequest request,
            @PathVariable("taskId") String taskId,
            @PathVariable("commentId") String commentId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        AckSupplementRequest body = readRequired(request, AckSupplementRequest.class);
        return ResponseEntity.ok(claimService.ackTaskSupplement(principal, taskId, commentId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/cancel-ack")
    public ResponseEntity<?> ackTaskCancelled(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        TaskCancelAckRequest body = readOptional(request, TaskCancelAckRequest.class);
        return ResponseEntity.ok(claimService.ackTaskCancelled(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/complete")
    public ResponseEntity<?> completeTask(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        TaskCompleteRequest body = readOptional(request, TaskCompleteRequest.class);
        return ResponseEntity.ok(claimService.completeTask(principal, taskId, body));
    }

    @PostMapping("/api/daemon/tasks/{taskId}/fail")
    public ResponseEntity<?> failTask(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        TaskFailRequest body = readRequired(request, TaskFailRequest.class);
        return ResponseEntity.ok(claimService.failTask(principal, taskId, body));
    }

    @GetMapping("/api/daemon/tasks/{taskId}/status")
    public ResponseEntity<?> getTaskStatus(
            HttpServletRequest request, @PathVariable("taskId") String taskId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(claimService.getTaskStatus(principal, taskId));
    }

    @PostMapping("/api/daemon/tasks/{id}/plugin-hooks")
    public ResponseEntity<?> invokeAgentPluginHook(
            HttpServletRequest request, @PathVariable("id") String id) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        InvokeAgentHookRequest body = readRequired(request, InvokeAgentHookRequest.class);
        return ResponseEntity.ok(claimService.invokeAgentPluginHook(principal, id, body));
    }

    @GetMapping("/api/daemon/tasks/{id}/plugin-mcp/{contributionId}/credential")
    public ResponseEntity<?> resolvePluginMcpCredential(
            HttpServletRequest request,
            @PathVariable("id") String id,
            @PathVariable("contributionId") String contributionId) {
        DaemonPrincipal principal = DaemonPrincipal.fromRequest(request);
        return ResponseEntity.ok(claimService.resolvePluginMcpCredential(principal, id, contributionId));
    }

    // =========================================================================
    // Request Body & HTTP Helpers
    // =========================================================================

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

    private static <T> T readRequiredBounded(HttpServletRequest request, Class<T> type, int maxBytes) {
        try {
            byte[] bytes = request.getInputStream().readNBytes(maxBytes + 1);
            if (bytes.length > maxBytes) {
                throw new DaemonApiException(400, "request body too large");
            }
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

    private static boolean ifNoneMatchMatches(String header, String currentEtag) {
        if (header == null || header.isBlank() || currentEtag == null || currentEtag.isBlank()) {
            return false;
        }
        String trimmed = header.strip();
        if ("*".equals(trimmed)) {
            return true;
        }
        String want = stripWeakPrefix(currentEtag);
        for (String part : trimmed.split(",")) {
            String candidate = stripWeakPrefix(part.strip());
            if (!candidate.isEmpty() && candidate.equals(want)) {
                return true;
            }
        }
        return false;
    }

    private static String stripWeakPrefix(String etag) {
        if (etag.startsWith("W/") || etag.startsWith("w/")) {
            return etag.substring(2).strip();
        }
        return etag;
    }

    private void writeJsonMap(HttpServletResponse response, int status, Map<String, Object> payload)
            throws IOException {
        String raw = json.writeValueAsString(payload);
        byte[] body = (GoJson.htmlSafe(raw) + "\n").getBytes(StandardCharsets.UTF_8);
        response.setStatus(status);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setContentLength(body.length);
        response.getOutputStream().write(body);
    }
}
