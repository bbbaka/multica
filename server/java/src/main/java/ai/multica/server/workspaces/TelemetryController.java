package ai.multica.server.workspaces;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.WorkspaceAccess;
import ai.multica.server.workspaces.FeedbackAndUsageService.CreateFeedbackRequest;
import ai.multica.server.workspaces.FeedbackAndUsageService.FeedbackResponse;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller for {@code POST /api/feedback} and {@code POST /api/client-usage} (Routes 28–29).
 */
@RestController
@RequestMapping("/api")
class TelemetryController {
    private final WorkspaceAccess access;
    private final FeedbackAndUsageService telemetry;
    private final ApplicationEventPublisher events;

    TelemetryController(WorkspaceAccess access, FeedbackAndUsageService telemetry, ApplicationEventPublisher events) {
        this.events = events;
        this.access = access;
        this.telemetry = telemetry;
    }

    // Route 28: POST /api/feedback
    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"/feedback", "/feedback/"})
    ResponseEntity<?> createFeedback(HttpServletRequest request) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "account:feedback", "", ctx -> {
            CreateFeedbackRequest req;
            try {
                req = RequestJson.read(request, FeedbackAndUsageService.FEEDBACK_BODY_LIMIT, CreateFeedbackRequest.class);
                if (req == null) {
                    throw HttpFailure.error(400, "invalid request body");
                }
            } catch (IOException e) {
                throw HttpFailure.error(400, "invalid request body");
            }
            FeedbackResponse created = telemetry.createFeedback(ctx.userId(), request, req);
            String kind = req.kind() == null || req.kind().isBlank() ? "general" : req.kind();
            BusinessEvent.FEEDBACK_SUBMITTED.record(events, kind, request.getHeader("X-Client-Platform"));
            return ResponseEntity.status(201).body(created);
        });
    }

    // Route 29: POST /api/client-usage
    @PostMapping({"/client-usage", "/client-usage/"})
    ResponseEntity<?> upsertClientUsage(HttpServletRequest request) {
        if (Authentication.isMachineActor(request)) {
            throw HttpFailure.error(403, Authentication.HUMAN_ACTOR_ONLY_MESSAGE);
        }
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "account:client-usage", "", ctx -> {
            telemetry.upsertClientUsage(ctx.userId(), request);
            return ResponseEntity.noContent().build();
        });
    }

    @ExceptionHandler(HttpFailure.class)
    ResponseEntity<?> handleHttpFailure(HttpFailure failure) {
        return failure.response();
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<?> handleDataAccess(DataAccessException e) {
        return ResponseEntity.internalServerError().body(Map.of("error", "telemetry write failed"));
    }
}
