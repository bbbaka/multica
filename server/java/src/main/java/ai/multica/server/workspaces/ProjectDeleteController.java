package ai.multica.server.workspaces;

import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.WorkspaceAccess;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller for {@code DELETE /api/projects/{id}} (Route 16).
 */
@RestController
@RequestMapping("/api/projects")
class ProjectDeleteController {
    private final WorkspaceAccess access;
    private final WorkspaceMutationService mutations;

    ProjectDeleteController(WorkspaceAccess access, WorkspaceMutationService mutations) {
        this.access = access;
        this.mutations = mutations;
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({"/{id}", "/{id}/"})
    ResponseEntity<?> deleteProject(HttpServletRequest request, @PathVariable String id) {
        UUID projectId = WorkspaceModels.parseUuidOrBadRequest(id, "project id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "project-mutations", id, ctx -> {
            mutations.deleteProject(ctx, request, projectId);
            return ResponseEntity.noContent().build();
        });
    }

    @ExceptionHandler(HttpFailure.class)
    ResponseEntity<?> handleHttpFailure(HttpFailure failure) {
        return failure.response();
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<?> handleDataAccess(DataAccessException e) {
        return ResponseEntity.internalServerError().body(Map.of("error", "failed to delete project"));
    }
}
