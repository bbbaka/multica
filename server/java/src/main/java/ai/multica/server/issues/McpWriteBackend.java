package ai.multica.server.issues;

import ai.multica.server.auth.SessionTokens;
import jakarta.servlet.http.HttpServletRequest;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;

/** Restrict MCP writes to the same entry points and permission checks as issue HTTP requests. */
@Component
public record McpWriteBackend(IssueWriteController issues) {
    public enum Operation { CREATE_ISSUE, UPDATE_ISSUE, EDIT_DESCRIPTION, ADD_COMMENT }

    public ResponseEntity<?> invoke(Operation operation, HttpServletRequest request, String id) {
        var user = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return switch (operation) {
            case CREATE_ISSUE -> issues.createIssue(request, user);
            case UPDATE_ISSUE -> issues.updateIssue(request, user, id);
            case EDIT_DESCRIPTION -> issues.editIssueDescription(request, user, id);
            case ADD_COMMENT -> issues.createComment(request, user, id);
        };
    }
}
