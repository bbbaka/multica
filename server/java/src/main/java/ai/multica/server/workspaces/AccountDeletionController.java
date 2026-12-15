package ai.multica.server.workspaces;

import ai.multica.server.RequestJson;
import ai.multica.server.workspaces.AccountDeletionService.CodeRequest;
import ai.multica.server.workspaces.AccountDeletionService.DeleteRequest;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller for self-service account deletion preflight, verification code sending, and
 * execution (Routes 22–24).
 */
@RestController
@RequestMapping("/api/me/deletion")
class AccountDeletionController {
    private static final int BODY_LIMIT = 64 << 10;

    private final AccountDeletionService accountDeletion;

    AccountDeletionController(AccountDeletionService accountDeletion) {
        this.accountDeletion = accountDeletion;
    }

    // Route 22: GET /api/me/deletion/preflight
    @GetMapping({"/preflight", "/preflight/"})
    ResponseEntity<?> preflight(HttpServletRequest request) {
        return ResponseEntity.ok(accountDeletion.preflight(request));
    }

    // Route 23: POST /api/me/deletion/code
    @PostMapping({"/code", "/code/"})
    ResponseEntity<?> sendCode(HttpServletRequest request) {
        accountDeletion.requireSessionUserId(request);
        CodeRequest req = readBody(request, CodeRequest.class);
        return accountDeletion.sendDeletionCode(request, req);
    }

    // Route 24: POST /api/me/deletion
    @PostMapping({"", "/"})
    ResponseEntity<?> deleteAccount(HttpServletRequest request) {
        accountDeletion.requireSessionUserId(request);
        DeleteRequest req = readBody(request, DeleteRequest.class);
        return accountDeletion.deleteAccount(request, req);
    }

    @ExceptionHandler(HttpFailure.class)
    ResponseEntity<?> handleHttpFailure(HttpFailure failure) {
        return failure.response();
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<?> handleDataAccess(DataAccessException e) {
        org.slf4j.LoggerFactory.getLogger(AccountDeletionController.class)
                .error("Unhandled DataAccessException in AccountDeletionController", e);
        return ResponseEntity.internalServerError().body(Map.of("error", "failed to process account deletion"));
    }

    private static <T> T readBody(HttpServletRequest request, Class<T> schema) {
        try {
            T parsed = RequestJson.read(request, BODY_LIMIT, schema);
            if (parsed == null) {
                throw HttpFailure.error(400, "invalid request body");
            }
            return parsed;
        } catch (IOException e) {
            throw HttpFailure.error(400, "invalid request body");
        }
    }
}
