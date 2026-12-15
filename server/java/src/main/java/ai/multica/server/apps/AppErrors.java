package ai.multica.server.apps;

import java.util.Map;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(basePackageClasses = Apps.class)
class AppErrors {
    @ExceptionHandler(Apps.Failure.class)
    ResponseEntity<?> failure(Apps.Failure failure) {
        return failure.response;
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<?> database() {
        return ResponseEntity.internalServerError().body(Map.of("error", "failed to load connected apps"));
    }
}
