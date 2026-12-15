package ai.multica.server.plugins;

import ai.multica.server.config.PublicFeatureFlags;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * Shared HTTP error envelopes (App API JSON vs RFC 9457 {@code application/problem+json})
 * and {@code plugins_v1} feature flag evaluation.
 */
public final class ProblemResponses {
    public static final MediaType PROBLEM_JSON = MediaType.parseMediaType("application/problem+json");

    private ProblemResponses() {}

    public record FieldError(String field, String code, String message) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public record Problem(
            String type,
            String title,
            int status,
            String code,
            String detail,
            String requestId,
            List<FieldError> errors,
            String error) {}

    public static String requestId(HttpServletRequest request) {
        if (request != null) {
            String header = request.getHeader("X-Request-Id");
            if (header != null && !header.isBlank()) {
                return header.strip();
            }
        }
        return UUID.randomUUID().toString();
    }

    public static String codeForStatus(int status) {
        return switch (status) {
            case 400 -> "invalid_request";
            case 401 -> "unauthorized";
            case 402 -> "payment_required";
            case 403 -> "forbidden";
            case 404 -> "not_found";
            case 409 -> "conflict";
            case 422 -> "incompatible";
            case 429 -> "rate_limited";
            case 507 -> "quota_exceeded";
            case 503 -> "service_unavailable";
            case 502 -> "upstream_unavailable";
            default -> "internal_error";
        };
    }

    public static String statusTitle(int status) {
        return switch (status) {
            case 400 -> "Bad Request";
            case 401 -> "Unauthorized";
            case 402 -> "Payment Required";
            case 403 -> "Forbidden";
            case 404 -> "Not Found";
            case 405 -> "Method Not Allowed";
            case 409 -> "Conflict";
            case 413 -> "Request Entity Too Large";
            case 422 -> "Unprocessable Entity";
            case 429 -> "Too Many Requests";
            case 500 -> "Internal Server Error";
            case 502 -> "Bad Gateway";
            case 503 -> "Service Unavailable";
            case 507 -> "Insufficient Storage";
            default -> {
                HttpStatus resolved = HttpStatus.resolve(status);
                yield resolved != null ? resolved.getReasonPhrase() : "Request failed";
            }
        };
    }

    public static ResponseEntity<Problem> problem(
            HttpServletRequest request, int status, String code, String detail) {
        return problem(request, status, code, detail, null, null);
    }

    public static ResponseEntity<Problem> problem(
            HttpServletRequest request,
            int status,
            String code,
            String detail,
            List<FieldError> errors,
            HttpHeaders extraHeaders) {
        String effectiveCode = (code == null || code.isEmpty()) ? codeForStatus(status) : code;
        String reqId = requestId(request);
        Problem body = new Problem(
                "urn:multica:problem:" + effectiveCode,
                statusTitle(status),
                status,
                effectiveCode,
                detail,
                reqId,
                errors == null || errors.isEmpty() ? null : errors,
                detail);
        var builder = ResponseEntity.status(status)
                .contentType(PROBLEM_JSON)
                .header("X-Request-Id", reqId);
        if (extraHeaders != null) {
            builder.headers(extraHeaders);
        }
        return builder.body(body);
    }

    public static ResponseEntity<Problem> fromPluginActionException(
            HttpServletRequest request, Throwable error, String fallbackMessage) {
        if (error instanceof PluginException pe) {
            return problem(request, pe.httpStatus(), pe.problemCode(), pe.userMessage());
        }
        return problem(request, 500, "internal_error", fallbackMessage);
    }

    public static ResponseEntity<Map<String, Object>> appError(int status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }

    public static ResponseEntity<Map<String, Object>> appErrorCode(int status, String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("error", message);
        return ResponseEntity.status(status).body(body);
    }

    public static ResponseEntity<Map<String, Object>> fromPluginAppException(
            Throwable error, String fallbackMessage) {
        if (error instanceof PluginException pe) {
            return appError(pe.httpStatus(), pe.userMessage());
        }
        return appError(500, fallbackMessage);
    }

    public static ResponseEntity<Map<String, Object>> appFeatureDisabled() {
        return appErrorCode(403, "plugin_api_disabled", "Plugin management is not enabled");
    }

    public static ResponseEntity<Problem> problemFeatureDisabled(HttpServletRequest request) {
        return problem(request, 403, "plugin_api_disabled", "Plugin management is not enabled");
    }

    public static boolean pluginsV1Enabled(Environment env) {
        try {
            return PublicFeatureFlags.pluginsV1(env);
        } catch (IOException | RuntimeException ignored) {
            return false;
        }
    }
}
