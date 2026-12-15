package ai.multica.server.plugins;

/**
 * Classifies plugin domain errors so HTTP handlers can map them deterministically
 * to either the App API error envelope or RFC 9457 Problem Details.
 */
public enum PluginErrorKind {
    INVALID(400, "invalid_request"),
    NOT_FOUND(404, "not_found"),
    CONFLICT(409, "conflict"),
    FORBIDDEN(403, "forbidden"),
    INCOMPATIBLE(422, "incompatible"),
    QUOTA(507, "quota_exceeded"),
    UNAVAILABLE(502, "upstream_unavailable");

    private final int httpStatus;
    private final String problemCode;

    PluginErrorKind(int httpStatus, String problemCode) {
        this.httpStatus = httpStatus;
        this.problemCode = problemCode;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public String problemCode() {
        return problemCode;
    }
}
