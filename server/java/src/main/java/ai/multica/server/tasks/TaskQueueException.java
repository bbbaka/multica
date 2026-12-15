package ai.multica.server.tasks;

/** Base domain exception for task queue lifecycle operations, carrying HTTP status and machine code. */
public class TaskQueueException extends RuntimeException {
    private final int httpStatus;
    private final String errorCode;

    public TaskQueueException(int httpStatus, String errorCode, String message) {
        super(message);
        this.httpStatus = httpStatus;
        this.errorCode = errorCode;
    }

    public TaskQueueException(int httpStatus, String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.httpStatus = httpStatus;
        this.errorCode = errorCode;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public String errorCode() {
        return errorCode;
    }
}
