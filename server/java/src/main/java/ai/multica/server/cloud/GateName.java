package ai.multica.server.cloud;

/**
 * Known entitlement gates evaluated from Multica Cloud policy snapshots.
 */
public enum GateName {
    AUTOPILOT_RUNS("autopilot_runs"),
    MEMBERS("members"),
    STORAGE_BYTES("storage_bytes"),
    DASHBOARD_HISTORY_DAYS("dashboard_history_days"),
    APP_TOOL_CALLS("app_tool_calls"),
    GUEST_COUNT("guest_count");

    private final String wireValue;

    GateName(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }

    public static GateName fromWire(String raw) {
        if (raw == null) {
            return null;
        }
        return switch (raw) {
            case "autopilot_runs" -> AUTOPILOT_RUNS;
            case "members" -> MEMBERS;
            case "storage_bytes" -> STORAGE_BYTES;
            case "dashboard_history_days" -> DASHBOARD_HISTORY_DAYS;
            case "app_tool_calls" -> APP_TOOL_CALLS;
            case "guest_count" -> GUEST_COUNT;
            default -> null;
        };
    }
}
