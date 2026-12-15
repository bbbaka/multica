package ai.multica.server.cloud;

/**
 * Known paid features evaluated from Multica Cloud policy snapshots.
 */
public enum FeatureName {
    PRIVATE_PROJECTS("private_projects"),
    GUESTS("guests"),
    AGENT_INVOCATION_MEMBERS("agent_invocation_members"),
    RUNTIME_MEMBER_SHARING("runtime_member_sharing"),
    TEAM_APP_ACCOUNTS("team_app_accounts");

    private final String wireValue;

    FeatureName(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }

    public static FeatureName fromWire(String raw) {
        if (raw == null) {
            return null;
        }
        return switch (raw) {
            case "private_projects" -> PRIVATE_PROJECTS;
            case "guests" -> GUESTS;
            case "agent_invocation_members" -> AGENT_INVOCATION_MEMBERS;
            case "runtime_member_sharing" -> RUNTIME_MEMBER_SHARING;
            case "team_app_accounts" -> TEAM_APP_ACCOUNTS;
            default -> null;
        };
    }
}
