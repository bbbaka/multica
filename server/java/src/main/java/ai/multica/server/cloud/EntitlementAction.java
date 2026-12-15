package ai.multica.server.cloud;

/**
 * Enforcement action sent by Multica Cloud for an entitlement gate or paid feature.
 */
public enum EntitlementAction {
    OFF("off"),
    OBSERVE("observe"),
    ENFORCE("enforce");

    private final String wireValue;

    EntitlementAction(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }

    public static EntitlementAction fromWire(String raw) {
        if (raw == null) {
            return null;
        }
        return switch (raw) {
            case "off" -> OFF;
            case "observe" -> OBSERVE;
            case "enforce" -> ENFORCE;
            default -> null;
        };
    }
}
