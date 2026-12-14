package ai.multica.server;

/** Apply encoding/json's default HTML escaping after JSON serialization. */
public final class GoJson {
    private GoJson() {}

    public static String htmlSafe(String encoded) {
        return encoded.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
                .replace("\u2028", "\\u2028").replace("\u2029", "\\u2029");
    }
}
