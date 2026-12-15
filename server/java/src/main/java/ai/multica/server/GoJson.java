package ai.multica.server;

import java.time.Instant;

/** Go wire conventions used in signed and hashed JSON. */
public final class GoJson {
    private GoJson() {}

    public static String rfc3339Nano(Instant instant) {
        return instant.toString().replaceFirst("(\\.\\d*?[1-9])0+Z$", "$1Z");
    }

    public static String htmlSafe(String encoded) {
        return encoded.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
                .replace("\u2028", "\\u2028").replace("\u2029", "\\u2029");
    }
}
