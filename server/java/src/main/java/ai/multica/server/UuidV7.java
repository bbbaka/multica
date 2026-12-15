package ai.multica.server;

import java.security.SecureRandom;
import java.util.UUID;

public final class UuidV7 {
    private static final SecureRandom RANDOM = new SecureRandom();

    private UuidV7() {}

    public static UUID next() {
        return at(System.currentTimeMillis());
    }

    public static UUID generate() {
        return next();
    }

    public static UUID at(long epochMillis) {
        long randA = RANDOM.nextLong() & 0x0FFFL;
        long randB = (RANDOM.nextLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
        long msb = ((epochMillis & 0xFFFFFFFFFFFFL) << 16) | 0x7000L | randA;
        return new UUID(msb, randB);
    }
}
