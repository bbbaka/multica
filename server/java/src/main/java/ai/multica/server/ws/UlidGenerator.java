package ai.multica.server.ws;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.security.SecureRandom;
import java.time.Instant;

/**
 * Generates 26-character Crockford Base32 ULIDs and computes FNV-1a 32-bit shard indices
 * matching the Go {@code ShardedStreamRelay.shardFor} implementation.
 */
public final class UlidGenerator {
    private static final String CROCKFORD_BASE32 = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    private static final SecureRandom RANDOM = new SecureRandom();

    private UlidGenerator() {}

    public static String next() {
        return next(Instant.now());
    }

    public static String next(Instant now) {
        char[] out = new char[26];
        long millis = now.toEpochMilli();
        for (int i = 9; i >= 0; i--, millis >>>= 5) {
            out[i] = CROCKFORD_BASE32.charAt((int) (millis & 31));
        }
        byte[] entropy = new byte[16];
        RANDOM.nextBytes(entropy);
        for (int i = 0; i < 16; i++) {
            out[10 + i] = CROCKFORD_BASE32.charAt(entropy[i] & 31);
        }
        return new String(out);
    }

    public static int shardFor(String scopeType, String scopeId, int shards) {
        if (shards <= 1) {
            return 0;
        }
        int hash = 0x811c9dc5;
        byte[] key = (scopeType + '\0' + scopeId).getBytes(UTF_8);
        for (byte b : key) {
            hash = (hash ^ Byte.toUnsignedInt(b)) * 0x01000193;
        }
        return Integer.remainderUnsigned(hash, shards);
    }

    public static String shardStreamKey(String scopeType, String scopeId, int shards) {
        return "ws:relay:shard:" + shardFor(scopeType, scopeId, shards);
    }
}
