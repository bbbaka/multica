package ai.multica.server.plugins;

import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

/**
 * In-memory registry of short-lived {@code mpc_} callback tokens minted for
 * outbound hook invocations (5-minute TTL, revoked immediately when a synchronous
 * hook invocation returns).
 */
@Component
public class PluginCallbackTokens {
    public static final String PREFIX = "mpc_";
    public static final Duration TTL = Duration.ofMinutes(5);
    public static final int ENTROPY_BYTES = 32;

    public record HookActor(String type, UUID userId) {}

    public record CallbackGrant(
            UUID installationId,
            UUID workspaceId,
            String hookKey,
            String trigger,
            HookActor actor,
            UUID issueId,
            Instant expiresAt) {}

    private final Map<String, CallbackGrant> issued = new ConcurrentHashMap<>();

    public String issue(
            UUID installationId,
            UUID workspaceId,
            String hookKey,
            String trigger,
            HookActor actor,
            UUID issueId) {
        return issueWithTtl(installationId, workspaceId, hookKey, trigger, actor, issueId, TTL);
    }

    public String issueWithTtl(
            UUID installationId,
            UUID workspaceId,
            String hookKey,
            String trigger,
            HookActor actor,
            UUID issueId,
            Duration ttl) {
        sweepExpired();
        String token = PluginCrypto.mintPrefixedToken(PREFIX, ENTROPY_BYTES);
        CallbackGrant grant = new CallbackGrant(
                installationId,
                workspaceId,
                hookKey,
                trigger,
                actor,
                issueId,
                Instant.now().plus(ttl));
        issued.put(PluginCrypto.sha256Hex(token), grant);
        return token;
    }

    public CallbackGrant resolve(String rawToken) {
        if (rawToken == null) {
            throw PluginException.forbidden("invalid callback token");
        }
        String token = rawToken.strip();
        if (!token.startsWith(PREFIX)) {
            throw PluginException.forbidden("invalid callback token");
        }
        sweepExpired();
        String hash = PluginCrypto.sha256Hex(token);
        CallbackGrant grant = issued.get(hash);
        if (grant == null) {
            throw PluginException.forbidden("callback token is expired or unknown");
        }
        if (Instant.now().isAfter(grant.expiresAt())) {
            issued.remove(hash);
            throw PluginException.forbidden("callback token is expired or unknown");
        }
        return grant;
    }

    public void revoke(String rawToken) {
        if (rawToken == null || rawToken.isBlank()) {
            return;
        }
        issued.remove(PluginCrypto.sha256Hex(rawToken.strip()));
    }

    private void sweepExpired() {
        Instant now = Instant.now();
        Iterator<Map.Entry<String, CallbackGrant>> it = issued.entrySet().iterator();
        while (it.hasNext()) {
            if (now.isAfter(it.next().getValue().expiresAt())) {
                it.remove();
            }
        }
    }
}
