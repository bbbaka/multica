package ai.multica.server.channels;

import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.ReplicaJob;
import jakarta.annotation.PreDestroy;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Owns exactly one transport loop per locally leased installation, with Go-compatible fencing. */
@Component
final class ChannelSupervisor {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelSupervisor.class);
    private static final SqlcQueries SQL = SqlcQueries.load("channel.sql");
    private static final DefaultRedisScript<Long> LEASE = new DefaultRedisScript<>("""
            local current = redis.call('GET', KEYS[1])
            if ARGV[1] == 'release' then
              if current == ARGV[2] then return redis.call('DEL', KEYS[1]) end
              return 0
            end
            if current == ARGV[2] or (not current and ARGV[1] == 'acquire') then
              redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
              return 1
            end
            return 0
            """, Long.class);

    private final JdbcClient jdbc;
    private final StringRedisTemplate redis;
    private final Environment env;
    private final Map<String, ChannelProvider> providers = new HashMap<>();
    private final Map<UUID, Connection> connections = new HashMap<>();
    private final String backend, namespace;
    private Duration ttl, renew, retry, margin, poll;
    private Instant nextScan = Instant.EPOCH;
    private boolean configured;

    ChannelSupervisor(JdbcClient jdbc, StringRedisTemplate redis, Environment env, List<ChannelProvider> providers) {
        this.jdbc = jdbc;
        this.redis = redis;
        this.env = env;
        for (var provider : providers) this.providers.put(provider.platform(), provider);
        backend = ChannelCryptoSupport.propOrDefault(env, "CHANNEL_WS_LEASE_BACKEND", "postgres").toLowerCase(java.util.Locale.ROOT);
        namespace = ChannelCryptoSupport.prop(env, "CHANNEL_WS_LEASE_NAMESPACE");
        try {
            boolean valid = "postgres".equals(backend) || "redis".equals(backend)
                    && !env.getProperty("REDIS_URL", "").isBlank() && namespace.matches("[A-Za-z0-9._-]+");
            ttl = duration("TTL", 180);
            poll = duration("POLL_INTERVAL", 30);
            renew = duration("RENEW_INTERVAL", 60);
            retry = duration("ERROR_RETRY_INTERVAL", 5);
            margin = duration("EXPIRY_SAFETY_MARGIN", 5);
            configured = valid && renew.plus(margin).compareTo(ttl) < 0 && ttl.toMillis() > 0;
        } catch (RuntimeException invalid) {
            configured = false;
        }
        if (!configured) LOG.warn("Channel supervisor disabled because the lease configuration is invalid");
    }

    private Duration duration(String name, int fallback) {
        String raw = ChannelCryptoSupport.propOrDefault(env, "CHANNEL_WS_LEASE_" + name, fallback + "s");
        if (!raw.matches("[0-9]+(ms|s|m|h|d)")) throw new IllegalArgumentException("Invalid lease interval");
        Duration value = DurationStyle.detectAndParse(raw);
        if (!value.isPositive()) throw new IllegalArgumentException("Invalid lease interval");
        return value;
    }

    private final class Connection {
        final Installation installation;
        final String token = UUID.randomUUID().toString();
        final Thread thread;
        volatile Instant safeUntil = Instant.EPOCH;
        Instant renewAt = Instant.EPOCH;

        Connection(Installation installation, ChannelProvider provider) {
            this.installation = installation;
            thread = Thread.ofVirtual().name("channel-" + installation.id()).unstarted(() -> {
                while (owned()) {
                    try {
                        provider.connect(installation, this::owned);
                    } catch (InterruptedException cancelled) {
                        Thread.currentThread().interrupt();
                        return;
                    } catch (Exception failure) {
                        // Provider exceptions may include a credential in the URL.
                        LOG.warn("Channel {} connection failed ({})", installation, failure.getClass().getSimpleName());
                    }
                    if (!owned()) return;
                    try {
                        Thread.sleep(retry);
                    } catch (InterruptedException cancelled) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            });
        }

        boolean owned() {
            return Instant.now().isBefore(safeUntil) && !thread.isInterrupted();
        }

        boolean extend(boolean acquire) {
            Instant now = Instant.now();
            if (!lease(installation.id(), token, acquire ? "acquire" : "renew")) return false;
            safeUntil = now.plus(ttl).minus(margin);
            renewAt = now.plus(renew);
            return owned();
        }

        void stop() {
            safeUntil = Instant.EPOCH;
            thread.interrupt();
            try {
                lease(installation.id(), token, "release");
            } catch (RuntimeException failed) {
                LOG.warn("Channel {} lease release failed, awaiting expiry", installation);
            }
        }
    }

    boolean lease(UUID id, String token, String operation) {
        if (!configured) return false;
        if ("redis".equals(backend)) {
            String key = "multica:channel-lease:v1:" + namespace + ":" + id;
            return Long.valueOf(1).equals(redis.execute(LEASE, List.of(key), operation, token, Long.toString(ttl.toMillis())));
        }
        if ("release".equals(operation)) {
            return jdbc.sql(SQL.statement("ReleaseChannelWSLease", "id")).param("id", id)
                    .param("current_token", token).update() == 1;
        }
        return jdbc.sql(SQL.statement("AcquireChannelWSLease")).param("id", id).param("new_token", token)
                .param("new_expires_at", Timestamp.from(Instant.now().plus(ttl)))
                .query((rs, i) -> true).optional().orElse(false);
    }

    @Bean
    ReplicaJob channelConnections() {
        return new ReplicaJob("channel_connections", Duration.ZERO, Duration.ofSeconds(1), Duration.ofSeconds(30),
                this::tick);
    }

    synchronized void tick() {
        if (!configured) return;
        Instant now = Instant.now();
        connections.values().removeIf(connection -> {
            if (connection.owned() && connection.thread.isAlive()) {
                if (connection.renewAt.isAfter(now)) return false;
                try {
                    if (connection.extend(false)) return false;
                } catch (RuntimeException unavailable) {
                    connection.renewAt = now.plus(retry);
                    if (connection.owned()) return false;
                }
            }
            connection.stop();
            return true;
        });
        if (nextScan.isAfter(now)) return;
        var installations = jdbc.sql(SQL.statement("ListAllActiveChannelInstallations"))
                .query((rs, i) -> ChannelTextGateway.read(rs)).list();
        scan(installations);
        nextScan = now.plus(poll);
    }

    synchronized void scan(List<Installation> installations) {
        if (!configured) return;
        Set<UUID> active = new HashSet<>();
        for (Installation row : installations) {
            ChannelProvider provider = providers.get(row.platform());
            if (provider == null || row.box(env) == null || row.app().isBlank()) continue;
            active.add(row.id());
            var old = connections.get(row.id());
            if (old != null) {
                if (old.owned() && sameConnection(old.installation, row)) continue;
                connections.remove(row.id());
                old.stop();
            }
            var connection = new Connection(row, provider);
            if (!connection.extend(true)) continue;
            connections.put(row.id(), connection);
            connection.thread.start();
        }
        connections.values().removeIf(connection -> {
            if (active.contains(connection.installation.id())) return false;
            connection.stop();
            return true;
        });
    }

    private static boolean sameConnection(Installation previous, Installation next) {
        if (previous.equals(next)) return true;
        if (!"feishu".equals(next.platform()) || !previous.config().isObject() || !next.config().isObject()) return false;
        var before = (com.fasterxml.jackson.databind.node.ObjectNode) previous.config().deepCopy();
        var after = (com.fasterxml.jackson.databind.node.ObjectNode) next.config().deepCopy();
        before.remove("first_message_received_at");
        after.remove("first_message_received_at");
        return previous.workspace().equals(next.workspace()) && previous.agent().equals(next.agent())
                && java.util.Objects.equals(previous.installer(), next.installer()) && before.equals(after);
    }

    synchronized Set<UUID> ownedIds() {
        var ids = new HashSet<UUID>();
        connections.forEach((id, connection) -> {
            if (connection.owned()) ids.add(id);
        });
        return ids;
    }

    @PreDestroy
    synchronized void close() {
        connections.values().forEach(Connection::stop);
        connections.clear();
    }
}
