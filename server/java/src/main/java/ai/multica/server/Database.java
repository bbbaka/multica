package ai.multica.server;

import com.zaxxer.hikari.HikariDataSource;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.StringJoiner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.web.util.UriUtils;

@Component
final class Database implements JdbcConnectionDetails {
    private static final Logger LOG = LoggerFactory.getLogger(Database.class);
    private final Map<String, String> options = new LinkedHashMap<>();
    private final String jdbcUrl;
    private final String username;
    private final String password;

    Database(@Value("${DATABASE_URL:}") String databaseUrl) {
        String value = databaseUrl.isBlank()
                ? "postgres://multica:multica@localhost:5432/multica?sslmode=disable" : databaseUrl;
        try {
            URI uri = URI.create(value);
            if (!("postgres".equals(uri.getScheme()) || "postgresql".equals(uri.getScheme()))
                    || uri.getHost() == null || uri.getFragment() != null) {
                throw new IllegalArgumentException();
            }
            String[] auth = uri.getRawUserInfo() == null ? new String[0] : uri.getRawUserInfo().split(":", 2);
            var params = new StringJoiner("&");
            if (uri.getRawQuery() != null) {
                for (String part : uri.getRawQuery().split("&")) {
                    String[] pair = part.split("=", 2);
                    String key = UriUtils.decode(pair[0], StandardCharsets.UTF_8);
                    if (key.startsWith("pool_") || key.equals("target_session_attrs")
                            || key.equals("user") || key.equals("password")) {
                        options.put(key, pair.length > 1 ? UriUtils.decode(pair[1], StandardCharsets.UTF_8) : "");
                    } else {
                        params.add(part);
                    }
                }
            }
            username = options.getOrDefault("user", auth.length == 0 ? null : UriUtils.decode(auth[0], StandardCharsets.UTF_8));
            password = options.getOrDefault("password", auth.length < 2 ? null : UriUtils.decode(auth[1], StandardCharsets.UTF_8));
            jdbcUrl = "jdbc:postgresql://" + uri.getHost() + (uri.getPort() == -1 ? "" : ":" + uri.getPort())
                    + uri.getRawPath() + (params.length() == 0 ? "" : "?" + params);
        } catch (IllegalArgumentException e) {
            // URI parsing exceptions include the input, which can contain credentials.
            throw new IllegalArgumentException("Expected a postgres:// or postgresql:// DATABASE_URL with a host");
        }
    }

    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    HikariDataSource dataSource(Environment environment) {
        return pool(environment, false);
    }

    HikariDataSource pool(Environment env, boolean replica) {
        String prefix = replica ? "DATABASE_REPLICA_" : "DATABASE_";
        boolean active = env.getProperty("MULTICA_JAVA_PRIMARY", Boolean.class, false)
                || env.getProperty("MULTICA_JAVA_WORKERS", Boolean.class, false);
        int max = connections(env, prefix + "MAX_CONNS", "pool_max_conns", replica ? 10 : 25, false);
        int min = connections(env, prefix + "MIN_CONNS", "pool_min_conns", replica || !active ? 0 : 5, replica);
        var pool = new HikariDataSource();
        pool.setJdbcUrl(jdbcUrl);
        pool.setUsername(username);
        pool.setPassword(password);
        pool.setMaximumPoolSize(max);
        pool.setMinimumIdle(Math.min(min, max));
        pool.setMaxLifetime(millis("pool_max_conn_lifetime", replica ? Duration.ofMinutes(5) : Duration.ofHours(1)));
        long idle = millis("pool_max_conn_idle_time", Duration.ofMinutes(30));
        // Hikari disables the idle timer if the lifetime expires first.
        pool.setIdleTimeout(pool.getMaxLifetime() > 0 && idle >= pool.getMaxLifetime() - 1000 ? 0 : idle);
        pool.setInitializationFailTimeout(-1);
        pool.setConnectionTimeout(1800);
        pool.setValidationTimeout(1000);
        pool.setMetricsTrackerFactory(new PoolActivity());
        if (replica) {
            // Validate the server default before putting a physical connection into the read pool.
            String required = "standby".equals(options.get("target_session_attrs"))
                    ? "pg_is_in_recovery()" : "current_setting('transaction_read_only')='on'";
            pool.setConnectionInitSql("DO $guard$ BEGIN IF NOT (" + required + ") THEN "
                    + "RAISE EXCEPTION 'Expected a read-only PostgreSQL connection' USING ERRCODE='08004'; "
                    + "END IF; END $guard$");
        }
        return pool;
    }

    private int connections(Environment environment, String env, String key, int fallback, boolean allowZero) {
        if (options.containsKey(key)) {
            int value = Integer.parseInt(options.get(key));
            if (value < 0 || (value == 0 && key.equals("pool_max_conns"))) throw new IllegalArgumentException("Invalid pool size");
            fallback = value;
        }
        String configured = environment.getProperty(env, "");
        if (configured.isEmpty()) return fallback;
        try {
            int value = Integer.parseInt(configured);
            if (value > 0 || (allowZero && value == 0)) return value;
        } catch (NumberFormatException ignored) {
        }
        LOG.warn("Invalid {}. Using {}.", env, fallback);
        return fallback;
    }

    private long millis(String key, Duration fallback) {
        if (!options.containsKey(key)) return fallback.toMillis();
        String raw = options.get(key);
        if ("0".equals(raw)) return 0;
        long nanos = GoDuration.nanos(raw);
        if (nanos <= 0) throw new IllegalArgumentException("Invalid database pool duration");
        return Duration.ofNanos(nanos).toMillis();
    }

    @Override
    public String getJdbcUrl() {
        return jdbcUrl;
    }

    @Override
    public String getUsername() {
        return username;
    }

    @Override
    public String getPassword() {
        return password;
    }
}
