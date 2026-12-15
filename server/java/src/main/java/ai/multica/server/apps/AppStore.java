package ai.multica.server.apps;

import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Bind sqlc's positional and named arguments without duplicating its PostgreSQL queries. */
@Component
class AppStore {
    enum Query {
        APPS("connected_apps"), LARK("lark_apps"), REMOTE("remote_apps"), COMPOSIO("composio"),
        QUOTA("app_tool_call_quota"), INBOX("inbox"), WAKEUP("wakeup");

        private final SqlcQueries source;
        private final Map<String, String> statements = new ConcurrentHashMap<>();
        private static final String[] PARAMETERS = IntStream.range(0, 16).mapToObj(i -> "p" + i).toArray(String[]::new);

        Query(String file) {
            source = SqlcQueries.load(file + ".sql");
        }

        String sql(String name) {
            return statements.computeIfAbsent(name, k -> source.statement(k, PARAMETERS));
        }
    }

    static final class Row extends LinkedHashMap<String, Object> {
        UUID id(String key) { return (UUID) get(key); }
        UUID id() { return id("id"); }
        String str(String key) { return get(key) == null ? "" : get(key).toString(); }
        long number(String key) { return ((Number) getOrDefault(key, 0L)).longValue(); }
        byte[] bytes(String key) { return (byte[]) get(key); }
        List<?> list(String key) { return get(key) instanceof List<?> l ? l : List.of(); }

        // Never serialize a DB row wholesale. Project only fields in the response contract.
        Map<String, Object> fields(String names) {
            var fields = new LinkedHashMap<String, Object>();
            for (String key : names.split(" ")) {
                Object value = get(key);
                fields.put(key, value instanceof Timestamp ts ? ReadContext.timestamp(ts) : value);
            }
            return fields;
        }
    }

    final JdbcClient jdbc;
    final ObjectMapper json;
    final TransactionTemplate transaction;

    AppStore(JdbcClient jdbc, ObjectMapper json, PlatformTransactionManager transactions) {
        this.jdbc = jdbc;
        this.json = json;
        this.transaction = new TransactionTemplate(transactions);
    }

    static Map<String, Object> values(Object... pairs) {
        var values = new LinkedHashMap<String, Object>();
        for (int i = 0; i < pairs.length; i += 2) values.put((String) pairs[i], pairs[i + 1]);
        return values;
    }

    JdbcClient.StatementSpec query(Query source, String statement, Object... args) {
        var spec = jdbc.sql(source.sql(statement));
        int i = 0;
        for (Object arg : args) {
            if (arg instanceof Map<?, ?> named) {
                for (var pair : named.entrySet()) spec.param((String) pair.getKey(), pair.getValue());
            } else {
                spec.param("p" + i++, arg);
            }
        }
        return spec;
    }

    List<Row> rows(Query source, String statement, Object... args) {
        return query(source, statement, args).query(this::row).list();
    }

    Row find(Query source, String statement, Object... args) {
        return query(source, statement, args).query(this::row).optional().orElse(null);
    }

    Row row(ResultSet rs, int index) throws SQLException {
        var row = new Row();
        var columns = rs.getMetaData();
        for (int i = 1; i <= columns.getColumnCount(); i++) {
            Object value = rs.getObject(i);
            if (value instanceof java.sql.Array array) {
                try {
                    value = Arrays.asList((Object[]) array.getArray());
                } finally {
                    array.free();
                }
            } else if (value != null && ("jsonb".equals(columns.getColumnTypeName(i)) || "json".equals(columns.getColumnTypeName(i)))) {
                value = parse(value.toString());
            }
            row.put(columns.getColumnLabel(i), value);
        }
        return row;
    }

    JsonNode parse(String raw) {
        try {
            return json.readTree(raw);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("invalid JSON");
        }
    }

    String encode(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("invalid JSON");
        }
    }
}
