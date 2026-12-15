package ai.multica.server.channels;

import java.util.Properties;
import java.util.UUID;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** An isolated search path for workers that must scan queues across all workspaces. */
public final class ChannelTestSchema implements AutoCloseable {
    private final String name = "channel_" + UUID.randomUUID().toString().replace("-", "");
    private final JdbcTemplate admin;
    public final JdbcTemplate db;
    public final JdbcClient client;
    public final TransactionTemplate transactions;

    public ChannelTestSchema(JdbcConnectionDetails details, String... tables) {
        String url = details.getJdbcUrl();
        var source = new DriverManagerDataSource(url, details.getUsername(), details.getPassword());
        var props = new Properties();
        props.setProperty("currentSchema", name + ",pg_catalog");
        source.setConnectionProperties(props);
        db = new JdbcTemplate(source);
        client = JdbcClient.create(source);
        transactions = new TransactionTemplate(new DataSourceTransactionManager(source));
        admin = new JdbcTemplate(new DriverManagerDataSource(url, details.getUsername(), details.getPassword()));
        admin.execute("CREATE SCHEMA " + name);
        try {
            for (String table : tables) {
                db.execute("CREATE TABLE " + table + " (LIKE public." + table + " INCLUDING DEFAULTS INCLUDING INDEXES)");
            }
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    @Override
    public void close() {
        admin.execute("DROP SCHEMA IF EXISTS " + name + " CASCADE");
    }
}
