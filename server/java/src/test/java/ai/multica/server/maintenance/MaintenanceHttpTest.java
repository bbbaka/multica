package ai.multica.server.maintenance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.ops.IsolatedServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.Properties;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "JWT_SECRET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class MaintenanceHttpTest {
    @Autowired JdbcConnectionDetails database;
    @Autowired ObjectMapper mapper;
    private final String schema = "maintenance_test_" + UUID.randomUUID().toString().replace("-", "");
    private final HttpClient client = HttpClient.newHttpClient();
    private final String key = UUID.randomUUID().toString();
    private DriverManagerDataSource source;
    private JdbcTemplate admin;
    private JdbcTemplate jdbc;
    private IsolatedServer server;

    @BeforeEach
    void start() throws Exception {
        admin = new JdbcTemplate(new DriverManagerDataSource(database.getJdbcUrl(), database.getUsername(), database.getPassword()));
        admin.execute("CREATE SCHEMA " + schema);
        source = new DriverManagerDataSource(database.getJdbcUrl(), database.getUsername(), database.getPassword());
        var props = new Properties();
        props.setProperty("currentSchema", schema + ",pg_catalog");
        source.setConnectionProperties(props);
        jdbc = new JdbcTemplate(source);
        jdbc.execute("CREATE TABLE schema_migrations(version text)");
        for (String name : new String[]{"332_issue_status", "333_issue_status_pkey_index", "478_issue_status_category_expand",
                "485_maintenance_job", "486_maintenance_job_id_index", "487_maintenance_job_idempotency_index",
                "488_maintenance_job_active_index"}) {
            jdbc.execute(new ClassPathResource("migrations/" + name + ".up.sql").getContentAsString(StandardCharsets.UTF_8));
        }
        jdbc.execute("INSERT INTO schema_migrations VALUES ('478_issue_status_category_expand')");
        jdbc.execute("""
                INSERT INTO issue_status(workspace_id,key,name,category,color,is_system)
                VALUES (gen_random_uuid(),'todo','Open','todo','#123456',true),
                       (gen_random_uuid(),'custom','Review','started','#123456',false)
                """);
        var service = new MaintenanceJobs(JdbcClient.create(source), new DataSourceTransactionManager(source), mapper);
        server = new IsolatedServer("maintenance", new InetSocketAddress("127.0.0.1", 0), new MaintenanceHttp(service, mapper), 16);
        server.start();
    }

    @AfterEach
    void stop() {
        if (server != null) server.stop();
        client.close();
        if (admin != null) admin.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    }

    private JsonNode call(String path, String body, int status) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.address().getPort() + "/maintenance/jobs" + path));
        if (body == null) request.GET();
        else request.POST(HttpRequest.BodyPublishers.ofString(body));
        var response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(status);
        assertThat(response.headers().firstValue("cache-control")).contains("no-store");
        return mapper.readTree(response.body());
    }

    private String create(boolean dry) {
        return """
                {"job_type":"issue_status_category","job_version":1,"scope_key":"database",
                 "idempotency_key":"%s","dry_run":%s,"parameters":{"writers_upgraded":true},
                 "options":{"batch_size":3,"delay_ms":1,"lock_timeout_ms":50,"statement_timeout_ms":1000}}
                """.formatted(key, dry);
    }

    @Test
    void compatibleCreationReplayRevisionChecksAndConfiguration() throws Exception {
        var job = call("", create(false), 200).get("job");
        assertThat(job.has("request_hash")).isFalse();
        assertThat(job.has("completed_at")).isFalse();
        String path = "/" + job.get("id").asText();
        assertThat(call("", create(true), 409).get("job")).isEqualTo(job);
        assertThat(call(path + "/configure", "{\"revision\":0}", 409).get("job")).isEqualTo(job);
        var advanced = call(path + "/advance", "{\"revision\":0}", 200).get("job");
        assertThat(advanced.at("/progress/updated").asInt()).isOne();
        assertThat(call(path + "/advance", "{\"revision\":0}", 409).get("job")).isEqualTo(advanced);
        call(path + "/pause", "{\"revision\":1}", 200);
        var configured = call(path + "/configure", "{\"revision\":2,\"options\":{\"delay_ms\":60000}}", 200).get("job");
        assertThat(call("", create(false), 200).get("job")).isEqualTo(configured);
        assertThat(call(path, null, 200).get("job")).isEqualTo(configured);
        call(path + "/resume", "{\"revision\":3}", 200);
        assertThat(call(path + "/advance", "{\"revision\":4}", 429).path("retryable").asBoolean()).isTrue();
        call(path + "/cancel", "{\"revision\":4}", 200);
        assertThat(call(path + "/resume", "{\"revision\":5}", 409).at("/job/status").asText()).isEqualTo("cancelled");
    }

    @Test
    void failedStepRollsBackToSavepointAndPersistsPause() throws Exception {
        String path = "/" + call("", create(false), 200).at("/job/id").asText();
        jdbc.execute("ALTER TABLE issue_status ADD CONSTRAINT fixture_failure CHECK (category <> 'unstarted')");
        var failure = call(path + "/advance", "{\"revision\":0}", 500);
        assertThat(failure.at("/job/status").asText()).isEqualTo("paused");
        assertThat(failure.at("/job/revision").asInt()).isOne();
        assertThat(failure.at("/job/last_error").asText()).isNotBlank();
        assertThat(jdbc.queryForObject("SELECT category FROM issue_status WHERE key='todo'", String.class)).isEqualTo("todo");
        assertThat(call(path, null, 200).get("job")).isEqualTo(failure.get("job"));
    }

    @Test
    void dryRunAndApplyCompleteWithIndependentVerification() throws Exception {
        for (boolean dry : new boolean[]{true, false}) {
            var job = call("", create(dry).replace(key, key + dry), 200).get("job");
            String path = "/" + job.get("id").asText();
            for (int i = 0; i < 5 && job.get("status").asText().equals("ready"); i++) {
                jdbc.execute("UPDATE maintenance_job SET next_allowed_at=clock_timestamp()");
                job = call(path + "/advance", "{\"revision\":" + job.path("revision").asInt() + "}", 200).get("job");
            }
            assertThat(job.get("status").asText()).isEqualTo("completed");
            assertThat(job.at("/result/would_update").asInt()).isOne();
            assertThat(job.at("/result/verified").asInt()).isEqualTo(dry ? 0 : 2);
            assertThat(jdbc.queryForObject("SELECT category FROM issue_status WHERE key='todo'", String.class))
                    .isEqualTo(dry ? "todo" : "unstarted");
        }
    }

    @Test
    void lockedRowAndAdvisoryLockReportRetryableBusy() throws Exception {
        try (Connection other = source.getConnection()) {
            other.setAutoCommit(false);
            other.createStatement().execute("SELECT pg_advisory_xact_lock(hashtextextended('maintenance:issue_status_category:database',0))");
            assertThat(call("", create(true), 409).path("retryable").asBoolean()).isTrue();
            other.rollback();
            String path = "/" + call("", create(true), 200).at("/job/id").asText();
            other.createStatement().execute("SELECT * FROM maintenance_job FOR UPDATE");
            assertThat(call(path + "/pause", "{\"revision\":0}", 409).path("retryable").asBoolean()).isTrue();
            other.rollback();
        }
    }

    @Test
    void invalidAndOversizedBodiesFailClosed() throws Exception {
        assertThat(MaintenanceHttp.address("")).isNull();
        assertThat(MaintenanceHttp.address("1234").getAddress().isLoopbackAddress()).isTrue();
        for (String bad : new String[]{"-1","0","65536",":1234","0.0.0.0:1234"}) {
            assertThatThrownBy(() -> MaintenanceHttp.address(bad)).isInstanceOf(IllegalArgumentException.class);
        }
        for (String invalid : new String[]{"null","[]","{} {}","{","{\"extra\":true}", " ".repeat(16384) + "{}",
                create(false).replace("true","false"), create(true).replace("\"batch_size\":3", "\"batch_size\":5001"),
                create(true).replace("writers_upgraded","unknown_option")}) {
            assertThat(call("", invalid, 400).path("error").asText()).startsWith("invalid maintenance request");
        }
        call("/invalid", null, 400);
        call("/" + UUID.randomUUID(), null, 404);
        call("/" + UUID.randomUUID() + "/advance", "{}", 400);
    }
}
