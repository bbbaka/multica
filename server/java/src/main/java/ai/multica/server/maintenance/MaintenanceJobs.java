package ai.multica.server.maintenance;

import static ai.multica.server.maintenance.MaintenanceHttp.busy;
import static ai.multica.server.maintenance.MaintenanceHttp.conflict;
import static ai.multica.server.maintenance.MaintenanceHttp.databaseFailure;
import static ai.multica.server.maintenance.MaintenanceHttp.invalid;

import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.maintenance.MaintenanceHttp.Failure;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class MaintenanceJobs {
    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;
    private static final String TYPE = "issue_status_category";
    private static final String LOAD = "SELECT * FROM maintenance_job WHERE id=?";
    private final JdbcClient jdbc;
    private final ObjectMapper mapper;
    private final TransactionTemplate transactions;
    private final StatusCategories processor;

    MaintenanceJobs(JdbcClient jdbc, PlatformTransactionManager manager, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.transactions = new TransactionTemplate(manager);
        this.transactions.setTimeout(15);
        this.processor = new StatusCategories(jdbc);
    }

    record Row(ObjectNode job, String hash) {}
    private record Mutation(ObjectNode job, Failure error) {}

    private Row read(ResultSet row, int index) throws SQLException {
        var job = JSON.objectNode();
        for (String name : new String[]{"id", "job_type", "scope_key", "idempotency_key", "status", "last_error"}) {
            job.put(name, row.getString(name));
        }
        job.put("job_version", row.getInt("job_version")).put("revision", row.getLong("revision"))
                .put("dry_run", row.getBoolean("dry_run"));
        for (String name : new String[]{"options", "parameters", "checkpoint", "progress", "result"}) {
            try {
                job.set(name, mapper.readTree(row.getString(name)));
            } catch (JsonProcessingException malformed) {
                throw new SQLException("Invalid job state", malformed);
            }
        }
        for (String name : new String[]{"next_allowed_at", "created_at", "updated_at", "completed_at"}) {
            var value = row.getTimestamp(name);
            if (value != null) job.put(name, value.toInstant().toString());
        }
        return new Row(job, row.getString("request_hash"));
    }

    static void fields(JsonNode object, String... keys) {
        if (!object.isObject()) throw invalid("expected JSON object");
        var allowed = Set.of(keys);
        object.fieldNames().forEachRemaining(name -> {
            if (!allowed.contains(name)) throw invalid("json: unknown field \"" + name + "\"");
        });
    }

    static long number(JsonNode object, String name, long fallback) {
        JsonNode value = object.get(name);
        if (value == null || value.isNull()) return fallback;
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw invalid("");
        return value.longValue();
    }

    static boolean flag(JsonNode object, String name, boolean fallback) {
        JsonNode value = object.get(name);
        if (value == null || value.isNull()) return fallback;
        if (!value.isBoolean()) throw invalid("");
        return value.booleanValue();
    }

    private static String string(JsonNode object, String name) {
        var value = object.path(name);
        if (value.isNull() || value.isMissingNode()) return "";
        if (!value.isTextual()) throw invalid("");
        return value.textValue();
    }

    private static ObjectNode options(JsonNode input) {
        if (input == null || input.isNull()) input = JSON.objectNode();
        fields(input, "batch_size", "delay_ms", "lock_timeout_ms", "statement_timeout_ms");
        long batch = number(input, "batch_size", 0);
        long delay = number(input, "delay_ms", 0);
        long lock = number(input, "lock_timeout_ms", 0);
        long statement = number(input, "statement_timeout_ms", 0);
        if (batch == 0) batch = 500;
        if (delay == 0) delay = 100;
        if (lock == 0) lock = 500;
        if (statement == 0) statement = 3000;
        if (batch < 1 || batch > 5000 || delay < 1 || delay > 60000 || lock < 1 || statement < lock || statement > 5000) {
            throw invalid("batch_size 1..5000, delay_ms 1..60000, 1 <= lock_timeout_ms <= statement_timeout_ms <= 5000");
        }
        // This field order is part of the Go idempotency hash.
        return JSON.objectNode().put("batch_size", batch).put("delay_ms", delay)
                .put("lock_timeout_ms", lock).put("statement_timeout_ms", statement);
    }

    private static ObjectNode parameters(JsonNode request) {
        if (!TYPE.equals(string(request, "job_type")) || number(request, "job_version", 0) != 1) {
            throw new Failure(409, "maintenance job conflict: unsupported job type/version", false);
        }
        var parameters = request.has("parameters") ? request.get("parameters") : JSON.objectNode();
        fields(parameters, "writers_upgraded");
        boolean upgraded = flag(parameters, "writers_upgraded", false);
        if (!"database".equals(string(request, "scope_key"))) throw invalid("this processor requires scope_key=database");
        if (!flag(request, "dry_run", true) && !upgraded) {
            throw invalid("confirm PR1 is fully deployed using writers_upgraded=true");
        }
        return JSON.objectNode().put("writers_upgraded", upgraded);
    }

    private void timeouts(int lock, int statement) {
        jdbc.sql("SELECT set_config('lock_timeout', ?, true), set_config('statement_timeout', ?, true)")
                .params(lock + "ms", statement + "ms").query((row, i) -> true).single();
    }

    private void timeouts(JsonNode options) {
        timeouts(options.get("lock_timeout_ms").asInt(), options.get("statement_timeout_ms").asInt());
    }

    private Failure missing() {
        return new Failure(404, "maintenance job not found", false);
    }

    ObjectNode get(UUID id) {
        return jdbc.sql(LOAD).param(id).query(this::read).optional().orElseThrow(this::missing).job();
    }

    ObjectNode create(JsonNode input) {
        fields(input, "job_type", "job_version", "scope_key", "idempotency_key", "dry_run", "options", "parameters");
        String key = string(input, "idempotency_key");
        if (key.isEmpty() || key.getBytes(StandardCharsets.UTF_8).length > 200
                || string(input, "scope_key").getBytes(StandardCharsets.UTF_8).length > 200) throw invalid("");
        ObjectNode options = options(input.get("options"));
        boolean dry = flag(input, "dry_run", true);
        ObjectNode params = parameters(input);
        String hash = AccountPolicy.hash(JSON.arrayNode().add(TYPE).add(1).add("database").add(dry)
                .add(options).add(params).toString());
        return transactions.execute(tx -> {
            timeouts(options);
            int count = jdbc.sql("""
                    SELECT count(*) FROM pg_index WHERE indrelid='maintenance_job'::regclass
                      AND indexrelid IN (to_regclass('idx_maintenance_job_id'),to_regclass('idx_maintenance_job_idempotency'),
                                         to_regclass('idx_maintenance_job_active')) AND indisvalid AND indisunique
                    """).query(Integer.class).single();
            if (count != 3) {
                throw new Failure(500, "maintenance indexes are missing or invalid; finish migrations 480-482", false);
            }
            if (!jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtextextended(?,0))")
                    .param("maintenance:" + TYPE + ":database").query(Boolean.class).single()) throw busy();
            var existing = jdbc.sql("SELECT * FROM maintenance_job WHERE idempotency_key=?")
                    .param(key).query(this::read).optional();
            if (existing.isPresent()) {
                if (!existing.get().hash().equals(hash)) throw conflict().withJob(existing.get().job());
                return existing.get().job();
            }
            processor.check();
            return jdbc.sql("""
                    INSERT INTO maintenance_job(job_type,job_version,scope_key,idempotency_key,status,dry_run,
                                                options,parameters,request_hash)
                    VALUES (?,1,'database',?,'ready',?,?::jsonb,?::jsonb,?) RETURNING *
                    """).params(TYPE, key, dry, options.toString(), params.toString(), hash)
                    .query(this::read).single().job();
        });
    }

    ObjectNode mutate(UUID id, String action, JsonNode input) {
        if ("configure".equals(action)) fields(input, "revision", "options");
        else fields(input, "revision");
        long revision = number(input, "revision", -1);
        if (revision < 0) throw invalid("");
        var configured = "configure".equals(action) ? options(input.get("options")) : null;
        Mutation result = transactions.execute(tx -> {
            timeouts(500, 5000);
            var job = jdbc.sql(LOAD + " FOR UPDATE NOWAIT").param(id)
                    .query(this::read).optional().orElseThrow(this::missing).job();
            String status = job.get("status").asText();
            if (job.get("revision").asLong() != revision || status.equals("completed") || status.equals("cancelled")) {
                throw conflict().withJob(job);
            }
            Failure error = null;
            switch (action) {
                case "configure" -> {
                    if (!"paused".equals(status)) throw conflict().withJob(job);
                    job.set("options", configured);
                }
                case "pause" -> job.put("status", "paused");
                case "resume" -> job.put("status", "ready");
                case "cancel" -> job.put("status", "cancelled");
                case "advance" -> error = advance(job, tx);
                default -> throw invalid("");
            }
            boolean delay = "advance".equals(action) || configured != null;
            var saved = jdbc.sql("""
                    UPDATE maintenance_job SET status=:status, revision=revision+1, checkpoint=:checkpoint::jsonb,
                      progress=:progress::jsonb, result=:result::jsonb, last_error=:error, updated_at=clock_timestamp(),
                      next_allowed_at=CASE WHEN :delay THEN greatest(next_allowed_at,
                        clock_timestamp() + :ms * interval '1 millisecond') ELSE next_allowed_at END,
                      options=:options::jsonb, completed_at=CASE WHEN :status IN ('completed','cancelled')
                        THEN clock_timestamp() ELSE completed_at END
                    WHERE id=:id RETURNING *
                    """).param("id", id).param("status", job.get("status").asText())
                    .param("checkpoint", job.get("checkpoint").toString()).param("progress", job.get("progress").toString())
                    .param("result", job.get("result").toString()).param("error", job.get("last_error").asText())
                    .param("delay", delay).param("ms", job.at("/options/delay_ms").asInt())
                    .param("options", job.get("options").toString()).query(this::read).single().job();
            return new Mutation(saved, error);
        });
        // An unsuccessful step still commits the paused state and its new revision.
        if (result.error() != null) throw result.error().withJob(result.job());
        return result.job();
    }

    private Failure advance(ObjectNode job, TransactionStatus tx) {
        if (!"ready".equals(job.get("status").asText())) throw conflict().withJob(job);
        if (!jdbc.sql("SELECT clock_timestamp() >= ?").param(Timestamp.from(Instant.parse(job.get("next_allowed_at").asText())))
                .query(Boolean.class).single()) {
            throw new Failure(429, "maintenance job rate limited", true).withJob(job);
        }
        try {
            parameters(job);
            job.set("options", options(job.get("options")));
        } catch (Failure invalid) {
            throw invalid.withJob(job);
        }
        Object savepoint = tx.createSavepoint();
        Failure failure;
        try {
            timeouts(job.get("options"));
            processor.check();
            processor.step(job);
            tx.releaseSavepoint(savepoint);
            job.put("last_error", "");
            return null;
        } catch (DataAccessException database) {
            failure = databaseFailure(database);
        } catch (Failure validation) {
            failure = validation;
        }
        tx.rollbackToSavepoint(savepoint);
        tx.releaseSavepoint(savepoint);
        job.put("last_error", failure.getMessage()).put("status", "paused");
        return failure;
    }
}
