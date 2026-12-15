package ai.multica.server.maintenance;

import ai.multica.server.maintenance.MaintenanceHttp.Failure;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Version 1 runs only while both legacy and canonical category spellings are permitted. */
final class StatusCategories {
    private static final Map<String, String> CATEGORY = Map.of(
            "backlog", "unstarted", "todo", "unstarted", "in_progress", "started", "in_review", "started",
            "blocked", "started", "cancelled", "closed", "unstarted", "unstarted", "started", "started",
            "done", "done", "closed", "closed");
    private static final Set<String> SYSTEM = Set.of("backlog", "todo", "in_progress", "in_review", "blocked", "done", "cancelled");
    private static final List<String> COUNTERS = List.of("scanned", "updated", "would_update", "verified", "archived", "system");
    private final JdbcClient jdbc;

    StatusCategories(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    private Failure failure(String message) {
        return new Failure(500, message, false);
    }

    void check() {
        if (!jdbc.sql("SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version='478_issue_status_category_expand')")
                .query(Boolean.class).single()) throw failure("migration 478 is not applied");
        if (!jdbc.sql("""
                SELECT bool_and(issue_status_category(old_value)=new_value)
                FROM (VALUES ('backlog','unstarted'),('todo','unstarted'),('in_progress','started'),
                  ('in_review','started'),('blocked','started'),('cancelled','closed'),
                  ('unstarted','unstarted'),('started','started'),('done','done'),('closed','closed')) v(old_value,new_value)
                """).query(Boolean.class).single()) throw failure("category mapping does not match processor version 1");
        for (var constraint : List.of("issue_status_category_check", "issue_status_system_is_canonical")) {
            String expression = jdbc.sql("""
                    SELECT pg_get_expr(conbin,conrelid) FROM pg_constraint
                    WHERE conrelid='issue_status'::regclass AND conname=? AND contype='c'
                    """).param(constraint).query(String.class).optional().orElse("");
            for (String value : List.of("backlog", "todo", "in_progress", "in_review", "blocked", "cancelled",
                    "unstarted", "started", "done", "closed")) {
                if (!expression.contains("'" + value + "'")) throw failure("compatibility CHECK " + constraint + " lacks " + value);
            }
        }
        var effective = jdbc.sql("SELECT pg_get_functiondef('issue_effective_status(uuid,text)'::regprocedure)")
                .query(String.class).single();
        if (!effective.contains("WHEN 'cancelled'") || !effective.contains("WHEN 'closed'")) {
            throw failure("issue_effective_status does not recognize both terminal spellings");
        }
    }

    private record Status(UUID id, String key, String category, boolean system, boolean archived) {}

    void step(ObjectNode job) {
        var checkpoint = job.get("checkpoint");
        var oldProgress = job.get("progress");
        MaintenanceJobs.fields(checkpoint, "phase", "after_id");
        MaintenanceJobs.fields(oldProgress, "scanned", "updated", "would_update", "verified", "archived", "system", "categories");
        boolean dry = job.path("dry_run").asBoolean();
        String phase = checkpoint.path("phase").asText("");
        if (phase.isEmpty()) phase = "scan";
        if (!phase.equals("scan") && !phase.equals("verify")) throw failure("unknown checkpoint phase");
        boolean verifying = phase.equals("verify");
        String after = checkpoint.path("after_id").asText("");
        ObjectNode progress = oldProgress.deepCopy();
        for (String key : COUNTERS) progress.put(key, MaintenanceJobs.number(oldProgress, key, 0));
        if (!progress.hasNonNull("categories")) progress.putObject("categories");
        if (!progress.path("categories").isObject()) throw MaintenanceHttp.invalid("expected JSON object");
        ObjectNode counts = (ObjectNode) progress.get("categories");
        var rows = jdbc.sql("""
                SELECT id,key,category,is_system,archived_at IS NOT NULL AS archived FROM issue_status
                WHERE :after='' OR id > NULLIF(:after,'')::uuid ORDER BY id LIMIT :limit
                """).param("after", after).param("limit", job.at("/options/batch_size").asInt())
                .query((row, i) -> new Status(row.getObject("id", UUID.class), row.getString("key"),
                        row.getString("category"), row.getBoolean("is_system"), row.getBoolean("archived"))).list();
        for (Status row : rows) {
            String canonical = CATEGORY.get(row.category());
            if (canonical == null) throw failure("unknown category \"" + row.category() + "\" at status " + row.id());
            if (row.system() && (!SYSTEM.contains(row.key()) || !canonical.equals(CATEGORY.get(row.key()))
                    || !(row.category().equals(row.key()) || row.category().equals(canonical)))) {
                throw failure("noncanonical system status " + row.id());
            }
            if (verifying) {
                if (!canonical.equals(row.category())) {
                    throw failure("legacy category remains at status " + row.id() + "; investigate writers and start a new pass");
                }
                increment(progress, "verified");
            } else {
                increment(progress, "scanned");
                increment(counts, row.category());
                if (!canonical.equals(row.category())) increment(progress, "would_update");
                if (row.system()) increment(progress, "system");
                if (row.archived()) increment(progress, "archived");
            }
        }
        if (!rows.isEmpty()) {
            if (!verifying && !dry) {
                int updated = jdbc.sql("""
                        UPDATE issue_status SET category=issue_status_category(category)
                        WHERE id IN (:ids) AND category IN ('backlog','todo','in_progress','in_review','blocked','cancelled')
                        """).param("ids", rows.stream().map(Status::id).toList()).update();
                progress.put("updated", progress.path("updated").asLong() + updated);
            }
            after = rows.getLast().id().toString();
        } else if (!verifying && !dry) {
            phase = "verify";
            after = "";
        } else {
            ObjectNode result = JsonNodeFactory.instance.objectNode().put("dry_run", dry)
                    .put("checked_at", Instant.now().toString()).put("invalid", 0)
                    .put("writers_upgraded_is_operator_attestation", true);
            for (String key : List.of("scanned", "updated", "would_update", "verified")) result.set(key, progress.get(key));
            if (!dry) result.put("remaining_legacy", 0);
            job.set("result", result);
            job.put("status", "completed");
        }
        job.putObject("checkpoint").put("phase", phase).put("after_id", after);
        job.set("progress", progress);
    }

    private static void increment(ObjectNode object, String key) {
        object.put(key, MaintenanceJobs.number(object, key, 0) + 1);
    }
}
