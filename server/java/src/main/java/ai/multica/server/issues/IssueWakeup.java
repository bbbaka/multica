package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;

/** A single version of a wakeup. Every dispatcher reloads this snapshot under the issue lock. */
record IssueWakeup(
        UUID id, UUID workspace, UUID issue, UUID agent, UUID creator, UUID source, UUID comment,
        long revision, String instruction, String kind, String mode, String systemRule,
        List<String> events, JsonNode condition, String state, boolean enabled, Instant disabled,
        Instant next, Instant expires, Long expirySeconds, String timeout, Long interval, String cron, String timezone,
        int fireCount, Integer maxFires, UUID lastTask, String actorType, UUID actorId, UUID filterAgent) {
    static final SqlcQueries SQL = SqlcQueries.load("wakeup.sql");
    static final SqlcQueries SYSTEM_SQL = SqlcQueries.load("system_wakeup.sql");
    private static final JsonMapper JSON = JsonMapper.builder().build();

    static IssueWakeup read(ResultSet rs, int index) throws SQLException {
        return new IssueWakeup(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                rs.getObject("issue_id", UUID.class), rs.getObject("agent_id", UUID.class),
                rs.getObject("created_by", UUID.class), rs.getObject("source_task_id", UUID.class),
                rs.getObject("parent_comment_id", UUID.class), rs.getLong("revision"), rs.getString("instruction"),
                rs.getString("kind"), rs.getString("mode"), rs.getString("system_rule"),
                Arrays.asList((String[]) rs.getArray("event_types").getArray()), parse(rs.getString("condition")),
                rs.getString("condition_state"), rs.getBoolean("enabled"), instant(rs, "disabled_at"),
                instant(rs, "next_fire_at"), instant(rs, "expires_at"), rs.getObject("expiry_seconds", Long.class), rs.getString("on_timeout"),
                rs.getObject("interval_seconds", Long.class), rs.getString("cron_expression"), rs.getString("timezone"),
                rs.getInt("fire_count"), rs.getObject("max_fires", Integer.class), rs.getObject("last_task_id", UUID.class),
                rs.getString("filter_actor_type"), rs.getObject("filter_actor_id", UUID.class),
                rs.getObject("filter_agent_id", UUID.class));
    }

    boolean system() { return systemRule != null; }

    boolean blockers() { return "blockers_done".equals(systemRule); }

    boolean scheduled() { return "every".equals(kind) || "cron".equals(kind); }

    boolean once() { return "once".equals(mode); }

    JsonNode publicCondition() {
        return blockers() ? object().put("type", systemRule) : condition;
    }

    record Receipt(UUID id, String type, JsonNode payload, UUID task) {
        static Receipt read(ResultSet rs, int index) throws SQLException {
            return new Receipt(rs.getObject("id", UUID.class), rs.getString("event_type"),
                    parse(rs.getString("payload")), rs.getObject("task_id", UUID.class));
        }
    }

    void record(JdbcClient jdbc, String key, String type, JsonNode payload) {
        jdbc.sql(SQL.statement("RecordWakeupReceipt")).param("id", UuidV7.next()).param("wakeup_id", id)
                .param("revision", revision).param("event_key", key).param("event_type", type)
                .param("payload", payload.toString(), Types.OTHER).query(Receipt::read).single();
    }

    static void consume(JdbcClient jdbc, List<Receipt> receipts, UUID task) {
        if (receipts.isEmpty()) return;
        jdbc.sql(SQL.statement("ConsumeWakeupReceipts"))
                .param("ids", new SqlArrayValue("uuid", receipts.stream().map(Receipt::id).toArray()))
                .param("task_id", task, Types.OTHER).update();
    }

    static ObjectNode object() {
        return JSON.createObjectNode();
    }

    static JsonNode parse(String value) {
        if (value == null) return null;
        try {
            return JSON.readTree(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid wakeup data", e);
        }
    }

    static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp ts = rs.getTimestamp(column);
        return ts == null ? null : ts.toInstant();
    }
}
