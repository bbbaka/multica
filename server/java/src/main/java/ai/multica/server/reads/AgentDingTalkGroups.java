package ai.multica.server.reads;

import static ai.multica.server.reads.AgentCatalogAccess.error;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
class AgentDingTalkGroups {
    private static final SqlcQueries SQL = SqlcQueries.load("dingtalk.sql");
    private static final String LIST = SQL.statement("ListDingTalkGroupPresencesByWorkspace");
    private static final String COUNTS = SQL.statement("CountInactiveDingTalkGroupPresencesByWorkspace");
    private static final String BOTS = SQL.statement("ListDingTalkBotIdentitiesByWorkspace");
    private static final Comparator<String> UTF8 = (a, b) -> Arrays.compareUnsigned(
            a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    private final AgentCatalogAccess access;
    private final AgentStatsPrivacy privacy;
    private final JdbcClient jdbc;
    private final boolean configured;

    AgentDingTalkGroups(AgentCatalogAccess access, AgentStatsPrivacy privacy, JdbcClient jdbc, Environment env) {
        this.access = access;
        this.privacy = privacy;
        this.jdbc = jdbc;
        String previous = env.getProperty("MULTICA_DINGTALK_SECRET_KEY_PREVIOUS", "");
        this.configured = valid(env.getProperty("MULTICA_DINGTALK_SECRET_KEY", ""))
                && (previous.isEmpty() || valid(previous));
    }

    private static boolean valid(String raw) {
        String encoded = raw.replace("\r", "").replace("\n", "");
        if (encoded.length() != 44) {
            return false;
        }
        try {
            byte[] key = Base64.getDecoder().decode(encoded);
            Arrays.fill(key, (byte) 0);
            return key.length == 32;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private record Bot(String installationId, String agentId, String botName, String botIdentityIssue,
                       String lastActiveAt, long mentionCount) {}
    private record Presence(String conversation, String title, Bot bot) {}
    private record Group(String conversationId, String conversationTitle, List<Bot> bots) {}
    private record Inventory(List<Group> groups, boolean groupDiscoverySupported, Map<String, Long> inactiveGroupCounts,
                             Map<String, Bot> botIdentities, @JsonInclude(JsonInclude.Include.NON_NULL) Long nextOffset) {}

    @TaskPermission
    @GetMapping("/api/agents/{id}/dingtalk/groups")
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        return access.handle(request, id, false, (ctx, agent) -> {
            if (!privacy.visibleAgent(ctx, TaskActor.from(request), agent.id())) {
                return error(403, "you do not have access to this agent");
            }
            if (!configured) {
                return ResponseEntity.ok(new Inventory(List.of(), true, Map.of(), Map.of(), null));
            }
            return inventory(request, ctx, agent.id());
        });
    }

    private ResponseEntity<?> inventory(HttpServletRequest request, ReadContext ctx, UUID agent) {
        String activity = parameter(request, "activity");
        boolean inactive = "inactive".equals(activity);
        if (!activity.isEmpty() && !inactive) {
            return error(400, "activity must be inactive when provided");
        }
        UUID installation = null;
        int limit = 0;
        long offset = 0;
        if (inactive) {
            String raw = parameter(request, "installation_id");
            if (raw.isEmpty()) {
                return error(400, "installation_id is required for inactive groups");
            }
            installation = ReadContext.parseId(raw);
            if (installation == null) {
                return error(400, "invalid installation_id");
            }
            long requested = number(parameter(request, "limit"), 20);
            if (requested < 1 || requested > 100) {
                return error(400, "limit must be between 1 and 100");
            }
            limit = (int) requested;
            offset = number(parameter(request, "offset"), 0);
            if (offset < 0) {
                return error(400, "offset must be a non-negative integer");
            }
        }
        String failure = "failed to list dingtalk groups";
        try {
            // The joined installation must be active, in this workspace and bound to this agent.
            var since = Timestamp.from(Instant.now().minus(90, ChronoUnit.DAYS));
            var rows = query(LIST, ctx, agent).param("active_since", since)
                    .param("filter_by_installation", inactive).param("filter_installation_id", installation)
                    .param("include_inactive", inactive).param("page_offset", (int) offset)
                    .param("page_limit", inactive ? limit + 1 : 0)
                    .query((rs, i) -> new Presence(rs.getString("conversation_id"), rs.getString("conversation_title"),
                            bot(rs, true))).list();
            Long next = null;
            if (inactive && rows.size() > limit) {
                rows = rows.subList(0, limit);
                next = offset + limit;
            }
            failure = "failed to count inactive dingtalk groups";
            var counts = new HashMap<String, Long>();
            query(COUNTS, ctx, agent).param("active_since", since).query(rs -> {
                counts.put(rs.getString("installation_id"), rs.getLong("group_count"));
            });
            failure = "failed to list dingtalk bot identities";
            var bots = new HashMap<String, Bot>();
            query(BOTS, ctx, agent).query(rs -> {
                var item = bot(rs, false);
                bots.put(item.installationId(), item);
            });
            return ResponseEntity.ok(new Inventory(groups(rows, ctx.id()), true, counts, bots, next));
        } catch (DataAccessException e) {
            return error(500, failure);
        }
    }

    private static List<Group> groups(List<Presence> rows, String agent) {
        var groups = new HashMap<String, Group>();
        for (var row : rows) {
            if (!agent.equals(row.bot().agentId())) {
                continue;
            }
            var group = groups.get(row.conversation());
            if (group == null || group.conversationTitle().isEmpty() && !row.title().isEmpty()) {
                group = new Group(row.conversation(), row.title(), group == null ? new ArrayList<>() : group.bots());
                groups.put(row.conversation(), group);
            }
            group.bots().add(row.bot());
        }
        var result = new ArrayList<>(groups.values());
        result.forEach(group -> group.bots().sort(Comparator.comparing(Bot::installationId)));
        result.sort(Comparator.comparing((Group row) -> row.conversationTitle().isEmpty())
                .thenComparing(Group::conversationTitle, UTF8).thenComparing(Group::conversationId, UTF8));
        return result;
    }

    private JdbcClient.StatementSpec query(String sql, ReadContext ctx, UUID agent) {
        return jdbc.sql(sql).param("workspace_id", ctx.workspaceId()).param("filter_by_agent", true).param("agent_id", agent);
    }

    private static Bot bot(ResultSet rs, boolean presence) throws SQLException {
        var last = presence ? rs.getTimestamp("last_active_at") : null;
        return new Bot(rs.getString("installation_id"), rs.getString("agent_id"), rs.getString("bot_name"),
                rs.getString("bot_identity_issue"), last == null ? "" : last.toInstant().truncatedTo(ChronoUnit.SECONDS).toString(),
                presence ? rs.getLong("mention_count") : 0);
    }

    private static String parameter(HttpServletRequest request, String name) {
        var value = request.getParameter(name);
        return value == null ? "" : value.strip();
    }

    private static long number(String raw, int fallback) {
        if (raw.isEmpty()) {
            return fallback;
        }
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            return -1;
        }
    }
}
