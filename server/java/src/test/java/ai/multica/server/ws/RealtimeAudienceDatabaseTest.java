package ai.multica.server.ws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=realtime-test", "COLLAB_INTERNAL_URL=", "ACCESS_ALLOWED_EMAILS="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Transactional
class RealtimeAudienceDatabaseTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;

    private final UUID workspace = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();
    private final UUID guest = UUID.randomUUID();
    private final UUID hidden = UUID.randomUUID();
    private final UUID source = UUID.randomUUID();
    private final UUID target = UUID.randomUUID();
    private final Map<String, JsonNode> frames = new LinkedHashMap<>();
    private RealtimeBroadcastPipeline pipeline;

    @BeforeEach
    void setup() throws Exception {
        jdbc.update("INSERT INTO workspace(id,name,slug) VALUES (?,'Realtime',?)", workspace, "rt-" + workspace);
        for (UUID user : new UUID[]{owner, other, guest}) {
            jdbc.update("INSERT INTO \"user\"(id,name,email) VALUES (?,'Reader',?)", user, user + "@example.test");
            jdbc.update("INSERT INTO member(workspace_id,user_id,role) VALUES (?,?,?)",
                    workspace, user, user.equals(guest) ? "guest" : "member");
        }
        jdbc.update("INSERT INTO project(id,workspace_id,title,visibility) VALUES (?,?,'Hidden','private')", hidden, workspace);
        jdbc.update("INSERT INTO project_member(workspace_id,project_id,user_id) VALUES (?,?,?)", workspace, hidden, owner);
        jdbc.update("""
                INSERT INTO issue(id,workspace_id,number,title,creator_type,creator_id,project_id)
                VALUES (?,?,1,'Source','member',?,NULL), (?,?,2,'Target','member',?,?)
                """, source, workspace, owner, target, workspace, owner, hidden);
        var hub = mock(ClientRealtimeHub.class);
        doAnswer(call -> {
            String scope = call.getArgument(0);
            String id = call.getArgument(1);
            record(scope + ":" + id, call.getArgument(2));
            return null;
        }).when(hub).broadcastToScope(anyString(), anyString(), anyString(), anyString());
        doAnswer(call -> {
            record("user:" + call.getArgument(0), call.getArgument(1));
            return null;
        }).when(hub).sendToUser(anyString(), anyString(), anyString(), anyString());
        pipeline = new RealtimeBroadcastPipeline(hub, mock(ShardedRedisRealtimeRelay.class),
                new PrivateProjectAudienceResolver(JdbcClient.create(jdbc), json), new RealtimeMetrics(), json);
    }

    private void record(String key, String frame) throws Exception {
        assertThat(frames.put(key, json.readTree(frame))).as("duplicate delivery to %s", key).isNull();
    }

    private void publish(String type, Map<String, Object> payload) {
        frames.clear();
        pipeline.onWorkspaceEvent(new WorkspaceEvent(workspace, type, "system", null, payload));
    }

    private String member(UUID user) {
        return "workspace_member:" + workspace + ":" + user;
    }

    @Test
    void movedDuplicateAndDeletedTargetsAreProjectedIndependently() {
        var issue = Map.of("id", source, "duplicate_of", Map.of("id", target, "title", "private"));
        var update = Map.<String, Object>of("issue", issue, "duplicate_of_issue_id", target,
                "prev_duplicate_of_issue_id", UUID.randomUUID(), "prev_title", "hidden");
        publish("issue:updated", update);
        assertThat(frames).containsOnlyKeys(member(owner), member(other));
        var visible = frames.get(member(owner)).path("payload");
        var redacted = frames.get(member(other)).path("payload");
        assertThat(visible.at("/issue/duplicate_of/id").textValue()).isEqualTo(target.toString());
        assertThat(visible.has("prev_title")).isFalse();
        assertThat(visible.get("prev_duplicate_of_issue_id").isNull()).isTrue();
        assertThat(redacted.get("duplicate_of_issue_id").isNull()).isTrue();
        assertThat(redacted.at("/issue/duplicate_of").isNull()).isTrue();

        publish("issue:updated", Map.of("issue", issue, "duplicate_of_issue_id", target,
                "prev_duplicate_of_issue_id", target));
        assertThat(frames).containsOnlyKeys("workspace:" + workspace);
        var common = frames.get("workspace:" + workspace).path("payload");
        assertThat(common.get("duplicate_of_issue_id").isNull()).isTrue();
        assertThat(common.path("issue").has("duplicate_of")).isFalse();

        jdbc.update("DELETE FROM issue WHERE id=?", target);
        jdbc.update("DELETE FROM project WHERE id=?", hidden);
        publish("issue:updated", update);
        assertThat(frames).containsOnlyKeys("workspace:" + workspace);
        assertThat(frames.get("workspace:" + workspace).at("/payload/issue/duplicate_of").isNull()).isTrue();
    }

    @Test
    void activityChecksBothSourceAndTargetAndNormalizesStoredRows() {
        var details = Map.of("from_id", hidden, "from_name", "private", "to_id", "invalid", "to_name", "deleted");
        publish("activity:created", Map.of("activity", Map.of("issue_id", source,
                "workspace_id", workspace, "action", "project_changed", "details", details)));
        assertThat(frames).containsOnlyKeys(member(owner), member(other));
        var event = frames.get(member(owner)).path("payload");
        assertThat(event.path("issue_id").textValue()).isEqualTo(source.toString());
        assertThat(event.at("/entry/type").textValue()).isEqualTo("activity");
        assertThat(event.at("/entry/details/from_name").textValue()).isEqualTo("private");
        assertThat(event.at("/entry/details").has("to_name")).isFalse();
        assertThat(frames.get(member(other)).at("/payload/entry/details").isEmpty()).isTrue();

        var privateSource = UUID.randomUUID();
        jdbc.update("INSERT INTO project(id,workspace_id,title,visibility) VALUES (?,?,'Source','private')",
                privateSource, workspace);
        jdbc.update("INSERT INTO project_member(workspace_id,project_id,user_id) VALUES (?,?,?)",
                workspace, privateSource, other);
        jdbc.update("UPDATE issue SET project_id=? WHERE id=?", privateSource, source);
        publish("project:members_changed", Map.of("project_id", privateSource));
        publish("activity:created", Map.of("issue_id", source, "entry", Map.of(
                "action", "blocker_added", "details", Map.of("blocker_id", target, "blocker_identifier", "HID-2"))));
        assertThat(frames).containsOnlyKeys(member(other));
        assertThat(frames.get(member(other)).at("/payload/entry/details").isEmpty()).isTrue();
    }

    private UUID agent() {
        return jdbc.queryForObject("""
                INSERT INTO agent(workspace_id,name,runtime_mode,owner_id,tool_details_visibility)
                VALUES (?,'Fixture','cloud',?,'restricted') RETURNING id
                """, UUID.class, workspace, owner);
    }

    @Test
    void chatTranscriptIsCreatorOnlyAndToolDetailsAreRestricted() {
        UUID agent = agent();
        UUID chat = jdbc.queryForObject("""
                INSERT INTO chat_session(workspace_id,agent_id,creator_id) VALUES (?,?,?) RETURNING id
                """, UUID.class, workspace, agent, other);
        UUID task = jdbc.queryForObject("""
                INSERT INTO agent_task_queue(agent_id,chat_session_id,status,completed_at) VALUES (?,?,'completed',now()) RETURNING id
                """, UUID.class, agent, chat);

        publish("task:message", Map.of("task_id", task, "seq", 1, "type", "text", "content", "private"));
        assertThat(frames).containsOnlyKeys(member(other));
        assertThat(frames.get(member(other)).at("/payload/content").textValue()).isEqualTo("private");
        var tool = Map.<String, Object>of("task_id", task, "seq", 2, "type", "tool_result", "output", "restricted",
                "input", Map.of("key", "hidden"), "content", "private", "output_truncated", false);
        publish("task:message", tool);
        assertThat(frames).containsOnlyKeys(member(other));
        var stripped = frames.get(member(other)).path("payload");
        assertThat(stripped.path("details_hidden").asBoolean()).isTrue();
        assertThat(stripped.size()).isEqualTo(4);
        jdbc.update("UPDATE chat_session SET creator_id=? WHERE id=?", owner, chat);
        publish("task:message", tool);
        assertThat(frames).containsOnlyKeys(member(owner));
        assertThat(frames.get(member(owner)).at("/payload/output").textValue()).isEqualTo("restricted");
        jdbc.update("DELETE FROM chat_session WHERE id=?", chat);
        publish("task:message", tool);
        assertThat(frames).isEmpty();
    }

    @Test
    void privateDocumentHistoryStaysPrivateAfterDeletion() {
        UUID doc = jdbc.queryForObject("""
                INSERT INTO doc(workspace_id,title,visibility,owner_id,created_by_type,created_by_id,updated_by_type,updated_by_id)
                VALUES (?,'Doc','private',?,'member',?,'member',?) RETURNING id
                """, UUID.class, workspace, owner, owner, owner);
        UUID task = jdbc.queryForObject("""
                INSERT INTO agent_task_queue(agent_id,doc_id,doc_thread_id,doc_comment_id,status,completed_at,originator_user_id,accountable_user_id)
                VALUES (?,?,?,?,'completed',now(),?,?) RETURNING id
                """, UUID.class, agent(), doc, UUID.randomUUID(), UUID.randomUUID(), other, other);
        var message = Map.<String, Object>of("task_id", task, "type", "text", "content", "private");
        publish("task:message", message);
        assertThat(frames).containsOnlyKeys(member(owner));
        jdbc.update("DELETE FROM doc WHERE id=?", doc);
        publish("task:message", message);
        assertThat(frames).containsOnlyKeys(member(other));
    }

    @Test
    void onlyBoundedNotificationsReachOtherWorkspacesWhileSourceMembershipIsCurrent() {
        UUID session = jdbc.queryForObject("""
                INSERT INTO chat_session(workspace_id,agent_id,creator_id) VALUES (?,?,?) RETURNING id
                """, UUID.class, workspace, agent(), owner);
        String longReply = "⚙".repeat(250);
        var done = Map.<String, Object>of("chat_session_id", session, "message_id", UUID.randomUUID(),
                "content", "  \n" + longReply, "notification", Map.of("workspace_id", workspace, "title", "Reply"));
        publish("chat:done", done);
        assertThat(frames).containsOnlyKeys(member(owner), "user:" + owner);
        var preview = frames.get("user:" + owner);
        assertThat(preview.path("type").textValue()).isEqualTo("chat:reply_notification");
        assertThat(preview.at("/payload/body").textValue()).isEqualTo("⚙".repeat(200) + "…");
        assertThat(frames.get(member(owner)).at("/payload/content").textValue()).endsWith(longReply);
        jdbc.update("DELETE FROM member WHERE workspace_id=? AND user_id=?", workspace, owner);
        publish("chat:done", done);
        assertThat(frames).containsOnlyKeys(member(owner));
    }
}
