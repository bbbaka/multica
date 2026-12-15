package ai.multica.server.events;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.events.MentionParser.Mention;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {
    "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
    "REDIS_URL=",
    "MULTICA_CLOUD_URL=",
    "JWT_SECRET=domain-event-listeners-test-secret",
    "ACCESS_ALLOWED_EMAILS=",
    "MULTICA_JAVA_DOMAIN_LISTENERS=true"
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@Import(DomainEventListenersTest.WorkspaceEventCaptureConfig.class)
class DomainEventListenersTest {

    @TestConfiguration
    static class WorkspaceEventCaptureConfig {
        @Bean
        CapturedWorkspaceEvents capturedWorkspaceEvents() {
            return new CapturedWorkspaceEvents();
        }
    }

    static class CapturedWorkspaceEvents {
        private final List<WorkspaceEvent> events = new CopyOnWriteArrayList<>();

        @EventListener
        public void onEvent(WorkspaceEvent event) {
            events.add(event);
        }

        void clear() {
            events.clear();
        }

        List<WorkspaceEvent> ofType(UUID workspaceId, String type) {
            List<WorkspaceEvent> out = new ArrayList<>();
            for (WorkspaceEvent ev : events) {
                if (workspaceId.equals(ev.workspaceId()) && type.equals(ev.type())) {
                    out.add(ev);
                }
            }
            return out;
        }
    }

    @Autowired private DomainEventListeners listeners;
    @Autowired private ApplicationEventPublisher eventPublisher;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private TransactionTemplate transactions;
    @Autowired private CapturedWorkspaceEvents captured;
    @Autowired private ObjectMapper json;

    private Map<String, Object> parseJsonMap(String raw) {
        try {
            return json.readValue(raw, new TypeReference<>() {});
        } catch (Exception e) {
            throw new AssertionError("Failed to parse JSON: " + raw, e);
        }
    }

    private UUID workspace;
    private UUID creatorUser;
    private UUID assigneeUser;
    private UUID watcherUser;
    private UUID runtime;
    private UUID workerAgent;
    private UUID leaderAgent;
    private UUID project;

    @BeforeEach
    void setUp() {
        workspace = UUID.randomUUID();
        creatorUser = UUID.randomUUID();
        assigneeUser = UUID.randomUUID();
        watcherUser = UUID.randomUUID();
        runtime = UUID.randomUUID();
        workerAgent = UUID.randomUUID();
        leaderAgent = UUID.randomUUID();
        project = UUID.randomUUID();
        captured.clear();

        transactions.executeWithoutResult(tx -> {
            jdbc.update(
                    "INSERT INTO workspace (id, name, slug, issue_prefix) VALUES (?, 'Events WS', ?, 'EVT')",
                    workspace,
                    "events-" + workspace);
            jdbc.update(
                    "INSERT INTO \"user\" (id, name, email) VALUES (?, 'Creator', ?), (?, 'Assignee', ?), (?, 'Watcher', ?)",
                    creatorUser,
                    creatorUser + "@example.test",
                    assigneeUser,
                    assigneeUser + "@example.test",
                    watcherUser,
                    watcherUser + "@example.test");
            jdbc.update(
                    "INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner'), (?, ?, 'member'), (?, ?, 'member')",
                    workspace,
                    creatorUser,
                    workspace,
                    assigneeUser,
                    workspace,
                    watcherUser);
            jdbc.update(
                    "INSERT INTO project (id, workspace_id, title, visibility) VALUES (?, ?, 'Core Platform', 'workspace')",
                    project,
                    workspace);
            jdbc.update(
                    """
                    INSERT INTO agent_runtime (id, workspace_id, name, runtime_mode, provider, status, owner_id)
                    VALUES (?, ?, 'Events Runtime', 'cloud', 'isolated_test', 'online', ?)
                    """,
                    runtime,
                    workspace,
                    creatorUser);
            jdbc.update(
                    """
                    INSERT INTO agent (id, workspace_id, name, runtime_mode, runtime_id, owner_id, status)
                    VALUES (?, ?, 'Worker Agent', 'cloud', ?, ?, 'idle'),
                           (?, ?, 'Leader Agent', 'cloud', ?, ?, 'idle')
                    """,
                    workerAgent,
                    workspace,
                    runtime,
                    creatorUser,
                    leaderAgent,
                    workspace,
                    runtime,
                    creatorUser);
        });
    }

    @AfterEach
    void tearDown() {
        transactions.executeWithoutResult(tx -> {
            jdbc.execute("SET LOCAL multica.workspace_teardown = 'on'");
            jdbc.update("DELETE FROM issue_unread WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM issue_notify_cursor WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM inbox_item WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM activity_log WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM issue_subscriber WHERE issue_id IN (SELECT id FROM issue WHERE workspace_id = ?)", workspace);
            jdbc.update("DELETE FROM project_subscriber WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM comment WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent_task_queue WHERE agent_id IN (?, ?)", workerAgent, leaderAgent);
            jdbc.update("DELETE FROM issue WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM project WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM agent_runtime WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM notification_preference WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM member WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM search_index_change WHERE workspace_id = ?", workspace);
            jdbc.update("DELETE FROM workspace WHERE id = ?", workspace);
            jdbc.update("DELETE FROM \"user\" WHERE id IN (?, ?, ?)", creatorUser, assigneeUser, watcherUser);
        });
    }

    @Test
    void sweepSettlesOnlyDueTurnsAndCannotReplayADeletedOrOlderComment() {
        UUID issue = jdbc.queryForObject("""
                INSERT INTO issue (workspace_id,title,status,priority,number,position,creator_type,creator_id)
                VALUES (?,'Sweep','in_progress','medium',33,33,'member',?) RETURNING id
                """, UUID.class, workspace, creatorUser);
        jdbc.update("INSERT INTO issue_subscriber (issue_id,user_type,user_id,reason) VALUES (?,'member',?,'creator')",
                issue, creatorUser);
        UUID task = jdbc.queryForObject("""
                INSERT INTO agent_task_queue (agent_id,runtime_id,issue_id,status) VALUES (?,?,?,'running') RETURNING id
                """, UUID.class, workerAgent, runtime, issue);
        UUID comment = jdbc.queryForObject("""
                INSERT INTO comment(workspace_id,issue_id,author_type,author_id,content,source_task_id)
                VALUES (?,?,'agent',?,'Ready',?) RETURNING id
                """, UUID.class, workspace, issue, workerAgent, task);
        jdbc.update("""
                INSERT INTO issue_notify_cursor (workspace_id,issue_id,pending_comment_id,pending_since)
                VALUES (?,?,?,now())
                """, workspace, issue, comment);
        assertThat(listeners.settlePending(workspace, issue, false)).isFalse();
        assertThat(listeners.settlePending(workspace, issue, true)).isTrue();
        assertThat(listeners.settlePending(workspace, issue, true)).isFalse();
        assertThat(jdbc.queryForObject("""
                SELECT task_id FROM issue_unread WHERE workspace_id=? AND issue_id=? AND user_id=?
                """, UUID.class, workspace, issue, creatorUser)).isEqualTo(task);
        for (String timestamp : List.of("now() - interval '5 minutes'", "now()")) {
            UUID rejected = jdbc.queryForObject("""
                    INSERT INTO comment(workspace_id,issue_id,author_type,author_id,content,source_task_id,created_at)
                    VALUES (?,?,'agent',?,'Old',?,%s) RETURNING id
                    """.formatted(timestamp), UUID.class, workspace, issue, workerAgent, task);
            if (timestamp.equals("now()")) {
                jdbc.update("UPDATE comment SET deleted_at=now() WHERE id=?", rejected);
            }
            jdbc.update("UPDATE issue_notify_cursor SET pending_since=now(), pending_comment_id=? WHERE issue_id=?",
                    rejected, issue);
            assertThat(listeners.settlePending(workspace, issue, true)).isFalse();
            assertThat(jdbc.queryForObject("""
                    SELECT last_settled_comment_id FROM issue_notify_cursor WHERE issue_id=? AND pending_since IS NULL
                    """, UUID.class, issue)).isEqualTo(comment);
        }
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM inbox_item WHERE workspace_id=? AND issue_id=? AND recipient_id=? AND type='new_comment'
                """, Integer.class, workspace, issue, creatorUser)).isOne();
    }

    @Test
    void mentionParserIgnoresCodeBlocksImagesAndInvisibleLabels() {
        UUID u1 = UUID.randomUUID();
        UUID u2 = UUID.randomUUID();
        UUID u3 = UUID.randomUUID();
        String markdown = """
                Hello [@Alice](mention://member/%s) and `[@IgnoredInline](mention://member/%s)`!
                ![@IgnoredImage](mention://member/%s)
                > ```markdown
                > [@IgnoredBlockquoteFence](mention://member/%s)
                > ```
                [\u2800](mention://member/%s)
                [@everyone](mention://all/all)
                [@AliceAgain](mention://member/%s)
                """.formatted(u1, u2, u2, u3, u3, u1);

        List<Mention> mentions = MentionParser.parse(markdown);
        assertThat(mentions)
                .containsExactly(
                        new Mention("member", u1.toString()),
                        new Mention("all", "all"));
    }

    @Test
    void subscriberAutoSubscriptionRespectsOptOutTombstonesAndDelegatedLineage() {
        assertThat(listeners).isNotNull();

        String desc = "Please review [@Watcher](mention://member/" + watcherUser + ")";
        UUID issueId = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, description, status, priority, project_id, number, position,
                                   creator_type, creator_id, assignee_type, assignee_id)
                VALUES (?, 'Auto Subscribe', ?, 'todo', 'medium', ?, 1, 1, 'member', ?, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                desc,
                project,
                creatorUser,
                assigneeUser);

        Map<String, Object> issuePayload = Map.of(
                "id", issueId.toString(),
                "workspace_id", workspace.toString(),
                "title", "Auto Subscribe",
                "description", desc,
                "status", "todo",
                "priority", "medium",
                "creator_type", "member",
                "creator_id", creatorUser.toString(),
                "assignee_type", "member",
                "assignee_id", assigneeUser.toString());

        transactions.executeWithoutResult(tx -> WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent("issue:created", workspace, "member", creatorUser, Map.of("issue", issuePayload), null)));

        assertThat(captured.ofType(workspace, "subscriber:added")).hasSize(3);
        assertThat(jdbc.queryForList(
                        "SELECT reason FROM issue_subscriber WHERE issue_id = ? AND unsubscribed_at IS NULL ORDER BY reason",
                        String.class,
                        issueId))
                .containsExactly("assignee", "creator", "mentioned");

        // Tombstone watcherUser (unsubscribe) and verify comment:created does NOT resurrect or re-broadcast.
        jdbc.update(
                "UPDATE issue_subscriber SET unsubscribed_at = now(), opt_out_scope = 'issue' WHERE issue_id = ? AND user_id = ?",
                issueId,
                watcherUser);
        captured.clear();

        UUID commentId = jdbc.queryForObject(
                "INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content) VALUES (?, ?, 'member', ?, 'Still opted out') RETURNING id",
                UUID.class,
                workspace,
                issueId,
                watcherUser);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "comment:created",
                        workspace,
                        "member",
                        watcherUser,
                        Map.of("comment", Map.of(
                                "id", commentId.toString(),
                                "issue_id", issueId.toString(),
                                "author_type", "member",
                                "author_id", watcherUser.toString(),
                                "content", "Still opted out")),
                        null));

        assertThat(captured.ofType(workspace, "subscriber:added")).isEmpty();
        assertThat(jdbc.queryForObject(
                        "SELECT unsubscribed_at IS NOT NULL FROM issue_subscriber WHERE issue_id = ? AND user_id = ?",
                        Boolean.class,
                        issueId,
                        watcherUser))
                .isTrue();

        // Delegated human subscription on agent_create child issue.
        UUID originTask = jdbc.queryForObject(
                """
                INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, originator_user_id, accountable_user_id, originator_source)
                VALUES (?, ?, ?, 'running', ?, ?, 'direct_human')
                RETURNING id
                """,
                UUID.class,
                workerAgent,
                runtime,
                issueId,
                creatorUser,
                creatorUser);
        UUID delegatedChild = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, number, position, creator_type, creator_id, origin_type, origin_id, parent_issue_id)
                VALUES (?, 'Agent Child', 'todo', 'medium', 2, 2, 'agent', ?, 'agent_create', ?, ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                workerAgent,
                originTask,
                issueId);

        captured.clear();
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue:created",
                        workspace,
                        "agent",
                        workerAgent,
                        Map.of("issue", Map.of(
                                "id", delegatedChild.toString(),
                                "workspace_id", workspace.toString(),
                                "title", "Agent Child",
                                "creator_type", "agent",
                                "creator_id", workerAgent.toString())),
                        null));

        assertThat(jdbc.queryForObject(
                        "SELECT reason FROM issue_subscriber WHERE issue_id = ? AND user_id = ? AND unsubscribed_at IS NULL",
                        String.class,
                        delegatedChild,
                        creatorUser))
                .isEqualTo("delegated");
    }

    @Test
    void activityLogWriterRecordsUuidV7ActivitiesHandoffSuppressionDuplicateMarksAndLiveDescriptionDedup() {
        UUID canonicalIssue = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, number, position, creator_type, creator_id)
                VALUES (?, 'Canonical', 'todo', 'medium', 10, 10, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                creatorUser);
        UUID issueId = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, number, position, creator_type, creator_id)
                VALUES (?, 'Feature X', 'in_review', 'high', 11, 11, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                creatorUser);

        // 1. issue:created -> UUIDv7 'created' activity
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue:created",
                        workspace,
                        "member",
                        creatorUser,
                        Map.of("issue", Map.of("id", issueId.toString(), "title", "Feature X")),
                        null));

        UUID createdActId = jdbc.queryForObject(
                "SELECT id FROM activity_log WHERE issue_id = ? AND action = 'created'",
                UUID.class,
                issueId);
        assertThat(createdActId.version()).isEqualTo(7);

        // 2. issue:updated with workflow_handoff merges handoff_* and suppresses separate assignee_changed
        Map<String, Object> handoffUpdate = new LinkedHashMap<>();
        handoffUpdate.put("issue", Map.of(
                "id", issueId.toString(),
                "title", "Feature X",
                "status", "in_review",
                "priority", "high",
                "assignee_type", "agent",
                "assignee_id", leaderAgent.toString()));
        handoffUpdate.put("status_changed", true);
        handoffUpdate.put("prev_status", "in_progress");
        handoffUpdate.put("assignee_changed", true);
        handoffUpdate.put("prev_assignee_type", "agent");
        handoffUpdate.put("prev_assignee_id", workerAgent.toString());
        handoffUpdate.put("workflow_handoff", Map.of(
                "from_agent_id", workerAgent.toString(),
                "to_agent_id", leaderAgent.toString()));
        handoffUpdate.put("description_changed", true);
        handoffUpdate.put("description_live_editors", List.of(
                Map.of("actor_type", "member", "actor_id", assigneeUser.toString())));

        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent("issue:updated", workspace, "agent", workerAgent, handoffUpdate, null));
        // Second live save within 30 minutes by same editor must be deduplicated!
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue:updated",
                        workspace,
                        "member",
                        assigneeUser,
                        Map.of(
                                "issue", Map.of("id", issueId.toString(), "title", "Feature X"),
                                "description_changed", true,
                                "description_live_editors", List.of(
                                        Map.of("actor_type", "member", "actor_id", assigneeUser.toString()))),
                        null));

        List<String> actions = jdbc.queryForList(
                "SELECT action FROM activity_log WHERE issue_id = ? ORDER BY created_at, id",
                String.class,
                issueId);
        assertThat(actions).containsExactly("created", "status_changed", "description_updated");
        Map<String, Object> statusDetails = parseJsonMap(jdbc.queryForObject(
                "SELECT details::text FROM activity_log WHERE issue_id = ? AND action = 'status_changed'",
                String.class,
                issueId));
        assertThat(statusDetails)
                .containsEntry("from", "in_progress")
                .containsEntry("to", "in_review")
                .containsKey("handoff_to_agent_id")
                .doesNotContainKeys("old_status", "new_status");

        // 3. Duplicate mark suppresses status_changed on issueId and writes duplicate_added on canonicalIssue
        Map<String, Object> dupUpdate = new LinkedHashMap<>();
        dupUpdate.put("issue", Map.of("id", issueId.toString(), "status", "cancelled"));
        dupUpdate.put("duplicate_of_issue_id", canonicalIssue.toString());
        dupUpdate.put("prev_duplicate_of_issue_id", null);
        dupUpdate.put("status_changed", true);
        dupUpdate.put("prev_status", "in_review");
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent("issue:updated", workspace, "member", creatorUser, dupUpdate, null));

        Map<String, Object> dupMarkedDetails = parseJsonMap(jdbc.queryForObject(
                "SELECT details::text FROM activity_log WHERE issue_id = ? AND action = 'duplicate_marked'",
                String.class,
                issueId));
        assertThat(dupMarkedDetails)
                .containsEntry("original_id", canonicalIssue.toString())
                .containsEntry("original_identifier", "EVT-10")
                .doesNotContainKeys("canonical_issue_id", "canonical_identifier");
        Map<String, Object> dupAddedDetails = parseJsonMap(jdbc.queryForObject(
                "SELECT details::text FROM activity_log WHERE issue_id = ? AND action = 'duplicate_added'",
                String.class,
                canonicalIssue));
        assertThat(dupAddedDetails)
                .containsEntry("duplicate_id", issueId.toString())
                .containsEntry("duplicate_identifier", "EVT-11")
                .doesNotContainKey("duplicate_issue_id");

        // 4. task:completed and task:failed
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:completed",
                        workspace,
                        "system",
                        null,
                        Map.of("issue_id", issueId.toString(), "agent_id", workerAgent.toString(), "task_id", UUID.randomUUID().toString()),
                        null));
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:failed",
                        workspace,
                        "system",
                        null,
                        Map.of("issue_id", issueId.toString(), "agent_id", workerAgent.toString(), "task_id", UUID.randomUUID().toString()),
                        null));
        assertThat(jdbc.queryForList(
                        "SELECT action FROM activity_log WHERE issue_id = ? AND actor_type = 'agent'",
                        String.class,
                        issueId))
                .contains("task_completed", "task_failed");
    }

    @Test
    void activityLogWriterMatchesGoDetailsSchemaAndRealtimeEventEnvelope() {
        UUID parentIssue = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, number, position, creator_type, creator_id)
                VALUES (?, 'Parent', 'todo', 'medium', 40, 40, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                creatorUser);
        UUID blockerIssue = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, number, position, creator_type, creator_id)
                VALUES (?, 'Blocker', 'todo', 'medium', 41, 41, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                creatorUser);
        UUID issueId = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, number, position, creator_type, creator_id)
                VALUES (?, 'New Title', 'done', 'urgent', 42, 42, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                creatorUser);

        captured.clear();
        Map<String, Object> issueNode = new LinkedHashMap<>();
        issueNode.put("id", issueId.toString());
        issueNode.put("identifier", "EVT-42");
        issueNode.put("title", "New Title");
        issueNode.put("status", "done");
        issueNode.put("priority", "urgent");
        issueNode.put("assignee_type", "member");
        issueNode.put("assignee_id", assigneeUser.toString());
        issueNode.put("start_date", "2026-12-16");
        issueNode.put("due_date", "2026-12-20");
        issueNode.put("project_id", project.toString());
        issueNode.put("parent_issue_id", parentIssue.toString());
        issueNode.put("stage", 2);

        Map<String, Object> update = new LinkedHashMap<>();
        update.put("issue", issueNode);
        update.put("status_changed", true);
        update.put("prev_status", "in_review");
        update.put("source", "pr_automation");
        update.put("pull_requests", "#99");
        update.put("priority_changed", true);
        update.put("prev_priority", "medium");
        update.put("assignee_changed", true);
        update.put("prev_assignee_type", "member");
        update.put("prev_assignee_id", creatorUser.toString());
        update.put("start_date_changed", true);
        update.put("prev_start_date", null);
        update.put("due_date_changed", true);
        update.put("prev_due_date", "2026-12-18");
        update.put("title_changed", true);
        update.put("prev_title", "Old Title");
        update.put("project_changed", true);
        update.put("prev_project_id", null);
        update.put("parent_changed", true);
        update.put("prev_parent_issue_id", null);
        update.put("stage_changed", true);
        update.put("prev_stage", 1);
        update.put("blockers_added", List.of(blockerIssue.toString()));
        update.put("blockers_removed", List.of(blockerIssue.toString()));

        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent("issue:updated", workspace, "member", creatorUser, update, null));

        Map<String, Map<String, Object>> byAction = new LinkedHashMap<>();
        jdbc.query(
                "SELECT action, details::text FROM activity_log WHERE issue_id = ?",
                rs -> {
                    byAction.put(rs.getString("action"), parseJsonMap(rs.getString("details")));
                },
                issueId);

        assertThat(byAction.get("status_changed"))
                .containsEntry("from", "in_review")
                .containsEntry("to", "done")
                .containsEntry("source", "pr_automation")
                .containsEntry("pull_requests", "#99");
        assertThat(byAction.get("priority_changed"))
                .containsEntry("from", "medium")
                .containsEntry("to", "urgent");
        assertThat(byAction.get("assignee_changed"))
                .containsEntry("from_type", "member")
                .containsEntry("from_id", creatorUser.toString())
                .containsEntry("to_type", "member")
                .containsEntry("to_id", assigneeUser.toString());
        assertThat(byAction.get("start_date_changed"))
                .containsEntry("from", "")
                .containsEntry("to", "2026-12-16");
        assertThat(byAction.get("due_date_changed"))
                .containsEntry("from", "2026-12-18")
                .containsEntry("to", "2026-12-20");
        assertThat(byAction.get("title_changed"))
                .containsEntry("from", "Old Title")
                .containsEntry("to", "New Title");
        assertThat(byAction.get("project_changed"))
                .containsEntry("to_id", project.toString())
                .containsEntry("to_name", "Core Platform")
                .doesNotContainKeys("from_id", "old_project_id");
        assertThat(byAction.get("parent_changed"))
                .containsEntry("to_id", parentIssue.toString())
                .containsEntry("to_identifier", "EVT-40")
                .doesNotContainKeys("from_id", "old_parent_id");
        assertThat(byAction.get("stage_changed"))
                .containsEntry("from", "1")
                .containsEntry("to", "2");
        assertThat(byAction.get("blocker_added"))
                .containsEntry("blocker_id", blockerIssue.toString())
                .containsEntry("blocker_identifier", "EVT-41")
                .doesNotContainKey("blocker_issue_id");
        assertThat(byAction.get("blocker_removed"))
                .containsEntry("blocker_id", blockerIssue.toString())
                .containsEntry("blocker_identifier", "EVT-41");

        // Verify activity:created realtime envelope matches Go {issue_id, entry}
        List<WorkspaceEvent> published = captured.ofType(workspace, "activity:created");
        assertThat(published).isNotEmpty();
        assertThat(published.get(0).payload()).containsKeys("issue_id", "entry");
        assertThat(published.get(0).payload().get("issue_id")).isEqualTo(issueId.toString());
        @SuppressWarnings("unchecked")
        Map<String, Object> entry = (Map<String, Object>) published.get(0).payload().get("entry");
        assertThat(entry).containsEntry("type", "activity").containsKeys("id", "actor_type", "actor_id", "action", "details", "created_at");

        // Verify duplicate_unmarked records original_id, original_identifier, and to when reopened
        Map<String, Object> unmarkUpdate = new LinkedHashMap<>();
        unmarkUpdate.put("issue", Map.of("id", issueId.toString(), "identifier", "EVT-42", "status", "todo"));
        unmarkUpdate.put("duplicate_of_issue_id", null);
        unmarkUpdate.put("prev_duplicate_of_issue_id", parentIssue.toString());
        unmarkUpdate.put("status_changed", true);
        unmarkUpdate.put("prev_status", "cancelled");
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent("issue:updated", workspace, "member", creatorUser, unmarkUpdate, null));

        Map<String, Object> unmarkedDetails = parseJsonMap(jdbc.queryForObject(
                "SELECT details::text FROM activity_log WHERE issue_id = ? AND action = 'duplicate_unmarked'",
                String.class,
                issueId));
        assertThat(unmarkedDetails)
                .containsEntry("original_id", parentIssue.toString())
                .containsEntry("original_identifier", "EVT-40")
                .containsEntry("to", "todo");
        Map<String, Object> removedDetails = parseJsonMap(jdbc.queryForObject(
                "SELECT details::text FROM activity_log WHERE issue_id = ? AND action = 'duplicate_removed'",
                String.class,
                parentIssue));
        assertThat(removedDetails)
                .containsEntry("duplicate_id", issueId.toString())
                .containsEntry("duplicate_identifier", "EVT-42");
    }

    @Test
    void inboxNotificationsSupportPreferencesSnoozeWakeTurnSettlementReactionsAndAutoArchive() {
        UUID issueId = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, description, status, priority, project_id, number, position,
                                   creator_type, creator_id, assignee_type, assignee_id)
                VALUES (?, 'Inbox Flow', 'Init', 'in_progress', 'medium', ?, 20, 20, 'member', ?, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                project,
                creatorUser,
                assigneeUser);

        // Creator created the issue and assigned assigneeUser -> assigneeUser receives issue_assigned.
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue:created",
                        workspace,
                        "member",
                        creatorUser,
                        Map.of("issue", Map.of(
                                "id", issueId.toString(),
                                "title", "Inbox Flow",
                                "description", "Init",
                                "creator_type", "member",
                                "creator_id", creatorUser.toString(),
                                "assignee_type", "member",
                                "assignee_id", assigneeUser.toString())),
                        null));

        assertThat(jdbc.queryForList(
                        "SELECT type FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND archived = false",
                        String.class,
                        workspace,
                        assigneeUser))
                .containsExactly("issue_assigned");

        // Snooze assigneeUser's issue inbox group into the future.
        OffsetDateTime futureSnooze = OffsetDateTime.ofInstant(Instant.now().plusSeconds(3600), ZoneOffset.UTC);
        jdbc.update(
                "UPDATE inbox_item SET snoozed_until = ?, snoozed_at = now(), returned_at = ? WHERE workspace_id = ? AND recipient_id = ? AND issue_id = ?",
                futureSnooze,
                futureSnooze,
                workspace,
                assigneeUser,
                issueId);
        captured.clear();

        // Non-waking priority_changed joins snooze (emits inbox:snoozed).
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue:updated",
                        workspace,
                        "member",
                        creatorUser,
                        Map.of(
                                "issue", Map.of("id", issueId.toString(), "title", "Inbox Flow", "priority", "high"),
                                "priority_changed", true,
                                "prev_priority", "medium"),
                        null));
        assertThat(captured.ofType(workspace, "inbox:snoozed")).hasSize(1);

        // Direct @mention comment wakes the snooze (emits inbox:new and clears snoozed_until on group).
        captured.clear();
        String mentionBody = "Urgent ping [@Assignee](mention://member/" + assigneeUser + ")";
        UUID humanComment = jdbc.queryForObject(
                "INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content) VALUES (?, ?, 'member', ?, ?) RETURNING id",
                UUID.class,
                workspace,
                issueId,
                creatorUser,
                mentionBody);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "comment:created",
                        workspace,
                        "member",
                        creatorUser,
                        Map.of("comment", Map.of(
                                "id", humanComment.toString(),
                                "issue_id", issueId.toString(),
                                "author_type", "member",
                                "author_id", creatorUser.toString(),
                                "content", mentionBody)),
                        null));
        assertThat(captured.ofType(workspace, "inbox:new")).isNotEmpty();
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND issue_id = ? AND snoozed_until IS NOT NULL",
                        Integer.class,
                        workspace,
                        assigneeUser,
                        issueId))
                .isZero();

        // Turn-boundary agent comment settlement:
        // 1) Agent posts autonomous comment (no human mention) while task is running -> muted during handoff, cursor pends.
        UUID agentTask = jdbc.queryForObject(
                """
                INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, originator_user_id, accountable_user_id)
                VALUES (?, ?, ?, 'running', ?, ?)
                RETURNING id
                """,
                UUID.class,
                workerAgent,
                runtime,
                issueId,
                creatorUser,
                creatorUser);
        UUID agentComment = jdbc.queryForObject(
                """
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content, source_task_id)
                VALUES (?, ?, 'agent', ?, 'Autonomous deliverable ready', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                issueId,
                workerAgent,
                agentTask);

        int beforeAgentCommentCount = jdbc.queryForObject(
                "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'new_comment'",
                Integer.class,
                workspace,
                assigneeUser);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "comment:created",
                        workspace,
                        "agent",
                        workerAgent,
                        Map.of("comment", Map.of(
                                "id", agentComment.toString(),
                                "issue_id", issueId.toString(),
                                "author_type", "agent",
                                "author_id", workerAgent.toString(),
                                "content", "Autonomous deliverable ready",
                                "source_task_id", agentTask.toString())),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'new_comment'",
                        Integer.class,
                        workspace,
                        assigneeUser))
                .isEqualTo(beforeAgentCommentCount);
        assertThat(jdbc.queryForObject(
                        "SELECT pending_comment_id FROM issue_notify_cursor WHERE issue_id = ?",
                        UUID.class,
                        issueId))
                .isEqualTo(agentComment);

        // 2) Task completes with no remaining active work -> settles turn and delivers new_comment (squad_result = true)!
        jdbc.update("UPDATE agent_task_queue SET status = 'completed', completed_at = now() WHERE id = ?", agentTask);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:completed",
                        workspace,
                        "system",
                        null,
                        Map.of(
                                "task_id", agentTask.toString(),
                                "issue_id", issueId.toString(),
                                "agent_id", workerAgent.toString(),
                                "status", "completed"),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'new_comment' AND details->>'squad_result' = 'true'",
                        Integer.class,
                        workspace,
                        assigneeUser))
                .isEqualTo(1);

        // Reaction + task_failed + stale task_failed auto-archive on 'done' + actor auto-archive on labels.
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue_reaction:added",
                        workspace,
                        "member",
                        assigneeUser,
                        Map.of("issue_id", issueId.toString(), "emoji", "👍"),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'reaction_added'",
                        Integer.class,
                        workspace,
                        creatorUser))
                .isEqualTo(1);

        jdbc.update(
                "INSERT INTO issue_subscriber (issue_id, user_type, user_id, reason) VALUES (?, 'member', ?, 'manual')",
                issueId,
                watcherUser);
        UUID failedTask = UUID.randomUUID();
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:failed",
                        workspace,
                        "system",
                        null,
                        Map.of(
                                "task_id", failedTask.toString(),
                                "issue_id", issueId.toString(),
                                "agent_id", workerAgent.toString(),
                                "error", "Build crashed",
                                "retry_pending", false),
                        null));
        // Issue owner (assigneeUser) and explicit manual watcher (watcherUser) get task_failed;
        // passive creator bystander on assigneeUser's issue is filtered out by DeliveryKeyUpdates.
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'task_failed' AND archived = false",
                        Integer.class,
                        workspace,
                        assigneeUser))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'task_failed' AND archived = false",
                        Integer.class,
                        workspace,
                        watcherUser))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND type = 'task_failed' AND archived = false",
                        Integer.class,
                        workspace,
                        creatorUser))
                .isZero();

        // Transitioning issue status to 'done' archives stale task_failed rows across recipients,
        // AND auto-archives acting member assigneeUser's inbox on the issue!
        jdbc.update("UPDATE issue SET status = 'done' WHERE id = ?", issueId);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue:updated",
                        workspace,
                        "member",
                        assigneeUser,
                        Map.of(
                                "issue", Map.of("id", issueId.toString(), "title", "Inbox Flow", "status", "done"),
                                "status_changed", true,
                                "prev_status", "in_progress"),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND issue_id = ? AND type = 'task_failed' AND archived = false",
                        Integer.class,
                        workspace,
                        issueId))
                .isZero();
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND issue_id = ? AND archived = false",
                        Integer.class,
                        workspace,
                        assigneeUser,
                        issueId))
                .isZero();

        // Both issue:labels_changed and issue_labels:changed auto-archive acting member's remaining inbox rows.
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND issue_id = ? AND archived = false",
                        Integer.class,
                        workspace,
                        creatorUser,
                        issueId))
                .isGreaterThan(0);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "issue:labels_changed",
                        workspace,
                        "member",
                        creatorUser,
                        Map.of("issue_id", issueId.toString()),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM inbox_item WHERE workspace_id = ? AND recipient_id = ? AND issue_id = ? AND archived = false",
                        Integer.class,
                        workspace,
                        creatorUser,
                        issueId))
                .isZero();
    }

    @Test
    void issueUnreadMarkerHandlesSquadLeaderNoActionAttributionAndSkipsRetryOrDelegatedRecovery() {
        UUID issueId = jdbc.queryForObject(
                """
                INSERT INTO issue (workspace_id, title, status, priority, number, position, creator_type, creator_id)
                VALUES (?, 'Unread Check', 'in_progress', 'medium', 30, 30, 'member', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                creatorUser);
        // creatorUser is 'creator' (non-delegated), watcherUser is 'delegated' (excluded from sidebar unread!).
        jdbc.update(
                """
                INSERT INTO issue_subscriber (issue_id, user_type, user_id, reason)
                VALUES (?, 'member', ?, 'creator'), (?, 'member', ?, 'delegated')
                """,
                issueId,
                creatorUser,
                issueId,
                watcherUser);

        UUID workerTask = jdbc.queryForObject(
                "INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status) VALUES (?, ?, ?, 'completed') RETURNING id",
                UUID.class,
                workerAgent,
                runtime,
                issueId);
        UUID workerComment = jdbc.queryForObject(
                """
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, content, source_task_id)
                VALUES (?, ?, 'agent', ?, 'Worker finished work', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                issueId,
                workerAgent,
                workerTask);
        UUID leaderTask = jdbc.queryForObject(
                """
                INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, is_leader_task, trigger_comment_id)
                VALUES (?, ?, ?, 'completed', true, ?)
                RETURNING id
                """,
                UUID.class,
                leaderAgent,
                runtime,
                issueId,
                workerComment);
        jdbc.update(
                """
                INSERT INTO activity_log (workspace_id, issue_id, actor_type, actor_id, action, details)
                VALUES (?, ?, 'agent', ?, 'squad_leader_evaluated', jsonb_build_object('outcome', 'no_action', 'task_id', ?::text))
                """,
                workspace,
                issueId,
                leaderAgent,
                leaderTask.toString());

        captured.clear();
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:completed",
                        workspace,
                        "system",
                        null,
                        Map.of(
                                "task_id", leaderTask.toString(),
                                "issue_id", issueId.toString(),
                                "agent_id", leaderAgent.toString(),
                                "status", "completed"),
                        null));

        // Only creatorUser (non-delegated) gets an issue_unread row, attributed to workerAgent & workerTask!
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM issue_unread WHERE workspace_id = ? AND issue_id = ?",
                        Integer.class,
                        workspace,
                        issueId))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject(
                        "SELECT agent_id FROM issue_unread WHERE workspace_id = ? AND user_id = ? AND issue_id = ?",
                        UUID.class,
                        workspace,
                        creatorUser,
                        issueId))
                .isEqualTo(workerAgent);
        assertThat(jdbc.queryForObject(
                        "SELECT task_id FROM issue_unread WHERE workspace_id = ? AND user_id = ? AND issue_id = ?",
                        UUID.class,
                        workspace,
                        creatorUser,
                        issueId))
                .isEqualTo(workerTask);
        assertThat(captured.ofType(workspace, "issue_unread:changed")).hasSize(1);

        // Clear unread and verify task:failed with retry_pending=true OR unsettled delegated recovery does NOT mark unread.
        jdbc.update("DELETE FROM issue_unread WHERE workspace_id = ?", workspace);
        UUID failedWithRecovery = jdbc.queryForObject(
                "INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status) VALUES (?, ?, ?, 'failed') RETURNING id",
                UUID.class,
                workerAgent,
                runtime,
                issueId);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:failed",
                        workspace,
                        "system",
                        null,
                        Map.of(
                                "task_id", failedWithRecovery.toString(),
                                "issue_id", issueId.toString(),
                                "agent_id", workerAgent.toString(),
                                "retry_pending", true),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM issue_unread WHERE workspace_id = ?",
                        Integer.class,
                        workspace))
                .isZero();

        // Add unsettled delegated recovery comment -> still skipped when retry_pending=false!
        UUID recoveryComment = jdbc.queryForObject(
                """
                INSERT INTO comment (workspace_id, issue_id, author_type, author_id, type, content, source_task_id)
                VALUES (?, ?, 'system', ?, 'progress_update', 'Recovering failed worker', ?)
                RETURNING id
                """,
                UUID.class,
                workspace,
                issueId,
                workerAgent,
                failedWithRecovery);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:failed",
                        workspace,
                        "system",
                        null,
                        Map.of(
                                "task_id", failedWithRecovery.toString(),
                                "issue_id", issueId.toString(),
                                "agent_id", workerAgent.toString(),
                                "retry_pending", false),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT count(*) FROM issue_unread WHERE workspace_id = ?",
                        Integer.class,
                        workspace))
                .isZero();

        // Once recovery is settled, terminal failure marks outcome = 'failed'!
        jdbc.update("UPDATE comment SET recovery_settled_at = now() WHERE id = ?", recoveryComment);
        WorkspaceEvent.publish(
                eventPublisher,
                new WorkspaceEvent(
                        "task:failed",
                        workspace,
                        "system",
                        null,
                        Map.of(
                                "task_id", failedWithRecovery.toString(),
                                "issue_id", issueId.toString(),
                                "agent_id", workerAgent.toString(),
                                "retry_pending", false),
                        null));
        assertThat(jdbc.queryForObject(
                        "SELECT outcome FROM issue_unread WHERE workspace_id = ? AND user_id = ? AND issue_id = ?",
                        String.class,
                        workspace,
                        creatorUser,
                        issueId))
                .isEqualTo("failed");
    }
}
