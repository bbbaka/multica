package ai.multica.server.issues;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.DaemonWakeupEvent;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@RecordApplicationEvents
class TaskSupplementDeliveryTest extends IssuesTestFixtureSupport {
    @Autowired ApplicationEventPublisher events;
    @Autowired ApplicationEvents observed;
    @Autowired TaskWakeupBroadcaster hints;
    @Autowired TransactionTemplate transactions;
    private UUID workspace, issue, agent, task, runtime;
    private String path, token;

    @BeforeEach
    void prepare() throws Exception {
        workspace = createWorkspace("SUP");
        UUID owner = createMember(workspace, "owner", "Owner");
        token = bearerFor(owner);
        runtime = createOnlineRuntime(workspace, owner, List.of());
        agent = createUserAgent(workspace, runtime, owner, "Helper");
        issue = UUID.fromString(exchangeJson(post("/api/issues"), token, workspace,
                Map.of("title", "Supplement delivery"), 201).path("id").asText());
        task = insertRunningTask(workspace, issue, agent, runtime, owner, "running");
        path = "/api/issues/" + issue + "/tasks/" + task + "/supplements";
        jdbc.update("""
                INSERT INTO task_supplement_capability(task_id, workspace_id, issue_id, capability)
                VALUES (?, ?, ?, 'task-supplement-v1')
                """, task, workspace, issue);
    }

    private List<MockHttpServletResponse> concurrentPosts(String url, Map<String, ?> body) throws Exception {
        var start = new CountDownLatch(1);
        var requests = new ArrayList<Future<MockHttpServletResponse>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 10; i++) {
                requests.add(pool.submit(() -> {
                    start.await();
                    return mvc.perform(post(url).header("Authorization", "Bearer " + token)
                            .header("X-Workspace-ID", workspace.toString())
                            .contentType("application/json").content(toJson(body))).andReturn().getResponse();
                }));
            }
            start.countDown();
            var responses = new ArrayList<MockHttpServletResponse>();
            for (var request : requests) responses.add(request.get());
            return responses;
        }
    }

    @Test
    void concurrentSubmissionsAndRetriesReturnOneReceipt() throws Exception {
        var input = Map.of("content", "  Check retries  ", "client_request_id", UUID.randomUUID().toString());
        var responses = concurrentPosts(path, input);
        assertThat(responses).filteredOn(response -> response.getStatus() == 201).hasSize(1);
        UUID comment = jdbc.queryForObject("SELECT id FROM comment WHERE issue_id = ? AND content = ?",
                UUID.class, issue, input.get("content"));
        for (var response : responses) {
            assertThat(response.getStatus()).isIn(200, 201);
            var body = json.readTree(response.getContentAsByteArray());
            assertThat(body.path("id").asText()).isEqualTo(comment.toString());
            assertThat(body.at("/supplements/0/agent_id").asText()).isEqualTo(agent.toString());
            assertThat(body.path("supplement_status").asText()).isEqualTo("pending");
        }
        assertThat(jdbc.update("UPDATE task_supplement SET status='failed' WHERE task_id=?", task)).isOne();
        String retry = path + "/" + comment + "/retry";
        for (var response : concurrentPosts(retry, Map.of())) {
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(json.readTree(response.getContentAsByteArray())).isEqualTo(json.valueToTree(Map.of(
                    "supplement_status", "pending", "supplement_task_id", task.toString())));
        }
        jdbc.update("UPDATE task_supplement SET author_id=? WHERE task_id=?", UUID.randomUUID(), task);
        exchangeJson(post(path), token, workspace, input, 409);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM comment WHERE issue_id=? AND content=?",
                Integer.class, issue, input.get("content"))).isOne();
    }

    @Test
    void receiptAndWakeupArePublishedOnlyAfterCommit() throws Exception {
        UUID comment = UUID.fromString(exchangeJson(post(path), token, workspace,
                Map.of("content", "Check delivery", "client_request_id", UUID.randomUUID()), 201)
                .path("id").asText());
        observed.clear();
        for (boolean rollback : List.of(true, false)) {
            transactions.executeWithoutResult(tx -> {
                events.publishEvent(new TaskSupplementChanged(workspace, comment));
                hints.notifyTaskSupplementAvailable(runtime, task);
                assertThat(observed.stream(WorkspaceEvent.class)).isEmpty();
                assertThat(observed.stream(DaemonWakeupEvent.class)).isEmpty();
                if (rollback) tx.setRollbackOnly();
            });
            assertThat(observed.stream(WorkspaceEvent.class)).hasSize(rollback ? 0 : 1);
            assertThat(observed.stream(DaemonWakeupEvent.class)).hasSize(rollback ? 0 : 1);
        }
        var event = observed.stream(WorkspaceEvent.class).findFirst().orElseThrow();
        assertThat(event.actorType()).isEqualTo("system");
        assertThat(event.type()).isEqualTo("comment:updated");
        var view = json.valueToTree(event.payload()).path("comment");
        assertThat(view.path("id").asText()).isEqualTo(comment.toString());
        assertThat(view.path("content").asText()).isEqualTo("Check delivery");
        assertThat(view.at("/supplements/0/agent_id").asText()).isEqualTo(agent.toString());
        assertThat(observed.stream(DaemonWakeupEvent.class)).containsExactly(new DaemonWakeupEvent(
                runtime, null, task, DaemonWakeupEvent.KIND_TASK_SUPPLEMENT_AVAILABLE));
    }

    @Test
    void submissionRequiresARequestIdAndANegotiatedRunningTurn() throws Exception {
        exchangeJson(post(path), token, workspace, Map.of("content", "missing id"), 400);
        var input = Map.of("content", "more", "client_request_id", UUID.randomUUID());
        jdbc.update("DELETE FROM task_supplement_capability WHERE task_id=?", task);
        assertThat(exchangeJson(post(path), token, workspace, input, 412).path("code").asText())
                .isEqualTo("task_supplement_unsupported");
        jdbc.update("UPDATE agent_task_queue SET status='completed',completed_at=now() WHERE id=?", task);
        assertThat(exchangeJson(post(path), token, workspace, input, 409).path("code").asText())
                .isEqualTo("task_supplement_turn_ended");
    }
}
