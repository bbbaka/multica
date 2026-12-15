package ai.multica.server.issues;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
    "DATABASE_URL=${MULTICA_TEST_DATABASE_URL}",
    "REDIS_URL=",
    "JWT_SECRET=task-access-test-key",
    "ACCESS_ALLOWED_EMAILS="
})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
class IssueAndSystemWakeupsIntegrationTest extends IssuesTestFixtureSupport {

    @Test
    void issueWakeupCrudScheduleConditionEnableDisableInstructionTriggerCheckinRunsAndClosedIssueStop()
            throws Exception {
        UUID ws = createWorkspace("WKP");
        UUID owner = createMember(ws, "owner", "Owner");
        UUID guest = createMember(ws, "guest", "Guest");
        String ownerToken = bearerFor(owner);
        String guestToken = bearerFor(guest);

        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID agent = createUserAgent(ws, runtime, owner, "MonitorAgent");

        JsonNode issue = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Monitored Issue", "status", "in_progress"),
                201);
        String issueId = issue.path("id").asText();

        // Conditions belong to event rules. An incompatible schedule must not create a subscription.
        exchangeJson(post("/api/issues/" + issueId + "/wakeups"), ownerToken, ws,
                Map.of("agent_id", agent.toString(), "instruction", "Check deployment metrics", "kind", "cron",
                        "cron_expression", "*/15 * * * *",
                        "condition", Map.of("type", "issue_field", "field", "status", "value", "in_progress")), 400);

        // 1. POST /api/issues/{id}/wakeups (cron) -> 201
        JsonNode created = exchangeJson(
                post("/api/issues/" + issueId + "/wakeups"),
                ownerToken,
                ws,
                Map.of(
                        "agent_id", agent.toString(),
                        "instruction", "Check deployment metrics",
                        "kind", "cron",
                        "cron_expression", "*/15 * * * *",
                        "timezone", "UTC"),
                201);
        String wakeupId = created.path("id").asText();
        assertThat(created.path("kind").asText()).isEqualTo("cron");
        assertThat(created.path("enabled").asBoolean()).isTrue();

        // 2. GET /api/issues/{id}/wakeups, GET /api/issue-wakeups, GET /api/issue-wakeup-summaries & paused
        JsonNode issueWakeups = exchangeJson(
                get("/api/issues/" + issueId + "/wakeups"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(issueWakeups).hasSize(1);

        JsonNode wsWakeups = exchangeJson(
                get("/api/issue-wakeups"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(wsWakeups.path("items")).hasSize(1);
        assertThat(wsWakeups.path("total").asInt()).isEqualTo(1);

        JsonNode summaries = exchangeJson(
                get("/api/issue-wakeup-summaries"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(summaries).isNotEmpty();

        // Guest gets 200 [] on paused & summaries without failing
        JsonNode guestSummaries = exchangeJson(
                get("/api/issue-wakeup-summaries"),
                guestToken,
                ws,
                null,
                200);
        assertThat(guestSummaries).isEmpty();
        JsonNode guestPaused = exchangeJson(
                get("/api/issue-wakeup-paused"),
                guestToken,
                ws,
                null,
                200);
        assertThat(guestPaused).isEmpty();

        // 3. PUT /api/issues/{id}/wakeups/{wakeupID} -> update to interval schedule
        JsonNode updated = exchangeJson(
                put("/api/issues/" + issueId + "/wakeups/" + wakeupId),
                ownerToken,
                ws,
                Map.of(
                        "agent_id", agent.toString(),
                        "instruction", "Poll every 10 minutes",
                        "kind", "every",
                        "interval_seconds", 600),
                200);
        assertThat(updated.path("kind").asText()).isEqualTo("every");

        // 4. PATCH /instruction -> 204
        exchangeJson(
                patch("/api/issues/" + issueId + "/wakeups/" + wakeupId + "/instruction"),
                ownerToken,
                ws,
                Map.of(
                        "instruction", "Updated instruction text",
                        "expected_instruction", "Poll every 10 minutes",
                        "revision", updated.path("revision").asLong()),
                204);

        // 5. POST /disable -> 200 & POST /enable -> 200
        JsonNode disabled = exchangeJson(
                post("/api/issues/" + issueId + "/wakeups/" + wakeupId + "/disable"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(disabled.path("enabled").asBoolean()).isFalse();

        exchangeJson(post("/api/issues/" + issueId + "/wakeups/" + wakeupId + "/enable"),
                ownerToken, ws, Map.of(), 400);
        JsonNode enabled = exchangeJson(
                post("/api/issues/" + issueId + "/wakeups/" + wakeupId + "/enable"),
                ownerToken,
                ws,
                Map.of("revision", disabled.path("revision").asLong()),
                200);
        assertThat(enabled.path("enabled").asBoolean()).isTrue();

        // 6. POST /trigger -> 204 (enqueues a wakeup run in agent_task_queue)
        exchangeJson(
                post("/api/issues/" + issueId + "/wakeups/" + wakeupId + "/trigger"),
                ownerToken,
                ws,
                null,
                204);

        UUID wakeupTaskId = jdbc.queryForObject(
                "SELECT id FROM agent_task_queue WHERE context->>'wakeup_id' = ? ORDER BY created_at DESC LIMIT 1",
                UUID.class,
                wakeupId);
        assertThat(wakeupTaskId).isNotNull();

        // 7. POST /checkin by the live wakeup run's task token -> 204, then GET /runs -> 200 verifies checkin_note
        jdbc.update("UPDATE agent_task_queue SET status = 'running' WHERE id = ?", wakeupTaskId);
        String wakeupTaskBearer = mintLiveTaskToken(ws, owner, agent, wakeupTaskId);
        exchangeJson(
                post("/api/issues/" + issueId + "/wakeups/" + wakeupId + "/checkin"),
                wakeupTaskBearer,
                ws,
                Map.of("note", "All metrics nominal"),
                204);

        JsonNode runs = exchangeJson(
                get("/api/issues/" + issueId + "/wakeups/" + wakeupId + "/runs"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(runs).hasSize(1);
        assertThat(runs.get(0).path("checkin_note").asText()).isEqualTo("All metrics nominal");

        // 8. Closing issue disables active wakeups automatically (StopClosedIssueWakeups)
        exchangeJson(
                put("/api/issues/" + issueId),
                ownerToken,
                ws,
                Map.of("status", "done"),
                200);
        Boolean stillEnabled = jdbc.queryForObject(
                "SELECT enabled FROM issue_wakeup WHERE id = ?",
                Boolean.class,
                UUID.fromString(wakeupId));
        assertThat(stillEnabled).isFalse();

        // 9. DELETE /api/issues/{id}/wakeups/{wakeupID} -> 204
        exchangeJson(
                delete("/api/issues/" + issueId + "/wakeups/" + wakeupId),
                ownerToken,
                ws,
                null,
                204);
    }

    @Test
    void systemWakeupsWorkspaceAndIssueConfigPlusAutomaticChildDoneWakeup() throws Exception {
        UUID ws = createWorkspace("SYS");
        UUID owner = createMember(ws, "owner", "Owner");
        UUID member = createMember(ws, "member", "RegularMember");
        String ownerToken = bearerFor(owner);
        String memberToken = bearerFor(member);

        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID parentAgent = createUserAgent(ws, runtime, owner, "CoordinatorAgent");

        // 1. GET /api/system-wakeups & PUT /api/system-wakeups/child_done (admin-only!)
        JsonNode wsRules = exchangeJson(
                get("/api/system-wakeups"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(wsRules).hasSize(1);
        assertThat(wsRules.get(0).path("rule").asText()).isEqualTo("child_done");

        exchangeJson(
                put("/api/system-wakeups/child_done"),
                memberToken,
                ws,
                Map.of("enabled", true, "instruction", "Forbidden for regular member"),
                403);

        JsonNode updatedWsRule = exchangeJson(
                put("/api/system-wakeups/child_done"),
                ownerToken,
                ws,
                Map.of("enabled", true, "instruction", "Review completed sub-issues carefully"),
                200);
        assertThat(updatedWsRule).hasSize(1);
        assertThat(updatedWsRule.get(0).path("instruction").asText())
                .isEqualTo("Review completed sub-issues carefully");

        // 2. Create parent assigned to parentAgent (suppress initial assignment run so queue starts clean) + sub-issue
        JsonNode parent = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Parent Feature", "status", "in_progress"),
                201);
        String parentId = parent.path("id").asText();
        JsonNode assigned = exchangeJson(
                put("/api/issues/" + parentId), ownerToken, ws,
                Map.of("assignee_type", "agent", "assignee_id", parentAgent.toString(), "suppress_run", true),
                200);
        assertThat(assigned.path("run_outcome").path("reason_code").asText()).isEqualTo("run_suppressed");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM agent_task_queue WHERE issue_id=?",
                Integer.class, UUID.fromString(parentId))).isZero();

        JsonNode child = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Sub-issue 1", "parent_issue_id", parentId, "status", "in_progress"),
                201);
        String childId = child.path("id").asText();

        // 3. GET & PUT /api/issues/{id}/system-wakeups(/child_done)
        JsonNode issueRules = exchangeJson(
                get("/api/issues/" + parentId + "/system-wakeups"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(issueRules).hasSize(1);
        assertThat(issueRules.get(0).path("total").asInt()).isEqualTo(1);
        assertThat(issueRules.get(0).path("remaining").asInt()).isEqualTo(1);

        JsonNode customized = exchangeJson(
                put("/api/issues/" + parentId + "/system-wakeups/child_done"),
                ownerToken,
                ws,
                Map.of("enabled", true, "instruction", "Custom parent review prompt"),
                200);
        assertThat(customized).hasSize(1);
        assertThat(customized.get(0).path("customized").asBoolean()).isTrue();

        // 4. Complete sub-issue -> processChildEvents automatically fires child_done wakeup run on parent!
        exchangeJson(
                put("/api/issues/" + childId),
                ownerToken,
                ws,
                Map.of("status", "done"),
                200);

        Integer firedTasks = jdbc.queryForObject(
                """
                SELECT count(*) FROM agent_task_queue
                WHERE issue_id = ? AND agent_id = ? AND context->>'wakeup_system' = 'child_done'
                """,
                Integer.class,
                UUID.fromString(parentId),
                parentAgent);
        assertThat(firedTasks).isEqualTo(1);
    }
}
