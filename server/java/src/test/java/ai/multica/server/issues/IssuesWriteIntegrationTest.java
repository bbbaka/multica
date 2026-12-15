package ai.multica.server.issues;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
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
class IssuesWriteIntegrationTest extends IssuesTestFixtureSupport {

    @Test
    void createIssueValidatesDuplicateKeysLimitsDuplicatesLabelsPropertiesBlockersAndAssigneeTask()
            throws Exception {
        UUID ws = createWorkspace("ISS");
        UUID owner = createMember(ws, "owner", "Owner");
        String token = bearerFor(owner);

        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID agent = createUserAgent(ws, runtime, owner, "CoderBot");
        UUID label = createLabel(ws, "Backend", "#2563eb");
        UUID prop = createIssueProperty(ws, "Story Points", "number", "{}");
        UUID attachment = createUnboundAttachment(ws, "member", owner, "spec.txt", "Spec details");

        // 1. Duplicate top-level JSON key -> 400
        JsonNode dupKeyErr = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                "{\"title\":\"First\",\"title\":\"Second\"}",
                400);
        assertThat(dupKeyErr.path("error").asText()).containsIgnoringCase("duplicate");

        // 2. 65537-char description -> 413 field_too_long
        String huge = "x".repeat(65537);
        JsonNode limitErr = exchangeJson(
                post("/api/issues/"),
                token,
                ws,
                Map.of("title", "Oversized", "description", huge),
                413);
        assertThat(limitErr.path("code").asText()).isEqualTo("field_too_long");

        // 3. Create blocker issue first
        JsonNode blocker = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                Map.of("title", "Prerequisite issue", "status", "done"),
                201);
        UUID blockerId = UUID.fromString(blocker.path("id").asText());
        assertThat(blocker.path("identifier").asText()).isEqualTo("ISS-1");

        // 4. Create issue with labels, closed blocker, custom property, attachment, and agent assignee
        JsonNode created = exchangeJson(
                post("/api/issues/"),
                token,
                ws,
                Map.ofEntries(
                        Map.entry("title", "Implement API"),
                        Map.entry("description", "Line 1\nLine 2\nLine 3"),
                        Map.entry("status", "todo"),
                        Map.entry("priority", "high"),
                        Map.entry("assignee_type", "agent"),
                        Map.entry("assignee_id", agent.toString()),
                        Map.entry("label_ids", List.of(label.toString())),
                        Map.entry("blocked_by", List.of(blockerId.toString())),
                        Map.entry("attachment_ids", List.of(attachment.toString())),
                        Map.entry("properties", Map.of(prop.toString(), 5)),
                        Map.entry("pr_auto_complete_disabled", true)),
                201);
        assertThat(created.path("identifier").asText()).isEqualTo("ISS-2");
        assertThat(created.path("pr_auto_complete_disabled").asBoolean()).isTrue();
        assertThat(created.path("labels")).hasSize(1);
        assertThat(created.path("labels").get(0).path("name").asText()).isEqualTo("Backend");
        assertThat(created.path("attachments")).hasSize(1);
        assertThat(created.path("attachments").get(0).path("filename").asText()).isEqualTo("spec.txt");
        assertThat(created.path("properties").path(prop.toString()).asInt()).isEqualTo(5);
        assertThat(created.path("blocked_by")).hasSize(1);
        assertThat(created.has("run_outcome")).isFalse();
        assertThat(jdbc.queryForObject("""
                SELECT id FROM agent_task_queue WHERE issue_id=? AND agent_id=? AND status='queued'
                """, UUID.class, UUID.fromString(created.path("id").asText()), agent)).isNotNull();

        // 5. Active duplicate guard (!allow_duplicate -> 409 active_duplicate_issue; allow_duplicate -> 201)
        JsonNode dupConflict = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                Map.of("title", "  implement   api  "),
                409);
        assertThat(dupConflict.path("code").asText()).isEqualTo("active_duplicate_issue");
        assertThat(dupConflict.path("issue").path("id").asText()).isEqualTo(created.path("id").asText());

        JsonNode allowedDup = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                Map.of("title", "Implement API", "allow_duplicate", true),
                201);
        assertThat(allowedDup.path("identifier").asText()).isEqualTo("ISS-3");
        assertThat(allowedDup.path("pr_auto_complete_disabled").isBoolean()).isTrue();
        assertThat(allowedDup.path("pr_auto_complete_disabled").asBoolean()).isFalse();
        JsonNode assigned = exchangeJson(
                put("/api/issues/" + allowedDup.path("id").asText()),
                token,
                ws,
                Map.of("assignee_type", "agent", "assignee_id", agent.toString()),
                200);
        assertThat(assigned.path("run_outcome").path("status").asText()).isEqualTo("queued");
        assertThat(assigned.path("run_outcome").path("target_type").asText()).isEqualTo("agent");
        assertThat(assigned.path("run_outcome").path("target_id").asText()).isEqualTo(agent.toString());
        assertThat(assigned.path("run_outcome").path("reason_code").asText()).isEqualTo("queued");
    }

    @Test
    void updateIssueSupportsOptimisticConcurrencyThreeWayMergeBlockerCyclesDuplicatesEditsAndMove()
            throws Exception {
        UUID ws = createWorkspace("UPD");
        UUID owner = createMember(ws, "owner", "Owner");
        String token = bearerFor(owner);

        JsonNode issueA = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                Map.of(
                        "title", "Issue A",
                        "description", "Alpha\nMiddle\nOmega",
                        "position", 10.0),
                201);
        String idA = issueA.path("id").asText();
        long rev1 = issueA.path("revision").asLong();
        long descRev1 = issueA.path("description_revision").asLong();

        JsonNode issueB = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                Map.of("title", "Issue B", "position", 20.0),
                201);
        String idB = issueB.path("id").asText();

        // 1. expected_revision mismatch -> 409 revision_conflict
        JsonNode revErr = exchangeJson(
                put("/api/issues/" + idA),
                token,
                ws,
                Map.of("title", "Stale", "expected_revision", rev1 + 99),
                409);
        assertThat(revErr.path("code").asText()).isEqualTo("revision_conflict");

        // 2. Concurrent description update advances description_revision, then clean 3-way merge succeeds
        JsonNode writer1 = exchangeJson(
                put("/api/issues/" + idA + "/"),
                token,
                ws,
                Map.of("description", "Alpha Updated\nMiddle\nOmega", "description_base_revision", descRev1),
                200);
        assertThat(writer1.path("description_revision").asLong()).isGreaterThan(descRev1);

        JsonNode merged = exchangeJson(
                put("/api/issues/" + idA),
                token,
                ws,
                Map.of("description", "Alpha\nMiddle\nOmega Updated", "description_base_revision", descRev1),
                200);
        assertThat(merged.path("description").asText()).isEqualTo("Alpha Updated\nMiddle\nOmega Updated");

        // Overlapping conflict on base revision -> 409 issue_description_merge_conflict
        JsonNode mergeConflict = exchangeJson(
                put("/api/issues/" + idA),
                token,
                ws,
                Map.of("description", "Alpha Conflicting\nMiddle\nOmega", "description_base_revision", descRev1),
                409);
        assertThat(mergeConflict.path("code").asText()).isEqualTo("issue_description_merge_conflict");

        // 3. Sequential description edits (POST /description/edits)
        JsonNode edited = exchangeJson(
                post("/api/issues/" + idA + "/description/edits"),
                token,
                ws,
                Map.of("edits", List.of(Map.of("old_text", "Middle", "new_text", "Center"))),
                200);
        assertThat(edited.path("description").asText()).isEqualTo("Alpha Updated\nCenter\nOmega Updated");

        JsonNode editNotFound = exchangeJson(
                post("/api/issues/" + idA + "/description/edits"),
                token,
                ws,
                Map.of("edits", List.of(Map.of("old_text", "MissingText", "new_text", "X"))),
                409);
        assertThat(editNotFound.path("code").asText()).isEqualTo("issue_description_edit_failed");
        assertThat(editNotFound.path("failure").path("reason").asText()).isEqualTo("not_found");

        // 4. Blocker cycle detection: A blocked by B succeeds, then B blocked by A -> 409 blocker_cycle
        exchangeJson(
                put("/api/issues/" + idA),
                token,
                ws,
                Map.of("blocked_by", List.of(idB)),
                200);
        JsonNode cycleErr = exchangeJson(
                put("/api/issues/" + idB),
                token,
                ws,
                Map.of("blocked_by", List.of(idA)),
                409);
        assertThat(cycleErr.path("code").asText()).isEqualTo("blocker_cycle");

        // 5. Move issue: strict allowlist rejects `title`, midpoint math places C between A (10) and B (20)
        JsonNode issueC = exchangeJson(
                post("/api/issues"),
                token,
                ws,
                Map.of("title", "Issue C", "position", 100.0),
                201);
        String idC = issueC.path("id").asText();

        exchangeJson(
                post("/api/issues/" + idC + "/move"),
                token,
                ws,
                Map.of("title", "Forbidden key"),
                400);

        JsonNode moved = exchangeJson(
                post("/api/issues/" + idC + "/move"),
                token,
                ws,
                Map.of("before_id", idA, "after_id", idB, "status", "in_progress"),
                200);
        assertThat(moved.path("status").asText()).isEqualTo("in_progress");
        assertThat(moved.path("position").asDouble()).isEqualTo(15.0);

        // 6. Mark C as duplicate of A -> auto-cancels C and populates duplicate_of
        JsonNode markedDup = exchangeJson(
                put("/api/issues/" + idC),
                token,
                ws,
                Map.of("duplicate_of_issue_id", idA),
                200);
        assertThat(markedDup.path("status").asText()).isEqualTo("cancelled");
        assertThat(markedDup.path("duplicate_of").path("id").asText()).isEqualTo(idA);

        // 7. Collab ticket returns enabled=false when live collab is not configured
        JsonNode ticket = exchangeJson(
                post("/api/issues/" + idA + "/collab-ticket"),
                token,
                ws,
                null,
                200);
        assertThat(ticket.path("enabled").asBoolean()).isFalse();
    }

    @Test
    void batchUpdateBatchDeleteQuickCreatePreviewHandoffAndSingleDelete() throws Exception {
        UUID ws = createWorkspace("BAT");
        UUID owner = createMember(ws, "owner", "Owner");
        UUID member2 = createMember(ws, "member", "MemberTwo");
        String ownerToken = bearerFor(owner);
        String member2Token = bearerFor(member2);

        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID agent = createUserAgent(ws, runtime, owner, "HelperAgent");
        UUID label = createLabel(ws, "UrgentLabel", "#dc2626");
        UUID prop = createIssueProperty(ws, "Component", "text", "{}");

        JsonNode parent = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Parent Issue"),
                201);
        String parentId = parent.path("id").asText();

        JsonNode child = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Child Issue", "parent_issue_id", parentId),
                201);
        String childId = child.path("id").asText();

        // 1. Batch update dry_run and actual update with fields + labels + properties
        JsonNode dryUpdate = exchangeJson(
                post("/api/issues/batch-update"),
                ownerToken,
                ws,
                Map.of(
                        "issue_ids", List.of(parentId, childId),
                        "dry_run", true,
                        "updates", Map.of("priority", "urgent")),
                200);
        assertThat(dryUpdate.path("dry_run").asBoolean()).isTrue();
        assertThat(dryUpdate.path("updated").asInt()).isZero();
        assertThat(dryUpdate.path("results").get(0).path("outcome").asText()).isEqualTo("would_update");

        JsonNode realUpdate = exchangeJson(
                post("/api/issues/batch-update"),
                ownerToken,
                ws,
                Map.of(
                        "issue_ids", List.of(parentId, childId),
                        "updates", Map.of("priority", "urgent"),
                        "labels", Map.of("add", List.of(label.toString())),
                        "properties", Map.of("set", Map.of(prop.toString(), "API"))),
                200);
        assertThat(realUpdate.path("updated").asInt()).isEqualTo(2);

        // 2. Preview trigger & workflow handoff
        JsonNode preview = exchangeJson(
                post("/api/issues/preview-trigger"),
                ownerToken,
                ws,
                Map.of("is_create", true, "assignee_type", "agent", "assignee_id", agent.toString(), "status", "todo"),
                200);
        assertThat(preview.path("total_count").asInt()).isEqualTo(1);
        assertThat(preview.path("triggers")).hasSize(1);
        assertThat(preview.path("triggers").get(0).path("agent_id").asText()).isEqualTo(agent.toString());
        assertThat(preview.path("triggers").get(0).path("issue_id").textValue()).isEmpty();
        assertThat(preview.path("triggers").get(0).path("source").asText()).isEqualTo("assign");

        JsonNode handoff = exchangeJson(
                get("/api/issues/" + parentId + "/workflow-handoff").param("status", "in_review"),
                ownerToken,
                ws,
                null,
                200);
        assertThat(handoff.has("handoff")).isTrue();

        // 3. Quick create issue -> 202 {"task_id": ...}
        JsonNode quick = exchangeJson(
                post("/api/issues/quick-create"),
                ownerToken,
                ws,
                Map.of("prompt", "Create a bug report for login timeout", "agent_id", agent.toString()),
                202);
        assertThat(quick.path("task_id").asText()).isNotBlank();

        // 4. Member who did not create parent cannot batch-delete it -> 403
        exchangeJson(
                post("/api/issues/batch-delete"),
                member2Token,
                ws,
                Map.of("issue_ids", List.of(parentId)),
                403);

        // 5. Deleting parent detaches child instead of deleting child
        exchangeJson(delete("/api/issues/" + parentId + "/"), ownerToken, ws, null, 204);
        String remainingParent = jdbc.queryForObject(
                "SELECT parent_issue_id::text FROM issue WHERE id = ?",
                String.class,
                UUID.fromString(childId));
        assertThat(remainingParent).isNull();

        // 6. Batch delete remaining child (dry_run then execute)
        JsonNode dryDel = exchangeJson(
                post("/api/issues/batch-delete"),
                ownerToken,
                ws,
                Map.of("issue_ids", List.of(childId), "dry_run", true),
                200);
        assertThat(dryDel.path("results").get(0).path("outcome").asText()).isEqualTo("would_delete");

        JsonNode realDel = exchangeJson(
                post("/api/issues/batch-delete"),
                ownerToken,
                ws,
                Map.of("issue_ids", List.of(childId)),
                200);
        assertThat(realDel.path("deleted").asInt()).isEqualTo(1);
    }
}
