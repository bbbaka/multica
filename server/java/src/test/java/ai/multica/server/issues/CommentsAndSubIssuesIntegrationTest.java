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
class CommentsAndSubIssuesIntegrationTest extends IssuesTestFixtureSupport {

    @Test
    void commentCrudIdempotencyGuestGuardMentionsThreadUnresolveAndTombstonePruning()
            throws Exception {
        UUID ws = createWorkspace("CMT");
        UUID owner = createMember(ws, "owner", "Owner");
        UUID guest = createMember(ws, "guest", "GuestUser");
        String ownerToken = bearerFor(owner);
        String guestToken = bearerFor(guest);

        UUID project = createProject(ws, "Public Project", "workspace", owner);
        addProjectMember(ws, project, guest);
        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID agent = createUserAgent(ws, runtime, owner, "ReviewerBot");

        JsonNode issue = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Comment Target Issue", "project_id", project.toString()),
                201);
        String issueId = issue.path("id").asText();

        // 1. 65537-char comment -> 413 field_too_long
        JsonNode tooLong = exchangeJson(
                post("/api/issues/" + issueId + "/comments"),
                ownerToken,
                ws,
                Map.of("content", "c".repeat(65537)),
                413);
        assertThat(tooLong.path("code").asText()).isEqualTo("field_too_long");

        // 2. Trigger preview endpoint
        String mentionSyntax = "[ReviewerBot](mention://agent/" + agent + ")";
        JsonNode triggerPreview = exchangeJson(
                post("/api/issues/" + issueId + "/comments/trigger-preview"),
                ownerToken,
                ws,
                Map.of("content", "Please inspect " + mentionSyntax),
                200);
        assertThat(triggerPreview.path("agents")).isNotEmpty();
        assertThat(triggerPreview.path("agents").get(0).path("id").asText()).isEqualTo(agent.toString());

        // 3. Guest can create plain comment (201) and edit own comment (200), but cannot @mention agent (403)
        exchangeJson(
                post("/api/issues/" + issueId + "/comments"),
                guestToken,
                ws,
                Map.of("content", "Guest trying to invoke " + mentionSyntax),
                403);

        JsonNode guestComment = exchangeJson(
                post("/api/issues/" + issueId + "/comments"),
                guestToken,
                ws,
                Map.of("content", "Hello from guest"),
                201);
        String guestCommentId = guestComment.path("id").asText();

        JsonNode guestEdited = exchangeJson(
                put("/api/comments/" + guestCommentId + "/"),
                guestToken,
                ws,
                Map.of("content", "Updated by guest"),
                200);
        assertThat(guestEdited.path("content").asText()).isEqualTo("Updated by guest");
        exchangeJson(delete("/api/comments/" + guestCommentId), guestToken, ws, null, 204);

        // 4. Idempotency-Key create (201), replay (200), and payload mismatch (409)
        String idemKey = "idem-" + UUID.randomUUID();
        JsonNode root = exchangeJson(
                post("/api/issues/" + issueId + "/comments").header("Idempotency-Key", idemKey),
                ownerToken,
                ws,
                Map.of("content", "Root discussion " + mentionSyntax),
                201);
        String rootId = root.path("id").asText();
        assertThat(root.path("trigger_outcomes")).isNotEmpty();
        assertThat(root.path("trigger_outcomes").get(0).path("status").asText()).isEqualTo("queued");

        JsonNode replay = exchangeJson(
                post("/api/issues/" + issueId + "/comments").header("Idempotency-Key", idemKey),
                ownerToken,
                ws,
                Map.of("content", "Root discussion " + mentionSyntax),
                200);
        assertThat(replay.path("id").asText()).isEqualTo(rootId);

        exchangeJson(
                post("/api/issues/" + issueId + "/comments").header("Idempotency-Key", idemKey),
                ownerToken,
                ws,
                Map.of("content", "Different payload with same key"),
                409);

        // 5. PUT /api/comments/{id}: expected_revision & content_base conflict checks + attachment replace
        UUID att = createUnboundAttachment(ws, "member", owner, "log.txt", "stack trace");
        long rootRev = root.path("revision").asLong();

        JsonNode revConflict = exchangeJson(
                put("/api/comments/" + rootId),
                ownerToken,
                ws,
                Map.of("content", "Stale edit", "expected_revision", rootRev + 50),
                409);
        assertThat(revConflict.path("code").asText()).isEqualTo("revision_conflict");

        JsonNode baseConflict = exchangeJson(
                put("/api/comments/" + rootId),
                ownerToken,
                ws,
                Map.of("content", "Stale base", "content_base", "Wrong original text"),
                409);
        assertThat(baseConflict.path("code").asText()).isEqualTo("edit_conflict");

        JsonNode updatedRoot = exchangeJson(
                put("/api/comments/" + rootId),
                ownerToken,
                ws,
                Map.of(
                        "content", "Updated root content",
                        "expected_revision", rootRev,
                        "attachment_ids", List.of(att.toString())),
                200);
        assertThat(updatedRoot.path("attachments")).hasSize(1);
        assertThat(updatedRoot.path("attachments").get(0).path("filename").asText()).isEqualTo("log.txt");

        // 6. Mark root thread resolved, then post reply -> auto-unresolves root thread
        jdbc.update(
                "UPDATE comment SET resolved_at = now(), resolved_by_type = 'member', resolved_by_id = ? WHERE id = ?",
                owner,
                UUID.fromString(rootId));
        JsonNode reply = exchangeJson(
                post("/api/issues/" + issueId + "/comments"),
                ownerToken,
                ws,
                Map.of("content", "Follow-up reply", "parent_id", rootId),
                201);
        String replyId = reply.path("id").asText();
        Integer stillResolved = jdbc.queryForObject(
                "SELECT count(*) FROM comment WHERE id = ? AND resolved_at IS NOT NULL",
                Integer.class,
                UUID.fromString(rootId));
        assertThat(stillResolved).isZero();

        // 7. Deleting root via /keep-replies tombstones root because reply exists; deleting reply prunes both!
        exchangeJson(delete("/api/comments/" + rootId + "/keep-replies"), ownerToken, ws, null, 204);
        Integer tombstonedRoot = jdbc.queryForObject(
                "SELECT count(*) FROM comment WHERE id = ? AND deleted_at IS NOT NULL",
                Integer.class,
                UUID.fromString(rootId));
        assertThat(tombstonedRoot).isEqualTo(1);

        exchangeJson(delete("/api/comments/" + replyId + "/"), ownerToken, ws, null, 204);
        Integer remainingThreadRows = jdbc.queryForObject(
                "SELECT count(*) FROM comment WHERE id IN (?, ?)",
                Integer.class,
                UUID.fromString(rootId),
                UUID.fromString(replyId));
        assertThat(remainingThreadRows).isZero();
    }

    @Test
    void subIssuePreviewManualAndAgentCreationWithAttachmentCloningAndRetry() throws Exception {
        UUID ws = createWorkspace("SUB");
        UUID owner = createMember(ws, "owner", "Owner");
        String ownerToken = bearerFor(owner);

        UUID runtime = createOnlineRuntime(ws, owner, List.of("source_context_quick_create_v1"));
        UUID agent = createUserAgent(ws, runtime, owner, "SubIssueAgent");
        UUID issueAtt = createUnboundAttachment(ws, "member", owner, "context.txt", "Original attachment payload");

        String originalDownload = "/api/attachments/" + issueAtt + "/download";
        String storedUrl = jdbc.queryForObject("SELECT url FROM attachment WHERE id=?", String.class, issueAtt);
        JsonNode sourceIssue = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of(
                        "title", "Parent Investigation",
                        "description", "Detailed reproduction notes " + originalDownload,
                        "attachment_ids", List.of(issueAtt.toString())),
                201);
        UUID sourceIssueId = UUID.fromString(sourceIssue.path("id").asText());

        JsonNode anchorComment = exchangeJson(
                post("/api/issues/" + sourceIssueId + "/comments"),
                ownerToken,
                ws,
                Map.of("content", "Let's split out the caching bug into a sub-issue " + storedUrl),
                201);
        String commentId = anchorComment.path("id").asText();

        // 1. Agent task token is rejected (human-only endpoints)
        UUID liveTask = insertRunningTask(ws, sourceIssueId, agent, runtime, owner, "running");
        String taskBearer = mintLiveTaskToken(ws, owner, agent, liveTask);
        exchangeJson(
                get("/api/comments/" + commentId + "/sub-issue-preview"),
                taskBearer,
                ws,
                null,
                403);

        // 2. Preview sub-issue returns canonical capture_token & limits
        JsonNode preview = exchangeJson(
                get("/api/comments/" + commentId + "/sub-issue-preview"),
                ownerToken,
                ws,
                null,
                200);
        String captureToken = preview.path("capture_token").asText();
        assertThat(captureToken).startsWith("sha256:").endsWith(":" + sourceIssueId);
        assertThat(preview.path("limits").path("comment_count").asInt()).isEqualTo(1);
        assertThat(preview.path("limits").path("attachment_count").asInt()).isEqualTo(1);

        // 3. Stale capture_token -> 409 source_context_changed
        String staleToken = "sha256:" + "0".repeat(64) + ":" + sourceIssueId;
        JsonNode staleErr = exchangeJson(
                post("/api/comments/" + commentId + "/sub-issues"),
                ownerToken,
                ws,
                Map.of(
                        "mode", "manual",
                        "capture_token", staleToken,
                        "issue", Map.of("title", "Should Fail")),
                409);
        assertThat(staleErr.path("code").asText()).isEqualTo("source_context_changed");

        // Model a sweeper taking the lease before the capture transaction clears its pending intents.
        String trigger = "claim_intent_" + ws.toString().replace("-", "");
        jdbc.execute("CREATE FUNCTION " + trigger + "() RETURNS trigger LANGUAGE plpgsql AS "
                + "$$ BEGIN NEW.state='deleting'; NEW.lease_token=gen_random_uuid(); RETURN NEW; END $$");
        try {
            jdbc.execute("CREATE TRIGGER " + trigger + " BEFORE INSERT ON issue_source_context_object_intent"
                    + " FOR EACH ROW WHEN (NEW.workspace_id='" + ws + "') EXECUTE FUNCTION " + trigger + "()");
            exchangeJson(post("/api/comments/" + commentId + "/sub-issues"), ownerToken, ws, Map.of(
                    "mode", "manual", "capture_token", captureToken,
                    "issue", Map.of("title", "Lost intent", "priority", "high")), 500);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM issue WHERE parent_issue_id=?", Integer.class, sourceIssueId))
                    .isZero();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM attachment WHERE workspace_id=? AND source_context_id IS NOT NULL",
                    Integer.class, ws)).isZero();
            assertThat(jdbc.queryForObject("SELECT state FROM issue_source_context_object_intent WHERE workspace_id=?",
                    String.class, ws)).isEqualTo("deleting");
        } finally {
            jdbc.execute("DROP TRIGGER IF EXISTS " + trigger + " ON issue_source_context_object_intent");
            jdbc.execute("DROP FUNCTION " + trigger + "()");
            jdbc.update("DELETE FROM issue_source_context_object_intent WHERE workspace_id=?", ws);
        }

        // 4. Manual mode creates sub-issue (201) + clones attachment + persists issue_source_context
        JsonNode manualSub = exchangeJson(
                post("/api/comments/" + commentId + "/sub-issues"),
                ownerToken,
                ws,
                Map.of(
                        "mode", "manual",
                        "capture_token", captureToken,
                        "issue", Map.of("title", "Manual Sub-Issue", "priority", "high")),
                201);
        UUID manualSubId = UUID.fromString(manualSub.path("id").asText());
        assertThat(manualSub.path("parent_issue_id").asText()).isEqualTo(sourceIssueId.toString());
        Integer sourceCtxCount = jdbc.queryForObject(
                "SELECT count(*) FROM issue_source_context WHERE workspace_id = ? AND issue_id = ?",
                Integer.class,
                ws,
                manualSubId);
        assertThat(sourceCtxCount).isEqualTo(1);
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM attachment a JOIN issue_source_context c ON c.id=a.source_context_id
                WHERE c.workspace_id=? AND c.issue_id=? AND a.issue_id IS NULL
                """, Integer.class, ws, manualSubId)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM issue_source_context_object_intent WHERE workspace_id=?",
                Integer.class, ws)).isZero();

        // 5. Agent mode creates quick-create task with source_context (202), then retry-source-context (202)
        JsonNode agentSub = exchangeJson(
                post("/api/comments/" + commentId + "/sub-issues"),
                ownerToken,
                ws,
                Map.of(
                        "mode", "agent",
                        "capture_token", captureToken,
                        "quick_create", Map.of("prompt", "Extract caching sub-issue", "agent_id", agent.toString())),
                202);
        UUID firstTaskId = UUID.fromString(agentSub.path("task_id").asText());
        JsonNode snapshot = json.readTree(jdbc.queryForObject(
                "SELECT snapshot::text FROM issue_source_context WHERE origin_task_id = ?", String.class, firstTaskId));
        JsonNode copy = snapshot.path("source_issue").path("attachments").get(0);
        assertThat(copy.path("source_attachment_id").asText()).isEqualTo(issueAtt.toString());
        String copyDownload = "/api/attachments/" + UUID.fromString(copy.path("id").asText()) + "/download";
        assertThat(copyDownload).isNotEqualTo(originalDownload);
        assertThat(snapshot.path("source_issue").path("description").asText())
                .isEqualTo("Detailed reproduction notes " + copyDownload);
        assertThat(snapshot.path("comment_thread").get(0).path("content").asText())
                .isEqualTo("Let's split out the caching bug into a sub-issue " + copyDownload);

        // Mark first task failed so retry-source-context is permitted
        jdbc.update(
                "UPDATE agent_task_queue SET status = 'failed', completed_at = now() WHERE id = ?",
                firstTaskId);

        JsonNode retried = exchangeJson(
                post("/api/tasks/" + firstTaskId + "/retry-source-context"),
                ownerToken,
                ws,
                null,
                202);
        UUID child = UUID.fromString(retried.path("id").asText());
        assertThat(child).isNotEqualTo(firstTaskId);
        assertThat(retried.path("status").asText()).isEqualTo("queued");
        assertThat(retried.path("agent_id").asText()).isEqualTo(agent.toString());
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM agent_task_queue q
                JOIN issue_source_context c ON c.origin_task_id = q.id
                WHERE q.id = ? AND q.rerun_of_task_id = ? AND q.force_fresh_session
                  AND q.retry_of_task_id IS NULL AND q.context->>'source_context_id' = c.id::text
                  AND q.context->>'requester_id' = ? AND q.originator_user_id = ? AND q.accountable_user_id = ?
                """, Integer.class, child, firstTaskId, owner.toString(), owner, owner)).isEqualTo(1);
        var denied = exchangeJson(post("/api/tasks/" + firstTaskId + "/retry-source-context"),
                ownerToken, ws, null, 409);
        assertThat(denied.path("code").asText()).isEqualTo("source_context_retry_unavailable");
    }

    @Test
    void commentSteeringSupplementBindsToRunningTurnAndRefusesEditOrDeleteWhileInFlight()
            throws Exception {
        UUID ws = createWorkspace("STR");
        UUID owner = createMember(ws, "owner", "Owner");
        String ownerToken = bearerFor(owner);

        UUID runtime = createOnlineRuntime(ws, owner, List.of());
        UUID agent = createUserAgent(ws, runtime, owner, "SteerableAgent");

        JsonNode issue = exchangeJson(
                post("/api/issues"),
                ownerToken,
                ws,
                Map.of("title", "Steering Target"),
                201);
        UUID issueId = UUID.fromString(issue.path("id").asText());

        UUID runningTask = insertRunningTask(ws, issueId, agent, runtime, owner, "running");
        jdbc.update(
                """
                INSERT INTO task_supplement_capability (task_id, workspace_id, issue_id, capability)
                VALUES (?, ?, ?, 'task-supplement-v1')
                """,
                runningTask,
                ws,
                issueId);

        String mention = "[SteerableAgent](mention://agent/" + agent + ")";
        JsonNode steered = exchangeJson(
                post("/api/issues/" + issueId + "/comments"),
                ownerToken,
                ws,
                Map.of("content", "Also check retries " + mention, "steer", true),
                201);
        String steeredCommentId = steered.path("id").asText();
        assertThat(steered.path("supplement_task_id").asText()).isEqualTo(runningTask.toString());
        assertThat(steered.path("supplement_status").asText()).isEqualTo("pending");

        // Editing or deleting a comment bound as a supplement (or in-flight supplement) is refused with 409
        exchangeJson(
                put("/api/comments/" + steeredCommentId),
                ownerToken,
                ws,
                Map.of("content", "Cannot edit supplement"),
                409);
        exchangeJson(
                delete("/api/comments/" + steeredCommentId),
                ownerToken,
                ws,
                null,
                409);
    }
}
