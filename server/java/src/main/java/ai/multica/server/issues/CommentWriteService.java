package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueDomainProjection.CommentRow;
import ai.multica.server.issues.IssueDomainProjection.CommentTriggerOutcome;
import ai.multica.server.issues.IssueDomainProjection.CommentView;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.issues.IssueJsonSupport.ParsedObject;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements issue comment creation (with {@code Idempotency-Key} deduplication, attachment
 * linking, thread auto-unresolve, and agent trigger/supplement dispatch), comment edits (with
 * {@code expected_revision} / {@code content_base} optimistic concurrency, attachment replacement,
 * and task cancel/re-trigger), and comment deletion (leaf delete + ancestor tombstone pruning vs
 * reply-preserving tombstoning).
 */
@Service
class CommentWriteService {
    private static final Logger LOG = LoggerFactory.getLogger(CommentWriteService.class);
    private static final int IDEMPOTENCY_KEY_MAX_LEN = 256;
    private static final Set<String> AUTHORABLE_TYPES = Set.of("comment", "progress_update");

    private static final SqlcQueries COMMENT_SQL = SqlcQueries.load("comment.sql");
    private static final SqlcQueries IDEMPOTENCY_SQL = SqlcQueries.load("comment_idempotency.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");

    private static final String GET_IDEMPOTENCY_RECEIPT = IDEMPOTENCY_SQL.statement(
            "GetCommentIdempotencyReceipt", "workspace_id", "actor_type", "actor_id", "idempotency_key");
    private static final String CLAIM_IDEMPOTENCY_RECEIPT = IDEMPOTENCY_SQL.statement(
            "ClaimCommentIdempotencyReceipt",
            "workspace_id",
            "actor_type",
            "actor_id",
            "idempotency_key",
            "issue_id",
            "comment_id",
            "request_fingerprint");

    private static final String LOCK_COMMENT_FOR_DELETE = COMMENT_SQL.statement("LockCommentForDelete");
    private static final String COMMENT_HAS_REPLIES = COMMENT_SQL.statement("CommentHasReplies");
    private static final String TOMBSTONE_COMMENT = COMMENT_SQL.statement("TombstoneComment");
    private static final String DELETE_LEAF_COMMENT = COMMENT_SQL.statement("DeleteLeafComment");
    private static final String DELETE_REPLYLESS_TOMBSTONE =
            COMMENT_SQL.statement("DeleteReplylessCommentTombstone");
    private static final String TOUCH_ISSUE_FOR_COMMENT_DELETE =
            COMMENT_SQL.statement("TouchIssueForCommentDelete");
    private static final String DETACH_WAKEUPS_FROM_COMMENTS =
            SqlcQueries.load("wakeup.sql").statement("DetachWakeupsFromComments");
    private static final String SETTLE_TERMINAL_TASK_SUPPLEMENTS =
            SUPPLEMENT_SQL.statement("SettleTerminalTaskSupplements");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final CommentTriggerService triggers;
    private final ObjectStorage storage;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;

    CommentWriteService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            CommentTriggerService triggers,
            ObjectStorage storage,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.actors = actors;
        this.projection = projection;
        this.triggers = triggers;
        this.storage = storage;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;
    }

    record CreateCommentBody(
            String content,
            String type,
            String parentId,
            List<String> attachmentIds,
            List<String> suppressAgentIds,
            List<String> steerTaskIds,
            Boolean steer) {}

    record UpdateCommentBody(
            String content,
            String contentBase,
            List<String> attachmentIds,
            List<String> suppressAgentIds,
            Long expectedRevision) {}

    record CreatedCommentResult(int httpStatus, CommentView comment) {}

    // =========================================================================
    // 1. POST /api/issues/{id}/comments
    // =========================================================================

    CreatedCommentResult createComment(
            HttpServletRequest request, ReadContext ctx, String issueKey, UUID quickActionIdOverride) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        Actor actor = actors.resolveActor(request, ctx);

        CreateCommentBody body = IssueJsonSupport.readBody(
                request, IssueApiException.COMMENT_BODY_MAX_BYTES, CreateCommentBody.class);
        return createCommentInternal(request, ctx, issue, actor, body, quickActionIdOverride);
    }

    CreatedCommentResult createCommentInternal(
            HttpServletRequest request,
            ReadContext ctx,
            IssueRow issue,
            Actor actor,
            CreateCommentBody body,
            UUID quickActionIdOverride) {
        String content = sanitizeNullBytes(body.content() == null ? "" : body.content());
        String trimmedContent = content.strip();
        List<UUID> attachmentIds = parseUuidList(body.attachmentIds(), "attachment_ids");
        if (trimmedContent.isEmpty() && attachmentIds.isEmpty()) {
            throw IssueApiException.badRequest("content or attachment_ids is required");
        }
        IssueApiException.checkMaxChars("content", content, IssueApiException.COMMENT_CONTENT_MAX_CHARS);
        actors.refuseGuestMention(actor, content);

        String type = (body.type() == null || body.type().isBlank()) ? "comment" : body.type().strip();
        if (!AUTHORABLE_TYPES.contains(type)) {
            throw IssueApiException.badRequest("invalid comment type");
        }

        UUID parentId = IssueJsonSupport.parseOptionalUuid(body.parentId(), "parent_id");
        CommentRow parentComment = null;
        CommentRow rootComment = null;
        if (parentId != null) {
            parentComment = projection.loadCommentInWorkspace(ctx.workspaceId(), parentId);
            if (parentComment == null || !issue.id().equals(parentComment.issueId())) {
                throw IssueApiException.badRequest("parent comment not found on this issue");
            }
            if (parentComment.deletedAt() != null) {
                throw IssueApiException.badRequest("cannot reply to a deleted comment");
            }
            rootComment = findThreadRoot(ctx.workspaceId(), issue.id(), parentComment);
        }

        Set<UUID> suppressAgentIds = new LinkedHashSet<>(parseUuidList(body.suppressAgentIds(), "suppress_agent_ids"));
        List<UUID> steerTaskIds = parseUuidList(body.steerTaskIds(), "steer_task_ids");
        boolean steer = Boolean.TRUE.equals(body.steer());

        String idempotencyKey = extractIdempotencyKey(request);
        byte[] fingerprint = idempotencyKey == null
                ? null
                : computeIdempotencyFingerprint(issue.id(), content, type, parentId, attachmentIds);

        if (idempotencyKey != null) {
            CreatedCommentResult preReplay = checkExistingIdempotencyReceipt(
                    request, ctx, actor, issue, idempotencyKey, fingerprint);
            if (preReplay != null) {
                return preReplay;
            }
        }

        record TxCreated(
                boolean replayed,
                UUID replayCommentId,
                CommentRow created,
                long issueRevision,
                String issueUpdatedAt,
                String issueLastActivityAt) {}

        UUID mintedId = UuidV7.next();
        TxCreated txResult = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());

            if (idempotencyKey != null) {
                int claimed = jdbc.sql(CLAIM_IDEMPOTENCY_RECEIPT)
                        .param("workspace_id", ctx.workspaceId())
                        .param("actor_type", actor.type())
                        .param("actor_id", actor.id())
                        .param("idempotency_key", idempotencyKey)
                        .param("issue_id", issue.id())
                        .param("comment_id", mintedId)
                        .param("request_fingerprint", fingerprint)
                        .update();
                if (claimed == 0) {
                    ReceiptRow existingReceipt = loadIdempotencyReceipt(
                            ctx.workspaceId(), actor.type(), actor.id(), idempotencyKey);
                    if (existingReceipt != null) {
                        verifyReceiptMatches(existingReceipt, issue.id(), fingerprint);
                        return new TxCreated(true, existingReceipt.commentId(), null, 0L, null, null);
                    }
                }
            }

            if (!attachmentIds.isEmpty()) {
                lockAndValidateUnboundAttachmentsInTx(ctx.workspaceId(), actor, issue.id(), attachmentIds);
            }

            record IssueTouch(long revision, String updatedAt, String lastActivityAt) {}
            IssueTouch touched = jdbc.sql("""
                    UPDATE issue
                    SET updated_at = now(),
                        revision = revision + 1,
                        last_activity_at = GREATEST(COALESCE(last_activity_at, updated_at), now())
                    WHERE id = ? AND workspace_id = ?
                    RETURNING revision, updated_at, last_activity_at
                    """)
                    .params(issue.id(), ctx.workspaceId())
                    .query((rs, i) -> new IssueTouch(
                            rs.getLong("revision"),
                            ReadContext.timestamp(rs.getTimestamp("updated_at")),
                            ReadContext.timestamp(rs.getTimestamp("last_activity_at"))))
                    .single();

            CommentRow inserted = jdbc.sql("""
                    INSERT INTO comment (
                        id, issue_id, workspace_id, author_type, author_id, content, type, parent_id,
                        source_task_id, quick_action_id, actor_source, actor_source_label, suppressed_agent_ids
                    ) VALUES (
                        :id, :issue_id, :workspace_id, :author_type, :author_id, :content, :type, :parent_id,
                        :source_task_id, :quick_action_id, :actor_source, :actor_source_label, :suppressed_agent_ids
                    )
                    RETURNING *
                    """)
                    .param("id", mintedId)
                    .param("issue_id", issue.id())
                    .param("workspace_id", ctx.workspaceId())
                    .param("author_type", actor.type())
                    .param("author_id", actor.id())
                    .param("content", content)
                    .param("type", type)
                    .param("parent_id", parentId, Types.OTHER)
                    .param("source_task_id", actor.sourceTaskId(), Types.OTHER)
                    .param("quick_action_id", quickActionIdOverride, Types.OTHER)
                    .param("actor_source", actor.actorSource(), Types.VARCHAR)
                    .param("actor_source_label", actor.actorSourceLabel(), Types.VARCHAR)
                    .param(
                            "suppressed_agent_ids",
                            new SqlArrayValue("uuid", suppressAgentIds.toArray()),
                            Types.ARRAY)
                    .query(projection::readCommentRow)
                    .single();

            if (!attachmentIds.isEmpty()) {
                int linked = jdbc.sql("""
                        UPDATE attachment
                        SET issue_id = :issue_id, comment_id = :comment_id
                        WHERE workspace_id = :workspace_id
                          AND id = ANY(:ids::uuid[])
                          AND comment_id IS NULL
                          AND chat_message_id IS NULL
                          AND uploader_type = :uploader_type
                          AND uploader_id = :uploader_id
                        """)
                        .param("issue_id", issue.id())
                        .param("comment_id", inserted.id())
                        .param("workspace_id", ctx.workspaceId())
                        .param("ids", new SqlArrayValue("uuid", attachmentIds.toArray()))
                        .param("uploader_type", actor.type())
                        .param("uploader_id", actor.id())
                        .update();
                if (linked != attachmentIds.size()) {
                    throw IssueApiException.conflict("one or more attachments are no longer available");
                }
            }

            return new TxCreated(
                    false, null, inserted, touched.revision(), touched.updatedAt(), touched.lastActivityAt());
        });

        if (txResult.replayed()) {
            return buildIdempotencyReplayResponse(request, ctx, issue, txResult.replayCommentId());
        }

        CommentRow saved = txResult.created();
        CommentView broadcastView = projection.projectComment(
                ctx.workspaceId(), saved, request, txResult.issueRevision(), null, List.of());

        Map<String, Object> createdPayload = new LinkedHashMap<>();
        createdPayload.put("comment", broadcastView);
        createdPayload.put("issue_title", issue.title());
        createdPayload.put("issue_assignee_type", issue.assigneeType());
        createdPayload.put("issue_assignee_id", issue.assigneeId() == null ? null : issue.assigneeId().toString());
        createdPayload.put("issue_status", issue.status());
        createdPayload.put("issue_revision", txResult.issueRevision());
        if (txResult.issueUpdatedAt() != null) {
            createdPayload.put("issue_updated_at", txResult.issueUpdatedAt());
        }
        if (txResult.issueLastActivityAt() != null) {
            createdPayload.put("issue_last_activity_at", txResult.issueLastActivityAt());
        }
        actors.publishDomainEvent(new WorkspaceEvent(
                "comment:created", ctx.workspaceId(), actor.type(), actor.id(), createdPayload, null));

        if (rootComment != null) {
            autoUnresolveThreadOnReply(request, ctx, issue, rootComment, actor);
        }

        List<CommentTriggerOutcome> triggerOutcomes = triggers.dispatchForComment(
                request,
                ctx,
                issue,
                saved,
                parentComment,
                actor,
                suppressAgentIds,
                steerTaskIds,
                steer);

        CommentView responseView = projection.projectComment(
                ctx.workspaceId(), saved, request, txResult.issueRevision(), triggerOutcomes, null);
        return new CreatedCommentResult(201, responseView);
    }

    // =========================================================================
    // 2. PUT /api/comments/{commentId}
    // =========================================================================

    CommentView updateComment(HttpServletRequest request, ReadContext ctx, String commentIdRaw) {
        UUID commentId = IssueJsonSupport.parseUuidOrBadRequest(commentIdRaw, "comment id");
        CommentRow existing = projection.loadCommentInWorkspace(ctx.workspaceId(), commentId);
        if (existing == null || existing.deletedAt() != null) {
            throw IssueApiException.notFound("comment not found");
        }
        IssueRow issue = projection.loadIssueById(ctx, existing.issueId());
        if (issue == null) {
            throw IssueApiException.notFound("comment not found");
        }

        Boolean hasSupplement = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM task_supplement
                    WHERE comment_id = ? AND workspace_id = ?
                )
                """)
                .params(existing.id(), ctx.workspaceId())
                .query(Boolean.class)
                .single();
        if (Boolean.TRUE.equals(hasSupplement)) {
            throw IssueApiException.conflict("additional messages cannot be edited");
        }

        Actor actor = actors.resolveActor(request, ctx);
        boolean isAuthor = existing.authorType().equals(actor.type()) && actor.id().equals(existing.authorId());
        if (!isAuthor && !actor.isAdminOrOwner()) {
            throw IssueApiException.forbidden("only comment author or admin can edit");
        }

        ParsedObject parsed = IssueJsonSupport.parseObject(
                request, IssueApiException.COMMENT_BODY_MAX_BYTES, false);
        UpdateCommentBody body = parsed.bind(UpdateCommentBody.class);
        boolean replaceAttachments = parsed.has("attachment_ids") && !parsed.isNull("attachment_ids");

        String newContent = sanitizeNullBytes(body.content() == null ? "" : body.content());
        if (newContent.isEmpty()) {
            throw IssueApiException.badRequest("content is required");
        }
        if (newContent.codePointCount(0, newContent.length())
                > Math.max(
                        IssueApiException.COMMENT_CONTENT_MAX_CHARS,
                        existing.content().codePointCount(0, existing.content().length()))) {
            IssueApiException.checkMaxChars("content", newContent, IssueApiException.COMMENT_CONTENT_MAX_CHARS);
        }
        actors.refuseGuestMention(actor, newContent);

        if (body.expectedRevision() != null) {
            if (body.expectedRevision() < 1) {
                throw IssueApiException.badRequest("expected_revision must be a positive integer");
            }
            if (existing.revision() != body.expectedRevision()) {
                throw revisionConflict("comment", existing.id(), body.expectedRevision(), existing.revision());
            }
        }
        String contentBase = body.contentBase() == null ? null : sanitizeNullBytes(body.contentBase());

        List<UUID> attachmentIds =
                replaceAttachments ? parseUuidList(body.attachmentIds(), "attachment_ids") : List.of();
        Set<UUID> suppressAgentIds =
                new LinkedHashSet<>(parseUuidList(body.suppressAgentIds(), "suppress_agent_ids"));

        boolean contentChanged = !existing.content().equals(newContent);
        UUID updatedSourceTaskId = contentChanged
                ? (actor.isAgent() && isAuthor ? actor.sourceTaskId() : null)
                : existing.sourceTaskId();

        record EditTxResult(
                CommentRow updated,
                long issueRevision,
                String issueUpdatedAt,
                String issueLastActivityAt,
                List<CancelledTriggerTask> cancelledTasks,
                List<String> removedAttachmentUrls) {}

        EditTxResult txRes = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());

            if (replaceAttachments && !attachmentIds.isEmpty()) {
                lockAndValidateEditableAttachmentsInTx(
                        ctx.workspaceId(), actor, existing.id(), existing.issueId(), attachmentIds);
            }

            // Lock issue then comment in standard lock order.
            jdbc.sql("SELECT id FROM issue WHERE id = ? AND workspace_id = ? FOR NO KEY UPDATE")
                    .params(existing.issueId(), ctx.workspaceId())
                    .query(UUID.class)
                    .optional()
                    .orElseThrow(() -> IssueApiException.notFound("comment not found"));

            CommentRow locked = jdbc.sql("""
                    SELECT * FROM comment
                    WHERE id = ? AND workspace_id = ? AND deleted_at IS NULL
                    FOR UPDATE
                    """)
                    .params(existing.id(), ctx.workspaceId())
                    .query(projection::readCommentRow)
                    .optional()
                    .orElseThrow(() -> IssueApiException.notFound("comment not found"));

            if (body.expectedRevision() != null && locked.revision() != body.expectedRevision()) {
                throw revisionConflict("comment", locked.id(), body.expectedRevision(), locked.revision());
            }
            if (contentBase != null && !locked.content().equals(contentBase)) {
                throw editConflict("comment", locked.id());
            }

            List<String> detachedUrls = new ArrayList<>();
            boolean attachmentsChanged = false;
            if (replaceAttachments) {
                if (attachmentIds.isEmpty()) {
                    detachedUrls.addAll(jdbc.sql("""
                            DELETE FROM attachment
                            WHERE comment_id = ? AND workspace_id = ?
                            RETURNING url
                            """)
                            .params(locked.id(), ctx.workspaceId())
                            .query(String.class)
                            .list());
                    attachmentsChanged = !detachedUrls.isEmpty();
                } else {
                    detachedUrls.addAll(jdbc.sql("""
                            DELETE FROM attachment
                            WHERE comment_id = ? AND workspace_id = ? AND NOT (id = ANY(?::uuid[]))
                            RETURNING url
                            """)
                            .params(locked.id(), ctx.workspaceId(), new SqlArrayValue("uuid", attachmentIds.toArray()))
                            .query(String.class)
                            .list());
                    int newlyLinked = jdbc.sql("""
                            UPDATE attachment
                            SET issue_id = :issue_id, comment_id = :comment_id
                            WHERE workspace_id = :workspace_id
                              AND id = ANY(:ids::uuid[])
                              AND comment_id IS NULL
                              AND chat_message_id IS NULL
                              AND uploader_type = :uploader_type
                              AND uploader_id = :uploader_id
                            """)
                            .param("issue_id", existing.issueId())
                            .param("comment_id", locked.id())
                            .param("workspace_id", ctx.workspaceId())
                            .param("ids", new SqlArrayValue("uuid", attachmentIds.toArray()))
                            .param("uploader_type", actor.type())
                            .param("uploader_id", actor.id())
                            .update();
                    long totalPresent = jdbc.sql("""
                            SELECT count(*) FROM attachment
                            WHERE comment_id = ? AND workspace_id = ? AND id = ANY(?::uuid[])
                            """)
                            .params(locked.id(), ctx.workspaceId(), new SqlArrayValue("uuid", attachmentIds.toArray()))
                            .query(Long.class)
                            .single();
                    if (totalPresent != attachmentIds.size()) {
                        throw IssueApiException.conflict("one or more attachments are no longer available");
                    }
                    attachmentsChanged = !detachedUrls.isEmpty() || newlyLinked > 0;
                }
            }

            boolean bumpRevision = contentChanged || attachmentsChanged;
            CommentRow updatedComment = jdbc.sql("""
                    UPDATE comment
                    SET content = :content,
                        source_task_id = :source_task_id,
                        suppressed_agent_ids = :suppressed_agent_ids,
                        revision = revision + CASE WHEN :bump THEN 1 ELSE 0 END,
                        updated_at = CASE WHEN :bump THEN now() ELSE updated_at END
                    WHERE id = :id AND workspace_id = :workspace_id
                    RETURNING *
                    """)
                    .param("content", newContent)
                    .param("source_task_id", updatedSourceTaskId, Types.OTHER)
                    .param(
                            "suppressed_agent_ids",
                            new SqlArrayValue("uuid", suppressAgentIds.toArray()),
                            Types.ARRAY)
                    .param("bump", bumpRevision)
                    .param("id", locked.id())
                    .param("workspace_id", ctx.workspaceId())
                    .query(projection::readCommentRow)
                    .single();

            long issueRev = 0L;
            String issueUpd = null;
            String issueAct = null;
            if (bumpRevision) {
                record Touch(long rev, String upd, String act) {}
                Touch t = jdbc.sql("""
                        UPDATE issue
                        SET revision = revision + 1,
                            updated_at = now(),
                            last_activity_at = GREATEST(COALESCE(last_activity_at, updated_at), now())
                        WHERE id = ? AND workspace_id = ?
                        RETURNING revision, updated_at, last_activity_at
                        """)
                        .params(existing.issueId(), ctx.workspaceId())
                        .query((rs, i) -> new Touch(
                                rs.getLong("revision"),
                                ReadContext.timestamp(rs.getTimestamp("updated_at")),
                                ReadContext.timestamp(rs.getTimestamp("last_activity_at"))))
                        .single();
                issueRev = t.rev();
                issueUpd = t.upd();
                issueAct = t.act();
            }

            List<CancelledTriggerTask> cancelled =
                    contentChanged ? cancelPendingTasksByTriggerCommentInTx(locked.id()) : List.of();

            return new EditTxResult(updatedComment, issueRev, issueUpd, issueAct, cancelled, detachedUrls);
        });

        deleteS3UrlsBestEffort(txRes.removedAttachmentUrls());
        broadcastCancelledTriggerTasks(ctx.workspaceId(), txRes.cancelledTasks());

        CommentView broadcastView = projection.projectComment(
                ctx.workspaceId(), txRes.updated(), request, txRes.issueRevision(), null, null);
        Map<String, Object> eventPayload = new LinkedHashMap<>();
        eventPayload.put("comment", broadcastView);
        if (txRes.issueRevision() > 0) {
            eventPayload.put("issue_revision", txRes.issueRevision());
            if (txRes.issueUpdatedAt() != null) {
                eventPayload.put("issue_updated_at", txRes.issueUpdatedAt());
            }
            if (txRes.issueLastActivityAt() != null) {
                eventPayload.put("issue_last_activity_at", txRes.issueLastActivityAt());
            }
        }
        actors.publishDomainEvent(new WorkspaceEvent(
                "comment:updated", ctx.workspaceId(), actor.type(), actor.id(), eventPayload, null));

        List<CommentTriggerOutcome> triggerOutcomes = null;
        if (contentChanged) {
            CommentRow parent = existing.parentId() == null
                    ? null
                    : projection.loadCommentInWorkspace(ctx.workspaceId(), existing.parentId());
            triggerOutcomes = triggers.dispatchForComment(
                    request,
                    ctx,
                    issue,
                    txRes.updated(),
                    parent,
                    actor,
                    suppressAgentIds,
                    List.of(),
                    false);
        }

        return projection.projectComment(
                ctx.workspaceId(), txRes.updated(), request, txRes.issueRevision(), triggerOutcomes, null);
    }

    // =========================================================================
    // 3. DELETE /api/comments/{commentId} & /keep-replies
    // =========================================================================

    void deleteComment(HttpServletRequest request, ReadContext ctx, String commentIdRaw) {
        UUID commentId = IssueJsonSupport.parseUuidOrBadRequest(commentIdRaw, "comment id");
        CommentRow existing = projection.loadCommentInWorkspace(ctx.workspaceId(), commentId);
        if (existing == null || existing.deletedAt() != null) {
            throw IssueApiException.notFound("comment not found");
        }
        IssueRow issue = projection.loadIssueById(ctx, existing.issueId());
        if (issue == null) {
            throw IssueApiException.notFound("comment not found");
        }

        Actor actor = actors.resolveActor(request, ctx);
        boolean isAuthor = existing.authorType().equals(actor.type()) && actor.id().equals(existing.authorId());
        if (!isAuthor && !actor.isAdminOrOwner()) {
            throw IssueApiException.forbidden("only comment author or admin can delete");
        }

        record DeleteTxResult(
                CommentRow tombstone,
                List<UUID> removedIds,
                List<String> attachmentUrls,
                List<CancelledTriggerTask> cancelledTasks,
                long issueRevision,
                String issueUpdatedAt,
                String issueLastActivityAt) {}

        DeleteTxResult result = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());

            CommentRow locked = jdbc.sql(LOCK_COMMENT_FOR_DELETE)
                    .param("id", commentId)
                    .param("workspace_id", ctx.workspaceId())
                    .query(projection::readCommentRow)
                    .optional()
                    .orElseThrow(() -> IssueApiException.notFound("comment not found"));

            Boolean inFlightSupplement = jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM task_supplement s
                        JOIN agent_task_queue t ON t.id = s.task_id
                        WHERE s.comment_id = ? AND s.workspace_id = ?
                          AND s.status = 'pending'
                          AND t.status IN ('queued', 'dispatched', 'running', 'waiting_local_directory')
                    )
                    """)
                    .params(locked.id(), ctx.workspaceId())
                    .query(Boolean.class)
                    .single();
            if (Boolean.TRUE.equals(inFlightSupplement)) {
                throw IssueApiException.conflict("additional message is still being delivered");
            }

            List<CancelledTriggerTask> cancelledTasks = cancelPendingTasksByTriggerCommentInTx(locked.id());

            Boolean hasReplies = jdbc.sql(COMMENT_HAS_REPLIES)
                    .param("id", locked.id())
                    .param("workspace_id", ctx.workspaceId())
                    .query(Boolean.class)
                    .single();

            List<String> attachmentUrls = new ArrayList<>();
            CommentRow tombstone = null;
            List<UUID> removedIds = new ArrayList<>();

            if (Boolean.TRUE.equals(hasReplies)) {
                tombstone = jdbc.sql(TOMBSTONE_COMMENT)
                        .param("id", locked.id())
                        .param("workspace_id", ctx.workspaceId())
                        .query(projection::readCommentRow)
                        .optional()
                        .orElseThrow(() -> IssueApiException.notFound("comment not found"));
                attachmentUrls.addAll(jdbc.sql("""
                        DELETE FROM attachment
                        WHERE comment_id = ? AND workspace_id = ?
                        RETURNING url
                        """)
                        .params(locked.id(), ctx.workspaceId())
                        .query(String.class)
                        .list());
                jdbc.sql("DELETE FROM comment_reaction WHERE comment_id = ? AND workspace_id = ?")
                        .params(locked.id(), ctx.workspaceId())
                        .update();
                jdbc.sql(DETACH_WAKEUPS_FROM_COMMENTS)
                        .param("workspace_id", ctx.workspaceId())
                        .param("comment_ids", new SqlArrayValue("uuid", new Object[] {locked.id()}))
                        .update();
            } else {
                attachmentUrls.addAll(jdbc.sql("""
                        DELETE FROM attachment
                        WHERE comment_id = ? AND workspace_id = ?
                        RETURNING url
                        """)
                        .params(locked.id(), ctx.workspaceId())
                        .query(String.class)
                        .list());
                jdbc.sql("DELETE FROM comment_reaction WHERE comment_id = ? AND workspace_id = ?")
                        .params(locked.id(), ctx.workspaceId())
                        .update();
                jdbc.sql("DELETE FROM task_supplement WHERE comment_id = ? AND workspace_id = ?")
                        .params(locked.id(), ctx.workspaceId())
                        .update();

                record DeletedNode(UUID id, UUID parentId) {}
                DeletedNode leaf = jdbc.sql(DELETE_LEAF_COMMENT)
                        .param("id", locked.id())
                        .param("workspace_id", ctx.workspaceId())
                        .query((rs, i) -> new DeletedNode(
                                rs.getObject("id", UUID.class),
                                rs.getObject("parent_id", UUID.class)))
                        .optional()
                        .orElseThrow(() -> IssueApiException.notFound("comment not found"));
                removedIds.add(leaf.id());

                UUID ancestorId = leaf.parentId();
                int guard = 0;
                while (ancestorId != null && guard++ < 256) {
                    DeletedNode pruned = jdbc.sql(DELETE_REPLYLESS_TOMBSTONE)
                            .param("id", ancestorId)
                            .param("workspace_id", ctx.workspaceId())
                            .query((rs, i) -> new DeletedNode(
                                    rs.getObject("id", UUID.class),
                                    rs.getObject("parent_id", UUID.class)))
                            .optional()
                            .orElse(null);
                    if (pruned == null) {
                        break;
                    }
                    removedIds.add(pruned.id());
                    ancestorId = pruned.parentId();
                }

                jdbc.sql(DETACH_WAKEUPS_FROM_COMMENTS)
                        .param("workspace_id", ctx.workspaceId())
                        .param("comment_ids", new SqlArrayValue("uuid", removedIds.toArray()))
                        .update();
                jdbc.sql("""
                        UPDATE agent_task_queue
                        SET trigger_comment_id = NULL
                        WHERE issue_id = ? AND trigger_comment_id = ANY(?::uuid[])
                        """)
                        .params(locked.issueId(), new SqlArrayValue("uuid", removedIds.toArray()))
                        .update();
            }

            record Touch(long rev, String upd, String act) {}
            Touch touch = jdbc.sql(TOUCH_ISSUE_FOR_COMMENT_DELETE)
                    .param("issue_id", locked.issueId())
                    .param("workspace_id", ctx.workspaceId())
                    .query((rs, i) -> new Touch(
                            rs.getLong("revision"),
                            ReadContext.timestamp(rs.getTimestamp("updated_at")),
                            ReadContext.timestamp(rs.getTimestamp("last_activity_at"))))
                    .optional()
                    .orElse(new Touch(0L, null, null));

            return new DeleteTxResult(
                    tombstone,
                    removedIds,
                    attachmentUrls,
                    cancelledTasks,
                    touch.rev(),
                    touch.upd(),
                    touch.act());
        });

        deleteS3UrlsBestEffort(result.attachmentUrls());
        broadcastCancelledTriggerTasks(ctx.workspaceId(), result.cancelledTasks());

        if (result.tombstone() != null) {
            CommentView tombView = projection.projectComment(
                    ctx.workspaceId(), result.tombstone(), request, result.issueRevision(), null, List.of());
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("comment", tombView);
            if (result.issueRevision() > 0) {
                payload.put("issue_revision", result.issueRevision());
                if (result.issueUpdatedAt() != null) payload.put("issue_updated_at", result.issueUpdatedAt());
                if (result.issueLastActivityAt() != null) {
                    payload.put("issue_last_activity_at", result.issueLastActivityAt());
                }
            }
            actors.publishDomainEvent(new WorkspaceEvent(
                    "comment:updated", ctx.workspaceId(), actor.type(), actor.id(), payload, null));
        }

        for (UUID removedId : result.removedIds()) {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("comment_id", removedId.toString());
            payload.put("issue_id", existing.issueId().toString());
            if (result.issueRevision() > 0) {
                payload.put("issue_revision", result.issueRevision());
                if (result.issueUpdatedAt() != null) payload.put("issue_updated_at", result.issueUpdatedAt());
                if (result.issueLastActivityAt() != null) {
                    payload.put("issue_last_activity_at", result.issueLastActivityAt());
                }
            }
            actors.publishDomainEvent(new WorkspaceEvent(
                    "comment:deleted", ctx.workspaceId(), actor.type(), actor.id(), payload, null));
        }
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    private record CancelledTriggerTask(UUID taskId, UUID agentId, UUID runtimeId, UUID issueId) {}

    private List<CancelledTriggerTask> cancelPendingTasksByTriggerCommentInTx(UUID commentId) {
        List<CancelledTriggerTask> cancelled = jdbc.sql("""
                UPDATE agent_task_queue
                SET status = 'cancelled',
                    completed_at = now(),
                    context = COALESCE(context, '{}'::jsonb)
                        || jsonb_build_object('comment_change_cancelled_task_id', id::text)
                WHERE status IN ('queued', 'deferred')
                  AND started_at IS NULL
                  AND (trigger_comment_id = :cid OR :cid = ANY(coalesced_comment_ids))
                RETURNING id, agent_id, runtime_id, issue_id
                """)
                .param("cid", commentId)
                .query((rs, i) -> new CancelledTriggerTask(
                        rs.getObject("id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("issue_id", UUID.class)))
                .list();
        if (!cancelled.isEmpty()) {
            Object[] ids = cancelled.stream().map(CancelledTriggerTask::taskId).toArray();
            jdbc.sql(SETTLE_TERMINAL_TASK_SUPPLEMENTS)
                    .param("task_ids", new SqlArrayValue("uuid", ids))
                    .update();
        }
        return cancelled;
    }

    private void broadcastCancelledTriggerTasks(UUID workspaceId, List<CancelledTriggerTask> cancelled) {
        if (cancelled == null || cancelled.isEmpty()) {
            return;
        }
        IssueActorSupport.runPostCommit(() -> {
            Set<UUID> agents = new LinkedHashSet<>();
            for (CancelledTriggerTask t : cancelled) {
                agents.add(t.agentId());
                actors.publishRealtimeOnly(new WorkspaceEvent(
                        "task:cancelled",
                        workspaceId,
                        "system",
                        null,
                        Map.of(
                                "task_id", t.taskId().toString(),
                                "agent_id", t.agentId().toString(),
                                "issue_id", t.issueId() == null ? "" : t.issueId().toString(),
                                "status", "cancelled"),
                        null));
                if (t.runtimeId() != null) {
                    wakeupBroadcaster.notifyTaskTerminal(t.runtimeId(), t.agentId(), t.taskId());
                }
            }
            for (UUID agentId : agents) {
                taskQueue.reconcileAgentStatus(agentId);
            }
        });
    }

    private void autoUnresolveThreadOnReply(
            HttpServletRequest request, ReadContext ctx, IssueRow issue, CommentRow rootComment, Actor actor) {
        List<CommentRow> cleared = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());
            return jdbc.sql("""
                    WITH RECURSIVE descendants AS (
                        SELECT c.id FROM comment c
                        WHERE c.id = :root_id AND c.issue_id = :issue_id AND c.workspace_id = :workspace_id
                        UNION ALL
                        SELECT child.id FROM comment child
                        JOIN descendants d ON child.parent_id = d.id
                        WHERE child.issue_id = :issue_id AND child.workspace_id = :workspace_id
                    )
                    UPDATE comment
                    SET resolved_at = NULL,
                        resolved_by_type = NULL,
                        resolved_by_id = NULL,
                        revision = revision + 1,
                        updated_at = now()
                    WHERE id IN (SELECT id FROM descendants)
                      AND resolved_at IS NOT NULL
                    RETURNING *
                    """)
                    .param("root_id", rootComment.id())
                    .param("issue_id", issue.id())
                    .param("workspace_id", ctx.workspaceId())
                    .query(projection::readCommentRow)
                    .list();
        });
        if (cleared != null) {
            for (CommentRow row : cleared) {
                CommentView view = projection.projectComment(ctx.workspaceId(), row, request, null, null, null);
                actors.publishDomainEvent(new WorkspaceEvent(
                        "comment:unresolved",
                        ctx.workspaceId(),
                        actor.type(),
                        actor.id(),
                        Map.of("comment", view),
                        null));
            }
        }
    }

    private CommentRow findThreadRoot(UUID workspaceId, UUID issueId, CommentRow start) {
        CommentRow cur = start;
        Set<UUID> seen = new LinkedHashSet<>();
        while (cur != null && seen.add(cur.id())) {
            if (cur.parentId() == null) {
                return cur;
            }
            CommentRow next = projection.loadCommentInWorkspace(workspaceId, cur.parentId());
            if (next == null || !issueId.equals(next.issueId())) {
                return cur;
            }
            cur = next;
        }
        return start;
    }

    private void lockAndValidateUnboundAttachmentsInTx(
            UUID workspaceId, Actor actor, UUID issueId, List<UUID> attachmentIds) {
        record AttCheck(UUID id, UUID issueId, UUID commentId, UUID chatMessageId, String uploaderType, UUID uploaderId) {}
        List<AttCheck> rows = jdbc.sql("""
                SELECT id, issue_id, comment_id, chat_message_id, uploader_type, uploader_id
                FROM attachment
                WHERE workspace_id = ? AND id = ANY(?::uuid[])
                ORDER BY id ASC
                FOR UPDATE
                """)
                .params(workspaceId, new SqlArrayValue("uuid", attachmentIds.toArray()))
                .query((rs, i) -> new AttCheck(
                        rs.getObject("id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("comment_id", UUID.class),
                        rs.getObject("chat_message_id", UUID.class),
                        rs.getString("uploader_type"),
                        rs.getObject("uploader_id", UUID.class)))
                .list();
        if (rows.size() != new LinkedHashSet<>(attachmentIds).size()) {
            throw IssueApiException.badRequest("one or more attachments not found");
        }
        for (AttCheck r : rows) {
            if (!actor.type().equals(r.uploaderType()) || !Objects.equals(actor.id(), r.uploaderId())) {
                throw IssueApiException.forbidden("cannot attach files uploaded by another user");
            }
            if (r.commentId() != null || r.chatMessageId() != null) {
                throw IssueApiException.conflict("attachment " + r.id() + " is already attached");
            }
            if (r.issueId() != null && !issueId.equals(r.issueId())) {
                throw IssueApiException.badRequest("attachment belongs to a different issue");
            }
        }
    }

    private void lockAndValidateEditableAttachmentsInTx(
            UUID workspaceId, Actor actor, UUID commentId, UUID issueId, List<UUID> attachmentIds) {
        record AttCheck(UUID id, UUID issueId, UUID commentId, UUID chatMessageId, String uploaderType, UUID uploaderId) {}
        List<AttCheck> rows = jdbc.sql("""
                SELECT id, issue_id, comment_id, chat_message_id, uploader_type, uploader_id
                FROM attachment
                WHERE workspace_id = ? AND id = ANY(?::uuid[])
                ORDER BY id ASC
                FOR UPDATE
                """)
                .params(workspaceId, new SqlArrayValue("uuid", attachmentIds.toArray()))
                .query((rs, i) -> new AttCheck(
                        rs.getObject("id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("comment_id", UUID.class),
                        rs.getObject("chat_message_id", UUID.class),
                        rs.getString("uploader_type"),
                        rs.getObject("uploader_id", UUID.class)))
                .list();
        if (rows.size() != new LinkedHashSet<>(attachmentIds).size()) {
            throw IssueApiException.conflict("one or more attachments are no longer available");
        }
        for (AttCheck r : rows) {
            if (commentId.equals(r.commentId())) {
                continue;
            }
            if (!actor.type().equals(r.uploaderType()) || !Objects.equals(actor.id(), r.uploaderId())) {
                throw IssueApiException.forbidden("cannot attach files uploaded by another user");
            }
            if (r.commentId() != null || r.chatMessageId() != null) {
                throw IssueApiException.conflict("attachment " + r.id() + " is no longer available");
            }
            if (r.issueId() != null && !issueId.equals(r.issueId())) {
                throw IssueApiException.badRequest("attachment belongs to a different issue");
            }
        }
    }

    private record ReceiptRow(UUID issueId, UUID commentId, byte[] fingerprint) {}

    private ReceiptRow loadIdempotencyReceipt(
            UUID workspaceId, String actorType, UUID actorId, String idempotencyKey) {
        return jdbc.sql(GET_IDEMPOTENCY_RECEIPT)
                .param("workspace_id", workspaceId)
                .param("actor_type", actorType)
                .param("actor_id", actorId)
                .param("idempotency_key", idempotencyKey)
                .query((rs, i) -> new ReceiptRow(
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("comment_id", UUID.class),
                        rs.getBytes("request_fingerprint")))
                .optional()
                .orElse(null);
    }

    private CreatedCommentResult checkExistingIdempotencyReceipt(
            HttpServletRequest request,
            ReadContext ctx,
            Actor actor,
            IssueRow issue,
            String idempotencyKey,
            byte[] fingerprint) {
        ReceiptRow existing = loadIdempotencyReceipt(ctx.workspaceId(), actor.type(), actor.id(), idempotencyKey);
        if (existing == null) {
            return null;
        }
        verifyReceiptMatches(existing, issue.id(), fingerprint);
        return buildIdempotencyReplayResponse(request, ctx, issue, existing.commentId());
    }

    private static void verifyReceiptMatches(ReceiptRow receipt, UUID issueId, byte[] fingerprint) {
        if (!issueId.equals(receipt.issueId())
                || receipt.fingerprint() == null
                || fingerprint == null
                || !MessageDigest.isEqual(fingerprint, receipt.fingerprint())) {
            throw IssueApiException.conflict(
                    "idempotency_key_conflict", "Idempotency-Key was already used with a different request payload");
        }
    }

    private CreatedCommentResult buildIdempotencyReplayResponse(
            HttpServletRequest request, ReadContext ctx, IssueRow issue, UUID commentId) {
        CommentRow row = projection.loadCommentInWorkspace(ctx.workspaceId(), commentId);
        if (row == null || row.deletedAt() != null) {
            throw IssueApiException.conflict(
                    "idempotency_comment_deleted", "comment created with this Idempotency-Key was subsequently deleted");
        }
        Long currentIssueRev = jdbc.sql("SELECT revision FROM issue WHERE id = ? AND workspace_id = ?")
                .params(issue.id(), ctx.workspaceId())
                .query(Long.class)
                .optional()
                .orElse(issue.revision());
        CommentView view = projection.projectComment(ctx.workspaceId(), row, request, currentIssueRev, null, null);
        return new CreatedCommentResult(200, view);
    }

    private static String extractIdempotencyKey(HttpServletRequest request) {
        if (request == null) {
            return null;
        }
        String raw = request.getHeader("Idempotency-Key");
        if (raw == null) {
            return null;
        }
        String trimmed = raw.strip();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.length() > IDEMPOTENCY_KEY_MAX_LEN) {
            throw IssueApiException.badRequest("Idempotency-Key must be at most 256 characters");
        }
        return trimmed;
    }

    private static byte[] computeIdempotencyFingerprint(
            UUID issueId, String content, String type, UUID parentId, List<UUID> attachmentIds) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(issueId.toString().getBytes(StandardCharsets.UTF_8));
            md.update((byte) 0);
            md.update(type.getBytes(StandardCharsets.UTF_8));
            md.update((byte) 0);
            md.update((parentId == null ? "" : parentId.toString()).getBytes(StandardCharsets.UTF_8));
            md.update((byte) 0);
            md.update(content.getBytes(StandardCharsets.UTF_8));
            md.update((byte) 0);
            for (UUID aid : attachmentIds) {
                md.update(aid.toString().getBytes(StandardCharsets.UTF_8));
                md.update((byte) ',');
            }
            return md.digest();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private void deleteS3UrlsBestEffort(List<String> urls) {
        if (urls == null || urls.isEmpty()) {
            return;
        }
        List<String> keys = new ArrayList<>();
        for (String url : urls) {
            if (url != null && !url.isBlank()) {
                String key = storage.keyFromUrl(url);
                if (key != null && !key.isBlank()) {
                    keys.add(key);
                }
            }
        }
        if (keys.isEmpty()) {
            return;
        }
        try {
            storage.deleteObjects(keys);
        } catch (IOException e) {
            LOG.warn("Best-effort S3 delete failed for {} attachment objects: {}", keys.size(), e.getMessage());
        }
    }

    private static List<UUID> parseUuidList(List<String> raw, String fieldName) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<UUID> out = new ArrayList<>(raw.size());
        Set<UUID> seen = new LinkedHashSet<>();
        for (String s : raw) {
            UUID id = IssueJsonSupport.parseUuidOrBadRequest(s, fieldName);
            if (seen.add(id)) {
                out.add(id);
            }
        }
        return out;
    }

    private static String sanitizeNullBytes(String s) {
        return s == null ? "" : s.replace("\u0000", "");
    }

    private static IssueApiException revisionConflict(String entity, UUID id, long expected, long actual) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", entity + " has been modified since revision " + expected);
        body.put("code", "revision_conflict");
        body.put("entity", entity);
        body.put("id", id.toString());
        body.put("expected_revision", expected);
        body.put("actual_revision", actual);
        return IssueApiException.conflict(body);
    }

    private static IssueApiException editConflict(String entity, UUID id) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", entity + " content has changed since edit started");
        body.put("code", "edit_conflict");
        body.put("entity", entity);
        body.put("id", id.toString());
        return IssueApiException.conflict(body);
    }
}
