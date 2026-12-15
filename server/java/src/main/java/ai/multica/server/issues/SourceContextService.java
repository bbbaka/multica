package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.cloud.EntitlementClient;
import ai.multica.server.cloud.GateDecision;
import ai.multica.server.cloud.GateName;
import ai.multica.server.issues.AttachmentProjection.AttachmentView;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueDomainProjection.CommentRow;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.issues.IssueDomainProjection.IssueView;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements comment sub-issue source context preview ({@code GET /api/comments/{commentId}/sub-issue-preview}),
 * manual & agent sub-issue creation ({@code POST /api/comments/{commentId}/sub-issues}), and failed/cancelled
 * source-context quick-create task retry ({@code POST /api/tasks/{taskId}/retry-source-context}).
 */
@Service
class SourceContextService {
    static final String CAPABILITY_SOURCE_CONTEXT_QUICK_CREATE = "source_context_quick_create_v1";
    private static final int MAX_COMMENTS = 256;
    private static final int MAX_TEXT_BYTES = 1 << 20;
    private static final int MAX_AGENT_SNAPSHOT_BYTES = 64 << 10;
    private static final int MAX_AGENT_INPUT_BYTES = 72 << 10;
    private static final int MAX_ATTACHMENTS = 100;
    private static final long MAX_ATTACHMENT_BYTES = 500L << 20;

    private static final SqlcQueries COMMENT_SQL = SqlcQueries.load("comment.sql");
    private static final SqlcQueries SOURCE_SQL = SqlcQueries.load("source_context.sql");

    private static final String LIST_COMMENT_THREAD_HISTORY = COMMENT_SQL.statement("ListCommentThreadHistory");
    private static final String RECORD_OBJECT_INTENT = SOURCE_SQL.statement("RecordSourceContextObjectIntent");
    private static final String CLEAR_OBJECT_INTENTS = SOURCE_SQL.statement("DeletePendingSourceContextObjectIntents");
    private static final String CREATE_CLONE = SqlcQueries.load("attachment.sql").statement("CreateSourceContextAttachment");
    private static final String CREATE_SOURCE_CONTEXT = SOURCE_SQL.statement("CreateIssueSourceContext");
    private static final String GET_PENDING_BY_TASK =
            SOURCE_SQL.statement("GetPendingIssueSourceContextByOriginTask");
    private static final String TRANSFER_PENDING_TASK =
            SOURCE_SQL.statement("TransferPendingIssueSourceContextTask");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final AttachmentProjection attachmentProjection;
    private final IssueWorkflowSupport workflows;
    private final IssueWakeupSupport wakeups;
    private final EntitlementClient entitlements;
    private final ObjectStorage storage;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final ApplicationEventPublisher events;

    SourceContextService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            AttachmentProjection attachmentProjection,
            IssueWorkflowSupport workflows,
            IssueWakeupSupport wakeups,
            EntitlementClient entitlements,
            ObjectStorage storage,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.actors = actors;
        this.projection = projection;
        this.attachmentProjection = attachmentProjection;
        this.workflows = workflows;
        this.wakeups = wakeups;
        this.entitlements = entitlements;
        this.storage = storage;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;
        this.events = events;
    }

    // =========================================================================
    // Snapshot & Preview DTOs
    // =========================================================================

    record SourceContextLimitUsage(
            int commentCount, int textBytes, int attachmentCount, long attachmentBytes) {}

    record SourceContextAttachment(
            String id,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String sourceAttachmentId,
            String ownerType,
            String ownerId,
            String filename,
            String contentType,
            long sizeBytes,
            String createdAt) {}

    record SourceContextAuthor(String type, String id, String name) {}

    record SourceContextIssueSnapshot(
            String id,
            String identifier,
            int number,
            String title,
            String description,
            String createdAt,
            String updatedAt,
            long revision,
            List<SourceContextAttachment> attachments) {}

    record SourceContextCommentSnapshot(
            String id,
            String parentId,
            String type,
            String content,
            SourceContextAuthor author,
            String createdAt,
            String updatedAt,
            long revision,
            List<SourceContextAttachment> attachments,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean deleted) {}

    record SourceContextSnapshot(
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) int version,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String capturedByUserId,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String capturedAt,
            SourceContextIssueSnapshot sourceIssue,
            List<SourceContextCommentSnapshot> commentThread,
            String anchorCommentId) {}

    record SourceContextPreviewResponse(
            SourceContextIssueSnapshot sourceIssue,
            List<SourceContextCommentSnapshot> commentThread,
            String anchorCommentId,
            String captureToken,
            SourceContextLimitUsage limits) {}

    record ManualSubIssueInput(
            String title,
            String description,
            String status,
            String priority,
            String assigneeType,
            String assigneeId,
            String projectId,
            String dueDate,
            String startDate,
            Boolean prAutoCompleteDisabled) {}

    record AgentSubIssueInput(
            String prompt,
            String agentId,
            String squadId,
            String priority,
            String dueDate,
            String projectId,
            List<String> attachmentIds) {}

    record CreateSubIssueRequest(
            String captureToken,
            String mode,
            ManualSubIssueInput issue,
            AgentSubIssueInput agent) {}

    record ManualSubIssueResponse(
            @JsonUnwrapped IssueView issue,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean prAutoCompleteDisabled) {}

    record QuickCreateTaskResponse(String taskId) {}

    record SubIssueCreationOutcome(int httpStatus, Object body) {}

    private record RawAttachmentRow(
            UUID id,
            UUID issueId,
            UUID commentId,
            String filename,
            String url,
            String contentType,
            long sizeBytes,
            String createdAt) {}

    private record BuiltSourceContext(
            IssueRow sourceIssue,
            CommentRow anchorComment,
            SourceContextSnapshot snapshot,
            String digest,
            String captureToken,
            SourceContextLimitUsage limits,
            List<RawAttachmentRow> attachmentRows) {}

    private record ClonedAttachment(
            UUID cloneId,
            RawAttachmentRow source,
            String storageKey,
            String uploadedUrl) {}

    // =========================================================================
    // 1. GET /api/comments/{commentId}/sub-issue-preview
    // =========================================================================

    SourceContextPreviewResponse previewSubIssue(ReadContext ctx, String commentIdRaw) {
        UUID commentId = IssueJsonSupport.parseUuidOrBadRequest(commentIdRaw, "comment id");
        BuiltSourceContext built = buildSourceContext(ctx, commentId);
        return new SourceContextPreviewResponse(
                built.snapshot().sourceIssue(),
                built.snapshot().commentThread(),
                built.snapshot().anchorCommentId(),
                built.captureToken(),
                built.limits());
    }

    // =========================================================================
    // 2. POST /api/comments/{commentId}/sub-issues
    // =========================================================================

    SubIssueCreationOutcome createSubIssue(
            HttpServletRequest request, ReadContext ctx, String commentIdRaw) {
        UUID commentId = IssueJsonSupport.parseUuidOrBadRequest(commentIdRaw, "comment id");
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type()) || actor.userId() == null) {
            throw IssueApiException.forbidden("only workspace members can create sub-issues from comments");
        }

        CreateSubIssueRequest body =
                IssueJsonSupport.readBody(request, 256 << 10, CreateSubIssueRequest.class);
        String token = body.captureToken() == null ? "" : body.captureToken().strip();
        if (token.isEmpty()) {
            throw IssueApiException.badRequest("invalid_request", "capture_token is required");
        }
        String mode = body.mode() == null ? "" : body.mode().strip();
        if (!"manual".equals(mode) && !"agent".equals(mode)) {
            throw IssueApiException.badRequest("invalid_request", "mode must be manual or agent");
        }
        if ("manual".equals(mode) && (body.issue() == null || body.agent() != null)) {
            throw IssueApiException.badRequest("invalid_request", "manual mode requires issue and forbids agent");
        }
        if ("agent".equals(mode) && (body.agent() == null || body.issue() != null)) {
            throw IssueApiException.badRequest("invalid_request", "agent mode requires agent and forbids issue");
        }

        BuiltSourceContext built = buildSourceContext(ctx, commentId);
        if (!built.captureToken().equals(token)) {
            throw IssueApiException.conflict(
                    "source_context_changed",
                    "the comment thread or issue changed since preview; refresh before creating");
        }

        PreparedAgentQuickCreate preparedAgent = null;
        if ("agent".equals(mode)) {
            preparedAgent = validateAgentSubIssueInput(request, ctx, built, body.agent());
        } else {
            validateManualSubIssuePreFlight(ctx, body.issue());
        }

        // Enforce workspace storage quota before cloning attachments.
        long copyBytes = built.limits().attachmentBytes();
        if (copyBytes > 0) {
            checkStorageQuota(ctx.workspaceId(), copyBytes);
        }

        UUID contextId = UuidV7.next();
        Instant capturedAt = Instant.now();
        List<ClonedAttachment> clones = cloneSourceAttachments(ctx.workspaceId(), contextId, built.attachmentRows());

        try {
            SourceContextSnapshot persistedSnapshot =
                    rewriteSnapshotWithClones(built.snapshot(), actor.userId(), capturedAt, clones);
            String snapshotJson = json.writeValueAsString(persistedSnapshot);

            if ("manual".equals(mode)) {
                IssueView createdView = persistManualSubIssue(
                        request,
                        ctx,
                        actor,
                        built,
                        contextId,
                        capturedAt,
                        snapshotJson,
                        clones,
                        body.issue());
                boolean disabled = Boolean.TRUE.equals(body.issue().prAutoCompleteDisabled());
                return new SubIssueCreationOutcome(201, new ManualSubIssueResponse(createdView, disabled));
            } else {
                UUID taskId = persistAgentQuickCreateSubIssue(
                        ctx,
                        actor.userId(),
                        built,
                        contextId,
                        capturedAt,
                        snapshotJson,
                        clones,
                        preparedAgent);
                return new SubIssueCreationOutcome(202, new QuickCreateTaskResponse(taskId.toString()));
            }
        } catch (RuntimeException | JsonProcessingException e) {
            cleanupUnpersistedClones(ctx.workspaceId(), contextId, clones);
            if (e instanceof IssueApiException apiEx) {
                throw apiEx;
            }
            throw IssueApiException.internal("failed to capture source context");
        }
    }

    // =========================================================================
    // 3. POST /api/tasks/{taskId}/retry-source-context
    // =========================================================================

    QuickCreateTaskResponse retrySourceContextQuickCreate(
            HttpServletRequest request, ReadContext ctx, String taskIdRaw) {
        UUID oldTaskId = IssueJsonSupport.parseUuidOrBadRequest(taskIdRaw, "task id");
        Actor actor = actors.resolveActor(request, ctx);
        if (!"member".equals(actor.type()) || actor.userId() == null) {
            throw IssueApiException.forbidden("only workspace members can retry source-context runs");
        }

        record OldTask(UUID id, UUID agentId, UUID runtimeId, UUID issueId, String status, String contextJson, UUID squadId, boolean isLeaderTask, int priority) {}
        OldTask oldTask = jdbc.sql("""
                SELECT id, agent_id, runtime_id, issue_id, status, context::text AS context,
                       squad_id, is_leader_task, priority
                FROM agent_task_queue
                WHERE id = ?
                """)
                .param(oldTaskId)
                .query((rs, i) -> new OldTask(
                        rs.getObject("id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("runtime_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getString("status"),
                        rs.getString("context"),
                        rs.getObject("squad_id", UUID.class),
                        rs.getBoolean("is_leader_task"),
                        rs.getInt("priority")))
                .optional()
                .orElseThrow(() -> IssueApiException.notFound("task not found"));

        if (oldTask.issueId() != null
                || (!"failed".equals(oldTask.status()) && !"cancelled".equals(oldTask.status()))) {
            throw IssueApiException.conflict("only failed or cancelled quick-create tasks can be retried");
        }
        if (!actors.canInvokeAgent(request, ctx, oldTask.agentId())) {
            throw IssueApiException.dispatchBlocked(
                    "invocation_not_allowed", "you do not have permission to invoke this agent");
        }

        UUID runtimeId = verifyAgentRuntimeSupportsSourceContext(ctx.workspaceId(), oldTask.agentId());

        UUID newTaskId = UuidV7.next();
        transactions.executeWithoutResult(tx -> {
            record PendingCtx(UUID id, UUID sourceIssueId) {}
            PendingCtx pending = jdbc.sql(GET_PENDING_BY_TASK)
                    .param("workspace_id", ctx.workspaceId())
                    .param("origin_task_id", oldTaskId)
                    .query((rs, i) -> new PendingCtx(
                            rs.getObject("id", UUID.class),
                            rs.getObject("source_issue_id", UUID.class)))
                    .optional()
                    .orElseThrow(() -> IssueApiException.conflict(
                            "source_context_retry_unavailable",
                            "no pending captured context remains for this task"));

            IssueRow sourceIssue = projection.loadIssueById(ctx, pending.sourceIssueId());
            if (sourceIssue == null) {
                throw IssueApiException.notFound("task not found");
            }

            jdbc.sql("""
                    INSERT INTO agent_task_queue (
                        id, agent_id, runtime_id, status, priority, context,
                        is_leader_task, squad_id, usage_squad_id,
                        initiator_user_id, originator_user_id, accountable_user_id,
                        originator_source, retry_of_task_id, trigger_evidence_kind, trigger_evidence_ref_id
                    ) VALUES (
                        :id, :agent_id, :runtime_id, 'queued', :priority, COALESCE(:context::jsonb, '{}'::jsonb),
                        :is_leader_task, :squad_id, :squad_id,
                        :user_id, :user_id, :user_id,
                        'direct_human', :old_task_id, 'issue_assignment', :source_issue_id
                    )
                    """)
                    .param("id", newTaskId)
                    .param("agent_id", oldTask.agentId())
                    .param("runtime_id", runtimeId)
                    .param("priority", oldTask.priority())
                    .param("context", oldTask.contextJson() == null ? "{}" : oldTask.contextJson())
                    .param("is_leader_task", oldTask.isLeaderTask())
                    .param("squad_id", oldTask.squadId(), Types.OTHER)
                    .param("user_id", actor.userId())
                    .param("old_task_id", oldTaskId)
                    .param("source_issue_id", pending.sourceIssueId())
                    .update();

            jdbc.sql(TRANSFER_PENDING_TASK)
                    .param("workspace_id", ctx.workspaceId())
                    .param("id", pending.id())
                    .param("old_task_id", oldTaskId)
                    .param("new_task_id", newTaskId)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .optional()
                    .orElseThrow(() -> IssueApiException.conflict(
                            "source_context_retry_unavailable", "failed to transfer pending source context"));
        });

        IssueActorSupport.runPostCommit(() -> {
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "task:queued",
                    ctx.workspaceId(),
                    "system",
                    null,
                    Map.of(
                            "task_id", newTaskId.toString(),
                            "agent_id", oldTask.agentId().toString(),
                            "issue_id", "",
                            "status", "queued"),
                    null));
            wakeupBroadcaster.notifyTaskAvailable(runtimeId, oldTask.agentId(), newTaskId);
        });

        return new QuickCreateTaskResponse(newTaskId.toString());
    }

    // =========================================================================
    // Internal Snapshot Building & Persistence
    // =========================================================================

    private BuiltSourceContext buildSourceContext(ReadContext ctx, UUID anchorCommentId) {
        CommentRow anchor = projection.loadCommentInWorkspace(ctx.workspaceId(), anchorCommentId);
        if (anchor == null) {
            throw IssueApiException.notFound("comment not found");
        }
        IssueRow sourceIssue = projection.loadIssueById(ctx, anchor.issueId());
        if (sourceIssue == null) {
            throw IssueApiException.notFound("comment not found");
        }
        if (anchor.deletedAt() != null) {
            throw IssueApiException.conflict("anchor_comment_deleted", "anchor comment deleted");
        }

        // Walk up to thread root with cycle guard.
        CommentRow root = anchor;
        List<UUID> visited = new ArrayList<>();
        visited.add(anchor.id());
        while (root.parentId() != null) {
            if (visited.contains(root.parentId()) || visited.size() > 256) {
                throw IssueApiException.conflict(
                        "source_context_invalid_path", "source context invalid comment thread");
            }
            visited.add(root.parentId());
            CommentRow next = projection.loadCommentInWorkspace(ctx.workspaceId(), root.parentId());
            if (next == null || !sourceIssue.id().equals(next.issueId())) {
                throw IssueApiException.conflict(
                        "source_context_invalid_path", "source context invalid comment thread");
            }
            root = next;
        }

        List<CommentRow> threadRows = jdbc.sql(LIST_COMMENT_THREAD_HISTORY)
                .param("root_id", root.id())
                .param("workspace_id", ctx.workspaceId())
                .param("issue_id", sourceIssue.id())
                .param("anchor_created_at", OffsetDateTime.ofInstant(anchor.createdAtRaw().toInstant(), ZoneOffset.UTC),
                        Types.TIMESTAMP_WITH_TIMEZONE)
                .param("anchor_id", anchor.id())
                .param("row_limit", MAX_COMMENTS + 1)
                .query(projection::readCommentRow)
                .list();

        if (threadRows.isEmpty()) {
            throw IssueApiException.conflict("source_context_invalid_path", "source context invalid comment thread");
        }

        List<RawAttachmentRow> allIssueAttachments = loadRawIssueAttachments(ctx.workspaceId(), sourceIssue.id());
        List<RawAttachmentRow> selectedAttachmentRows = new ArrayList<>();
        List<SourceContextAttachment> issueSnapAttachments = new ArrayList<>();
        Map<UUID, List<SourceContextAttachment>> commentSnapAttachments = new LinkedHashMap<>();

        Set<UUID> includedCommentIds = new LinkedHashSet<>();
        for (CommentRow cr : threadRows) {
            if (cr.deletedAt() == null) {
                includedCommentIds.add(cr.id());
            }
        }

        long totalAttachmentBytes = 0L;
        for (RawAttachmentRow att : allIssueAttachments) {
            if (att.commentId() == null) {
                selectedAttachmentRows.add(att);
                totalAttachmentBytes += att.sizeBytes();
                issueSnapAttachments.add(new SourceContextAttachment(
                        att.id().toString(),
                        "",
                        "issue",
                        sourceIssue.id().toString(),
                        att.filename(),
                        att.contentType(),
                        att.sizeBytes(),
                        att.createdAt()));
            } else if (includedCommentIds.contains(att.commentId())) {
                selectedAttachmentRows.add(att);
                totalAttachmentBytes += att.sizeBytes();
                commentSnapAttachments
                        .computeIfAbsent(att.commentId(), ignored -> new ArrayList<>())
                        .add(new SourceContextAttachment(
                                att.id().toString(),
                                "",
                                "comment",
                                att.commentId().toString(),
                                att.filename(),
                                att.contentType(),
                                att.sizeBytes(),
                                att.createdAt()));
            }
        }

        int textBytes = utf8Len(sourceIssue.title()) + utf8Len(sourceIssue.description());
        List<SourceContextCommentSnapshot> commentSnapshots = new ArrayList<>(threadRows.size());
        for (CommentRow c : threadRows) {
            boolean isDeleted = c.deletedAt() != null;
            String body = isDeleted ? "" : Objects.toString(c.content(), "");
            textBytes += utf8Len(body);
            String authorName = resolveAuthorName(ctx.workspaceId(), c.authorType(), c.authorId());
            commentSnapshots.add(new SourceContextCommentSnapshot(
                    c.id().toString(),
                    c.parentId() == null ? null : c.parentId().toString(),
                    c.type(),
                    body,
                    new SourceContextAuthor(
                            c.authorType(),
                            c.authorId() == null ? "" : c.authorId().toString(),
                            authorName),
                    c.createdAt(),
                    c.updatedAt(),
                    c.revision(),
                    isDeleted ? List.of() : commentSnapAttachments.getOrDefault(c.id(), List.of()),
                    isDeleted));
        }

        SourceContextLimitUsage limits = new SourceContextLimitUsage(
                threadRows.size(), textBytes, selectedAttachmentRows.size(), totalAttachmentBytes);

        if (limits.commentCount() > MAX_COMMENTS
                || limits.textBytes() > MAX_TEXT_BYTES
                || limits.attachmentCount() > MAX_ATTACHMENTS
                || limits.attachmentBytes() > MAX_ATTACHMENT_BYTES) {
            throw sourceContextTooLarge(limits);
        }

        String identifier = projection.issuePrefix(ctx.workspaceId()) + "-" + sourceIssue.number();
        SourceContextIssueSnapshot issueSnap = new SourceContextIssueSnapshot(
                sourceIssue.id().toString(),
                identifier,
                sourceIssue.number(),
                sourceIssue.title(),
                sourceIssue.description(),
                sourceIssue.createdAt(),
                sourceIssue.updatedAt(),
                sourceIssue.revision(),
                issueSnapAttachments);

        SourceContextSnapshot snapshot = new SourceContextSnapshot(
                0, "", "", issueSnap, commentSnapshots, anchor.id().toString());
        String digest = computeCanonicalDigest(snapshot);
        String token = "sha256:" + digest + ":" + sourceIssue.id();

        return new BuiltSourceContext(
                sourceIssue, anchor, snapshot, digest, token, limits, selectedAttachmentRows);
    }

    private String computeCanonicalDigest(SourceContextSnapshot snapshot) {
        SourceContextIssueSnapshot origIssue = snapshot.sourceIssue();
        SourceContextIssueSnapshot canonicalIssue = new SourceContextIssueSnapshot(
                origIssue.id(),
                origIssue.identifier(),
                origIssue.number(),
                origIssue.title(),
                origIssue.description(),
                origIssue.createdAt(),
                "",
                0L,
                origIssue.attachments());
        List<SourceContextCommentSnapshot> canonicalComments = snapshot.commentThread().stream()
                .map(c -> new SourceContextCommentSnapshot(
                        c.id(),
                        c.parentId(),
                        c.type(),
                        c.content(),
                        new SourceContextAuthor(c.author().type(), c.author().id(), ""),
                        c.createdAt(),
                        "",
                        0L,
                        c.attachments(),
                        c.deleted()))
                .toList();
        SourceContextSnapshot canonical = new SourceContextSnapshot(
                0, "", "", canonicalIssue, canonicalComments, snapshot.anchorCommentId());
        try {
            byte[] serialized = json.writeValueAsBytes(canonical);
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(serialized));
        } catch (JsonProcessingException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Failed to hash source context snapshot", e);
        }
    }

    private SourceContextSnapshot rewriteSnapshotWithClones(
            SourceContextSnapshot base, UUID capturedBy, Instant capturedAt, List<ClonedAttachment> clones) {
        Map<String, UUID> cloneBySourceId = new LinkedHashMap<>();
        for (ClonedAttachment c : clones) {
            cloneBySourceId.put(c.source().id().toString(), c.cloneId());
        }
        List<SourceContextAttachment> rewrittenIssueAtt = base.sourceIssue().attachments().stream()
                .map(a -> rewriteAttachment(a, cloneBySourceId))
                .toList();
        SourceContextIssueSnapshot issueSnap = new SourceContextIssueSnapshot(
                base.sourceIssue().id(),
                base.sourceIssue().identifier(),
                base.sourceIssue().number(),
                base.sourceIssue().title(),
                base.sourceIssue().description(),
                base.sourceIssue().createdAt(),
                base.sourceIssue().updatedAt(),
                base.sourceIssue().revision(),
                rewrittenIssueAtt);

        List<SourceContextCommentSnapshot> rewrittenComments = base.commentThread().stream()
                .map(c -> new SourceContextCommentSnapshot(
                        c.id(),
                        c.parentId(),
                        c.type(),
                        c.content(),
                        c.author(),
                        c.createdAt(),
                        c.updatedAt(),
                        c.revision(),
                        c.attachments().stream()
                                .map(a -> rewriteAttachment(a, cloneBySourceId))
                                .toList(),
                        c.deleted()))
                .toList();

        return new SourceContextSnapshot(
                1,
                capturedBy.toString(),
                capturedAt.toString(),
                issueSnap,
                rewrittenComments,
                base.anchorCommentId());
    }

    private static SourceContextAttachment rewriteAttachment(
            SourceContextAttachment orig, Map<String, UUID> cloneBySourceId) {
        UUID cloneId = cloneBySourceId.get(orig.id());
        if (cloneId == null) {
            return orig;
        }
        return new SourceContextAttachment(
                cloneId.toString(),
                orig.id(),
                orig.ownerType(),
                orig.ownerId(),
                orig.filename(),
                orig.contentType(),
                orig.sizeBytes(),
                orig.createdAt());
    }

    private List<ClonedAttachment> cloneSourceAttachments(
            UUID workspaceId, UUID contextId, List<RawAttachmentRow> rows) {
        if (rows.isEmpty()) {
            return List.of();
        }
        List<ClonedAttachment> clones = new ArrayList<>(rows.size());
        List<String> uploadedKeys = new ArrayList<>(rows.size());
        try {
            for (RawAttachmentRow row : rows) {
                String sourceKey = storage.keyFromUrl(row.url());
                byte[] bytes;
                try (InputStream in = storage.openStream(sourceKey)) {
                    bytes = in.readAllBytes();
                }
                UUID cloneId = UuidV7.next();
                String ext = fileExtension(row.filename());
                String cloneKey = "workspaces/" + workspaceId + "/source-context/" + cloneId + ext;
                jdbc.sql(RECORD_OBJECT_INTENT)
                        .param("storage_key", cloneKey)
                        .param("workspace_id", workspaceId)
                        .param("source_context_id", contextId)
                        .param("attachment_id", cloneId)
                        .param("object_url", storage.objectUrl(cloneKey))
                        .query((rs, i) -> rs.getString("storage_key"))
                        .single();
                String uploadedUrl = storage.upload(cloneKey, bytes, row.contentType(), row.filename());
                uploadedKeys.add(cloneKey);
                clones.add(new ClonedAttachment(cloneId, row, cloneKey, uploadedUrl));
            }
            return clones;
        } catch (Exception e) {
            if (!uploadedKeys.isEmpty()) {
                try {
                    storage.deleteObjects(uploadedKeys);
                } catch (IOException ignored) {
                    // Intent reconciler handles stragglers.
                }
            }
            throw IssueApiException.ofCode(
                    502, "source_context_attachment_copy_failed", "failed to copy source attachments");
        }
    }

    private void cleanupUnpersistedClones(
            UUID workspaceId, UUID contextId, List<ClonedAttachment> clones) {
        if (clones.isEmpty()) {
            return;
        }
        Boolean exists = jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM issue_source_context
                    WHERE workspace_id = ? AND id = ?
                )
                """)
                .params(workspaceId, contextId)
                .query(Boolean.class)
                .optional()
                .orElse(true);
        if (!Boolean.TRUE.equals(exists)) {
            List<String> keys = clones.stream().map(ClonedAttachment::storageKey).toList();
            try {
                storage.deleteObjects(keys);
            } catch (IOException ignored) {
                // Best-effort cleanup.
            }
        }
    }

    private void validateManualSubIssuePreFlight(ReadContext ctx, ManualSubIssueInput input) {
        String title = input.title() == null ? "" : input.title().replace("\u0000", "").strip();
        if (title.isEmpty()) {
            throw IssueApiException.badRequest("invalid_request", "title is required");
        }
        IssueApiException.checkMaxChars("title", title, IssueApiException.ISSUE_TITLE_MAX_CHARS);
        IssueApiException.checkMaxChars(
                "description", input.description(), IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);
        String priority = (input.priority() == null || input.priority().isBlank())
                ? "none"
                : input.priority().strip().toLowerCase(Locale.ROOT);
        if (!Set.of("urgent", "high", "medium", "low", "none").contains(priority)) {
            throw IssueApiException.badRequest("invalid_request", "invalid priority");
        }
        if (input.projectId() != null && !input.projectId().isBlank()) {
            UUID pid = IssueJsonSupport.parseUuidOrBadRequest(input.projectId(), "project_id");
            verifyProjectUsable(ctx, pid);
        }
        if (input.dueDate() != null && !input.dueDate().isBlank()) {
            parseIsoDate(input.dueDate(), "due_date");
        }
        if (input.startDate() != null && !input.startDate().isBlank()) {
            parseIsoDate(input.startDate(), "start_date");
        }
    }

    private IssueView persistManualSubIssue(
            HttpServletRequest request,
            ReadContext ctx,
            Actor actor,
            BuiltSourceContext built,
            UUID contextId,
            Instant capturedAt,
            String snapshotJson,
            List<ClonedAttachment> clones,
            ManualSubIssueInput input) {
        String title = input.title().replace("\u0000", "").strip();
        String description = input.description() == null ? null : input.description().replace("\u0000", "");
        String rawStatus = (input.status() == null || input.status().isBlank()) ? "todo" : input.status().strip();
        String statusKey = workflows.resolveActiveStatusOrThrow(ctx.workspaceId(), rawStatus).key();
        String priority = (input.priority() == null || input.priority().isBlank())
                ? "none"
                : input.priority().strip().toLowerCase(Locale.ROOT);

        UUID projectId = (input.projectId() != null && !input.projectId().isBlank())
                ? IssueJsonSupport.parseUuidOrBadRequest(input.projectId(), "project_id")
                : built.sourceIssue().projectId();
        if (projectId != null) {
            verifyProjectUsable(ctx, projectId);
        }

        String assigneeType =
                (input.assigneeType() == null || input.assigneeType().isBlank()) ? null : input.assigneeType().strip();
        UUID assigneeId = IssueJsonSupport.parseOptionalUuid(input.assigneeId(), "assignee_id");
        if ((assigneeType == null) != (assigneeId == null)) {
            throw IssueApiException.badRequest("invalid_request", "assignee_type and assignee_id must be paired");
        }
        if (assigneeType != null) {
            validateAssigneeExists(ctx.workspaceId(), assigneeType, assigneeId);
        }

        LocalDate startDate = parseIsoDate(input.startDate(), "start_date");
        LocalDate dueDate = parseIsoDate(input.dueDate(), "due_date");

        IssueRow created = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());
            workflows.assertCustomStatusStillActiveInTx(ctx.workspaceId(), statusKey);

            int issueNum = allocateNextIssueNumberInTx(ctx.workspaceId());
            UUID newIssueId = UuidV7.next();
            IssueRow inserted = jdbc.sql("""
                    INSERT INTO issue (
                        id, workspace_id, number, title, description, status, priority,
                        assignee_type, assignee_id, creator_type, creator_id,
                        parent_issue_id, project_id, position, start_date, due_date
                    ) VALUES (
                        :id, :workspace_id, :number, :title, :description, :status, :priority,
                        :assignee_type, :assignee_id, 'member', :creator_id,
                        :parent_issue_id, :project_id, 0, :start_date, :due_date
                    )
                    RETURNING *
                    """)
                    .param("id", newIssueId)
                    .param("workspace_id", ctx.workspaceId())
                    .param("number", issueNum)
                    .param("title", title)
                    .param("description", description, Types.VARCHAR)
                    .param("status", statusKey)
                    .param("priority", priority)
                    .param("assignee_type", assigneeType, Types.VARCHAR)
                    .param("assignee_id", assigneeId, Types.OTHER)
                    .param("creator_id", actor.userId())
                    .param("parent_issue_id", built.sourceIssue().id())
                    .param("project_id", projectId, Types.OTHER)
                    .param("start_date", startDate, Types.DATE)
                    .param("due_date", dueDate, Types.DATE)
                    .query(projection::readIssueRow)
                    .single();

            if (Boolean.TRUE.equals(input.prAutoCompleteDisabled())) {
                jdbc.sql("""
                        INSERT INTO issue_pr_automation (
                            issue_id, workspace_id, auto_complete_disabled, updated_by_type, updated_by_id
                        ) VALUES (?, ?, TRUE, 'member', ?)
                        ON CONFLICT (issue_id) DO UPDATE SET auto_complete_disabled = TRUE, updated_at = now()
                        """)
                        .params(inserted.id(), ctx.workspaceId(), actor.userId())
                        .update();
            }

            insertClonedAttachmentsInTx(ctx.workspaceId(), actor.userId(), contextId, clones);

            OffsetDateTime capturedOdt = OffsetDateTime.ofInstant(capturedAt, ZoneOffset.UTC);
            jdbc.sql(CREATE_SOURCE_CONTEXT)
                    .param("id", contextId)
                    .param("workspace_id", ctx.workspaceId())
                    .param("issue_id", inserted.id())
                    .param("origin_task_id", null, Types.OTHER)
                    .param("source_issue_id", built.sourceIssue().id())
                    .param("anchor_comment_id", built.anchorComment().id())
                    .param("captured_by_user_id", actor.userId())
                    .param("snapshot_version", (short) 1)
                    .param("snapshot", snapshotJson, Types.OTHER)
                    .param("capture_digest", built.digest())
                    .param("state", "attached")
                    .param("captured_at", capturedOdt, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("attached_at", capturedOdt, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();
            return inserted;
        });

        wakeups.processChildEventsPostCommit(ctx.workspaceId(), built.sourceIssue().id());

        List<AttachmentView> files = attachmentProjection.byIssue(ctx.workspaceId(), created.id(), request);
        IssueView view = projection.projectIssue(ctx, created, true, files, null);

        BusinessEvent.ISSUE_CREATED.record(events, "manual", "");
        actors.publishDomainEvent(new WorkspaceEvent(
                "issue:created",
                ctx.workspaceId(),
                actor.type(),
                actor.id(),
                Map.of("issue", projection.projectIssueUnfiltered(ctx.workspaceId(), created)),
                null));

        if (assigneeType != null && !"member".equals(assigneeType)) {
            UUID targetAgent = workflows.resolveAssigneeAgentId(ctx.workspaceId(), assigneeType, assigneeId);
            if (targetAgent != null && actors.canInvokeAgent(request, ctx, targetAgent)) {
                try {
                    taskQueue.enqueueIssueTask(IssueTaskEnqueueRequest.directAssign(
                            ctx.workspaceId(), created.id(), targetAgent, created.priority(), actor.userId()));
                } catch (Exception ignored) {
                    // Issue is already created; blocked dispatch does not fail creation.
                }
            }
        }
        return view;
    }

    private record PreparedAgentQuickCreate(
            UUID agentId,
            UUID squadId,
            UUID runtimeId,
            String prompt,
            String priority,
            String dueDate,
            UUID projectId,
            List<UUID> attachmentIds) {}

    private PreparedAgentQuickCreate validateAgentSubIssueInput(
            HttpServletRequest request,
            ReadContext ctx,
            BuiltSourceContext built,
            AgentSubIssueInput input) {
        String prompt = input.prompt() == null ? "" : input.prompt().strip();
        if (prompt.isEmpty()) {
            throw IssueApiException.badRequest("invalid_request", "prompt is required");
        }
        boolean hasAgent = input.agentId() != null && !input.agentId().isBlank();
        boolean hasSquad = input.squadId() != null && !input.squadId().isBlank();
        if (hasAgent == hasSquad) {
            throw IssueApiException.badRequest(
                    "invalid_request", "exactly one of agent_id or squad_id is required");
        }
        String priority = input.priority() == null ? "" : input.priority().strip().toLowerCase(Locale.ROOT);
        if (!priority.isEmpty() && !Set.of("urgent", "high", "medium", "low").contains(priority)) {
            throw IssueApiException.badRequest("invalid_request", "invalid priority");
        }
        UUID squadId = null;
        UUID agentId;
        if (hasSquad) {
            squadId = IssueJsonSupport.parseUuidOrBadRequest(input.squadId(), "squad_id");
            agentId = jdbc.sql("""
                    SELECT leader_id FROM squad
                    WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                    """)
                    .params(squadId, ctx.workspaceId())
                    .query(UUID.class)
                    .optional()
                    .orElseThrow(() -> IssueApiException.badRequest("invalid_request", "squad not found or archived"));
        } else {
            agentId = IssueJsonSupport.parseUuidOrBadRequest(input.agentId(), "agent_id");
        }
        if (!actors.canInvokeAgent(request, ctx, agentId)) {
            throw IssueApiException.dispatchBlocked(
                    "invocation_not_allowed", "you do not have permission to invoke this agent");
        }
        UUID runtimeId = verifyAgentRuntimeSupportsSourceContext(ctx.workspaceId(), agentId);

        String dueDate = input.dueDate() == null ? "" : input.dueDate().strip();
        if (!dueDate.isEmpty()) {
            parseIsoDate(dueDate, "due_date");
        }

        UUID projectId = null;
        if (input.projectId() != null && !input.projectId().isBlank()) {
            projectId = IssueJsonSupport.parseUuidOrBadRequest(input.projectId(), "project_id");
            verifyProjectUsable(ctx, projectId);
        }

        List<UUID> attachmentIds = new ArrayList<>();
        if (input.attachmentIds() != null) {
            for (String raw : input.attachmentIds()) {
                attachmentIds.add(IssueJsonSupport.parseUuidOrBadRequest(raw, "attachment_ids"));
            }
        }

        // Check projected agent snapshot byte budget before cloning any object.
        try {
            int projectedSnapshotBytes = json.writeValueAsBytes(built.snapshot()).length + 256;
            if (projectedSnapshotBytes > MAX_AGENT_SNAPSHOT_BYTES
                    || projectedSnapshotBytes + prompt.getBytes(StandardCharsets.UTF_8).length > MAX_AGENT_INPUT_BYTES) {
                throw sourceContextTooLarge(built.limits());
            }
        } catch (JsonProcessingException e) {
            throw IssueApiException.internal("failed to measure source context");
        }

        return new PreparedAgentQuickCreate(
                agentId, squadId, runtimeId, prompt, priority, dueDate, projectId, attachmentIds);
    }

    private UUID persistAgentQuickCreateSubIssue(
            ReadContext ctx,
            UUID userId,
            BuiltSourceContext built,
            UUID contextId,
            Instant capturedAt,
            String snapshotJson,
            List<ClonedAttachment> clones,
            PreparedAgentQuickCreate prepared) {
        UUID runtimeId = verifyAgentRuntimeSupportsSourceContext(ctx.workspaceId(), prepared.agentId());
        UUID taskId = UuidV7.next();

        ObjectNode taskContext = json.createObjectNode();
        taskContext.put("type", "quick_create");
        taskContext.put("workspace_id", ctx.workspaceId().toString());
        taskContext.put("prompt", prepared.prompt());
        taskContext.put("parent_issue_id", built.sourceIssue().id().toString());
        taskContext.put("source_context_id", contextId.toString());
        if (!prepared.priority().isEmpty()) {
            taskContext.put("priority", prepared.priority());
        }
        if (!prepared.dueDate().isEmpty()) {
            taskContext.put("due_date", prepared.dueDate());
        }
        if (prepared.projectId() != null) {
            taskContext.put("project_id", prepared.projectId().toString());
        }
        if (!prepared.attachmentIds().isEmpty()) {
            ArrayNode attArr = taskContext.putArray("attachment_ids");
            prepared.attachmentIds().forEach(id -> attArr.add(id.toString()));
        }

        int priorityInt = prepared.priority().isEmpty() ? 2 : TaskQueueService.priorityToInt(prepared.priority());

        transactions.executeWithoutResult(tx -> {
            insertClonedAttachmentsInTx(ctx.workspaceId(), userId, contextId, clones);

            jdbc.sql("""
                    INSERT INTO agent_task_queue (
                        id, agent_id, runtime_id, status, priority, context,
                        is_leader_task, squad_id, usage_squad_id,
                        initiator_user_id, originator_user_id, accountable_user_id,
                        originator_source, trigger_evidence_kind, trigger_evidence_ref_id
                    ) VALUES (
                        :id, :agent_id, :runtime_id, 'queued', :priority, :context::jsonb,
                        :is_leader_task, :squad_id, :squad_id,
                        :user_id, :user_id, :user_id,
                        'direct_human', 'issue_assignment', :source_issue_id
                    )
                    """)
                    .param("id", taskId)
                    .param("agent_id", prepared.agentId())
                    .param("runtime_id", runtimeId)
                    .param("priority", priorityInt)
                    .param("context", taskContext.toString())
                    .param("is_leader_task", prepared.squadId() != null)
                    .param("squad_id", prepared.squadId(), Types.OTHER)
                    .param("user_id", userId)
                    .param("source_issue_id", built.sourceIssue().id())
                    .update();

            OffsetDateTime capturedOdt = OffsetDateTime.ofInstant(capturedAt, ZoneOffset.UTC);
            jdbc.sql(CREATE_SOURCE_CONTEXT)
                    .param("id", contextId)
                    .param("workspace_id", ctx.workspaceId())
                    .param("issue_id", null, Types.OTHER)
                    .param("origin_task_id", taskId)
                    .param("source_issue_id", built.sourceIssue().id())
                    .param("anchor_comment_id", built.anchorComment().id())
                    .param("captured_by_user_id", userId)
                    .param("snapshot_version", (short) 1)
                    .param("snapshot", snapshotJson, Types.OTHER)
                    .param("capture_digest", built.digest())
                    .param("state", "pending")
                    .param("captured_at", capturedOdt, Types.TIMESTAMP_WITH_TIMEZONE)
                    .param("attached_at", null, Types.TIMESTAMP_WITH_TIMEZONE)
                    .query((rs, i) -> rs.getObject("id", UUID.class))
                    .single();
        });

        taskQueue.recordHumanDelegation(userId, null);
        IssueActorSupport.runPostCommit(() -> {
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "task:queued",
                    ctx.workspaceId(),
                    "system",
                    null,
                    Map.of(
                            "task_id", taskId.toString(),
                            "agent_id", prepared.agentId().toString(),
                            "issue_id", "",
                            "status", "queued"),
                    null));
            wakeupBroadcaster.notifyTaskAvailable(runtimeId, prepared.agentId(), taskId);
        });

        return taskId;
    }

    private void insertClonedAttachmentsInTx(
            UUID workspaceId, UUID userId, UUID contextId, List<ClonedAttachment> clones) {
        for (ClonedAttachment clone : clones) {
            jdbc.sql(CREATE_CLONE)
                    .param("id", clone.cloneId())
                    .param("workspace_id", workspaceId)
                    .param("source_context_id", contextId)
                    .param("uploader_type", "member")
                    .param("uploader_id", userId)
                    .param("filename", clone.source().filename())
                    .param("url", clone.uploadedUrl())
                    .param("content_type", clone.source().contentType())
                    .param("size_bytes", clone.source().sizeBytes())
                    .query((rs, i) -> rs.getObject("id", UUID.class)).single();
        }
        // The cleanup worker can claim stale uploads before this transaction starts.
        // Losing even one intent must roll back the entire capture and its owning issue or task.
        var cleared = jdbc.sql(CLEAR_OBJECT_INTENTS)
                .param("workspace_id", workspaceId)
                .param("source_context_id", contextId)
                .query(String.class).list();
        if (cleared.size() != clones.size()) {
            throw new IllegalStateException("Source context object intent ownership changed");
        }
    }

    int allocateNextIssueNumberInTx(UUID workspaceId) {
        int counter = jdbc.sql("""
                UPDATE workspace
                SET issue_counter = GREATEST(
                    issue_counter + 1,
                    COALESCE((SELECT MAX(number) FROM issue WHERE workspace_id = :ws), 0) + 1
                )
                WHERE id = :ws
                RETURNING issue_counter
                """)
                .param("ws", workspaceId)
                .query(Integer.class)
                .single();
        return counter;
    }

    private UUID verifyAgentRuntimeSupportsSourceContext(UUID workspaceId, UUID agentId) {
        record AgentRt(UUID runtimeId, boolean archived, String rtStatus, String rtMetadata) {}
        AgentRt row = jdbc.sql("""
                SELECT a.runtime_id, (a.archived_at IS NOT NULL) AS archived,
                       r.status AS rt_status, r.metadata::text AS rt_metadata
                FROM agent a
                LEFT JOIN agent_runtime r ON r.id = a.runtime_id
                WHERE a.id = ? AND a.workspace_id = ? AND a.kind = 'user'
                """)
                .params(agentId, workspaceId)
                .query((rs, i) -> new AgentRt(
                        rs.getObject("runtime_id", UUID.class),
                        rs.getBoolean("archived"),
                        rs.getString("rt_status"),
                        rs.getString("rt_metadata")))
                .optional()
                .orElseThrow(() -> IssueApiException.badRequest("invalid_request", "agent not found"));

        if (row.archived() || row.runtimeId() == null) {
            throw IssueApiException.dispatchBlocked("target_unavailable", "agent is unavailable");
        }
        if ("offline".equals(row.rtStatus())) {
            throw IssueApiException.dispatchBlocked("runtime_offline", "agent runtime is offline");
        }
        if (!"online".equals(row.rtStatus())) {
            throw IssueApiException.dispatchBlocked("runtime_unusable", "agent runtime is unavailable");
        }
        if (!runtimeHasCapability(row.rtMetadata(), CAPABILITY_SOURCE_CONTEXT_QUICK_CREATE)) {
            throw IssueApiException.unprocessable(
                    "source_context_quick_create_unsupported",
                    "selected agent runtime must be updated before using captured context");
        }
        return row.runtimeId();
    }

    private boolean runtimeHasCapability(String rawMetadata, String capability) {
        if (rawMetadata == null || rawMetadata.isBlank()) {
            return false;
        }
        try {
            JsonNode meta = json.readTree(rawMetadata);
            for (JsonNode cap : meta.path("capabilities")) {
                if (capability.equals(cap.asText())) {
                    return true;
                }
            }
        } catch (JsonProcessingException ignored) {
            return false;
        }
        return false;
    }

    private void checkStorageQuota(UUID workspaceId, long extraBytes) {
        GateDecision decision = entitlements.gate(workspaceId, GateName.STORAGE_BYTES);
        if (!decision.enforced() || decision.limit() == null) {
            return;
        }
        long used = jdbc.sql("""
                SELECT COALESCE(SUM(size_bytes), 0)::bigint
                FROM attachment
                WHERE workspace_id = ?
                """)
                .param(workspaceId)
                .query(Long.class)
                .single();
        if (used + extraBytes > decision.limit()) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("code", "storage_limit_reached");
            body.put("error", "Workspace storage limit reached");
            body.put("limit_bytes", decision.limit());
            body.put("used_bytes", used);
            throw new IssueApiException(402, body);
        }
    }

    private void verifyProjectUsable(ReadContext ctx, UUID projectId) {
        record Proj(boolean archived) {}
        Proj proj = jdbc.sql("SELECT (archived_at IS NOT NULL) AS archived FROM project WHERE id = ? AND workspace_id = ?")
                .params(projectId, ctx.workspaceId())
                .query((rs, i) -> new Proj(rs.getBoolean("archived")))
                .optional()
                .orElse(null);
        if (proj == null || !IssueDomainProjection.isProjectVisible(ctx, projectId)) {
            throw IssueApiException.badRequest("invalid_request", "project not found");
        }
        if (proj.archived()) {
            throw IssueApiException.conflict("project_archived", "project is archived");
        }
    }

    private void validateAssigneeExists(UUID workspaceId, String assigneeType, UUID assigneeId) {
        boolean valid = switch (assigneeType) {
            case "member" -> actors.isActiveNonGuestMember(workspaceId, assigneeId);
            case "agent" -> Boolean.TRUE.equals(jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM agent
                        WHERE id = ? AND workspace_id = ? AND kind = 'user' AND archived_at IS NULL
                    )
                    """)
                    .params(assigneeId, workspaceId)
                    .query(Boolean.class)
                    .single());
            case "squad" -> Boolean.TRUE.equals(jdbc.sql("""
                    SELECT EXISTS (
                        SELECT 1 FROM squad
                        WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                    )
                    """)
                    .params(assigneeId, workspaceId)
                    .query(Boolean.class)
                    .single());
            default -> throw IssueApiException.badRequest("invalid_request", "invalid assignee_type");
        };
        if (!valid) {
            throw IssueApiException.badRequest("invalid_request", "assignee not found in workspace");
        }
    }

    private List<RawAttachmentRow> loadRawIssueAttachments(UUID workspaceId, UUID issueId) {
        return jdbc.sql("""
                SELECT id, issue_id, comment_id, filename, url, content_type, size_bytes, created_at
                FROM attachment
                WHERE workspace_id = ? AND issue_id = ? AND source_context_id IS NULL
                ORDER BY created_at ASC, id ASC
                """)
                .params(workspaceId, issueId)
                .query((rs, i) -> {
                    Timestamp ts = rs.getTimestamp("created_at");
                    return new RawAttachmentRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("issue_id", UUID.class),
                            rs.getObject("comment_id", UUID.class),
                            rs.getString("filename"),
                            rs.getString("url"),
                            rs.getString("content_type"),
                            rs.getLong("size_bytes"),
                            ts == null ? "" : ts.toInstant().toString());
                })
                .list();
    }

    private String resolveAuthorName(UUID workspaceId, String authorType, UUID authorId) {
        if ("system".equals(authorType) || authorId == null) {
            return "System";
        }
        String name = actors.actorDisplayName(workspaceId, authorType, authorId);
        return name.isEmpty() ? authorType : name;
    }

    private static IssueApiException sourceContextTooLarge(SourceContextLimitUsage limits) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", "source_context_too_large");
        body.put("error", "source context too large");
        body.put("limits", limits);
        return IssueApiException.unprocessable(body);
    }

    private static LocalDate parseIsoDate(String raw, String field) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String s = raw.strip();
        if (s.length() >= 10 && s.contains("T")) {
            s = s.substring(0, 10);
        }
        try {
            return LocalDate.parse(s);
        } catch (Exception e) {
            throw IssueApiException.badRequest("invalid_request", "invalid " + field);
        }
    }

    private static String fileExtension(String filename) {
        if (filename == null) {
            return "";
        }
        int slash = Math.max(filename.lastIndexOf('/'), filename.lastIndexOf('\\'));
        int dot = filename.lastIndexOf('.');
        return (dot > slash && dot < filename.length() - 1) ? filename.substring(dot) : "";
    }

    private static int utf8Len(String s) {
        return s == null ? 0 : s.getBytes(StandardCharsets.UTF_8).length;
    }
}
