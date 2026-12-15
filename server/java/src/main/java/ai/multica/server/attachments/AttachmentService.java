package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.GoJson;
import ai.multica.server.UuidV7;
import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.CloudFrontCookies;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskAccess;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceAccess;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.storage.ContentDispositions;
import ai.multica.server.storage.ImageDimensions;
import ai.multica.server.storage.MimeSniffer;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.storage.ThumbnailService;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLDecoder;
import java.nio.channels.SeekableByteChannel;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.multipart.MultipartException;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;
import org.springframework.web.multipart.MultipartResolver;

/**
 * Core implementation of all 10 attachment, avatar, and file upload HTTP routes.
 */
@Service
public class AttachmentService {
    private static final Logger LOG = LoggerFactory.getLogger(AttachmentService.class);

    static final long MAX_UPLOAD_FILE_BYTES = 100L << 20;
    static final long MAX_UPLOAD_REQUEST_BYTES = MAX_UPLOAD_FILE_BYTES + (1L << 20);
    private static final int OWNER_LOCK_ATTEMPTS = 3;
    private static final UUID NO_PROJECT = new UUID(0L, 0L);
    private static final MediaType TEXT_PLAIN_UTF8 = new MediaType("text", "plain", UTF_8);
    private static final byte[] PLAIN_NOT_FOUND_BODY = "404 page not found\n".getBytes(UTF_8);

    private static final SqlcQueries ATTACHMENTS = SqlcQueries.load("attachment.sql");
    private static final SqlcQueries ISSUES = SqlcQueries.load("issue.sql");
    private static final SqlcQueries COMMENTS = SqlcQueries.load("comment.sql");
    private static final SqlcQueries PROJECT_MEMBERS = SqlcQueries.load("project_member.sql");
    private static final SqlcQueries CHATS = SqlcQueries.load("chat.sql");
    private static final SqlcQueries AGENTS = SqlcQueries.load("agent.sql");
    private static final SqlcQueries AGENT_TARGETS = SqlcQueries.load("agent_invocation_target.sql");
    private static final SqlcQueries REACTIONS = SqlcQueries.load("reaction.sql");

    private static final String CREATE_ATTACHMENT = ATTACHMENTS.statement(
            "CreateAttachment",
            "id",
            "workspace_id",
            "uploader_type",
            "uploader_id",
            "filename",
            "url",
            "content_type",
            "size_bytes");
    private static final String GET_ATTACHMENT = ATTACHMENTS.statement("GetAttachment", "id", "workspace_id");
    private static final String GET_ATTACHMENT_BY_ID_ONLY = ATTACHMENTS.statement("GetAttachmentByIDOnly", "id");
    private static final String LOCK_ATTACHMENT_ROW = ATTACHMENTS.statement("LockAttachmentRow", "id", "workspace_id");
    private static final String DELETE_ATTACHMENT = ATTACHMENTS.statement("DeleteAttachment", "id", "workspace_id");
    private static final String LIST_ATTACHMENTS_BY_COMMENT_IDS =
            ATTACHMENTS.statement("ListAttachmentsByCommentIDs", "comment_ids", "workspace_id");

    private static final String GET_ISSUE_IN_WORKSPACE = ISSUES.statement("GetIssueInWorkspace", "id", "workspace_id");
    private static final String LOCK_ISSUE_FOR_WRITE = ISSUES.statement("LockIssueForWrite", "id", "workspace_id");

    private static final String GET_COMMENT = COMMENTS.statement("GetComment", "id");
    private static final String GET_COMMENT_IN_WORKSPACE =
            COMMENTS.statement("GetCommentInWorkspace", "id", "workspace_id");
    private static final String LOCK_LIVE_COMMENT = COMMENTS.statement("LockLiveComment");

    private static final String GET_ISSUE_PROJECT_ID = PROJECT_MEMBERS.statement("GetIssueProjectID", "id");
    private static final String GET_COMMENT_ISSUE_PROJECT_ID =
            PROJECT_MEMBERS.statement("GetCommentIssueProjectID", "id");

    private static final String GET_CHAT_SESSION_IN_WORKSPACE =
            CHATS.statement("GetChatSessionInWorkspace", "id", "workspace_id");
    private static final String GET_PUBLIC_CHAT_SESSION_IN_WORKSPACE =
            CHATS.statement("GetPublicChatSessionInWorkspace", "id", "workspace_id");

    private static final String GET_AGENT = AGENTS.statement("GetAgent", "id");
    private static final String GET_AGENT_TASK_IN_WORKSPACE =
            AGENTS.statement("GetAgentTaskInWorkspace", "id", "workspace_id");
    private static final String LIST_AGENT_INVOCATION_TARGETS =
            AGENT_TARGETS.statement("ListAgentInvocationTargets", "agent_id");
    private static final String LIST_REACTIONS_BY_COMMENT_IDS =
            REACTIONS.statement("ListReactionsByCommentIDs", "comment_ids");

    private final JdbcClient jdbc;
    private final TransactionTemplate nestedTx;
    private final ObjectProvider<ObjectStorage> storageProvider;
    private final ObjectProvider<ThumbnailService> thumbnailProvider;
    private final ObjectProvider<MultipartResolver> multipartResolverProvider;
    private final CloudFrontCookies cfSigner;
    private final AvatarUrls avatarUrls;
    private final WorkspaceAccess workspaceAccess;
    private final TaskAccess taskAccess;
    private final AttachmentStorageQuota storageQuota;
    private final ApplicationEventPublisher events;
    private final ObjectMapper objectMapper;
    private final AttachmentCapability capability;
    private final AttachmentPreview textPreview;
    private final int maxPreviewSizeBytes;
    private final String previewCspHeader;
    private final String publicUrl;
    private final AttachmentDownloadMode.Mode configuredDownloadMode;
    private final Duration downloadUrlTtl;
    private final Clock clock;

    @Autowired
    public AttachmentService(
            JdbcClient jdbc,
            PlatformTransactionManager transactionManager,
            ObjectProvider<ObjectStorage> storageProvider,
            ObjectProvider<ThumbnailService> thumbnailProvider,
            ObjectProvider<MultipartResolver> multipartResolverProvider,
            CloudFrontCookies cfSigner,
            AvatarUrls avatarUrls,
            WorkspaceAccess workspaceAccess,
            TaskAccess taskAccess,
            AttachmentStorageQuota storageQuota,
            ApplicationEventPublisher events,
            ObjectMapper objectMapper,
            Environment env) {
        this(
                jdbc,
                transactionManager,
                storageProvider,
                thumbnailProvider,
                multipartResolverProvider,
                cfSigner,
                avatarUrls,
                workspaceAccess,
                taskAccess,
                storageQuota,
                events,
                objectMapper,
                env,
                Clock.systemUTC());
    }

    AttachmentService(
            JdbcClient jdbc,
            PlatformTransactionManager transactionManager,
            ObjectProvider<ObjectStorage> storageProvider,
            ObjectProvider<ThumbnailService> thumbnailProvider,
            ObjectProvider<MultipartResolver> multipartResolverProvider,
            CloudFrontCookies cfSigner,
            AvatarUrls avatarUrls,
            WorkspaceAccess workspaceAccess,
            TaskAccess taskAccess,
            AttachmentStorageQuota storageQuota,
            ApplicationEventPublisher events,
            ObjectMapper objectMapper,
            Environment env,
            Clock clock) {
        this.jdbc = jdbc;
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        this.nestedTx = tx;
        this.storageProvider = storageProvider;
        this.thumbnailProvider = thumbnailProvider;
        this.multipartResolverProvider = multipartResolverProvider;
        this.cfSigner = cfSigner;
        this.avatarUrls = avatarUrls;
        this.workspaceAccess = workspaceAccess;
        this.taskAccess = taskAccess;
        this.storageQuota = storageQuota;
        this.events = events;
        this.objectMapper = objectMapper;
        this.capability = new AttachmentCapability(env.getProperty("JWT_SECRET", ""));
        this.textPreview = AttachmentPreview.load();
        this.maxPreviewSizeBytes = AttachmentPreview.limit(env.getProperty("MULTICA_MAX_PREVIEW_SIZE", ""));
        this.previewCspHeader = AttachmentPreview.csp(env);
        this.publicUrl = env.getProperty("MULTICA_PUBLIC_URL", "").strip().replaceFirst("/+$", "");
        this.configuredDownloadMode =
                AttachmentDownloadMode.parseConfiguredMode(env.getProperty("ATTACHMENT_DOWNLOAD_MODE", ""));
        this.downloadUrlTtl = AttachmentDownloadMode.parseTtl(env.getProperty("ATTACHMENT_DOWNLOAD_URL_TTL", ""));
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    // --- Route 1: POST /api/upload-file ---

    public ResponseEntity<?> uploadFile(HttpServletRequest request) {
        ObjectStorage store = storage();
        if (store == null) {
            return codedError(403, "file_upload_not_configured", "file upload not configured");
        }
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        if (userId == null) {
            return error(401, "user not authenticated");
        }

        String rawWorkspaceId = resolveUploadWorkspaceId(request);
        if (patBoundToOtherWorkspace(request, rawWorkspaceId)) {
            return error(403, "token is bound to a different workspace");
        }

        ParsedMultipart parsed;
        try {
            parsed = parseUploadMultipart(request, !rawWorkspaceId.isEmpty());
        } catch (UploadReject reject) {
            return error(reject.status, reject.message);
        }

        byte[] data = parsed.data();
        String originalFilename = parsed.filename();
        String contentType = MimeSniffer.detectContentType(data, originalFilename);
        UUID attachmentId = UuidV7.next();
        String storedFilename = attachmentId + posixExt(originalFilename);
        String key = rawWorkspaceId.isEmpty()
                ? "users/" + userId + "/" + storedFilename
                : "workspaces/" + rawWorkspaceId + "/" + storedFilename;

        if (rawWorkspaceId.isEmpty()) {
            String link;
            try {
                link = store.upload(key, data, contentType, originalFilename);
            } catch (IOException e) {
                LOG.error("User file upload failed", e);
                return error(500, "upload failed");
            }
            return ResponseEntity.ok(
                    new AttachmentRecord.SimpleUploadResponse(attachmentId.toString(), link, originalFilename));
        }

        UUID workspaceId = ReadContext.parseId(rawWorkspaceId);
        if (workspaceId == null) {
            return error(403, "not a member of this workspace");
        }

        TaskActor taskActor = TaskActor.from(request);
        String memberRole;
        List<UUID> preloadedHidden = null;
        if (taskActor != null) {
            if (!workspaceId.equals(taskActor.workspaceId())) {
                return error(403, "not a member of this workspace");
            }
            try {
                TaskAccess.Scope scope = taskAccess.scope(taskActor);
                memberRole = scope.role();
                preloadedHidden = scope.hiddenProjectIds();
            } catch (TaskAccess.Denied e) {
                return error(403, "not a member of this workspace");
            }
        } else {
            memberRole = workspaceAccess.role(workspaceId, userId);
            if (memberRole == null) {
                return error(403, "not a member of this workspace");
            }
        }

        boolean isGuest = "guest".equals(memberRole);
        String uploaderType = taskActor != null ? "agent" : "member";
        UUID uploaderId = taskActor != null ? taskActor.agentId() : userId;
        UUID sourceTaskId = taskActor != null ? taskActor.taskId() : null;

        UUID boundIssueId = null;
        if (!parsed.issueId().isEmpty()) {
            UUID issueUuid = ReadContext.parseId(parsed.issueId());
            if (issueUuid == null) {
                return error(400, "invalid issue_id");
            }
            Optional<IssueProjectRow> issueRow;
            try {
                issueRow = jdbc.sql(GET_ISSUE_IN_WORKSPACE)
                        .param("id", issueUuid)
                        .param("workspace_id", workspaceId)
                        .query((rs, row) -> new IssueProjectRow(
                                rs.getObject("id", UUID.class), rs.getObject("project_id", UUID.class)))
                        .optional();
            } catch (DataAccessException e) {
                return error(403, "invalid issue_id");
            }
            if (issueRow.isEmpty()) {
                return error(403, "invalid issue_id");
            }
            List<UUID> hidden = resolveHiddenProjects(workspaceId, userId, isGuest, preloadedHidden);
            if (hidden == null) {
                return error(500, "failed to resolve project access");
            }
            preloadedHidden = hidden;
            if (!canSeeProject(hidden, issueRow.get().projectId())) {
                return error(403, "invalid issue_id");
            }
            // Guest uploads stay unbound drafts until CreateComment links them (MUL-9420).
            if (!"member".equals(uploaderType) || !isGuest) {
                boundIssueId = issueRow.get().id();
            }
        }

        UUID boundCommentId = null;
        if (!parsed.commentId().isEmpty()) {
            UUID commentUuid = ReadContext.parseId(parsed.commentId());
            if (commentUuid == null) {
                return error(400, "invalid comment_id");
            }
            Optional<CommentCheckRow> commentRow;
            try {
                commentRow = jdbc.sql(GET_COMMENT)
                        .param("id", commentUuid)
                        .query((rs, row) -> new CommentCheckRow(
                                rs.getObject("id", UUID.class),
                                rs.getObject("workspace_id", UUID.class),
                                rs.getObject("issue_id", UUID.class),
                                rs.getString("author_type"),
                                rs.getObject("author_id", UUID.class),
                                rs.getTimestamp("deleted_at")))
                        .optional();
            } catch (DataAccessException e) {
                return error(403, "invalid comment_id");
            }
            if (commentRow.isEmpty()
                    || !workspaceId.equals(commentRow.get().workspaceId())
                    || commentRow.get().deletedAt() != null) {
                return error(403, "invalid comment_id");
            }
            List<UUID> hidden = resolveHiddenProjects(workspaceId, userId, isGuest, preloadedHidden);
            if (hidden == null) {
                return error(500, "failed to resolve project access");
            }
            preloadedHidden = hidden;
            if (!hidden.isEmpty()) {
                try {
                    Optional<ProjectCell> projectCell = jdbc.sql(GET_ISSUE_PROJECT_ID)
                            .param("id", commentRow.get().issueId())
                            .query((rs, row) -> new ProjectCell(rs.getObject("project_id", UUID.class)))
                            .optional();
                    if (projectCell.isPresent() && !canSeeProject(hidden, projectCell.get().projectId())) {
                        return error(403, "invalid comment_id");
                    }
                } catch (DataAccessException e) {
                    return error(500, "failed to resolve project access");
                }
            }
            if ("member".equals(uploaderType)
                    && isGuest
                    && (!"member".equals(commentRow.get().authorType())
                            || !userId.equals(commentRow.get().authorId()))) {
                return error(403, "invalid comment_id");
            }
            boundCommentId = commentRow.get().id();
        }

        UUID boundChatSessionId = null;
        if (!parsed.chatSessionId().isEmpty()) {
            ResponseEntity<?> gateErr =
                    gatePublicChatSession(userId, workspaceId, taskActor, uploaderType, uploaderId, memberRole, parsed.chatSessionId());
            if (gateErr != null) {
                return gateErr;
            }
            boundChatSessionId = ReadContext.parseId(parsed.chatSessionId());
        }

        UUID boundTaskId = null;
        if (!parsed.taskId().isEmpty()) {
            if (taskActor == null) {
                return error(403, "task_id upload is only available from within an agent task");
            }
            UUID taskUuid = ReadContext.parseId(parsed.taskId());
            if (taskUuid == null) {
                return error(400, "invalid task_id");
            }
            if (!taskActor.taskId().toString().equalsIgnoreCase(parsed.taskId().strip())) {
                return error(403, "task_id must match the request's task token");
            }
            Optional<AgentTaskRow> taskRow;
            try {
                taskRow = jdbc.sql(GET_AGENT_TASK_IN_WORKSPACE)
                        .param("id", taskUuid)
                        .param("workspace_id", workspaceId)
                        .query((rs, row) -> new AgentTaskRow(
                                rs.getObject("id", UUID.class),
                                rs.getObject("agent_id", UUID.class),
                                rs.getObject("chat_session_id", UUID.class)))
                        .optional();
            } catch (DataAccessException e) {
                return error(403, "invalid task_id");
            }
            if (taskRow.isEmpty()) {
                return error(403, "invalid task_id");
            }
            if (!"agent".equals(uploaderType) || !uploaderId.equals(taskRow.get().agentId())) {
                return error(403, "task_id upload requires the task's own agent");
            }
            if (taskRow.get().chatSessionId() == null) {
                return error(400, "task_id upload requires a chat task");
            }
            boundTaskId = taskRow.get().id();
            boundChatSessionId = taskRow.get().chatSessionId();
        }

        AttachmentStorageQuota.AdmitResult quota = storageQuota.admit(workspaceId, data.length);
        if (!quota.admitted()) {
            return AttachmentStorageQuota.limitReachedResponse(quota, !isGuest);
        }

        Optional<ImageDimensions.Size> dims = ImageDimensions.dimensions(data);
        Integer width = dims.map(ImageDimensions.Size::width).orElse(null);
        Integer height = dims.map(ImageDimensions.Size::height).orElse(null);

        String link;
        try {
            link = store.upload(key, data, contentType, originalFilename);
        } catch (IOException e) {
            LOG.error("Workspace file upload failed", e);
            return error(500, "upload failed");
        }

        final UUID finalIssueId = boundIssueId;
        final UUID finalCommentId = boundCommentId;
        final UUID finalChatSessionId = boundChatSessionId;
        final UUID finalTaskId = boundTaskId;

        AttachmentRecord.CreateResult created;
        try {
            CreateTxOutcome txOutcome = nestedTx.execute(status -> {
                WakeupWrite.bind(jdbc, uploaderType, uploaderId, sourceTaskId);
                if (finalCommentId != null) {
                    var live = jdbc.sql(LOCK_LIVE_COMMENT)
                            .param("id", finalCommentId)
                            .param("workspace_id", workspaceId)
                            .query((rs, row) -> true)
                            .optional();
                    if (live.isEmpty()) {
                        status.setRollbackOnly();
                        return CreateTxOutcome.missingComment();
                    }
                }
                AttachmentRecord.CreateResult row = jdbc.sql(CREATE_ATTACHMENT)
                        .param("id", attachmentId)
                        .param("workspace_id", workspaceId)
                        .param("issue_id", finalIssueId)
                        .param("comment_id", finalCommentId)
                        .param("chat_session_id", finalChatSessionId)
                        .param("task_id", finalTaskId)
                        .param("source_context_id", null)
                        .param("uploader_type", uploaderType)
                        .param("uploader_id", uploaderId)
                        .param("filename", originalFilename)
                        .param("url", link)
                        .param("content_type", contentType)
                        .param("size_bytes", (long) data.length)
                        .param("width", width, Types.INTEGER)
                        .param("height", height, Types.INTEGER)
                        .query(AttachmentRecord.CreateResult::read)
                        .single();
                return CreateTxOutcome.saved(row);
            });
            if (txOutcome != null && txOutcome.commentMissing()) {
                deleteStoredObjectAndThumb(store, link);
                return error(403, "invalid comment_id");
            }
            created = txOutcome == null ? null : txOutcome.result();
        } catch (DataAccessException | TransactionException e) {
            if (finalChatSessionId != null && isForeignKeyViolation(e)) {
                deleteStoredObjectAndThumb(store, link);
                return error(404, "chat session not found");
            }
            LOG.error("Failed to create attachment record after storage upload", e);
            return ResponseEntity.ok(new AttachmentRecord.SimpleUploadResponse("", link, originalFilename));
        }

        if (created == null) {
            return ResponseEntity.ok(new AttachmentRecord.SimpleUploadResponse("", link, originalFilename));
        }

        AttachmentRecord att = created.attachment();
        prewarmThumbnail(store, att);
        if (created.issueRevision() > 0 && att.issueId() != null) {
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "issue_attachments:changed",
                            workspaceId,
                            uploaderType,
                            uploaderId,
                            Map.of("issue_id", att.issueId().toString(), "issue_revision", created.issueRevision()),
                            null));
        }
        if (created.commentRevision() > 0 && att.commentId() != null) {
            publishCommentUpdated(request, workspaceId, att.commentId(), uploaderType, uploaderId);
        }

        boolean stable = AttachmentDownloadMode.isStableUrlMode(request);
        return ResponseEntity.ok(toResponse(att, stable, clock.instant()));
    }

    // --- Route 2: GET /api/attachments/{id} ---

    public ResponseEntity<?> getAttachment(HttpServletRequest request, String rawId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "attachments", rawId, ctx -> {
            LoadedAttachment loaded = loadForWorkspace(ctx, rawId);
            if (loaded.error() != null) {
                return loaded.error();
            }
            return ResponseEntity.ok(signedMetadataResponse(loaded.attachment(), clock.instant()));
        });
    }

    // --- Route 3: DELETE /api/attachments/{id} ---

    public ResponseEntity<?> deleteAttachment(HttpServletRequest request, String rawId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "attachment-delete", rawId, ctx -> {
            LoadedAttachment loaded = loadForWorkspace(ctx, rawId);
            if (loaded.error() != null) {
                return loaded.error();
            }
            AttachmentRecord att = loaded.attachment();
            if (att.sourceContextId() != null) {
                return error(404, "attachment not found");
            }

            boolean isUploader = "member".equals(att.uploaderType()) && ctx.userId().equals(att.uploaderId());
            boolean isAdmin = "admin".equals(ctx.role()) || "owner".equals(ctx.role());
            if (!isUploader && !isAdmin) {
                return error(403, "not authorized to delete this attachment");
            }

            TaskActor taskActor = TaskActor.from(request);
            String wakeupActorType = taskActor != null ? "agent" : "member";
            UUID wakeupActorId = taskActor != null ? taskActor.agentId() : ctx.userId();
            UUID wakeupTaskId = taskActor != null ? taskActor.taskId() : null;

            AttachmentRecord current = att;
            AttachmentRecord deletedTarget = null;
            AttachmentRecord.DeleteResult deleteResult = null;
            try {
                for (int attempt = 0; attempt < OWNER_LOCK_ATTEMPTS; attempt++) {
                    AttachmentRecord snapshot = current;
                    DeleteAttemptOutcome outcome = nestedTx.execute(status -> {
                        WakeupWrite.bind(jdbc, wakeupActorType, wakeupActorId, wakeupTaskId);
                        if (snapshot.issueId() != null) {
                            jdbc.sql(LOCK_ISSUE_FOR_WRITE)
                                    .param("id", snapshot.issueId())
                                    .param("workspace_id", snapshot.workspaceId())
                                    .query(UUID.class)
                                    .optional();
                        }
                        if (snapshot.commentId() != null) {
                            var live = jdbc.sql(LOCK_LIVE_COMMENT)
                                    .param("id", snapshot.commentId())
                                    .param("workspace_id", snapshot.workspaceId())
                                    .query((rs, row) -> true)
                                    .optional();
                            if (live.isEmpty()) {
                                status.setRollbackOnly();
                                return DeleteAttemptOutcome.notFound();
                            }
                        }
                        Optional<AttachmentRecord> freshOpt =
                                (snapshot.issueId() != null || snapshot.commentId() != null)
                                        ? jdbc.sql(GET_ATTACHMENT)
                                                .param("id", snapshot.id())
                                                .param("workspace_id", snapshot.workspaceId())
                                                .query(AttachmentRecord::read)
                                                .optional()
                                        : jdbc.sql(LOCK_ATTACHMENT_ROW)
                                                .param("id", snapshot.id())
                                                .param("workspace_id", snapshot.workspaceId())
                                                .query(AttachmentRecord::read)
                                                .optional();
                        if (freshOpt.isEmpty()) {
                            status.setRollbackOnly();
                            return DeleteAttemptOutcome.notFound();
                        }
                        AttachmentRecord fresh = freshOpt.get();
                        if (!Objects.equals(fresh.issueId(), snapshot.issueId())
                                || !Objects.equals(fresh.commentId(), snapshot.commentId())) {
                            status.setRollbackOnly();
                            return DeleteAttemptOutcome.ownerChanged(fresh);
                        }
                        AttachmentRecord.DeleteResult res = jdbc.sql(DELETE_ATTACHMENT)
                                .param("id", snapshot.id())
                                .param("workspace_id", snapshot.workspaceId())
                                .query(AttachmentRecord.DeleteResult::read)
                                .single();
                        return DeleteAttemptOutcome.deleted(fresh, res);
                    });

                    if (outcome == null || outcome.kind() == DeleteOutcomeKind.NOT_FOUND) {
                        return error(404, "attachment not found");
                    }
                    if (outcome.kind() == DeleteOutcomeKind.DELETED) {
                        deletedTarget = outcome.fresh();
                        deleteResult = outcome.result();
                        break;
                    }
                    if (attempt + 1 >= OWNER_LOCK_ATTEMPTS) {
                        return error(500, "failed to delete attachment");
                    }
                    current = outcome.fresh();
                }
            } catch (DataAccessException | TransactionException e) {
                LOG.error("Failed to delete attachment {}", att.id(), e);
                return error(500, "failed to delete attachment");
            }

            if (deleteResult == null || deletedTarget == null) {
                return error(500, "failed to delete attachment");
            }

            if (deleteResult.changed() && deletedTarget.issueId() != null) {
                WorkspaceEvent.publish(
                        events,
                        new WorkspaceEvent(
                                "issue_attachments:changed",
                                ctx.workspaceId(),
                                "member",
                                ctx.userId(),
                                Map.of(
                                        "issue_id",
                                        deletedTarget.issueId().toString(),
                                        "issue_revision",
                                        deleteResult.issueRevision()),
                                null));
            }
            if (deleteResult.changed() && deletedTarget.commentId() != null) {
                publishCommentUpdated(request, ctx.workspaceId(), deletedTarget.commentId(), "member", ctx.userId());
            }

            deleteStoredObjectAndThumb(storage(), deletedTarget.url());
            return ResponseEntity.noContent().build();
        });
    }

    // --- Route 4: GET /api/attachments/{id}/download ---

    public void downloadAttachment(HttpServletRequest request, HttpServletResponse response, String rawId)
            throws IOException {
        LoadedAttachment loaded = loadForDownload(request, rawId);
        if (loaded.error() != null) {
            writeResponseEntity(response, loaded.error());
            return;
        }
        ObjectStorage store = storage();
        if (store == null) {
            writeJsonCodedError(response, 403, "storage_not_configured", "storage not configured");
            return;
        }
        AttachmentRecord att = loaded.attachment();
        String key = store.keyFromUrl(att.url());
        switch (resolveDownloadMode(store, att.url())) {
            case CLOUDFRONT -> {
                if (!cfSigner.enabled()) {
                    writeJsonError(response, 500, "cloudfront attachment downloads are not configured");
                    return;
                }
                String signed = cfSigner.signedUrlWithContentDisposition(
                        att.url(),
                        ContentDispositions.attachmentContentDisposition(att.filename()),
                        clock.instant().plus(downloadUrlTtl));
                if (signed == null) {
                    writeJsonError(response, 500, "cloudfront attachment downloads are not configured");
                    return;
                }
                response.setHeader("Content-Security-Policy", previewCspHeader);
                sendRedirectFound(response, signed);
            }
            case PRESIGN -> {
                if (!store.supportsPresign()) {
                    writeJsonError(response, 500, "attachment storage does not support presigned downloads");
                    return;
                }
                String signedUrl;
                try {
                    signedUrl = store.presignGet(
                            key, downloadUrlTtl, ContentDispositions.attachmentContentDisposition(att.filename()));
                } catch (IOException e) {
                    LOG.error("Failed to presign attachment download for id {} key {}", att.id(), key, e);
                    writeJsonError(response, 502, "failed to create download URL");
                    return;
                }
                response.setHeader("Content-Security-Policy", previewCspHeader);
                sendRedirectFound(response, signedUrl);
            }
            case PROXY -> proxyAttachmentDownload(request, response, store, att, key, false);
            default -> writeJsonError(response, 500, "invalid attachment download mode");
        }
    }

    // --- Route 5: GET /api/attachments/{id}/signed-download ---

    public void downloadWithCapability(HttpServletRequest request, HttpServletResponse response, String rawId)
            throws IOException {
        boolean forceAttachment = "1".equals(request.getParameter("dl"));
        String exp = request.getParameter("exp");
        String sig = request.getParameter("sig");
        if (!capability.verify(rawId, exp, sig, forceAttachment, clock.instant())) {
            writeJsonError(response, 403, "invalid or expired download link");
            return;
        }

        UUID attId = ReadContext.parseId(rawId);
        if (attId == null) {
            writeJsonError(response, 400, "invalid attachment id");
            return;
        }
        Optional<AttachmentRecord> attOpt;
        try {
            attOpt = jdbc.sql(GET_ATTACHMENT_BY_ID_ONLY)
                    .param("id", attId)
                    .query(AttachmentRecord::read)
                    .optional();
        } catch (DataAccessException e) {
            writeJsonError(response, 404, "attachment not found");
            return;
        }
        if (attOpt.isEmpty()) {
            writeJsonError(response, 404, "attachment not found");
            return;
        }
        ObjectStorage store = storage();
        if (store == null) {
            writeJsonCodedError(response, 403, "storage_not_configured", "storage not configured");
            return;
        }

        response.setHeader("Content-Security-Policy", previewCspHeader);
        response.setHeader("Referrer-Policy", "no-referrer");
        AttachmentRecord att = attOpt.get();
        proxyAttachmentDownload(request, response, store, att, store.keyFromUrl(att.url()), forceAttachment);
    }

    // --- Route 6: GET /api/attachments/{id}/download-metadata ---

    public ResponseEntity<?> getDownloadMetadata(HttpServletRequest request, String rawId) {
        LoadedAttachment loaded = loadForDownload(request, rawId);
        if (loaded.error() != null) {
            return loaded.error();
        }
        return ResponseEntity.ok(signedMetadataResponse(loaded.attachment(), clock.instant()));
    }

    // --- Route 7: GET /api/attachments/{id}/content ---

    public ResponseEntity<?> getAttachmentContent(HttpServletRequest request, String rawId) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "attachment-content", rawId, ctx -> {
            LoadedAttachment loaded = loadForWorkspace(ctx, rawId);
            if (loaded.error() != null) {
                return loaded.error();
            }
            AttachmentRecord att = loaded.attachment();
            if (!textPreview.allows(att.contentType(), att.filename())) {
                return error(415, "preview not supported for this file type");
            }
            ObjectStorage store = storage();
            if (store == null) {
                return codedError(403, "storage_not_configured", "storage not configured");
            }
            if (att.sizeBytes() > maxPreviewSizeBytes) {
                return error(413, "file too large for inline preview");
            }
            String key = store.keyFromUrl(att.url());
            InputStream stream;
            try {
                stream = store.openStream(key);
            } catch (IOException e) {
                LOG.error("Failed to open attachment {} for text preview (key={})", att.id(), key, e);
                return error(404, "attachment object not found");
            }
            byte[] body;
            try (stream) {
                body = stream.readNBytes(maxPreviewSizeBytes + 1);
            } catch (IOException e) {
                LOG.error("Failed to read attachment {} body for text preview", att.id(), e);
                return error(502, "failed to read attachment body");
            }
            if (body.length > maxPreviewSizeBytes) {
                return error(413, "file too large for inline preview");
            }
            return ResponseEntity.ok()
                    .contentType(TEXT_PLAIN_UTF8)
                    .contentLength(body.length)
                    .header("X-Original-Content-Type", att.contentType() == null ? "" : att.contentType())
                    .header(HttpHeaders.CACHE_CONTROL, "no-store")
                    .header("X-Content-Type-Options", "nosniff")
                    .header("Content-Security-Policy", previewCspHeader)
                    .body(body);
        });
    }

    // --- Route 8: GET /api/attachments/{id}/original ---

    public void getAttachmentOriginal(HttpServletRequest request, HttpServletResponse response, String rawId)
            throws IOException {
        LoadedAttachment loaded = loadForDownload(request, rawId);
        if (loaded.error() != null) {
            writeResponseEntity(response, loaded.error());
            return;
        }
        ObjectStorage store = storage();
        if (store == null) {
            writeJsonCodedError(response, 403, "storage_not_configured", "storage not configured");
            return;
        }
        AttachmentRecord att = loaded.attachment();
        if (!hasThumbnail(store, att)) {
            writeJsonError(response, 404, "original not available");
            return;
        }
        proxyAttachmentDownload(request, response, store, att, store.keyFromUrl(att.url()), false);
    }

    // --- Route 9: GET /api/attachments/{id}/thumbnail ---

    public void getAttachmentThumbnail(HttpServletRequest request, HttpServletResponse response, String rawId)
            throws IOException {
        LoadedAttachment loaded = loadForDownload(request, rawId);
        if (loaded.error() != null) {
            writeResponseEntity(response, loaded.error());
            return;
        }
        ObjectStorage store = storage();
        ThumbnailService thumbs = thumbnailService();
        if (store == null || thumbs == null) {
            writeJsonCodedError(response, 403, "storage_not_configured", "storage not configured");
            return;
        }
        AttachmentRecord att = loaded.attachment();
        if (!hasThumbnail(store, att)) {
            writeJsonError(response, 404, "thumbnail not available");
            return;
        }
        String objectKey = store.keyFromUrl(att.url());
        ThumbnailService.Thumbnail thumb;
        try {
            thumb = thumbs.getOrCreate(objectKey);
        } catch (ThumbnailService.ThumbnailUnavailableException e) {
            writeJsonError(response, 404, "thumbnail not available");
            return;
        } catch (IOException e) {
            LOG.warn("Failed to build attachment thumbnail for {}", att.id(), e);
            writeJsonError(response, 502, "failed to build thumbnail");
            return;
        }

        response.setStatus(200);
        response.setContentType(thumb.contentType());
        response.setContentLength(thumb.data().length);
        response.setHeader(HttpHeaders.CACHE_CONTROL, ThumbnailService.CACHE_CONTROL);
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.setHeader("Content-Security-Policy", previewCspHeader);
        response.getOutputStream().write(thumb.data());
    }

    // --- Route 10: GET /api/avatars/{sig}/{*key} ---

    public void serveAvatar(HttpServletRequest request, HttpServletResponse response, String fallbackSig, String fallbackKey)
            throws IOException {
        ObjectStorage store = storage();
        if (store == null) {
            writePlainNotFound(response);
            return;
        }

        AvatarPath parsedPath = extractAvatarPath(request, fallbackSig, fallbackKey);
        if (parsedPath == null || parsedPath.key().isEmpty()) {
            writePlainNotFound(response);
            return;
        }
        String sig = parsedPath.sig();
        String key = parsedPath.key();

        String contentType = AvatarUrls.contentType(key);
        if (contentType == null || !avatarUrls.verifySignature(key, sig) || !avatarUrls.isPublishable(key)) {
            writePlainNotFound(response);
            return;
        }

        String objectUrl = store.objectUrl(key);
        response.setHeader("Content-Security-Policy", previewCspHeader);

        switch (resolveDownloadMode(store, objectUrl)) {
            case CLOUDFRONT -> {
                if (!cfSigner.enabled()) {
                    writeJsonError(response, 500, "cloudfront avatar downloads are not configured");
                    return;
                }
                String signed = cfSigner.signedUrl(objectUrl, clock.instant().plus(downloadUrlTtl));
                if (signed == null) {
                    writeJsonError(response, 500, "cloudfront avatar downloads are not configured");
                    return;
                }
                int maxAge = AttachmentDownloadMode.avatarRedirectMaxAge(downloadUrlTtl);
                response.setHeader(HttpHeaders.CACHE_CONTROL, AttachmentDownloadMode.avatarCacheControl(maxAge));
                sendRedirectFound(response, signed);
            }
            case PRESIGN -> {
                if (!store.supportsPresign()) {
                    writeJsonError(response, 500, "avatar storage does not support presigned downloads");
                    return;
                }
                String signedUrl;
                try {
                    signedUrl = store.presignGet(key, downloadUrlTtl, "");
                } catch (IOException e) {
                    LOG.error("Failed to presign avatar for key {}", key, e);
                    writeJsonError(response, 502, "failed to create avatar URL");
                    return;
                }
                int maxAge = AttachmentDownloadMode.avatarRedirectMaxAge(downloadUrlTtl);
                response.setHeader(HttpHeaders.CACHE_CONTROL, AttachmentDownloadMode.avatarCacheControl(maxAge));
                sendRedirectFound(response, signedUrl);
            }
            case PROXY -> {
                InputStream stream;
                try {
                    stream = store.openStream(key);
                } catch (IOException e) {
                    writePlainNotFound(response);
                    return;
                }
                try (stream) {
                    response.setStatus(200);
                    response.setContentType(contentType);
                    response.setHeader("Content-Disposition", "inline");
                    response.setHeader("X-Content-Type-Options", "nosniff");
                    response.setHeader(
                            HttpHeaders.CACHE_CONTROL,
                            AttachmentDownloadMode.avatarCacheControl(AttachmentDownloadMode.AVATAR_PROXY_MAX_AGE));
                    stream.transferTo(response.getOutputStream());
                }
            }
            default -> writeJsonError(response, 500, "invalid attachment download mode");
        }
    }

    // --- Shared Loaders, Visibility, and Projections ---

    private record LoadedAttachment(AttachmentRecord attachment, ResponseEntity<?> error) {}

    private LoadedAttachment loadForWorkspace(ReadContext ctx, String rawId) {
        UUID attId = ReadContext.parseId(rawId);
        if (attId == null) {
            return new LoadedAttachment(null, error(400, "invalid attachment id"));
        }
        Optional<AttachmentRecord> attOpt;
        try {
            attOpt = jdbc.sql(GET_ATTACHMENT)
                    .param("id", attId)
                    .param("workspace_id", ctx.workspaceId())
                    .query(AttachmentRecord::read)
                    .optional();
        } catch (DataAccessException e) {
            return new LoadedAttachment(null, error(404, "attachment not found"));
        }
        if (attOpt.isEmpty()) {
            return new LoadedAttachment(null, error(404, "attachment not found"));
        }
        AttachmentRecord att = attOpt.get();
        ResponseEntity<?> visError =
                checkAttachmentVisible(ctx.userId(), "guest".equals(ctx.role()), ctx.hiddenProjectIds(), att);
        if (visError != null) {
            return new LoadedAttachment(null, visError);
        }
        return new LoadedAttachment(att, null);
    }

    private LoadedAttachment loadForDownload(HttpServletRequest request, String rawId) {
        UUID attId = ReadContext.parseId(rawId);
        if (attId == null) {
            return new LoadedAttachment(null, error(400, "invalid attachment id"));
        }
        Optional<AttachmentRecord> attOpt;
        try {
            attOpt = jdbc.sql(GET_ATTACHMENT_BY_ID_ONLY)
                    .param("id", attId)
                    .query(AttachmentRecord::read)
                    .optional();
        } catch (DataAccessException e) {
            return new LoadedAttachment(null, error(404, "attachment not found"));
        }
        if (attOpt.isEmpty()) {
            return new LoadedAttachment(null, error(404, "attachment not found"));
        }
        AttachmentRecord att = attOpt.get();

        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        if (userId == null) {
            return new LoadedAttachment(null, error(401, "user not authenticated"));
        }
        UUID workspaceId = att.workspaceId();
        if (workspaceId == null) {
            return new LoadedAttachment(null, error(404, "attachment not found"));
        }

        TaskActor taskActor = TaskActor.from(request);
        if (taskActor != null && !workspaceId.equals(taskActor.workspaceId())) {
            return new LoadedAttachment(null, error(404, "attachment not found"));
        }
        if (patBoundToOtherWorkspace(request, workspaceId.toString())) {
            return new LoadedAttachment(null, error(404, "attachment not found"));
        }

        String role;
        List<UUID> hiddenProjects;
        if (taskActor != null) {
            try {
                TaskAccess.Scope scope = taskAccess.scope(taskActor);
                role = scope.role();
                hiddenProjects = scope.hiddenProjectIds();
            } catch (TaskAccess.Denied e) {
                return new LoadedAttachment(null, error(404, "attachment not found"));
            }
        } else {
            role = workspaceAccess.role(workspaceId, userId);
            if (role == null) {
                return new LoadedAttachment(null, error(404, "attachment not found"));
            }
            boolean isGuest = "guest".equals(role);
            hiddenProjects = (att.issueId() == null && att.commentId() == null)
                    ? List.of()
                    : workspaceAccess.hiddenProjects(workspaceId, userId, isGuest);
            if (hiddenProjects == null) {
                return new LoadedAttachment(null, error(500, "failed to resolve project access"));
            }
        }

        ResponseEntity<?> visError = checkAttachmentVisible(userId, "guest".equals(role), hiddenProjects, att);
        if (visError != null) {
            return new LoadedAttachment(null, visError);
        }
        return new LoadedAttachment(att, null);
    }

    private ResponseEntity<?> checkAttachmentVisible(
            UUID userId, boolean isGuest, List<UUID> hiddenProjects, AttachmentRecord att) {
        if (att.issueId() == null && att.commentId() == null) {
            boolean ownUpload = "member".equals(att.uploaderType()) && userId.equals(att.uploaderId());
            if (!ownUpload && isGuest) {
                return error(404, "attachment not found");
            }
            return null;
        }
        if (hiddenProjects == null) {
            return error(500, "failed to resolve project access");
        }
        if (hiddenProjects.isEmpty()) {
            return null;
        }
        try {
            Optional<ProjectCell> projectCell = att.issueId() != null
                    ? jdbc.sql(GET_ISSUE_PROJECT_ID)
                            .param("id", att.issueId())
                            .query((rs, row) -> new ProjectCell(rs.getObject("project_id", UUID.class)))
                            .optional()
                    : jdbc.sql(GET_COMMENT_ISSUE_PROJECT_ID)
                            .param("id", att.commentId())
                            .query((rs, row) -> new ProjectCell(rs.getObject("project_id", UUID.class)))
                            .optional();
            if (projectCell.isEmpty()) {
                return null;
            }
            if (!canSeeProject(hiddenProjects, projectCell.get().projectId())) {
                return error(404, "attachment not found");
            }
            return null;
        } catch (DataAccessException e) {
            return error(500, "failed to resolve project access");
        }
    }

    private static boolean canSeeProject(List<UUID> hiddenProjects, UUID projectId) {
        UUID key = projectId == null ? NO_PROJECT : projectId;
        return !hiddenProjects.contains(key);
    }

    private List<UUID> resolveHiddenProjects(UUID workspaceId, UUID userId, boolean isGuest, List<UUID> cached) {
        if (cached != null) {
            return cached;
        }
        return workspaceAccess.hiddenProjects(workspaceId, userId, isGuest);
    }

    AttachmentRecord.AttachmentResponse toResponse(AttachmentRecord att, boolean stable, Instant now) {
        ObjectStorage store = storage();
        String idStr = att.id().toString();
        String relDownload = "/api/attachments/" + idStr + "/download";
        String markdownUrl = buildMarkdownUrl(store, att.url(), relDownload);
        boolean isLocal = store != null && store.isLocal();
        String url = (isLocal && att.isBound()) ? markdownUrl : att.url();

        String downloadUrl = relDownload;
        if (cfSigner.enabled() && !stable) {
            String signed = cfSigner.signedUrl(att.url(), now.plus(downloadUrlTtl));
            if (signed != null) {
                downloadUrl = signed;
            }
        }

        Integer width = (att.width() != null && att.height() != null) ? att.width() : null;
        Integer height = (att.width() != null && att.height() != null) ? att.height() : null;
        String thumbnailUrl = hasThumbnail(store, att) ? "/api/attachments/" + idStr + "/thumbnail" : null;

        return new AttachmentRecord.AttachmentResponse(
                idStr,
                att.workspaceId().toString(),
                att.issueId() == null ? null : att.issueId().toString(),
                att.commentId() == null ? null : att.commentId().toString(),
                att.chatSessionId() == null ? null : att.chatSessionId().toString(),
                att.chatMessageId() == null ? null : att.chatMessageId().toString(),
                att.uploaderType(),
                att.uploaderId().toString(),
                att.filename(),
                url,
                downloadUrl,
                null,
                markdownUrl,
                att.contentType(),
                att.sizeBytes(),
                ReadContext.timestamp(att.createdAt()),
                width,
                height,
                thumbnailUrl);
    }

    private AttachmentRecord.AttachmentResponse signedMetadataResponse(AttachmentRecord att, Instant now) {
        AttachmentRecord.AttachmentResponse base = toResponse(att, false, now);
        ObjectStorage store = storage();
        String nextDownloadUrl = base.downloadUrl();
        String nextAttachmentDownloadUrl = null;

        switch (resolveDownloadMode(store, att.url())) {
            case CLOUDFRONT -> {
                if (cfSigner.enabled()) {
                    nextAttachmentDownloadUrl = cfSigner.signedUrlWithContentDisposition(
                            att.url(),
                            ContentDispositions.attachmentContentDisposition(att.filename()),
                            now.plus(downloadUrlTtl));
                }
            }
            case PRESIGN -> {
                if (store != null && store.supportsPresign()) {
                    String key = store.keyFromUrl(att.url());
                    try {
                        nextDownloadUrl = store.presignGet(key, downloadUrlTtl, "");
                    } catch (IOException e) {
                        LOG.warn("Failed to presign inline attachment URL for id {} key {}", att.id(), key, e);
                    }
                    try {
                        nextAttachmentDownloadUrl = store.presignGet(
                                key,
                                downloadUrlTtl,
                                ContentDispositions.attachmentContentDisposition(att.filename()));
                    } catch (IOException e) {
                        LOG.warn("Failed to presign attachment download URL for id {} key {}", att.id(), key, e);
                    }
                }
            }
            case PROXY -> {
                nextDownloadUrl = capability.sign(base.id(), false, now);
                nextAttachmentDownloadUrl = capability.sign(base.id(), true, now);
            }
            default -> {}
        }
        return base.withDownloadUrls(nextDownloadUrl, nextAttachmentDownloadUrl);
    }

    private String buildMarkdownUrl(ObjectStorage store, String rawUrl, String relDownloadPath) {
        if (isStorageUrlPubliclyReadable(store, rawUrl)) {
            return rawUrl;
        }
        if (!publicUrl.isEmpty()) {
            return publicUrl + relDownloadPath;
        }
        return relDownloadPath;
    }

    private boolean isStorageUrlPubliclyReadable(ObjectStorage store, String rawUrl) {
        if (store == null || store.isLocal() || cfSigner.enabled()) {
            return false;
        }
        if (store.cdnDomain() == null || store.cdnDomain().isEmpty()) {
            return false;
        }
        return AttachmentDownloadMode.isDurablePublicUrl(rawUrl);
    }

    private AttachmentDownloadMode.Mode resolveDownloadMode(ObjectStorage store, String rawUrl) {
        boolean supportsPresign = store != null && store.supportsPresign();
        return AttachmentDownloadMode.resolve(configuredDownloadMode, cfSigner.enabled(), supportsPresign, rawUrl);
    }

    private boolean hasThumbnail(ObjectStorage store, AttachmentRecord att) {
        if (store == null) {
            return false;
        }
        ThumbnailService thumbs = thumbnailService();
        if (thumbs != null) {
            return thumbs.hasThumbnail(att.url(), att.contentType(), att.sizeBytes(), att.width(), att.height());
        }
        if (!ThumbnailService.isSupportedContentType(att.contentType())
                || att.sizeBytes() > ThumbnailService.MAX_SOURCE_BYTES) {
            return false;
        }
        if (ThumbnailService.thumbnailKey(store.keyFromUrl(att.url())).isEmpty()) {
            return false;
        }
        return att.sizeBytes() >= ThumbnailService.MIN_SOURCE_BYTES
                || (att.width() != null
                        && att.height() != null
                        && (long) att.width() * (long) att.height() >= ThumbnailService.MIN_SOURCE_PIXELS);
    }

    private void prewarmThumbnail(ObjectStorage store, AttachmentRecord att) {
        if (!hasThumbnail(store, att)) {
            return;
        }
        ThumbnailService thumbs = thumbnailService();
        if (thumbs != null) {
            thumbs.prewarm(store.keyFromUrl(att.url()));
        }
    }

    private void proxyAttachmentDownload(
            HttpServletRequest request,
            HttpServletResponse response,
            ObjectStorage store,
            AttachmentRecord att,
            String key,
            boolean forceAttachment)
            throws IOException {
        SeekableByteChannel seekable;
        try {
            seekable = store.openSeekable(key);
        } catch (IOException e) {
            LOG.error("Failed to open seekable attachment {} (key={})", att.id(), key, e);
            writeJsonError(response, 404, "attachment object not found");
            return;
        }

        if (seekable != null) {
            try (seekable) {
                response.setHeader("X-Content-Type-Options", "nosniff");
                response.setHeader("Content-Security-Policy", previewCspHeader);
                AttachmentDownload.write(request, response, seekable, att.contentType(), att.filename(), forceAttachment);
            }
            return;
        }

        InputStream stream;
        try {
            stream = store.openStream(key);
        } catch (IOException e) {
            LOG.error("Failed to open streaming attachment {} (key={})", att.id(), key, e);
            writeJsonError(response, 404, "attachment object not found");
            return;
        }
        try (stream) {
            response.setHeader("X-Content-Type-Options", "nosniff");
            response.setHeader("Content-Security-Policy", previewCspHeader);
            AttachmentDownload.writeNonSeekable(
                    request,
                    response,
                    stream,
                    att.sizeBytes(),
                    att.contentType(),
                    att.filename(),
                    forceAttachment,
                    this::writeJsonError);
        }
    }

    private void publishCommentUpdated(
            HttpServletRequest request, UUID workspaceId, UUID commentId, String actorType, UUID actorId) {
        try {
            Optional<AttachmentRecord.CommentUpdatedPayload.RawComment> commentOpt = jdbc.sql(GET_COMMENT_IN_WORKSPACE)
                    .param("id", commentId)
                    .param("workspace_id", workspaceId)
                    .query(AttachmentRecord.CommentUpdatedPayload.RawComment::read)
                    .optional();
            if (commentOpt.isEmpty()) {
                return;
            }
            Object[] ids = new Object[] {commentId};
            List<AttachmentRecord.CommentReactionPayload> reactions = jdbc.sql(LIST_REACTIONS_BY_COMMENT_IDS)
                    .param("comment_ids", new SqlArrayValue("uuid", ids))
                    .query((rs, row) -> {
                        if (!workspaceId.equals(rs.getObject("workspace_id", UUID.class))) {
                            return null;
                        }
                        return new AttachmentRecord.CommentReactionPayload(
                                rs.getObject("id", UUID.class),
                                rs.getObject("comment_id", UUID.class),
                                rs.getString("actor_type"),
                                rs.getObject("actor_id", UUID.class),
                                rs.getString("emoji"),
                                ReadContext.timestamp(rs.getTimestamp("created_at")));
                    })
                    .list()
                    .stream()
                    .filter(Objects::nonNull)
                    .toList();

            boolean stable = AttachmentDownloadMode.isStableUrlMode(request);
            Instant now = clock.instant();
            List<AttachmentRecord.AttachmentResponse> attachments = jdbc.sql(LIST_ATTACHMENTS_BY_COMMENT_IDS)
                    .param("comment_ids", new SqlArrayValue("uuid", ids))
                    .param("workspace_id", workspaceId)
                    .query(AttachmentRecord::read)
                    .list()
                    .stream()
                    .map(a -> toResponse(a, stable, now))
                    .toList();

            AttachmentRecord.CommentUpdatedPayload payload = commentOpt.get().toPayload(reactions, attachments);
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "comment:updated",
                            workspaceId,
                            actorType,
                            actorId,
                            Map.of("comment", payload),
                            null));
        } catch (DataAccessException e) {
            LOG.warn("Failed to project updated comment {} after attachment mutation", commentId, e);
        }
    }

    // --- Chat Session Access Gate ---

    private ResponseEntity<?> gatePublicChatSession(
            UUID userId,
            UUID workspaceId,
            TaskActor taskActor,
            String actorType,
            UUID actorId,
            String memberRole,
            String rawSessionId) {
        UUID sessionUuid = ReadContext.parseId(rawSessionId);
        if (sessionUuid == null) {
            return error(400, "invalid chat session id");
        }
        if (taskActor != null) {
            try {
                if (!userId.equals(taskActor.userId()) || !taskAccess.requireSelf(taskActor)) {
                    return error(403, "chat access requires the session owner's verified human trigger");
                }
            } catch (TaskAccess.Denied e) {
                return error(500, "failed to resolve chat access");
            }
        }
        Optional<ChatSessionRow> sessionOpt;
        try {
            sessionOpt = jdbc.sql(GET_CHAT_SESSION_IN_WORKSPACE)
                    .param("id", sessionUuid)
                    .param("workspace_id", workspaceId)
                    .query((rs, row) -> new ChatSessionRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("creator_id", UUID.class),
                            rs.getObject("agent_id", UUID.class)))
                    .optional();
        } catch (DataAccessException e) {
            return error(404, "chat session not found");
        }
        if (sessionOpt.isEmpty()) {
            return error(404, "chat session not found");
        }
        ChatSessionRow session = sessionOpt.get();
        if (!userId.equals(session.creatorId())) {
            return error(403, "not your chat session");
        }

        Optional<AgentRow> agentOpt;
        try {
            agentOpt = jdbc.sql(GET_AGENT)
                    .param("id", session.agentId())
                    .query((rs, row) -> new AgentRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("owner_id", UUID.class),
                            rs.getString("permission_mode")))
                    .optional();
        } catch (DataAccessException e) {
            return error(404, "agent not found");
        }
        if (agentOpt.isEmpty()) {
            return error(404, "agent not found");
        }
        if (!canAccessPrivateAgent(agentOpt.get(), actorType, actorId, memberRole)) {
            return error(403, "you do not have access to this agent");
        }

        try {
            var publicSession = jdbc.sql(GET_PUBLIC_CHAT_SESSION_IN_WORKSPACE)
                    .param("id", session.id())
                    .param("workspace_id", workspaceId)
                    .query((rs, row) -> true)
                    .optional();
            if (publicSession.isEmpty()) {
                return error(404, "chat session not found");
            }
        } catch (DataAccessException e) {
            return error(404, "chat session not found");
        }
        return null;
    }

    private boolean canAccessPrivateAgent(AgentRow agent, String actorType, UUID actorId, String memberRole) {
        if ("agent".equals(actorType)) {
            return true;
        }
        if (actorId.equals(agent.ownerId())) {
            return true;
        }
        if ("owner".equals(memberRole) || "admin".equals(memberRole)) {
            return true;
        }
        if (!"public_to".equals(agent.permissionMode())) {
            return false;
        }
        try {
            List<InvocationTargetRow> targets = jdbc.sql(LIST_AGENT_INVOCATION_TARGETS)
                    .param("agent_id", agent.id())
                    .query((rs, row) -> new InvocationTargetRow(
                            rs.getString("target_type"), rs.getObject("target_id", UUID.class)))
                    .list();
            for (InvocationTargetRow target : targets) {
                if ("workspace".equals(target.targetType())) {
                    return true;
                }
                if ("member".equals(target.targetType()) && actorId.equals(target.targetId())) {
                    return true;
                }
            }
            return false;
        } catch (DataAccessException e) {
            return false;
        }
    }

    // --- Multipart, Query-Only Workspace Resolution, and Storage Cleanup ---

    private String resolveUploadWorkspaceId(HttpServletRequest request) {
        TaskActor taskActor = TaskActor.from(request);
        if (taskActor != null) {
            return taskActor.workspaceId().toString();
        }
        String headerSlug = request.getHeader("X-Workspace-Slug");
        if (headerSlug != null && !headerSlug.isEmpty()) {
            UUID resolved = lookupWorkspaceBySlug(headerSlug);
            if (resolved != null) {
                return resolved.toString();
            }
        }
        String querySlug = queryParamOnly(request, "workspace_slug");
        if (!querySlug.isEmpty()) {
            UUID resolved = lookupWorkspaceBySlug(querySlug);
            if (resolved != null) {
                return resolved.toString();
            }
        }
        String headerId = request.getHeader("X-Workspace-ID");
        if (headerId != null && !headerId.isEmpty()) {
            return headerId;
        }
        return queryParamOnly(request, "workspace_id");
    }

    private UUID lookupWorkspaceBySlug(String slug) {
        try {
            return jdbc.sql("SELECT id FROM workspace WHERE slug = ?")
                    .param(slug)
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
        } catch (DataAccessException e) {
            return null;
        }
    }

    private static String queryParamOnly(HttpServletRequest request, String paramName) {
        String rawQuery = request.getQueryString();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return "";
        }
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String rawKey = eq >= 0 ? pair.substring(0, eq) : pair;
            String rawVal = eq >= 0 ? pair.substring(eq + 1) : "";
            try {
                if (paramName.equals(URLDecoder.decode(rawKey, UTF_8))) {
                    return URLDecoder.decode(rawVal, UTF_8);
                }
            } catch (IllegalArgumentException ignored) {
                // Ignore malformed query pairs during fallback lookup.
            }
        }
        return "";
    }

    private static boolean patBoundToOtherWorkspace(HttpServletRequest request, String workspaceId) {
        if (TaskActor.from(request) != null) {
            return false;
        }
        UUID bound = (UUID) request.getAttribute(Authentication.WORKSPACE);
        if (bound == null) {
            return false;
        }
        UUID target = ReadContext.parseId(workspaceId);
        return target == null || !bound.equals(target);
    }

    private ParsedMultipart parseUploadMultipart(HttpServletRequest request, boolean readBindings)
            throws UploadReject {
        String contentType = request.getContentType();
        if (!isMultipartContentType(contentType)) {
            throw new UploadReject(400, "invalid multipart form");
        }
        long contentLength = request.getContentLengthLong();
        if (contentLength > MAX_UPLOAD_REQUEST_BYTES) {
            throw new UploadReject(413, "file exceeds the 100 MiB upload limit");
        }

        MultipartHttpServletRequest multipart;
        try {
            if (request instanceof MultipartHttpServletRequest existing) {
                multipart = existing;
            } else {
                MultipartResolver resolver = multipartResolverProvider.getIfAvailable();
                if (resolver == null || !resolver.isMultipart(request)) {
                    throw new UploadReject(400, "invalid multipart form");
                }
                multipart = resolver.resolveMultipart(request);
            }
            return extractMultipartPayload(multipart, readBindings);
        } catch (UploadReject reject) {
            throw reject;
        } catch (MaxUploadSizeExceededException e) {
            throw new UploadReject(413, "file exceeds the 100 MiB upload limit");
        } catch (MultipartException e) {
            if (isSizeLimitCause(e)) {
                throw new UploadReject(413, "file exceeds the 100 MiB upload limit");
            }
            throw new UploadReject(400, "invalid multipart form");
        }
    }

    private static ParsedMultipart extractMultipartPayload(
            MultipartHttpServletRequest multipart, boolean readBindings) throws UploadReject {
        long totalBytes = 0L;
        for (List<MultipartFile> group : multipart.getMultiFileMap().values()) {
            for (MultipartFile part : group) {
                long partSize = Math.max(0L, part.getSize());
                totalBytes = Math.addExact(totalBytes, partSize);
                if (totalBytes > MAX_UPLOAD_REQUEST_BYTES) {
                    throw new UploadReject(413, "file exceeds the 100 MiB upload limit");
                }
            }
        }

        List<MultipartFile> files = multipart.getFiles("file");
        if (files == null || files.isEmpty()) {
            throw new UploadReject(400, "missing file field: http: no such file");
        }
        for (MultipartFile candidate : files) {
            if (candidate.getSize() > MAX_UPLOAD_FILE_BYTES) {
                throw new UploadReject(413, "file exceeds the 100 MiB upload limit");
            }
        }

        MultipartFile first = files.getFirst();
        byte[] data;
        try (InputStream stream = first.getInputStream()) {
            data = stream.readNBytes((int) MAX_UPLOAD_FILE_BYTES + 1);
        } catch (IOException e) {
            throw new UploadReject(400, "failed to read file");
        }
        if (data.length > MAX_UPLOAD_FILE_BYTES) {
            throw new UploadReject(413, "file exceeds the 100 MiB upload limit");
        }

        String filename = first.getOriginalFilename() == null ? "" : first.getOriginalFilename();
        String issueId = readBindings ? nullToEmpty(multipart.getParameter("issue_id")) : "";
        String commentId = readBindings ? nullToEmpty(multipart.getParameter("comment_id")) : "";
        String chatSessionId = readBindings ? nullToEmpty(multipart.getParameter("chat_session_id")) : "";
        String taskId = readBindings ? nullToEmpty(multipart.getParameter("task_id")) : "";
        return new ParsedMultipart(data, filename, issueId, commentId, chatSessionId, taskId);
    }

    private static boolean isMultipartContentType(String contentType) {
        if (contentType == null) {
            return false;
        }
        String lower = contentType.strip().toLowerCase(Locale.ROOT);
        return lower.startsWith("multipart/form-data") || lower.startsWith("multipart/mixed");
    }

    private static boolean isSizeLimitCause(Throwable error) {
        for (Throwable cur = error; cur != null; cur = cur.getCause()) {
            if (cur instanceof MaxUploadSizeExceededException) {
                return true;
            }
            String name = cur.getClass().getSimpleName();
            if (name.contains("SizeLimitExceeded") || name.contains("FileSizeLimitExceeded")) {
                return true;
            }
        }
        return false;
    }

    private static boolean isForeignKeyViolation(Throwable error) {
        for (Throwable cur = error; cur != null; cur = cur.getCause()) {
            if (cur instanceof SQLException sqlEx && "23503".equals(sqlEx.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    private static String posixExt(String filename) {
        if (filename == null || filename.isEmpty()) {
            return "";
        }
        for (int i = filename.length() - 1; i >= 0 && filename.charAt(i) != '/'; i--) {
            if (filename.charAt(i) == '.') {
                return filename.substring(i);
            }
        }
        return "";
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private void deleteStoredObjectAndThumb(ObjectStorage store, String rawUrl) {
        if (store == null || rawUrl == null || rawUrl.isEmpty()) {
            return;
        }
        String key = store.keyFromUrl(rawUrl);
        if (key.isEmpty()) {
            return;
        }
        var keys = new ArrayList<String>(2);
        keys.add(key);
        ThumbnailService.thumbnailKey(key).ifPresent(keys::add);
        try {
            store.deleteObjects(keys);
        } catch (IOException e) {
            LOG.warn("Failed to delete stored attachment objects {}", keys, e);
        }
    }

    private static AvatarPath extractAvatarPath(
            HttpServletRequest request, String fallbackSig, String fallbackKey) {
        String uri = request.getRequestURI();
        String prefix = "/api/avatars/";
        if (uri != null && uri.startsWith(prefix)) {
            String rest = uri.substring(prefix.length());
            int slash = rest.indexOf('/');
            if (slash <= 0) {
                return null;
            }
            String sig = AttachmentDownloadMode.pathUnescape(rest.substring(0, slash));
            String key = AttachmentDownloadMode.pathUnescape(rest.substring(slash + 1));
            if (sig == null || key == null) {
                return null;
            }
            return new AvatarPath(sig, key);
        }
        if (fallbackSig == null || fallbackKey == null) {
            return null;
        }
        String cleanKey = fallbackKey.startsWith("/") ? fallbackKey.substring(1) : fallbackKey;
        String unescapedKey = AttachmentDownloadMode.pathUnescape(cleanKey);
        return unescapedKey == null ? null : new AvatarPath(fallbackSig, unescapedKey);
    }

    private ObjectStorage storage() {
        return storageProvider.getIfAvailable();
    }

    private ThumbnailService thumbnailService() {
        return thumbnailProvider.getIfAvailable();
    }

    // --- HTTP Response Helpers ---

    private static ResponseEntity<Map<String, String>> error(int status, String message) {
        return ResponseEntity.status(status)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("error", message));
    }

    private static ResponseEntity<Map<String, String>> codedError(int status, String code, String message) {
        Map<String, String> body = new LinkedHashMap<>(2);
        body.put("code", code);
        body.put("error", message);
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(body);
    }

    private void writeResponseEntity(HttpServletResponse response, ResponseEntity<?> entity) throws IOException {
        response.setStatus(entity.getStatusCode().value());
        entity.getHeaders().forEach((name, values) -> {
            for (String value : values) {
                response.addHeader(name, value);
            }
        });
        if (response.getContentType() == null) {
            response.setContentType("application/json");
        }
        Object body = entity.getBody();
        if (body != null) {
            byte[] encoded = (GoJson.htmlSafe(objectMapper.writeValueAsString(body)) + "\n").getBytes(UTF_8);
            response.setContentLength(encoded.length);
            response.getOutputStream().write(encoded);
        }
    }

    private void writeJsonError(HttpServletResponse response, int status, String message) throws IOException {
        writeJsonMap(response, status, Map.of("error", message));
    }

    private void writeJsonCodedError(HttpServletResponse response, int status, String code, String message)
            throws IOException {
        Map<String, String> body = new LinkedHashMap<>(2);
        body.put("code", code);
        body.put("error", message);
        writeJsonMap(response, status, body);
    }

    private void writeJsonMap(HttpServletResponse response, int status, Map<String, ?> payload) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        byte[] encoded = (GoJson.htmlSafe(objectMapper.writeValueAsString(payload)) + "\n").getBytes(UTF_8);
        response.setContentLength(encoded.length);
        response.getOutputStream().write(encoded);
    }

    private static void writePlainNotFound(HttpServletResponse response) throws IOException {
        response.setStatus(404);
        response.setContentType("text/plain; charset=utf-8");
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.setContentLength(PLAIN_NOT_FOUND_BODY.length);
        response.getOutputStream().write(PLAIN_NOT_FOUND_BODY);
    }

    private static void sendRedirectFound(HttpServletResponse response, String location) {
        response.setStatus(302);
        response.setHeader(HttpHeaders.LOCATION, location);
    }

    // --- Internal Value Records ---

    private record AvatarPath(String sig, String key) {}

    private record ProjectCell(UUID projectId) {}

    private record IssueProjectRow(UUID id, UUID projectId) {}

    private record CommentCheckRow(
            UUID id, UUID workspaceId, UUID issueId, String authorType, UUID authorId, Timestamp deletedAt) {}

    private record ChatSessionRow(UUID id, UUID creatorId, UUID agentId) {}

    private record AgentRow(UUID id, UUID ownerId, String permissionMode) {}

    private record InvocationTargetRow(String targetType, UUID targetId) {}

    private record AgentTaskRow(UUID id, UUID agentId, UUID chatSessionId) {}

    private record ParsedMultipart(
            byte[] data, String filename, String issueId, String commentId, String chatSessionId, String taskId) {}

    private static final class UploadReject extends Exception {
        final int status;
        final String message;

        UploadReject(int status, String message) {
            super(message, null, false, false);
            this.status = status;
            this.message = message;
        }
    }

    private record CreateTxOutcome(AttachmentRecord.CreateResult result, boolean commentMissing) {
        static CreateTxOutcome saved(AttachmentRecord.CreateResult result) {
            return new CreateTxOutcome(result, false);
        }

        static CreateTxOutcome missingComment() {
            return new CreateTxOutcome(null, true);
        }
    }

    private enum DeleteOutcomeKind {
        NOT_FOUND,
        OWNER_CHANGED,
        DELETED
    }

    private record DeleteAttemptOutcome(
            DeleteOutcomeKind kind, AttachmentRecord fresh, AttachmentRecord.DeleteResult result) {
        static DeleteAttemptOutcome notFound() {
            return new DeleteAttemptOutcome(DeleteOutcomeKind.NOT_FOUND, null, null);
        }

        static DeleteAttemptOutcome ownerChanged(AttachmentRecord fresh) {
            return new DeleteAttemptOutcome(DeleteOutcomeKind.OWNER_CHANGED, fresh, null);
        }

        static DeleteAttemptOutcome deleted(AttachmentRecord fresh, AttachmentRecord.DeleteResult result) {
            return new DeleteAttemptOutcome(DeleteOutcomeKind.DELETED, fresh, result);
        }
    }
}
