package ai.multica.server.workspaces;

import ai.multica.server.UuidV7;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.events.MentionParser;
import ai.multica.server.events.MentionParser.Mention;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.DocTaskEnqueueRequest;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.workspaces.WorkspaceModels.DocCommentView;
import ai.multica.server.workspaces.WorkspaceModels.DocFolderView;
import ai.multica.server.workspaces.WorkspaceModels.DocView;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements the remaining 5 document and doc-folder routes: {@code DELETE /api/docs/{id}},
 * {@code POST /api/docs/{id}/move}, {@code POST /api/doc-folders/{id}/move},
 * {@code POST /api/docs/{id}/comments}, and {@code DELETE /api/docs/{id}/comments/{docCommentId}}.
 */
@Service
class DocumentRemainingService {
    private static final Logger LOG = LoggerFactory.getLogger(DocumentRemainingService.class);

    private static final int DOC_COMMENT_MAX_CONTENT = 20_000;
    private static final int DOC_COMMENT_MAX_QUOTE = 4_000;
    private static final int DOC_COMMENT_MAX_CONTEXT = 64;

    private static final SqlcQueries DOC_SQL = SqlcQueries.load("doc.sql");
    private static final SqlcQueries DOC_TASK_SQL = SqlcQueries.load("doc_task.sql");
    private static final SqlcQueries SUPPLEMENT_SQL = SqlcQueries.load("supplement.sql");
    private static final SqlcQueries AGENT_SQL = SqlcQueries.load("agent.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");
    private static final SqlcQueries TASK_TOKEN_SQL = SqlcQueries.load("task_token.sql");

    private static final String LOCK_DOC_TREE = DOC_SQL.statement("LockDocTree");
    private static final String GET_DOC = DOC_SQL.statement("GetDoc", "id", "workspace_id");
    private static final String GET_DOC_FOR_UPDATE = DOC_SQL.statement("GetDocForUpdate", "id", "workspace_id");
    private static final String DELETE_DOC = DOC_SQL.statement("DeleteDoc", "id", "workspace_id");
    private static final String MOVE_DOC =
            DOC_SQL.statement("MoveDoc", "folder_id", "visibility", "owner_id", "id", "workspace_id");

    private static final String GET_DOC_FOLDER = DOC_SQL.statement("GetDocFolder", "id", "workspace_id");
    private static final String LIST_DOC_FOLDERS = DOC_SQL.statement("ListDocFolders", "workspace_id");
    private static final String MOVE_DOC_FOLDER =
            DOC_SQL.statement("MoveDocFolder", "parent_id", "visibility", "owner_id", "id", "workspace_id");
    private static final String LIST_SUBTREE_FOLDERS = DOC_SQL.statement("ListDocFolderSubtreeFolders");
    private static final String LIST_SUBTREE_DOCS = DOC_SQL.statement("ListDocFolderSubtreeDocs");
    private static final String UPDATE_SUBTREE_VISIBILITY = DOC_SQL.statement("UpdateDocFolderSubtreeVisibility");
    private static final String UPDATE_SUBTREE_DOCS_VISIBILITY =
            DOC_SQL.statement("UpdateDocFolderSubtreeDocsVisibility");

    private static final String CREATE_DOC_COMMENT = DOC_SQL.statement("CreateDocComment");
    private static final String GET_DOC_COMMENT =
            DOC_SQL.statement("GetDocComment", "id", "doc_id", "workspace_id");
    private static final String DELETE_DOC_COMMENT_THREAD = DOC_SQL.statement("DeleteDocCommentThread");
    private static final String LIST_DOC_THREAD_PARTICIPANTS = DOC_SQL.statement("ListDocThreadParticipants");

    private static final String CANCEL_TASKS_BY_DOC_EXCEPT_ORIGINATOR =
            DOC_TASK_SQL.statement("CancelAgentTasksByDocExceptOriginator");
    private static final String CANCEL_TASKS_BY_DOC_THREAD = DOC_TASK_SQL.statement("CancelAgentTasksByDocThread");
    private static final String GET_DOC_THREAD_CONTINUATION_AGENT =
            DOC_TASK_SQL.statement("GetDocThreadContinuationAgent");

    private static final String SETTLE_TERMINAL_SUPPLEMENTS =
            SUPPLEMENT_SQL.statement("SettleTerminalTaskSupplements");
    private static final String SETTLE_DELEGATED_FAILURE_RECOVERIES =
            AGENT_SQL.statement("SettleDelegatedFailureRecoveriesForTask");
    private static final String ADVANCE_CANCELLED_CHAT_SESSION_POINTER =
            CHAT_SQL.statement("AdvanceCancelledChatSessionPointer");
    private static final String DELETE_TASK_TOKENS_BY_TASK =
            TASK_TOKEN_SQL.statement("DeleteTaskTokensByTask", "task_id");

    record MoveDocRequest(String folderId, String visibility) {}

    record MoveDocFolderRequest(String parentId, String visibility) {}

    record CreateDocCommentRequest(
            String content,
            String parentId,
            String anchorQuote,
            String anchorPrefix,
            String anchorSuffix) {}

    private record ActorContext(
            ReadContext ctx,
            TaskActor task,
            UUID viewer,
            boolean isPat,
            boolean hasAgentHeader) {

        UUID workspaceId() {
            return ctx.workspaceId();
        }

        String actorType() {
            return task == null ? "member" : "agent";
        }

        UUID actorId() {
            return task == null ? ctx.userId() : task.agentId();
        }

        UUID sourceTaskId() {
            return task == null ? null : task.taskId();
        }

        boolean canSee(String visibility, UUID ownerId) {
            return "workspace".equals(visibility) || (viewer != null && viewer.equals(ownerId));
        }

        boolean isHumanSessionOnly() {
            return task == null && !isPat && !hasAgentHeader;
        }

        boolean isHumanActor() {
            return task == null && !hasAgentHeader;
        }
    }

    private record SubtreeItem(String createdByType, UUID createdById) {}

    private record AgentCheckRow(
            UUID id,
            UUID workspaceId,
            UUID ownerId,
            UUID runtimeId,
            Timestamp archivedAt,
            String visibility,
            String permissionMode) {}

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final TaskQueueService taskQueue;
    private final CollabRevalidator collab;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;

    DocumentRemainingService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            TaskQueueService taskQueue,
            CollabRevalidator collab,
            ObjectMapper json,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.taskQueue = taskQueue;
        this.collab = collab;
        this.json = json;
        this.events = events;
    }

    private ActorContext resolveActor(ReadContext ctx, HttpServletRequest request) {
        TaskActor task = TaskActor.from(request);
        UUID viewer = TaskActor.privateViewer(request, ctx.userId());
        boolean isPat = request.getAttribute(Authentication.PAT) != null;
        String agentHeader = request.getHeader("X-Agent-ID");
        boolean hasAgentHeader = agentHeader != null && !agentHeader.isBlank();
        return new ActorContext(ctx, task, viewer, isPat, hasAgentHeader);
    }

    // =========================================================================
    // Route 17: DELETE /api/docs/{id}/
    // =========================================================================

    void deleteDoc(ReadContext ctx, HttpServletRequest request, UUID docId) {
        ActorContext actor = resolveActor(ctx, request);
        UUID wsId = actor.workspaceId();

        DocView deletedDoc = transactions.execute(tx -> {
            DocView doc = jdbc.sql(GET_DOC_FOR_UPDATE)
                    .param("id", docId)
                    .param("workspace_id", wsId)
                    .query((rs, row) -> DocView.map(rs))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "doc not found"));
            if (!actor.canSee(doc.visibility(), doc.ownerId())) {
                throw HttpFailure.error(404, "doc not found");
            }
            if (!actor.isHumanSessionOnly()) {
                throw HttpFailure.error(403, "only humans can delete docs");
            }
            requireDocDeletionPermission(actor, doc);
            jdbc.sql(DELETE_DOC)
                    .param("id", docId)
                    .param("workspace_id", wsId)
                    .update();
            return doc;
        });

        try {
            taskQueue.cancelTasksForDoc(docId);
        } catch (Exception e) {
            LOG.warn("Failed to cancel active runs for deleted doc {}", docId);
        }
        collab.revalidateDoc(wsId, docId, true);
        publishDocEvent(
                actor,
                "doc:deleted",
                deletedDoc.visibility(),
                deletedDoc.ownerId(),
                Map.of("doc_id", docId.toString()));
    }

    private void requireDocDeletionPermission(ActorContext actor, DocView doc) {
        if ("private".equals(doc.visibility())) {
            if (doc.ownerId() != null && doc.ownerId().equals(actor.ctx().userId())) {
                return;
            }
            throw HttpFailure.error(404, "doc not found");
        }
        String role = actor.ctx().role();
        if ("owner".equals(role) || "admin".equals(role)) {
            return;
        }
        if (canReclaimDocItem(actor.workspaceId(), actor.ctx().userId(), role, doc.createdByType(), doc.createdById())) {
            return;
        }
        throw HttpFailure.error(
                403,
                "doc deletion is restricted to its creator, the creating agent's owner, and workspace owners or admins");
    }

    // =========================================================================
    // Route 18: POST /api/docs/{id}/move
    // =========================================================================

    DocView moveDoc(ReadContext ctx, HttpServletRequest request, UUID docId, MoveDocRequest req) {
        if (req.visibility() != null && !isValidDocVisibility(req.visibility())) {
            throw HttpFailure.error(400, "visibility must be workspace or private");
        }
        ActorContext actor = resolveActor(ctx, request);
        UUID wsId = actor.workspaceId();

        record MoveOutcome(DocView doc, boolean visibilityChanged) {}
        MoveOutcome outcome = transactions.execute(tx -> {
            jdbc.sql(LOCK_DOC_TREE).param("workspace_id", wsId).query((rs, row) -> true).single();

            DocView existing = jdbc.sql(GET_DOC)
                    .param("id", docId)
                    .param("workspace_id", wsId)
                    .query((rs, row) -> DocView.map(rs))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "doc not found"));
            if (!actor.canSee(existing.visibility(), existing.ownerId())) {
                throw HttpFailure.error(404, "doc not found");
            }

            DocFolderView destFolder = resolveTargetFolderInTx(wsId, actor, req.folderId(), "folder_id");
            UUID destFolderId = destFolder == null ? null : destFolder.id();

            String destVis = existing.visibility();
            UUID destOwner = existing.ownerId();
            if (destFolder != null) {
                if (req.visibility() != null && !req.visibility().equals(destFolder.visibility())) {
                    throw HttpFailure.error(400, "visibility does not match destination folder");
                }
                if (!destFolder.visibility().equals(existing.visibility()) && req.visibility() == null) {
                    throw HttpFailure.coded(
                            400,
                            "moving a doc across workspace and private scopes requires explicit visibility",
                            "visibility_change_required");
                }
                destVis = destFolder.visibility();
                destOwner = destFolder.ownerId();
            } else if (req.visibility() != null) {
                destVis = req.visibility();
            }

            boolean visibilityChanged = !destVis.equals(existing.visibility());
            if (visibilityChanged) {
                destOwner = requireDocVisibilityChange(
                        actor,
                        destVis,
                        "doc",
                        () -> canReclaimDocItem(
                                wsId,
                                actor.ctx().userId(),
                                actor.ctx().role(),
                                existing.createdByType(),
                                existing.createdById()));
            }

            DocView moved = jdbc.sql(MOVE_DOC)
                    .param("folder_id", destFolderId, Types.OTHER)
                    .param("visibility", destVis)
                    .param("owner_id", destOwner, Types.OTHER)
                    .param("id", docId)
                    .param("workspace_id", wsId)
                    .query((rs, row) -> DocView.map(rs))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "doc not found"));
            return new MoveOutcome(moved, visibilityChanged);
        });

        DocView doc = outcome.doc();
        if (outcome.visibilityChanged() && "private".equals(doc.visibility())) {
            cancelTasksForDocExceptOriginator(doc.id(), doc.ownerId());
            collab.revalidateDoc(wsId, doc.id(), false);
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "doc:updated",
                            wsId,
                            actor.actorType(),
                            actor.actorId(),
                            Map.of("doc_id", doc.id().toString(), "visibility_changed", true),
                            null));
            publishDocEvent(actor, "doc:updated", doc.visibility(), doc.ownerId(), Map.of("doc", doc));
        } else if (outcome.visibilityChanged()) {
            collab.revalidateDoc(wsId, doc.id(), false);
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "doc:updated",
                            wsId,
                            actor.actorType(),
                            actor.actorId(),
                            Map.of("doc", doc, "visibility_changed", true),
                            null));
        } else {
            publishDocEvent(actor, "doc:updated", doc.visibility(), doc.ownerId(), Map.of("doc", doc));
        }
        return doc;
    }

    // =========================================================================
    // Route 19: POST /api/doc-folders/{id}/move
    // =========================================================================

    DocFolderView moveDocFolder(ReadContext ctx, HttpServletRequest request, UUID folderId, MoveDocFolderRequest req) {
        if (req.visibility() != null && !isValidDocVisibility(req.visibility())) {
            throw HttpFailure.error(400, "visibility must be workspace or private");
        }
        ActorContext actor = resolveActor(ctx, request);
        UUID wsId = actor.workspaceId();

        record MoveFolderOutcome(DocFolderView folder, boolean visibilityChanged, List<UUID> affectedDocIds) {}
        MoveFolderOutcome outcome = transactions.execute(tx -> {
            jdbc.sql(LOCK_DOC_TREE).param("workspace_id", wsId).query((rs, row) -> true).single();

            DocFolderView existing = jdbc.sql(GET_DOC_FOLDER)
                    .param("id", folderId)
                    .param("workspace_id", wsId)
                    .query((rs, row) -> DocFolderView.map(rs))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "folder not found"));
            if (!actor.canSee(existing.visibility(), existing.ownerId())) {
                throw HttpFailure.error(404, "folder not found");
            }

            DocFolderView destParent = resolveTargetFolderInTx(wsId, actor, req.parentId(), "parent_id");
            UUID destParentId = destParent == null ? null : destParent.id();

            List<DocFolderView> allFolders = jdbc.sql(LIST_DOC_FOLDERS)
                    .param("workspace_id", wsId)
                    .query((rs, row) -> DocFolderView.map(rs))
                    .list();
            if (docFolderCreatesCycle(allFolders, folderId, destParentId)) {
                throw HttpFailure.coded(
                        400,
                        "a folder cannot be moved into itself or one of its subfolders",
                        "folder_cycle");
            }

            String destVis = existing.visibility();
            UUID destOwner = existing.ownerId();
            if (destParent != null) {
                if (req.visibility() != null && !req.visibility().equals(destParent.visibility())) {
                    throw HttpFailure.error(400, "visibility does not match destination folder");
                }
                if (!destParent.visibility().equals(existing.visibility()) && req.visibility() == null) {
                    throw HttpFailure.coded(
                            400,
                            "moving a folder across workspace and private scopes requires explicit visibility",
                            "visibility_change_required");
                }
                destVis = destParent.visibility();
                destOwner = destParent.ownerId();
            } else if (req.visibility() != null) {
                destVis = req.visibility();
            }

            boolean visibilityChanged = !destVis.equals(existing.visibility());
            if (visibilityChanged) {
                List<SubtreeItem> subtreeFolders = "private".equals(destVis)
                        ? jdbc.sql(LIST_SUBTREE_FOLDERS)
                                .param("folder_id", folderId)
                                .param("workspace_id", wsId)
                                .query((rs, row) -> new SubtreeItem(
                                        rs.getString("created_by_type"),
                                        rs.getObject("created_by_id", UUID.class)))
                                .list()
                        : List.of();
                List<SubtreeItem> subtreeDocs = "private".equals(destVis)
                        ? jdbc.sql(LIST_SUBTREE_DOCS)
                                .param("folder_id", folderId)
                                .param("workspace_id", wsId)
                                .query((rs, row) -> new SubtreeItem(
                                        rs.getString("created_by_type"),
                                        rs.getObject("created_by_id", UUID.class)))
                                .list()
                        : List.of();

                destOwner = requireDocVisibilityChange(actor, destVis, "folder", () -> {
                    String role = actor.ctx().role();
                    if ("owner".equals(role) || "admin".equals(role)) {
                        return true;
                    }
                    UUID uid = actor.ctx().userId();
                    for (SubtreeItem sf : subtreeFolders) {
                        if (!canReclaimDocItem(wsId, uid, role, sf.createdByType(), sf.createdById())) {
                            return false;
                        }
                    }
                    for (SubtreeItem sd : subtreeDocs) {
                        if (!canReclaimDocItem(wsId, uid, role, sd.createdByType(), sd.createdById())) {
                            return false;
                        }
                    }
                    return true;
                });
            }

            DocFolderView moved = jdbc.sql(MOVE_DOC_FOLDER)
                    .param("parent_id", destParentId, Types.OTHER)
                    .param("visibility", destVis)
                    .param("owner_id", destOwner, Types.OTHER)
                    .param("id", folderId)
                    .param("workspace_id", wsId)
                    .query((rs, row) -> DocFolderView.map(rs))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "folder not found"));

            List<UUID> affectedDocs = List.of();
            if (visibilityChanged) {
                jdbc.sql(UPDATE_SUBTREE_VISIBILITY)
                        .param("folder_id", folderId)
                        .param("workspace_id", wsId)
                        .param("visibility", destVis)
                        .param("owner_id", destOwner, Types.OTHER)
                        .update();
                affectedDocs = jdbc.sql(UPDATE_SUBTREE_DOCS_VISIBILITY)
                        .param("folder_id", folderId)
                        .param("workspace_id", wsId)
                        .param("visibility", destVis)
                        .param("owner_id", destOwner, Types.OTHER)
                        .query(UUID.class)
                        .list();
            }
            return new MoveFolderOutcome(moved, visibilityChanged, affectedDocs);
        });

        DocFolderView folder = outcome.folder();
        if (outcome.visibilityChanged() && "private".equals(folder.visibility())) {
            List<String> affectedIds = new ArrayList<>(outcome.affectedDocIds().size());
            for (UUID affectedDocId : outcome.affectedDocIds()) {
                affectedIds.add(affectedDocId.toString());
                cancelTasksForDocExceptOriginator(affectedDocId, folder.ownerId());
                collab.revalidateDoc(wsId, affectedDocId, false);
            }
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "doc_folder:updated",
                            wsId,
                            actor.actorType(),
                            actor.actorId(),
                            Map.of(
                                    "folder_id", folder.id().toString(),
                                    "doc_ids", affectedIds,
                                    "visibility_changed", true),
                            null));
            publishDocEvent(actor, "doc_folder:updated", folder.visibility(), folder.ownerId(), Map.of("folder", folder));
        } else if (outcome.visibilityChanged()) {
            for (UUID affectedDocId : outcome.affectedDocIds()) {
                collab.revalidateDoc(wsId, affectedDocId, false);
            }
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "doc_folder:updated",
                            wsId,
                            actor.actorType(),
                            actor.actorId(),
                            Map.of("folder", folder, "visibility_changed", true),
                            null));
        } else {
            publishDocEvent(actor, "doc_folder:updated", folder.visibility(), folder.ownerId(), Map.of("folder", folder));
        }
        return folder;
    }

    // =========================================================================
    // Route 20: POST /api/docs/{id}/comments/
    // =========================================================================

    DocCommentView createDocComment(
            ReadContext ctx, HttpServletRequest request, UUID docId, CreateDocCommentRequest req) {
        ActorContext actor = resolveActor(ctx, request);
        UUID wsId = actor.workspaceId();

        DocView doc = jdbc.sql(GET_DOC)
                .param("id", docId)
                .param("workspace_id", wsId)
                .query((rs, row) -> DocView.map(rs))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "doc not found"));
        if (!actor.canSee(doc.visibility(), doc.ownerId())) {
            throw HttpFailure.error(404, "doc not found");
        }

        String content = stripNulls(req.content()).strip();
        int contentLen = content.codePointCount(0, content.length());
        if (content.isEmpty() || contentLen > DOC_COMMENT_MAX_CONTENT) {
            throw HttpFailure.error(400, "content must be 1 to 20000 characters");
        }

        if (!"member".equals(actor.actorType()) && (req.parentId() == null || req.parentId().isBlank())) {
            throw HttpFailure.error(403, "agents can only reply in an existing discussion");
        }

        UUID effectiveParentId = null;
        DocCommentView rootComment = null;
        DocCommentView replyToComment = null;
        String anchorQuote = "";
        String anchorPrefix = "";
        String anchorSuffix = "";

        if (req.parentId() != null && !req.parentId().isBlank()) {
            UUID parentUuid = WorkspaceModels.parseUuidOrBadRequest(req.parentId(), "parent_id");
            DocCommentView parent = jdbc.sql(GET_DOC_COMMENT)
                    .param("id", parentUuid)
                    .param("doc_id", doc.id())
                    .param("workspace_id", wsId)
                    .query((rs, row) -> DocCommentView.map(rs))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(400, "parent comment not found"));
            replyToComment = parent;
            if (parent.parentId() != null) {
                parent = jdbc.sql(GET_DOC_COMMENT)
                        .param("id", parent.parentId())
                        .param("doc_id", doc.id())
                        .param("workspace_id", wsId)
                        .query((rs, row) -> DocCommentView.map(rs))
                        .optional()
                        .orElseThrow(() -> HttpFailure.error(400, "parent comment not found"));
            }
            rootComment = parent;
            effectiveParentId = parent.id();
        } else {
            String rawQuote = stripNulls(req.anchorQuote());
            int quoteLen = rawQuote.codePointCount(0, rawQuote.length());
            if (rawQuote.strip().isEmpty() || quoteLen > DOC_COMMENT_MAX_QUOTE) {
                throw HttpFailure.error(400, "anchor_quote must be 1 to 4000 characters");
            }
            anchorQuote = rawQuote;
            anchorPrefix = lastCodePoints(stripNulls(req.anchorPrefix()), DOC_COMMENT_MAX_CONTEXT);
            anchorSuffix = firstCodePoints(stripNulls(req.anchorSuffix()), DOC_COMMENT_MAX_CONTEXT);
        }

        UUID sourceTaskId = null;
        if ("agent".equals(actor.actorType())) {
            sourceTaskId = actor.sourceTaskId();
            if (sourceTaskId == null) {
                String headerTask = request.getHeader("X-Task-ID");
                if (headerTask != null && !headerTask.isBlank()) {
                    try {
                        sourceTaskId = UUID.fromString(headerTask.strip());
                    } catch (IllegalArgumentException ignored) {
                        // Ignore malformed untrusted header.
                    }
                }
            }
        }

        DocCommentView created = jdbc.sql(CREATE_DOC_COMMENT)
                .param("id", UuidV7.next())
                .param("workspace_id", wsId)
                .param("doc_id", doc.id())
                .param("parent_id", effectiveParentId, Types.OTHER)
                .param("author_type", actor.actorType())
                .param("author_id", actor.actorId())
                .param("content", content)
                .param("anchor_quote", anchorQuote)
                .param("anchor_prefix", anchorPrefix)
                .param("anchor_suffix", anchorSuffix)
                .param("source_task_id", sourceTaskId, Types.OTHER)
                .query((rs, row) -> DocCommentView.map(rs))
                .single();

        if (rootComment == null) {
            rootComment = created;
        }

        publishDocEvent(
                actor,
                "doc_comment:changed",
                doc.visibility(),
                doc.ownerId(),
                Map.of("doc_id", doc.id().toString(), "comment_id", created.id().toString()));

        notifyDocCommentBestEffort(actor, doc, rootComment, created);
        triggerDocCommentAgentsBestEffort(actor, doc, rootComment, replyToComment, created);

        return created;
    }

    // =========================================================================
    // Route 21: DELETE /api/docs/{id}/comments/{docCommentId}
    // =========================================================================

    void deleteDocComment(ReadContext ctx, HttpServletRequest request, UUID docId, UUID commentId) {
        ActorContext actor = resolveActor(ctx, request);
        UUID wsId = actor.workspaceId();

        DocView doc = jdbc.sql(GET_DOC)
                .param("id", docId)
                .param("workspace_id", wsId)
                .query((rs, row) -> DocView.map(rs))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "doc not found"));
        if (!actor.canSee(doc.visibility(), doc.ownerId())) {
            throw HttpFailure.error(404, "doc not found");
        }

        DocCommentView comment = jdbc.sql(GET_DOC_COMMENT)
                .param("id", commentId)
                .param("doc_id", doc.id())
                .param("workspace_id", wsId)
                .query((rs, row) -> DocCommentView.map(rs))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "comment not found"));

        if (!comment.authorType().equals(actor.actorType()) || !comment.authorId().equals(actor.actorId())) {
            throw HttpFailure.error(403, "only the author can delete a comment");
        }

        jdbc.sql(DELETE_DOC_COMMENT_THREAD)
                .param("workspace_id", wsId)
                .param("doc_id", doc.id())
                .param("id", comment.id())
                .update();

        if (comment.parentId() == null) {
            cancelTasksForDocThread(doc.id(), comment.id());
        }

        publishDocEvent(
                actor,
                "doc_comment:changed",
                doc.visibility(),
                doc.ownerId(),
                Map.of("doc_id", doc.id().toString(), "comment_id", comment.id().toString()));
    }

    // =========================================================================
    // Internal Doc Helpers (Folders, Visibility, Task Cancellations, Notifications, Agent Triggers)
    // =========================================================================

    private DocFolderView resolveTargetFolderInTx(
            UUID workspaceId, ActorContext actor, String rawId, String fieldName) {
        if (rawId == null || rawId.isEmpty()) {
            return null;
        }
        UUID parsed = WorkspaceModels.parseUuidOrBadRequest(rawId, fieldName);
        DocFolderView folder = jdbc.sql(GET_DOC_FOLDER)
                .param("id", parsed)
                .param("workspace_id", workspaceId)
                .query((rs, row) -> DocFolderView.map(rs))
                .optional()
                .orElseThrow(() -> HttpFailure.error(400, "folder not found"));
        if (!actor.canSee(folder.visibility(), folder.ownerId())) {
            throw HttpFailure.error(400, "folder not found");
        }
        return folder;
    }

    private UUID requireDocVisibilityChange(
            ActorContext actor, String destVis, String noun, BooleanSupplier canReclaim) {
        if (!actor.isHumanActor()) {
            throw HttpFailure.error(403, "only humans can change " + noun + " visibility");
        }
        if ("workspace".equals(destVis)) {
            return null;
        }
        if (!canReclaim.getAsBoolean()) {
            throw HttpFailure.error(
                    403,
                    "only the creator, the creating agent's owner, or workspace owners and admins can make a "
                            + noun
                            + " private");
        }
        return actor.ctx().userId();
    }

    private boolean canReclaimDocItem(
            UUID workspaceId, UUID userId, String role, String createdByType, UUID createdById) {
        if ("owner".equals(role) || "admin".equals(role)) {
            return true;
        }
        if ("member".equals(createdByType) && userId.equals(createdById)) {
            return true;
        }
        if ("agent".equals(createdByType) && createdById != null) {
            UUID agentOwner = jdbc.sql("SELECT owner_id FROM agent WHERE id = :id AND workspace_id = :ws")
                    .param("id", createdById)
                    .param("ws", workspaceId)
                    .query((rs, row) -> rs.getObject("owner_id", UUID.class))
                    .optional()
                    .orElse(null);
            return userId.equals(agentOwner);
        }
        return false;
    }

    static boolean docFolderCreatesCycle(List<DocFolderView> folders, UUID folderId, UUID newParentId) {
        if (newParentId == null) {
            return false;
        }
        Map<UUID, UUID> parentOf = new HashMap<>(folders.size());
        for (DocFolderView f : folders) {
            parentOf.put(f.id(), f.parentId());
        }
        UUID cur = newParentId;
        for (int steps = 0; cur != null && steps <= folders.size(); steps++) {
            if (cur.equals(folderId)) {
                return true;
            }
            cur = parentOf.get(cur);
        }
        return false;
    }

    private void cancelTasksForDocExceptOriginator(UUID docId, UUID keepUserId) {
        try {
            List<TaskRecord> cancelled = transactions.execute(tx -> {
                List<TaskRecord> rows = jdbc.sql(CANCEL_TASKS_BY_DOC_EXCEPT_ORIGINATOR)
                        .param("doc_id", docId)
                        .param("owner_id", keepUserId, Types.OTHER)
                        .query((rs, row) -> TaskRecord.fromResultSet(rs))
                        .list();
                settleCancelledTasksInTx(rows);
                return rows;
            });
            afterDocTasksCancelled(cancelled);
        } catch (Exception e) {
            LOG.warn("Failed to cancel non-owner tasks for doc {}: {}", docId, e.getMessage());
        }
    }

    private void cancelTasksForDocThread(UUID docId, UUID docThreadId) {
        try {
            List<TaskRecord> cancelled = transactions.execute(tx -> {
                List<TaskRecord> rows = jdbc.sql(CANCEL_TASKS_BY_DOC_THREAD)
                        .param("doc_id", docId)
                        .param("doc_thread_id", docThreadId)
                        .query((rs, row) -> TaskRecord.fromResultSet(rs))
                        .list();
                settleCancelledTasksInTx(rows);
                return rows;
            });
            afterDocTasksCancelled(cancelled);
        } catch (Exception e) {
            LOG.warn("Failed to cancel doc thread tasks for doc {} thread {}: {}", docId, docThreadId, e.getMessage());
        }
    }

    private void settleCancelledTasksInTx(List<TaskRecord> cancelled) {
        if (cancelled == null || cancelled.isEmpty()) {
            return;
        }
        Object[] ids = cancelled.stream().map(TaskRecord::id).toArray();
        jdbc.sql(SETTLE_TERMINAL_SUPPLEMENTS)
                .param("task_ids", new SqlArrayValue("uuid", ids))
                .update();
        for (TaskRecord task : cancelled) {
            if (!task.deliveredCommentIds().isEmpty()) {
                jdbc.sql(SETTLE_DELEGATED_FAILURE_RECOVERIES)
                        .param("task_id", task.id())
                        .update();
            }
            if (task.chatSessionId() != null) {
                jdbc.sql(ADVANCE_CANCELLED_CHAT_SESSION_POINTER)
                        .param("task_id", task.id())
                        .update();
            }
        }
    }

    private void afterDocTasksCancelled(List<TaskRecord> cancelled) {
        if (cancelled == null || cancelled.isEmpty()) {
            return;
        }
        Set<UUID> agents = new LinkedHashSet<>();
        for (TaskRecord row : cancelled) {
            try {
                jdbc.sql(DELETE_TASK_TOKENS_BY_TASK).param("task_id", row.id()).update();
            } catch (Exception ignored) {
            }
            agents.add(row.agentId());
            UUID wsId = jdbc.sql("SELECT workspace_id FROM agent WHERE id = :id")
                    .param("id", row.agentId())
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (wsId != null) {
                Map<String, Object> payload = new LinkedHashMap<>();
                payload.put("task_id", row.id().toString());
                payload.put("agent_id", row.agentId().toString());
                if (row.docId() != null) {
                    payload.put("doc_id", row.docId().toString());
                }
                payload.put("status", row.status());
                WorkspaceEvent.publish(events, new WorkspaceEvent("task:cancelled", wsId, "system", null, payload, null));
            }
        }
        for (UUID agentId : agents) {
            try {
                taskQueue.reconcileAgentStatus(agentId);
            } catch (Exception ignored) {
            }
        }
    }

    private void notifyDocCommentBestEffort(
            ActorContext actor, DocView doc, DocCommentView root, DocCommentView comment) {
        try {
            List<Mention> mentions = MentionParser.parse(comment.content());
            Set<UUID> mentionedMembers = new LinkedHashSet<>();
            for (Mention m : mentions) {
                if ("member".equals(m.type())) {
                    try {
                        UUID uid = UUID.fromString(m.id());
                        if (!uid.equals(comment.authorId())) {
                            mentionedMembers.add(uid);
                        }
                    } catch (IllegalArgumentException ignored) {
                    }
                }
            }
            Set<UUID> participants = new LinkedHashSet<>();
            List<UUID> participantRows = jdbc.sql(LIST_DOC_THREAD_PARTICIPANTS)
                    .param("workspace_id", doc.workspaceId())
                    .param("doc_id", doc.id())
                    .param("root_id", root.id())
                    .query(UUID.class)
                    .list();
            for (UUID uid : participantRows) {
                if (!uid.equals(comment.authorId()) && !mentionedMembers.contains(uid)) {
                    participants.add(uid);
                }
            }

            String detailsJson = json.writeValueAsString(Map.of(
                    "doc_id", doc.id().toString(),
                    "thread_id", root.id().toString(),
                    "comment_id", comment.id().toString(),
                    "quote", firstCodePoints(root.anchorQuote(), 200)));
            String body = firstCodePoints(comment.content(), 500);

            for (UUID recipientId : mentionedMembers) {
                deliverDocInboxItem(actor, doc, recipientId, "doc_mentioned", "mentions", body, detailsJson);
            }
            for (UUID recipientId : participants) {
                deliverDocInboxItem(actor, doc, recipientId, "doc_comment", "comments", body, detailsJson);
            }
        } catch (Exception e) {
            LOG.warn("Failed to deliver doc comment notifications for doc {}: {}", doc.id(), e.getMessage());
        }
    }

    private void deliverDocInboxItem(
            ActorContext actor,
            DocView doc,
            UUID recipientUserId,
            String inboxType,
            String prefCategory,
            String body,
            String detailsJson) {
        if ("private".equals(doc.visibility()) && !recipientUserId.equals(doc.ownerId())) {
            return;
        }
        String role = jdbc.sql("""
                SELECT role FROM member
                WHERE workspace_id = :ws AND user_id = :u AND role IN ('owner', 'admin', 'member', 'guest')
                """)
                .param("ws", doc.workspaceId())
                .param("u", recipientUserId)
                .query(String.class)
                .optional()
                .orElse(null);
        if (role == null || "guest".equals(role)) {
            return;
        }

        // Respect notification_preference (in_app).
        String prefsJson = jdbc.sql("""
                SELECT preferences::text AS prefs
                FROM notification_preference
                WHERE user_id = :u AND workspace_id = :ws
                """)
                .param("u", recipientUserId)
                .param("ws", doc.workspaceId())
                .query(String.class)
                .optional()
                .orElse(null);
        if (prefsJson != null) {
            try {
                JsonNode node = json.readTree(prefsJson);
                JsonNode cat = node.get(prefCategory);
                if (cat != null && cat.has("in_app") && !cat.get("in_app").asBoolean(true)) {
                    return;
                }
            } catch (Exception ignored) {
            }
        }
        Timestamp snoozedUntil = null;

        UUID itemId = UuidV7.next();
        Map<String, Object> itemPayload = jdbc.sql("""
                INSERT INTO inbox_item (
                    id, workspace_id, recipient_type, recipient_id, type, severity,
                    issue_id, title, body, actor_type, actor_id, details, snoozed_until
                ) VALUES (
                    :id, :ws, 'member', :recipient_id, :type, 'info',
                    NULL, :title, :body, :actor_type, :actor_id, CAST(:details AS jsonb), :snoozed_until
                )
                RETURNING id, workspace_id, recipient_type, recipient_id, type, severity,
                          issue_id, title, body, read, archived, snoozed_until,
                          actor_type, actor_id, details::text AS details_text, created_at
                """)
                .param("id", itemId)
                .param("ws", doc.workspaceId())
                .param("recipient_id", recipientUserId)
                .param("type", inboxType)
                .param("title", doc.title())
                .param("body", body)
                .param("actor_type", actor.actorType())
                .param("actor_id", actor.actorId())
                .param("details", detailsJson)
                .param("snoozed_until", snoozedUntil, Types.TIMESTAMP_WITH_TIMEZONE)
                .query((rs, row) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", rs.getObject("id", UUID.class).toString());
                    m.put("workspace_id", rs.getObject("workspace_id", UUID.class).toString());
                    m.put("recipient_type", rs.getString("recipient_type"));
                    m.put("recipient_id", rs.getObject("recipient_id", UUID.class).toString());
                    m.put("type", rs.getString("type"));
                    m.put("severity", rs.getString("severity"));
                    m.put("issue_id", null);
                    m.put("title", rs.getString("title"));
                    m.put("body", rs.getString("body"));
                    m.put("read", rs.getBoolean("read"));
                    m.put("archived", rs.getBoolean("archived"));
                    Timestamp snz = rs.getTimestamp("snoozed_until");
                    m.put("snoozed_until", snz == null ? null : ReadContext.timestamp(snz));
                    m.put("actor_type", rs.getString("actor_type"));
                    UUID aid = rs.getObject("actor_id", UUID.class);
                    m.put("actor_id", aid == null ? null : aid.toString());
                    try {
                        m.put("details", json.readTree(rs.getString("details_text")));
                    } catch (Exception e) {
                        m.put("details", Map.of());
                    }
                    m.put("created_at", ReadContext.timestamp(rs.getTimestamp("created_at")));
                    return m;
                })
                .single();

        String eventType = snoozedUntil != null ? "inbox:snoozed" : "inbox:new";
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        eventType,
                        doc.workspaceId(),
                        actor.actorType(),
                        actor.actorId(),
                        Map.of("item", itemPayload),
                        recipientUserId));
    }

    private void triggerDocCommentAgentsBestEffort(
            ActorContext actor,
            DocView doc,
            DocCommentView root,
            DocCommentView replyTo,
            DocCommentView comment) {
        List<UUID> agentIds = resolveDocCommentAgentTargets(actor, doc, root, replyTo, comment);
        if (agentIds.isEmpty()) {
            return;
        }
        UUID originatorUserId = resolveInvokeOriginator(actor);
        Set<UUID> seen = new LinkedHashSet<>();
        for (UUID agentId : agentIds) {
            if (!seen.add(agentId)) {
                continue;
            }
            try {
                AgentCheckRow agent = jdbc.sql("""
                        SELECT id, workspace_id, owner_id, runtime_id, archived_at, visibility, permission_mode
                        FROM agent
                        WHERE id = :id AND workspace_id = :ws
                        """)
                        .param("id", agentId)
                        .param("ws", doc.workspaceId())
                        .query((rs, row) -> new AgentCheckRow(
                                rs.getObject("id", UUID.class),
                                rs.getObject("workspace_id", UUID.class),
                                rs.getObject("owner_id", UUID.class),
                                rs.getObject("runtime_id", UUID.class),
                                rs.getTimestamp("archived_at"),
                                rs.getString("visibility"),
                                rs.getString("permission_mode")))
                        .optional()
                        .orElse(null);
                if (agent == null || agent.archivedAt() != null || agent.runtimeId() == null) {
                    continue;
                }
                if (!canInvokeAgent(agent, actor, originatorUserId)) {
                    continue;
                }
                if ("private".equals(doc.visibility())) {
                    if (doc.ownerId() == null || !doc.ownerId().equals(originatorUserId)) {
                        continue;
                    }
                    if (agent.ownerId() != null && !agent.ownerId().equals(doc.ownerId())) {
                        continue;
                    }
                }
                taskQueue.enqueueDocTask(
                        new DocTaskEnqueueRequest(doc.workspaceId(), doc.id(), comment.id(), agent.id()));
            } catch (Exception e) {
                LOG.warn("Failed to enqueue doc comment task for agent {} on doc {}: {}", agentId, doc.id(), e.getMessage());
            }
        }
    }

    private List<UUID> resolveDocCommentAgentTargets(
            ActorContext actor,
            DocView doc,
            DocCommentView root,
            DocCommentView replyTo,
            DocCommentView comment) {
        List<Mention> mentions = MentionParser.parse(comment.content());
        List<UUID> explicitAgents = new ArrayList<>();
        boolean hasMember = false;
        boolean hasAgentOrSquad = false;
        boolean hasAll = false;
        for (Mention m : mentions) {
            if ("member".equals(m.type())) {
                hasMember = true;
            } else if ("agent".equals(m.type()) || "squad".equals(m.type())) {
                hasAgentOrSquad = true;
            } else if ("all".equals(m.type())) {
                hasAll = true;
            }
            if ("agent".equals(m.type())) {
                try {
                    UUID aid = UUID.fromString(m.id());
                    if ("agent".equals(actor.actorType()) && aid.equals(actor.actorId())) {
                        continue;
                    }
                    explicitAgents.add(aid);
                } catch (IllegalArgumentException ignored) {
                }
            }
        }
        if (!explicitAgents.isEmpty()) {
            return explicitAgents;
        }
        if (!"member".equals(actor.actorType())
                || comment.parentId() == null
                || hasMember
                || hasAgentOrSquad
                || hasAll) {
            return List.of();
        }
        if (replyTo != null && "agent".equals(replyTo.authorType())) {
            return List.of(replyTo.authorId());
        }
        return jdbc.sql(GET_DOC_THREAD_CONTINUATION_AGENT)
                .param("doc_id", doc.id())
                .param("doc_thread_id", root.id())
                .param("workspace_id", doc.workspaceId())
                .query(UUID.class)
                .optional()
                .map(List::of)
                .orElse(List.of());
    }

    private UUID resolveInvokeOriginator(ActorContext actor) {
        if ("member".equals(actor.actorType())) {
            return actor.actorId();
        }
        if (actor.sourceTaskId() != null) {
            return jdbc.sql("SELECT originator_user_id FROM agent_task_queue WHERE id = :id")
                    .param("id", actor.sourceTaskId())
                    .query((rs, row) -> rs.getObject("originator_user_id", UUID.class))
                    .optional()
                    .orElse(null);
        }
        return null;
    }

    private boolean canInvokeAgent(AgentCheckRow agent, ActorContext actor, UUID originatorUserId) {
        UUID effectiveUser = "member".equals(actor.actorType()) ? actor.actorId() : originatorUserId;
        boolean isWorkspaceMember = false;
        if (effectiveUser != null) {
            String role = jdbc.sql("SELECT role FROM member WHERE workspace_id = :ws AND user_id = :u")
                    .param("ws", agent.workspaceId())
                    .param("u", effectiveUser)
                    .query(String.class)
                    .optional()
                    .orElse(null);
            if (role == null || "guest".equals(role)) {
                return false;
            }
            isWorkspaceMember = true;
        }
        if (effectiveUser != null && effectiveUser.equals(agent.ownerId())) {
            return true;
        }
        if (!"public_to".equals(agent.permissionMode())) {
            return false;
        }
        boolean workspaceBroad = "agent".equals(actor.actorType()) || "system".equals(actor.actorType());
        record InvTarget(String targetType, UUID targetId) {}
        List<InvTarget> targets = jdbc.sql("SELECT target_type, target_id FROM agent_invocation_target WHERE agent_id = :agent_id")
                .param("agent_id", agent.id())
                .query((rs, row) -> new InvTarget(rs.getString("target_type"), rs.getObject("target_id", UUID.class)))
                .list();
        for (InvTarget t : targets) {
            if ("workspace".equals(t.targetType())) {
                if (isWorkspaceMember || workspaceBroad) {
                    return true;
                }
            } else if ("member".equals(t.targetType())) {
                if (effectiveUser != null && effectiveUser.equals(t.targetId())) {
                    return true;
                }
            }
        }
        return false;
    }

    private void publishDocEvent(
            ActorContext actor, String eventType, String visibility, UUID ownerId, Map<String, Object> payload) {
        UUID privateTarget = "private".equals(visibility) ? ownerId : null;
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(eventType, actor.workspaceId(), actor.actorType(), actor.actorId(), payload, privateTarget));
    }

    private static boolean isValidDocVisibility(String vis) {
        return "workspace".equals(vis) || "private".equals(vis);
    }

    private static String stripNulls(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(raw.length());
        raw.codePoints().filter(cp -> cp != 0).forEach(cp ->
                sb.appendCodePoint(cp >= Character.MIN_SURROGATE && cp <= Character.MAX_SURROGATE ? 0xfffd : cp));
        return sb.toString();
    }

    private static String firstCodePoints(String s, int limit) {
        if (s == null || s.isEmpty()) {
            return "";
        }
        int total = s.codePointCount(0, s.length());
        if (total <= limit) {
            return s;
        }
        return s.substring(0, s.offsetByCodePoints(0, limit));
    }

    private static String lastCodePoints(String s, int limit) {
        if (s == null || s.isEmpty()) {
            return "";
        }
        int total = s.codePointCount(0, s.length());
        if (total <= limit) {
            return s;
        }
        int start = s.offsetByCodePoints(0, total - limit);
        return s.substring(start);
    }
}
