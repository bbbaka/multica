package ai.multica.server.issues;

import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.GoJson;
import ai.multica.server.RequestJson;
import ai.multica.server.UuidV7;
import ai.multica.server.collab.CollabResponseBody;
import ai.multica.server.config.PublicFeatureFlags;
import ai.multica.server.issues.AttachmentProjection.AttachmentView;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueActorSupport.RuntimeAccessCheck;
import ai.multica.server.issues.IssueDomainProjection.IssueRefView;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.issues.IssueDomainProjection.IssueRunOutcome;
import ai.multica.server.issues.IssueDomainProjection.IssueView;
import ai.multica.server.issues.IssueDomainProjection.LabelView;
import ai.multica.server.issues.IssueJsonSupport.ApplyEditsOutcome;
import ai.multica.server.issues.IssueJsonSupport.MergeResult;
import ai.multica.server.issues.IssueJsonSupport.ParsedObject;
import ai.multica.server.issues.IssueJsonSupport.TextEdit;
import ai.multica.server.issues.IssueWakeupSupport.CancelledWakeupTask;
import ai.multica.server.issues.IssueWorkflowSupport.ResolvedHandoff;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.storage.ObjectStorage;
import ai.multica.server.tasks.AttributionFailClosedException;
import ai.multica.server.tasks.DuplicatePendingTaskException;
import ai.multica.server.tasks.IssueHasBlockersException;
import ai.multica.server.tasks.IssueInTriageException;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.ProjectAccessDeniedException;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.TaskQueueException;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskRecord;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.GeneralSecurityException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements issue core writes, move, batch update/delete, quick-create, live description collab
 * tickets, and sequential description edits.
 */
@Service
class IssueWriteService {
    private static final Logger LOG = LoggerFactory.getLogger(IssueWriteService.class);
    private static final int ISSUE_BODY_MAX_BYTES = 3 * 4 * IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS + (128 << 10);
    private static final int DESCRIPTION_REVISIONS_KEPT = 50;
    private static final int COLLAB_STATE_MAX_BYTES = 2 << 20;
    private static final Base64.Encoder URL_BASE64 = Base64.getUrlEncoder().withoutPadding();

    private static final Set<String> VALID_PRIORITIES = Set.of("urgent", "high", "medium", "low", "none");
    private static final Set<String> MOVE_ALLOWED_FIELDS = Set.of(
            "status",
            "assignee_type",
            "assignee_id",
            "parent_issue_id",
            "project_id",
            "before_id",
            "after_id",
            "expected_revision",
            "stop_previous_assignee_runs");

    private static final SqlcQueries ISSUE_SQL = SqlcQueries.load("issue.sql");
    private static final SqlcQueries BLOCKER_SQL = SqlcQueries.load("issue_blocker.sql");
    private static final SqlcQueries COLLAB_SQL = SqlcQueries.load("issue_description_collab.sql");

    private static final String DELETE_ISSUE_SQL = ISSUE_SQL.statement("DeleteIssue", "id", "workspace_id");
    private static final String LOCK_BLOCKER_GRAPH = BLOCKER_SQL.statement("LockIssueBlockerGraph");
    private static final String ADD_ISSUE_BLOCKER = BLOCKER_SQL.statement("AddIssueBlocker");
    private static final String REMOVE_ISSUE_BLOCKER = BLOCKER_SQL.statement("RemoveIssueBlocker");
    private static final String GET_DESC_FOR_COLLAB =
            COLLAB_SQL.statement("GetIssueDescriptionForCollab", "issue_id");
    private static final String INSERT_DESC_REVISION =
            COLLAB_SQL.statement("InsertIssueDescriptionRevision");
    private static final String PRUNE_DESC_REVISIONS =
            COLLAB_SQL.statement("PruneIssueDescriptionRevisions");
    private static final String GET_DESC_REVISION_CONTENT =
            COLLAB_SQL.statement("GetIssueDescriptionRevisionContent");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final Environment env;
    private final ApplicationEventPublisher events;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final AttachmentProjection attachmentProjection;
    private final IssueWorkflowSupport workflows;
    private final IssueWakeupSupport wakeups;
    private final SourceContextService sourceContexts;
    private final ObjectStorage storage;
    private final TaskQueueService taskQueue;
    private final TaskWakeupBroadcaster wakeupBroadcaster;
    private final String collabEndpoint;
    private final String collabSecret;
    private final HttpClient collabHttpClient;

    IssueWriteService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            Environment env,
            ApplicationEventPublisher events,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            AttachmentProjection attachmentProjection,
            IssueWorkflowSupport workflows,
            IssueWakeupSupport wakeups,
            SourceContextService sourceContexts,
            ObjectStorage storage,
            TaskQueueService taskQueue,
            TaskWakeupBroadcaster wakeupBroadcaster) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.env = env;
        this.events = events;
        this.actors = actors;
        this.projection = projection;
        this.attachmentProjection = attachmentProjection;
        this.workflows = workflows;
        this.wakeups = wakeups;
        this.sourceContexts = sourceContexts;
        this.storage = storage;
        this.taskQueue = taskQueue;
        this.wakeupBroadcaster = wakeupBroadcaster;

        String rawUrl = env.getProperty("COLLAB_INTERNAL_URL", "").strip();
        String sec = env.getProperty("COLLAB_SECRET", "").strip();
        if (!rawUrl.isEmpty() && !sec.isEmpty()) {
            this.collabEndpoint = rawUrl.replaceFirst("/+$", "") + "/internal/documents/issue:";
            this.collabSecret = sec;
            this.collabHttpClient = HttpClient.newBuilder()
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();
        } else {
            this.collabEndpoint = "";
            this.collabSecret = "";
            this.collabHttpClient = null;
        }
    }

    // =========================================================================
    // Request / Response DTOs
    // =========================================================================

    record CreateIssueRequest(
            String title,
            String description,
            String status,
            String priority,
            String assigneeType,
            String assigneeId,
            String parentIssueId,
            String projectId,
            Double position,
            Integer stage,
            String startDate,
            String dueDate,
            List<String> labelIds,
            List<String> attachmentIds,
            List<String> blockedBy,
            List<String> blockedByIds,
            JsonNode metadata,
            JsonNode properties,
            Boolean allowDuplicate,
            Boolean suppressRun,
            Boolean prAutoCompleteDisabled,
            String handoffNote) {}

    record CreateIssueResponse(
            @JsonUnwrapped IssueView issue,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean prAutoCompleteDisabled) {}

    record UpdateIssueRequest(
            String title,
            String titleBase,
            String description,
            String descriptionBase,
            Long descriptionBaseRevision,
            String status,
            String priority,
            String assigneeType,
            String assigneeId,
            String parentIssueId,
            String projectId,
            Double position,
            Integer stage,
            String startDate,
            String dueDate,
            String duplicateOfIssueId,
            List<String> attachmentIds,
            List<String> blockedBy,
            List<String> blockedByIds,
            List<String> removeBlockedBy,
            JsonNode metadata,
            JsonNode properties,
            Long expectedRevision,
            Boolean suppressRun,
            Boolean stopPreviousAssigneeRuns,
            String handoffNote) {}

    record BatchLabelOps(List<String> add, List<String> remove, boolean clear) {}

    record BatchPropertyOps(Map<String, JsonNode> set, List<String> unset) {}

    record BatchUpdateRequest(
            List<String> issueIds,
            UpdateIssueRequest updates,
            BatchLabelOps labels,
            BatchPropertyOps properties,
            boolean dryRun) {}

    record BatchDeleteRequest(List<String> issueIds, boolean dryRun) {}

    record BatchIssueResult(
            String issueId,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String identifier,
            String outcome,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String code,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String message,
            @JsonInclude(JsonInclude.Include.NON_NULL) IssueRunOutcome runOutcome) {}

    record QuickCreateRequest(
            String prompt,
            String agentId,
            String squadId,
            String agentRuntimeId,
            String priority,
            String dueDate,
            String projectId,
            String parentIssueId,
            List<String> attachmentIds) {}

    record QuickCreateResponse(String taskId) {}

    record CollabTicketOptions(boolean state) {}

    record CollabTicketResponse(
            boolean enabled,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String token,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String document,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String expiresAt,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String state) {}

    record DescriptionEditInput(String oldText, String newText, Boolean replaceAll) {}

    record EditDescriptionRequest(
            List<DescriptionEditInput> edits, String message, Long expectedRevision) {}

    // =========================================================================
    // 1. POST /api/issues
    // =========================================================================

    CreateIssueResponse createIssue(HttpServletRequest request, ReadContext ctx) {
        ParsedObject parsed = IssueJsonSupport.parseObject(request, ISSUE_BODY_MAX_BYTES, true);
        CreateIssueRequest body = parsed.bind(CreateIssueRequest.class);
        Actor actor = actors.resolveActor(request, ctx);

        String title = sanitizeNullBytes(body.title()).strip();
        if (title.isEmpty()) {
            throw IssueApiException.badRequest("title is required");
        }
        IssueApiException.checkMaxChars("title", title, IssueApiException.ISSUE_TITLE_MAX_CHARS);
        String description = body.description() == null ? null : sanitizeNullBytes(body.description());
        IssueApiException.checkMaxChars("description", description, IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);

        String rawStatus = (body.status() == null || body.status().isBlank()) ? "todo" : body.status().strip();
        String statusKey = workflows.resolveActiveStatusOrThrow(ctx.workspaceId(), rawStatus).key();

        String priority = (body.priority() == null || body.priority().isBlank())
                ? "none"
                : body.priority().strip().toLowerCase(Locale.ROOT);
        if (!VALID_PRIORITIES.contains(priority)) {
            throw IssueApiException.badRequest(
                    "invalid priority \"" + priority + "\"; valid values: urgent, high, medium, low, none");
        }

        UUID projectId = IssueJsonSupport.parseOptionalUuid(body.projectId(), "project_id");
        if (projectId != null) {
            verifyProjectVisibleAndActive(ctx, projectId, false);
        }

        UUID parentIssueId = IssueJsonSupport.parseOptionalUuid(body.parentIssueId(), "parent_issue_id");
        if (parentIssueId != null) {
            IssueRow parent = projection.loadIssueById(ctx, parentIssueId);
            if (parent == null) {
                throw IssueApiException.badRequest("parent issue not found in this workspace");
            }
        }

        if (body.stage() != null && body.stage() < 1) {
            throw IssueApiException.badRequest("stage must be 1 or greater");
        }

        LocalDate startDate = parseOptionalDate(body.startDate(), "start_date");
        LocalDate dueDate = parseOptionalDate(body.dueDate(), "due_date");

        boolean explicitAssignee = (body.assigneeType() != null && !body.assigneeType().isBlank())
                || (body.assigneeId() != null && !body.assigneeId().isBlank());
        String assigneeType =
                (body.assigneeType() == null || body.assigneeType().isBlank()) ? null : body.assigneeType().strip();
        UUID assigneeId = IssueJsonSupport.parseOptionalUuid(body.assigneeId(), "assignee_id");
        validateAssigneePair(request, ctx, assigneeType, assigneeId);

        ResolvedHandoff handoff = workflows.applyProjectWorkflow(
                ctx.workspaceId(),
                projectId,
                null,
                statusKey,
                true,
                explicitAssignee,
                true,
                actor.type(),
                actor.id());
        if (handoff != null && !explicitAssignee) {
            assigneeType = handoff.assigneeType();
            assigneeId = handoff.assigneeId();
        }

        List<UUID> labelIds = parseUuidList(body.labelIds(), "label_ids");
        if (!labelIds.isEmpty()) {
            verifyLabelsExistInWorkspace(ctx.workspaceId(), labelIds);
        }
        List<UUID> attachmentIds = parseUuidList(body.attachmentIds(), "attachment_ids");
        List<UUID> blockerIds = parseUuidList(
                body.blockedBy() != null ? body.blockedBy() : body.blockedByIds(), "blocked_by");
        if (!blockerIds.isEmpty()) {
            verifyBlockerTargetsExist(ctx, null, blockerIds);
        }

        String metadataJson = normalizeMetadataJson(body.metadata());
        String propertiesJson = validateAndSerializeProperties(ctx.workspaceId(), body.properties(), null);
        double position = body.position() != null ? body.position() : 0.0;
        if (!Double.isFinite(position)) {
            throw IssueApiException.badRequest("invalid position");
        }

        if (!Boolean.TRUE.equals(body.allowDuplicate())) {
            checkActiveDuplicateOnCreate(ctx, title, projectId);
        }

        String finalAssigneeType = assigneeType;
        UUID finalAssigneeId = assigneeId;
        UUID requesterUserId = "member".equals(actor.type()) ? actor.userId() : null;

        IssueRow created = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());
            workflows.assertCustomStatusStillActiveInTx(ctx.workspaceId(), statusKey);

            int number = sourceContexts.allocateNextIssueNumberInTx(ctx.workspaceId());
            UUID issueId = UuidV7.next();

            IssueRow inserted = jdbc.sql("""
                    INSERT INTO issue (
                        id, workspace_id, number, title, description, status, priority,
                        assignee_type, assignee_id, creator_type, creator_id, requester_user_id,
                        parent_issue_id, project_id, position, stage, start_date, due_date,
                        metadata, properties
                    ) VALUES (
                        :id, :workspace_id, :number, :title, :description, :status, :priority,
                        :assignee_type, :assignee_id, :creator_type, :creator_id, :requester_user_id,
                        :parent_issue_id, :project_id, :position, :stage, :start_date, :due_date,
                        :metadata::jsonb, :properties::jsonb
                    )
                    RETURNING *
                    """)
                    .param("id", issueId)
                    .param("workspace_id", ctx.workspaceId())
                    .param("number", number)
                    .param("title", title)
                    .param("description", description, Types.VARCHAR)
                    .param("status", statusKey)
                    .param("priority", priority)
                    .param("assignee_type", finalAssigneeType, Types.VARCHAR)
                    .param("assignee_id", finalAssigneeId, Types.OTHER)
                    .param("creator_type", actor.type())
                    .param("creator_id", actor.id())
                    .param("requester_user_id", requesterUserId, Types.OTHER)
                    .param("parent_issue_id", parentIssueId, Types.OTHER)
                    .param("project_id", projectId, Types.OTHER)
                    .param("position", position)
                    .param("stage", body.stage(), Types.INTEGER)
                    .param("start_date", startDate, Types.DATE)
                    .param("due_date", dueDate, Types.DATE)
                    .param("metadata", metadataJson)
                    .param("properties", propertiesJson)
                    .query(projection::readIssueRow)
                    .single();

            if (description != null && !description.isEmpty()) {
                recordDescriptionRevisionInTx(
                        inserted.id(),
                        inserted.workspaceId(),
                        inserted.descriptionRevision() == null ? 1L : inserted.descriptionRevision(),
                        description);
            }

            if (Boolean.TRUE.equals(body.prAutoCompleteDisabled())) {
                jdbc.sql("""
                        INSERT INTO issue_pr_automation (
                            issue_id, workspace_id, auto_complete_disabled, updated_by_type, updated_by_id
                        ) VALUES (?, ?, TRUE, ?, ?)
                        ON CONFLICT (issue_id) DO UPDATE SET auto_complete_disabled = TRUE, updated_at = now()
                        """)
                        .params(inserted.id(), ctx.workspaceId(), actor.type(), actor.id())
                        .update();
            }

            if (!labelIds.isEmpty()) {
                for (UUID lid : labelIds) {
                    jdbc.sql("""
                            INSERT INTO issue_to_label (issue_id, label_id)
                            VALUES (?, ?)
                            ON CONFLICT DO NOTHING
                            """)
                            .params(inserted.id(), lid)
                            .update();
                }
            }

            if (!blockerIds.isEmpty()) {
                jdbc.sql(LOCK_BLOCKER_GRAPH).param("workspace_id", ctx.workspaceId()).query((rs, i) -> true).optional();
                for (UUID bid : blockerIds) {
                    jdbc.sql(ADD_ISSUE_BLOCKER)
                            .param("workspace_id", ctx.workspaceId())
                            .param("issue_id", inserted.id())
                            .param("blocker_issue_id", bid)
                            .param("created_by_type", actor.type())
                            .param("created_by_id", actor.id())
                            .update();
                }
            }

            if (!attachmentIds.isEmpty()) {
                bindUnboundAttachmentsToIssueInTx(ctx.workspaceId(), actor, inserted.id(), attachmentIds);
            }

            return inserted;
        });

        if (created.parentIssueId() != null) {
            wakeups.processChildEventsPostCommit(ctx.workspaceId(), created.parentIssueId());
        }

        BusinessEvent.ISSUE_CREATED.record(events, "manual", request.getHeader("X-Client-Platform"));
        actors.publishDomainEvent(new WorkspaceEvent(
                "issue:created",
                ctx.workspaceId(),
                actor.type(),
                actor.id(),
                Map.of("issue", projection.projectIssueUnfiltered(ctx.workspaceId(), created)),
                null));

        String handoffNote = body.handoffNote() != null
                ? body.handoffNote()
                : (handoff != null ? handoff.brief() : null);
        IssueRunOutcome runOutcome = maybeDispatchAssigneeRun(
                request,
                ctx,
                actor,
                created,
                true,
                true,
                handoff != null,
                Boolean.TRUE.equals(body.suppressRun()),
                handoffNote);

        List<AttachmentView> files = attachmentProjection.byIssue(ctx.workspaceId(), created.id(), request);
        IssueView view = projection.projectIssue(ctx, created, true, files, runOutcome);
        return new CreateIssueResponse(view, Boolean.TRUE.equals(body.prAutoCompleteDisabled()));
    }

    // =========================================================================
    // 2. PUT /api/issues/{id}
    // =========================================================================

    IssueView updateIssue(HttpServletRequest request, ReadContext ctx, String issueKey) {
        ParsedObject parsed = IssueJsonSupport.parseObject(request, ISSUE_BODY_MAX_BYTES, false);
        return updateIssueFromParsed(request, ctx, issueKey, parsed);
    }

    IssueView updateIssueFromParsed(
            HttpServletRequest request, ReadContext ctx, String issueKey, ParsedObject parsed) {
        IssueRow initial = projection.loadIssueOrThrow(ctx, issueKey);
        UpdateIssueRequest body = parsed.bind(UpdateIssueRequest.class);
        Actor actor = actors.resolveActor(request, ctx);

        if (body.expectedRevision() != null && body.expectedRevision() < 1) {
            throw IssueApiException.badRequest("expected_revision must be a positive integer");
        }

        if (parsed.has("title")) {
            if (parsed.isNull("title") || sanitizeNullBytes(body.title()).strip().isEmpty()) {
                throw IssueApiException.badRequest("title cannot be empty");
            }
            IssueApiException.checkMaxChars(
                    "title", sanitizeNullBytes(body.title()).strip(), IssueApiException.ISSUE_TITLE_MAX_CHARS);
        }
        if (parsed.has("description") && !parsed.isNull("description")) {
            String desc = sanitizeNullBytes(body.description());
            int existingLen = initial.description() == null
                    ? 0
                    : initial.description().codePointCount(0, initial.description().length());
            if (desc.codePointCount(0, desc.length())
                    > Math.max(IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS, existingLen)) {
                IssueApiException.checkMaxChars(
                        "description", desc, IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);
            }
        }

        String preResolvedStatus = null;
        if (parsed.has("status")) {
            if (parsed.isNull("status") || body.status() == null || body.status().isBlank()) {
                throw IssueApiException.badRequest("status cannot be empty");
            }
            workflows.guardAgentWorkflowStepFence(actor, initial);
            preResolvedStatus = workflows.resolveActiveStatusOrThrow(ctx.workspaceId(), body.status()).key();
        }

        String preResolvedPriority = null;
        if (parsed.has("priority")) {
            if (parsed.isNull("priority") || body.priority() == null || body.priority().isBlank()) {
                throw IssueApiException.badRequest("priority cannot be empty");
            }
            preResolvedPriority = body.priority().strip().toLowerCase(Locale.ROOT);
            if (!VALID_PRIORITIES.contains(preResolvedPriority)) {
                throw IssueApiException.badRequest(
                        "invalid priority \"" + preResolvedPriority
                                + "\"; valid values: urgent, high, medium, low, none");
            }
        }

        UUID targetProjectId = initial.projectId();
        boolean projectTouched = parsed.has("project_id");
        if (projectTouched) {
            if (parsed.isNull("project_id") || body.projectId() == null || body.projectId().isBlank()) {
                targetProjectId = null;
            } else {
                targetProjectId = IssueJsonSupport.parseUuidOrBadRequest(body.projectId(), "project_id");
                boolean movingIntoProject = !Objects.equals(targetProjectId, initial.projectId());
                verifyProjectVisibleAndActive(ctx, targetProjectId, !movingIntoProject);
            }
        }

        UUID targetParentId = initial.parentIssueId();
        boolean parentTouched = parsed.has("parent_issue_id");
        if (parentTouched) {
            if (parsed.isNull("parent_issue_id")
                    || body.parentIssueId() == null
                    || body.parentIssueId().isBlank()) {
                targetParentId = null;
            } else {
                targetParentId = IssueJsonSupport.parseUuidOrBadRequest(body.parentIssueId(), "parent_issue_id");
                validateParentNoCycle(ctx, initial.id(), targetParentId);
            }
        }

        Integer targetStage = initial.stage();
        boolean stageTouched = parsed.has("stage");
        if (stageTouched) {
            if (parsed.isNull("stage")) {
                targetStage = null;
            } else {
                if (body.stage() == null || body.stage() < 1) {
                    throw IssueApiException.badRequest("stage must be 1 or greater");
                }
                targetStage = body.stage();
            }
        }

        boolean startDateTouched = parsed.has("start_date");
        LocalDate targetStartDate = startDateTouched && !parsed.isNull("start_date")
                ? parseOptionalDate(body.startDate(), "start_date")
                : null;
        boolean dueDateTouched = parsed.has("due_date");
        LocalDate targetDueDate = dueDateTouched && !parsed.isNull("due_date")
                ? parseOptionalDate(body.dueDate(), "due_date")
                : null;

        boolean duplicateTouched = parsed.has("duplicate_of_issue_id");
        UUID targetDuplicateId = null;
        if (duplicateTouched && !parsed.isNull("duplicate_of_issue_id") && body.duplicateOfIssueId() != null) {
            targetDuplicateId =
                    IssueJsonSupport.parseUuidOrBadRequest(body.duplicateOfIssueId(), "duplicate_of_issue_id");
            if (targetDuplicateId.equals(initial.id())) {
                throw IssueApiException.badRequest("an issue cannot be a duplicate of itself");
            }
            if (!parsed.has("status")) {
                preResolvedStatus = "cancelled";
            } else if (!"cancelled".equals(preResolvedStatus)) {
                throw IssueApiException.badRequest("a duplicate issue must have status cancelled");
            }
        }

        boolean assigneeTouched = parsed.has("assignee_type") || parsed.has("assignee_id");
        String explicitAssigneeType = initial.assigneeType();
        UUID explicitAssigneeId = initial.assigneeId();
        if (assigneeTouched) {
            explicitAssigneeType = parsed.has("assignee_type") && !parsed.isNull("assignee_type")
                    ? (body.assigneeType() == null || body.assigneeType().isBlank()
                            ? null
                            : body.assigneeType().strip())
                    : (parsed.has("assignee_type") ? null : initial.assigneeType());
            explicitAssigneeId = parsed.has("assignee_id") && !parsed.isNull("assignee_id")
                    ? IssueJsonSupport.parseOptionalUuid(body.assigneeId(), "assignee_id")
                    : (parsed.has("assignee_id") ? null : initial.assigneeId());
            validateAssigneePair(request, ctx, explicitAssigneeType, explicitAssigneeId);
        }

        String effectiveTargetStatus = preResolvedStatus != null ? preResolvedStatus : initial.status();
        boolean enterOnProjectMove = projectTouched && !Objects.equals(targetProjectId, initial.projectId());
        ResolvedHandoff handoff = workflows.applyProjectWorkflow(
                ctx.workspaceId(),
                targetProjectId,
                initial.status(),
                effectiveTargetStatus,
                preResolvedStatus != null,
                assigneeTouched,
                enterOnProjectMove,
                initial.creatorType(),
                initial.creatorId());

        if (handoff != null && !assigneeTouched) {
            explicitAssigneeType = handoff.assigneeType();
            explicitAssigneeId = handoff.assigneeId();
        }

        boolean blockersReplace = parsed.has("blocked_by") || parsed.has("blocked_by_ids");
        boolean blockersRemove = parsed.has("remove_blocked_by");
        List<UUID> newBlockers = blockersReplace
                ? parseUuidList(
                        body.blockedBy() != null ? body.blockedBy() : body.blockedByIds(), "blocked_by")
                : List.of();
        List<UUID> removeBlockers =
                blockersRemove ? parseUuidList(body.removeBlockedBy(), "remove_blocked_by") : List.of();
        if (blockersReplace && !newBlockers.isEmpty()) {
            verifyBlockerTargetsExist(ctx, initial.id(), newBlockers);
        }

        List<UUID> attachmentIds = parseUuidList(body.attachmentIds(), "attachment_ids");

        // Live collab fast-path when description is the sole collaborative write and service is enabled.
        if (isLiveCollabActive()
                && parsed.has("description")
                && !parsed.isNull("description")
                && body.expectedRevision() == null
                && onlyDescriptionKeys(parsed)) {
            IssueView liveView = tryLiveCollabDescriptionWrite(
                    ctx, actor, initial, body);
            if (liveView != null) {
                return liveView;
            }
        }

        String finalStatus = preResolvedStatus;
        String finalPriority = preResolvedPriority;
        UUID finalProjectId = targetProjectId;
        UUID finalParentId = targetParentId;
        Integer finalStage = targetStage;
        UUID finalDuplicateId = targetDuplicateId;
        String finalAssigneeType = explicitAssigneeType;
        UUID finalAssigneeId = explicitAssigneeId;

        record UpdateTxResult(
                IssueRow prev,
                IssueRow updated,
                List<CancelledWakeupTask> cancelledWakeups,
                boolean attachmentsChanged,
                List<UUID> addedBlockers,
                List<UUID> removedBlockers) {}

        UpdateTxResult txResult = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());
            if (finalStatus != null) {
                workflows.assertCustomStatusStillActiveInTx(ctx.workspaceId(), finalStatus);
            }

            if (duplicateTouched && finalDuplicateId != null) {
                lockAndValidateDuplicateMarkInTx(ctx.workspaceId(), initial.id(), finalDuplicateId);
            }

            IssueRow locked = jdbc.sql("""
                    SELECT * FROM issue
                    WHERE id = ? AND workspace_id = ?
                    FOR UPDATE
                    """)
                    .params(initial.id(), ctx.workspaceId())
                    .query(projection::readIssueRow)
                    .optional()
                    .orElseThrow(() -> IssueApiException.notFound("issue not found"));

            if (body.expectedRevision() != null && locked.revision() != body.expectedRevision()) {
                throw revisionConflict("issue", locked.id(), body.expectedRevision(), locked.revision());
            }

            String nextTitle = locked.title();
            if (parsed.has("title")) {
                String incomingTitle = sanitizeNullBytes(body.title()).strip();
                if (body.titleBase() != null
                        && !locked.title().equals(sanitizeNullBytes(body.titleBase()))
                        && !locked.title().equals(incomingTitle)) {
                    throw editConflict("issue", locked.id());
                }
                nextTitle = incomingTitle;
            }

            String nextDescription = locked.description();
            boolean descriptionChangedInTx = false;
            if (parsed.has("description")) {
                String incomingDesc = parsed.isNull("description") ? null : sanitizeNullBytes(body.description());
                String currentDesc = locked.description() == null ? "" : locked.description();
                if (incomingDesc != null && body.descriptionBaseRevision() != null) {
                    long curDescRev = locked.descriptionRevision() == null ? 0L : locked.descriptionRevision();
                    if (body.descriptionBaseRevision() != curDescRev) {
                        String baseContent = loadDescriptionRevisionContent(
                                locked.id(), body.descriptionBaseRevision());
                        if (baseContent == null) {
                            throw revisionConflict(
                                    "issue_description",
                                    locked.id(),
                                    body.descriptionBaseRevision(),
                                    curDescRev);
                        }
                        MergeResult merged =
                                IssueJsonSupport.threeWayMerge(baseContent, currentDesc, incomingDesc);
                        if (!merged.clean()) {
                            Map<String, Object> conflictBody = new LinkedHashMap<>();
                            conflictBody.put(
                                    "error", "the description overlaps edits made since its base revision");
                            conflictBody.put("code", "issue_description_merge_conflict");
                            conflictBody.put("conflicts", merged.conflicts());
                            conflictBody.put("actual_revision", curDescRev);
                            conflictBody.put("content", currentDesc);
                            throw IssueApiException.conflict(conflictBody);
                        }
                        incomingDesc = merged.merged();
                        IssueApiException.checkMaxChars(
                                "description", incomingDesc, IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);
                    }
                } else if (incomingDesc != null
                        && body.descriptionBase() != null
                        && !currentDesc.equals(sanitizeNullBytes(body.descriptionBase()))
                        && !currentDesc.equals(incomingDesc)) {
                    MergeResult merged = IssueJsonSupport.threeWayMerge(
                            sanitizeNullBytes(body.descriptionBase()), currentDesc, incomingDesc);
                    if (!merged.clean()) {
                        throw editConflict("issue", locked.id());
                    }
                    incomingDesc = merged.merged();
                }
                nextDescription = incomingDesc;
                descriptionChangedInTx = !Objects.equals(locked.description(), nextDescription);
            }

            String nextStatus = finalStatus != null ? finalStatus : locked.status();
            String nextPriority = finalPriority != null ? finalPriority : locked.priority();
            String nextAssigneeType = (assigneeTouched || handoff != null)
                    ? finalAssigneeType
                    : locked.assigneeType();
            UUID nextAssigneeId =
                    (assigneeTouched || handoff != null) ? finalAssigneeId : locked.assigneeId();
            if (nextAssigneeId != null && (handoff != null || !Objects.equals(nextAssigneeId, locked.assigneeId())
                    || !Objects.equals(nextAssigneeType, locked.assigneeType()))) {
                WakeupWrite.handedTo(jdbc,
                        workflows.resolveAssigneeAgentId(ctx.workspaceId(), nextAssigneeType, nextAssigneeId));
            }
            UUID nextParentId = parentTouched ? finalParentId : locked.parentIssueId();
            UUID nextProjectId = projectTouched ? finalProjectId : locked.projectId();
            Integer nextStage = stageTouched ? finalStage : locked.stage();
            LocalDate nextStart = startDateTouched
                    ? targetStartDate
                    : parseOptionalDate(locked.startDate(), "start_date");
            LocalDate nextDue = dueDateTouched
                    ? targetDueDate
                    : parseOptionalDate(locked.dueDate(), "due_date");

            UUID nextDuplicateId = locked.duplicateOfIssueId();
            if (duplicateTouched) {
                nextDuplicateId = finalDuplicateId;
            } else if (finalStatus != null && !"cancelled".equals(finalStatus)) {
                nextDuplicateId = null;
            }

            double nextPosition = parsed.has("position") && body.position() != null
                    ? body.position()
                    : locked.position().doubleValue();
            if (!Double.isFinite(nextPosition)) {
                throw IssueApiException.badRequest("invalid position");
            }

            String nextMetadata = parsed.has("metadata")
                    ? normalizeMetadataJson(body.metadata())
                    : locked.metadata().toString();
            String nextProperties = parsed.has("properties")
                    ? validateAndSerializeProperties(ctx.workspaceId(), body.properties(), locked.properties())
                    : locked.properties().toString();

            List<UUID> addedBlockers = new ArrayList<>();
            List<UUID> removedBlockers = new ArrayList<>();
            if (blockersReplace || blockersRemove) {
                jdbc.sql(LOCK_BLOCKER_GRAPH)
                        .param("workspace_id", ctx.workspaceId())
                        .query((rs, i) -> true)
                        .optional();
                Set<UUID> existingBlockers = new LinkedHashSet<>(jdbc.sql("""
                        SELECT blocker_issue_id FROM issue_blocker
                        WHERE workspace_id = ? AND issue_id = ?
                        """)
                        .params(ctx.workspaceId(), locked.id())
                        .query(UUID.class)
                        .list());

                if (blockersReplace) {
                    Set<UUID> desired = new LinkedHashSet<>(newBlockers);
                    for (UUID cand : desired) {
                        if (!existingBlockers.contains(cand)) {
                            ensureNoBlockerCycleInTx(ctx.workspaceId(), locked.id(), cand);
                            jdbc.sql(ADD_ISSUE_BLOCKER)
                                    .param("workspace_id", ctx.workspaceId())
                                    .param("issue_id", locked.id())
                                    .param("blocker_issue_id", cand)
                                    .param("created_by_type", actor.type())
                                    .param("created_by_id", actor.id())
                                    .update();
                            addedBlockers.add(cand);
                        }
                    }
                    for (UUID old : existingBlockers) {
                        if (!desired.contains(old)) {
                            jdbc.sql(REMOVE_ISSUE_BLOCKER)
                                    .param("workspace_id", ctx.workspaceId())
                                    .param("issue_id", locked.id())
                                    .param("blocker_issue_id", old)
                                    .update();
                            removedBlockers.add(old);
                        }
                    }
                } else {
                    for (UUID rem : removeBlockers) {
                        if (existingBlockers.contains(rem)) {
                            jdbc.sql(REMOVE_ISSUE_BLOCKER)
                                    .param("workspace_id", ctx.workspaceId())
                                    .param("issue_id", locked.id())
                                    .param("blocker_issue_id", rem)
                                    .update();
                            removedBlockers.add(rem);
                        }
                    }
                }
            }

            boolean attachmentsChanged = false;
            if (!attachmentIds.isEmpty()) {
                int linked = bindUnboundAttachmentsToIssueInTx(
                        ctx.workspaceId(), actor, locked.id(), attachmentIds);
                attachmentsChanged = linked > 0;
            }

            boolean anyFieldChanged = !Objects.equals(locked.title(), nextTitle)
                    || descriptionChangedInTx
                    || !Objects.equals(locked.status(), nextStatus)
                    || !Objects.equals(locked.priority(), nextPriority)
                    || !Objects.equals(locked.assigneeType(), nextAssigneeType)
                    || !Objects.equals(locked.assigneeId(), nextAssigneeId)
                    || !Objects.equals(locked.parentIssueId(), nextParentId)
                    || !Objects.equals(locked.projectId(), nextProjectId)
                    || !Objects.equals(locked.stage(), nextStage)
                    || !Objects.equals(
                            parseOptionalDate(locked.startDate(), "start_date"), nextStart)
                    || !Objects.equals(parseOptionalDate(locked.dueDate(), "due_date"), nextDue)
                    || !Objects.equals(locked.duplicateOfIssueId(), nextDuplicateId)
                    || Double.compare(locked.position().doubleValue(), nextPosition) != 0
                    || !Objects.equals(locked.metadata().toString(), nextMetadata)
                    || !Objects.equals(locked.properties().toString(), nextProperties)
                    || !addedBlockers.isEmpty()
                    || !removedBlockers.isEmpty()
                    || attachmentsChanged;

            IssueRow updated = jdbc.sql("""
                    UPDATE issue
                    SET title = :title,
                        description = :description,
                        status = :status,
                        priority = :priority,
                        assignee_type = :assignee_type,
                        assignee_id = :assignee_id,
                        parent_issue_id = :parent_issue_id,
                        project_id = :project_id,
                        position = :position,
                        stage = :stage,
                        start_date = :start_date,
                        due_date = :due_date,
                        duplicate_of_issue_id = :duplicate_of_issue_id,
                        metadata = :metadata::jsonb,
                        properties = :properties::jsonb,
                        revision = revision + CASE WHEN :bump THEN 1 ELSE 0 END,
                        description_revision = COALESCE(description_revision, 0) + CASE WHEN :desc_bump THEN 1 ELSE 0 END,
                        last_activity_at = CASE
                            WHEN :bump THEN GREATEST(COALESCE(last_activity_at, updated_at), now())
                            ELSE last_activity_at
                        END,
                        updated_at = CASE WHEN :bump THEN now() ELSE updated_at END
                    WHERE id = :id AND workspace_id = :workspace_id
                    RETURNING *
                    """)
                    .param("title", nextTitle)
                    .param("description", nextDescription, Types.VARCHAR)
                    .param("status", nextStatus)
                    .param("priority", nextPriority)
                    .param("assignee_type", nextAssigneeType, Types.VARCHAR)
                    .param("assignee_id", nextAssigneeId, Types.OTHER)
                    .param("parent_issue_id", nextParentId, Types.OTHER)
                    .param("project_id", nextProjectId, Types.OTHER)
                    .param("position", nextPosition)
                    .param("stage", nextStage, Types.INTEGER)
                    .param("start_date", nextStart, Types.DATE)
                    .param("due_date", nextDue, Types.DATE)
                    .param("duplicate_of_issue_id", nextDuplicateId, Types.OTHER)
                    .param("metadata", nextMetadata)
                    .param("properties", nextProperties)
                    .param("bump", anyFieldChanged)
                    .param("desc_bump", descriptionChangedInTx)
                    .param("id", locked.id())
                    .param("workspace_id", ctx.workspaceId())
                    .query(projection::readIssueRow)
                    .single();

            if (descriptionChangedInTx) {
                long prevDescRev = locked.descriptionRevision() == null ? 0L : locked.descriptionRevision();
                recordDescriptionRevisionInTx(
                        locked.id(),
                        locked.workspaceId(),
                        prevDescRev,
                        locked.description() == null ? "" : locked.description());
                long newDescRev = updated.descriptionRevision() == null ? 1L : updated.descriptionRevision();
                recordDescriptionRevisionInTx(
                        updated.id(),
                        updated.workspaceId(),
                        newDescRev,
                        updated.description() == null ? "" : updated.description());
                jdbc.sql(PRUNE_DESC_REVISIONS)
                        .param("issue_id", updated.id())
                        .param("keep_from", newDescRev - DESCRIPTION_REVISIONS_KEPT)
                        .update();
            }

            List<CancelledWakeupTask> cancelledWakeups = List.of();
            if (!Objects.equals(locked.status(), updated.status())) {
                cancelledWakeups = wakeups.stopClosedIssueWakeupsInTx(
                        ctx.workspaceId(), updated.id(), updated.status());
            }

            return new UpdateTxResult(
                    locked, updated, cancelledWakeups, attachmentsChanged, addedBlockers, removedBlockers);
        });

        IssueRow prev = txResult.prev();
        IssueRow updated = txResult.updated();
        wakeups.broadcastCancelledWakeupTasksPostCommit(ctx.workspaceId(), txResult.cancelledWakeups());

        // Advance calling agent task's workflow_step when the run itself moved the issue.
        if (actor.isAgent() && actor.sourceTaskId() != null && !Objects.equals(prev.status(), updated.status())) {
            jdbc.sql("""
                    UPDATE agent_task_queue
                    SET workflow_step = ?
                    WHERE id = ? AND issue_id = ?
                    """)
                    .params(updated.status(), actor.sourceTaskId(), updated.id())
                    .update();
        }

        boolean assigneeChanged = !Objects.equals(prev.assigneeType(), updated.assigneeType())
                || !Objects.equals(prev.assigneeId(), updated.assigneeId());
        boolean statusChanged = !Objects.equals(prev.status(), updated.status());
        boolean priorityChanged = !Objects.equals(prev.priority(), updated.priority());
        boolean projectChanged = projectTouched && !Objects.equals(prev.projectId(), updated.projectId());
        boolean descriptionChanged = !Objects.equals(prev.description(), updated.description());
        if (descriptionChanged && isLiveCollabActive()) {
            IssueActorSupport.runPostCommit(() -> syncLiveDescription(actor, prev, updated));
        }
        boolean titleChanged = !Objects.equals(prev.title(), updated.title());
        boolean parentChanged = !Objects.equals(prev.parentIssueId(), updated.parentIssueId());
        boolean stageChanged = !Objects.equals(prev.stage(), updated.stage());
        boolean startDateChanged = !Objects.equals(prev.startDate(), updated.startDate());
        boolean dueDateChanged = !Objects.equals(prev.dueDate(), updated.dueDate());


        if (handoff != null && Boolean.TRUE.equals(body.stopPreviousAssigneeRuns()) && assigneeChanged) {
            stopPreviousAssigneeRuns(ctx.workspaceId(), prev, actor);
        }

        Map<String, Object> updatedPayload = buildIssueUpdatedEventPayload(
                ctx.workspaceId(),
                prev,
                updated,
                assigneeChanged,
                statusChanged,
                priorityChanged,
                projectChanged,
                startDateChanged,
                dueDateChanged,
                descriptionChanged,
                titleChanged,
                parentChanged,
                stageChanged,
                txResult.addedBlockers(),
                txResult.removedBlockers(),
                handoff);
        actors.publishDomainEvent(new WorkspaceEvent(
                "issue:updated", ctx.workspaceId(), actor.type(), actor.id(), updatedPayload, null));

        if (txResult.attachmentsChanged()) {
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "issue:attachments_changed",
                    ctx.workspaceId(),
                    actor.type(),
                    actor.id(),
                    Map.of("issue_id", updated.id().toString(), "issue_revision", updated.revision()),
                    null));
        }

        String handoffNote = body.handoffNote() != null
                ? body.handoffNote()
                : (handoff != null ? handoff.brief() : null);
        IssueRunOutcome runOutcome = maybeDispatchAssigneeRun(
                request,
                ctx,
                actor,
                updated,
                assigneeChanged || handoff != null,
                statusChanged,
                handoff != null,
                Boolean.TRUE.equals(body.suppressRun()),
                handoffNote);

        if (statusChanged || parentChanged || stageChanged) {
            if (updated.parentIssueId() != null) {
                wakeups.processChildEventsPostCommit(ctx.workspaceId(), updated.parentIssueId());
            }
            if (prev.parentIssueId() != null && !Objects.equals(prev.parentIssueId(), updated.parentIssueId())) {
                wakeups.processChildEventsPostCommit(ctx.workspaceId(), prev.parentIssueId());
            }
        }

        return projection.projectIssue(ctx, updated, false, null, runOutcome);
    }

    // =========================================================================
    // 3. DELETE /api/issues/{id}
    // =========================================================================

    void deleteIssue(HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        Actor actor = actors.resolveActor(request, ctx);
        actors.requireIssueDeletion(actor, issue.creatorType(), issue.creatorId());

        deleteIssuesInternal(ctx, actor, List.of(issue));
    }

    private void deleteIssuesInternal(ReadContext ctx, Actor actor, List<IssueRow> targetIssues) {
        if (targetIssues.isEmpty()) {
            return;
        }
        List<IssueRow> sorted = targetIssues.stream()
                .sorted(Comparator.comparing(IssueRow::id))
                .toList();
        Set<UUID> deletingIds = new HashSet<>();
        for (IssueRow r : sorted) {
            deletingIds.add(r.id());
        }

        for (IssueRow issue : sorted) {
            taskQueue.cancelTasksForIssue(issue.id());
            actors.failAutopilotRunsBeforeIssueDelete(issue.id());
        }

        record DeleteOutcome(
                List<String> attachmentUrls,
                List<IssueRow> detachedChildren,
                List<IssueRow> clearedDuplicates,
                Set<UUID> survivingParents) {}

        DeleteOutcome outcome = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());
            List<String> urls = new ArrayList<>();
            List<IssueRow> detached = new ArrayList<>();
            List<IssueRow> clearedDups = new ArrayList<>();
            Set<UUID> parents = new LinkedHashSet<>();

            for (IssueRow issue : sorted) {
                if (issue.parentIssueId() != null && !deletingIds.contains(issue.parentIssueId())) {
                    parents.add(issue.parentIssueId());
                }

                detached.addAll(jdbc.sql("""
                        UPDATE issue
                        SET parent_issue_id = NULL,
                            stage = NULL,
                            revision = revision + 1,
                            updated_at = now()
                        WHERE parent_issue_id = ? AND workspace_id = ? AND NOT (id = ANY(?::uuid[]))
                        RETURNING *
                        """)
                        .params(issue.id(), ctx.workspaceId(), new SqlArrayValue("uuid", deletingIds.toArray()))
                        .query(projection::readIssueRow)
                        .list());

                clearedDups.addAll(jdbc.sql("""
                        UPDATE issue
                        SET duplicate_of_issue_id = NULL,
                            revision = revision + 1,
                            updated_at = now()
                        WHERE duplicate_of_issue_id = ? AND workspace_id = ? AND NOT (id = ANY(?::uuid[]))
                        RETURNING *
                        """)
                        .params(issue.id(), ctx.workspaceId(), new SqlArrayValue("uuid", deletingIds.toArray()))
                        .query(projection::readIssueRow)
                        .list());

                urls.addAll(jdbc.sql("""
                        DELETE FROM attachment
                        WHERE workspace_id = ?
                          AND (
                              issue_id = ?
                              OR comment_id IN (SELECT id FROM comment WHERE issue_id = ? AND workspace_id = ?)
                              OR source_context_id IN (SELECT id FROM issue_source_context WHERE issue_id = ? AND workspace_id = ?)
                          )
                        RETURNING url
                        """)
                        .params(ctx.workspaceId(), issue.id(), issue.id(), ctx.workspaceId(), issue.id(), ctx.workspaceId())
                        .query(String.class)
                        .list());

                jdbc.sql("DELETE FROM issue_source_context WHERE issue_id = ? AND workspace_id = ?")
                        .params(issue.id(), ctx.workspaceId())
                        .update();
                jdbc.sql("DELETE FROM comment_reaction WHERE comment_id IN (SELECT id FROM comment WHERE issue_id = ? AND workspace_id = ?)")
                        .params(issue.id(), ctx.workspaceId())
                        .update();
                jdbc.sql("DELETE FROM comment WHERE issue_id = ? AND workspace_id = ?")
                        .params(issue.id(), ctx.workspaceId())
                        .update();
                jdbc.sql("DELETE FROM issue_to_label WHERE issue_id = ?")
                        .param(issue.id())
                        .update();
                jdbc.sql("DELETE FROM issue_subscriber WHERE issue_id = ?")
                        .param(issue.id())
                        .update();

                jdbc.sql(DELETE_ISSUE_SQL)
                        .param("id", issue.id())
                        .param("workspace_id", ctx.workspaceId())
                        .update();
            }
            return new DeleteOutcome(urls, detached, clearedDups, parents);
        });

        deleteS3UrlsBestEffort(outcome.attachmentUrls());

        for (IssueRow issue : targetIssues) {
            Map<String, Object> delPayload = new LinkedHashMap<>();
            delPayload.put("issue_id", issue.id().toString());
            delPayload.put("project_id", issue.projectId() == null ? null : issue.projectId().toString());
            actors.publishDomainEvent(new WorkspaceEvent(
                    "issue:deleted", ctx.workspaceId(), actor.type(), actor.id(), delPayload, null));
        }
        for (IssueRow child : outcome.detachedChildren()) {
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "issue:updated",
                    ctx.workspaceId(),
                    actor.type(),
                    actor.id(),
                    Map.of("issue", projection.projectIssueUnfiltered(ctx.workspaceId(), child)),
                    null));
        }
        for (IssueRow dup : outcome.clearedDuplicates()) {
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "issue:updated",
                    ctx.workspaceId(),
                    actor.type(),
                    actor.id(),
                    Map.of("issue", projection.projectIssueUnfiltered(ctx.workspaceId(), dup)),
                    null));
        }
        for (UUID parentId : outcome.survivingParents()) {
            wakeups.processChildEventsPostCommit(ctx.workspaceId(), parentId);
        }
    }

    // =========================================================================
    // 4. POST /api/issues/batch-update & POST /api/issues/batch-delete
    // =========================================================================

    Map<String, Object> batchUpdateIssues(HttpServletRequest request, ReadContext ctx) {
        ParsedObject parsedTop = IssueJsonSupport.parseObject(request, ISSUE_BODY_MAX_BYTES, false);
        BatchUpdateRequest req = parsedTop.bind(BatchUpdateRequest.class);
        if (req.issueIds() == null || req.issueIds().isEmpty()) {
            throw IssueApiException.badRequest("issue_ids is required");
        }

        JsonNode rawUpdatesNode = parsedTop.rawFields().get("updates");
        Map<String, JsonNode> rawUpdates = new LinkedHashMap<>();
        if (rawUpdatesNode != null && rawUpdatesNode.isObject()) {
            var it = rawUpdatesNode.fields();
            while (it.hasNext()) {
                var e = it.next();
                rawUpdates.put(e.getKey(), e.getValue());
            }
        }
        if (rawUpdates.containsKey("duplicate_of_issue_id")) {
            throw IssueApiException.badRequest("duplicate_of_issue_id is not supported in batch updates");
        }

        UpdateIssueRequest updates = req.updates();
        if (updates != null && rawUpdates.containsKey("title")) {
            if (updates.title() == null || sanitizeNullBytes(updates.title()).strip().isEmpty()) {
                throw IssueApiException.badRequest("title is required");
            }
            IssueApiException.checkMaxChars(
                    "title", sanitizeNullBytes(updates.title()).strip(), IssueApiException.ISSUE_TITLE_MAX_CHARS);
        }
        if (updates != null && updates.description() != null) {
            IssueApiException.checkMaxChars(
                    "description",
                    sanitizeNullBytes(updates.description()),
                    IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);
        }

        boolean hasFieldUpdate = updates != null
                && (updates.title() != null
                        || updates.description() != null
                        || updates.status() != null
                        || updates.priority() != null
                        || updates.position() != null
                        || rawUpdates.containsKey("assignee_type")
                        || rawUpdates.containsKey("assignee_id")
                        || rawUpdates.containsKey("start_date")
                        || rawUpdates.containsKey("due_date")
                        || rawUpdates.containsKey("parent_issue_id")
                        || rawUpdates.containsKey("project_id")
                        || rawUpdates.containsKey("stage")
                        || rawUpdates.containsKey("blocked_by")
                        || rawUpdates.containsKey("remove_blocked_by"));

        boolean hasLabelOps = req.labels() != null
                && ((req.labels().add() != null && !req.labels().add().isEmpty())
                        || (req.labels().remove() != null && !req.labels().remove().isEmpty())
                        || req.labels().clear());
        boolean hasPropertyOps = req.properties() != null
                && ((req.properties().set() != null && !req.properties().set().isEmpty())
                        || (req.properties().unset() != null && !req.properties().unset().isEmpty()));

        if (!hasFieldUpdate && !hasLabelOps && !hasPropertyOps) {
            Map<String, Object> noop = new LinkedHashMap<>();
            noop.put("updated", 0);
            noop.put("results", List.of());
            if (req.dryRun()) noop.put("dry_run", true);
            return noop;
        }

        if (updates != null && updates.description() != null && (hasLabelOps || hasPropertyOps)) {
            throw IssueApiException.badRequest(
                    "a batch update cannot change description together with labels or properties; send them as two requests");
        }
        if ((rawUpdates.containsKey("blocked_by") || rawUpdates.containsKey("remove_blocked_by"))
                && (hasLabelOps || hasPropertyOps)) {
            throw IssueApiException.badRequest(
                    "a batch update cannot change blocked_by together with labels or properties; send them as two requests");
        }

        if (updates != null && updates.priority() != null) {
            String p = updates.priority().strip().toLowerCase(Locale.ROOT);
            if (!VALID_PRIORITIES.contains(p)) {
                throw IssueApiException.badRequest(
                        "invalid priority \"" + p + "\"; valid values: urgent, high, medium, low, none");
            }
        }
        if (updates != null && updates.status() != null) {
            workflows.resolveActiveStatusOrThrow(ctx.workspaceId(), updates.status());
        }
        if (rawUpdates.containsKey("project_id") && updates != null && updates.projectId() != null) {
            UUID pid = IssueJsonSupport.parseUuidOrBadRequest(updates.projectId(), "project_id");
            verifyProjectVisibleAndActive(ctx, pid, false);
        }

        List<UUID> addLabels = hasLabelOps ? parseUuidList(req.labels().add(), "labels.add") : List.of();
        List<UUID> removeLabels = hasLabelOps ? parseUuidList(req.labels().remove(), "labels.remove") : List.of();
        if (!addLabels.isEmpty()) {
            verifyLabelsExistInWorkspace(ctx.workspaceId(), addLabels);
        }

        if (hasPropertyOps && req.properties().set() != null && !req.properties().set().isEmpty()) {
            ObjectNode setNode = json.createObjectNode();
            req.properties().set().forEach(setNode::set);
            validateAndSerializeProperties(ctx.workspaceId(), setNode, null);
        }

        Actor actor = actors.resolveActor(request, ctx);
        String prefix = projection.issuePrefix(ctx.workspaceId()) + "-";
        List<BatchIssueResult> results = new ArrayList<>();
        Set<UUID> seen = new HashSet<>();
        int updatedCount = 0;

        byte[] updatesBytes = null;
        if (hasFieldUpdate && rawUpdatesNode != null) {
            try {
                updatesBytes = json.writeValueAsBytes(rawUpdatesNode);
            } catch (JsonProcessingException e) {
                throw IssueApiException.badRequest("invalid updates");
            }
        }

        for (String rawId : req.issueIds()) {
            UUID issueId = ReadContext.parseId(rawId == null ? null : rawId.strip());
            if (issueId == null) {
                results.add(new BatchIssueResult(rawId, "", "skipped", "invalid_id", "not a valid issue id", null));
                continue;
            }
            if (!seen.add(issueId)) {
                continue;
            }
            IssueRow existing = projection.loadIssueById(ctx, issueId);
            if (existing == null) {
                results.add(new BatchIssueResult(
                        issueId.toString(), "", "skipped", "not_found", "issue not found in this workspace", null));
                continue;
            }
            String identifier = prefix + existing.number();

            if (req.dryRun()) {
                results.add(new BatchIssueResult(
                        existing.id().toString(), identifier, "would_update", "", "", null));
                continue;
            }

            try {
                IssueRunOutcome runOutcome = null;
                long prevRev = existing.revision();
                IssueRow latestRow = existing;

                if (hasFieldUpdate && updatesBytes != null) {
                    ParsedObject itemParsed = IssueJsonSupport.parseObjectBytes(updatesBytes, false);
                    IssueView updatedView =
                            updateIssueFromParsed(request, ctx, existing.id().toString(), itemParsed);
                    latestRow = updatedView.issue();
                    runOutcome = updatedView.runOutcome();
                }

                if (hasLabelOps || hasPropertyOps) {
                    final IssueRow baseForAux = latestRow;
                    latestRow = applyBatchLabelsAndPropertiesInTx(
                            ctx, actor, baseForAux, req.labels(), addLabels, removeLabels, req.properties());
                }

                String outcome = latestRow.revision() == prevRev ? "unchanged" : "updated";
                results.add(new BatchIssueResult(
                        existing.id().toString(), identifier, outcome, "", "", runOutcome));
                updatedCount++;
            } catch (IssueApiException itemErr) {
                results.add(new BatchIssueResult(
                        existing.id().toString(),
                        identifier,
                        "skipped",
                        itemErr.body().getOrDefault("code", "write_failed").toString(),
                        itemErr.getMessage(),
                        null));
            }
        }

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("updated", updatedCount);
        response.put("results", results);
        if (req.dryRun()) {
            response.put("dry_run", true);
        }
        return response;
    }

    private IssueRow applyBatchLabelsAndPropertiesInTx(
            ReadContext ctx,
            Actor actor,
            IssueRow base,
            BatchLabelOps labelOps,
            List<UUID> addLabels,
            List<UUID> removeLabels,
            BatchPropertyOps propOps) {
        record AuxTx(IssueRow row, boolean labelsChanged, boolean propsChanged) {}
        AuxTx out = transactions.execute(tx -> {
            IssueRow locked = jdbc.sql("""
                    SELECT * FROM issue WHERE id = ? AND workspace_id = ? FOR UPDATE
                    """)
                    .params(base.id(), ctx.workspaceId())
                    .query(projection::readIssueRow)
                    .single();

            boolean labelsChanged = false;
            if (labelOps != null) {
                if (labelOps.clear()) {
                    int del = jdbc.sql("DELETE FROM issue_to_label WHERE issue_id = ?")
                            .param(locked.id())
                            .update();
                    labelsChanged |= del > 0;
                } else if (!removeLabels.isEmpty()) {
                    int del = jdbc.sql("""
                            DELETE FROM issue_to_label
                            WHERE issue_id = ? AND label_id = ANY(?::uuid[])
                            """)
                            .params(locked.id(), new SqlArrayValue("uuid", removeLabels.toArray()))
                            .update();
                    labelsChanged |= del > 0;
                }
                for (UUID lid : addLabels) {
                    int ins = jdbc.sql("""
                            INSERT INTO issue_to_label (issue_id, label_id)
                            VALUES (?, ?) ON CONFLICT DO NOTHING
                            """)
                            .params(locked.id(), lid)
                            .update();
                    labelsChanged |= ins > 0;
                }
            }

            boolean propsChanged = false;
            String nextProps = locked.properties().toString();
            if (propOps != null) {
                ObjectNode merged = locked.properties().isObject()
                        ? locked.properties().deepCopy()
                        : json.createObjectNode();
                if (propOps.unset() != null) {
                    for (String k : propOps.unset()) {
                        if (merged.has(k)) {
                            merged.remove(k);
                            propsChanged = true;
                        }
                    }
                }
                if (propOps.set() != null && !propOps.set().isEmpty()) {
                    ObjectNode patchNode = json.createObjectNode();
                    propOps.set().forEach(patchNode::set);
                    String validatedPatch = validateAndSerializeProperties(ctx.workspaceId(), patchNode, null);
                    try {
                        JsonNode parsedPatch = json.readTree(validatedPatch);
                        var it = parsedPatch.fields();
                        while (it.hasNext()) {
                            var e = it.next();
                            if (!Objects.equals(merged.get(e.getKey()), e.getValue())) {
                                merged.set(e.getKey(), e.getValue());
                                propsChanged = true;
                            }
                        }
                    } catch (JsonProcessingException ignored) {
                        // Already validated.
                    }
                }
                nextProps = merged.toString();
            }

            if (!labelsChanged && !propsChanged) {
                return new AuxTx(locked, false, false);
            }
            IssueRow updated = jdbc.sql("""
                    UPDATE issue
                    SET properties = :properties::jsonb,
                        revision = revision + 1,
                        last_activity_at = GREATEST(COALESCE(last_activity_at, updated_at), now()),
                        updated_at = now()
                    WHERE id = :id AND workspace_id = :ws
                    RETURNING *
                    """)
                    .param("properties", nextProps)
                    .param("id", locked.id())
                    .param("ws", ctx.workspaceId())
                    .query(projection::readIssueRow)
                    .single();
            return new AuxTx(updated, labelsChanged, propsChanged);
        });

        if (out.labelsChanged()) {
            List<LabelView> labels = projection.projectIssue(ctx, out.row(), true, null, null).labels();
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "issue:labels_changed",
                    ctx.workspaceId(),
                    actor.type(),
                    actor.id(),
                    Map.of(
                            "issue_id", out.row().id().toString(),
                            "labels", labels == null ? List.of() : labels,
                            "issue_revision", out.row().revision()),
                    null));
        }
        if (out.propsChanged()) {
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "issue:properties_changed",
                    ctx.workspaceId(),
                    actor.type(),
                    actor.id(),
                    Map.of(
                            "issue_id", out.row().id().toString(),
                            "properties", out.row().properties(),
                            "issue_revision", out.row().revision()),
                    null));
        }
        return out.row();
    }

    Map<String, Object> batchDeleteIssues(HttpServletRequest request, ReadContext ctx) {
        BatchDeleteRequest req = IssueJsonSupport.readBody(request, 256 << 10, BatchDeleteRequest.class);
        if (req.issueIds() == null || req.issueIds().isEmpty()) {
            throw IssueApiException.badRequest("issue_ids is required");
        }
        Actor actor = actors.resolveActor(request, ctx);
        String prefix = projection.issuePrefix(ctx.workspaceId()) + "-";

        List<IssueRow> found = new ArrayList<>();
        List<BatchIssueResult> results = new ArrayList<>();
        Set<UUID> seen = new HashSet<>();

        for (String rawId : req.issueIds()) {
            UUID id = ReadContext.parseId(rawId == null ? null : rawId.strip());
            if (id == null) {
                results.add(new BatchIssueResult(rawId, "", "skipped", "invalid_id", "not a valid issue id", null));
                continue;
            }
            if (!seen.add(id)) {
                continue;
            }
            IssueRow row = projection.loadIssueById(ctx, id);
            if (row == null) {
                results.add(new BatchIssueResult(id.toString(), "", "skipped", "not_found", "issue not found", null));
                continue;
            }
            found.add(row);
            results.add(new BatchIssueResult(
                    row.id().toString(),
                    prefix + row.number(),
                    req.dryRun() ? "would_delete" : "deleted",
                    "",
                    "",
                    null));
        }

        // All-or-nothing deletion permission check across every resolved target issue.
        for (IssueRow issue : found) {
            actors.requireIssueDeletion(actor, issue.creatorType(), issue.creatorId());
        }

        if (req.dryRun()) {
            Map<String, Object> dry = new LinkedHashMap<>();
            dry.put("deleted", 0);
            dry.put("results", results);
            dry.put("dry_run", true);
            return dry;
        }

        deleteIssuesInternal(ctx, actor, found);
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("deleted", found.size());
        resp.put("results", results);
        return resp;
    }

    // =========================================================================
    // 5. POST /api/issues/{id}/move
    // =========================================================================

    IssueView moveIssue(HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow current = projection.loadIssueOrThrow(ctx, issueKey);
        ParsedObject parsed = IssueJsonSupport.parseObject(request, 64 << 10, false);

        for (String field : parsed.rawFields().keySet()) {
            if (!MOVE_ALLOWED_FIELDS.contains(field)) {
                throw IssueApiException.badRequest("unsupported move field: " + field);
            }
        }
        if (!parsed.has("before_id")) {
            throw IssueApiException.badRequest("before_id is required");
        }
        if (!parsed.has("after_id")) {
            throw IssueApiException.badRequest("after_id is required");
        }

        if (parsed.has("project_id") && !parsed.isNull("project_id")) {
            UUID pid = decodeMoveAnchor(parsed.rawFields().get("project_id"), "project_id");
            boolean movingInto = !Objects.equals(pid, current.projectId());
            verifyProjectVisibleAndActive(ctx, pid, !movingInto);
        }

        UUID beforeId = decodeMoveAnchor(parsed.rawFields().get("before_id"), "before_id");
        UUID afterId = decodeMoveAnchor(parsed.rawFields().get("after_id"), "after_id");
        if (beforeId != null && beforeId.equals(current.id())) {
            throw IssueApiException.badRequest("before_id cannot be the moved issue");
        }
        if (afterId != null && afterId.equals(current.id())) {
            throw IssueApiException.badRequest("after_id cannot be the moved issue");
        }
        if (beforeId != null && beforeId.equals(afterId)) {
            throw IssueApiException.badRequest("move anchors must be distinct");
        }

        Double beforePos = resolveMoveAnchorPosition(ctx, beforeId);
        Double afterPos = resolveMoveAnchorPosition(ctx, afterId);
        double nextPos = computeMovePosition(current.position().doubleValue(), beforePos, afterPos);

        ObjectNode delegated = parsed.root().deepCopy();
        delegated.remove("before_id");
        delegated.remove("after_id");
        delegated.put("position", nextPos);
        try {
            byte[] updateBytes = json.writeValueAsBytes(delegated);
            return updateIssueFromParsed(
                    request, ctx, current.id().toString(), IssueJsonSupport.parseObjectBytes(updateBytes, false));
        } catch (JsonProcessingException e) {
            throw IssueApiException.internal("failed to encode move");
        }
    }

    private static UUID decodeMoveAnchor(JsonNode node, String field) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual() || node.textValue().isEmpty()) {
            throw IssueApiException.badRequest(field + " must be a UUID or null");
        }
        return IssueJsonSupport.parseUuidOrBadRequest(node.textValue(), field);
    }

    private Double resolveMoveAnchorPosition(ReadContext ctx, UUID anchorId) {
        if (anchorId == null) {
            return null;
        }
        record AnchorRow(double position, UUID projectId) {}
        AnchorRow row = jdbc.sql("""
                SELECT position, project_id FROM issue
                WHERE workspace_id = ? AND id = ?
                """)
                .params(ctx.workspaceId(), anchorId)
                .query((rs, i) -> new AnchorRow(rs.getDouble("position"), rs.getObject("project_id", UUID.class)))
                .optional()
                .orElse(null);
        if (row == null || !IssueDomainProjection.isProjectVisible(ctx, row.projectId())) {
            throw IssueApiException.badRequest("move anchor not found in this workspace");
        }
        return row.position();
    }

    static double computeMovePosition(double current, Double before, Double after) {
        if (before != null && after != null) {
            if (!(before < after)) {
                throw IssueApiException.conflict("move anchors are stale or out of order");
            }
            double pos = before + (after - before) / 2.0;
            if (!(pos > before && pos < after) || !Double.isFinite(pos)) {
                throw IssueApiException.conflict("move anchors are too close; refresh and retry");
            }
            return pos;
        }
        if (before != null) {
            double pos = before + 1.0;
            if (!Double.isFinite(pos)) {
                throw IssueApiException.conflict("move position is out of range");
            }
            return pos;
        }
        if (after != null) {
            double pos = after - 1.0;
            if (!Double.isFinite(pos)) {
                throw IssueApiException.conflict("move position is out of range");
            }
            return pos;
        }
        return current;
    }

    // =========================================================================
    // 6. POST /api/issues/quick-create
    // =========================================================================

    QuickCreateResponse quickCreateIssue(HttpServletRequest request, ReadContext ctx) {
        QuickCreateRequest req = IssueJsonSupport.readBody(request, 256 << 10, QuickCreateRequest.class);
        Actor actor = actors.resolveActor(request, ctx);

        String prompt = req.prompt() == null ? "" : sanitizeNullBytes(req.prompt()).strip();
        if (prompt.isEmpty()) {
            throw IssueApiException.badRequest("prompt is required");
        }
        IssueApiException.checkMaxChars("prompt", prompt, IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);

        String priority = req.priority() == null ? "" : req.priority().strip().toLowerCase(Locale.ROOT);
        if (!priority.isEmpty() && !VALID_PRIORITIES.contains(priority)) {
            throw IssueApiException.badRequest("invalid priority");
        }
        if (req.dueDate() != null && !req.dueDate().isBlank()) {
            parseOptionalDate(req.dueDate(), "due_date");
        }
        UUID projectId = IssueJsonSupport.parseOptionalUuid(req.projectId(), "project_id");
        if (projectId != null) {
            verifyProjectVisibleAndActive(ctx, projectId, false);
        }
        UUID parentIssueId = IssueJsonSupport.parseOptionalUuid(req.parentIssueId(), "parent_issue_id");
        if (parentIssueId != null && projection.loadIssueById(ctx, parentIssueId) == null) {
            throw IssueApiException.badRequest("parent issue not found in this workspace");
        }
        List<UUID> attachmentIds = parseUuidList(req.attachmentIds(), "attachment_ids");

        boolean hasAgent = req.agentId() != null && !req.agentId().isBlank();
        boolean hasSquad = req.squadId() != null && !req.squadId().isBlank();
        boolean hasRuntime = req.agentRuntimeId() != null && !req.agentRuntimeId().isBlank();
        int targetModes = (hasAgent ? 1 : 0) + (hasSquad ? 1 : 0) + (hasRuntime ? 1 : 0);
        if (targetModes != 1) {
            throw IssueApiException.badRequest(
                    "specify exactly one of agent_id, squad_id, or agent_runtime_id");
        }

        UUID targetAgentId;
        UUID targetRuntimeId;
        UUID squadId = null;
        boolean isLeaderTask = false;

        if (hasRuntime) {
            UUID rtId = IssueJsonSupport.parseUuidOrBadRequest(req.agentRuntimeId(), "agent_runtime_id");
            RuntimeAccessCheck check = actors.checkRuntimeForQuickCreate(request, ctx, rtId);
            if (!check.allowed()) {
                throw IssueApiException.dispatchBlocked(check.blockReasonCode(), check.blockError());
            }
            targetRuntimeId = rtId;
            targetAgentId = resolveOrLookupSystemAgentForRuntime(ctx.workspaceId(), rtId);
        } else {
            if (hasSquad) {
                squadId = IssueJsonSupport.parseUuidOrBadRequest(req.squadId(), "squad_id");
                targetAgentId = jdbc.sql("""
                        SELECT leader_id FROM squad
                        WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                        """)
                        .params(squadId, ctx.workspaceId())
                        .query(UUID.class)
                        .optional()
                        .orElseThrow(() -> IssueApiException.dispatchBlocked(
                                "target_unavailable", "squad not found or archived"));
                isLeaderTask = true;
            } else {
                targetAgentId = IssueJsonSupport.parseUuidOrBadRequest(req.agentId(), "agent_id");
            }
            if (!actors.canInvokeAgent(request, ctx, targetAgentId)) {
                throw IssueApiException.dispatchBlocked(
                        "invocation_not_allowed", "you do not have permission to invoke this agent");
            }
            targetRuntimeId = verifyUserAgentReadyForQuickCreate(ctx.workspaceId(), targetAgentId);
        }

        UUID initiatorId = actors.invokeOriginator(request, ctx).userId();
        UUID taskId = UuidV7.next();
        ObjectNode taskContext = json.createObjectNode();
        taskContext.put("type", "quick_create");
        taskContext.put("workspace_id", ctx.workspaceId().toString());
        taskContext.put("prompt", prompt);
        if (!priority.isEmpty()) taskContext.put("priority", priority);
        if (req.dueDate() != null && !req.dueDate().isBlank()) {
            taskContext.put("due_date", req.dueDate().strip());
        }
        if (projectId != null) taskContext.put("project_id", projectId.toString());
        if (parentIssueId != null) taskContext.put("parent_issue_id", parentIssueId.toString());
        if (!attachmentIds.isEmpty()) {
            ArrayNode arr = taskContext.putArray("attachment_ids");
            attachmentIds.forEach(id -> arr.add(id.toString()));
        }

        int prioInt = priority.isEmpty() ? 2 : TaskQueueService.priorityToInt(priority);
        boolean finalLeader = isLeaderTask;
        UUID finalSquad = squadId;

        transactions.executeWithoutResult(tx -> jdbc.sql("""
                INSERT INTO agent_task_queue (
                    id, agent_id, runtime_id, status, priority, context,
                    is_leader_task, squad_id, usage_squad_id,
                    initiator_user_id, originator_user_id, accountable_user_id,
                    originator_source
                ) VALUES (
                    :id, :agent_id, :runtime_id, 'queued', :priority, :context::jsonb,
                    :is_leader_task, :squad_id, :squad_id,
                    :user_id, :user_id, :user_id,
                    CASE WHEN :user_id::uuid IS NOT NULL THEN 'direct_human' ELSE 'unattributed' END
                )
                """)
                .param("id", taskId)
                .param("agent_id", targetAgentId)
                .param("runtime_id", targetRuntimeId)
                .param("priority", prioInt)
                .param("context", taskContext.toString())
                .param("is_leader_task", finalLeader)
                .param("squad_id", finalSquad, Types.OTHER)
                .param("user_id", initiatorId, Types.OTHER)
                .update());

        taskQueue.recordHumanDelegation(initiatorId, null);
        IssueActorSupport.runPostCommit(() -> {
            actors.publishRealtimeOnly(new WorkspaceEvent(
                    "task:queued",
                    ctx.workspaceId(),
                    actor.type(),
                    actor.id(),
                    Map.of(
                            "task_id", taskId.toString(),
                            "agent_id", targetAgentId.toString(),
                            "issue_id", "",
                            "status", "queued"),
                    null));
            wakeupBroadcaster.notifyTaskAvailable(targetRuntimeId, targetAgentId, taskId);
        });

        return new QuickCreateResponse(taskId.toString());
    }

    // =========================================================================
    // 7. POST /api/issues/{id}/collab-ticket & POST /api/issues/{id}/description/edits
    // =========================================================================

    CollabTicketResponse createCollabTicket(
            HttpServletRequest request, ReadContext ctx, String issueKey) {
        Instant checked = Instant.now();
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        if (!isLiveCollabActive()) {
            return new CollabTicketResponse(false, null, null, null, null);
        }

        CollabTicketOptions opts = IssueJsonSupport.readOptionalBody(
                request, 1_024, CollabTicketOptions.class, new CollabTicketOptions(false));
        Actor actor = actors.resolveActor(request, ctx);
        String actorName = actors.actorDisplayName(ctx.workspaceId(), actor.type(), actor.id());
        String document = "issue:" + issue.id();
        String token = signCollabTicket(
                collabSecret,
                document,
                ctx.workspaceId().toString(),
                actor.type(),
                actor.id().toString(),
                actorName,
                checked);
        String expiresAt = checked.plusSeconds(300).truncatedTo(ChronoUnit.SECONDS).toString();
        String state = opts.state() ? loadCollabYStateBase64(issue) : null;
        return new CollabTicketResponse(true, token, document, expiresAt, state);
    }

    IssueView editIssueDescription(HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow initial = projection.loadIssueOrThrow(ctx, issueKey);
        EditDescriptionRequest req =
                IssueJsonSupport.readBody(request, ISSUE_BODY_MAX_BYTES, EditDescriptionRequest.class);
        if (req.edits() == null || req.edits().isEmpty()) {
            throw IssueApiException.badRequest("edits is required");
        }
        if (req.edits().size() > 100) {
            throw IssueApiException.badRequest("at most 100 edits may be submitted at once");
        }
        List<TextEdit> edits = req.edits().stream()
                .map(e -> new TextEdit(
                        sanitizeNullBytes(e.oldText()),
                        sanitizeNullBytes(e.newText()),
                        Boolean.TRUE.equals(e.replaceAll())))
                .toList();

        Actor actor = actors.resolveActor(request, ctx);

        if (isLiveCollabActive()) {
            IssueView liveEdited = tryLiveCollabDescriptionEdits(ctx, actor, initial, edits, req.message());
            if (liveEdited != null) {
                return liveEdited;
            }
        }

        record EditDescTx(IssueRow prev, IssueRow updated) {}
        EditDescTx txOut = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.sourceTaskId());
            IssueRow locked = jdbc.sql("""
                    SELECT * FROM issue WHERE id = ? AND workspace_id = ? FOR UPDATE
                    """)
                    .params(initial.id(), ctx.workspaceId())
                    .query(projection::readIssueRow)
                    .optional()
                    .orElseThrow(() -> IssueApiException.notFound("issue not found"));

            if (req.expectedRevision() != null && locked.revision() != req.expectedRevision()) {
                throw revisionConflict("issue", locked.id(), req.expectedRevision(), locked.revision());
            }

            String currentDesc = locked.description() == null ? "" : locked.description();
            ApplyEditsOutcome applied = IssueJsonSupport.applySequentialEdits(currentDesc, edits);
            if (applied.failure() != null) {
                String msg = switch (applied.failure().reason()) {
                    case "ambiguous" ->
                        "old_text matches more than once; quote more context or set replace_all";
                    case "empty" -> "old_text must not be empty";
                    default -> "old_text was not found in the description";
                };
                long descRev = locked.descriptionRevision() == null ? 0L : locked.descriptionRevision();
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("error", msg);
                body.put("code", "issue_description_edit_failed");
                body.put("failure", applied.failure());
                body.put("actual_revision", descRev);
                body.put("content", currentDesc);
                throw IssueApiException.conflict(body);
            }

            IssueApiException.checkMaxChars(
                    "description", applied.content(), IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);
            boolean changed = !Objects.equals(currentDesc, applied.content());
            if (!changed) {
                return new EditDescTx(locked, locked);
            }

            IssueRow updated = saveDescriptionInTx(locked, applied.content());
            return new EditDescTx(locked, updated);
        });

        if (!Objects.equals(txOut.prev().description(), txOut.updated().description())) {
            publishDescriptionChange(txOut.prev(), txOut.updated(), actor.type(), actor.id(), Map.of());
        }

        return projection.projectIssue(ctx, txOut.updated(), false, null, null);
    }

    // The caller holds the issue lock and has checked the appropriate revision.
    IssueRow saveDescriptionInTx(IssueRow locked, String content) {
        IssueRow updated = jdbc.sql("""
                UPDATE issue
                SET description = :desc,
                    revision = revision + 1,
                    description_revision = COALESCE(description_revision, 0) + 1,
                    last_activity_at = GREATEST(COALESCE(last_activity_at, updated_at), now()),
                    updated_at = now()
                WHERE id = :id AND workspace_id = :ws
                RETURNING *
                """)
                .param("desc", content)
                .param("id", locked.id())
                .param("ws", locked.workspaceId())
                .query(projection::readIssueRow)
                .single();

        long prevDescRev = locked.descriptionRevision() == null ? 0L : locked.descriptionRevision();
        recordDescriptionRevisionInTx(locked.id(), locked.workspaceId(), prevDescRev, locked.description());
        long newDescRev = updated.descriptionRevision() == null ? 1L : updated.descriptionRevision();
        recordDescriptionRevisionInTx(updated.id(), updated.workspaceId(), newDescRev, content);
        jdbc.sql(PRUNE_DESC_REVISIONS)
                .param("issue_id", updated.id())
                .param("keep_from", newDescRev - DESCRIPTION_REVISIONS_KEPT)
                .update();
        return updated;
    }

    void publishDescriptionChange(IssueRow previous, IssueRow updated, String type, UUID actor,
                                  Map<String, Object> extra) {
        var payload = buildIssueUpdatedEventPayload(updated.workspaceId(), previous, updated,
                false, false, false, false, false, false, true, false, false, false,
                List.of(), List.of(), null);
        payload.putAll(extra);
        actors.publishDomainEvent(new WorkspaceEvent("issue:updated", updated.workspaceId(), type, actor, payload, null));
    }

    // =========================================================================
    // Internal Helpers (Validation, Locks, Collab, Properties, Dispatch)
    // =========================================================================

    private void checkActiveDuplicateOnCreate(ReadContext ctx, String title, UUID projectId) {
        String normalized = title.trim().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT);
        Map<String, String> categories = workflows.loadStatusCategoryCache(ctx.workspaceId());
        List<IssueRow> matches = jdbc.sql("""
                SELECT * FROM issue
                WHERE workspace_id = :ws
                  AND triage_state IS NULL
                  AND (:project_id::uuid IS NULL AND project_id IS NULL OR project_id = :project_id::uuid)
                  AND lower(btrim(regexp_replace(title, '[[:space:]]+', ' ', 'g'))) = :norm
                ORDER BY created_at DESC
                LIMIT 10
                """)
                .param("ws", ctx.workspaceId())
                .param("project_id", projectId, Types.OTHER)
                .param("norm", normalized)
                .query(projection::readIssueRow)
                .list();
        for (IssueRow m : matches) {
            String cat = categories.getOrDefault(m.status(), "unstarted");
            if (!"done".equals(cat)
                    && !"closed".equals(cat)
                    && IssueDomainProjection.isProjectVisible(ctx, m.projectId())) {
                IssueView existingView = projection.projectIssue(ctx, m, false, null, null);
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("error", "an active issue with the same title already exists (" + existingView.identifier() + ")");
                body.put("code", "active_duplicate_issue");
                body.put("issue", existingView);
                throw IssueApiException.conflict(body);
            }
        }
    }

    private void validateAssigneePair(
            HttpServletRequest request, ReadContext ctx, String assigneeType, UUID assigneeId) {
        if (assigneeType == null && assigneeId == null) {
            return;
        }
        if ((assigneeType == null) != (assigneeId == null)) {
            throw IssueApiException.badRequest("assignee_type and assignee_id must be provided together");
        }
        switch (assigneeType) {
            case "member" -> {
                Boolean exists = jdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM member WHERE workspace_id = ? AND user_id = ?
                        )
                        """)
                        .params(ctx.workspaceId(), assigneeId)
                        .query(Boolean.class)
                        .single();
                if (!Boolean.TRUE.equals(exists)) {
                    throw IssueApiException.badRequest("assignee_id does not refer to a member of this workspace");
                }
            }
            case "agent" -> {
                record Ag(boolean archived) {}
                Ag ag = jdbc.sql("""
                        SELECT (archived_at IS NOT NULL) AS archived
                        FROM agent
                        WHERE id = ? AND workspace_id = ? AND kind = 'user'
                        """)
                        .params(assigneeId, ctx.workspaceId())
                        .query((rs, i) -> new Ag(rs.getBoolean("archived")))
                        .optional()
                        .orElseThrow(() -> IssueApiException.badRequest(
                                "assignee_id does not refer to an agent of this workspace"));
                if (ag.archived()) {
                    throw IssueApiException.badRequest("cannot assign to archived agent");
                }
                if (!actors.canInvokeAgent(request, ctx, assigneeId)) {
                    throw IssueApiException.forbidden("you do not have permission to assign work to this agent");
                }
            }
            case "squad" -> {
                record Sq(UUID leaderId, boolean archived) {}
                Sq sq = jdbc.sql("""
                        SELECT leader_id, (archived_at IS NOT NULL) AS archived
                        FROM squad
                        WHERE id = ? AND workspace_id = ?
                        """)
                        .params(assigneeId, ctx.workspaceId())
                        .query((rs, i) -> new Sq(
                                rs.getObject("leader_id", UUID.class), rs.getBoolean("archived")))
                        .optional()
                        .orElseThrow(() -> IssueApiException.badRequest(
                                "assignee_id does not refer to a squad in this workspace"));
                if (sq.archived()) {
                    throw IssueApiException.badRequest("cannot assign to an archived squad");
                }
                Boolean leaderActive = jdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM agent
                            WHERE id = ? AND workspace_id = ? AND archived_at IS NULL
                        )
                        """)
                        .params(sq.leaderId(), ctx.workspaceId())
                        .query(Boolean.class)
                        .single();
                if (!Boolean.TRUE.equals(leaderActive)) {
                    throw IssueApiException.badRequest("squad leader is archived; cannot assign to this squad");
                }
                if (!actors.canInvokeAgent(request, ctx, sq.leaderId())) {
                    throw IssueApiException.forbidden("you do not have permission to assign work to this squad");
                }
            }
            default -> throw IssueApiException.badRequest("assignee_type must be member, agent, or squad");
        }
    }

    private void verifyProjectVisibleAndActive(
            ReadContext ctx, UUID projectId, boolean allowArchivedSameProject) {
        record Proj(boolean archived) {}
        Proj p = jdbc.sql("""
                SELECT (archived_at IS NOT NULL) AS archived
                FROM project WHERE id = ? AND workspace_id = ?
                """)
                .params(projectId, ctx.workspaceId())
                .query((rs, i) -> new Proj(rs.getBoolean("archived")))
                .optional()
                .orElse(null);
        if (p == null || !IssueDomainProjection.isProjectVisible(ctx, projectId)) {
            throw IssueApiException.badRequest("project not found in this workspace");
        }
        if (p.archived() && !allowArchivedSameProject) {
            throw IssueApiException.conflict("project_archived", "project is archived");
        }
    }

    private void validateParentNoCycle(ReadContext ctx, UUID issueId, UUID newParentId) {
        if (issueId.equals(newParentId)) {
            throw IssueApiException.badRequest("an issue cannot be its own parent");
        }
        IssueRow parent = projection.loadIssueById(ctx, newParentId);
        if (parent == null) {
            throw IssueApiException.badRequest("parent issue not found in this workspace");
        }
        UUID cursor = parent.parentIssueId();
        int depth = 0;
        while (cursor != null && depth++ < 32) {
            if (issueId.equals(cursor)) {
                throw IssueApiException.badRequest("setting this parent would create a cycle");
            }
            cursor = jdbc.sql("SELECT parent_issue_id FROM issue WHERE id = ? AND workspace_id = ?")
                    .params(cursor, ctx.workspaceId())
                    .query((rs, i) -> rs.getObject("parent_issue_id", UUID.class))
                    .optional()
                    .orElse(null);
        }
    }

    private void verifyBlockerTargetsExist(ReadContext ctx, UUID selfId, List<UUID> blockerIds) {
        for (UUID bid : blockerIds) {
            if (selfId != null && selfId.equals(bid)) {
                throw IssueApiException.badRequest("an issue cannot block itself");
            }
            if (projection.loadIssueById(ctx, bid) == null) {
                throw IssueApiException.badRequest("blocker issue " + bid + " not found in this workspace");
            }
        }
    }

    private void ensureNoBlockerCycleInTx(UUID workspaceId, UUID issueId, UUID candidateBlockerId) {
        if (issueId.equals(candidateBlockerId)) {
            throw IssueApiException.badRequest("an issue cannot block itself");
        }
        // Check if candidateBlockerId directly or transitively depends on issueId.
        Set<UUID> visited = new HashSet<>();
        Deque<UUID> queue = new ArrayDeque<>();
        queue.add(candidateBlockerId);
        visited.add(candidateBlockerId);
        while (!queue.isEmpty()) {
            UUID cur = queue.poll();
            List<UUID> upstream = jdbc.sql("""
                    SELECT blocker_issue_id FROM issue_blocker
                    WHERE workspace_id = ? AND issue_id = ?
                    """)
                    .params(workspaceId, cur)
                    .query(UUID.class)
                    .list();
            for (UUID next : upstream) {
                if (issueId.equals(next)) {
                    throw IssueApiException.conflict(
                            "blocker_cycle", "adding this blocker would create a dependency cycle");
                }
                if (visited.add(next)) {
                    queue.add(next);
                }
            }
        }
    }

    private void lockAndValidateDuplicateMarkInTx(UUID workspaceId, UUID selfId, UUID targetOriginalId) {
        UUID first = selfId.compareTo(targetOriginalId) <= 0 ? selfId : targetOriginalId;
        UUID second = selfId.compareTo(targetOriginalId) <= 0 ? targetOriginalId : selfId;
        jdbc.sql("SELECT id FROM issue WHERE id = ? AND workspace_id = ? FOR UPDATE")
                .params(first, workspaceId)
                .query(UUID.class)
                .optional()
                .orElseThrow(() -> IssueApiException.badRequest("duplicate target issue not found"));
        if (!first.equals(second)) {
            jdbc.sql("SELECT id FROM issue WHERE id = ? AND workspace_id = ? FOR UPDATE")
                    .params(second, workspaceId)
                    .query(UUID.class)
                    .optional()
                    .orElseThrow(() -> IssueApiException.badRequest("duplicate target issue not found"));
        }
        record OrigState(String status, UUID duplicateOf) {}
        OrigState orig = jdbc.sql("SELECT status, duplicate_of_issue_id FROM issue WHERE id = ? AND workspace_id = ?")
                .params(targetOriginalId, workspaceId)
                .query((rs, i) -> new OrigState(
                        rs.getString("status"), rs.getObject("duplicate_of_issue_id", UUID.class)))
                .single();
        if ("cancelled".equals(orig.status()) && orig.duplicateOf() != null) {
            throw IssueApiException.badRequest(
                    "cannot mark an issue as a duplicate of another duplicate");
        }
    }

    private void verifyLabelsExistInWorkspace(UUID workspaceId, List<UUID> labelIds) {
        long found = jdbc.sql("""
                SELECT count(*) FROM issue_label
                WHERE workspace_id = ? AND resource_type = 'issue' AND id = ANY(?::uuid[])
                """)
                .params(workspaceId, new SqlArrayValue("uuid", labelIds.toArray()))
                .query(Long.class)
                .single();
        if (found != new HashSet<>(labelIds).size()) {
            throw IssueApiException.badRequest("one or more labels not found in this workspace");
        }
    }

    private int bindUnboundAttachmentsToIssueInTx(
            UUID workspaceId, Actor actor, UUID issueId, List<UUID> attachmentIds) {
        return jdbc.sql("""
                UPDATE attachment
                SET issue_id = :issue_id
                WHERE workspace_id = :ws
                  AND id = ANY(:ids::uuid[])
                  AND issue_id IS NULL
                  AND comment_id IS NULL
                  AND chat_message_id IS NULL
                  AND uploader_type = :utype
                  AND uploader_id = :uid
                """)
                .param("issue_id", issueId)
                .param("ws", workspaceId)
                .param("ids", new SqlArrayValue("uuid", attachmentIds.toArray()))
                .param("utype", actor.type())
                .param("uid", actor.id())
                .update();
    }

    private String normalizeMetadataJson(JsonNode metadata) {
        if (metadata == null || metadata.isNull()) {
            return "{}";
        }
        if (!metadata.isObject()) {
            throw IssueApiException.badRequest("metadata must be a JSON object");
        }
        String raw = metadata.toString();
        if (raw.getBytes(UTF_8).length > (64 << 10)) {
            throw IssueApiException.badRequest("metadata exceeds maximum size of 64 KiB");
        }
        return raw;
    }

    private String validateAndSerializeProperties(
            UUID workspaceId, JsonNode incoming, JsonNode currentExisting) {
        if (incoming == null || incoming.isNull()) {
            return "{}";
        }
        if (!incoming.isObject()) {
            throw IssueApiException.badRequest("invalid_issue_property", "properties must be a JSON object");
        }
        ObjectNode out = json.createObjectNode();
        List<String> keys = new ArrayList<>();
        incoming.fieldNames().forEachRemaining(keys::add);
        if (keys.isEmpty()) {
            return "{}";
        }
        List<UUID> propIds = new ArrayList<>(keys.size());
        for (String key : keys) {
            propIds.add(IssueJsonSupport.parseUuidOrBadRequest(key, "property id"));
        }
        propIds.sort(Comparator.naturalOrder());

        record PropDef(UUID id, String type, String configJson, boolean archived) {}
        Map<UUID, PropDef> defs = new HashMap<>();
        jdbc.sql("""
                SELECT id, type, config::text AS config, (archived_at IS NOT NULL) AS archived
                FROM issue_property
                WHERE workspace_id = ? AND id = ANY(?::uuid[])
                """)
                .params(workspaceId, new SqlArrayValue("uuid", propIds.toArray()))
                .query(rs -> {
                    UUID id = rs.getObject("id", UUID.class);
                    defs.put(id, new PropDef(
                            id,
                            rs.getString("type"),
                            rs.getString("config"),
                            rs.getBoolean("archived")));
                });

        for (String key : keys) {
            UUID pid = UUID.fromString(key);
            JsonNode val = incoming.get(key);
            if (val == null || val.isNull()) {
                continue;
            }
            PropDef def = defs.get(pid);
            if (def == null) {
                Map<String, Object> errBody = new LinkedHashMap<>();
                errBody.put("code", "invalid_issue_property");
                errBody.put("error", "unknown property definition: " + pid);
                errBody.put("property_id", pid.toString());
                throw new IssueApiException(400, errBody);
            }
            boolean unchangedExisting = currentExisting != null
                    && currentExisting.isObject()
                    && Objects.equals(currentExisting.get(key), val);
            if (def.archived() && !unchangedExisting) {
                Map<String, Object> errBody = new LinkedHashMap<>();
                errBody.put("code", "invalid_issue_property");
                errBody.put("error", "property definition is archived: " + pid);
                errBody.put("property_id", pid.toString());
                throw new IssueApiException(400, errBody);
            }
            validatePropertyValue(workspaceId, def.id(), def.type(), def.configJson(), val);
            out.set(pid.toString(), val);
        }

        String serialized = out.toString();
        if (serialized.getBytes(UTF_8).length > (32 << 10)) {
            throw IssueApiException.badRequest(
                    "issue_properties_too_large", "issue properties exceed 32 KiB limit");
        }
        return serialized;
    }

    private void validatePropertyValue(
            UUID workspaceId, UUID propId, String type, String configJson, JsonNode val) {
        boolean ok = switch (type) {
            case "text", "url" -> val.isTextual() && !val.textValue().isBlank();
            case "multi_text", "multi_url" -> val.isArray() && !val.isEmpty();
            case "number" -> val.isNumber() && Double.isFinite(val.doubleValue());
            case "checkbox" -> val.isBoolean();
            case "date" -> {
                if (!val.isTextual()) yield false;
                try {
                    LocalDate.parse(val.textValue());
                    yield true;
                } catch (Exception e) {
                    yield false;
                }
            }
            case "select" -> val.isTextual() && selectOptionExists(configJson, val.textValue());
            case "multi_select" -> {
                if (!val.isArray() || val.isEmpty()) yield false;
                boolean allValid = true;
                for (JsonNode item : val) {
                    if (!item.isTextual() || !selectOptionExists(configJson, item.textValue())) {
                        allValid = false;
                        break;
                    }
                }
                yield allValid;
            }
            case "actor" -> val.isTextual() && validMemberRef(workspaceId, val.textValue());
            case "multi_actor" -> {
                if (!val.isArray() || val.isEmpty()) yield false;
                boolean allValid = true;
                for (JsonNode item : val) {
                    if (!item.isTextual() || !validMemberRef(workspaceId, item.textValue())) {
                        allValid = false;
                        break;
                    }
                }
                yield allValid;
            }
            default -> false;
        };
        if (!ok) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("code", "invalid_issue_property");
            body.put("error", "invalid value for property " + propId + " of type " + type);
            body.put("property_id", propId.toString());
            throw new IssueApiException(400, body);
        }
    }

    private boolean selectOptionExists(String configJson, String optionId) {
        if (configJson == null || optionId == null || optionId.isEmpty()) {
            return false;
        }
        try {
            JsonNode cfg = json.readTree(configJson);
            for (JsonNode opt : cfg.path("options")) {
                if (optionId.equals(opt.path("id").asText())) {
                    return true;
                }
            }
        } catch (JsonProcessingException ignored) {
            return false;
        }
        return false;
    }

    private boolean validMemberRef(UUID workspaceId, String ref) {
        if (ref == null || !ref.startsWith("member:")) {
            return false;
        }
        UUID uid = ReadContext.parseId(ref.substring("member:".length()));
        return uid != null && actors.isActiveNonGuestMember(workspaceId, uid);
    }

    private IssueRunOutcome maybeDispatchAssigneeRun(
            HttpServletRequest request,
            ReadContext ctx,
            Actor actor,
            IssueRow issue,
            boolean assigneeChanged,
            boolean statusChanged,
            boolean enteredHandoffStep,
            boolean suppressRun,
            String handoffNote) {
        if (!assigneeChanged && !statusChanged && !enteredHandoffStep) {
            return null;
        }
        if (issue.assigneeType() == null
                || issue.assigneeId() == null
                || "member".equals(issue.assigneeType())) {
            return null;
        }
        String effectiveBuiltIn = workflows.effectiveBuiltInStatus(ctx.workspaceId(), issue.status());
        if ("backlog".equals(effectiveBuiltIn)
                || "done".equals(effectiveBuiltIn)
                || "cancelled".equals(effectiveBuiltIn)) {
            return null;
        }
        // Status change alone only wakes an already-assigned agent when moving out of backlog/triage/closed or on handoff.
        if (!assigneeChanged && !enteredHandoffStep) {
            return null;
        }
        if (suppressRun) {
            return new IssueRunOutcome("skipped", null, "suppressed");
        }

        UUID targetAgentId = workflows.resolveAssigneeAgentId(
                ctx.workspaceId(), issue.assigneeType(), issue.assigneeId());
        if (targetAgentId == null) {
            return new IssueRunOutcome("blocked", null, "target_unavailable");
        }
        Boolean onAssign = jdbc.sql("""
                SELECT COALESCE((runtime_config->'triggers'->>'on_assign')::boolean, TRUE)
                FROM agent WHERE id = ? AND workspace_id = ?
                """)
                .params(targetAgentId, ctx.workspaceId())
                .query(Boolean.class)
                .optional()
                .orElse(false);
        if (!Boolean.TRUE.equals(onAssign)) {
            return new IssueRunOutcome("skipped", null, "trigger_disabled");
        }
        if (!actors.canInvokeAgent(request, ctx, targetAgentId)) {
            return new IssueRunOutcome("blocked", null, "invocation_not_allowed");
        }

        boolean isLeader = "squad".equals(issue.assigneeType());
        UUID squadId = isLeader ? issue.assigneeId() : null;
        UUID actorUserId = "member".equals(actor.type()) ? actor.userId() : null;

        try {
            TaskRecord created = taskQueue.enqueueIssueTask(new IssueTaskEnqueueRequest(
                    ctx.workspaceId(),
                    issue.id(),
                    targetAgentId,
                    issue.priority(),
                    RunOrigin.DERIVED,
                    actorUserId,
                    null,
                    List.of(),
                    false,
                    isLeader,
                    squadId,
                    handoffNote,
                    issue.status(),
                    enteredHandoffStep ? issue.revision() : null,
                    false,
                    false,
                    null,
                    null,
                    false));
            actors.maybeAutoArchiveActorInboxOnAgentTrigger(ctx.workspaceId(), issue.id(), actor);
            return new IssueRunOutcome("queued", created.id().toString(), null);
        } catch (DuplicatePendingTaskException e) {
            return new IssueRunOutcome("skipped", null, "already_active");
        } catch (IssueInTriageException e) {
            return new IssueRunOutcome("blocked", null, "issue_in_triage");
        } catch (IssueHasBlockersException e) {
            return new IssueRunOutcome("blocked", null, "issue_blocked");
        } catch (AttributionFailClosedException e) {
            return new IssueRunOutcome("blocked", null, "attribution_blocked");
        } catch (ProjectAccessDeniedException e) {
            return new IssueRunOutcome("blocked", null, "project_access_blocked");
        } catch (TaskQueueException e) {
            return new IssueRunOutcome("blocked", null, "target_unavailable");
        }
    }

    private void stopPreviousAssigneeRuns(UUID workspaceId, IssueRow prev, Actor actor) {
        UUID prevAgent = workflows.resolveAssigneeAgentId(workspaceId, prev.assigneeType(), prev.assigneeId());
        if (prevAgent == null) {
            return;
        }
        List<UUID> activeTaskIds = jdbc.sql("""
                SELECT id FROM agent_task_queue
                WHERE issue_id = ? AND agent_id = ?
                  AND status IN ('queued', 'deferred', 'dispatched', 'running', 'waiting_local_directory')
                """)
                .params(prev.id(), prevAgent)
                .query(UUID.class)
                .list();
        var cancelActor = actors.toCancellationActor(actor);
        for (UUID tid : activeTaskIds) {
            try {
                taskQueue.cancelTask(tid, cancelActor);
            } catch (Exception ignored) {
                // Best-effort cancellation on handoff.
            }
        }
    }

    private Map<String, Object> buildIssueUpdatedEventPayload(
            UUID workspaceId,
            IssueRow prev,
            IssueRow updated,
            boolean assigneeChanged,
            boolean statusChanged,
            boolean priorityChanged,
            boolean projectChanged,
            boolean startDateChanged,
            boolean dueDateChanged,
            boolean descriptionChanged,
            boolean titleChanged,
            boolean parentChanged,
            boolean stageChanged,
            List<UUID> addedBlockers,
            List<UUID> removedBlockers,
            ResolvedHandoff handoff) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("issue", projection.projectIssueUnfiltered(workspaceId, updated));
        p.put("assignee_changed", assigneeChanged);
        p.put("status_changed", statusChanged);
        p.put("priority_changed", priorityChanged);
        p.put("project_changed", projectChanged);
        p.put("start_date_changed", startDateChanged);
        p.put("due_date_changed", dueDateChanged);
        p.put("description_changed", descriptionChanged);
        p.put("title_changed", titleChanged);
        p.put("parent_changed", parentChanged);
        p.put("stage_changed", stageChanged);
        p.put("prev_project_id", prev.projectId() == null ? null : prev.projectId().toString());
        p.put("prev_parent_issue_id", prev.parentIssueId() == null ? null : prev.parentIssueId().toString());
        p.put("prev_stage", prev.stage());
        p.put("prev_title", prev.title());
        p.put("prev_assignee_type", prev.assigneeType());
        p.put("prev_assignee_id", prev.assigneeId() == null ? null : prev.assigneeId().toString());
        p.put("prev_status", prev.status());
        p.put("prev_priority", prev.priority());
        p.put("prev_start_date", prev.startDate());
        p.put("prev_due_date", prev.dueDate());
        p.put("prev_description", prev.description());
        p.put("creator_type", prev.creatorType());
        p.put("creator_id", prev.creatorId() == null ? "" : prev.creatorId().toString());
        UUID curDup = updated.activeDuplicateTarget();
        UUID prevDup = prev.activeDuplicateTarget();
        p.put("duplicate_of_issue_id", curDup == null ? null : curDup.toString());
        p.put("prev_duplicate_of_issue_id", prevDup == null ? null : prevDup.toString());
        p.put("blockers_changed", !addedBlockers.isEmpty() || !removedBlockers.isEmpty());
        if (!addedBlockers.isEmpty()) {
            p.put("blockers_added", addedBlockers.stream().map(UUID::toString).toList());
        }
        if (!removedBlockers.isEmpty()) {
            p.put("blockers_removed", removedBlockers.stream().map(UUID::toString).toList());
        }
        if (handoff != null) {
            Map<String, Object> wf = new LinkedHashMap<>();
            wf.put("workflow_id", handoff.workflow().id().toString());
            wf.put("workflow_name", handoff.workflow().name());
            wf.put("status_key", handoff.step().statusKey());
            wf.put("handler_type", handoff.assigneeType());
            wf.put("handler_id", handoff.assigneeId().toString());
            wf.put("brief", handoff.brief());
            p.put("workflow_handoff", wf);
        }
        return p;
    }

    private void recordDescriptionRevisionInTx(UUID issueId, UUID workspaceId, long revision, String content) {
        jdbc.sql(INSERT_DESC_REVISION)
                .param("issue_id", issueId)
                .param("workspace_id", workspaceId)
                .param("revision", revision)
                .param("content", content == null ? "" : content)
                .update();
    }

    private String loadDescriptionRevisionContent(UUID issueId, long revision) {
        return jdbc.sql(GET_DESC_REVISION_CONTENT)
                .param("issue_id", issueId)
                .param("revision", revision)
                .query(String.class)
                .optional()
                .orElse(null);
    }

    private boolean isLiveCollabActive() {
        if (collabHttpClient == null) {
            return false;
        }
        try {
            return PublicFeatureFlags.issueDescriptionLive(env);
        } catch (IOException e) {
            return false;
        }
    }

    private static boolean onlyDescriptionKeys(ParsedObject parsed) {
        for (String key : parsed.rawFields().keySet()) {
            if (!"description".equals(key)
                    && !"description_base_revision".equals(key)
                    && !"description_base".equals(key)) {
                return false;
            }
        }
        return true;
    }

    private IssueView tryLiveCollabDescriptionWrite(
            ReadContext ctx, Actor actor, IssueRow issue, UpdateIssueRequest body) {
        Long base = body.descriptionBaseRevision();
        String baseContent = body.descriptionBase();
        if (base != null) {
            long current = Objects.requireNonNullElse(issue.descriptionRevision(), 0L);
            baseContent = base == current ? Objects.toString(issue.description(), "")
                    : base >= 0 && base < current ? loadDescriptionRevisionContent(issue.id(), base) : null;
            if (baseContent == null) throw revisionConflict("issue_description", issue.id(), base, current);
        }
        var payload = buildCollabActorPayload(ctx.workspaceId(), actor);
        if (baseContent != null) payload.put("base_content", sanitizeNullBytes(baseContent));
        payload.put("content", sanitizeNullBytes(body.description()));
        return callCollabService(ctx, issue, "write", payload);
    }

    // A mixed-field or revision-pinned update must commit atomically before it
    // can be merged into an open editor. A closed editor needs no extra write.
    private void syncLiveDescription(Actor actor, IssueRow previous, IssueRow updated) {
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            var flushed = sendCollab(updated.id(), "flush", json.createObjectNode(), Duration.ofSeconds(2));
            if (flushed == null || !flushed.loaded()) return;
            var payload = buildCollabActorPayload(updated.workspaceId(), actor);
            payload.put("base_content", Objects.toString(previous.description(), ""));
            payload.put("content", Objects.toString(updated.description(), ""));
            long remaining = deadline - System.nanoTime();
            if (remaining > 0) sendCollab(updated.id(), "write", payload, Duration.ofNanos(remaining));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            LOG.warn("Failed to synchronize live issue description {} ({})", updated.id(), e.getClass().getSimpleName());
        }
    }

    private IssueView tryLiveCollabDescriptionEdits(
            ReadContext ctx, Actor actor, IssueRow issue, List<TextEdit> edits, String message) {
        ObjectNode payload = buildCollabActorPayload(ctx.workspaceId(), actor);
        if (message != null && !message.isBlank()) {
            payload.put("message", message.strip());
        }
        ArrayNode arr = payload.putArray("edits");
        for (TextEdit edit : edits) {
            ObjectNode item = arr.addObject()
                    .put("old_text", edit.oldText())
                    .put("new_text", edit.newText());
            if (edit.replaceAll()) {
                item.put("replace_all", true);
            }
        }
        return callCollabService(ctx, issue, "edit", payload);
    }

    private ObjectNode buildCollabActorPayload(UUID workspaceId, Actor actor) {
        ObjectNode payload = JsonNodeFactory.instance.objectNode();
        payload.putObject("actor")
                .put("type", actor.type())
                .put("id", actor.id().toString())
                .put("name", actors.actorDisplayName(workspaceId, actor.type(), actor.id()));
        if (actor.sourceTaskId() != null) {
            payload.put("task_id", actor.sourceTaskId().toString());
        }
        return payload;
    }

    private record LiveResult(String status, long revision, String content, List<Map<String, String>> conflicts,
                              IssueJsonSupport.EditFailure failure, boolean loaded) {}

    private LiveResult sendCollab(UUID id, String op, ObjectNode payload, Duration timeout)
            throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(collabEndpoint + id + "/" + op))
                .timeout(timeout).header("X-Collab-Secret", collabSecret).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(payload.toString(), UTF_8)).build();
        var response = collabHttpClient.send(request, ignored -> new CollabResponseBody());
        int code = response.statusCode();
        if (code >= 500) return null;
        if (code == 404) throw IssueApiException.notFound("issue not found");
        if (code != 200 && code != 409 && code != 413) {
            throw IssueApiException.internal(op.equals("edit") ? "failed to edit issue description" : "failed to update issue");
        }
        LiveResult result = RequestJson.reader(LiveResult.class)
                .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .readValue(response.body());
        if (result == null) throw IssueApiException.internal("failed to update issue");
        return result;
    }

    private IssueView callCollabService(ReadContext ctx, IssueRow issue, String op, ObjectNode payload) {
        LiveResult result;
        try {
            result = sendCollab(issue.id(), op, payload, Duration.ofSeconds(15));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw IssueApiException.internal("failed to update issue");
        } catch (IOException e) {
            return null;
        }
        if (result == null) return null;
        String content = Objects.toString(result.content(), "");
        switch (Objects.toString(result.status(), "")) {
            case "ok" -> {
                IssueRow refreshed = projection.loadIssueById(ctx, issue.id());
                if (refreshed == null) throw IssueApiException.internal("failed to load issue");
                return projection.projectIssue(ctx, refreshed, false, null, null);
            }
            case "gone" -> throw IssueApiException.notFound("issue not found");
            case "too_large" -> throw new IssueApiException(413, Map.of(
                    "error", "description must be at most " + IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS
                            + " characters; put long content in an attachment", "code", "field_too_long",
                    "field", "description", "max_chars", IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS));
            case "conflict" -> throw IssueApiException.conflict(Map.of(
                    "error", "the description overlaps edits made since its base revision",
                    "code", "issue_description_merge_conflict", "actual_revision", result.revision(),
                    "content", content, "conflicts", Objects.requireNonNullElse(result.conflicts(), List.of())));
            case "edit_failed" -> {
                var failure = result.failure() == null
                        ? new IssueJsonSupport.EditFailure("not_found", 0, 0) : result.failure();
                String reason = Objects.toString(failure.reason(), "");
                var details = new LinkedHashMap<String, Object>();
                details.put("reason", reason);
                details.put("index", failure.index());
                if (failure.matches() > 0) details.put("matches", failure.matches());
                String message = switch (reason) {
                    case "ambiguous" -> "old_text matches more than once; quote more context or set replace_all";
                    case "empty" -> "old_text must not be empty";
                    default -> "old_text was not found in the description";
                };
                throw IssueApiException.conflict(Map.of("error", message, "code", "issue_description_edit_failed",
                        "failure", details, "actual_revision", result.revision(), "content", content));
            }
            default -> throw IssueApiException.internal("failed to update issue");
        }
    }

    private String loadCollabYStateBase64(IssueRow issue) {
        return jdbc.sql(GET_DESC_FOR_COLLAB)
                .param("issue_id", issue.id())
                .query((rs, n) -> {
                    UUID ws = rs.getObject("workspace_id", UUID.class);
                    Long yRev = rs.getObject("ystate_revision", Long.class);
                    byte[] ystate = rs.getBytes("ystate");
                    if (!issue.workspaceId().equals(ws)
                            || ystate == null
                            || !Objects.equals(issue.descriptionRevision(), yRev)
                            || ystate.length > COLLAB_STATE_MAX_BYTES) {
                        return "";
                    }
                    int descBytes = issue.description() == null ? 0 : issue.description().getBytes(UTF_8).length;
                    if (ystate.length > (1 << 20) && ystate.length > 4L * descBytes) {
                        return "";
                    }
                    return Base64.getEncoder().encodeToString(ystate);
                })
                .optional()
                .orElse("");
    }

    private static String signCollabTicket(
            String secret,
            String document,
            String workspace,
            String type,
            String id,
            String name,
            Instant issued) {
        ObjectNode data = JsonNodeFactory.instance.objectNode()
                .put("d", document)
                .put("w", workspace)
                .put("t", type)
                .put("i", id)
                .put("n", name)
                .put("ro", false)
                .put("exp", issued.plusSeconds(300).getEpochSecond())
                .put("iat", issued.toEpochMilli());
        String payload = URL_BASE64.encodeToString(GoJson.htmlSafe(data.toString()).getBytes(UTF_8));
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(UTF_8), "HmacSHA256"));
            return payload + "." + URL_BASE64.encodeToString(mac.doFinal(payload.getBytes(UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Unable to sign collaboration ticket", e);
        }
    }

    private UUID resolveOrLookupSystemAgentForRuntime(UUID workspaceId, UUID runtimeId) {
        UUID existing = jdbc.sql("""
                SELECT id FROM agent
                WHERE workspace_id = ? AND runtime_id = ? AND archived_at IS NULL
                ORDER BY (kind = 'system') DESC, created_at ASC
                LIMIT 1
                """)
                .params(workspaceId, runtimeId)
                .query(UUID.class)
                .optional()
                .orElse(null);
        if (existing != null) {
            return existing;
        }
        String rtMode = jdbc.sql("SELECT runtime_mode FROM agent_runtime WHERE id = ?")
                .param(runtimeId)
                .query(String.class)
                .optional()
                .orElse("local");
        UUID minted = UuidV7.next();
        jdbc.sql("""
                INSERT INTO agent (id, workspace_id, runtime_id, name, runtime_mode, kind, visibility, permission_mode)
                VALUES (?, ?, ?, 'Quick Create Helper', ?, 'system', 'private', 'private')
                """)
                .params(minted, workspaceId, runtimeId, rtMode)
                .update();
        return minted;
    }

    private UUID verifyUserAgentReadyForQuickCreate(UUID workspaceId, UUID agentId) {
        record AgRt(UUID runtimeId, boolean archived, String rtStatus) {}
        AgRt row = jdbc.sql("""
                SELECT a.runtime_id, (a.archived_at IS NOT NULL) AS archived, r.status AS rt_status
                FROM agent a
                LEFT JOIN agent_runtime r ON r.id = a.runtime_id
                WHERE a.id = ? AND a.workspace_id = ? AND a.kind = 'user'
                """)
                .params(agentId, workspaceId)
                .query((rs, i) -> new AgRt(
                        rs.getObject("runtime_id", UUID.class),
                        rs.getBoolean("archived"),
                        rs.getString("rt_status")))
                .optional()
                .orElseThrow(() -> IssueApiException.dispatchBlocked("target_unavailable", "agent not found"));
        if (row.archived()) {
            throw IssueApiException.dispatchBlocked("target_unavailable", "agent is archived");
        }
        if (row.runtimeId() == null) {
            throw IssueApiException.dispatchBlocked("runtime_unusable", "agent has no runtime");
        }
        if ("offline".equals(row.rtStatus())) {
            throw IssueApiException.dispatchBlocked("runtime_offline", "agent runtime is offline");
        }
        if (!"online".equals(row.rtStatus())) {
            throw IssueApiException.dispatchBlocked("runtime_unusable", "agent runtime is not available");
        }
        return row.runtimeId();
    }

    private void deleteS3UrlsBestEffort(List<String> urls) {
        if (urls == null || urls.isEmpty()) {
            return;
        }
        List<String> keys = new ArrayList<>();
        for (String u : urls) {
            if (u != null && !u.isBlank()) {
                String k = storage.keyFromUrl(u);
                if (k != null && !k.isBlank()) {
                    keys.add(k);
                }
            }
        }
        if (!keys.isEmpty()) {
            try {
                storage.deleteObjects(keys);
            } catch (IOException e) {
                LOG.warn("Best-effort S3 delete failed on issue delete: {}", e.getMessage());
            }
        }
    }

    private static List<UUID> parseUuidList(List<String> raw, String field) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        Set<UUID> out = new LinkedHashSet<>();
        for (String s : raw) {
            out.add(IssueJsonSupport.parseUuidOrBadRequest(s, field));
        }
        return List.copyOf(out);
    }

    private static LocalDate parseOptionalDate(String raw, String field) {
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
            throw IssueApiException.badRequest("invalid " + field + "; expected YYYY-MM-DD");
        }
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
        body.put("error", entity + " has changed since edit started");
        body.put("code", "edit_conflict");
        body.put("entity", entity);
        body.put("id", id.toString());
        return IssueApiException.conflict(body);
    }
}
