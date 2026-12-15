package ai.multica.server.workspaces;

import ai.multica.server.UuidV7;
import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.cloud.CloudClient;
import ai.multica.server.cloud.FeatureDecision;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workspaces.InvitationRateLimiter.Decision;
import ai.multica.server.workspaces.WorkspaceEntitlementService.MemberLimitCheck;
import ai.multica.server.workspaces.WorkspaceEntitlementService.OverLimitAttempt;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import ai.multica.server.workspaces.WorkspaceModels.InvitationView;
import ai.multica.server.workspaces.WorkspaceModels.MemberView;
import ai.multica.server.workspaces.WorkspaceModels.MemberWithUserView;
import ai.multica.server.workspaces.WorkspaceModels.WorkspaceView;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements workspace lifecycle mutations, member role/project management, invitations,
 * share-link joins, and project deletion.
 */
@Service
class WorkspaceMutationService {
    private static final int MAX_GUEST_PROJECTS = 1000;
    private static final Duration INVITATION_TTL = Duration.ofDays(7);

    private static final SqlcQueries WS_SQL = SqlcQueries.load("workspace.sql");
    private static final SqlcQueries MEMBER_SQL = SqlcQueries.load("member.sql");
    private static final SqlcQueries INV_SQL = SqlcQueries.load("invitation.sql");
    private static final SqlcQueries SHARE_SQL = SqlcQueries.load("share_link.sql");
    private static final SqlcQueries PROJ_SQL = SqlcQueries.load("project.sql");
    private static final SqlcQueries PROJ_MEM_SQL = SqlcQueries.load("project_member.sql");
    private static final SqlcQueries PROJ_SUB_SQL = SqlcQueries.load("project_subscriber.sql");
    private static final SqlcQueries STATUS_SQL = SqlcQueries.load("issue_status.sql");
    private static final SqlcQueries SEARCH_SQL = SqlcQueries.load("search_index.sql");
    private static final SqlcQueries VIEW_SQL = SqlcQueries.load("issue_view.sql");
    private static final SqlcQueries CHAT_SQL = SqlcQueries.load("chat.sql");

    private static final String CREATE_WORKSPACE =
            WS_SQL.statement("CreateWorkspace", "name", "slug", "description", "context", "issue_prefix");
    private static final String GET_WORKSPACE = WS_SQL.statement("GetWorkspace", "id");
    private static final String UPDATE_WORKSPACE = WS_SQL.statement("UpdateWorkspace", "id");

    private static final String CREATE_MEMBER = MEMBER_SQL.statement("CreateMember");
    private static final String GET_MEMBER = MEMBER_SQL.statement("GetMember", "id");
    private static final String GET_MEMBER_FOR_UPDATE = MEMBER_SQL.statement("GetMemberForUpdate", "id");
    private static final String GET_MEMBER_BY_USER_AND_WS =
            MEMBER_SQL.statement("GetMemberByUserAndWorkspace", "user_id", "workspace_id");
    private static final String LOCK_WORKSPACE_OWNERS = MEMBER_SQL.statement("LockWorkspaceOwners", "workspace_id");
    private static final String UPDATE_MEMBER_ROLE = MEMBER_SQL.statement("UpdateMemberRole", "id", "role");
    private static final String LIST_MEMBERS = MEMBER_SQL.statement("ListMembers", "workspace_id");

    private static final String CREATE_INVITATION = INV_SQL.statement(
            "CreateInvitation",
            "id",
            "workspace_id",
            "inviter_id",
            "invitee_email",
            "invitee_user_id",
            "role",
            "expires_at");
    private static final String GET_INVITATION = INV_SQL.statement("GetInvitation", "id");
    private static final String GET_PENDING_INV_BY_EMAIL =
            INV_SQL.statement("GetPendingInvitationByEmail", "workspace_id", "invitee_email");
    private static final String EXPIRE_STALE_PENDING_INVS =
            INV_SQL.statement("ExpireStalePendingInvitations", "workspace_id", "invitee_email");
    private static final String ACCEPT_INVITATION = INV_SQL.statement("AcceptInvitation", "id");

    private static final String GET_ACTIVE_SHARE_LINK_BY_CODE =
            SHARE_SQL.statement("GetActiveShareLinkByCode", "code");
    private static final String CLAIM_SHARE_LINK_BY_ID = SHARE_SQL.statement("ClaimShareLinkByID", "id");

    private static final String SEED_ISSUE_STATUSES = STATUS_SQL.statement("SeedIssueStatusEntries");
    private static final String LIST_WORKSPACE_PROJECT_IDS = PROJ_MEM_SQL.statement("ListWorkspaceProjectIDs");
    private static final String COUNT_PROJECTS_USER_NOT_MEMBER_OF =
            PROJ_MEM_SQL.statement("CountProjectsUserIsNotMemberOf");
    private static final String ADD_USER_TO_PROJECTS = PROJ_MEM_SQL.statement("AddUserToProjects");
    private static final String REMOVE_USER_FROM_PROJECTS_EXCEPT =
            PROJ_MEM_SQL.statement("RemoveUserFromProjectsExcept");
    private static final String DELETE_PROJECT_MEMBERS_BY_USER = PROJ_MEM_SQL.statement("DeleteProjectMembersByUser");
    private static final String MARK_SEARCH_ACCESS_CHANGED = SEARCH_SQL.statement("MarkSearchAccessChanged");

    private static final String GET_PROJECT_IN_WORKSPACE =
            PROJ_SQL.statement("GetProjectInWorkspace", "id", "workspace_id");
    private static final String LOCK_PROJECT_FOR_DELETE =
            PROJ_SQL.statement("LockProjectForDelete", "id", "workspace_id");
    private static final String CLEAR_CHAT_SESSION_PROJECT =
            CHAT_SQL.statement("ClearChatSessionProjectByProject", "project_id", "workspace_id");
    private static final String DELETE_ISSUE_VIEWS_BY_PROJECT_SCOPE =
            VIEW_SQL.statement("DeleteIssueViewsByProjectScope", "workspace_id", "scope_id");
    private static final String DELETE_PROJECT_MEMBERS_BY_PROJECT =
            PROJ_MEM_SQL.statement("DeleteProjectMembersByProject");
    private static final String DELETE_PROJECT_SUBSCRIBERS_BY_PROJECT =
            PROJ_SUB_SQL.statement("DeleteProjectSubscribersByProject");
    private static final String DELETE_PROJECT = PROJ_SQL.statement("DeleteProject", "id", "workspace_id");

    record CreateWorkspaceRequest(
            String name, String slug, String description, String context, String issuePrefix) {}

    record CreateInvitationRequest(String email, String role, List<String> projectIds) {}

    record UpdateMemberRequest(String role, List<String> projectIds) {}

    record SetMemberProjectsRequest(List<String> projectIds) {}

    record JoinByShareLinkRequest(String code) {}

    private record UserBasic(UUID id, String name, String email, String avatarUrl) {}

    private record InvitationRow(
            UUID id,
            UUID workspaceId,
            UUID inviterId,
            String inviteeEmail,
            UUID inviteeUserId,
            String role,
            List<UUID> projectIds,
            String status,
            Instant expiresAt,
            InvitationView view) {}

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final Environment env;
    private final ObjectMapper json;
    private final AvatarUrls avatars;
    private final WorkspaceEntitlementService entitlements;
    private final MemberRevocationService revocation;
    private final WorkspaceTeardownService teardown;
    private final InvitationRateLimiter invitationRateLimiter;
    private final WorkspaceMailService mail;
    private final CollabRevalidator collab;
    private final ApplicationEventPublisher events;

    WorkspaceMutationService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            Environment env,
            ObjectMapper json,
            AvatarUrls avatars,
            WorkspaceEntitlementService entitlements,
            MemberRevocationService revocation,
            WorkspaceTeardownService teardown,
            InvitationRateLimiter invitationRateLimiter,
            WorkspaceMailService mail,
            CollabRevalidator collab,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.env = env;
        this.json = json;
        this.avatars = avatars;
        this.entitlements = entitlements;
        this.revocation = revocation;
        this.teardown = teardown;
        this.invitationRateLimiter = invitationRateLimiter;
        this.mail = mail;
        this.collab = collab;
        this.events = events;
    }

    // =========================================================================
    // Route 1: POST /api/workspaces/
    // =========================================================================

    WorkspaceView createWorkspace(UUID userId, CreateWorkspaceRequest req) {
        if ("true".equalsIgnoreCase(env.getProperty("DISABLE_WORKSPACE_CREATION", "").strip())) {
            throw HttpFailure.error(403, "workspace creation is disabled for this instance");
        }
        Set<String> allowedEmails = parseAllowedEmails(env.getProperty("WORKSPACE_CREATION_ALLOWED_EMAILS", ""));
        if (!allowedEmails.isEmpty()) {
            UserBasic user = loadUserBasic(userId);
            if (user == null) {
                throw HttpFailure.error(401, "user not found");
            }
            if (!allowedEmails.contains(user.email().strip().toLowerCase(Locale.ROOT))) {
                throw HttpFailure.error(403, "workspace creation is restricted to selected users on this instance");
            }
        }

        String name = req.name() == null ? "" : req.name().strip();
        String slug = req.slug() == null ? "" : req.slug().strip().toLowerCase(Locale.ROOT);
        if (name.isEmpty() || slug.isEmpty()) {
            throw HttpFailure.error(400, "name and slug are required");
        }
        if (!ReservedSlugs.isValidSlugFormat(slug)) {
            throw HttpFailure.error(400, "slug must contain only lowercase letters, numbers, and hyphens");
        }
        if (ReservedSlugs.isReserved(slug)) {
            throw HttpFailure.error(400, "slug is reserved");
        }

        String issuePrefix = "";
        if (req.issuePrefix() != null) {
            issuePrefix = ReservedSlugs.normalizeIssuePrefixOrThrow(req.issuePrefix());
        }
        if (issuePrefix.isEmpty()) {
            issuePrefix = ReservedSlugs.defaultIssuePrefixFromSlug(slug);
        }

        final String finalPrefix = issuePrefix;
        WorkspaceView created;
        try {
            created = transactions.execute(tx -> {
                UUID wsId = jdbc.sql(CREATE_WORKSPACE)
                        .param("name", name)
                        .param("slug", slug)
                        .param("description", req.description(), Types.VARCHAR)
                        .param("context", req.context(), Types.VARCHAR)
                        .param("issue_prefix", finalPrefix)
                        .query((rs, row) -> rs.getObject("id", UUID.class))
                        .single();

                WorkspaceView updated = jdbc.sql(UPDATE_WORKSPACE)
                        .param("id", wsId)
                        .param("name", null, Types.VARCHAR)
                        .param("description", null, Types.VARCHAR)
                        .param("context", null, Types.VARCHAR)
                        .param("settings", "{\"agent_git_identity_mode\":\"bot\"}", Types.OTHER)
                        .param("repos", null, Types.OTHER)
                        .param("issue_prefix", null, Types.VARCHAR)
                        .param("avatar_url", null, Types.VARCHAR)
                        .query((rs, row) -> WorkspaceView.map(rs, json, avatars))
                        .single();

                MemberView ownerMember = jdbc.sql(CREATE_MEMBER)
                        .param("workspace_id", wsId)
                        .param("user_id", userId)
                        .param("role", "owner")
                        .query((rs, row) -> MemberView.map(rs))
                        .optional()
                        .orElseThrow(() -> HttpFailure.error(500, "failed to add owner"));

                jdbc.sql(SEED_ISSUE_STATUSES)
                        .param("workspace_id", wsId)
                        .update();

                return updated;
            });
        } catch (DataAccessException e) {
            if (isUniqueViolation(e)) {
                throw HttpFailure.error(409, "workspace slug already exists");
            }
            throw HttpFailure.error(500, "failed to create workspace");
        }

        notifyDaemonsWorkspacesChanged(List.of(userId));
        return created;
    }

    // =========================================================================
    // Routes 2 & 3: PUT & PATCH /api/workspaces/{id}/
    // =========================================================================

    WorkspaceView updateWorkspace(ReadContext ctx, ObjectNode body) {
        UUID wsId = ctx.workspaceId();
        String nameParam = null;
        if (body.has("name") && !body.get("name").isNull()) {
            if (!body.get("name").isTextual()) {
                throw HttpFailure.error(400, "invalid request body");
            }
            nameParam = body.get("name").asText().strip();
            if (nameParam.isEmpty()) {
                throw HttpFailure.error(400, "name is required");
            }
        }

        String descriptionParam = optionalTextField(body, "description");
        String contextParam = optionalTextField(body, "context");

        ExistingRow existing = null;

        String settingsParam = null;
        if (body.has("settings") && !body.get("settings").isNull()) {
            JsonNode settingsNode = body.get("settings");
            if (settingsNode.isObject()) {
                ObjectNode incoming = (ObjectNode) settingsNode.deepCopy();
                ObjectNode stored = null;
                if (incoming.has(WorkspaceRepoValidator.PR_AUTO_COMPLETE_LEGACY_KEY)) {
                    existing = loadExistingWorkspaceSettingsAndAvatar(wsId);
                    stored = existing == null
                            ? json.createObjectNode()
                            : WorkspaceModels.parseJsonObject(existing.settingsJson(), json);
                }
                WorkspaceRepoValidator.validateAndReconcileSettings(stored, incoming);
                settingsParam = incoming.toString();
            } else {
                settingsParam = settingsNode.toString();
            }
        }

        String reposParam = null;
        if (body.has("repos") && !body.get("repos").isNull()) {
            ArrayNode normalizedRepos = WorkspaceRepoValidator.validateAndNormalizeRepos(body.get("repos"), json);
            reposParam = normalizedRepos.toString();
        }

        String issuePrefixParam = null;
        if (body.has("issue_prefix") && !body.get("issue_prefix").isNull()) {
            if (!body.get("issue_prefix").isTextual()) {
                throw HttpFailure.error(400, "invalid request body");
            }
            String normalizedPrefix = ReservedSlugs.normalizeIssuePrefixOrThrow(body.get("issue_prefix").asText());
            if (!normalizedPrefix.isEmpty()) {
                issuePrefixParam = normalizedPrefix;
            }
        }

        String avatarParam = null;
        if (body.has("avatar_url") && !body.get("avatar_url").isNull()) {
            if (!body.get("avatar_url").isTextual()) {
                throw HttpFailure.error(400, "invalid request body");
            }
            if (existing == null) {
                existing = loadExistingWorkspaceSettingsAndAvatar(wsId);
            }
            String rawAvatar = body.get("avatar_url").asText().strip();
            String currentAvatar = existing == null || existing.avatarUrl() == null ? "" : existing.avatarUrl();
            avatarParam = avatars.accepted(rawAvatar, currentAvatar)
                    .orElseThrow(() -> HttpFailure.error(
                            403,
                            "avatar_url must reference a standalone image upload, not a file attached to an issue, comment, or chat"));
        }

        WorkspaceView updated = jdbc.sql(UPDATE_WORKSPACE)
                .param("id", wsId)
                .param("name", nameParam, Types.VARCHAR)
                .param("description", descriptionParam, Types.VARCHAR)
                .param("context", contextParam, Types.VARCHAR)
                .param("settings", settingsParam, Types.OTHER)
                .param("repos", reposParam, Types.OTHER)
                .param("issue_prefix", issuePrefixParam, Types.VARCHAR)
                .param("avatar_url", avatarParam, Types.VARCHAR)
                .query((rs, row) -> WorkspaceView.map(rs, json, avatars))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "workspace not found"));

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "workspace:updated",
                        wsId,
                        "member",
                        ctx.userId(),
                        Map.of("workspace", updated),
                        null));

        if (nameParam != null || settingsParam != null) {
            List<UUID> memberUserIds = jdbc.sql(LIST_MEMBERS)
                    .param("workspace_id", wsId)
                    .query((rs, row) -> rs.getObject("user_id", UUID.class))
                    .list();
            notifyDaemonsWorkspacesChanged(memberUserIds);
        }

        return updated;
    }

    // =========================================================================
    // Route 4: DELETE /api/workspaces/{id}/
    // =========================================================================

    void deleteWorkspace(ReadContext ctx, HttpServletRequest request) {
        if (!"owner".equals(ctx.role())) {
            throw HttpFailure.error(403, "insufficient permissions");
        }
        String reqId = CloudClient.resolveRequestId(request);
        entitlements.ensureNoLiveSubscriptionBeforeWorkspaceDelete(ctx.workspaceId(), ctx.userId(), reqId);

        List<UUID> memberUserIds = jdbc.sql(LIST_MEMBERS)
                .param("workspace_id", ctx.workspaceId())
                .query((rs, row) -> rs.getObject("user_id", UUID.class))
                .list();

        teardown.deleteWorkspaceData(ctx.workspaceId(), ctx.userId());
        notifyDaemonsWorkspacesChanged(memberUserIds);
    }

    // =========================================================================
    // Route 5: POST /api/workspaces/{id}/leave
    // =========================================================================

    void leaveWorkspace(ReadContext ctx) {
        UUID wsId = ctx.workspaceId();
        UUID userId = ctx.userId();
        record MemberIdRow(UUID id, String role) {}
        MemberIdRow member = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                .param("user_id", userId)
                .param("workspace_id", wsId)
                .query((rs, row) -> new MemberIdRow(rs.getObject("id", UUID.class), rs.getString("role")))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "not a member of this workspace"));

        revocation.revokeAndRemoveMember(
                wsId,
                userId,
                member.id(),
                userId,
                "cannot leave: you are the only owner. Transfer ownership or delete the workspace first");

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "member:removed",
                        wsId,
                        "member",
                        userId,
                        Map.of("member_id", member.id().toString(), "user_id", userId.toString()),
                        null));
        notifyDaemonsWorkspacesChanged(List.of(userId));
    }

    // =========================================================================
    // Route 10: POST /api/workspaces/{id}/members (CreateInvitation)
    // =========================================================================

    ResponseEntity<?> createInvitation(ReadContext ctx, CreateInvitationRequest req) {
        UUID wsId = ctx.workspaceId();
        UUID actorUserId = ctx.userId();

        String email = req.email() == null ? "" : req.email().strip().toLowerCase(Locale.ROOT);
        if (email.isEmpty()) {
            throw HttpFailure.error(400, "email is required");
        }
        if (!isValidEmailAddress(email)) {
            throw HttpFailure.error(400, "invalid email address");
        }

        String role = (req.role() == null || req.role().isBlank()) ? "member" : req.role().strip();
        if (!"admin".equals(role) && !"member".equals(role) && !"guest".equals(role)) {
            throw HttpFailure.error(400, "role must be 'admin', 'member', or 'guest'");
        }
        boolean isGuest = "guest".equals(role);
        if (!isGuest && req.projectIds() != null && !req.projectIds().isEmpty()) {
            throw HttpFailure.error(400, "project_ids are only valid for the guest role");
        }

        List<UUID> guestProjects = List.of();
        FeatureDecision guestFeatureDecision = null;
        if (isGuest) {
            guestProjects = parseAndValidateGuestProjects(wsId, ctx.hiddenProjectIds(), req.projectIds());
            guestFeatureDecision = entitlements.requireGuestAdditionAllowed(wsId, actorUserId, "invite");
        }

        String workspaceName = jdbc.sql(GET_WORKSPACE)
                .param("id", wsId)
                .query((rs, row) -> rs.getString("name"))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "workspace not found"));

        Decision admission = invitationRateLimiter.checkAdmission(actorUserId, wsId, email);
        if (!admission.allowed()) {
            return rateLimitedInvitationResponse(admission.retryAfterSeconds());
        }

        UserBasic existingUser = loadLiveUserByEmail(email);
        if (existingUser != null) {
            boolean alreadyMember = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                    .param("user_id", existingUser.id())
                    .param("workspace_id", wsId)
                    .query((rs, row) -> true)
                    .optional()
                    .isPresent();
            if (alreadyMember) {
                invitationRateLimiter.consumeActorOnly(actorUserId);
                throw HttpFailure.error(409, "user is already a member of this workspace");
            }
        }

        boolean pendingExists = jdbc.sql(GET_PENDING_INV_BY_EMAIL)
                .param("workspace_id", wsId)
                .param("invitee_email", email)
                .query((rs, row) -> true)
                .optional()
                .isPresent();
        if (pendingExists) {
            invitationRateLimiter.consumeActorOnly(actorUserId);
            throw HttpFailure.error(409, "a pending invitation already exists for this email");
        }

        MemberLimitCheck limitCheck = entitlements.checkMemberLimit(wsId, role, false);

        UUID invitationId = UuidV7.next();
        Instant expiresAt = Instant.now().plus(INVITATION_TTL);
        boolean takesSeat = WorkspaceEntitlementService.roleTakesMemberSlot(role);
        if (takesSeat) {
            entitlements.reserveInvitationCapacity(wsId, invitationId, expiresAt);
        }

        UserBasic inviter = loadUserBasic(actorUserId);
        String inviterName = inviter != null ? inviter.name() : "";
        String inviterEmail = inviter != null ? inviter.email() : "";
        final List<UUID> finalProjects = guestProjects;
        final OverLimitAttempt[] observedHolder = new OverLimitAttempt[1];

        InvitationView created;
        try {
            created = transactions.execute(tx -> {
                limitCheck.lockInTx();

                List<UUID> staleIds = jdbc.sql(EXPIRE_STALE_PENDING_INVS)
                        .param("workspace_id", wsId)
                        .param("invitee_email", email)
                        .query((rs, row) -> rs.getObject("id", UUID.class))
                        .list();
                for (UUID staleId : staleIds) {
                    entitlements.enqueueSeatReleaseInTx(wsId, staleId, staleId);
                }

                if (existingUser != null) {
                    boolean racedMember = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                            .param("user_id", existingUser.id())
                            .param("workspace_id", wsId)
                            .query((rs, row) -> true)
                            .optional()
                            .isPresent();
                    if (racedMember) {
                        throw HttpFailure.error(409, "user is already a member of this workspace");
                    }
                }

                observedHolder[0] = limitCheck.admitInTx();

                SqlArrayValue projArr = isGuest ? new SqlArrayValue("uuid", finalProjects.toArray()) : null;
                return jdbc.sql(CREATE_INVITATION)
                        .param("id", invitationId)
                        .param("workspace_id", wsId)
                        .param("inviter_id", actorUserId)
                        .param("invitee_email", email)
                        .param("invitee_user_id", existingUser != null ? existingUser.id() : null, Types.OTHER)
                        .param("role", role)
                        .param("expires_at", OffsetDateTime.ofInstant(expiresAt, ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                        .param("project_ids", projArr, Types.ARRAY)
                        .query((rs, row) -> InvitationView.map(rs, inviterName, inviterEmail, null, true))
                        .single();
            });
        } catch (HttpFailure failure) {
            if (takesSeat) {
                entitlements.releaseSeatBestEffort(wsId, invitationId, invitationId);
            }
            if (failure.response().getStatusCode().value() == 409) {
                invitationRateLimiter.consumeActorOnly(actorUserId);
            }
            throw failure;
        } catch (DataAccessException e) {
            if (takesSeat) {
                entitlements.releaseSeatBestEffort(wsId, invitationId, invitationId);
            }
            if (isUniqueViolation(e)) {
                invitationRateLimiter.consumeActorOnly(actorUserId);
                throw HttpFailure.error(409, "a pending invitation already exists for this email");
            }
            throw HttpFailure.error(500, "failed to create invitation");
        }

        if (observedHolder[0] != null) {
            entitlements.recordOverLimitAsync(observedHolder[0]);
        }
        entitlements.recordGuestFeatureObservedPostCommit(wsId, "invite", guestFeatureDecision);
        invitationRateLimiter.consumeAll(actorUserId, wsId, email);

        InvitationView broadcastView = created.withoutProjectIds();
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "invitation:created",
                        wsId,
                        "member",
                        actorUserId,
                        Map.of("invitation", broadcastView),
                        null));
        if (existingUser != null) {
            InvitationView inviteeView = new InvitationView(
                    broadcastView.id(),
                    broadcastView.workspaceId(),
                    broadcastView.inviterId(),
                    broadcastView.inviteeEmail(),
                    broadcastView.inviteeUserId(),
                    broadcastView.role(),
                    null,
                    broadcastView.status(),
                    broadcastView.createdAt(),
                    broadcastView.updatedAt(),
                    broadcastView.expiresAt(),
                    inviterName,
                    inviterEmail,
                    workspaceName);
            WorkspaceEvent.publish(
                    events,
                    new WorkspaceEvent(
                            "invitation:created",
                            wsId,
                            "member",
                            actorUserId,
                            Map.of("invitation", inviteeView),
                            existingUser.id()));
        }

        mail.sendInvitationAsync(email, inviterName, workspaceName, created.id());
        return ResponseEntity.status(201).body(created);
    }

    // =========================================================================
    // Route 11: PATCH /api/workspaces/{id}/members/{memberId}/
    // =========================================================================

    MemberView updateMember(ReadContext ctx, UUID memberId, UpdateMemberRequest req) {
        UUID wsId = ctx.workspaceId();
        UUID actorUserId = ctx.userId();
        String newRole = req.role() == null ? "" : req.role().strip();
        if (!"owner".equals(newRole)
                && !"admin".equals(newRole)
                && !"member".equals(newRole)
                && !"guest".equals(newRole)) {
            throw HttpFailure.error(400, "role must be 'owner', 'admin', 'member', or 'guest'");
        }
        boolean toGuest = "guest".equals(newRole);
        if (!toGuest && req.projectIds() != null && !req.projectIds().isEmpty()) {
            throw HttpFailure.error(400, "project_ids are only valid for the guest role");
        }
        if ("owner".equals(newRole) && !"owner".equals(ctx.role())) {
            throw HttpFailure.error(403, "only owners can grant owner role");
        }

        MemberView target = jdbc.sql(GET_MEMBER)
                .param("id", memberId)
                .query((rs, row) -> MemberView.map(rs))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "member not found"));
        if (!wsId.equals(target.workspaceId())) {
            throw HttpFailure.error(404, "member not found");
        }
        if ("owner".equals(target.role()) && !"owner".equals(ctx.role())) {
            throw HttpFailure.error(403, "only owners can modify another owner");
        }

        boolean fromGuest = "guest".equals(target.role());
        List<UUID> guestProjects = List.of();
        if (toGuest) {
            guestProjects = parseAndValidateGuestProjects(wsId, ctx.hiddenProjectIds(), req.projectIds());
        }

        // Same-role update:
        if (newRole.equals(target.role())) {
            if (!toGuest) {
                return target;
            }
            return updateExistingGuestProjects(ctx, target, guestProjects);
        }

        // Demotion from full member -> guest:
        if (toGuest) {
            FeatureDecision guestFeatureDecision =
                    entitlements.requireGuestAdditionAllowed(wsId, actorUserId, "make_guest");
            MemberLimitCheck guestLimit = entitlements.checkMemberLimit(wsId, "guest", false);
            MemberView updated = revocation.revokeAndDemoteToGuest(
                    wsId,
                    target.userId(),
                    target.id(),
                    actorUserId,
                    guestProjects,
                    target.role(),
                    guestLimit,
                    true,
                    "cannot demote the last owner of a workspace");
            entitlements.recordGuestFeatureObservedPostCommit(wsId, "make_guest", guestFeatureDecision);
            publishMemberUpdated(wsId, actorUserId, updated);
            notifyDaemonsWorkspacesChanged(List.of(target.userId()));
            return updated;
        }

        // Promotion from guest -> full member:
        if (fromGuest) {
            MemberLimitCheck memberLimit = entitlements.checkMemberLimit(wsId, newRole, false);
            UUID seatToken = entitlements.beginMemberPromotionSeat(wsId, target.id(), target.userId());
            final OverLimitAttempt[] observedHolder = new OverLimitAttempt[1];
            MemberView updated;
            try {
                updated = transactions.execute(tx -> {
                    memberLimit.lockInTx();
                    String lockedRole = jdbc.sql(GET_MEMBER_FOR_UPDATE)
                            .param("id", target.id())
                            .query((rs, row) -> rs.getString("role"))
                            .optional()
                            .orElseThrow(() -> HttpFailure.error(404, "member not found"));
                    if (!"guest".equals(lockedRole)) {
                        throw HttpFailure.coded(
                                409,
                                "member role changed concurrently; refresh and try again",
                                "member_role_changed");
                    }
                    observedHolder[0] = memberLimit.admitInTx();
                    jdbc.sql(DELETE_PROJECT_MEMBERS_BY_USER)
                            .param("workspace_id", wsId)
                            .param("user_id", target.userId())
                            .update();
                    MemberView promoted = jdbc.sql(UPDATE_MEMBER_ROLE)
                            .param("id", target.id())
                            .param("role", newRole)
                            .query((rs, row) -> MemberView.map(rs))
                            .single();
                    jdbc.sql(MARK_SEARCH_ACCESS_CHANGED)
                            .param("workspace_id", wsId)
                            .param("user_id", target.userId())
                            .update();
                    entitlements.transitionSeatIntentToConfirmInTx(seatToken, "consume_invitation", promoted.id());
                    return promoted;
                });
            } catch (RuntimeException e) {
                if (seatToken != null) {
                    entitlements.releaseSeatBestEffort(wsId, seatToken, seatToken);
                }
                throw e;
            }
            if (observedHolder[0] != null) {
                entitlements.recordOverLimitAsync(observedHolder[0]);
            }
            entitlements.confirmSeatBestEffort(wsId, seatToken, updated.id());
            collab.revalidateMember(wsId, updated.userId(), false);
            publishMemberUpdated(wsId, actorUserId, updated);
            notifyDaemonsWorkspacesChanged(List.of(target.userId()));
            return updated;
        }

        // Ordinary non-guest -> non-guest role change:
        MemberView updated = transactions.execute(tx -> {
            if ("owner".equals(target.role())) {
                List<UUID> owners = jdbc.sql(LOCK_WORKSPACE_OWNERS)
                        .param("workspace_id", wsId)
                        .query(UUID.class)
                        .list();
                if (owners.contains(target.id()) && owners.size() <= 1) {
                    throw HttpFailure.error(400, "cannot demote the last owner of a workspace");
                }
            }
            String lockedRole = jdbc.sql(GET_MEMBER_FOR_UPDATE)
                    .param("id", target.id())
                    .query((rs, row) -> rs.getString("role"))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "member not found"));
            if (!target.role().equals(lockedRole)) {
                throw HttpFailure.coded(
                        409,
                        "member role changed concurrently; refresh and try again",
                        "member_role_changed");
            }
            return jdbc.sql(UPDATE_MEMBER_ROLE)
                    .param("id", target.id())
                    .param("role", newRole)
                    .query((rs, row) -> MemberView.map(rs))
                    .single();
        });
        publishMemberUpdated(wsId, actorUserId, updated);
        return updated;
    }

    // =========================================================================
    // Route 12: DELETE /api/workspaces/{id}/members/{memberId}/
    // =========================================================================

    void deleteMember(ReadContext ctx, UUID memberId) {
        UUID wsId = ctx.workspaceId();
        UUID actorUserId = ctx.userId();

        MemberView target = jdbc.sql(GET_MEMBER)
                .param("id", memberId)
                .query((rs, row) -> MemberView.map(rs))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "member not found"));
        if (!wsId.equals(target.workspaceId())) {
            throw HttpFailure.error(404, "member not found");
        }
        if ("owner".equals(target.role()) && !"owner".equals(ctx.role())) {
            throw HttpFailure.error(403, "only owners can remove another owner");
        }

        revocation.revokeAndRemoveMember(
                wsId,
                target.userId(),
                target.id(),
                actorUserId,
                "cannot remove the last owner of a workspace");

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "member:removed",
                        wsId,
                        "member",
                        actorUserId,
                        Map.of("member_id", target.id().toString(), "user_id", target.userId().toString()),
                        null));
        notifyDaemonsWorkspacesChanged(List.of(target.userId()));
    }

    // =========================================================================
    // Route 13: PUT /api/workspaces/{id}/members/{memberId}/projects
    // =========================================================================

    Map<String, Object> setMemberProjects(ReadContext ctx, UUID memberId, SetMemberProjectsRequest req) {
        UUID wsId = ctx.workspaceId();
        UUID actorUserId = ctx.userId();

        MemberView target = jdbc.sql(GET_MEMBER)
                .param("id", memberId)
                .query((rs, row) -> MemberView.map(rs))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "member not found"));
        if (!wsId.equals(target.workspaceId())) {
            throw HttpFailure.error(404, "member not found");
        }
        if (!"guest".equals(target.role())) {
            throw HttpFailure.error(400, "only guest members have a project list");
        }
        if (req.projectIds() == null) {
            throw HttpFailure.error(400, "project_ids is required");
        }
        List<UUID> requestedProjects = parseAndValidateGuestProjects(wsId, ctx.hiddenProjectIds(), req.projectIds());
        updateExistingGuestProjects(ctx, target, requestedProjects);
        return Map.of("project_ids", requestedProjects.stream().map(UUID::toString).toList());
    }

    private MemberView updateExistingGuestProjects(ReadContext ctx, MemberView target, List<UUID> requestedProjects) {
        UUID wsId = ctx.workspaceId();
        UUID actorUserId = ctx.userId();
        long addedCount = requestedProjects.isEmpty()
                ? 0L
                : jdbc.sql(COUNT_PROJECTS_USER_NOT_MEMBER_OF)
                        .param("project_ids", new SqlArrayValue("uuid", requestedProjects.toArray()))
                        .param("workspace_id", wsId)
                        .param("user_id", target.userId())
                        .query(Long.class)
                        .single();
        FeatureDecision guestFeatureDecision = null;
        if (addedCount > 0L) {
            guestFeatureDecision = entitlements.requireGuestAdditionAllowed(wsId, actorUserId, "add_project");
        }

        MemberView lockedMember = transactions.execute(tx -> {
            MemberView locked = jdbc.sql(GET_MEMBER_FOR_UPDATE)
                    .param("id", target.id())
                    .query((rs, row) -> MemberView.map(rs))
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "member not found"));
            if (!"guest".equals(locked.role())) {
                throw HttpFailure.error(400, "only guest members have a project list");
            }
            List<UUID> keep = revocation.guestProjectsToKeepInTx(wsId, actorUserId, requestedProjects);
            jdbc.sql(REMOVE_USER_FROM_PROJECTS_EXCEPT)
                    .param("workspace_id", wsId)
                    .param("user_id", target.userId())
                    .param("keep_project_ids", new SqlArrayValue("uuid", keep.toArray()))
                    .update();
            if (!requestedProjects.isEmpty()) {
                jdbc.sql(ADD_USER_TO_PROJECTS)
                        .param("workspace_id", wsId)
                        .param("user_id", target.userId())
                        .param("project_ids", new SqlArrayValue("uuid", requestedProjects.toArray()))
                        .param("added_by", actorUserId, Types.OTHER)
                        .query((rs, row) -> true)
                        .list();
            }
            jdbc.sql(MARK_SEARCH_ACCESS_CHANGED)
                    .param("workspace_id", wsId)
                    .param("user_id", target.userId())
                    .update();
            return locked;
        });

        entitlements.recordGuestFeatureObservedPostCommit(wsId, "add_project", guestFeatureDecision);
        collab.revalidateIssues(wsId);
        publishMemberUpdated(wsId, actorUserId, lockedMember);
        return lockedMember;
    }

    // =========================================================================
    // Route 14: POST /api/invitations/{id}/accept
    // =========================================================================

    MemberView acceptInvitation(UUID userId, UUID invitationId) {
        InvitationRow inv = loadInvitationRow(invitationId);
        if (inv == null) {
            throw HttpFailure.error(404, "invitation not found");
        }
        UserBasic user = loadUserBasic(userId);
        if (user == null) {
            throw HttpFailure.error(401, "user not found");
        }
        boolean matchesUserId = inv.inviteeUserId() != null && inv.inviteeUserId().equals(userId);
        boolean matchesEmail = user.email() != null
                && inv.inviteeEmail() != null
                && user.email().strip().equalsIgnoreCase(inv.inviteeEmail().strip());
        if (!matchesUserId && !matchesEmail) {
            throw HttpFailure.error(403, "this invitation belongs to another user");
        }

        // Idempotent re-accept when already accepted:
        if ("accepted".equals(inv.status())) {
            MemberView existingMember = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                    .param("user_id", userId)
                    .param("workspace_id", inv.workspaceId())
                    .query((rs, row) -> MemberView.map(rs))
                    .optional()
                    .orElse(null);
            if (existingMember != null) {
                markUserOnboardedBestEffort(userId);
                return existingMember;
            }
        }
        if (!"pending".equals(inv.status())) {
            throw HttpFailure.error(409, "invitation is no longer pending");
        }
        if (inv.expiresAt() != null && Instant.now().isAfter(inv.expiresAt())) {
            throw HttpFailure.error(410, "invitation has expired");
        }

        UUID wsId = inv.workspaceId();
        MemberView alreadyMember = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                .param("user_id", userId)
                .param("workspace_id", wsId)
                .query((rs, row) -> MemberView.map(rs))
                .optional()
                .orElse(null);
        if (alreadyMember != null) {
            transactions.executeWithoutResult(tx -> {
                boolean transitioned = jdbc.sql(ACCEPT_INVITATION)
                        .param("id", inv.id())
                        .query((rs, row) -> true)
                        .optional()
                        .isPresent();
                if (transitioned && WorkspaceEntitlementService.roleTakesMemberSlot(inv.role())) {
                    entitlements.enqueueSeatReleaseInTx(wsId, inv.id(), inv.id());
                }
            });
            if (WorkspaceEntitlementService.roleTakesMemberSlot(inv.role())) {
                entitlements.releaseSeatBestEffort(wsId, inv.id(), inv.id());
            }
            markUserOnboardedBestEffort(userId);
            publishInvitationAccepted(wsId, userId, inv.id());
            return alreadyMember;
        }

        MemberLimitCheck limitCheck = entitlements.checkMemberLimit(wsId, inv.role(), true);
        boolean takesSeat = WorkspaceEntitlementService.roleTakesMemberSlot(inv.role());
        if (takesSeat) {
            entitlements.beginInvitationConsume(wsId, inv.id(), userId, inv.expiresAt());
        }

        record AcceptOutcome(MemberView member, boolean createdNew) {}
        final OverLimitAttempt[] observedHolder = new OverLimitAttempt[1];
        AcceptOutcome outcome;
        try {
            outcome = transactions.execute(tx -> {
                limitCheck.lockInTx();
                InvitationRow lockedInv = loadInvitationRow(inv.id());
                if (lockedInv == null) {
                    throw HttpFailure.error(404, "invitation not found");
                }
                if ("accepted".equals(lockedInv.status())) {
                    MemberView concurrent = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                            .param("user_id", userId)
                            .param("workspace_id", wsId)
                            .query((rs, row) -> MemberView.map(rs))
                            .optional()
                            .orElseThrow(() -> HttpFailure.error(409, "invitation is no longer pending"));
                    return new AcceptOutcome(concurrent, false);
                }
                if (!"pending".equals(lockedInv.status())) {
                    throw HttpFailure.error(409, "invitation is no longer pending");
                }
                if (lockedInv.expiresAt() != null && Instant.now().isAfter(lockedInv.expiresAt())) {
                    throw HttpFailure.error(410, "invitation has expired");
                }

                boolean markedAccepted = jdbc.sql(ACCEPT_INVITATION)
                        .param("id", inv.id())
                        .query((rs, row) -> true)
                        .optional()
                        .isPresent();
                if (!markedAccepted) {
                    throw HttpFailure.error(409, "invitation is no longer pending");
                }

                MemberView racedMember = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                        .param("user_id", userId)
                        .param("workspace_id", wsId)
                        .query((rs, row) -> MemberView.map(rs))
                        .optional()
                        .orElse(null);
                if (racedMember != null) {
                    if (takesSeat) {
                        entitlements.enqueueSeatReleaseInTx(wsId, inv.id(), inv.id());
                    }
                    return new AcceptOutcome(racedMember, false);
                }

                observedHolder[0] = limitCheck.admitInTx();

                MemberView createdMember = jdbc.sql(CREATE_MEMBER)
                        .param("workspace_id", wsId)
                        .param("user_id", userId)
                        .param("role", inv.role())
                        .query((rs, row) -> MemberView.map(rs))
                        .optional()
                        .orElseThrow(() -> HttpFailure.error(409, "workspace is no longer accepting members"));

                if ("guest".equals(inv.role()) && !inv.projectIds().isEmpty()) {
                    jdbc.sql(ADD_USER_TO_PROJECTS)
                            .param("workspace_id", wsId)
                            .param("user_id", userId)
                            .param("project_ids", new SqlArrayValue("uuid", inv.projectIds().toArray()))
                            .param("added_by", inv.inviterId(), Types.OTHER)
                            .query((rs, row) -> true)
                            .list();
                }

                if (takesSeat) {
                    entitlements.transitionSeatIntentToConfirmInTx(inv.id(), "consume_invitation", createdMember.id());
                }
                return new AcceptOutcome(createdMember, true);
            });
        } catch (RuntimeException e) {
            if (takesSeat) {
                entitlements.releaseSeatBestEffort(wsId, inv.id(), inv.id());
            }
            throw e;
        }

        if (observedHolder[0] != null) {
            entitlements.recordOverLimitAsync(observedHolder[0]);
        }
        if (takesSeat) {
            if (outcome.createdNew()) {
                entitlements.confirmSeatBestEffort(wsId, inv.id(), outcome.member().id());
            } else {
                entitlements.releaseSeatBestEffort(wsId, inv.id(), inv.id());
            }
        }
        markUserOnboardedBestEffort(userId);
        publishInvitationAccepted(wsId, userId, inv.id());
        if (outcome.createdNew()) {
            publishMemberAdded(wsId, userId, outcome.member());
            notifyDaemonsWorkspacesChanged(List.of(userId));
        }
        return outcome.member();
    }

    // =========================================================================
    // Route 15: POST /api/share-links/join
    // =========================================================================

    MemberView joinByShareLink(UUID userId, JoinByShareLinkRequest req) {
        String code = req.code() == null ? "" : req.code().strip();
        if (code.isEmpty()) {
            throw HttpFailure.error(400, "code is required");
        }

        record ShareLinkRow(UUID id, UUID workspaceId, String role) {}
        ShareLinkRow link = jdbc.sql(GET_ACTIVE_SHARE_LINK_BY_CODE)
                .param("code", code)
                .query((rs, row) -> new ShareLinkRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("role")))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "share link not found or expired"));

        UUID wsId = link.workspaceId();
        MemberView existing = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                .param("user_id", userId)
                .param("workspace_id", wsId)
                .query((rs, row) -> MemberView.map(rs))
                .optional()
                .orElse(null);
        if (existing != null) {
            return existing;
        }

        MemberLimitCheck limitCheck = entitlements.checkMemberLimit(wsId, link.role(), false);
        UUID seatToken = entitlements.beginShareJoinCapacity(wsId, link.id(), userId);

        UserBasic user = loadUserBasic(userId);
        String userEmail = user != null && user.email() != null
                ? user.email().strip().toLowerCase(Locale.ROOT)
                : "";

        record ShareJoinOutcome(MemberView member, boolean createdNew, UUID settledInvitationId, String settledInvRole) {}
        final OverLimitAttempt[] observedHolder = new OverLimitAttempt[1];
        ShareJoinOutcome outcome;
        try {
            outcome = transactions.execute(tx -> {
                limitCheck.lockInTx();
                MemberView raced = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                        .param("user_id", userId)
                        .param("workspace_id", wsId)
                        .query((rs, row) -> MemberView.map(rs))
                        .optional()
                        .orElse(null);
                if (raced != null) {
                    if (seatToken != null) {
                        entitlements.enqueueSeatReleaseInTx(wsId, seatToken, seatToken);
                    }
                    return new ShareJoinOutcome(raced, false, null, null);
                }

                observedHolder[0] = limitCheck.admitInTx();

                boolean claimed = jdbc.sql(CLAIM_SHARE_LINK_BY_ID)
                        .param("id", link.id())
                        .query((rs, row) -> true)
                        .optional()
                        .isPresent();
                if (!claimed) {
                    throw HttpFailure.error(404, "share link not found or expired");
                }

                MemberView createdMember = jdbc.sql(CREATE_MEMBER)
                        .param("workspace_id", wsId)
                        .param("user_id", userId)
                        .param("role", link.role())
                        .query((rs, row) -> MemberView.map(rs))
                        .optional()
                        .orElseThrow(() -> HttpFailure.error(409, "workspace is no longer accepting members"));

                if (seatToken != null) {
                    entitlements.transitionSeatIntentToConfirmInTx(seatToken, "claim_share_join", createdMember.id());
                }

                UUID settledInvId = null;
                String settledInvRole = null;
                if (!userEmail.isEmpty()) {
                    record PendingInv(UUID id, String role) {}
                    PendingInv pending = jdbc.sql("""
                            UPDATE workspace_invitation
                            SET status = 'accepted', updated_at = now()
                            WHERE workspace_id = :ws
                              AND invitee_email = :email
                              AND status = 'pending'
                            RETURNING id, role
                            """)
                            .param("ws", wsId)
                            .param("email", userEmail)
                            .query((rs, row) -> new PendingInv(rs.getObject("id", UUID.class), rs.getString("role")))
                            .optional()
                            .orElse(null);
                    if (pending != null) {
                        settledInvId = pending.id();
                        settledInvRole = pending.role();
                        if (WorkspaceEntitlementService.roleTakesMemberSlot(pending.role())) {
                            entitlements.enqueueSeatReleaseInTx(wsId, pending.id(), pending.id());
                        }
                    }
                }
                return new ShareJoinOutcome(createdMember, true, settledInvId, settledInvRole);
            });
        } catch (DataAccessException e) {
            if (isUniqueViolation(e)) {
                if (seatToken != null) {
                    entitlements.releaseSeatBestEffort(wsId, seatToken, seatToken);
                }
                return jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                        .param("user_id", userId)
                        .param("workspace_id", wsId)
                        .query((rs, row) -> MemberView.map(rs))
                        .single();
            }
            if (seatToken != null) {
                entitlements.releaseSeatBestEffort(wsId, seatToken, seatToken);
            }
            throw e;
        } catch (RuntimeException e) {
            if (seatToken != null) {
                entitlements.releaseSeatBestEffort(wsId, seatToken, seatToken);
            }
            throw e;
        }

        if (observedHolder[0] != null) {
            entitlements.recordOverLimitAsync(observedHolder[0]);
        }
        if (seatToken != null) {
            if (outcome.createdNew()) {
                entitlements.confirmSeatBestEffort(wsId, seatToken, outcome.member().id());
            } else {
                entitlements.releaseSeatBestEffort(wsId, seatToken, seatToken);
            }
        }
        if (outcome.settledInvitationId() != null) {
            if (WorkspaceEntitlementService.roleTakesMemberSlot(outcome.settledInvRole())) {
                entitlements.releaseSeatBestEffort(wsId, outcome.settledInvitationId(), outcome.settledInvitationId());
            }
            publishInvitationAccepted(wsId, userId, outcome.settledInvitationId());
        }
        if (outcome.createdNew()) {
            markUserOnboardedBestEffort(userId);
            publishMemberAdded(wsId, userId, outcome.member());
            notifyDaemonsWorkspacesChanged(List.of(userId));
        }
        return outcome.member();
    }

    // =========================================================================
    // Route 16: DELETE /api/projects/{id}/
    // =========================================================================

    void deleteProject(ReadContext ctx, HttpServletRequest request, UUID projectId) {
        UUID wsId = ctx.workspaceId();
        TaskActor task = TaskActor.from(request);

        record ProjectRow(UUID id, UUID workspaceId, String creatorType, UUID creatorId) {}
        ProjectRow project = jdbc.sql(GET_PROJECT_IN_WORKSPACE)
                .param("id", projectId)
                .param("workspace_id", wsId)
                .query((rs, row) -> new ProjectRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("creator_type"),
                        rs.getObject("creator_id", UUID.class)))
                .optional()
                .orElseThrow(() -> HttpFailure.error(404, "project not found"));

        if (ctx.hiddenProjectIds().contains(project.id())) {
            throw HttpFailure.error(404, "project not found");
        }

        String actorType = task != null ? "agent" : "member";
        UUID actorId = task != null ? task.agentId() : ctx.userId();

        boolean allowed = false;
        if ("member".equals(actorType) && ("owner".equals(ctx.role()) || "admin".equals(ctx.role()))) {
            allowed = true;
        }
        if (!allowed && project.creatorType() != null && project.creatorId() != null) {
            if (project.creatorType().equals(actorType) && project.creatorId().equals(actorId)) {
                allowed = true;
            } else if ("member".equals(actorType) && "agent".equals(project.creatorType())) {
                UUID agentOwner = jdbc.sql("SELECT owner_id FROM agent WHERE id = :id AND workspace_id = :ws")
                        .param("id", project.creatorId())
                        .param("ws", wsId)
                        .query((rs, row) -> rs.getObject("owner_id", UUID.class))
                        .optional()
                        .orElse(null);
                if (actorId.equals(agentOwner)) {
                    allowed = true;
                }
            }
        }
        if (!allowed) {
            throw HttpFailure.error(
                    403,
                    "project deletion is restricted to its creator, the creating agent's owner, and workspace owners or admins");
        }

        transactions.executeWithoutResult(tx -> {
            jdbc.sql(LOCK_PROJECT_FOR_DELETE)
                    .param("id", project.id())
                    .param("workspace_id", wsId)
                    .query(UUID.class)
                    .optional()
                    .orElseThrow(() -> HttpFailure.error(404, "project not found"));
            jdbc.sql(CLEAR_CHAT_SESSION_PROJECT)
                    .param("project_id", project.id())
                    .param("workspace_id", wsId)
                    .update();
            jdbc.sql(DELETE_ISSUE_VIEWS_BY_PROJECT_SCOPE)
                    .param("workspace_id", wsId)
                    .param("scope_id", project.id())
                    .update();
            jdbc.sql(DELETE_PROJECT_MEMBERS_BY_PROJECT)
                    .param("project_id", project.id())
                    .param("workspace_id", wsId)
                    .update();
            jdbc.sql(DELETE_PROJECT_SUBSCRIBERS_BY_PROJECT)
                    .param("project_id", project.id())
                    .param("workspace_id", wsId)
                    .update();
            jdbc.sql(DELETE_PROJECT)
                    .param("id", project.id())
                    .param("workspace_id", wsId)
                    .update();
        });

        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "project:deleted",
                        wsId,
                        "member",
                        ctx.userId(),
                        Map.of("project_id", project.id().toString()),
                        null));
    }

    // =========================================================================
    // Internal Helpers
    // =========================================================================

    private List<UUID> parseAndValidateGuestProjects(
            UUID workspaceId, Collection<UUID> callerHiddenProjectIds, List<String> rawIds) {
        if (rawIds == null || rawIds.isEmpty()) {
            return List.of();
        }
        if (rawIds.size() > MAX_GUEST_PROJECTS) {
            throw HttpFailure.error(400, "too many project_ids");
        }
        Set<UUID> deduped = new LinkedHashSet<>();
        for (String raw : rawIds) {
            UUID parsed = WorkspaceModels.parseUuidOrBadRequest(raw, "project_ids");
            if (callerHiddenProjectIds != null && callerHiddenProjectIds.contains(parsed)) {
                throw HttpFailure.error(400, "one or more projects were not found in this workspace");
            }
            deduped.add(parsed);
        }
        List<UUID> distinct = List.copyOf(deduped);
        List<UUID> found = jdbc.sql(LIST_WORKSPACE_PROJECT_IDS)
                .param("workspace_id", workspaceId)
                .param("project_ids", new SqlArrayValue("uuid", distinct.toArray()))
                .query(UUID.class)
                .list();
        if (found.size() != distinct.size()) {
            throw HttpFailure.error(400, "one or more projects were not found in this workspace");
        }
        return distinct;
    }

    private ResponseEntity<?> rateLimitedInvitationResponse(int retryAfterSeconds) {
        int safeRetry = Math.max(1, retryAfterSeconds);
        HttpHeaders headers = new HttpHeaders();
        headers.set("Cache-Control", "no-store");
        headers.set("Retry-After", Integer.toString(safeRetry));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", "Too many workspace invitations sent recently. Please try again later.");
        body.put("code", "invitation_rate_limited");
        return ResponseEntity.status(429).headers(headers).body(body);
    }

    private void publishMemberUpdated(UUID wsId, UUID actorUserId, MemberView updated) {
        MemberWithUserView rich = loadMemberWithUser(wsId, updated.id());
        Object payloadMember = rich != null ? rich : updated;
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent("member:updated", wsId, "member", actorUserId, Map.of("member", payloadMember), null));
    }

    private void publishMemberAdded(UUID wsId, UUID actorUserId, MemberView added) {
        MemberWithUserView rich = loadMemberWithUser(wsId, added.id());
        Object payloadMember = rich != null ? rich : added;
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent("member:added", wsId, "member", actorUserId, Map.of("member", payloadMember), null));
    }

    private void publishInvitationAccepted(UUID wsId, UUID userId, UUID invitationId) {
        Map<String, Object> payload = Map.of(
                "invitation_id", invitationId.toString(),
                "workspace_id", wsId.toString(),
                "user_id", userId.toString());
        WorkspaceEvent.publish(events, new WorkspaceEvent("invitation:accepted", wsId, "member", userId, payload, null));
    }

    private MemberWithUserView loadMemberWithUser(UUID workspaceId, UUID memberId) {
        List<UUID> guestProjects = jdbc.sql("""
                SELECT pm.project_id FROM project_member pm
                JOIN member m ON m.workspace_id = pm.workspace_id AND m.user_id = pm.user_id
                WHERE m.id = :member_id AND m.role = 'guest'
                ORDER BY pm.created_at, pm.project_id
                """)
                .param("member_id", memberId)
                .query(UUID.class)
                .list();
        return jdbc.sql("""
                SELECT m.id, m.workspace_id, m.user_id, m.role, m.created_at,
                       u.name AS user_name, u.email AS user_email, u.avatar_url AS user_avatar_url
                FROM member m
                JOIN "user" u ON u.id = m.user_id
                WHERE m.id = :id AND m.workspace_id = :ws
                """)
                .param("id", memberId)
                .param("ws", workspaceId)
                .query((rs, row) -> MemberWithUserView.map(rs, avatars, guestProjects))
                .optional()
                .orElse(null);
    }

    private InvitationRow loadInvitationRow(UUID invitationId) {
        return jdbc.sql(GET_INVITATION)
                .param("id", invitationId)
                .query((rs, row) -> {
                    Timestamp exp = rs.getTimestamp("expires_at");
                    List<UUID> projects = WorkspaceModels.readUuidArray(rs.getArray("project_ids"));
                    InvitationView view = InvitationView.map(rs, null, null, null, true);
                    return new InvitationRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("workspace_id", UUID.class),
                            rs.getObject("inviter_id", UUID.class),
                            rs.getString("invitee_email"),
                            rs.getObject("invitee_user_id", UUID.class),
                            rs.getString("role"),
                            projects,
                            rs.getString("status"),
                            exp == null ? null : exp.toInstant(),
                            view);
                })
                .optional()
                .orElse(null);
    }

    private UserBasic loadUserBasic(UUID userId) {
        return jdbc.sql("""
                SELECT id, name, email, avatar_url FROM "user"
                WHERE id = :id AND deleted_at IS NULL
                """)
                .param("id", userId)
                .query((rs, row) -> new UserBasic(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        rs.getString("email"),
                        rs.getString("avatar_url")))
                .optional()
                .orElse(null);
    }

    private UserBasic loadLiveUserByEmail(String email) {
        return jdbc.sql("""
                SELECT id, name, email, avatar_url FROM "user"
                WHERE lower(email) = lower(:email) AND deleted_at IS NULL
                """)
                .param("email", email)
                .query((rs, row) -> new UserBasic(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        rs.getString("email"),
                        rs.getString("avatar_url")))
                .optional()
                .orElse(null);
    }

    private void markUserOnboardedBestEffort(UUID userId) {
        try {
            jdbc.sql("""
                    UPDATE "user"
                    SET onboarded_at = COALESCE(onboarded_at, now()),
                        onboarding_completed_via = COALESCE(onboarding_completed_via, 'invite'),
                        updated_at = now()
                    WHERE id = :id
                    """)
                    .param("id", userId)
                    .update();
        } catch (DataAccessException ignored) {
            // Non-critical post-join onboarding stamp.
        }
    }

    private void notifyDaemonsWorkspacesChanged(List<UUID> userIds) {
        // Daemon workspace set refresh is resolved dynamically on heartbeat/poll in Java server.
    }

    private record ExistingRow(String settingsJson, String avatarUrl) {}

    private ExistingRow loadExistingWorkspaceSettingsAndAvatar(UUID wsId) {
        return jdbc.sql("SELECT settings::text AS settings, avatar_url FROM workspace WHERE id = :id")
                .param("id", wsId)
                .query((rs, row) -> new ExistingRow(rs.getString("settings"), rs.getString("avatar_url")))
                .optional()
                .orElse(null);
    }

    private static String optionalTextField(ObjectNode body, String field) {
        if (!body.has(field) || body.get(field).isNull()) {
            return null;
        }
        if (!body.get(field).isTextual()) {
            throw HttpFailure.error(400, "invalid request body");
        }
        return body.get(field).asText();
    }

    private static Set<String> parseAllowedEmails(String csv) {
        if (csv == null || csv.isBlank()) {
            return Set.of();
        }
        Set<String> out = new LinkedHashSet<>();
        for (String part : csv.split(",")) {
            String trimmed = part.strip().toLowerCase(Locale.ROOT);
            if (!trimmed.isEmpty()) {
                out.add(trimmed);
            }
        }
        return Set.copyOf(out);
    }

    static boolean isValidEmailAddress(String email) {
        if (email == null || email.isBlank() || email.length() > 320) {
            return false;
        }
        for (int i = 0; i < email.length(); i++) {
            char c = email.charAt(i);
            if (Character.isWhitespace(c) || Character.isISOControl(c)) {
                return false;
            }
        }
        try {
            InternetAddress addr = new InternetAddress(email, true);
            addr.validate();
            return email.equalsIgnoreCase(addr.getAddress());
        } catch (AddressException e) {
            return false;
        }
    }

    static boolean isUniqueViolation(Throwable error) {
        Throwable cur = error;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx && "23505".equals(sqlEx.getSQLState())) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }
}
