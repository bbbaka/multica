package ai.multica.server.workspaces;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import ai.multica.server.workspaces.WorkspaceModels.MemberView;
import ai.multica.server.workspaces.WorkspaceModels.WorkspaceView;
import ai.multica.server.workspaces.WorkspaceMutationService.CreateInvitationRequest;
import ai.multica.server.workspaces.WorkspaceMutationService.CreateWorkspaceRequest;
import ai.multica.server.workspaces.WorkspaceMutationService.JoinByShareLinkRequest;
import ai.multica.server.workspaces.WorkspaceMutationService.SetMemberProjectsRequest;
import ai.multica.server.workspaces.WorkspaceMutationService.UpdateMemberRequest;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.dao.DataAccessException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST endpoints for workspace lifecycle mutations, entitlement feature/limit reads, member role
 * and guest-project management, invitations, and share-link joins (Routes 1–15).
 */
@RestController
@RequestMapping("/api")
class WorkspaceMutationController {
    private static final int BODY_LIMIT = 1 << 20;

    private final WorkspaceAccess access;
    private final WorkspaceMutationService mutations;
    private final WorkspaceEntitlementService entitlements;
    private final JdbcClient jdbc;

    WorkspaceMutationController(
            WorkspaceAccess access,
            WorkspaceMutationService mutations,
            WorkspaceEntitlementService entitlements,
            JdbcClient jdbc) {
        this.access = access;
        this.mutations = mutations;
        this.entitlements = entitlements;
        this.jdbc = jdbc;
    }

    // Route 1: POST /api/workspaces & /api/workspaces/
    @TaskPermission(TaskPermission.Mode.SELF)
    @PostMapping({"/workspaces", "/workspaces/"})
    ResponseEntity<?> createWorkspace(HttpServletRequest request) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspaces", "", ctx -> {
            CreateWorkspaceRequest req = readBody(request, CreateWorkspaceRequest.class);
            WorkspaceView created = mutations.createWorkspace(ctx.userId(), req);
            return ResponseEntity.status(201).body(created);
        });
    }

    // Routes 2 & 3: PUT & PATCH /api/workspaces/{id} & /api/workspaces/{id}/
    @RequestMapping(
            path = {"/workspaces/{id}", "/workspaces/{id}/"},
            method = {RequestMethod.PUT, RequestMethod.PATCH})
    ResponseEntity<?> updateWorkspace(HttpServletRequest request, @PathVariable String id) {
        requireHumanActor(request);
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-admin", resolveWorkspacePathId(id), ctx -> {
            requireAdminOrOwner(ctx);
            ObjectNode body = readBody(request, ObjectNode.class);
            return ResponseEntity.ok(mutations.updateWorkspace(ctx, body));
        });
    }

    // Route 4: DELETE /api/workspaces/{id} & /api/workspaces/{id}/
    @DeleteMapping({"/workspaces/{id}", "/workspaces/{id}/"})
    ResponseEntity<?> deleteWorkspace(HttpServletRequest request, @PathVariable String id) {
        requireHumanActor(request);
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-owner", resolveWorkspacePathId(id), ctx -> {
            mutations.deleteWorkspace(ctx, request);
            return ResponseEntity.noContent().build();
        });
    }

    // Route 5: POST /api/workspaces/{id}/leave
    @PostMapping({"/workspaces/{id}/leave", "/workspaces/{id}/leave/"})
    ResponseEntity<?> leaveWorkspace(HttpServletRequest request, @PathVariable String id) {
        requireHumanActor(request);
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-leave", resolveWorkspacePathId(id), ctx -> {
            mutations.leaveWorkspace(ctx);
            return ResponseEntity.noContent().build();
        });
    }

    // Route 6: GET /api/workspaces/{id}/features
    @TaskPermission
    @GetMapping({"/workspaces/{id}/features", "/workspaces/{id}/features/"})
    ResponseEntity<?> getFeatures(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-features", resolveWorkspacePathId(id),
                ctx -> ResponseEntity.ok(entitlements.getFeatures(ctx.workspaceId())));
    }

    // Route 7: GET /api/workspaces/{id}/member-limit
    @TaskPermission
    @GetMapping({"/workspaces/{id}/member-limit", "/workspaces/{id}/member-limit/"})
    ResponseEntity<?> getMemberLimit(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-limit", resolveWorkspacePathId(id),
                ctx -> ResponseEntity.ok(entitlements.getMemberLimit(ctx.workspaceId())));
    }

    // Route 8: GET /api/workspaces/{id}/guest-limit
    @TaskPermission
    @GetMapping({"/workspaces/{id}/guest-limit", "/workspaces/{id}/guest-limit/"})
    ResponseEntity<?> getGuestLimit(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-limit", resolveWorkspacePathId(id),
                ctx -> ResponseEntity.ok(entitlements.getGuestLimit(ctx.workspaceId())));
    }

    // Route 9: GET /api/workspaces/{id}/storage-usage
    @TaskPermission
    @GetMapping({"/workspaces/{id}/storage-usage", "/workspaces/{id}/storage-usage/"})
    ResponseEntity<?> getStorageUsage(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-limit", resolveWorkspacePathId(id),
                ctx -> ResponseEntity.ok(entitlements.getStorageUsage(ctx.workspaceId())));
    }

    // Route 10: POST /api/workspaces/{id}/members
    @PostMapping({"/workspaces/{id}/members", "/workspaces/{id}/members/"})
    ResponseEntity<?> createInvitation(HttpServletRequest request, @PathVariable String id) {
        requireHumanActor(request);
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "url:project:workspace-members-write", resolveWorkspacePathId(id), ctx -> {
            requireAdminOrOwner(ctx);
            CreateInvitationRequest req = readBody(request, CreateInvitationRequest.class);
            return mutations.createInvitation(ctx, req);
        });
    }

    // Route 11: PATCH /api/workspaces/{id}/members/{memberId}
    @PatchMapping({"/workspaces/{id}/members/{memberId}", "/workspaces/{id}/members/{memberId}/"})
    ResponseEntity<?> updateMember(
            HttpServletRequest request, @PathVariable String id, @PathVariable String memberId) {
        requireHumanActor(request);
        UUID parsedMemberId = WorkspaceModels.parseUuidOrBadRequest(memberId, "member id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "url:project:workspace-members-write", resolveWorkspacePathId(id), ctx -> {
            requireAdminOrOwner(ctx);
            UpdateMemberRequest req = readBody(request, UpdateMemberRequest.class);
            MemberView updated = mutations.updateMember(ctx, parsedMemberId, req);
            return ResponseEntity.ok(updated);
        });
    }

    // Route 12: DELETE /api/workspaces/{id}/members/{memberId}
    @DeleteMapping({"/workspaces/{id}/members/{memberId}", "/workspaces/{id}/members/{memberId}/"})
    ResponseEntity<?> deleteMember(
            HttpServletRequest request, @PathVariable String id, @PathVariable String memberId) {
        requireHumanActor(request);
        UUID parsedMemberId = WorkspaceModels.parseUuidOrBadRequest(memberId, "member id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-admin", resolveWorkspacePathId(id), ctx -> {
            requireAdminOrOwner(ctx);
            mutations.deleteMember(ctx, parsedMemberId);
            return ResponseEntity.noContent().build();
        });
    }

    // Route 13: PUT /api/workspaces/{id}/members/{memberId}/projects
    @PutMapping({"/workspaces/{id}/members/{memberId}/projects", "/workspaces/{id}/members/{memberId}/projects/"})
    ResponseEntity<?> setMemberProjects(
            HttpServletRequest request, @PathVariable String id, @PathVariable String memberId) {
        requireHumanActor(request);
        UUID parsedMemberId = WorkspaceModels.parseUuidOrBadRequest(memberId, "member id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "workspace-guest-projects", resolveWorkspacePathId(id), ctx -> {
            requireAdminOrOwner(ctx);
            SetMemberProjectsRequest req = readBody(request, SetMemberProjectsRequest.class);
            return ResponseEntity.ok(mutations.setMemberProjects(ctx, parsedMemberId, req));
        });
    }

    // Route 14: POST /api/invitations/{id}/accept
    @PostMapping({"/invitations/{id}/accept", "/invitations/{id}/accept/"})
    ResponseEntity<?> acceptInvitation(HttpServletRequest request, @PathVariable String id) {
        requireHumanActor(request);
        UUID invitationId = WorkspaceModels.parseUuidOrBadRequest(id, "invitation id");
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "invitation", id,
                ctx -> ResponseEntity.ok(mutations.acceptInvitation(ctx.userId(), invitationId)));
    }

    // Route 15: POST /api/share-links/join
    @PostMapping({"/share-links/join", "/share-links/join/"})
    ResponseEntity<?> joinByShareLink(HttpServletRequest request) {
        requireHumanActor(request);
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return access.handle(request, userId, "share-link-join", "", ctx -> {
            JoinByShareLinkRequest req = readBody(request, JoinByShareLinkRequest.class);
            return ResponseEntity.ok(mutations.joinByShareLink(ctx.userId(), req));
        });
    }

    @ExceptionHandler(HttpFailure.class)
    ResponseEntity<?> handleHttpFailure(HttpFailure failure) {
        return failure.response();
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<?> handleDataAccess(DataAccessException e) {
        org.slf4j.LoggerFactory.getLogger(WorkspaceMutationController.class)
                .error("Unhandled DataAccessException in WorkspaceMutationController", e);
        return ResponseEntity.internalServerError().body(Map.of("error", "internal server error"));
    }

    private String resolveWorkspacePathId(String raw) {
        if (raw == null || raw.isEmpty() || ReadContext.parseId(raw) != null) {
            return raw;
        }
        try {
            return jdbc.sql("SELECT id::text FROM workspace WHERE slug = :slug")
                    .param("slug", raw)
                    .query(String.class)
                    .optional()
                    .orElse(raw);
        } catch (DataAccessException e) {
            return raw;
        }
    }

    private static void requireHumanActor(HttpServletRequest request) {
        if (TaskActor.from(request) != null
                || "task_token".equalsIgnoreCase(request.getHeader("X-Actor-Source"))
                || (request.getHeader("X-Agent-ID") != null && !request.getHeader("X-Agent-ID").isBlank())) {
            throw HttpFailure.error(403, "this action requires a human user");
        }
    }

    private static void requireAdminOrOwner(ReadContext ctx) {
        if (!"owner".equals(ctx.role()) && !"admin".equals(ctx.role())) {
            throw HttpFailure.error(403, "insufficient permissions");
        }
    }

    private static <T> T readBody(HttpServletRequest request, Class<T> type) {
        try {
            T parsed = RequestJson.read(request, BODY_LIMIT, type);
            if (parsed == null) {
                throw HttpFailure.error(400, "invalid request body");
            }
            return parsed;
        } catch (IOException e) {
            throw HttpFailure.error(400, "invalid request body");
        }
    }
}
