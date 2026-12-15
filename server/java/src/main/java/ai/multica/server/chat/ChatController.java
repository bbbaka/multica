package ai.multica.server.chat;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

/**
 * Exposes all 33 HTTP endpoints under {@code /api/chat/*} (excluding {@code /api/chat/pinned-agents*},
 * which is served by {@code ChatPinnedAgents}).
 */
@RestController
public class ChatController {
    private final WorkspaceAccess access;
    private final ChatService chatService;
    private final ChatWakeupService wakeupService;

    public ChatController(
            WorkspaceAccess access,
            ChatService chatService,
            ChatWakeupService wakeupService) {
        this.access = access;
        this.chatService = chatService;
        this.wakeupService = wakeupService;
    }

    // ── Routes 1 & 2: Agent Task-Token Channel History & Thread ──────────────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/history")
    ResponseEntity<?> getChannelHistory(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat", "",
                ctx -> ResponseEntity.ok(chatService.getChannelHistory(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/thread")
    ResponseEntity<?> getChatThread(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat", "",
                ctx -> ResponseEntity.ok(chatService.getChatThread(request, ctx)));
    }

    // ── Route 3: Owner Wakeups ──────────────────────────────────────────────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/my-wakeups")
    ResponseEntity<?> listMyWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat", "",
                ctx -> ResponseEntity.ok(wakeupService.listMyWakeups(request, ctx)));
    }

    // ── Routes 4 & 5: Workspace Pending Chat Tasks (Guest synthetic 200) ────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/pending-tasks")
    ResponseEntity<?> listPendingTasks(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat-pending-tasks", "",
                ctx -> ResponseEntity.ok(chatService.listPendingTasks(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/pending-tasks/has-any")
    ResponseEntity<?> hasPendingTasks(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat-pending-has-any", "",
                ctx -> ResponseEntity.ok(chatService.hasPendingTasks(request, ctx)));
    }

    // ── Routes 6–13: Chat Sessions CRUD, Archive, Pin, Read ─────────────────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"/api/chat/sessions", "/api/chat/sessions/"})
    ResponseEntity<?> createSession(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat", "",
                ctx -> ResponseEntity.status(201).body(chatService.createSession(request, ctx, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping({"/api/chat/sessions", "/api/chat/sessions/"})
    ResponseEntity<?> listSessions(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat-sessions", "",
                ctx -> ResponseEntity.ok(chatService.listSessions(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping({"/api/chat/sessions/{sessionId}", "/api/chat/sessions/{sessionId}/"})
    ResponseEntity<?> getSession(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.getSession(request, ctx, sessionId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping({"/api/chat/sessions/{sessionId}", "/api/chat/sessions/{sessionId}/"})
    ResponseEntity<?> updateSession(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.updateSession(request, ctx, sessionId, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping({"/api/chat/sessions/{sessionId}", "/api/chat/sessions/{sessionId}/"})
    ResponseEntity<?> deleteSession(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId, ctx -> {
            chatService.deleteSession(request, ctx, sessionId);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping("/api/chat/sessions/{sessionId}/archive")
    ResponseEntity<?> setSessionArchived(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.setArchived(request, ctx, sessionId, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping("/api/chat/sessions/{sessionId}/pin")
    ResponseEntity<?> setSessionPinned(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.setPinned(request, ctx, sessionId, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/sessions/{sessionId}/read")
    ResponseEntity<?> markSessionRead(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId, ctx -> {
            chatService.markRead(request, ctx, sessionId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── Route 14: Mika Onboarding ───────────────────────────────────────────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/sessions/{sessionId}/onboarding")
    ResponseEntity<?> startMikaOnboarding(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId, ctx -> {
            var res = chatService.startMikaOnboarding(request, ctx, sessionId, readJson(request));
            if (!res.started()) {
                return ResponseEntity.ok(Map.of("started", false));
            }
            Map<String, Object> body = new LinkedHashMap<>(3);
            body.put("started", true);
            body.put("message_id", res.messageId());
            body.put("created_at", res.createdAt());
            return ResponseEntity.status(201).body(body);
        });
    }

    // ── Routes 15–23: Messages, Pending Task, Draft Restores, Queue, Quick Actions ──

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/sessions/{sessionId}/messages")
    ResponseEntity<?> sendMessage(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.status(201)
                        .body(chatService.sendMessage(request, ctx, sessionId, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/sessions/{sessionId}/messages")
    ResponseEntity<?> listMessages(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.listMessages(request, ctx, sessionId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/sessions/{sessionId}/messages/page")
    ResponseEntity<?> listMessagesPage(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.listMessagesPage(request, ctx, sessionId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/sessions/{sessionId}/pending-task")
    ResponseEntity<?> getPendingTask(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.getPendingTask(request, ctx, sessionId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/sessions/{sessionId}/draft-restores")
    ResponseEntity<?> listDraftRestores(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.listDraftRestores(request, ctx, sessionId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/api/chat/sessions/{sessionId}/draft-restores/{restoreId}")
    ResponseEntity<?> consumeDraftRestore(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId,
            @PathVariable String restoreId) {
        return invoke(request, userId, "chat", sessionId, ctx -> {
            chatService.consumeDraftRestore(request, ctx, sessionId, restoreId);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/api/chat/sessions/{sessionId}/queued-tasks")
    ResponseEntity<?> clearQueuedTasks(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId, ctx -> {
            chatService.clearQueuedTasks(request, ctx, sessionId);
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/sessions/{sessionId}/queued-tasks/{taskId}/prioritize")
    ResponseEntity<?> prioritizeQueuedTask(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId,
            @PathVariable String taskId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(chatService.prioritizeQueuedTask(request, ctx, sessionId, taskId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/sessions/{sessionId}/quick-actions/regenerate")
    ResponseEntity<?> regenerateQuickActions(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.status(202)
                        .body(chatService.regenerateQuickActions(request, ctx, sessionId, readJson(request))));
    }

    // ── Routes 24–27: Session Wakeup Management ─────────────────────────────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping("/api/chat/sessions/{sessionId}/wakeups")
    ResponseEntity<?> listSessionWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(wakeupService.listSessionWakeups(request, ctx, sessionId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping("/api/chat/sessions/{sessionId}/wakeups/{wakeupId}")
    ResponseEntity<?> rescheduleSessionWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId,
            @PathVariable String wakeupId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(
                        wakeupService.rescheduleSessionWakeup(request, ctx, sessionId, wakeupId, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/sessions/{sessionId}/wakeups/{wakeupId}/cancel")
    ResponseEntity<?> cancelSessionWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId,
            @PathVariable String wakeupId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(wakeupService.cancelSessionWakeup(request, ctx, sessionId, wakeupId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/sessions/{sessionId}/wakeups/{wakeupId}/retry")
    ResponseEntity<?> retrySessionWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String sessionId,
            @PathVariable String wakeupId) {
        return invoke(request, userId, "chat", sessionId,
                ctx -> ResponseEntity.ok(wakeupService.retrySessionWakeup(request, ctx, sessionId, wakeupId)));
    }

    // ── Routes 28–33: Agent-Facing Chat Turn Wakeups (/api/chat/wakeups) ────

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @GetMapping({"/api/chat/wakeups", "/api/chat/wakeups/"})
    ResponseEntity<?> listTurnWakeups(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat", "",
                ctx -> ResponseEntity.ok(wakeupService.listTurnWakeups(request, ctx)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping({"/api/chat/wakeups", "/api/chat/wakeups/"})
    ResponseEntity<?> createTurnWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId) {
        return invoke(request, userId, "chat", "",
                ctx -> ResponseEntity.status(201)
                        .body(wakeupService.createTurnWakeup(request, ctx, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/api/chat/wakeups/{wakeupId}")
    ResponseEntity<?> updateTurnWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String wakeupId) {
        return invoke(request, userId, "chat", wakeupId,
                ctx -> ResponseEntity.ok(wakeupService.updateTurnWakeup(request, ctx, wakeupId, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/wakeups/{wakeupId}/cancel")
    ResponseEntity<?> cancelTurnWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String wakeupId) {
        return invoke(request, userId, "chat", wakeupId,
                ctx -> ResponseEntity.ok(wakeupService.cancelTurnWakeup(request, ctx, wakeupId)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/wakeups/{wakeupId}/checkin")
    ResponseEntity<?> checkInTurnWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String wakeupId) {
        return invoke(request, userId, "chat", wakeupId,
                ctx -> ResponseEntity.ok(wakeupService.checkInTurnWakeup(request, ctx, wakeupId, readJson(request))));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/api/chat/wakeups/{wakeupId}/finish")
    ResponseEntity<?> finishTurnWakeup(
            HttpServletRequest request,
            @RequestAttribute(name = SessionTokens.USER_ID, required = false) UUID userId,
            @PathVariable String wakeupId) {
        return invoke(request, userId, "chat", wakeupId,
                ctx -> ResponseEntity.ok(wakeupService.finishTurnWakeup(request, ctx, wakeupId)));
    }

    private ResponseEntity<?> invoke(
            HttpServletRequest request,
            UUID userId,
            String operation,
            String id,
            Function<ReadContext, ResponseEntity<?>> fn) {
        return access.handle(request, userId, operation, id, ctx -> {
            try {
                return fn.apply(ctx);
            } catch (ChatApiException e) {
                return e.toResponse();
            }
        });
    }

    private static JsonNode readJson(HttpServletRequest request) {
        try {
            return RequestJson.read(request, JsonNode.class);
        } catch (IOException e) {
            throw ChatApiException.of(400, "invalid request body");
        }
    }
}
