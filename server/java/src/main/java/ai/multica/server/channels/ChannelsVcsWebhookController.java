package ai.multica.server.channels;

import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.channels.ChannelCryptoSupport.ChannelApiException;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller mapping all 44 routes for channel user-binding redemption, workspace channel
 * installations (DingTalk, Lark/Feishu, Slack, Telegram, WeCom, Weixin), GitHub &amp; self-hosted
 * VCS management, and public GitHub/VCS/Stripe webhooks.
 */
@RestController
public class ChannelsVcsWebhookController {
    private final WorkspaceAccess workspaceAccess;
    private final ChannelBindingAndPlatformService channelService;
    private final GitHubAndVcsService githubVcsService;

    public ChannelsVcsWebhookController(
            WorkspaceAccess workspaceAccess,
            ChannelBindingAndPlatformService channelService,
            GitHubAndVcsService githubVcsService) {
        this.workspaceAccess = workspaceAccess;
        this.channelService = channelService;
        this.githubVcsService = githubVcsService;
    }

    @ExceptionHandler(ChannelApiException.class)
    ResponseEntity<Map<String, String>> handleChannelApiException(ChannelApiException ex) {
        return ex.toResponse();
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<Map<String, String>> handleDataAccessException(DataAccessException ex) {
        return ResponseEntity.status(500)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("error", "database operation failed"));
    }

    // ── 2.1 Channel User-Binding Redeem (5 routes) ───────────────────────────

    @PostMapping("/api/dingtalk/binding/redeem")
    ResponseEntity<?> redeemDingTalkBinding(
            HttpServletRequest request, @RequestAttribute("multica.userId") UUID userId) {
        return ResponseEntity.ok(channelService.redeemBinding(
                request,
                userId,
                "MULTICA_DINGTALK_SECRET_KEY",
                "dingtalk_not_configured",
                "dingtalk",
                "dingtalk_user_id",
                ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES,
                true));
    }

    @PostMapping("/api/lark/binding/redeem")
    ResponseEntity<?> redeemLarkBinding(
            HttpServletRequest request, @RequestAttribute("multica.userId") UUID userId) {
        return ResponseEntity.ok(channelService.redeemBinding(
                request,
                userId,
                "MULTICA_LARK_SECRET_KEY",
                "lark_not_configured",
                "feishu",
                "lark_open_id",
                ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES,
                false));
    }

    @PostMapping("/api/slack/binding/redeem")
    ResponseEntity<?> redeemSlackBinding(
            HttpServletRequest request, @RequestAttribute("multica.userId") UUID userId) {
        return ResponseEntity.ok(channelService.redeemBinding(
                request,
                userId,
                "MULTICA_SLACK_SECRET_KEY",
                "slack_not_configured",
                "slack",
                "slack_user_id",
                ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES,
                false));
    }

    @PostMapping("/api/telegram/binding/redeem")
    ResponseEntity<?> redeemTelegramBinding(
            HttpServletRequest request, @RequestAttribute("multica.userId") UUID userId) {
        return ResponseEntity.ok(channelService.redeemBinding(
                request,
                userId,
                "MULTICA_TELEGRAM_SECRET_KEY",
                "telegram_not_configured",
                "telegram",
                "telegram_user_id",
                ChannelCryptoSupport.MAX_DEFAULT_JSON_BYTES,
                false));
    }

    @PostMapping("/api/wecom/binding/redeem")
    ResponseEntity<?> redeemWecomBinding(
            HttpServletRequest request, @RequestAttribute("multica.userId") UUID userId) {
        return ResponseEntity.ok(channelService.redeemBinding(
                request,
                userId,
                "MULTICA_WECOM_SECRET_KEY",
                "wecom_not_configured",
                "wecom",
                "wecom_user_id",
                ChannelCryptoSupport.MAX_WECOM_BODY_BYTES,
                false));
    }

    // ── 2.2.1 DingTalk Workspace Routes (5 routes) ───────────────────────────

    @GetMapping("/api/workspaces/{id}/dingtalk/installations")
    ResponseEntity<?> listDingTalkInstallations(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.listDingTalkInstallations(request, ctx)));
    }

    @GetMapping("/api/workspaces/{id}/dingtalk/groups")
    ResponseEntity<?> listDingTalkGroups(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.listDingTalkGroups(request, ctx)));
    }

    @DeleteMapping("/api/workspaces/{id}/dingtalk/installations/{installationId}/groups/{conversationId}")
    ResponseEntity<?> forgetDingTalkGroup(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId,
            @PathVariable("conversationId") String conversationId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.forgetDingTalkGroup(request, ctx, installationId, conversationId);
            return ResponseEntity.noContent().build();
        });
    }

    @PostMapping("/api/workspaces/{id}/dingtalk/install/byo")
    ResponseEntity<?> registerDingTalkByo(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.registerDingTalkByo(request, ctx)));
    }

    @DeleteMapping("/api/workspaces/{id}/dingtalk/installations/{installationId}")
    ResponseEntity<?> revokeDingTalkInstallation(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.revokeDingTalkInstallation(request, ctx, installationId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── 2.2.2 Lark / Feishu Workspace Routes (4 routes) ──────────────────────

    @GetMapping("/api/workspaces/{id}/lark/installations")
    ResponseEntity<?> listLarkInstallations(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.listLarkInstallations(request, ctx)));
    }

    @PostMapping("/api/workspaces/{id}/lark/install/begin")
    ResponseEntity<?> beginLarkInstall(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.beginLarkInstall(request, ctx)));
    }

    @GetMapping("/api/workspaces/{id}/lark/install/{sessionId}/status")
    ResponseEntity<?> getLarkInstallStatus(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("sessionId") String sessionId) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.getLarkInstallStatus(request, ctx, sessionId)));
    }

    @DeleteMapping("/api/workspaces/{id}/lark/installations/{installationId}")
    ResponseEntity<?> revokeLarkInstallation(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.revokeLarkInstallation(request, ctx, installationId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── 2.2.3 Slack Workspace Routes (3 routes) ──────────────────────────────

    @GetMapping("/api/workspaces/{id}/slack/installations")
    ResponseEntity<?> listSlackInstallations(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.listSlackInstallations(request, ctx)));
    }

    @PostMapping("/api/workspaces/{id}/slack/install/byo")
    ResponseEntity<?> registerSlackByo(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.registerSlackByo(request, ctx)));
    }

    @DeleteMapping("/api/workspaces/{id}/slack/installations/{installationId}")
    ResponseEntity<?> revokeSlackInstallation(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.revokeSlackInstallation(request, ctx, installationId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── 2.2.4 Telegram Workspace Routes (3 routes) ───────────────────────────

    @GetMapping("/api/workspaces/{id}/telegram/installations")
    ResponseEntity<?> listTelegramInstallations(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.listTelegramInstallations(request, ctx)));
    }

    @PostMapping("/api/workspaces/{id}/telegram/install")
    ResponseEntity<?> registerTelegramBot(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.registerTelegramBot(request, ctx)));
    }

    @DeleteMapping("/api/workspaces/{id}/telegram/installations/{installationId}")
    ResponseEntity<?> revokeTelegramInstallation(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.revokeTelegramInstallation(request, ctx, installationId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── 2.2.5 WeCom Workspace Routes (5 routes) ──────────────────────────────

    @GetMapping("/api/workspaces/{id}/wecom/installations")
    ResponseEntity<?> listWecomInstallations(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.listWecomInstallations(request, ctx)));
    }

    @PostMapping("/api/workspaces/{id}/wecom/install/byo")
    ResponseEntity<?> registerWecomByo(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.registerWecomByo(request, ctx)));
    }

    @PostMapping("/api/workspaces/{id}/wecom/install/begin")
    ResponseEntity<?> beginWecomScanInstall(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> channelService.beginWecomScanInstall(request, ctx));
    }

    @GetMapping("/api/workspaces/{id}/wecom/install/{sessionId}")
    ResponseEntity<?> getWecomScanInstallStatus(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("sessionId") String sessionId) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> channelService.getWecomScanInstallStatus(request, ctx, sessionId));
    }

    @DeleteMapping("/api/workspaces/{id}/wecom/installations/{installationId}")
    ResponseEntity<?> revokeWecomInstallation(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.revokeWecomInstallation(request, ctx, installationId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── 2.2.6 Weixin Workspace Routes (5 routes) ─────────────────────────────

    @GetMapping("/api/workspaces/{id}/weixin/installations")
    ResponseEntity<?> listWeixinInstallations(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> ResponseEntity.ok(channelService.listWeixinInstallations(request, ctx)));
    }

    @PostMapping("/api/workspaces/{id}/weixin/logins")
    ResponseEntity<?> beginWeixinLogin(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> channelService.beginWeixinLogin(request, ctx));
    }

    @PostMapping("/api/workspaces/{id}/weixin/logins/{loginId}/poll")
    ResponseEntity<?> pollWeixinLogin(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("loginId") String loginId) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-channels",
                id,
                ctx -> channelService.pollWeixinLogin(request, ctx, loginId));
    }

    @DeleteMapping("/api/workspaces/{id}/weixin/logins/{loginId}")
    ResponseEntity<?> cancelWeixinLogin(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("loginId") String loginId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.cancelWeixinLogin(request, ctx, loginId);
            return ResponseEntity.noContent().build();
        });
    }

    @DeleteMapping("/api/workspaces/{id}/weixin/installations/{installationId}")
    ResponseEntity<?> revokeWeixinInstallation(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(request, userId, "workspace-channels", id, ctx -> {
            channelService.revokeWeixinInstallation(request, ctx, installationId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── 2.3 GitHub & Self-Hosted VCS Routes (11 routes) ──────────────────────

    @GetMapping("/api/me/github/connect")
    ResponseEntity<?> myGitHubConnect(
            HttpServletRequest request, @RequestAttribute("multica.userId") UUID userId) {
        return ResponseEntity.ok(githubVcsService.myGitHubConnect(request, userId));
    }

    @DeleteMapping("/api/me/github")
    ResponseEntity<?> disconnectMyGitHub(
            HttpServletRequest request, @RequestAttribute("multica.userId") UUID userId) {
        return ResponseEntity.ok(githubVcsService.disconnectMyGitHub(request, userId));
    }

    @NoSessionRequired
    @GetMapping("/api/github/setup")
    ResponseEntity<?> githubSetupCallback(HttpServletRequest request) {
        return githubVcsService.githubSetupCallback(request);
    }

    @GetMapping("/api/workspaces/{id}/github/installations")
    ResponseEntity<?> listGitHubInstallations(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-github",
                id,
                ctx -> ResponseEntity.ok(githubVcsService.listGitHubInstallations(ctx)));
    }

    @GetMapping("/api/workspaces/{id}/github/connect")
    ResponseEntity<?> workspaceGitHubConnect(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-github",
                id,
                ctx -> ResponseEntity.ok(githubVcsService.workspaceGitHubConnect(request, ctx)));
    }

    @GetMapping("/api/workspaces/{id}/github/installations/{installationId}/repositories")
    ResponseEntity<?> listGitHubInstallationRepositories(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-github",
                id,
                ctx -> ResponseEntity.ok(
                        githubVcsService.listGitHubInstallationRepositories(request, ctx, installationId)));
    }

    @DeleteMapping("/api/workspaces/{id}/github/installations/{installationId}")
    ResponseEntity<?> deleteGitHubInstallation(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("installationId") String installationId) {
        return workspaceAccess.handle(request, userId, "workspace-github", id, ctx -> {
            githubVcsService.deleteGitHubInstallation(request, ctx, installationId);
            return ResponseEntity.noContent().build();
        });
    }

    @GetMapping("/api/workspaces/{id}/vcs/connections")
    ResponseEntity<?> listVcsConnections(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-vcs",
                id,
                ctx -> ResponseEntity.ok(githubVcsService.listVcsConnections(ctx)));
    }

    @PostMapping("/api/workspaces/{id}/vcs/connections")
    ResponseEntity<?> createVcsConnection(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-vcs",
                id,
                ctx -> ResponseEntity.ok(githubVcsService.createVcsConnection(request, ctx)));
    }

    @PostMapping("/api/workspaces/{id}/vcs/connections/{connectionId}/rotate-webhook")
    ResponseEntity<?> rotateVcsWebhook(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("connectionId") String connectionId) {
        return workspaceAccess.handle(
                request,
                userId,
                "workspace-vcs",
                id,
                ctx -> ResponseEntity.ok(githubVcsService.rotateVcsWebhook(request, ctx, connectionId)));
    }

    @DeleteMapping("/api/workspaces/{id}/vcs/connections/{connectionId}")
    ResponseEntity<?> deleteVcsConnection(
            HttpServletRequest request,
            @RequestAttribute("multica.userId") UUID userId,
            @PathVariable("id") String id,
            @PathVariable("connectionId") String connectionId) {
        return workspaceAccess.handle(request, userId, "workspace-vcs", id, ctx -> {
            githubVcsService.deleteVcsConnection(request, ctx, connectionId);
            return ResponseEntity.noContent().build();
        });
    }

    // ── 2.4 Public Webhooks (3 routes) ───────────────────────────────────────

    @NoSessionRequired
    @PostMapping("/api/webhooks/github")
    ResponseEntity<?> handleGitHubWebhook(HttpServletRequest request) {
        return githubVcsService.handleGitHubWebhook(request);
    }

    @NoSessionRequired
    @PostMapping("/api/webhooks/vcs/{connectionId}")
    ResponseEntity<?> handleVcsWebhook(
            HttpServletRequest request, @PathVariable("connectionId") String connectionId) {
        return githubVcsService.handleVcsWebhook(request, connectionId);
    }

    @NoSessionRequired
    @PostMapping("/api/webhooks/stripe")
    ResponseEntity<?> handleStripeWebhook(HttpServletRequest request) {
        return githubVcsService.handleStripeWebhook(request);
    }
}
