package ai.multica.server.plugins;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.plugins.PluginManagementService.PluginInstallationRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartException;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;

@RestController
@RequestMapping("/api/workspaces/{id}/plugins")
class PluginManagementController {
    private static final int UPLOAD_LIMIT = PluginContract.MAX_BUNDLE_SIZE + 64 * 1024;
    private final WorkspaceAccess workspace;
    private final PluginManagementService plugins;
    private final Environment env;

    PluginManagementController(WorkspaceAccess workspace, PluginManagementService plugins, Environment env) {
        this.workspace = workspace;
        this.plugins = plugins;
        this.env = env;
    }

    private record LocalPackage(String name) {}
    private record Preview(String versionId) {}
    private record Install(String versionId, List<String> grantedScopes) {}
    private record Configure(Map<String, Object> values) {}
    private record Approval(List<String> tools) {}

    private interface Operation {
        ResponseEntity<?> run(ReadContext context) throws IOException;
    }

    private interface InstallationOperation {
        ResponseEntity<?> run(PluginInstallationRow installation) throws IOException;
    }

    private ResponseEntity<?> handle(HttpServletRequest request, String id, boolean admin, String fallback,
                                     Operation operation) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspace.handle(request, userId, "workspace-plugins", id, context -> {
            if (admin && !"owner".equals(context.role()) && !"admin".equals(context.role())) {
                return ProblemResponses.appError(403, "insufficient permissions");
            }
            if (!ProblemResponses.pluginsV1Enabled(env)) {
                return ProblemResponses.appFeatureDisabled();
            }
            try {
                return operation.run(context);
            } catch (IOException e) {
                return ProblemResponses.appError(400, "invalid request body");
            } catch (RuntimeException e) {
                return ProblemResponses.fromPluginAppException(e, fallback);
            }
        });
    }

    private ResponseEntity<?> installation(HttpServletRequest request, String id, String installationId,
                                           String fallback, InstallationOperation operation) {
        return handle(request, id, true, fallback, context -> {
            PluginInstallationRow installation;
            try {
                installation = plugins.installationForWorkspace(context.workspaceId(), installationId);
            } catch (RuntimeException e) {
                return ProblemResponses.fromPluginAppException(e, "failed to load the Plugin");
            }
            return operation.run(installation);
        });
    }

    @TaskPermission
    @GetMapping
    ResponseEntity<?> list(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, false, "failed to list Plugins",
                ctx -> ResponseEntity.ok(Map.of("plugins", plugins.listInstallations(ctx.workspaceId()))));
    }

    @TaskPermission
    @GetMapping("/{installationId}/surfaces/{surfaceKey}/launch")
    ResponseEntity<?> launch(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId,
                             @PathVariable String surfaceKey) {
        return handle(request, id, false, "failed to load the Plugin surface",
                ctx -> plugins.launchSurface(ctx.workspaceId(), installationId, surfaceKey));
    }

    @TaskPermission
    @GetMapping("/packages")
    ResponseEntity<?> packages(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, true, "failed to list published Plugins",
                ctx -> ResponseEntity.ok(Map.of("packages", plugins.listPackages(ctx.workspaceId()))));
    }

    @PostMapping("/packages")
    ResponseEntity<?> publish(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, true, "failed to publish the Plugin", ctx -> {
            if (request.getContentLengthLong() > UPLOAD_LIMIT || !(request instanceof MultipartHttpServletRequest form)) {
                return malformedUpload();
            }
            MultipartFile bundle;
            try {
                bundle = form.getFile("bundle");
                if (request.getContentLengthLong() < 0
                        && request.getParts().stream().mapToLong(part -> part.getSize()).sum() > UPLOAD_LIMIT) {
                    return malformedUpload();
                }
            } catch (MultipartException | IllegalStateException | jakarta.servlet.ServletException | IOException e) {
                return malformedUpload();
            }
            if (bundle == null || bundle.getOriginalFilename() == null || bundle.getOriginalFilename().isEmpty()) {
                return ProblemResponses.appError(400, "a Plugin package file is required");
            }
            byte[] archive;
            try (var stream = bundle.getInputStream()) {
                archive = stream.readNBytes(PluginContract.MAX_BUNDLE_SIZE + 1);
            } catch (IOException e) {
                return ProblemResponses.appError(400, "failed to read the Plugin package");
            }
            if (archive.length > PluginContract.MAX_BUNDLE_SIZE) {
                return ProblemResponses.appError(413, "the Plugin package is too large");
            }
            return ResponseEntity.status(201).body(plugins.publishBundle(ctx.workspaceId(), ctx.userId(), archive));
        });
    }

    private static ResponseEntity<?> malformedUpload() {
        return ProblemResponses.appError(413, "the Plugin package upload is too large or malformed");
    }

    @PostMapping("/packages/local")
    ResponseEntity<?> publishLocal(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, true, "failed to publish the Plugin", ctx -> {
            var body = RequestJson.read(request, LocalPackage.class);
            return ResponseEntity.status(201).body(plugins.publishLocalBundle(ctx.workspaceId(), ctx.userId(),
                    body == null ? "" : body.name()));
        });
    }

    @DeleteMapping("/packages/{packageId}")
    ResponseEntity<?> deletePackage(HttpServletRequest request, @PathVariable String id, @PathVariable String packageId) {
        return handle(request, id, true, "failed to delete the published Plugin", ctx -> {
            plugins.deletePackage(ctx.workspaceId(), packageId);
            return ResponseEntity.noContent().build();
        });
    }

    @PostMapping("/preview")
    ResponseEntity<?> preview(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, true, "failed to read the Plugin manifest", ctx -> {
            var body = RequestJson.read(request, Preview.class);
            return ResponseEntity.ok(plugins.previewPlugin(ctx.workspaceId(), body == null ? null : body.versionId()));
        });
    }

    @PostMapping
    ResponseEntity<?> install(HttpServletRequest request, @PathVariable String id) {
        return handle(request, id, true, "failed to install the Plugin", ctx -> {
            var body = RequestJson.read(request, Install.class);
            return ResponseEntity.status(201).body(plugins.installPlugin(ctx.workspaceId(), ctx.userId(),
                    body == null ? null : body.versionId(), body == null ? null : body.grantedScopes()));
        });
    }

    @DeleteMapping("/{installationId}")
    ResponseEntity<?> uninstall(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId) {
        return installation(request, id, installationId, "failed to uninstall the Plugin", row -> {
            plugins.uninstallPlugin(row);
            return ResponseEntity.noContent().build();
        });
    }

    @PutMapping("/{installationId}/config")
    ResponseEntity<?> configure(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId) {
        return installation(request, id, installationId, "failed to configure the Plugin", row -> {
            var body = RequestJson.read(request, Configure.class);
            return ResponseEntity.ok(plugins.setConfig(row, body == null ? null : body.values()));
        });
    }

    @PostMapping("/{installationId}/enable")
    ResponseEntity<?> enable(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId) {
        return installation(request, id, installationId, "failed to update the Plugin",
                row -> ResponseEntity.ok(plugins.setEnabled(row, true)));
    }

    @PostMapping("/{installationId}/disable")
    ResponseEntity<?> disable(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId) {
        return installation(request, id, installationId, "failed to update the Plugin",
                row -> ResponseEntity.ok(plugins.setEnabled(row, false)));
    }

    @TaskPermission
    @GetMapping("/{installationId}/invocations")
    ResponseEntity<?> invocations(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId) {
        return installation(request, id, installationId, "failed to load the Plugin activity",
                row -> ResponseEntity.ok(Map.of("invocations", plugins.listInvocations(row.id()))));
    }

    @PostMapping("/{installationId}/token")
    ResponseEntity<?> rotateToken(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId) {
        return installation(request, id, installationId, "failed to issue the Plugin token",
                row -> ResponseEntity.ok(plugins.rotateInstallCredentials(row.id())));
    }

    @DeleteMapping("/{installationId}/token")
    ResponseEntity<?> revokeToken(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId) {
        return installation(request, id, installationId, "failed to revoke the Plugin token", row -> {
            plugins.revokeInstallToken(row.id());
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission
    @GetMapping("/{installationId}/mcp/{hookKey}/tools")
    ResponseEntity<?> tools(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId,
                            @PathVariable String hookKey) {
        return installation(request, id, installationId, "failed to reach the Plugin's MCP server",
                row -> ResponseEntity.ok(Map.of("tools", plugins.listMcpHookTools(row, hookKey))));
    }

    @PutMapping("/{installationId}/mcp/{hookKey}/tools")
    ResponseEntity<?> approveTools(HttpServletRequest request, @PathVariable String id, @PathVariable String installationId,
                                   @PathVariable String hookKey) {
        return installation(request, id, installationId, "failed to approve the MCP tools", row -> {
            var body = RequestJson.read(request, Approval.class);
            UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
            return ResponseEntity.ok(plugins.approveMcpHookTools(row, hookKey, body == null ? null : body.tools(), userId));
        });
    }
}

@RestController
class PluginSurfaceController {
    private final PluginManagementService plugins;

    PluginSurfaceController(PluginManagementService plugins) {
        this.plugins = plugins;
    }

    @NoSessionRequired
    @GetMapping("/plugin-surfaces/{token}")
    ResponseEntity<?> serve(HttpServletRequest request, HttpServletResponse response, @PathVariable String token) {
        var result = plugins.serveSurface(request.getHeader("Host"), request.getHeader("Cookie"),
                request.getHeader("Authorization"), token);
        if (!result.getStatusCode().is2xxSuccessful()) {
            return result;
        }
        // Replace the API's frame-ancestors 'none' policy. Browsers enforce all CSP headers together.
        result.getHeaders().forEach((name, values) -> response.setHeader(name, values.getFirst()));
        return ResponseEntity.ok(result.getBody());
    }
}
